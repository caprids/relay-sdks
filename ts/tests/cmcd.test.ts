import { readFile } from 'node:fs/promises';
import type { KeyValuePair, MoqtObject, SubscribeOk } from '@caprid/moq-core';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { publisherTimeouts } from '../src/delivery-timeouts.js';
import {
  type CmcdRecord,
  type CmcdValue,
  createDiagnostics,
  DIAGNOSTICS_TRACKS,
  type Diagnostics,
  followDiagnostics,
  publishCmcd,
} from '../src/diagnostics.js';
import type { RegisterTrackOptions, WantHandlers, WantOptions } from '../src/index.js';
import { createFrameReader } from '../src/media.js';
import { type RecordedGroup, settle, slotTrack } from './helpers/slot-track.js';

afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
});

const decoder = new TextDecoder();
/** Each group's payload: an MSF Event Timeline array of records. */
const payloads = (groups: RecordedGroup[]) =>
  groups.map((group) => JSON.parse(decoder.decode(group.objects[0]?.bytes)) as CmcdRecord[]);
const records = (groups: RecordedGroup[]) => payloads(groups).flat();

/** A publisher whose tracks are slot tracks, by name. */
function fakePublisher(options: { demand?: boolean } = {}) {
  const tracks = new Map<string, ReturnType<typeof slotTrack>>();
  const registered = new Map<string, RegisterTrackOptions>();
  return {
    tracks,
    registered,
    registerTrack(register: RegisterTrackOptions) {
      const made = slotTrack({
        ...options,
        trackTimeouts: publisherTimeouts((register.trackProperties ?? []) as readonly KeyValuePair[]),
      });
      tracks.set(register.track, made);
      registered.set(register.track, register);
      return made.writer;
    },
  };
}

/** Timers, the wall clock and `performance.now()` under the test's control, from 0. */
const fakeClock = () =>
  vi.useFakeTimers({
    now: 0,
    toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval', 'Date', 'performance'],
  });

/** A sequencer that delivers nothing and keeps the counters a `FrameSequencer` has. */
const sequencer = () => ({
  trackProperties: [] as readonly KeyValuePair[],
  stats: { delivered: 0, late: 0, behind: 0 },
  object() {},
  groupEnded() {},
  groupReset() {},
  restart() {},
  poll: () => ({ frames: [], waitUs: undefined }),
});

/** A frame reader reading a want, under its own scope, with `objects(n, bytes)` to deliver objects. */
function remoteTrack(diagnostics: Diagnostics, scope: string, namespace: string[], track: string) {
  const seq = sequencer();
  const reader = createFrameReader(seq, { onFrame() {}, diagnostics: diagnostics.scope(scope) });
  reader.onSubscribed({ trackProperties: [] } as unknown as SubscribeOk, { namespace, track });
  let group = 0;
  return {
    reader,
    sequencer: seq,
    objects(count: number, bytes: number) {
      for (let i = 0; i < count; i++) {
        reader.onObject({ groupId: group++, objectId: 0, payload: new Uint8Array(bytes) } as unknown as MoqtObject);
      }
    },
  };
}

/**
 * Deliver objects for `seconds`, each flow's spread evenly over every second (`perSecond` dividing 100), so a reader's
 * gap judge sees an even cadence, then let the timers run.
 */
async function flow(
  seconds: number,
  flows: { to: ReturnType<typeof remoteTrack>; perSecond: number; bytes: number }[],
) {
  for (let ms = 0; ms < seconds * 1000; ms += 10) {
    for (const { to, perSecond, bytes } of flows) if (ms % (1000 / perSecond) === 0) to.objects(1, bytes);
    await vi.advanceTimersByTimeAsync(10);
  }
}

/** An audio input's section, as `watchAudioInput` reports it, under the reader's scope. */
function audioSection(diagnostics: Diagnostics, scope: string) {
  const stats = { playing: false, playStarts: 0, bufferedUs: 0, jitterTargetUs: 0, underruns: 0 };
  diagnostics.scope(scope).section('audio', () => ({ ...stats }));
  return stats;
}

/** Start a publication with demand already there. */
function start(options: Parameters<typeof publishCmcd>[2] = {}, demand = true) {
  const diagnostics = createDiagnostics();
  const publisher = fakePublisher({ demand });
  const publication = publishCmcd(diagnostics, publisher, options);
  const track = publisher.tracks.get(DIAGNOSTICS_TRACKS.cmcd) as ReturnType<typeof slotTrack>;
  return { diagnostics, publisher, publication, track };
}

describe('publishCmcd', () => {
  it('registers diag.cmcd at priority 232 and sends nothing without demand', async () => {
    fakeClock();
    const { diagnostics, publisher, publication, track } = start({ events: ['t', 'b'] }, false);
    remoteTrack(diagnostics, 'p2/video', ['rooms', 'r1', 'p', 'p2'], 'video').objects(30, 1000);
    diagnostics.event('page', { what: 'hidden' });
    await vi.advanceTimersByTimeAsync(65_000);
    expect(track.groups).toEqual([]);
    expect(publisher.registered.get(DIAGNOSTICS_TRACKS.cmcd)?.trackProperties).toEqual([{ type: 0x0e, value: 232 }]);

    track.demand(true);
    await vi.advanceTimersByTimeAsync(30_000);
    expect(records(track.groups).map((record) => record.data['e'])).toEqual(['t']);
    await publication.close();
  });

  it('still sends a record when an event carries a first-object time that is not finite', async () => {
    fakeClock();
    const { diagnostics, publication, track } = start({ events: ['t'] });
    diagnostics.event('want', { what: 'first-object', firstObjectMs: Number.NaN });
    await vi.advanceTimersByTimeAsync(30_000);
    expect(records(track.groups).map((record) => record.data['msd'])).toEqual([null]);
    await publication.close();
  });

  it('writes one record per group as an Event Timeline array, groups from 0, keys in order, v 2 and sn counting', async () => {
    fakeClock();
    const { diagnostics, publication, track } = start({ events: ['t'] });
    remoteTrack(diagnostics, 'p2/video', ['rooms', 'r1', 'p', 'p2'], 'video');
    await vi.advanceTimersByTimeAsync(60_000);
    expect(track.groups.map((group) => group.groupId)).toEqual([0, 1]);
    const sent = payloads(track.groups);
    expect(sent.map((payload) => payload.length)).toEqual([1, 1]);
    const [first, second] = sent.flat() as [CmcdRecord, CmcdRecord];
    expect(first.T).toBe(30_000);
    expect(second.T).toBe(60_000);
    // Nothing arrived: a measured throughput of 0, no encoded bitrate.
    expect(first.data).toEqual({
      cid: 'rooms/r1/p/p2/video',
      dfa: 0,
      e: 't',
      mtp: '(0;v)',
      sid: diagnostics.instance,
      sn: 0,
      st: 'll',
      sta: 's',
      v: 2,
    });
    expect(Object.keys(first.data)).toEqual(Object.keys(first.data).sort());
    expect(second.data['sn']).toBe(1);
    await publication.close();
  });

  it('coerces an interval below 5 s up to 5 s', async () => {
    fakeClock();
    const { publication, track } = start({ events: ['t'], intervalMs: 1_000 });
    await vi.advanceTimersByTimeAsync(10_000);
    expect(records(track.groups).map((record) => record.T)).toEqual([5_000, 10_000]);
    await publication.close();
  });

  it('sends one record for the session while it reads no remote track', async () => {
    fakeClock();
    const { publication, track } = start({ events: ['t'], sid: 'session-1' });
    await vi.advanceTimersByTimeAsync(30_000);
    expect(records(track.groups).map((record) => record.data)).toEqual([
      { e: 't', sid: 'session-1', sn: 0, st: 'll', v: 2 },
    ]);
    await publication.close();
  });

  it('keeps to the allowlist, with v and e in every record', async () => {
    fakeClock();
    const { diagnostics, publication, track } = start({ events: ['t'], enabledKeys: ['cid', 'br'] });
    const video = remoteTrack(diagnostics, 'v', ['b'], 'video');
    await flow(30, [{ to: video, perSecond: 10, bytes: 1250 }]);
    expect(records(track.groups).map((record) => record.data)).toEqual([
      { br: '(100;v)', cid: 'b/video', e: 't', v: 2 },
    ]);
    await publication.close();
  });

  it('refuses a banned key, an event it cannot see, and options of the wrong shape', () => {
    const diagnostics = createDiagnostics();
    const publisher = fakePublisher();
    expect(() => publishCmcd(diagnostics, publisher, { enabledKeys: ['sid', 'ot', 'url'] })).toThrow(/bans: ot, url/);
    expect(() => publishCmcd(diagnostics, publisher, { events: ['m' as never] })).toThrow(RangeError);
    expect(() => publishCmcd(diagnostics, publisher, { events: [] })).toThrow(TypeError);
    expect(() => publishCmcd(diagnostics, publisher, { intervalMs: 0 })).toThrow(RangeError);
    expect(() => publishCmcd(diagnostics, publisher, { sid: '' })).toThrow(TypeError);
    expect(() => publishCmcd(diagnostics, publisher, { sid: 'x'.repeat(65) })).toThrow(TypeError);
    expect(() => publishCmcd(diagnostics, publisher, { batchCount: 0 })).toThrow(RangeError);
    expect(() => publishCmcd(diagnostics, publisher, { priority: 256 })).toThrow(RangeError);
  });

  it('writes one record per remote track at each trigger, its cid the namespace and the track', async () => {
    fakeClock();
    const { diagnostics, publication, track } = start({ events: ['t'], enabledKeys: ['cid'] });
    remoteTrack(diagnostics, 'p2/audio', ['rooms', 'r1', 'p', 'p2'], 'audio');
    audioSection(diagnostics, 'p2/audio');
    remoteTrack(diagnostics, 'p2/video', ['rooms', 'r1', 'p', 'p2'], 'video');
    remoteTrack(diagnostics, 'p3/video', ['rooms', 'r1', 'p', 'p3', 'g7'], 'video');
    // A reader on a plain subscription says nothing of what it reads, so it has no cid and no record.
    createFrameReader(sequencer(), { onFrame() {}, diagnostics: diagnostics.scope('plain') });
    await vi.advanceTimersByTimeAsync(30_000);
    expect(records(track.groups).map((record) => record.data['cid'])).toEqual([
      'rooms/r1/p/p2/audio',
      'rooms/r1/p/p2/video',
      'rooms/r1/p/p3/g7/video',
    ]);
    await publication.close();
  });

  it('gathers records into groups of batchCount', async () => {
    fakeClock();
    const { diagnostics, publication, track } = start({ events: ['t'], enabledKeys: ['cid'], batchCount: 2 });
    for (const peer of ['p1', 'p2', 'p3']) remoteTrack(diagnostics, peer, ['rooms', peer], 'video');
    await vi.advanceTimersByTimeAsync(60_000);
    expect(payloads(track.groups).map((payload) => payload.map((record) => record.data['cid']))).toEqual([
      ['rooms/p1/video', 'rooms/p2/video'],
      ['rooms/p3/video', 'rooms/p1/video'],
      ['rooms/p2/video', 'rooms/p3/video'],
    ]);
    await publication.close();
  });

  it('writes a batch batchIntervalMs after its first record, or at batchCount if that comes first', async () => {
    fakeClock();
    const { diagnostics, publication, track } = start({
      events: ['t'],
      enabledKeys: ['cid'],
      batchIntervalMs: 20_000,
      batchCount: 3,
    });
    remoteTrack(diagnostics, 'p1', ['rooms', 'p1'], 'video');
    await vi.advanceTimersByTimeAsync(30_000);
    expect(track.groups).toEqual([]);
    await vi.advanceTimersByTimeAsync(20_000);
    expect(payloads(track.groups).map((payload) => payload.length)).toEqual([1]);
    remoteTrack(diagnostics, 'p2', ['rooms', 'p2'], 'video');
    remoteTrack(diagnostics, 'p3', ['rooms', 'p3'], 'video');
    // The trigger at 60 s makes three records: batchCount writes them at once.
    await vi.advanceTimersByTimeAsync(10_000);
    expect(payloads(track.groups).map((payload) => payload.length)).toEqual([1, 3]);
    await publication.close();
  });

  it('drops a gathering batch when demand goes', async () => {
    fakeClock();
    const { diagnostics, publication, track } = start({ events: ['t'], batchIntervalMs: 20_000 });
    remoteTrack(diagnostics, 'p1', ['rooms', 'p1'], 'video');
    await vi.advanceTimersByTimeAsync(30_000);
    track.demand(false);
    await vi.advanceTimersByTimeAsync(30_000);
    track.demand(true);
    await vi.advanceTimersByTimeAsync(10_000);
    expect(track.groups).toEqual([]);
    await publication.close();
  });

  it('derives br per track and mtp summed by type from the bytes that arrived', async () => {
    fakeClock();
    const { diagnostics, publication, track } = start({ events: ['t'], enabledKeys: ['cid', 'br', 'mtp'] });
    const video = remoteTrack(diagnostics, 'p2/video', ['p2'], 'video');
    const screen = remoteTrack(diagnostics, 'p2/screen', ['p2'], 'screen');
    const audio = remoteTrack(diagnostics, 'p2/audio', ['p2'], 'audio');
    audioSection(diagnostics, 'p2/audio');
    // 1,200 kbps, 450 kbps and 48 kbps: bytes per second times 8, over 1000.
    await flow(30, [
      { to: video, perSecond: 25, bytes: 6_000 },
      { to: screen, perSecond: 10, bytes: 5_625 },
      { to: audio, perSecond: 50, bytes: 120 },
    ]);
    expect(records(track.groups).map((record) => record.data)).toEqual([
      { br: '(1200;v)', cid: 'p2/video', e: 't', mtp: '(1700;v 0;a)', v: 2 },
      { br: '(450;v)', cid: 'p2/screen', e: 't', mtp: '(1700;v 0;a)', v: 2 },
      { br: '(48;a)', cid: 'p2/audio', e: 't', mtp: '(1700;v 0;a)', v: 2 },
    ]);
    await publication.close();
  });

  it('derives bl and tbl from the audio input, rounded to 100 ms, and dfa from a video sequencer', async () => {
    fakeClock();
    const { diagnostics, publication, track } = start({ events: ['t'], enabledKeys: ['bl', 'tbl', 'dfa', 'cid'] });
    remoteTrack(diagnostics, 'p2/audio', ['p2'], 'audio');
    Object.assign(audioSection(diagnostics, 'p2/audio'), { bufferedUs: 160_000, jitterTargetUs: 140_000 });
    const video = remoteTrack(diagnostics, 'p2/video', ['p2'], 'video');
    Object.assign(video.sequencer.stats, { late: 4, behind: 3 });
    await vi.advanceTimersByTimeAsync(30_000);
    expect(records(track.groups).map((record) => record.data)).toEqual([
      { bl: '(200;a)', cid: 'p2/audio', e: 't', tbl: '(100;a)', v: 2 },
      { cid: 'p2/video', dfa: 7, e: 't', v: 2 },
    ]);
    await publication.close();
  });

  it('counts audio dropouts and video arrival gaps as starvation, each duration reported once', async () => {
    fakeClock();
    const keys = ['cid', 'bs', 'bsa', 'bsd', 'bsda'];
    const { diagnostics, publication, track } = start({ events: ['t'], enabledKeys: keys });
    const audio = remoteTrack(diagnostics, 'p2/audio', ['p2'], 'audio');
    Object.assign(audioSection(diagnostics, 'p2/audio'), { playing: true, playStarts: 1 });
    const video = remoteTrack(diagnostics, 'p2/video', ['p2'], 'video');
    diagnostics.scope('p2/audio').event('audio-dropout', { ms: 320 });
    diagnostics.scope('p2/audio').event('audio-dropout', { ms: 410 });
    // An audio reader's own arrival gap is not its starvation: the player conceals it, and reports dropouts.
    diagnostics.scope('p2/audio').event('arrival-gap', { ms: 900 });
    diagnostics.scope('p2/video').event('arrival-gap', { ms: 600 });
    await flow(30, [
      { to: audio, perSecond: 50, bytes: 100 },
      { to: video, perSecond: 25, bytes: 100 },
    ]);
    diagnostics.scope('p2/video').event('arrival-gap', { ms: 300 });
    await vi.advanceTimersByTimeAsync(30_000);
    expect(records(track.groups).map((record) => record.data)).toEqual([
      { bs: true, bsa: '(2;a)', bsd: '(320;a 410;a)', bsda: '(730;a)', cid: 'p2/audio', e: 't', v: 2 },
      { bs: true, bsa: '(1;v)', bsd: '(600;v)', bsda: '(600;v)', cid: 'p2/video', e: 't', v: 2 },
      // Nothing new for audio: the absolute counts only. The video has stopped too, so it is rebuffering.
      { bsa: '(2;a)', bsda: '(730;a)', cid: 'p2/audio', e: 't', v: 2 },
      { bs: true, bsa: '(2;v)', bsd: '(300;v)', bsda: '(900;v)', cid: 'p2/video', e: 't', v: 2 },
    ]);
    await publication.close();
  });

  it('sends a ps record for the track whose state changed, with sta even when it is not enabled', async () => {
    fakeClock();
    const { diagnostics, publication, track } = start({ events: ['ps'], enabledKeys: ['cid'] });
    const audio = remoteTrack(diagnostics, 'p2/audio', ['p2'], 'audio');
    const stats = audioSection(diagnostics, 'p2/audio');
    const video = remoteTrack(diagnostics, 'p2/video', ['p2'], 'video');
    // The first look learns each state without a record.
    await vi.advanceTimersByTimeAsync(1_000);
    expect(track.groups).toEqual([]);
    Object.assign(stats, { playing: true, playStarts: 1 });
    video.objects(1, 100);
    audio.objects(1, 100);
    await vi.advanceTimersByTimeAsync(1_000);
    Object.assign(stats, { playing: false });
    await vi.advanceTimersByTimeAsync(1_000);
    expect(records(track.groups).map((record) => [record.T, record.data])).toEqual([
      [2_000, { cid: 'p2/audio', e: 'ps', sta: 'p', v: 2 }],
      [2_000, { cid: 'p2/video', e: 'ps', sta: 'p', v: 2 }],
      [3_000, { cid: 'p2/audio', e: 'ps', sta: 'r', v: 2 }],
      [3_000, { cid: 'p2/video', e: 'ps', sta: 'r', v: 2 }],
    ]);
    await publication.close();
  });

  it('sends an e record at once for a failed want, with its code, and marks the track fatal', async () => {
    fakeClock();
    const { diagnostics, publication, track } = start({ events: ['e'], enabledKeys: ['cid', 'sta'] });
    remoteTrack(diagnostics, 'p2/video', ['rooms', 'p2'], 'video');
    const subscriber = diagnostics.scope('relay');
    subscriber.event('want', { want: 'p2-video', what: 'subscribed', namespace: 'rooms/p2', track: 'video' });
    await vi.advanceTimersByTimeAsync(1_000);
    subscriber.event('want', {
      want: 'p2-video',
      what: 'error',
      error: 'UNAUTHORIZED (subscribe): no',
      code: 'UNAUTHORIZED',
    });
    await settle();
    expect(records(track.groups).map((record) => record.data)).toEqual([
      { cid: 'rooms/p2/video', e: 'e', ec: '("UNAUTHORIZED")', sta: 'f', v: 2 },
    ]);
    await publication.close();
  });

  it('holds error codes for the next record when e is not an event, the connection’s for every track', async () => {
    fakeClock();
    const { diagnostics, publication, track } = start({ events: ['t'], enabledKeys: ['cid', 'ec'] });
    remoteTrack(diagnostics, 'p2/audio', ['p2'], 'audio');
    remoteTrack(diagnostics, 'p2/video', ['p2'], 'video');
    diagnostics.scope('relay').event('link', { status: 'reconnecting', error: 'x', code: 'TRANSPORT_ERROR' });
    diagnostics.scope('relay').event('want', { want: 'v', what: 'subscribed', namespace: 'p2', track: 'video' });
    diagnostics.scope('relay').event('want', { want: 'v', what: 'error', error: 'x', code: 'NOT_FOUND' });
    await vi.advanceTimersByTimeAsync(60_000);
    expect(records(track.groups).map((record) => record.data)).toEqual([
      { cid: 'p2/audio', e: 't', ec: '("TRANSPORT_ERROR")', v: 2 },
      { cid: 'p2/video', e: 't', ec: '("TRANSPORT_ERROR" "NOT_FOUND")', v: 2 },
      { cid: 'p2/audio', e: 't', v: 2 },
      { cid: 'p2/video', e: 't', v: 2 },
    ]);
    await publication.close();
  });

  it('sends a b record when the page goes to the background and back, and bg while it is hidden', async () => {
    fakeClock();
    const { diagnostics, publication, track } = start({ events: ['b'], enabledKeys: ['cid', 'bg'] });
    remoteTrack(diagnostics, 'p2/video', ['p2'], 'video');
    let visibility = 'visible';
    diagnostics.section('page', () => ({ visibility }));
    visibility = 'hidden';
    diagnostics.event('page', { what: 'hidden' });
    await settle();
    visibility = 'visible';
    diagnostics.event('page', { what: 'visible' });
    await settle();
    expect(records(track.groups).map((record) => record.data)).toEqual([
      { bg: true, cid: 'p2/video', e: 'b', v: 2 },
      { cid: 'p2/video', e: 'b', v: 2 },
    ]);
    await publication.close();
  });

  it('sends msd once per session: the first want’s time to its first object', async () => {
    fakeClock();
    const { diagnostics, publication, track } = start({ events: ['t'], enabledKeys: ['msd'] });
    remoteTrack(diagnostics, 'p2/video', ['p2'], 'video');
    remoteTrack(diagnostics, 'p2/audio', ['p2'], 'audio');
    diagnostics.scope('relay').event('want', { want: 'v', what: 'first-object', firstObjectMs: 840 });
    diagnostics.scope('relay').event('want', { want: 'a', what: 'first-object', firstObjectMs: 910 });
    await vi.advanceTimersByTimeAsync(60_000);
    // On the first record only, not on every track's record of the same trigger.
    expect(records(track.groups).map((record) => record.data)).toEqual([
      { e: 't', msd: 840, v: 2 },
      { e: 't', v: 2 },
      { e: 't', v: 2 },
      { e: 't', v: 2 },
    ]);
    await publication.close();
  });

  it('lets the application add and override keys per track, within the allowlist and never a banned key', async () => {
    fakeClock();
    const seen: unknown[] = [];
    const { diagnostics, publication, track } = start({
      events: ['t'],
      enabledKeys: ['cid', 'dfa', 'bs', 'com.example-freezes', 'pt'],
      keys(remote) {
        seen.push(remote);
        return {
          dfa: 12,
          bs: undefined,
          'com.example-freezes': '3',
          v: 9,
          e: 'x',
          sn: 99,
          ot: 'v',
          pt: Number.NaN,
          'com.example-long': 'x'.repeat(65),
        };
      },
    });
    remoteTrack(diagnostics, 'p2/video', ['rooms', 'p2'], 'video');
    diagnostics.scope('p2/video').event('arrival-gap', { ms: 600 });
    await vi.advanceTimersByTimeAsync(30_000);
    expect(seen).toEqual([
      { cid: 'rooms/p2/video', namespace: 'rooms/p2', track: 'video', type: 'v', scope: 'p2/video', event: 't' },
    ]);
    expect(records(track.groups).map((record) => record.data)).toEqual([
      { cid: 'rooms/p2/video', 'com.example-freezes': '3', dfa: 12, e: 't', v: 2 },
    ]);
    await publication.close();
  });

  it('carries the reader’s target across a move', async () => {
    fakeClock();
    const { diagnostics, publication, track } = start({ events: ['t'], enabledKeys: ['cid'] });
    const video = remoteTrack(diagnostics, 'p2/video', ['rooms', 'p2'], 'video');
    video.reader.onSwitched({
      from: { namespace: ['rooms', 'p2'], track: 'video' },
      to: { namespace: ['rooms', 'p2'], track: 'video-low' },
      subscribed: { trackProperties: [] } as unknown as SubscribeOk,
    });
    await vi.advanceTimersByTimeAsync(30_000);
    expect(records(track.groups).map((record) => record.data['cid'])).toEqual(['rooms/p2/video-low']);
    await publication.close();
  });

  it('sends ps for a change another trigger saw first', async () => {
    fakeClock();
    const { diagnostics, publication, track } = start({ events: ['ps', 'b'], enabledKeys: ['cid'] });
    const video = remoteTrack(diagnostics, 'p2/video', ['p2'], 'video');
    await vi.advanceTimersByTimeAsync(1_500);
    // The b record's look is the first to see the video playing.
    video.objects(1, 100);
    diagnostics.event('page', { what: 'hidden' });
    await settle();
    await vi.advanceTimersByTimeAsync(1_000);
    expect(records(track.groups).map((record) => [record.T, record.data])).toEqual([
      [1_500, { cid: 'p2/video', e: 'b', v: 2 }],
      [1_500, { cid: 'p2/video', e: 'ps', sta: 'p', v: 2 }],
    ]);
    await publication.close();
  });

  it('measures br and video sta from after a demand gap, not across it', async () => {
    fakeClock();
    const { diagnostics, publication, track } = start({ events: ['t'], enabledKeys: ['cid', 'br', 'sta'] });
    const video = remoteTrack(diagnostics, 'p2/video', ['p2'], 'video');
    await flow(30, [{ to: video, perSecond: 10, bytes: 1250 }]);
    track.demand(false);
    // Unwatched: 400 kbps for 30 s, then the video stops for good.
    await flow(30, [{ to: video, perSecond: 40, bytes: 1250 }]);
    await vi.advanceTimersByTimeAsync(29_500);
    track.demand(true);
    await vi.advanceTimersByTimeAsync(500);
    expect(records(track.groups).map((record) => record.data)).toEqual([
      { br: '(100;v)', cid: 'p2/video', e: 't', sta: 'p', v: 2 },
      // Nothing has arrived for 30 s: no bitrate, and rebuffering.
      { cid: 'p2/video', e: 't', sta: 'r', v: 2 },
    ]);
    await publication.close();
  });

  it('lets the application override sta on a ps record and ec on an e record', async () => {
    fakeClock();
    const { diagnostics, publication, track } = start({
      events: ['ps', 'e'],
      enabledKeys: ['cid', 'sta', 'ec'],
      keys: ({ event }) => (event === 'ps' ? { sta: 'a' } : { ec: '("app.stopped")' }),
    });
    const video = remoteTrack(diagnostics, 'p2/video', ['p2'], 'video');
    await vi.advanceTimersByTimeAsync(1_000);
    video.objects(1, 100);
    await vi.advanceTimersByTimeAsync(1_000);
    diagnostics.scope('relay').event('link', { status: 'reconnecting', error: 'x', code: 'TRANSPORT_ERROR' });
    await settle();
    expect(records(track.groups).map((record) => record.data)).toEqual([
      { cid: 'p2/video', e: 'ps', sta: 'a', v: 2 },
      // The application's ec stands; it gave no sta for an e record, so the SDK's goes.
      { cid: 'p2/video', e: 'e', ec: '("app.stopped")', sta: 'p', v: 2 },
    ]);
    await publication.close();
  });

  it('restarts the batch interval for records left over after a batchCount write', async () => {
    fakeClock();
    const { diagnostics, publication, track } = start({
      events: ['b'],
      enabledKeys: ['cid'],
      batchCount: 2,
      batchIntervalMs: 20_000,
    });
    remoteTrack(diagnostics, 'p1', ['rooms', 'p1'], 'video');
    await vi.advanceTimersByTimeAsync(30_000);
    // One record at 30 s starts a group due at 50 s.
    diagnostics.event('page', { what: 'hidden' });
    await settle();
    await vi.advanceTimersByTimeAsync(5_000);
    remoteTrack(diagnostics, 'p2', ['rooms', 'p2'], 'video');
    await vi.advanceTimersByTimeAsync(5_000);
    // Two more at 40 s: two go at once, and the third starts a group of its own, due at 60 s.
    diagnostics.event('page', { what: 'visible' });
    await settle();
    expect(payloads(track.groups).map((payload) => payload.length)).toEqual([2]);
    await vi.advanceTimersByTimeAsync(15_000);
    expect(payloads(track.groups).map((payload) => payload.length)).toEqual([2]);
    await vi.advanceTimersByTimeAsync(5_000);
    expect(payloads(track.groups).map((payload) => payload.length)).toEqual([2, 1]);
    await publication.close();
  });

  it('keeps a connection error for each track until that track’s own record', async () => {
    fakeClock();
    const { diagnostics, publication, track } = start({ events: ['ps', 't'], enabledKeys: ['cid', 'ec'] });
    remoteTrack(diagnostics, 'p2/audio', ['p2'], 'audio');
    const stats = audioSection(diagnostics, 'p2/audio');
    remoteTrack(diagnostics, 'p2/video', ['p2'], 'video');
    await vi.advanceTimersByTimeAsync(1_500);
    diagnostics.scope('relay').event('link', { status: 'reconnecting', error: 'x', code: 'TRANSPORT_ERROR' });
    // Only the audio changes state, so only it has a ps record.
    stats.playing = true;
    stats.playStarts = 1;
    await vi.advanceTimersByTimeAsync(28_500);
    expect(records(track.groups).map((record) => record.data)).toEqual([
      { cid: 'p2/audio', e: 'ps', ec: '("TRANSPORT_ERROR")', sta: 'p', v: 2 },
      { cid: 'p2/audio', e: 't', v: 2 },
      { cid: 'p2/video', e: 't', ec: '("TRANSPORT_ERROR")', v: 2 },
    ]);
    await publication.close();
  });

  it('keeps a track’s connection error across a move', async () => {
    fakeClock();
    const { diagnostics, publication, track } = start({ events: ['t'], enabledKeys: ['cid', 'ec'] });
    const video = remoteTrack(diagnostics, 'p2/video', ['rooms', 'p2'], 'video');
    await vi.advanceTimersByTimeAsync(1_000);
    diagnostics.scope('relay').event('link', { status: 'reconnecting', error: 'x', code: 'TRANSPORT_ERROR' });
    video.reader.onSwitched({
      from: { namespace: ['rooms', 'p2'], track: 'video' },
      to: { namespace: ['rooms', 'p2'], track: 'video-low' },
      subscribed: { trackProperties: [] } as unknown as SubscribeOk,
    });
    await vi.advanceTimersByTimeAsync(29_000);
    expect(records(track.groups).map((record) => record.data)).toEqual([
      { cid: 'rooms/p2/video-low', e: 't', ec: '("TRANSPORT_ERROR")', v: 2 },
    ]);
    await publication.close();
  });

  it('gives a connection error from before any track to the tracks that come next, and not to later ones', async () => {
    fakeClock();
    const { diagnostics, publication, track } = start({ events: ['ps', 't'], enabledKeys: ['cid', 'ec'] });
    diagnostics.scope('relay').event('link', { status: 'reconnecting', error: 'x', code: 'TRANSPORT_ERROR' });
    remoteTrack(diagnostics, 'p2/audio', ['p2'], 'audio');
    const stats = audioSection(diagnostics, 'p2/audio');
    remoteTrack(diagnostics, 'p2/video', ['p2'], 'video');
    await vi.advanceTimersByTimeAsync(1_000);
    // Only the audio has a ps record; then a third track arrives.
    stats.playing = true;
    stats.playStarts = 1;
    await vi.advanceTimersByTimeAsync(1_000);
    remoteTrack(diagnostics, 'p3/video', ['p3'], 'video');
    await vi.advanceTimersByTimeAsync(28_000);
    expect(records(track.groups).map((record) => record.data)).toEqual([
      { cid: 'p2/audio', e: 'ps', ec: '("TRANSPORT_ERROR")', sta: 'p', v: 2 },
      { cid: 'p3/video', e: 'ps', sta: 's', v: 2 },
      { cid: 'p2/audio', e: 't', v: 2 },
      { cid: 'p2/video', e: 't', ec: '("TRANSPORT_ERROR")', v: 2 },
      { cid: 'p3/video', e: 't', v: 2 },
    ]);
    await publication.close();
  });

  it('says f for a failed want whose reader closed before its e record', async () => {
    fakeClock();
    const { diagnostics, publication, track } = start({ events: ['e'], enabledKeys: ['cid', 'sta', 'ec'] });
    const video = remoteTrack(diagnostics, 'p2/video', ['rooms', 'p2'], 'video');
    const relay = diagnostics.scope('relay');
    relay.event('want', { want: 'v', what: 'subscribed', namespace: 'rooms/p2', track: 'video' });
    await vi.advanceTimersByTimeAsync(1_000);
    // As an application does in onError: the reader goes with the want.
    relay.event('want', { want: 'v', what: 'error', error: 'x', code: 'NOT_FOUND' });
    video.reader.close();
    await settle();
    expect(records(track.groups).map((record) => record.data)).toEqual([
      { cid: 'rooms/p2/video', e: 'e', ec: '("NOT_FOUND")', sta: 'f', v: 2 },
    ]);
    await publication.close();
  });

  it('clears f when another want moves onto the failed track', async () => {
    fakeClock();
    const { diagnostics, publication, track } = start({ events: ['t'], enabledKeys: ['cid', 'sta'] });
    remoteTrack(diagnostics, 'p2/video', ['rooms', 'p2'], 'video');
    const relay = diagnostics.scope('relay');
    relay.event('want', { want: 'a', what: 'subscribed', namespace: 'rooms/p2', track: 'video' });
    relay.event('want', { want: 'a', what: 'error', error: 'x', code: 'NOT_FOUND' });
    relay.event('want', { want: 'b', what: 'subscribed', namespace: 'rooms/p2', track: 'video-low' });
    relay.event('want', { want: 'b', what: 'switched', from: 'rooms/p2/video-low', to: 'rooms/p2/video' });
    await vi.advanceTimersByTimeAsync(30_000);
    expect(records(track.groups).map((record) => record.data)).toEqual([
      { cid: 'rooms/p2/video', e: 't', sta: 's', v: 2 },
    ]);
    await publication.close();
  });

  it('stops on close', async () => {
    fakeClock();
    const { diagnostics, publication, track } = start({ events: ['t', 'b'] });
    await publication.close();
    diagnostics.event('page', { what: 'hidden' });
    await vi.advanceTimersByTimeAsync(60_000);
    expect(track.groups).toEqual([]);
  });
});

describe('followDiagnostics with onCmcd', () => {
  function fakeSubscriber() {
    const wants = new Map<string, { options: WantOptions; handlers: WantHandlers }>();
    return {
      wants,
      want(key: string, options: WantOptions, handlers: WantHandlers = {}) {
        wants.set(key, { options, handlers });
      },
      unwant(key: string) {
        wants.delete(key);
      },
      deliver(key: string, body: unknown) {
        const payload = new TextEncoder().encode(typeof body === 'string' ? body : JSON.stringify(body));
        wants.get(key)?.handlers.onObject?.({ groupId: 0, objectId: 0, payload } as MoqtObject);
      },
    };
  }

  it('wants diag.cmcd only with onCmcd, and delivers each object’s records', () => {
    const plain = fakeSubscriber();
    followDiagnostics(plain, { namespace: ['diag', 'p1'] }, { onEvents() {} });
    expect([...plain.wants.keys()]).toEqual(['diag/p1/diag.events', 'diag/p1/diag.stats']);

    const subscriber = fakeSubscriber();
    const delivered: CmcdRecord[][] = [];
    const unfollow = followDiagnostics(
      subscriber,
      { namespace: ['diag', 'p1'], generations: true },
      { onCmcd: (records) => delivered.push(records) },
    );
    expect(subscriber.wants.get('diag/p1/diag.cmcd')?.options).toEqual({
      namespace: ['diag', 'p1'],
      track: 'diag.cmcd',
      generations: true,
    });
    const record = { T: 1, data: { e: 't', v: 2 } };
    subscriber.deliver('diag/p1/diag.cmcd', [record, record]);
    subscriber.deliver('diag/p1/diag.cmcd', 'not json');
    subscriber.deliver('diag/p1/diag.cmcd', [{ T: 1, data: { v: 1 } }]);
    subscriber.deliver('diag/p1/diag.cmcd', []);
    expect(delivered).toEqual([[record, record]]);
    unfollow();
    expect(subscriber.wants.size).toBe(0);
  });
});

interface CmcdVectors {
  track: string;
  trackProperties: { type: number; value: number }[];
  bannedKeys: string[];
  cases: {
    name: string;
    options: {
      events: ('t' | 'ps' | 'e' | 'b')[];
      enabledKeys?: string[];
      sid: string;
      batchCount?: number;
      keys?: Record<string, unknown>;
    };
    readers: { scope: string; namespace: string[]; track: string; sequencer?: { late?: number; behind?: number } }[];
    events?: { scope: string; kind: string; fields: Record<string, unknown> }[];
    advanceMs: number;
    groups: string[];
  }[];
  malformed: unknown[];
}

/** spec/vectors/cmcd.json: the records both SDKs write and read, checked in each so the two cannot drift. */
describe('spec/vectors/cmcd.json', async () => {
  const vectors = JSON.parse(
    await readFile(new URL('../../spec/vectors/cmcd.json', import.meta.url), 'utf8'),
  ) as CmcdVectors;

  it('registers the track with its properties, and refuses each banned key', async () => {
    const { publisher, publication } = start();
    expect(DIAGNOSTICS_TRACKS.cmcd).toBe(vectors.track);
    expect(publisher.registered.get(vectors.track)?.trackProperties).toEqual(vectors.trackProperties);
    await publication.close();
    for (const banned of vectors.bannedKeys) {
      expect(() => publishCmcd(createDiagnostics(), fakePublisher(), { enabledKeys: [banned] })).toThrow(RangeError);
    }
  });

  it.each(vectors.cases)('writes the groups of $name', async ({ options, readers, events, advanceMs, groups }) => {
    fakeClock();
    const { keys: added, ...rest } = options;
    // In the vector, null leaves a key out: undefined here.
    const keys = added
      ? Object.fromEntries(Object.entries(added).map(([key, value]) => [key, value ?? undefined]))
      : undefined;
    const { diagnostics, publication, track } = start({
      ...rest,
      ...(keys ? { keys: () => keys as Record<string, CmcdValue | undefined> } : {}),
    });
    for (const reader of readers) {
      Object.assign(remoteTrack(diagnostics, reader.scope, reader.namespace, reader.track).sequencer.stats, {
        ...reader.sequencer,
      });
    }
    for (const event of events ?? []) diagnostics.scope(event.scope).event(event.kind, event.fields);
    await vi.advanceTimersByTimeAsync(advanceMs);
    expect(track.groups.map((group) => decoder.decode(group.objects[0]?.bytes))).toEqual(groups);
    await publication.close();
  });

  it.each(vectors.malformed.map((payload) => [JSON.stringify(payload), payload]))(
    'skips the malformed object %s',
    (_name, payload) => {
      const wants = new Map<string, WantHandlers>();
      const subscriber = {
        want(key: string, _options: WantOptions, handlers: WantHandlers = {}) {
          wants.set(key, handlers);
        },
        unwant(key: string) {
          wants.delete(key);
        },
      };
      const delivered: CmcdRecord[][] = [];
      followDiagnostics(subscriber, { namespace: ['diag', 'p1'] }, { onCmcd: (records) => delivered.push(records) });
      const bytes = new TextEncoder().encode(JSON.stringify(payload));
      wants.get('diag/p1/diag.cmcd')?.onObject?.({ groupId: 0, objectId: 0, payload: bytes } as MoqtObject);
      expect(delivered).toEqual([]);
    },
  );
});
