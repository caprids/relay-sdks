import { readFile } from 'node:fs/promises';
import type { KeyValuePair, MoqtObject } from '@caprid/moq-core';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { publisherTimeouts } from '../src/delivery-timeouts.js';
import {
  createDiagnostics,
  DIAGNOSTICS_TRACKS,
  type DiagnosticEvent,
  type DiagnosticsEventsObject,
  type DiagnosticsStatsObject,
  followDiagnostics,
  publishDiagnostics,
  watchPage,
} from '../src/diagnostics.js';
import type { RegisterTrackOptions, WantHandlers, WantOptions } from '../src/index.js';
import type { RelaySession } from '../src/relay-session.js';
import { superviseRelay } from '../src/supervised-relay.js';
import { SDK_VERSION } from '../src/version.js';
import { type RecordedGroup, settle, slotTrack } from './helpers/slot-track.js';
import { type FakeSession, fakeSession, until } from './helpers/supervision-fakes.js';

afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

const decoder = new TextDecoder();
const bodies = (groups: RecordedGroup[]) =>
  groups.flatMap((group) => group.objects.map((object) => JSON.parse(decoder.decode(object.bytes))));

/** A publisher whose tracks are slot tracks, by name, with the delivery timeouts their properties declare. */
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

/** A subscriber that records wants and lets a test deliver objects to them. */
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
      const payload =
        typeof body === 'string' ? new TextEncoder().encode(body) : new TextEncoder().encode(JSON.stringify(body));
      wants.get(key)?.handlers.onObject?.({ groupId: 0, objectId: 0, payload } as MoqtObject);
    },
  };
}

describe('createDiagnostics', () => {
  it('numbers events from 0, stamps them, and keeps the recorder’s own fields', () => {
    vi.useFakeTimers({ now: 1_000 });
    const diagnostics = createDiagnostics();
    const [start] = diagnostics.events();
    const first = diagnostics.event('link', { link: 'publisher', status: 'live' });
    vi.setSystemTime(1_500);
    const second = diagnostics.event('app.joined', { t: 0, seq: 99, kind: 'forged', who: 'p1' });
    expect(start).toMatchObject({ t: 1_000, seq: 0, kind: 'start' });
    expect(first).toEqual({ t: 1_000, seq: 1, kind: 'link', link: 'publisher', status: 'live' });
    expect(second).toEqual({ t: 1_500, seq: 2, kind: 'app.joined', who: 'p1' });
    expect(diagnostics.events()).toEqual([start, first, second]);
    expect(diagnostics.events(2)).toEqual([second]);
    expect(diagnostics.instance).toMatch(/^[0-9a-z]{12}$/);
    expect(createDiagnostics().instance).not.toBe(diagnostics.instance);
  });

  it('holds at most keepEvents, and nothing older than keepMs', () => {
    vi.useFakeTimers({ now: 0 });
    const diagnostics = createDiagnostics({ keepEvents: 3, keepMs: 10_000 });
    for (let i = 0; i < 5; i++) diagnostics.event('tick');
    // The start event (0) is held for the recorder's life, outside keepEvents.
    expect(diagnostics.events().map((event) => event.seq)).toEqual([0, 3, 4, 5]);
    vi.setSystemTime(10_001);
    diagnostics.event('tick');
    expect(diagnostics.events().map((event) => event.seq)).toEqual([0, 6]);
  });

  it('tells listeners each event, survives one that throws, and stops one that unlistens', () => {
    const error = vi.spyOn(console, 'error').mockImplementation(() => {});
    const diagnostics = createDiagnostics();
    const heard: string[] = [];
    diagnostics.listen(() => {
      throw new Error('listener bug');
    });
    const stop = diagnostics.listen((event) => heard.push(event.kind));
    diagnostics.event('a');
    stop();
    diagnostics.event('b');
    expect(heard).toEqual(['a']);
    expect(error).toHaveBeenCalledTimes(2);
  });

  it('snapshots every section by name; a replaced section stays, a throwing one reads its error', () => {
    const diagnostics = createDiagnostics();
    const removeOld = diagnostics.section('send', () => ({ old: true }));
    diagnostics.section('send', () => ({ objects: 3 }));
    removeOld();
    diagnostics.section('broken', () => {
      throw new Error('gone');
    });
    expect(diagnostics.snapshot()).toEqual({ send: { objects: 3 }, broken: { error: 'gone' } });
  });

  it('scopes events and sections under a name, sharing one sequence and one snapshot', () => {
    const diagnostics = createDiagnostics();
    const roster = diagnostics.scope('roster');
    const audio = diagnostics.scope('p2').scope('audio');
    diagnostics.event('app.joined');
    roster.event('link', { status: 'live', source: 'forged' });
    audio.event('audio-dropout', { ms: 400 });
    expect(diagnostics.events().map((event) => [event.seq, event.source, event.kind])).toEqual([
      [0, undefined, 'start'],
      [1, undefined, 'app.joined'],
      [2, 'roster', 'link'],
      [3, 'p2/audio', 'audio-dropout'],
    ]);
    expect(roster.events()).toHaveLength(4);
    expect(roster.instance).toBe(diagnostics.instance);
    audio.section('sequencer', () => ({ late: 1 }));
    roster.section('link', () => ({ status: 'live' }));
    expect(diagnostics.snapshot()).toEqual({ 'p2/audio.sequencer': { late: 1 }, 'roster.link': { status: 'live' } });
    expect(roster.snapshot()).toEqual(diagnostics.snapshot());
    expect(() => diagnostics.scope('')).toThrow(TypeError);
  });

  it('checks its arguments', () => {
    expect(() => createDiagnostics({ keepMs: 0 })).toThrow(RangeError);
    expect(() => createDiagnostics({ keepEvents: 1.5 })).toThrow(RangeError);
    const diagnostics = createDiagnostics();
    expect(() => diagnostics.event('')).toThrow(TypeError);
    expect(() => diagnostics.event('x', null as never)).toThrow(TypeError);
    expect(() => diagnostics.section('', () => 0)).toThrow(TypeError);
    expect(() => diagnostics.listen(3 as never)).toThrow(TypeError);
  });
});

describe('the start event', () => {
  it('names the SDK, the app and its build, the browser by its client hints, and whether it has WebTransport', () => {
    vi.stubGlobal('navigator', {
      userAgent: 'Mozilla/5.0 (Macintosh) Chrome/131.0.0.0',
      userAgentData: {
        brands: [
          { brand: 'Not_A Brand', version: '8' },
          { brand: 'Chromium', version: '131' },
          { brand: 'Google Chrome', version: '131' },
        ],
        platform: 'macOS',
        mobile: false,
      },
    });
    vi.stubGlobal('WebTransport', class {});
    const diagnostics = createDiagnostics({ app: { name: 'huddle', build: '4f2a9c1' } });
    expect(diagnostics.events()[0]).toEqual({
      t: expect.any(Number),
      seq: 0,
      kind: 'start',
      sdk: SDK_VERSION,
      app: 'huddle',
      build: '4f2a9c1',
      brands: ['Chromium 131', 'Google Chrome 131'],
      platform: 'macOS',
      mobile: false,
      node: process.versions.node,
      webTransport: true,
    });
  });

  it('falls back to the user agent without client hints, and is held for the recorder’s life', () => {
    vi.useFakeTimers({ now: 0 });
    vi.stubGlobal('navigator', { userAgent: 'Mozilla/5.0 (iPhone) Version/18.4 Mobile Safari/604.1' });
    vi.stubGlobal('WebTransport', undefined);
    const diagnostics = createDiagnostics({ keepEvents: 1, keepMs: 1_000 });
    const [start] = diagnostics.events();
    expect(start).toMatchObject({ kind: 'start', userAgent: expect.stringContaining('iPhone'), webTransport: false });
    expect(start).not.toHaveProperty('app');
    vi.setSystemTime(60_000);
    diagnostics.event('a');
    diagnostics.event('b');
    expect(diagnostics.events().map((event) => event.kind)).toEqual(['start', 'b']);
  });

  it('checks the app option', () => {
    expect(() => createDiagnostics({ app: { name: '' } })).toThrow(TypeError);
    expect(() => createDiagnostics({ app: { name: 'x', build: 3 as never } })).toThrow(TypeError);
    expect(() => createDiagnostics({ app: 'x' as never })).toThrow(TypeError);
  });
});

describe('watchPage', () => {
  /** A document, window and network connection a test drives. */
  function page(visibilityState: 'visible' | 'hidden' = 'visible') {
    const document = Object.assign(new EventTarget(), { visibilityState });
    const window = new EventTarget();
    const connection = Object.assign(new EventTarget(), { effectiveType: '4g', rtt: 50, downlink: 10 });
    vi.stubGlobal('document', document);
    vi.stubGlobal('addEventListener', window.addEventListener.bind(window));
    vi.stubGlobal('removeEventListener', window.removeEventListener.bind(window));
    vi.stubGlobal('navigator', { onLine: true, connection });
    const pageEvent = (type: string, fields: Record<string, unknown> = {}) =>
      window.dispatchEvent(Object.assign(new Event(type), fields));
    return { document, window: { dispatch: pageEvent }, connection };
  }

  it('records visibility, freezes, the back/forward cache, going offline and network changes', () => {
    vi.useFakeTimers({ now: 0 });
    const { document, window, connection } = page();
    const diagnostics = createDiagnostics();
    const unwatch = watchPage(diagnostics);
    document.visibilityState = 'hidden';
    document.dispatchEvent(new Event('visibilitychange'));
    vi.advanceTimersByTime(4_000);
    document.dispatchEvent(new Event('freeze'));
    document.dispatchEvent(new Event('resume'));
    document.visibilityState = 'visible';
    document.dispatchEvent(new Event('visibilitychange'));
    window.dispatch('pagehide', { persisted: true });
    window.dispatch('pageshow', { persisted: true });
    window.dispatch('offline');
    connection.effectiveType = '2g';
    connection.rtt = 900;
    connection.downlink = 0.2;
    connection.dispatchEvent(new Event('change'));
    expect(
      diagnostics
        .events()
        .filter((event) => event.kind === 'page')
        .map(({ t: _t, seq: _seq, kind: _kind, ...fields }) => fields),
    ).toEqual([
      { what: 'hidden' },
      { what: 'freeze' },
      { what: 'resume' },
      { what: 'visible' },
      { what: 'pagehide', persisted: true },
      { what: 'pageshow', persisted: true },
      { what: 'offline' },
      { what: 'connection', effectiveType: '2g', rttMs: 900, downlinkMbps: 0.2 },
    ]);
    document.visibilityState = 'hidden';
    document.dispatchEvent(new Event('visibilitychange'));
    vi.advanceTimersByTime(1_000);
    expect(diagnostics.snapshot()['page']).toEqual({
      visibility: 'hidden',
      hiddenMs: 5_000,
      freezes: 1,
      online: true,
      effectiveType: '2g',
      rttMs: 900,
      downlinkMbps: 0.2,
    });
    unwatch();
    window.dispatch('online');
    expect(diagnostics.snapshot()).toEqual({});
    expect(diagnostics.events().some((event) => event['what'] === 'online')).toBe(false);
  });

  it('counts a page hidden from the start, and does nothing where there is no document', () => {
    vi.useFakeTimers({ now: 0 });
    page('hidden');
    const diagnostics = createDiagnostics();
    watchPage(diagnostics);
    vi.advanceTimersByTime(2_000);
    expect(diagnostics.snapshot()['page']).toMatchObject({ visibility: 'hidden', hiddenMs: 2_000, freezes: 0 });
    vi.stubGlobal('document', undefined);
    const bare = createDiagnostics();
    watchPage(bare)();
    expect(bare.snapshot()).toEqual({});
  });
});

describe('publishDiagnostics', () => {
  it('sends nothing without demand, then the held events first and each new event live', async () => {
    const publisher = fakePublisher({ demand: false });
    const diagnostics = createDiagnostics();
    diagnostics.event('before');
    const publication = publishDiagnostics(diagnostics, publisher);
    const events = publisher.tracks.get(DIAGNOSTICS_TRACKS.events);
    diagnostics.event('unwatched');
    await settle();
    expect(events?.groups).toEqual([]);

    events?.demand(true);
    await settle();
    diagnostics.event('live', { n: 1 });
    await settle();
    const sent = bodies(events?.groups ?? []) as DiagnosticsEventsObject[];
    expect(sent.map((body) => [body.backlog ?? false, body.events.map((event) => event.kind)])).toEqual([
      [true, ['start', 'before', 'unwatched']],
      [false, ['live']],
    ]);
    expect(sent.every((body) => body.instance === diagnostics.instance)).toBe(true);
    await publication.close();
  });

  it('replays again for a replacement relay subscription, in chunks of 200 events', async () => {
    const publisher = fakePublisher();
    const diagnostics = createDiagnostics();
    for (let i = 0; i < 250; i++) diagnostics.event('tick');
    const publication = publishDiagnostics(diagnostics, publisher);
    const events = publisher.tracks.get(DIAGNOSTICS_TRACKS.events);
    await settle();
    events?.demand(true);
    await settle(60);
    const sizes = (bodies(events?.groups ?? []) as DiagnosticsEventsObject[]).map((body) => body.events.length);
    // The recorder's start event and the 250 ticks.
    expect(sizes).toEqual([200, 51, 200, 51]);
    await publication.close();
  });

  it('holds back an event recorded as demand arrives, so the replay carries it first', async () => {
    const publisher = fakePublisher({ demand: false });
    const diagnostics = createDiagnostics();
    diagnostics.event('before');
    const publication = publishDiagnostics(diagnostics, publisher);
    const events = publisher.tracks.get(DIAGNOSTICS_TRACKS.events);
    await settle();
    events?.demand(true);
    // Before the publisher has seen the new demand: the track already has it, the replay has not gone out.
    diagnostics.event('racing');
    await settle();
    diagnostics.event('after');
    await settle();
    const sent = bodies(events?.groups ?? []) as DiagnosticsEventsObject[];
    expect(sent.map((body) => [body.backlog ?? false, body.events.map((event) => event.kind)])).toEqual([
      [true, ['start', 'before', 'racing']],
      [false, ['after']],
    ]);
    await publication.close();
  });

  it('replays a large hold in at most 32 objects, starting from the oldest event', async () => {
    const publisher = fakePublisher();
    const diagnostics = createDiagnostics({ keepEvents: 20_000 });
    for (let i = 0; i < 20_000; i++) diagnostics.event('tick');
    const publication = publishDiagnostics(diagnostics, publisher);
    await settle(1_000);
    const sent = bodies(publisher.tracks.get(DIAGNOSTICS_TRACKS.events)?.groups ?? []) as DiagnosticsEventsObject[];
    expect(sent.length).toBeLessThanOrEqual(32);
    expect(sent[0]?.events[0]?.kind).toBe('start');
    expect(sent[0]?.events[1]?.seq).toBe(1);
    expect(sent.reduce((total, body) => total + body.events.length, 0)).toBe(20_001);
    await publication.close();
  });

  it('sends a snapshot of every section each interval while diag.stats has demand', async () => {
    vi.useFakeTimers({ now: 5_000 });
    const publisher = fakePublisher();
    const diagnostics = createDiagnostics();
    let n = 0;
    diagnostics.section('counter', () => ({ n: ++n }));
    const publication = publishDiagnostics(diagnostics, publisher, { statsIntervalMs: 1_000 });
    const stats = publisher.tracks.get(DIAGNOSTICS_TRACKS.stats);
    await vi.advanceTimersByTimeAsync(2_000);
    stats?.demand(false);
    await vi.advanceTimersByTimeAsync(3_000);
    const sent = bodies(stats?.groups ?? []) as DiagnosticsStatsObject[];
    expect(sent).toEqual([
      { instance: diagnostics.instance, t: 6_000, stats: { counter: { n: 1 } } },
      { instance: diagnostics.instance, t: 7_000, stats: { counter: { n: 2 } } },
    ]);
    await publication.close();
  });

  it('stops on close: no more objects, and both tracks closed', async () => {
    const publisher = fakePublisher();
    const diagnostics = createDiagnostics();
    const publication = publishDiagnostics(diagnostics, publisher);
    await settle();
    await publication.close();
    await publication.close();
    const events = publisher.tracks.get(DIAGNOSTICS_TRACKS.events);
    const before = events?.groups.length;
    diagnostics.event('after');
    await settle();
    expect(events?.groups.length).toBe(before);
    expect(events?.writer.closed).toBe(true);
    expect(publisher.tracks.get(DIAGNOSTICS_TRACKS.stats)?.writer.closed).toBe(true);
  });

  it('checks the stats interval', () => {
    expect(() => publishDiagnostics(createDiagnostics(), fakePublisher(), { statsIntervalMs: 0 })).toThrow(RangeError);
  });

  it('registers both tracks behind media, and gives stats a delivery timeout of two intervals', async () => {
    const publisher = fakePublisher();
    const publication = publishDiagnostics(createDiagnostics(), publisher);
    expect(publisher.registered.get(DIAGNOSTICS_TRACKS.events)?.trackProperties).toEqual([{ type: 0x0e, value: 224 }]);
    expect(publisher.registered.get(DIAGNOSTICS_TRACKS.stats)?.trackProperties).toEqual([
      { type: 0x0e, value: 240 },
      { type: 0x02, value: 2_000 },
    ]);
    await publication.close();

    const custom = fakePublisher();
    const other = publishDiagnostics(createDiagnostics(), custom, {
      statsIntervalMs: 5_000,
      eventsPriority: 128,
      statsPriority: 255,
    });
    expect(custom.registered.get(DIAGNOSTICS_TRACKS.events)?.trackProperties).toEqual([{ type: 0x0e, value: 128 }]);
    expect(custom.registered.get(DIAGNOSTICS_TRACKS.stats)?.trackProperties).toEqual([
      { type: 0x0e, value: 255 },
      { type: 0x02, value: 10_000 },
    ]);
    await other.close();
  });

  it('checks the priorities', () => {
    const publish = (options: object) => () => publishDiagnostics(createDiagnostics(), fakePublisher(), options);
    expect(publish({ eventsPriority: 256 })).toThrow(RangeError);
    expect(publish({ statsPriority: -1 })).toThrow(RangeError);
    expect(publish({ statsPriority: 1.5 })).toThrow(RangeError);
    expect(publish({ eventsPriority: '1' })).toThrow(TypeError);
  });

  it('drops a snapshot the transport has not taken within two intervals, and sends the next', async () => {
    vi.useFakeTimers({ now: 0 });
    const publisher = fakePublisher();
    const diagnostics = createDiagnostics();
    let n = 0;
    diagnostics.section('counter', () => ({ n: ++n }));
    const publication = publishDiagnostics(diagnostics, publisher, { statsIntervalMs: 1_000 });
    const stats = publisher.tracks.get(DIAGNOSTICS_TRACKS.stats);
    stats?.stallOpen();
    // Snapshot 1 waits for its stream from 1 s and expires at 3 s. Only the newest snapshot waits behind it, and one
    // queued over two intervals is dropped before it is served.
    await vi.advanceTimersByTimeAsync(3_500);
    stats?.release();
    await vi.advanceTimersByTimeAsync(1_000);
    const sent = (bodies(stats?.groups ?? []) as DiagnosticsStatsObject[]).map((body) => body.stats['counter']);
    expect(sent).not.toContainEqual({ n: 1 });
    expect(sent.at(-1)).toEqual({ n: 4 });
    expect(sent.length).toBeLessThanOrEqual(3);

    // Behind a stream that never opens, each snapshot's own age drops it: nothing older than two intervals goes out.
    stats?.stallOpen();
    await vi.advanceTimersByTimeAsync(10_000);
    stats?.release();
    const before = stats?.groups.length ?? 0;
    await vi.advanceTimersByTimeAsync(500);
    const late = (bodies(stats?.groups ?? []) as DiagnosticsStatsObject[]).slice(before);
    expect(late.every((body) => Date.now() - body.t <= 2_500)).toBe(true);
    await publication.close();
  });

  it('replaces an event or a section JSON cannot encode, and keeps publishing', async () => {
    const publisher = fakePublisher();
    const diagnostics = createDiagnostics();
    diagnostics.section('good', () => ({ n: 1 }));
    diagnostics.section('bad', () => ({ n: 1n }));
    const publication = publishDiagnostics(diagnostics, publisher, { statsIntervalMs: 10 });
    const events = publisher.tracks.get(DIAGNOSTICS_TRACKS.events);
    await settle();
    diagnostics.event('app.bad', { n: 2n });
    diagnostics.event('app.good', { n: 2 });
    await settle();
    const sent = bodies(events?.groups ?? []) as DiagnosticsEventsObject[];
    expect(sent.flatMap((body) => body.events)).toEqual([
      expect.objectContaining({ seq: 0, kind: 'start' }),
      expect.objectContaining({ seq: 1, kind: 'app.bad', error: 'not encodable as JSON' }),
      expect.objectContaining({ seq: 2, kind: 'app.good', n: 2 }),
    ]);
    await until(() => (publisher.tracks.get(DIAGNOSTICS_TRACKS.stats)?.groups.length ?? 0) > 0);
    const [snapshot] = bodies(publisher.tracks.get(DIAGNOSTICS_TRACKS.stats)?.groups ?? []) as DiagnosticsStatsObject[];
    expect(snapshot?.stats).toEqual({ good: { n: 1 }, bad: { error: 'not encodable as JSON' } });
    await publication.close();
  });

  it('sends a number that is not finite as null', async () => {
    const publisher = fakePublisher();
    const diagnostics = createDiagnostics();
    diagnostics.section('rates', () => ({ kbps: Number.NaN, n: 1 }));
    const publication = publishDiagnostics(diagnostics, publisher, { statsIntervalMs: 10 });
    await settle();
    diagnostics.event('app.rate', { kbps: Number.POSITIVE_INFINITY, n: 2 });
    await settle();
    const events = bodies(publisher.tracks.get(DIAGNOSTICS_TRACKS.events)?.groups ?? []) as DiagnosticsEventsObject[];
    expect(events.flatMap((body) => body.events).at(-1)).toMatchObject({ kind: 'app.rate', kbps: null, n: 2 });
    await until(() => (publisher.tracks.get(DIAGNOSTICS_TRACKS.stats)?.groups.length ?? 0) > 0);
    const [snapshot] = bodies(publisher.tracks.get(DIAGNOSTICS_TRACKS.stats)?.groups ?? []) as DiagnosticsStatsObject[];
    expect(snapshot?.stats).toEqual({ rates: { kbps: null, n: 1 } });
    await publication.close();
  });

  it('drops a source JSON cannot encode from the stand-in, and keeps replaying', async () => {
    const publisher = fakePublisher();
    const diagnostics = createDiagnostics();
    // The root recorder keeps a `source` the application gives, whatever its type.
    diagnostics.event('app.bad', { source: 1n });
    const publication = publishDiagnostics(diagnostics, publisher);
    const events = publisher.tracks.get(DIAGNOSTICS_TRACKS.events);
    await settle();
    diagnostics.event('app.bad', { source: 2n, n: 1 });
    diagnostics.event('app.good');
    await settle();
    // A replacement relay subscription: the replay carries all four.
    events?.demand(true);
    await settle();
    const sent = (bodies(events?.groups ?? []) as DiagnosticsEventsObject[]).map((body) =>
      body.events.map(({ seq, kind, source, error }) => ({ seq, kind, source, error })),
    );
    const standIn = { kind: 'app.bad', source: undefined, error: 'not encodable as JSON' };
    expect(sent).toEqual([
      [
        { seq: 0, kind: 'start' },
        { seq: 1, ...standIn },
      ],
      [{ seq: 2, ...standIn }],
      [{ seq: 3, kind: 'app.good' }],
      [
        { seq: 0, kind: 'start' },
        { seq: 1, ...standIn },
        { seq: 2, ...standIn },
        { seq: 3, kind: 'app.good' },
      ],
    ]);
    await publication.close();
  });
});

describe('followDiagnostics', () => {
  const event = (seq: number, kind = 'tick'): DiagnosticEvent => ({ t: 1_000 + seq, seq, kind });

  it('wants both tracks under the key, following generations, with the events parameters', () => {
    const subscriber = fakeSubscriber();
    const parameters = { subscriberPriority: 200 };
    followDiagnostics(subscriber, { namespace: ['room', 'p1'], generations: true, eventsParameters: parameters }, {});
    expect([...subscriber.wants.keys()]).toEqual(['room/p1/diag.events', 'room/p1/diag.stats']);
    expect(subscriber.wants.get('room/p1/diag.events')?.options).toEqual({
      namespace: ['room', 'p1'],
      track: 'diag.events',
      generations: true,
      parameters,
    });
    expect(subscriber.wants.get('room/p1/diag.stats')?.options).toEqual({
      namespace: ['room', 'p1'],
      track: 'diag.stats',
      generations: true,
    });
  });

  it('delivers each event once per recorder, across replays, and skips what does not parse', () => {
    const subscriber = fakeSubscriber();
    const delivered: [string, boolean, number[]][] = [];
    followDiagnostics(
      subscriber,
      { namespace: ['p1'], key: 'p1' },
      { onEvents: (events, info) => delivered.push([info.instance, info.backlog, events.map((e) => e.seq)]) },
    );
    subscriber.deliver('p1/diag.events', { instance: 'a', events: [event(2)] });
    subscriber.deliver('p1/diag.events', { instance: 'a', backlog: true, events: [event(0), event(1), event(2)] });
    subscriber.deliver('p1/diag.events', { instance: 'a', events: [event(2)] });
    subscriber.deliver('p1/diag.events', { instance: 'b', events: [event(0)] });
    subscriber.deliver('p1/diag.events', 'not json');
    subscriber.deliver('p1/diag.events', { instance: 'a', events: [{ seq: 'x' }] });
    expect(delivered).toEqual([
      ['a', false, [2]],
      ['a', true, [0, 1]],
      ['b', false, [0]],
    ]);
  });

  it('delivers stats objects, and unwants both tracks when unfollowed', () => {
    const subscriber = fakeSubscriber();
    const stats: DiagnosticsStatsObject[] = [];
    const unfollow = followDiagnostics(subscriber, { namespace: ['p1'] }, { onStats: (body) => stats.push(body) });
    const body = { instance: 'a', t: 7, stats: { send: { objects: 1 } } };
    subscriber.deliver('p1/diag.stats', body);
    subscriber.deliver('p1/diag.stats', { instance: 'a' });
    expect(stats).toEqual([body]);
    unfollow();
    expect(subscriber.wants.size).toBe(0);
  });

  it('reads what publishDiagnostics writes', async () => {
    const publisher = fakePublisher();
    const diagnostics = createDiagnostics();
    diagnostics.event('link', { link: 'subscriber', status: 'live' });
    const publication = publishDiagnostics(diagnostics, publisher);
    await settle();
    diagnostics.event('want', { want: 'p2/audio', what: 'subscribed' });
    await settle();
    const subscriber = fakeSubscriber();
    const kinds: string[] = [];
    followDiagnostics(
      subscriber,
      { namespace: ['p1'] },
      { onEvents: (events) => kinds.push(...events.map((e) => e.kind)) },
    );
    for (const group of publisher.tracks.get(DIAGNOSTICS_TRACKS.events)?.groups ?? []) {
      for (const object of group.objects) {
        subscriber.wants.get('p1/diag.events')?.handlers.onObject?.({ payload: object.bytes } as MoqtObject);
      }
    }
    expect(kinds).toEqual(['start', 'link', 'want']);
    await publication.close();
  });
  it('lets a playback-only client publish its diagnostics on a diag path of its own, and a collector follow it', async () => {
    const fast = { initialDelayMs: 0, maxDelayMs: 0 };
    const relay = async (diagnostics?: ReturnType<typeof createDiagnostics>) => {
      const connections: FakeSession[] = [];
      const supervised = await superviseRelay(
        async () => {
          const session = fakeSession();
          connections.push(session);
          return session as unknown as RelaySession;
        },
        { url: 'https://relay.example.com/huddle', reconnect: fast, ...(diagnostics ? { diagnostics } : {}) },
      );
      return { supervised, connections };
    };
    // The viewer reads one participant's audio and publishes no media: only its diagnostics, under the path its
    // token grants (`put: ["diag/huddle/<room>/<pid>"]`).
    const diagnostics = createDiagnostics({ app: { name: 'huddle', build: 'test' } });
    const viewer = await relay(diagnostics);
    const collector = await relay();
    const diagPath = ['diag', 'huddle', 'r1', 'c7k2'];
    try {
      viewer.supervised.want('p2/audio', { namespace: ['rooms', 'r1', 'p', 'p2'], track: 'audio' });
      await until(() => viewer.connections[0]!.subscriptions.length === 1, 'the media want');
      viewer.connections[0]!.subscriptions[0]!.accept();
      const publication = publishDiagnostics(diagnostics, viewer.supervised.publish(diagPath));
      const generation = viewer.supervised.generation!;
      const served = viewer.connections[0]!.publications.get(`${diagPath.join('/')}/${generation}`)!;
      // Only the two diag tracks are published: no media.
      expect([...served.tracks.keys()]).toEqual([DIAGNOSTICS_TRACKS.events, DIAGNOSTICS_TRACKS.stats]);
      served.tracks.get(DIAGNOSTICS_TRACKS.events)!.setDemand(true);
      await until(() => served.tracks.get(DIAGNOSTICS_TRACKS.events)!.writes.length === 1, 'the replay');

      const seen: DiagnosticEvent[] = [];
      const unfollow = followDiagnostics(
        collector.supervised,
        { namespace: diagPath, generations: true },
        { onEvents: (events) => seen.push(...events) },
      );
      await until(() => collector.connections[0]!.discoveries.length > 0, 'discovery');
      for (const discovery of collector.connections[0]!.discoveries) {
        discovery.push({ type: 'announced', namespace: [...diagPath, generation] } as never);
      }
      await until(() => collector.connections[0]!.subscriptions.length === 2, 'both tracks wanted');
      const subscription = collector.connections[0]!.subscriptions.find(
        (sub) => sub.options.track === DIAGNOSTICS_TRACKS.events,
      )!;
      expect(subscription.options.namespace).toEqual([...diagPath, generation]);
      subscription.accept();
      for (const [groupId, payload] of served.tracks.get(DIAGNOSTICS_TRACKS.events)!.writes.entries()) {
        subscription.handlers.onObject?.({ groupId, objectId: 0, status: 'normal', payload } as MoqtObject);
      }
      // Which bundle, which relay, what it read and what it published.
      expect(seen.map((event) => [event.kind, event['what'] ?? event['outcome'] ?? event['status']])).toEqual([
        ['start', undefined],
        ['dial', 'ok'],
        ['link', 'live'],
        ['generation', undefined],
        ['want', 'subscribed'],
        ['publication', 'published'],
      ]);
      expect(seen[0]).toMatchObject({ app: 'huddle', build: 'test', sdk: SDK_VERSION });
      expect(seen[4]).toMatchObject({ source: 'relay', namespace: 'rooms/r1/p/p2', track: 'audio' });
      expect(seen[5]).toMatchObject({ source: 'relay', namespace: 'diag/huddle/r1/c7k2' });
      unfollow();
      await publication.close();
    } finally {
      await viewer.supervised.close();
      await collector.supervised.close();
    }
  });

  it('publishes on a supervised relay’s publication and follows on another supervised relay', async () => {
    const fast = { initialDelayMs: 0, maxDelayMs: 0 };
    const relay = async () => {
      const connections: FakeSession[] = [];
      const supervised = await superviseRelay(
        async () => {
          const session = fakeSession();
          connections.push(session);
          return session as unknown as RelaySession;
        },
        { url: 'https://relay.example.com/moq', reconnect: fast },
      );
      return { supervised, connections };
    };
    const alice = await relay();
    const bob = await relay();
    try {
      const diagnostics = createDiagnostics();
      diagnostics.event('link', { link: 'relay', status: 'live' });
      const publication = publishDiagnostics(diagnostics, alice.supervised.publish(['p', 'alice']));
      const generation = alice.supervised.generation!;
      const served = alice.connections[0]!.publications.get(`p/alice/${generation}`)!;
      expect([...served.tracks.keys()]).toEqual([DIAGNOSTICS_TRACKS.events, DIAGNOSTICS_TRACKS.stats]);
      served.tracks.get(DIAGNOSTICS_TRACKS.events)!.setDemand(true);
      await until(() => served.tracks.get(DIAGNOSTICS_TRACKS.events)!.writes.length === 1, 'the replay');
      diagnostics.event('want', { want: 'p/bob/audio', what: 'subscribed' });
      await until(() => served.tracks.get(DIAGNOSTICS_TRACKS.events)!.writes.length === 2, 'the live event');

      const kinds: string[] = [];
      const unfollow = followDiagnostics(
        bob.supervised,
        { namespace: ['p', 'alice'], generations: true },
        { onEvents: (events) => kinds.push(...events.map((event) => event.kind)) },
      );
      // generations: true discovers the newest generation under the root before it subscribes.
      await until(() => bob.connections[0]!.discoveries.length > 0, 'discovery');
      for (const discovery of bob.connections[0]!.discoveries) {
        discovery.push({ type: 'announced', namespace: ['p', 'alice', generation] } as never);
      }
      await until(() => bob.connections[0]!.subscriptions.length === 2, 'both tracks wanted');
      const subscription = bob.connections[0]!.subscriptions.find(
        (sub) => sub.options.track === DIAGNOSTICS_TRACKS.events,
      )!;
      expect(subscription.options.namespace).toEqual(['p', 'alice', generation]);
      subscription.accept();
      // Deliver what alice wrote twice, as a replacement subscription's replay would: each event arrives once.
      const writes = served.tracks.get(DIAGNOSTICS_TRACKS.events)!.writes;
      for (const [groupId, payload] of [...writes, ...writes].entries()) {
        subscription.handlers.onObject?.({ groupId, objectId: 0, status: 'normal', payload } as MoqtObject);
      }
      expect(kinds).toEqual(['start', 'link', 'want']);
      unfollow();
      await publication.close();
    } finally {
      await alice.supervised.close();
      await bob.supervised.close();
    }
  });
});

/** spec/vectors/diagnostics.json: the wire both SDKs write and read, checked in each so the two cannot drift. */
describe('spec/vectors/diagnostics.json', async () => {
  const vectors = JSON.parse(
    await readFile(new URL('../../spec/vectors/diagnostics.json', import.meta.url), 'utf8'),
  ) as DiagnosticsVectors;
  /** A vector's "$unencodable" placeholder, as a value TypeScript's JSON refuses. */
  const native = (value: unknown): unknown =>
    value === '$unencodable'
      ? 1n
      : typeof value === 'object' && value !== null
        ? Object.fromEntries(Object.entries(value).map(([name, item]) => [name, native(item)]))
        : value;

  it('names the tracks and gives them their properties', async () => {
    expect(DIAGNOSTICS_TRACKS).toEqual(vectors.tracks);
    const publisher = fakePublisher();
    const publication = publishDiagnostics(createDiagnostics(), publisher);
    for (const [track, properties] of Object.entries(vectors.trackProperties)) {
      expect(publisher.registered.get(track)?.trackProperties).toEqual(properties);
    }
    await publication.close();
  });

  it.each(vectors.replay.cases)(
    'replays $held held events in objects of $objects.0 or more',
    async ({ held, objects }) => {
      const publisher = fakePublisher();
      const diagnostics = createDiagnostics({ keepEvents: held });
      for (let i = 1; i < held; i++) diagnostics.event('tick');
      const publication = publishDiagnostics(diagnostics, publisher);
      const track = publisher.tracks.get(DIAGNOSTICS_TRACKS.events);
      await until(() => (track?.groups.length ?? 0) >= objects.length, 'the replay');
      await settle();
      const sent = bodies(publisher.tracks.get(DIAGNOSTICS_TRACKS.events)?.groups ?? []) as DiagnosticsEventsObject[];
      expect(sent.map((body) => body.events.length)).toEqual(objects);
      expect(sent.every((body) => body.backlog === true)).toBe(true);
      await publication.close();
    },
  );

  it('starts with the fields its runtime gives, and the app', () => {
    const [start] = createDiagnostics({ app: vectors.start.app }).events();
    const own = Object.keys(start ?? {}).filter((name) => !['t', 'seq', 'kind', 'app', 'build'].includes(name));
    expect(own.sort()).toEqual([...vectors.start.typescript.node].sort());
    expect(start).toMatchObject({ seq: 0, kind: 'start', app: vectors.start.app.name, build: vectors.start.app.build });
  });

  it('stands an error in for an event or a section JSON cannot encode', async () => {
    const publisher = fakePublisher();
    const diagnostics = createDiagnostics();
    for (const [name, value] of Object.entries(vectors.unencodable.sections)) {
      diagnostics.section(name, () => native(value));
    }
    const publication = publishDiagnostics(diagnostics, publisher, { statsIntervalMs: 10 });
    await settle();
    const { scope, kind, fields } = vectors.unencodable.event;
    diagnostics.scope(scope).event(kind, native(fields) as Record<string, unknown>);
    const root = vectors.unencodable.rootEvent;
    diagnostics.event(root.kind, native(root.fields) as Record<string, unknown>);
    await settle();
    const sent = (bodies(publisher.tracks.get(DIAGNOSTICS_TRACKS.events)?.groups ?? []) as DiagnosticsEventsObject[])
      .flatMap((body) => body.events)
      .filter((event) => event.seq > 0);
    expect(sent).toEqual([
      { t: expect.any(Number), seq: 1, ...vectors.unencodable.sent },
      { t: expect.any(Number), seq: 2, ...vectors.unencodable.rootSent },
    ]);
    await until(() => (publisher.tracks.get(DIAGNOSTICS_TRACKS.stats)?.groups.length ?? 0) > 0);
    const [snapshot] = bodies(publisher.tracks.get(DIAGNOSTICS_TRACKS.stats)?.groups ?? []) as DiagnosticsStatsObject[];
    expect(snapshot?.stats).toEqual(vectors.unencodable.stats);
    await publication.close();
  });

  it('reads the example objects, and each event of a recorder once', () => {
    const subscriber = fakeSubscriber();
    const delivered: { instance: string; backlog: boolean; seqs: number[] }[] = [];
    const stats: DiagnosticsStatsObject[] = [];
    followDiagnostics(
      subscriber,
      { namespace: ['p1'] },
      {
        onEvents: (events, info) => delivered.push({ ...info, seqs: events.map((event) => event.seq) }),
        onStats: (body) => stats.push(body),
      },
    );
    for (const payload of vectors.follow.objects) subscriber.deliver('p1/diag.events', payload);
    expect(delivered).toEqual(vectors.follow.delivered);

    delivered.length = 0;
    for (const payload of [vectors.objects.eventsWithBacklog, vectors.objects.eventsLive]) {
      subscriber.deliver('p1/diag.events', payload);
    }
    const python = JSON.parse(vectors.start.pythonEvent) as DiagnosticEvent;
    subscriber.deliver('p1/diag.events', { instance: 'py', backlog: true, events: [python] });
    expect(delivered).toEqual([
      { instance: 'k3v9x0q2m7ab', backlog: true, seqs: [0, 1, 2] },
      { instance: 'k3v9x0q2m7ab', backlog: false, seqs: [3] },
      { instance: 'py', backlog: true, seqs: [0] },
    ]);
    subscriber.deliver('p1/diag.stats', vectors.objects.stats);
    expect(stats).toEqual([JSON.parse(vectors.objects.stats)]);
  });

  it.each(Object.entries(vectors.malformed))('skips what is not a %s object', (track, payloads) => {
    const subscriber = fakeSubscriber();
    const got: unknown[] = [];
    followDiagnostics(
      subscriber,
      { namespace: ['p1'] },
      { onEvents: (events) => got.push(events), onStats: (body) => got.push(body) },
    );
    for (const payload of payloads) subscriber.deliver(`p1/${track}`, payload);
    expect(got).toEqual([]);
  });
});

interface DiagnosticsVectors {
  tracks: typeof DIAGNOSTICS_TRACKS;
  trackProperties: Record<string, { type: number; value: number }[]>;
  replay: { chunk: number; maxObjects: number; cases: { held: number; objects: number[] }[] };
  objects: { eventsWithBacklog: string; eventsLive: string; stats: string };
  start: {
    typescript: { node: string[]; browser: string[] };
    python: string[];
    app: { name: string; build: string };
    pythonEvent: string;
  };
  unencodable: {
    event: { scope: string; kind: string; fields: Record<string, unknown> };
    sent: Record<string, unknown>;
    rootEvent: { kind: string; fields: Record<string, unknown> };
    rootSent: Record<string, unknown>;
    sections: Record<string, unknown>;
    stats: Record<string, unknown>;
  };
  follow: { objects: string[]; delivered: { instance: string; backlog: boolean; seqs: number[] }[] };
  malformed: Record<string, string[]>;
}
