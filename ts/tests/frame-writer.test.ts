import { readFileSync } from 'node:fs';
import type { LocFrame } from '@caprid/moq-media';
import { afterEach, describe, expect, expectTypeOf, it, type Mock, vi } from 'vitest';
import { RelayError } from '../src/errors.js';
import { createUnwarnedFrameWriter } from '../src/frame-writer.js';
import type { RelayTrackWriter } from '../src/index.js';
import { createFrameWriter, type Frame, type FrameOutcome } from '../src/media.js';
import { settle, slotTrack } from './helpers/slot-track.js';

let sequence = 0;
const key = (extra: Partial<Frame> = {}): Frame => ({ payload: Uint8Array.of(0x65, ++sequence), key: true, ...extra });
const delta = (extra: Partial<Frame> = {}): Frame => ({
  payload: Uint8Array.of(0x41, ++sequence),
  key: false,
  ...extra,
});
const kinds = (outcomes: FrameOutcome[]) => outcomes.map((outcome) => outcome.kind);
const payloads = (group: { objects: { bytes: Uint8Array }[] }) => group.objects.map((object) => object.bytes[1]);

afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
});

describe('keyframe grouping', () => {
  it('opens a group on each keyframe, appends deltas, and FINs the previous group', async () => {
    const track = slotTrack();
    const writer = createFrameWriter(track.writer);
    const frames = [key(), delta(), delta(), key(), delta()];
    const outcomes = await Promise.all(frames.map((frame) => writer.write(frame)));
    expect(outcomes.map((outcome) => [outcome.kind, outcome.groupId])).toEqual([
      ['sent', 0],
      ['sent', 0],
      ['sent', 0],
      ['sent', 1],
      ['sent', 1],
    ]);
    expect(track.groups.map((group) => group.objects.length)).toEqual([3, 2]);
    expect(track.groups[0]?.finished).toBe(true);
    expect([writer.groups, writer.objects]).toEqual([2, 5]);
    await writer.close();
    expect(track.groups[1]?.finished).toBe(true);
  });

  it('sends properties as the frame supplies them and serves unawaited calls in call order', async () => {
    const track = slotTrack();
    const writer = createFrameWriter(track.writer);
    const properties = [{ type: 0x06, value: 2 }];
    const frames = [key({ properties }), delta(), delta(), delta()];
    const pending = frames.map((frame) => writer.write(frame));
    expect(writer.backlog).toBe(3);
    await Promise.all(pending);
    expect(payloads(track.groups[0] as never)).toEqual(frames.map((frame) => (frame.payload as Uint8Array)[1]));
    expect(track.groups[0]?.objects[0]?.properties).toEqual(properties);
    expect(writer.backlog).toBe(0);
  });

  it('needs a keyframe from the start, skipping deltas until one arrives, without calling back for the start', async () => {
    const onKeyframeNeeded = vi.fn();
    const track = slotTrack();
    const writer = createFrameWriter(track.writer, { onKeyframeNeeded });
    expect(writer.keyframeNeeded).toBe(true);
    expect((await writer.write(delta())).kind).toBe('skipped');
    const sent = writer.write(key());
    expect(writer.keyframeNeeded).toBe(false);
    expect((await sent).kind).toBe('sent');
    expect(onKeyframeNeeded).not.toHaveBeenCalled();
  });

  it('skips at once without demand, never waiting on the write deadline', async () => {
    vi.useFakeTimers();
    const track = slotTrack({ demand: false });
    const writer = createFrameWriter(track.writer);
    expect(kinds(await Promise.all([writer.write(key()), writer.write(delta())]))).toEqual(['skipped', 'skipped']);
    expect(track.groups).toEqual([]);
  });

  it('resets the open group on a replacement subscription and asks for a keyframe', async () => {
    const onKeyframeNeeded = vi.fn();
    const track = slotTrack();
    const writer = createFrameWriter(track.writer, { onKeyframeNeeded });
    await writer.write(key());
    await writer.write(delta());
    track.demand(true);
    await settle();
    expect(track.groups[0]?.aborted).toBe(true);
    expect(writer.keyframeNeeded).toBe(true);
    expect(onKeyframeNeeded).toHaveBeenCalledTimes(1);
    expect((await writer.write(delta())).kind).toBe('skipped');
    const resumed = await writer.write(key());
    expect(resumed).toEqual({ kind: 'sent', groupId: 1, namespace: ['test'] });
    expect(writer.keyframeNeeded).toBe(false);
  });

  it('asks for a keyframe when demand ends and again when it returns', async () => {
    const onKeyframeNeeded = vi.fn();
    const track = slotTrack();
    const writer = createFrameWriter(track.writer, { onKeyframeNeeded });
    await writer.write(key());
    track.demand(false);
    await settle();
    expect(onKeyframeNeeded).toHaveBeenCalledTimes(1);
    track.demand(true);
    await settle();
    // Still needed since the end: entering the state again is what calls back, not each change.
    expect(onKeyframeNeeded).toHaveBeenCalledTimes(1);
    expect((await writer.write(key())).kind).toBe('sent');
    track.demand(true);
    await settle();
    expect(onKeyframeNeeded).toHaveBeenCalledTimes(2);
  });

  it('never writes into a retired group, whichever turn of a completing write the demand change lands on', async () => {
    for (let turns = 0; turns < 12; turns++) {
      const track = slotTrack();
      const writer = createFrameWriter(track.writer);
      await writer.write(key());
      const writing = writer.write(delta());
      await settle(turns);
      track.demand(true);
      await writing;
      await settle();
      const next = await writer.write(delta());
      expect([turns, next.kind]).toEqual([turns, 'skipped']);
      expect(await writer.write(key())).toMatchObject({ kind: 'sent' });
    }
  });

  it('skips a delta written in the same turn as a demand change, before the watcher has seen it', async () => {
    for (const value of [true, false]) {
      const track = slotTrack();
      const writer = createFrameWriter(track.writer);
      await writer.write(key());
      track.demand(value);
      const next = await writer.write(delta());
      expect([value, next.kind]).toEqual([value, 'skipped']);
      expect(writer.keyframeNeeded).toBe(true);
    }
  });

  it('keeps the group a keyframe written in the same turn as a demand change opens', async () => {
    const track = slotTrack();
    // Demand changes reach the writer's watcher a macrotask late, after the keyframe below has opened its group.
    const late: RelayTrackWriter = Object.create(track.writer, {
      demandChanges: {
        value: async function* () {
          for await (const value of track.writer.demandChanges()) {
            await new Promise((resolve) => setTimeout(resolve, 0));
            yield value;
          }
        },
      },
    });
    const onKeyframeNeeded = vi.fn();
    const writer = createFrameWriter(late, { onKeyframeNeeded });
    await writer.write(key());
    await new Promise((resolve) => setTimeout(resolve, 5));
    track.demand(true);
    expect(await writer.write(key())).toEqual({ kind: 'sent', groupId: 1, namespace: ['test'] });
    await new Promise((resolve) => setTimeout(resolve, 5));
    // The keyframe already recovered from the change the watcher reports late.
    expect(writer.keyframeNeeded).toBe(false);
    expect(onKeyframeNeeded).not.toHaveBeenCalled();
    expect(await writer.write(delta())).toEqual({ kind: 'sent', groupId: 1 });
    expect(track.groups[1]?.aborted).toBe(false);
  });

  it('asks for a keyframe when demand arrives just after a keyframe was skipped for lack of it', async () => {
    const track = slotTrack({ demand: false });
    let arrive = false;
    // The relay subscribes right after the writer reads "no demand" for the keyframe, before its outcome settles.
    const racing: RelayTrackWriter = Object.create(track.writer, {
      hasDemand: {
        get() {
          const value = track.writer.hasDemand;
          if (arrive) {
            arrive = false;
            queueMicrotask(() => track.demand(true));
          }
          return value;
        },
      },
    });
    const onKeyframeNeeded = vi.fn();
    const writer = createFrameWriter(racing, { onKeyframeNeeded });
    await settle();
    arrive = true;
    expect((await writer.write(key())).kind).toBe('skipped');
    await settle();
    expect(writer.keyframeNeeded).toBe(true);
    expect(onKeyframeNeeded).toHaveBeenCalledTimes(1);
  });

  it('reports the frame being written when demand changes as interrupted by the write slot', async () => {
    const track = slotTrack();
    const writer = createFrameWriter(track.writer);
    await writer.write(key());
    track.stall();
    const writing = writer.write(delta());
    await settle();
    track.demand(true);
    await settle();
    expect(writer.keyframeNeeded).toBe(true);
    track.release();
    // The slot itself ends the old subscription's group; the writer only reports what became of the frame.
    const outcome = await writing;
    expect([outcome.kind, outcome.error?.code]).toEqual(['interrupted', 'SUBSCRIPTION_CHANGED']);
    expect((await writer.write(delta())).kind).toBe('skipped');
    expect((await writer.write(key())).kind).toBe('sent');
  });
});

describe('backlog', () => {
  it('drops the backlog, the open group and the frame being written when a delta overflows it', async () => {
    const onKeyframeNeeded = vi.fn();
    const track = slotTrack();
    const writer = createFrameWriter(track.writer, { maxBacklog: 2, onKeyframeNeeded });
    await writer.write(key());
    track.stall();
    const writing = writer.write(delta());
    const waiting = [writer.write(delta()), writer.write(delta())];
    expect(writer.backlog).toBe(2);
    const overflowing = await writer.write(delta());
    expect(overflowing).toEqual({ kind: 'dropped', groupId: 0 });
    expect(kinds(await Promise.all(waiting))).toEqual(['dropped', 'dropped']);
    expect(await writing).toEqual({ kind: 'dropped', groupId: 0 });
    expect(track.groups[0]?.aborted).toBe(true);
    expect(writer.keyframeNeeded).toBe(true);
    expect(onKeyframeNeeded).toHaveBeenCalledTimes(1);
    track.release();
    // Deltas until the next keyframe are casualties of the drop too.
    expect(await writer.write(delta())).toEqual({ kind: 'dropped' });
    expect(await writer.write(key())).toEqual({ kind: 'sent', groupId: 1, namespace: ['test'] });
    expect(await writer.write(delta())).toEqual({ kind: 'sent', groupId: 1 });
  });

  it('resets the previous group when the backlog overflows while a keyframe is FINning it', async () => {
    const track = slotTrack();
    const writer = createFrameWriter(track.writer, { maxBacklog: 1 });
    await writer.write(key());
    await writer.write(delta());
    // Hold the FIN the next keyframe sends for group 0.
    track.stallFin();
    const finning = writer.write(key());
    await settle();
    const waiting = writer.write(delta());
    const recovery = writer.write(key());
    expect((await waiting).kind).toBe('dropped');
    expect(track.groups[0]?.aborted).toBe(true);
    expect((await finning).kind).toBe('dropped');
    track.release();
    expect(await recovery).toEqual({ kind: 'sent', groupId: 1, namespace: ['test'] });
  });

  it('lets an overflowing keyframe open the next group, without asking for another', async () => {
    const onKeyframeNeeded = vi.fn();
    const track = slotTrack();
    const writer = createFrameWriter(track.writer, { maxBacklog: 1, onKeyframeNeeded });
    await writer.write(key());
    track.stall();
    const writing = writer.write(delta());
    const waiting = writer.write(delta());
    const next = writer.write(key());
    expect(writer.keyframeNeeded).toBe(false);
    expect((await waiting).kind).toBe('dropped');
    expect((await writing).kind).toBe('dropped');
    track.release();
    expect(await next).toEqual({ kind: 'sent', groupId: 1, namespace: ['test'] });
    expect(onKeyframeNeeded).not.toHaveBeenCalled();
    expect(payloads(track.groups[1] as never)).toHaveLength(1);
  });

  it('drops a group whose stream was still opening when the backlog overflowed', async () => {
    const track = slotTrack();
    const writer = createFrameWriter(track.writer, { maxBacklog: 1 });
    track.stallOpen();
    const first = writer.write(key());
    const second = writer.write(delta());
    await settle();
    const third = writer.write(key());
    expect((await second).kind).toBe('dropped');
    track.release();
    // The keyframe's group was still opening, so it has no writer to name: the stream that opens late is reset unused.
    expect(await first).toEqual({ kind: 'dropped' });
    expect(track.groups[0]?.aborted).toBe(true);
    expect(track.groups[0]?.objects).toEqual([]);
    expect(await third).toEqual({ kind: 'sent', groupId: 1, namespace: ['test'] });
  });

  it('drops a group whose keyframe the stalled transport was still taking when the backlog overflowed', async () => {
    const track = slotTrack();
    const writer = createFrameWriter(track.writer, { maxBacklog: 1 });
    track.stall();
    const first = writer.write(key());
    const second = writer.write(delta());
    await settle();
    const third = writer.write(key());
    expect((await second).kind).toBe('dropped');
    expect(await first).toEqual({ kind: 'dropped' });
    expect(track.groups[0]?.aborted).toBe(true);
    track.release();
    expect(await third).toEqual({ kind: 'sent', groupId: 1, namespace: ['test'] });
  });

  it('drops the oldest waiting frame under frame grouping', async () => {
    const track = slotTrack();
    const writer = createFrameWriter(track.writer, { grouping: 'frame', maxBacklog: 2 });
    track.stall();
    const frames = [key(), key(), key(), key()];
    const outcomes = frames.map((frame) => writer.write(frame));
    expect(writer.backlog).toBe(2);
    expect((await outcomes[1])?.kind).toBe('dropped');
    track.release();
    expect(kinds(await Promise.all(outcomes))).toEqual(['sent', 'dropped', 'sent', 'sent']);
    expect(track.groups.map((group) => [group.objects.length, group.finished])).toEqual([
      [1, true],
      [1, true],
      [1, true],
    ]);
    expect(writer.keyframeNeeded).toBe(false);
  });

  it('defaults to 8 frames under keyframe grouping', async () => {
    const track = slotTrack();
    const writer = createFrameWriter(track.writer, { grouping: 'keyframe' });
    track.stall();
    const outcomes = [writer.write(key())];
    for (let index = 0; index < 8; index++) outcomes.push(writer.write(key()));
    expect(writer.backlog).toBe(8);
    outcomes.push(writer.write(key()));
    expect(writer.backlog).toBeLessThanOrEqual(8);
    track.release();
    expect(kinds(await Promise.all(outcomes))).toContain('dropped');
  });

  it('has no default bound under frame grouping', async () => {
    const track = slotTrack();
    const writer = createFrameWriter(track.writer, { grouping: 'frame' });
    track.stall();
    const outcomes = Array.from({ length: 200 }, () => writer.write(key()));
    expect(writer.backlog).toBe(199);
    track.release();
    const results = kinds(await Promise.all(outcomes));
    expect(results).toHaveLength(200);
    expect(results.every((kind) => kind === 'sent')).toBe(true);
  });
});

interface GroupingVectorFrame {
  timestampUs?: string;
  loc?: [string, string?];
  discontinuity?: boolean;
}
interface GroupingVector {
  name: string;
  groupDurationUs?: string;
  frames: GroupingVectorFrame[];
  groups: { frames: number[]; finished: boolean }[];
  refused?: number[];
}
interface KeyframeVector {
  name: string;
  groupings: ('auto' | 'keyframe')[];
  groupDurationUs?: string;
  unawaited?: boolean;
  frames: { timestampUs?: string; key?: boolean; discontinuity?: boolean; stale?: boolean }[];
  groups: { frames: number[]; end: 'fin' | 'reset' | 'open' }[];
  unsent?: number[];
}
interface FrameRateVector {
  name: string;
  mediaTimes?: boolean;
  grouping?: 'auto' | 'keyframe' | 'duration' | 'frame';
  groupDurationUs?: string;
  keyEvery?: number;
  runs: { startMs: string; everyMs: string; count: string }[];
  warning: { frame: number; groupsPerSecond: number } | null;
}
const groupingVectors: { cases: GroupingVector[]; keyframeCases: KeyframeVector[]; frameRates: FrameRateVector[] } =
  JSON.parse(readFileSync(new URL('../../spec/vectors/frame-grouping.json', import.meta.url), 'utf8'));

/** An audio frame at `timestampUs`, carried the way `LocFrame` carries it. */
const audio = (timestampUs: number, extra: Partial<Frame> = {}): Frame => ({
  payload: Uint8Array.of(0x4f, ++sequence),
  key: true,
  timestampUs,
  ...extra,
});

describe('spec/vectors/frame-grouping.json', () => {
  it.each(groupingVectors.cases)('duration grouping: $name', async ({ groupDurationUs, frames, groups, refused }) => {
    const track = slotTrack();
    const writer = createFrameWriter(track.writer, {
      grouping: 'duration',
      ...(groupDurationUs === undefined ? {} : { groupDurationUs: Number(groupDurationUs) }),
    });
    const sent: number[] = [];
    const rejected: number[] = [];
    for (const [index, vector] of frames.entries()) {
      const frame: Frame = {
        payload: Uint8Array.of(index),
        key: true,
        ...(vector.timestampUs === undefined ? {} : { timestampUs: Number(vector.timestampUs) }),
        ...(vector.loc === undefined
          ? {}
          : {
              properties: [
                { type: 0x10, value: Number(vector.loc[0]) },
                ...(vector.loc[1] === undefined ? [] : [{ type: 0x08, value: Number(vector.loc[1]) }]),
              ],
            }),
        ...(vector.discontinuity ? { discontinuity: true } : {}),
      };
      try {
        const outcome = await writer.write(frame);
        expect(outcome.kind).toBe('sent');
        sent.push(index);
      } catch (error) {
        expect(error).toBeInstanceOf(TypeError);
        rejected.push(index);
      }
    }
    expect(rejected).toEqual(refused ?? []);
    expect(
      track.groups.map((group) => ({
        frames: group.objects.map((object) => object.bytes[0]),
        finished: group.finished,
      })),
    ).toEqual(groups);
    expect(writer.groups).toBe(groups.length);
    expect(writer.objects).toBe(sent.length);
    await writer.close();
    expect(track.groups.every((group) => group.finished)).toBe(true);
  });
});

describe('auto grouping, the default', () => {
  const cases = groupingVectors.keyframeCases.flatMap((vector) =>
    vector.groupings.map((grouping) => ({ ...vector, grouping })),
  );
  it.each(cases)('spec/vectors/frame-grouping.json, $grouping: $name', async (vector) => {
    const track = slotTrack();
    const writer = createFrameWriter(track.writer, {
      // Left out for 'auto', so the cases hold for the default.
      ...(vector.grouping === 'auto' ? {} : { grouping: vector.grouping }),
      ...(vector.groupDurationUs === undefined ? {} : { groupDurationUs: Number(vector.groupDurationUs) }),
      stale: (frame: Frame) => vector.frames[(frame.payload as Uint8Array)[0] as number]?.stale === true,
    });
    const outcomes: Promise<FrameOutcome>[] = [];
    if (vector.unawaited) track.stall();
    for (const [index, frame] of vector.frames.entries()) {
      const outcome = writer.write({
        payload: Uint8Array.of(index),
        key: frame.key !== false,
        ...(frame.timestampUs === undefined ? {} : { timestampUs: Number(frame.timestampUs) }),
        ...(frame.discontinuity ? { discontinuity: true } : {}),
      });
      outcomes.push(outcome);
      if (!vector.unawaited) await outcome;
    }
    if (vector.unawaited) {
      expect(writer.backlog).toBe(vector.frames.length - 1);
      track.release();
    }
    const unsent = kinds(await Promise.all(outcomes)).flatMap((kind, index) => (kind === 'sent' ? [] : [index]));
    expect(
      track.groups.map((group) => ({
        frames: group.objects.map((object) => object.bytes[0]),
        end: group.aborted ? 'reset' : group.finished ? 'fin' : 'open',
      })),
    ).toEqual(vector.groups);
    expect(unsent).toEqual(vector.unsent ?? []);
  });

  it('has no backlog bound for audio', async () => {
    const track = slotTrack();
    const writer = createFrameWriter(track.writer);
    track.stall();
    const outcomes = Array.from({ length: 50 }, (_, index) => writer.write(audio(index * 20_000)));
    expect(writer.backlog).toBe(49);
    track.release();
    expect(kinds(await Promise.all(outcomes)).every((kind) => kind === 'sent')).toBe(true);
    expect(track.groups.map((group) => group.objects.length)).toEqual(new Array(10).fill(5));
  });

  it('drops the oldest waiting audio frame at a given bound, and keeps the open group', async () => {
    const track = slotTrack();
    const writer = createFrameWriter(track.writer, { maxBacklog: 2 });
    await writer.write(audio(0));
    track.stall();
    const outcomes = [20_000, 40_000, 60_000, 80_000].map((time) => writer.write(audio(time)));
    await settle();
    track.release();
    expect(kinds(await Promise.all(outcomes))).toEqual(['sent', 'dropped', 'sent', 'sent']);
    expect(track.groups.map((group) => [group.objects.length, group.aborted])).toEqual([[4, false]]);
  });

  it('has the keyframe bound of 8, with its drop, from the first delta', async () => {
    const track = slotTrack();
    const onKeyframeNeeded = vi.fn();
    const writer = createFrameWriter(track.writer, { onKeyframeNeeded });
    track.stall();
    const outcomes = [writer.write(key({ timestampUs: 0 }))];
    for (let i = 1; i <= 9; i++) outcomes.push(writer.write(delta({ timestampUs: i * 33_333 })));
    expect(writer.backlog).toBe(0);
    expect(onKeyframeNeeded).toHaveBeenCalledOnce();
    track.release();
    expect(kinds(await Promise.all(outcomes))).toEqual(new Array(10).fill('dropped'));
  });

  it('opens a group with the next audio frame after a demand change', async () => {
    const track = slotTrack();
    const writer = createFrameWriter(track.writer);
    await writer.write(audio(0));
    track.demand(true);
    expect(await writer.write(audio(20_000))).toEqual({ kind: 'sent', groupId: 1, namespace: ['test'] });
    expect(await writer.write(audio(40_000))).toEqual({ kind: 'sent', groupId: 1 });
    expect(writer.keyframeNeeded).toBe(false);
  });
});

describe('the frame grouping rate warning', () => {
  const CODE = 'CAPRID_RELAY_FRAME_GROUPING_RATE';
  /** Write frames at the given times, and return the index of the frame each warning came with. */
  const drive = async (
    writer: { write(frame: Frame): Promise<FrameOutcome> },
    times: number[],
    warned: Mock,
    keyEvery = 1,
    mediaTimes = true,
  ) => {
    const now = vi.spyOn(performance, 'now');
    const at: number[] = [];
    for (const [index, time] of times.entries()) {
      now.mockReturnValue(time);
      const before = warned.mock.calls.length;
      const frame = index % keyEvery === 0 ? key() : delta();
      await writer.write(mediaTimes ? { ...frame, timestampUs: time * 1000 } : frame);
      if (warned.mock.calls.length > before) at.push(index);
    }
    return at;
  };
  const every20Ms = Array.from({ length: 500 }, (_, index) => index * 20);
  const emitWarning = () => vi.spyOn(process, 'emitWarning').mockImplementation(() => {}) as unknown as Mock;

  it.each(groupingVectors.frameRates)('spec/vectors/frame-grouping.json: $name', async (vector) => {
    const { grouping = 'frame', groupDurationUs, keyEvery, mediaTimes, runs, warning } = vector;
    const warned = emitWarning();
    const track = slotTrack();
    const times = runs.flatMap(({ startMs, everyMs, count }) =>
      Array.from({ length: Number(count) }, (_, index) => Number(startMs) + index * Number(everyMs)),
    );
    const writer = createFrameWriter(track.writer, {
      grouping,
      ...(groupDurationUs === undefined ? {} : { groupDurationUs: Number(groupDurationUs) }),
    });
    expect(await drive(writer, times, warned, keyEvery, mediaTimes)).toEqual(warning ? [warning.frame] : []);
    expect(writer.objects).toBe(times.length);
    if (warning) {
      expect(warned).toHaveBeenCalledWith(expect.stringContaining(`${warning.groupsPerSecond} groups a second`), {
        code: CODE,
      });
      expect(warned.mock.calls[0]?.[0]).toContain(`grouping: '${grouping}'`);
      expect(warned.mock.calls[0]?.[0]).toContain("grouping: 'duration'");
    }
  });

  it('is given once by each writer', async () => {
    const warned = emitWarning();
    for (let i = 0; i < 2; i++) {
      await drive(createFrameWriter(slotTrack().writer, { grouping: 'frame' }), every20Ms, warned);
    }
    expect(warned).toHaveBeenCalledTimes(2);
  });

  it('goes to the console, with its code, where there is no process.emitWarning', async () => {
    const warned = vi.spyOn(console, 'warn').mockImplementation(() => {}) as unknown as Mock;
    vi.stubGlobal('process', undefined);
    try {
      const writer = createFrameWriter(slotTrack().writer, { grouping: 'frame' });
      expect(await drive(writer, every20Ms, warned)).toEqual([150]);
    } finally {
      vi.unstubAllGlobals();
    }
    expect(warned.mock.calls[0]?.[0]).toMatch(new RegExp(`^\\[${CODE}\\] `));
  });

  it('counts only groups opened: none without demand', async () => {
    const warned = emitWarning();
    const writer = createFrameWriter(slotTrack({ demand: false }).writer, { grouping: 'frame' });
    expect(await drive(writer, every20Ms, warned)).toEqual([]);
  });

  it('comes after the group has ended, and a channel that throws does not touch the frame', async () => {
    const track = slotTrack();
    let late = false;
    const finished: (boolean | undefined)[] = [];
    vi.spyOn(process, 'emitWarning').mockImplementation(() => {
      finished.push(track.groups.at(-1)?.finished);
      late = true;
      throw new Error('broken warning channel');
    });
    const writer = createFrameWriter(track.writer, { grouping: 'frame', stale: () => late });
    const now = vi.spyOn(performance, 'now');
    for (const time of every20Ms.slice(0, 151)) {
      now.mockReturnValue(time);
      expect((await writer.write(key())).kind).toBe('sent');
    }
    expect(finished).toEqual([true]);
  });

  it("is never given by the SDK's own writers, whatever their rate", async () => {
    const warned = emitWarning();
    const writer = createUnwarnedFrameWriter(slotTrack().writer, {});
    expect(await drive(writer, every20Ms, warned)).toEqual([]);
    expect(writer.groups).toBe(every20Ms.length);
  });
});

describe('duration grouping', () => {
  it('checks groupDurationUs, and takes it under auto and duration grouping only', () => {
    const track = slotTrack();
    expect(() => createFrameWriter(track.writer, { grouping: 'duration', groupDurationUs: 0 })).toThrow(RangeError);
    expect(() => createFrameWriter(track.writer, { grouping: 'duration', groupDurationUs: 1.5 })).toThrow(RangeError);
    expect(() => createFrameWriter(track.writer, { grouping: 'duration', groupDurationUs: Number.NaN })).toThrow(
      RangeError,
    );
    expect(() =>
      createFrameWriter(track.writer, { grouping: 'duration', groupDurationUs: '100000' as unknown as number }),
    ).toThrow(TypeError);
    expect(() => createFrameWriter(track.writer, { grouping: 'frame', groupDurationUs: 100_000 })).toThrow(RangeError);
    expect(() => createFrameWriter(track.writer, { grouping: 'keyframe', groupDurationUs: 100_000 })).toThrow(
      RangeError,
    );
    expect(() => createFrameWriter(track.writer, { grouping: 'duration', groupDurationUs: 1 })).not.toThrow();
  });

  it('never needs a keyframe and skips at once without demand', async () => {
    const onKeyframeNeeded = vi.fn();
    const track = slotTrack({ demand: false });
    const writer = createFrameWriter(track.writer, { grouping: 'duration', onKeyframeNeeded });
    expect(writer.keyframeNeeded).toBe(false);
    expect(await writer.write(audio(0, { key: false }))).toEqual({ kind: 'skipped' });
    track.demand(true);
    expect(await writer.write(audio(20_000, { key: false }))).toEqual({
      kind: 'sent',
      groupId: 0,
      namespace: ['test'],
    });
    expect(writer.keyframeNeeded).toBe(false);
    expect(onKeyframeNeeded).not.toHaveBeenCalled();
  });

  it('opens a new group with the next frame after a demand change', async () => {
    const track = slotTrack();
    const writer = createFrameWriter(track.writer, { grouping: 'duration' });
    await writer.write(audio(0));
    await writer.write(audio(20_000));
    track.demand(true);
    // The frame that opens a group says which namespace it went out on; one that joins it does not.
    expect(await writer.write(audio(40_000))).toEqual({ kind: 'sent', groupId: 1, namespace: ['test'] });
    expect(await writer.write(audio(60_000))).toEqual({ kind: 'sent', groupId: 1 });
    expect(track.groups.map((group) => group.objects.length)).toEqual([2, 2]);
  });

  it('drops a stale frame and keeps the open group for the next one', async () => {
    const track = slotTrack();
    const writer = createFrameWriter(track.writer, {
      grouping: 'duration',
      stale: (frame) => frame.timestampUs === 20_000,
    });
    expect(
      kinds([await writer.write(audio(0)), await writer.write(audio(20_000)), await writer.write(audio(40_000))]),
    ).toEqual(['sent', 'stale', 'sent']);
    expect(track.groups.map((group) => [group.objects.length, group.aborted])).toEqual([[2, false]]);
  });

  it('reports an interruption and opens a new group with the next frame', async () => {
    const track = slotTrack();
    const writer = createFrameWriter(track.writer, { grouping: 'duration' });
    await writer.write(audio(0));
    track.failNextWrite(new Error('stream reset'));
    const interrupted = await writer.write(audio(20_000));
    expect([interrupted.kind, interrupted.groupId]).toEqual(['interrupted', 0]);
    expect(interrupted.error).toBeInstanceOf(RelayError);
    expect(await writer.write(audio(40_000))).toEqual({ kind: 'sent', groupId: 1, namespace: ['test'] });
    expect(writer.keyframeNeeded).toBe(false);
  });

  it('ends on a retirement', async () => {
    const track = slotTrack();
    const writer = createFrameWriter(track.writer, { grouping: 'duration' });
    await writer.write(audio(0));
    track.disconnect();
    const ended = await writer.write(audio(20_000));
    expect(ended.kind).toBe('ended');
    expect((await writer.write(audio(40_000))).kind).toBe('ended');
    expect(writer.closed).toBe(true);
  });

  it('refuses a frame with no timestamp without touching the open group', async () => {
    const track = slotTrack();
    const writer = createFrameWriter(track.writer, { grouping: 'duration' });
    await writer.write(audio(0));
    await expect(writer.write({ payload: Uint8Array.of(1), key: true })).rejects.toThrow(TypeError);
    await expect(writer.write(audio(Number.NaN))).rejects.toThrow(TypeError);
    expect(await writer.write(audio(20_000))).toEqual({ kind: 'sent', groupId: 0 });
  });

  it('has no default bound and drops the oldest waiting frame when one is set', async () => {
    const track = slotTrack();
    const writer = createFrameWriter(track.writer, { grouping: 'duration', maxBacklog: 2 });
    track.stall();
    const outcomes = [0, 20_000, 40_000, 60_000].map((timestampUs) => writer.write(audio(timestampUs)));
    track.release();
    expect(kinds(await Promise.all(outcomes))).toEqual(['sent', 'dropped', 'sent', 'sent']);
    expect(track.groups.map((group) => group.objects.length)).toEqual([3]);

    const unbounded = slotTrack();
    const many = createFrameWriter(unbounded.writer, { grouping: 'duration' });
    unbounded.stall();
    const pending = Array.from({ length: 50 }, (_, index) => many.write(audio(index * 20_000)));
    expect(many.backlog).toBe(49);
    unbounded.release();
    expect(kinds(await Promise.all(pending)).every((kind) => kind === 'sent')).toBe(true);
    expect(unbounded.groups).toHaveLength(10);
  });

  it('names the reset group and its namespace for a frame stale once its group opened', async () => {
    const track = slotTrack();
    const answers = [false, true];
    const writer = createFrameWriter(track.writer, { grouping: 'duration', stale: () => answers.shift() ?? false });
    expect(await writer.write(audio(0))).toEqual({ kind: 'stale', groupId: 0, namespace: ['test'] });
    expect(track.groups[0]?.aborted).toBe(true);
    expect(await writer.write(audio(20_000))).toEqual({ kind: 'sent', groupId: 1, namespace: ['test'] });
  });

  it('FINs the open group on close', async () => {
    const track = slotTrack();
    const writer = createFrameWriter(track.writer, { grouping: 'duration' });
    await writer.write(audio(0));
    expect(track.groups[0]?.finished).toBe(false);
    await writer.close();
    expect(track.groups[0]?.finished).toBe(true);
  });
});

describe('failures', () => {
  it('reports an interruption, asks for a keyframe, and resumes at the next one', async () => {
    const onKeyframeNeeded = vi.fn();
    const track = slotTrack();
    const writer = createFrameWriter(track.writer, { onKeyframeNeeded });
    await writer.write(key());
    track.failNextWrite(new Error('stream reset'));
    const interrupted = await writer.write(delta());
    expect(interrupted.kind).toBe('interrupted');
    expect(interrupted.error).toBeInstanceOf(RelayError);
    expect(interrupted.groupId).toBe(0);
    expect(onKeyframeNeeded).toHaveBeenCalledTimes(1);
    expect((await writer.write(delta())).kind).toBe('skipped');
    expect(await writer.write(key())).toEqual({ kind: 'sent', groupId: 1, namespace: ['test'] });
    expect(writer.closed).toBe(false);
  });

  it('ends when the connection does, reporting every later frame as ended', async () => {
    const track = slotTrack();
    const writer = createFrameWriter(track.writer);
    await writer.write(key());
    track.disconnect(new Error('gone'));
    const ended = await writer.write(delta());
    expect(ended.kind).toBe('ended');
    expect(writer.ended).toBe(ended.error);
    expect(writer.closed).toBe(true);
    expect(await writer.write(key())).toEqual({ kind: 'ended', error: ended.error });
  });

  it('reports a closed track as ended with nothing in flight', async () => {
    const track = slotTrack();
    const writer = createFrameWriter(track.writer);
    track.writer.close();
    const outcome = await writer.write(key());
    expect(outcome.kind).toBe('ended');
    expect(outcome.error?.code).toBe('CLOSED');
  });

  it('rejects a frame the SDK refuses, resetting the group so the next delta is skipped', async () => {
    const track = slotTrack();
    const writer = createFrameWriter(track.writer);
    await writer.write(key());
    await expect(writer.write({ payload: 'nope' as never, key: false })).rejects.toThrow(TypeError);
    expect(track.groups[0]?.aborted).toBe(true);
    expect((await writer.write(delta())).kind).toBe('skipped');
  });

  it.each(['keyframe', 'frame'] as const)(
    'rejects a %s-grouped frame with no payload instead of opening an empty group',
    async (grouping) => {
      const track = slotTrack();
      const writer = createFrameWriter(track.writer, { grouping });
      await expect(writer.write({ key: true } as never)).rejects.toThrow(TypeError);
      expect(track.groups).toEqual([]);
      expect(writer.objects).toBe(0);
      expect(await writer.write(key())).toMatchObject({ kind: 'sent', groupId: 0 });
    },
  );

  it('reports a throwing callback and carries on', async () => {
    const error = vi.spyOn(console, 'error').mockImplementation(() => {});
    const track = slotTrack();
    const writer = createFrameWriter(track.writer, {
      onKeyframeNeeded() {
        throw new Error('encoder gone');
      },
    });
    await writer.write(key());
    track.demand(true);
    await settle();
    expect(error).toHaveBeenCalledTimes(1);
    expect((await writer.write(key())).kind).toBe('sent');
  });
});

describe('lateness and discontinuity', () => {
  it('drops stale frames, resets the group they broke, and needs a keyframe', async () => {
    const late = new Set<Frame>();
    const onKeyframeNeeded = vi.fn();
    const track = slotTrack();
    const writer = createFrameWriter(track.writer, { stale: (frame) => late.has(frame), onKeyframeNeeded });
    await writer.write(key());
    const old = delta();
    late.add(old);
    expect(await writer.write(old)).toEqual({ kind: 'stale', groupId: 0 });
    expect(track.groups[0]?.aborted).toBe(true);
    expect((await writer.write(delta())).kind).toBe('stale');
    expect(onKeyframeNeeded).toHaveBeenCalledTimes(1);
    expect((await writer.write(key())).kind).toBe('sent');
  });

  it('resets on a discontinuity and lets a discontinuous keyframe start the next group', async () => {
    const onKeyframeNeeded = vi.fn();
    const track = slotTrack();
    const writer = createFrameWriter(track.writer, { grouping: 'keyframe', onKeyframeNeeded });
    await writer.write(key());
    expect(await writer.write(key({ discontinuity: true }))).toEqual({ kind: 'sent', groupId: 1, namespace: ['test'] });
    expect(track.groups[0]?.aborted).toBe(true);
    expect(onKeyframeNeeded).not.toHaveBeenCalled();
    expect((await writer.write(delta({ discontinuity: true }))).kind).toBe('stale');
    expect(onKeyframeNeeded).toHaveBeenCalledTimes(1);
  });

  it('opens a keyframe group with the keyframe as object 0, carrying its properties', async () => {
    const track = slotTrack();
    const writer = createFrameWriter(track.writer);
    const properties = [{ type: 0x02, value: 500 }];
    expect(await writer.write(key({ properties }))).toEqual({ kind: 'sent', groupId: 0, namespace: ['test'] });
    expect(track.groups[0]?.objects).toEqual([expect.objectContaining({ properties })]);
    expect(writer.objects).toBe(1);
  });

  it('checks staleness again once a keyframe has opened its group, resetting it', async () => {
    let calls = 0;
    const onKeyframeNeeded = vi.fn();
    const track = slotTrack();
    // A keyframe is checked on arrival, after the previous group's FIN, and once its own group has opened.
    const writer = createFrameWriter(track.writer, { stale: () => ++calls === 3, onKeyframeNeeded });
    expect(await writer.write(key())).toEqual({ kind: 'stale', groupId: 0, namespace: ['test'] });
    expect(track.groups[0]?.aborted).toBe(true);
    expect(onKeyframeNeeded).toHaveBeenCalledTimes(1);
    expect((await writer.write(delta())).kind).toBe('stale');
    expect(await writer.write(key())).toEqual({ kind: 'sent', groupId: 1, namespace: ['test'] });
  });

  it.each(['keyframe', 'frame'] as const)(
    'reports a %s-grouped frame whose group waited out its delivery timeout as interrupted',
    async (grouping) => {
      vi.useFakeTimers();
      const track = slotTrack({ trackTimeouts: { objectMs: 50 } });
      const writer = createFrameWriter(track.writer, { grouping });
      track.stallOpen();
      const outcome = writer.write(key());
      await vi.advanceTimersByTimeAsync(50);
      expect(await outcome).toMatchObject({
        kind: 'interrupted',
        error: { code: 'DELIVERY_TIMEOUT', phase: 'opening-stream' },
      });
      expect(writer.keyframeNeeded).toBe(grouping === 'keyframe');
      track.release();
      await vi.advanceTimersByTimeAsync(0);
      expect(track.groups[0]?.aborted).toBe(true);
      expect(await writer.write(key())).toEqual({ kind: 'sent', groupId: 1, namespace: ['test'] });
    },
  );

  it('checks staleness again once a frame-grouped stream has opened', async () => {
    let calls = 0;
    const track = slotTrack();
    const writer = createFrameWriter(track.writer, { grouping: 'frame', stale: () => ++calls > 1 });
    expect(await writer.write(key())).toEqual({ kind: 'stale', groupId: 0, namespace: ['test'] });
    expect(track.groups[0]?.aborted).toBe(true);
  });
});

describe('closing and arguments', () => {
  it('drops the backlog, FINs the open group after the frame in progress, and refuses later frames', async () => {
    const track = slotTrack();
    const writer = createFrameWriter(track.writer);
    await writer.write(key());
    track.stall();
    const writing = writer.write(delta());
    const waiting = writer.write(delta());
    const closing = writer.close();
    expect((await waiting).kind).toBe('dropped');
    expect(writer.closed).toBe(true);
    await expect(writer.write(key())).rejects.toMatchObject({ code: 'CLOSED' });
    track.release();
    expect((await writing).kind).toBe('sent');
    await closing;
    expect(track.groups[0]?.finished).toBe(true);
    expect(track.writer.closed).toBe(false);
  });

  it('refuses bad options before touching the track', () => {
    const track = slotTrack();
    expect(() => createFrameWriter(track.writer, { grouping: 'gop' as never })).toThrow(RangeError);
    expect(() => createFrameWriter(track.writer, { grouping: 3 as never })).toThrow(TypeError);
    expect(() => createFrameWriter(track.writer, { grouping: true as never })).toThrow(TypeError);
    expect(() => createFrameWriter(track.writer, { maxBacklog: '8' as never })).toThrow(TypeError);
    expect(() => createFrameWriter(track.writer, { maxBacklog: true as never })).toThrow(TypeError);
    expect(() => createFrameWriter(track.writer, { maxBacklog: false as never })).toThrow(TypeError);
    expect(() => createFrameWriter(track.writer, { maxBacklog: -1 })).toThrow(RangeError);
    expect(() => createFrameWriter(track.writer, { maxBacklog: Number.NaN })).toThrow(RangeError);
    expect(() => createFrameWriter(track.writer, { maxBacklog: 0 })).toThrow(RangeError);
    expect(() => createFrameWriter(track.writer, { maxBacklog: 1.5 })).toThrow(RangeError);
    expect(() => createFrameWriter(track.writer, { stale: true as never })).toThrow(TypeError);
    expect(() => createFrameWriter(track.writer, { stale: 3 as never })).toThrow(TypeError);
    expect(() => createFrameWriter(track.writer, { onKeyframeNeeded: 1 as never })).toThrow(TypeError);
  });

  it('never needs a keyframe under frame grouping', async () => {
    const onKeyframeNeeded = vi.fn();
    const track = slotTrack();
    const writer = createFrameWriter(track.writer, { grouping: 'frame', onKeyframeNeeded });
    expect(writer.keyframeNeeded).toBe(false);
    track.demand(true);
    track.failNextWrite(new Error('reset'));
    expect((await writer.write(key())).kind).toBe('interrupted');
    expect(onKeyframeNeeded).not.toHaveBeenCalled();
  });

  it("takes @caprid/moq-media's LocFrame as a frame", () => {
    const writer = createFrameWriter<LocFrame>(slotTrack().writer);
    expectTypeOf(writer.write).parameter(0).toEqualTypeOf<LocFrame>();
  });
});
