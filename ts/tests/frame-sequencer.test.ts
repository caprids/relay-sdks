import { readFileSync } from 'node:fs';
import type { MoqtObject } from '@caprid/moq-core';
import {
  createFrameSequencer,
  createPlayoutClock,
  type FrameSequencerOptions,
  LOC_TIMESCALE,
  LOC_TIMESTAMP,
  type SequencedFrame,
} from '@caprid/moq-media';
import { describe, expect, it } from 'vitest';

type Step = {
  at: string;
  anchor?: string;
  report?: string;
  object?: [string, string, string | null];
  groupEnd?: string;
  groupReset?: string;
  restart?: true;
  clockReset?: true;
  poll?: { frames: string[][]; waitUs: string | null };
  stats?: Record<string, string>;
  targetLatency?: string;
};
type Vectors = { sequences: { name: string; grouping?: 'keyframe' | 'frame'; steps: Step[] }[] };

const vectors = JSON.parse(
  readFileSync(new URL('../../spec/vectors/frame-sequencer.json', import.meta.url), 'utf8'),
) as Vectors;

const object = (groupId: number, objectId: number, properties: MoqtObject['properties']): MoqtObject => ({
  groupId,
  objectId,
  subgroupId: 0,
  status: 'normal',
  properties,
  payload: new Uint8Array([groupId, objectId]),
});

describe('spec/vectors/frame-sequencer.json', () => {
  it.each(vectors.sequences)('frame sequencer: $name', ({ grouping, steps }) => {
    let now = 0;
    const clock = createPlayoutClock({ now: () => now });
    const sequencer = createFrameSequencer({ clock, ...(grouping ? { grouping } : {}) });
    for (const step of steps) {
      now = Number(step.at);
      if (step.report !== undefined) clock.reportAudio(Number(step.report));
      if (step.anchor !== undefined) clock.due(Number(step.anchor));
      if (step.object) {
        const [group, id, timestamp] = step.object;
        sequencer.object(
          object(
            Number(group),
            Number(id),
            timestamp === null ? [] : [{ type: LOC_TIMESTAMP, value: Number(timestamp) }],
          ),
        );
      }
      if (step.groupEnd !== undefined) sequencer.groupEnded(Number(step.groupEnd));
      if (step.groupReset !== undefined) sequencer.groupReset(Number(step.groupReset));
      if (step.restart) sequencer.restart();
      if (step.clockReset) clock.reset();
      if (step.poll) {
        const { frames, waitUs } = sequencer.poll();
        expect(
          frames.map((frame) => [
            String(frame.groupId),
            String(frame.objectId),
            ...(frame.discontinuity ? [frame.discontinuity] : []),
          ]),
        ).toEqual(step.poll.frames);
        expect(waitUs).toBe(step.poll.waitUs === null ? undefined : Number(step.poll.waitUs));
      }
      if (step.stats) {
        // The counters the vector lists; a TypeScript-only counter (`early`) is not in the shared vectors.
        const listed = step.stats;
        expect(Object.fromEntries(Object.keys(listed).map((key) => [key, sequencer.stats[key as 'late']]))).toEqual(
          Object.fromEntries(Object.entries(listed).map(([key, value]) => [key, Number(value)])),
        );
      }
      if (step.targetLatency !== undefined) expect(clock.targetLatencyUs).toBe(Number(step.targetLatency));
    }
  });
});

describe('createFrameSequencer', () => {
  it('reads timestamps through the track properties and passes the frame through', () => {
    const sequencer = createFrameSequencer({ clock: createPlayoutClock({ now: () => 0 }) });
    sequencer.trackProperties = [{ type: LOC_TIMESCALE, value: 1000 }];
    sequencer.object(object(4, 0, [{ type: LOC_TIMESTAMP, value: 1500 }]));
    expect(sequencer.poll().frames).toEqual([
      {
        groupId: 4,
        objectId: 0,
        timestampUs: 1_500_000,
        key: true,
        payload: new Uint8Array([4, 0]),
        properties: [{ type: LOC_TIMESTAMP, value: 1500 }],
      },
    ]);
  });

  it('treats an end-of-group status object as the end of its group', () => {
    const clock = createPlayoutClock({ now: () => 0 });
    clock.due(0);
    const sequencer = createFrameSequencer({ clock });
    sequencer.object(object(0, 0, [{ type: LOC_TIMESTAMP, value: 0 }]));
    sequencer.object(object(1, 0, [{ type: LOC_TIMESTAMP, value: 1_000_000 }]));
    expect(sequencer.poll().frames.map((frame) => frame.groupId)).toEqual([0]);
    sequencer.object({ ...object(0, 1, []), status: 'end-of-group', payload: new Uint8Array() });
    expect(sequencer.poll().frames.map((frame) => [frame.groupId, frame.discontinuity])).toEqual([[1, undefined]]);
  });

  it('ignores a repeated object', () => {
    const sequencer = createFrameSequencer({ clock: createPlayoutClock({ now: () => 0 }), grouping: 'frame' });
    sequencer.object(object(0, 0, [{ type: LOC_TIMESTAMP, value: 0 }]));
    sequencer.object(object(0, 0, [{ type: LOC_TIMESTAMP, value: 0 }]));
    expect(sequencer.poll().frames).toHaveLength(1);
  });

  it('waits on a gap while the clock is idle until the group ends, checking back for the clock to anchor', () => {
    const sequencer = createFrameSequencer({ clock: createPlayoutClock({ now: () => 0 }) });
    sequencer.object(object(0, 0, [{ type: LOC_TIMESTAMP, value: 0 }]));
    sequencer.object(object(1, 0, [{ type: LOC_TIMESTAMP, value: 1_000_000 }]));
    expect(sequencer.poll()).toEqual({ frames: [expect.objectContaining({ groupId: 0 })], waitUs: 50_000 });
    sequencer.groupEnded(0);
    expect(sequencer.poll().frames.map((frame) => frame.groupId)).toEqual([1]);
  });

  it('takes at most maxFrames, judging each when it is taken', () => {
    let now = 0;
    const clock = createPlayoutClock({ now: () => now });
    clock.reportAudio(0);
    const sequencer = createFrameSequencer({ clock, grouping: 'frame' });
    sequencer.object(object(0, 0, [{ type: LOC_TIMESTAMP, value: 100_000 }]));
    sequencer.object(object(1, 0, [{ type: LOC_TIMESTAMP, value: 120_000 }]));
    sequencer.object(object(2, 0, [{ type: LOC_TIMESTAMP, value: 140_000 }]));
    expect(sequencer.poll(1).frames.map((frame) => frame.groupId)).toEqual([0]);
    now = 5_000_000;
    clock.reportAudio(5_000_000);
    sequencer.object(object(3, 0, [{ type: LOC_TIMESTAMP, value: 5_100_000 }]));
    expect(sequencer.poll(1).frames.map((frame) => [frame.groupId, frame.discontinuity])).toEqual([[3, 'gap']]);
    expect(sequencer.stats.late).toBe(2);
    expect(() => sequencer.poll(0)).toThrow(RangeError);
  });

  it('bounds what it holds when nobody polls, resuming at a keyframe after a gap', () => {
    const clock = createPlayoutClock({ now: () => 0 });
    const sequencer = createFrameSequencer({ clock });
    sequencer.object(object(0, 0, [{ type: LOC_TIMESTAMP, value: 0 }]));
    expect(sequencer.poll().frames).toHaveLength(1);
    for (let index = 1; index < 3000; index++) {
      sequencer.object(object(Math.floor(index / 30), index % 30, [{ type: LOC_TIMESTAMP, value: index * 33_333 }]));
    }
    const { frames } = sequencer.poll();
    expect(frames.length).toBeLessThanOrEqual(1100);
    expect(frames[0]).toMatchObject({ key: true, discontinuity: 'gap' });
    expect(sequencer.stats.late).toBeGreaterThan(1800);
  });

  it('bounds a resync candidate too', () => {
    let now = 0;
    const clock = createPlayoutClock({ now: () => now });
    clock.due(0);
    now = 5_000_000;
    const sequencer = createFrameSequencer({ clock });
    sequencer.object(object(1, 0, [{ type: LOC_TIMESTAMP, value: 1_000_000 }]));
    expect(sequencer.poll().frames).toEqual([]);
    for (let index = 1; index < 3000; index++) {
      sequencer.object(object(1, index, [{ type: LOC_TIMESTAMP, value: 1_000_000 + index }]));
    }
    now = 7_000_000;
    expect(sequencer.poll().frames.length).toBeLessThanOrEqual(1100);
    expect(sequencer.stats.late).toBeLessThanOrEqual(3000);
  });

  it('takes keyframe intervals only from groups that can still be delivered', () => {
    const clock = createPlayoutClock({ now: () => 0 });
    const sequencer = createFrameSequencer({ clock });
    for (let group = 10; group < 18; group++) {
      sequencer.object(object(group, 0, [{ type: LOC_TIMESTAMP, value: group * 1_000_000 }]));
      sequencer.groupEnded(group);
    }
    sequencer.poll();
    for (let repeat = 0; repeat < 4; repeat++) {
      sequencer.object(object(9, 0, [{ type: LOC_TIMESTAMP, value: 9_900_000 }]));
    }
    expect(clock.targetLatencyUs).toBe(2_000_000);
  });

  it('says when more is ready past maxFrames', () => {
    const clock = createPlayoutClock({ now: () => 0 });
    clock.reportAudio(0);
    const audio = createFrameSequencer({ clock, grouping: 'frame' });
    audio.object(object(0, 0, [{ type: LOC_TIMESTAMP, value: 10_000 }]));
    audio.object(object(1, 0, [{ type: LOC_TIMESTAMP, value: 30_000 }]));
    expect(audio.poll(1).waitUs).toBe(0);
    expect(audio.poll(1)).toMatchObject({ frames: [expect.objectContaining({ groupId: 1 })], waitUs: undefined });
    const video = createFrameSequencer({ clock });
    video.object(object(0, 0, [{ type: LOC_TIMESTAMP, value: 10_000 }]));
    video.object(object(0, 1, [{ type: LOC_TIMESTAMP, value: 43_333 }]));
    expect(video.poll(1).waitUs).toBe(0);
  });

  it('drops a group older than the one being delivered', () => {
    const clock = createPlayoutClock({ now: () => 0 });
    const sequencer = createFrameSequencer({ clock });
    sequencer.object(object(10, 0, [{ type: LOC_TIMESTAMP, value: 10_000_000 }]));
    sequencer.poll();
    sequencer.object(object(9, 0, [{ type: LOC_TIMESTAMP, value: 9_900_000 }]));
    expect(sequencer.stats).toMatchObject({ late: 0, behind: 1 });
    expect(clock.targetLatencyUs).toBe(2_000_000);
  });

  it('ignores a repeated keyframe still held, even once its timestamp is no longer remembered', () => {
    const clock = createPlayoutClock({ now: () => 0 });
    const sequencer = createFrameSequencer({ clock });
    const times = [0, 100_000, 1_100_000, 2_100_000, 3_100_000, 4_100_000, 5_100_000, 6_100_000, 7_100_000];
    times.forEach((time, group) => {
      sequencer.object(object(group, 0, [{ type: LOC_TIMESTAMP, value: time }]));
    });
    expect(clock.targetLatencyUs).toBe(2_000_000);
    for (let repeat = 0; repeat < 4; repeat++) sequencer.object(object(0, 0, [{ type: LOC_TIMESTAMP, value: 0 }]));
    expect(clock.targetLatencyUs).toBe(2_000_000);
  });
});

// The clock is anchored at local time 0 on timestamp 0, so its position is the local time `now` throughout.
const harness = (options: Partial<Parameters<typeof createFrameSequencer>[0]> = {}) => {
  const state = { now: 0 };
  const clock = createPlayoutClock({ now: () => state.now });
  clock.due(0);
  const sequencer = createFrameSequencer({ clock, ...options });
  const put = (groupId: number, timestampUs: number, objectId = 0) =>
    sequencer.object(object(groupId, objectId, [{ type: LOC_TIMESTAMP, value: timestampUs }]));
  // A group of one frame, as a frame writer sends it: the group's stream ends with its frame.
  const send = (groupId: number, timestampUs: number) => {
    put(groupId, timestampUs);
    sequencer.groupEnded(groupId);
  };
  const groupIds = (frames: { groupId: number }[]) => frames.map((frame) => frame.groupId);
  return { state, clock, sequencer, put, send, groupIds };
};

describe('createFrameSequencer: lateDropUs', () => {
  it('judges lateness by the clock when the option is not set', () => {
    const { state, clock, sequencer, put, groupIds } = harness({ grouping: 'frame' });
    expect(clock.lateDropUs).toBe(40_000);
    state.now = 1_000_000;
    put(0, 900_000);
    put(1, 980_000);
    expect(groupIds(sequencer.poll().frames)).toEqual([1]);
    expect(sequencer.stats.late).toBe(1);
  });

  it("overrides the clock's limit for this sequencer, to drop sooner or keep longer", () => {
    const strict = harness({ grouping: 'frame', lateDropUs: 10_000 });
    strict.state.now = 1_000_000;
    strict.put(0, 980_000);
    expect(strict.sequencer.poll().frames).toEqual([]);
    expect(strict.sequencer.stats.late).toBe(1);

    const lenient = harness({ grouping: 'frame', lateDropUs: 200_000 });
    lenient.state.now = 1_000_000;
    lenient.put(0, 850_000);
    lenient.put(1, 700_000);
    expect(lenient.groupIds(lenient.sequencer.poll().frames)).toEqual([0]);
    expect(lenient.sequencer.stats.late).toBe(1);
    // The clock itself is untouched.
    expect(lenient.clock.lateDropUs).toBe(40_000);
  });

  it('accepts zero: only a frame at or ahead of the position is delivered', () => {
    const { state, sequencer, put, groupIds } = harness({ grouping: 'frame', lateDropUs: 0 });
    state.now = 1_000_000;
    put(0, 999_999);
    put(1, 1_000_000);
    expect(groupIds(sequencer.poll().frames)).toEqual([1]);
  });

  it('never drops a frame as late with Infinity', () => {
    const { state, sequencer, put, groupIds } = harness({ grouping: 'frame', lateDropUs: Number.POSITIVE_INFINITY });
    state.now = 60_000_000;
    put(0, 0);
    put(1, 1_000);
    const { frames } = sequencer.poll();
    expect(groupIds(frames)).toEqual([0, 1]);
    expect(sequencer.stats.late).toBe(0);
  });

  it('refuses a negative or NaN limit', () => {
    const clock = createPlayoutClock({ now: () => 0 });
    expect(() => createFrameSequencer({ clock, grouping: 'frame', lateDropUs: -1 })).toThrow(RangeError);
    expect(() => createFrameSequencer({ clock, grouping: 'frame', lateDropUs: Number.NaN })).toThrow();
    expect(() => createFrameSequencer({ clock, grouping: 'frame', lateDropUs: Number.NEGATIVE_INFINITY })).toThrow(
      RangeError,
    );
  });

  it('refuses it with keyframe grouping, the default or named', () => {
    const clock = createPlayoutClock({ now: () => 0 });
    // @ts-expect-error lateDropUs is frame grouping only.
    expect(() => createFrameSequencer({ clock, lateDropUs: 10_000 })).toThrow(RangeError);
    // @ts-expect-error lateDropUs is frame grouping only.
    expect(() => createFrameSequencer({ clock, grouping: 'keyframe', lateDropUs: Number.POSITIVE_INFINITY })).toThrow(
      RangeError,
    );
  });
});

describe('createFrameSequencer: reorderWindowUs', () => {
  it('refuses a negative, NaN or infinite window', () => {
    const clock = createPlayoutClock({ now: () => 0 });
    expect(() => createFrameSequencer({ clock, grouping: 'frame', reorderWindowUs: -1 })).toThrow(RangeError);
    expect(() => createFrameSequencer({ clock, grouping: 'frame', reorderWindowUs: Number.NaN })).toThrow();
    expect(() => createFrameSequencer({ clock, grouping: 'frame', reorderWindowUs: Number.POSITIVE_INFINITY })).toThrow(
      RangeError,
    );
  });

  it('refuses a window above zero with keyframe grouping, and allows zero', () => {
    const clock = createPlayoutClock({ now: () => 0 });
    // @ts-expect-error a reorder window above zero is frame grouping only.
    expect(() => createFrameSequencer({ clock, reorderWindowUs: 1 })).toThrow(RangeError);
    // @ts-expect-error a reorder window above zero is frame grouping only.
    expect(() => createFrameSequencer({ clock, grouping: 'keyframe', reorderWindowUs: 100_000 })).toThrow(RangeError);
    expect(() => createFrameSequencer({ clock, reorderWindowUs: 0 })).not.toThrow();
    expect(() => createFrameSequencer({ clock, grouping: 'frame', reorderWindowUs: 0 })).not.toThrow();
  });

  it('takes a grouping chosen at runtime with the options both groupings share', () => {
    const clock = createPlayoutClock({ now: () => 0 });
    const make = (grouping: 'keyframe' | 'frame') => createFrameSequencer({ clock, grouping, catchUpAfterUs: 1_000 });
    expect(() => make('keyframe')).not.toThrow();
    expect(() => make('frame')).not.toThrow();
  });

  it('keeps today’s behaviour by default: a later group goes out at once and an earlier one that follows is behind', () => {
    const { state, sequencer, put, groupIds } = harness({ grouping: 'frame' });
    state.now = 1_000_000;
    put(0, 1_000_000);
    expect(groupIds(sequencer.poll().frames)).toEqual([0]);
    put(2, 1_100_000);
    const { frames, waitUs } = sequencer.poll();
    expect(frames).toEqual([
      expect.objectContaining({ groupId: 2, discontinuity: 'gap', missingGroups: { firstGroupId: 1, lastGroupId: 1 } }),
    ]);
    expect(waitUs).toBeUndefined();
    put(1, 1_050_000);
    expect(sequencer.poll().frames).toEqual([]);
    expect(sequencer.stats).toMatchObject({ late: 0, behind: 1 });
    expect(sequencer.stats.delivered).toBe(2);
  });

  it('holds a frame for the missing group and delivers both in order, with no gap, when it arrives in time', () => {
    const { state, sequencer, send, groupIds } = harness({ grouping: 'frame', reorderWindowUs: 100_000 });
    state.now = 1_000_000;
    send(0, 1_000_000);
    expect(groupIds(sequencer.poll().frames)).toEqual([0]);
    state.now = 1_010_000;
    send(2, 1_500_000);
    send(3, 1_520_000);
    expect(sequencer.poll()).toEqual({ frames: [], waitUs: 100_000 });
    state.now = 1_060_000;
    send(1, 1_400_000);
    const { frames } = sequencer.poll();
    expect(groupIds(frames)).toEqual([1, 2, 3]);
    for (const frame of frames) {
      expect(frame.discontinuity).toBeUndefined();
      expect(frame.missingGroups).toBeUndefined();
    }
    expect(sequencer.stats).toMatchObject({ delivered: 4, late: 0 });
  });

  it('reports the wait that remains while it holds, counted from when the held group arrived', () => {
    const { state, sequencer, put } = harness({ grouping: 'frame', reorderWindowUs: 100_000 });
    state.now = 1_000_000;
    put(0, 1_000_000);
    sequencer.poll();
    state.now = 1_010_000;
    put(2, 1_500_000);
    expect(sequencer.poll().waitUs).toBe(100_000);
    state.now = 1_040_000;
    expect(sequencer.poll()).toEqual({ frames: [], waitUs: 70_000 });
    // A later frame of the same group, or a newer group, does not move the end of the wait.
    put(2, 1_510_000, 1);
    put(3, 1_520_000);
    state.now = 1_100_000;
    expect(sequencer.poll()).toEqual({ frames: [], waitUs: 10_000 });
  });

  it('delivers the held frames as a gap when the window ends, naming the groups that never came', () => {
    const { state, sequencer, put } = harness({ grouping: 'frame', reorderWindowUs: 100_000 });
    state.now = 1_000_000;
    put(0, 1_000_000);
    sequencer.poll();
    state.now = 1_010_000;
    put(3, 1_500_000);
    put(5, 1_520_000);
    expect(sequencer.poll().waitUs).toBe(100_000);
    state.now = 1_109_999;
    expect(sequencer.poll()).toEqual({ frames: [], waitUs: 1 });
    state.now = 1_110_000;
    const { frames, waitUs } = sequencer.poll();
    expect(frames.map((frame) => [frame.groupId, frame.discontinuity, frame.missingGroups])).toEqual([
      [3, 'gap', { firstGroupId: 1, lastGroupId: 2 }],
      [5, 'gap', { firstGroupId: 4, lastGroupId: 4 }],
    ]);
    expect(waitUs).toBeUndefined();
    // What arrives for the missing groups now is behind.
    put(1, 1_400_000);
    put(4, 1_400_000);
    expect(sequencer.poll().frames).toEqual([]);
    expect(sequencer.stats).toMatchObject({ late: 0, behind: 2 });
  });

  it('does not hold the frame that follows the last delivered group once that group ended', () => {
    const { state, sequencer, send, groupIds } = harness({ grouping: 'frame', reorderWindowUs: 100_000 });
    state.now = 1_000_000;
    send(7, 1_000_000);
    send(8, 1_020_000);
    // The first group has no earlier one to wait for.
    expect(groupIds(sequencer.poll().frames)).toEqual([7, 8]);
    send(9, 1_040_000);
    expect(sequencer.poll()).toMatchObject({ waitUs: undefined });
  });

  it('ends the wait at once when the group missing ended or was reset with nothing in it', () => {
    for (const end of ['groupEnded', 'groupReset'] as const) {
      const { state, sequencer, send } = harness({ grouping: 'frame', reorderWindowUs: 100_000 });
      state.now = 1_000_000;
      send(0, 1_000_000);
      sequencer.poll();
      state.now = 1_010_000;
      send(2, 1_500_000);
      expect(sequencer.poll()).toEqual({ frames: [], waitUs: 100_000 });
      sequencer[end](1);
      const { frames } = sequencer.poll();
      // The group is lost, which the frame says; but it did not wait for the window.
      expect(frames).toEqual([
        expect.objectContaining({
          groupId: 2,
          discontinuity: 'gap',
          missingGroups: { firstGroupId: 1, lastGroupId: 1 },
        }),
      ]);
    }
  });

  it('remembers a missing group that ended before the group in front of it arrived', () => {
    const { state, sequencer, send, groupIds } = harness({
      grouping: 'frame',
      reorderWindowUs: 2_000_000,
      lateDropUs: Number.POSITIVE_INFINITY,
    });
    state.now = 1_000_000;
    send(0, 1_000_000);
    expect(groupIds(sequencer.poll().frames)).toEqual([0]);
    state.now = 1_060_000;
    send(3, 1_060_000);
    expect(sequencer.poll().frames).toEqual([]);
    // Group 2 is over while group 1 is still missing: when 1 comes, 3 does not wait out the window for 2.
    sequencer.groupReset(2);
    expect(sequencer.poll().frames).toEqual([]);
    state.now = 1_070_000;
    send(1, 1_020_000);
    const { frames } = sequencer.poll();
    expect(groupIds(frames)).toEqual([1, 3]);
    expect(frames[1]).toMatchObject({ discontinuity: 'gap', missingGroups: { firstGroupId: 2, lastGroupId: 2 } });
  });

  it('remembers a group that ended before anything was delivered, and again after a restart', () => {
    for (const end of ['groupEnded', 'groupReset'] as const) {
      const { state, sequencer, send, groupIds } = harness({
        grouping: 'frame',
        reorderWindowUs: 2_000_000,
        lateDropUs: Number.POSITIVE_INFINITY,
      });
      for (const round of [0, 1]) {
        if (round === 1) sequencer.restart();
        const base = 10_000_000 * (round + 1);
        state.now = base;
        // Concurrent group streams: group 1's empty end lands before group 0's frame, and before any floor exists.
        sequencer[end](1);
        expect(sequencer.poll().frames).toEqual([]);
        send(0, base);
        expect(groupIds(sequencer.poll().frames)).toEqual([0]);
        state.now = base + 40_000;
        send(2, base + 40_000);
        const { frames, waitUs } = sequencer.poll();
        expect(waitUs).toBeUndefined();
        expect(groupIds(frames)).toEqual([2]);
        expect(frames[0]).toMatchObject({ missingGroups: { firstGroupId: 1, lastGroupId: 1 } });
      }
    }
  });

  it('waits by group with groups of several frames: the next group is due, a later object of the last one still plays', () => {
    const { state, sequencer, put } = harness({
      grouping: 'frame',
      reorderWindowUs: 2_000_000,
      lateDropUs: Number.POSITIVE_INFINITY,
    });
    const taken = () => sequencer.poll().frames.map((frame) => [frame.groupId, frame.objectId]);
    state.now = 1_000_000;
    put(0, 1_000_000, 0);
    put(0, 1_020_000, 1);
    expect(taken()).toEqual([
      [0, 0],
      [0, 1],
    ]);
    // Group 2 waits for group 1; group 0's next object is not held behind that wait.
    state.now = 1_060_000;
    put(2, 1_060_000, 0);
    expect(taken()).toEqual([]);
    put(0, 1_040_000, 2);
    expect(taken()).toEqual([[0, 2]]);
    sequencer.groupEnded(0);
    put(1, 1_050_000, 0);
    sequencer.groupEnded(1);
    expect(taken()).toEqual([
      [1, 0],
      [2, 0],
    ]);
    // After a group of several frames that ended, the next group goes out at once.
    sequencer.groupEnded(2);
    put(3, 1_080_000, 0);
    expect(taken()).toEqual([[3, 0]]);
  });

  it('holds the next group while the group taken before it is open, and delivers a straggler of that group first', () => {
    const { state, sequencer, put } = harness({ grouping: 'frame', reorderWindowUs: 100_000 });
    const taken = () => sequencer.poll().frames.map((frame) => [frame.groupId, frame.objectId, frame.discontinuity]);
    state.now = 1_000_000;
    put(0, 1_100_000, 0);
    put(0, 1_120_000, 1);
    expect(taken()).toEqual([
      [0, 0, undefined],
      [0, 1, undefined],
    ]);
    // Group 1's first frame arrives before group 0's last, which was sent before it on a stream of its own.
    state.now = 1_030_000;
    put(1, 1_160_000, 0);
    expect(sequencer.poll()).toEqual({ frames: [], waitUs: 100_000 });
    state.now = 1_045_000;
    put(1, 1_180_000, 1);
    expect(sequencer.poll()).toEqual({ frames: [], waitUs: 85_000 });
    state.now = 1_060_000;
    put(0, 1_140_000, 2);
    // The straggler goes out at once; the next group waits on for group 0's end, which comes with it.
    expect(taken()).toEqual([[0, 2, undefined]]);
    sequencer.groupEnded(0);
    expect(taken()).toEqual([
      [1, 0, undefined],
      [1, 1, undefined],
    ]);
    expect(sequencer.stats).toMatchObject({ delivered: 5, late: 0, behind: 0 });
  });

  it('ends the hold for an open group at once when that group is reset, or when it ended while its frames were held', () => {
    const reset = harness({ grouping: 'frame', reorderWindowUs: 100_000 });
    reset.state.now = 1_000_000;
    reset.put(0, 1_100_000);
    expect(reset.groupIds(reset.sequencer.poll().frames)).toEqual([0]);
    reset.put(1, 1_120_000);
    expect(reset.sequencer.poll().frames).toEqual([]);
    reset.sequencer.groupReset(0);
    expect(reset.groupIds(reset.sequencer.poll().frames)).toEqual([1]);

    // The end arrives before the group's frames are taken: the record of it outlives them.
    const ended = harness({ grouping: 'frame', reorderWindowUs: 100_000 });
    ended.state.now = 1_000_000;
    ended.put(0, 1_100_000);
    ended.sequencer.groupEnded(0);
    ended.put(1, 1_120_000);
    expect(ended.groupIds(ended.sequencer.poll().frames)).toEqual([0, 1]);
    ended.put(2, 1_140_000);
    expect(ended.sequencer.poll()).toEqual({ frames: [], waitUs: 100_000 });
  });

  it('delivers the next group when the window ends with the group before it still open, and drops its straggler', () => {
    const { state, sequencer, put } = harness({ grouping: 'frame', reorderWindowUs: 100_000 });
    state.now = 1_000_000;
    put(0, 1_200_000, 0);
    sequencer.poll();
    state.now = 1_010_000;
    put(1, 1_240_000, 0);
    expect(sequencer.poll()).toEqual({ frames: [], waitUs: 100_000 });
    state.now = 1_110_000;
    // Nothing was seen missing, so no gap.
    expect(sequencer.poll().frames).toEqual([expect.not.objectContaining({ discontinuity: expect.anything() })]);
    put(0, 1_220_000, 1);
    expect(sequencer.poll().frames).toEqual([]);
    expect(sequencer.stats).toMatchObject({ delivered: 2, behind: 1 });
  });

  it('ends the wait for an empty group reset before the later one arrives', () => {
    const { state, sequencer, send, groupIds } = harness({ grouping: 'frame', reorderWindowUs: 100_000 });
    state.now = 1_000_000;
    send(0, 1_000_000);
    sequencer.poll();
    sequencer.groupReset(1);
    send(2, 1_500_000);
    expect(groupIds(sequencer.poll().frames)).toEqual([2]);
  });

  it('keeps waiting when a group that ended is not the one next in line', () => {
    const { state, sequencer, put } = harness({ grouping: 'frame', reorderWindowUs: 100_000 });
    state.now = 1_000_000;
    put(0, 1_000_000);
    sequencer.poll();
    put(3, 1_500_000);
    sequencer.groupEnded(2);
    expect(sequencer.poll().frames).toEqual([]);
  });

  it('drops a held frame that is late by the time its wait ends', () => {
    const { state, sequencer, send } = harness({ grouping: 'frame', reorderWindowUs: 500_000 });
    state.now = 1_000_000;
    send(0, 1_000_000);
    sequencer.poll();
    state.now = 1_010_000;
    send(2, 1_050_000);
    expect(sequencer.poll()).toEqual({ frames: [], waitUs: 500_000 });
    state.now = 1_510_000;
    expect(sequencer.poll().frames).toEqual([]);
    expect(sequencer.stats.late).toBe(1);
    send(3, 1_520_000);
    const { frames } = sequencer.poll();
    expect(frames).toEqual([
      expect.objectContaining({ groupId: 3, discontinuity: 'gap', missingGroups: { firstGroupId: 1, lastGroupId: 2 } }),
    ]);
  });

  it('judges a held frame against the lateDropUs of the sequencer', () => {
    const { state, sequencer, put, groupIds } = harness({
      grouping: 'frame',
      reorderWindowUs: 100_000,
      lateDropUs: Number.POSITIVE_INFINITY,
    });
    state.now = 1_000_000;
    put(0, 1_000_000);
    sequencer.poll();
    state.now = 1_010_000;
    put(2, 1_050_000);
    sequencer.poll();
    state.now = 5_000_000;
    expect(groupIds(sequencer.poll().frames)).toEqual([2]);
    expect(sequencer.stats.late).toBe(0);
  });

  it('starts over after a restart: the first group is not held', () => {
    const { state, clock, sequencer, put, groupIds } = harness({ grouping: 'frame', reorderWindowUs: 100_000 });
    state.now = 1_000_000;
    put(0, 1_000_000);
    sequencer.poll();
    put(2, 1_500_000);
    expect(sequencer.poll().frames).toEqual([]);
    sequencer.restart();
    clock.due(1_000_000);
    put(40, 1_000_000);
    expect(sequencer.poll().frames).toEqual([expect.objectContaining({ groupId: 40, discontinuity: 'restart' })]);
    expect(groupIds(sequencer.poll().frames)).toEqual([]);
  });
});

// Groups of several audio frames, as a publisher opening one group a second sends them (a customer's AAC test: 47 AAC-LC
// frames of 1024 samples at 48 kHz to a group). Each frame arrives 100 ms before its timestamp and its group's end with
// its last frame, except that group 0's last frame arrives `lateByUs` after group 1's first. The sequencer is polled
// after every event and whenever a wait it reported ends, as a frame reader does.
const straggler = (reorderWindowUs: number, lateByUs: number) => {
  const { state, sequencer, put } = harness({ grouping: 'frame', reorderWindowUs });
  const frameUs = 21_333;
  const perGroup = 47;
  const startUs = 1_000_000;
  const timestamp = (groupId: number, objectId: number) => startUs + (groupId * perGroup + objectId) * frameUs;
  type Event = { at: number; run: () => void };
  const events: Event[] = [];
  for (const groupId of [0, 1, 2]) {
    for (let objectId = 0; objectId < perGroup; objectId++) {
      const last = objectId === perGroup - 1;
      const at = groupId === 0 && last ? timestamp(1, 0) - 100_000 + lateByUs : timestamp(groupId, objectId) - 100_000;
      events.push({ at, run: () => put(groupId, timestamp(groupId, objectId), objectId) });
      if (last) events.push({ at, run: () => sequencer.groupEnded(groupId) });
    }
  }
  events.sort((a, b) => a.at - b.at);
  const taken: [number, number][] = [];
  let pollAt: number | undefined;
  const poll = () => {
    const { frames, waitUs } = sequencer.poll();
    for (const frame of frames) taken.push([frame.groupId, frame.objectId]);
    pollAt = waitUs === undefined ? undefined : state.now + waitUs;
  };
  for (const event of events) {
    while (pollAt !== undefined && pollAt < event.at) {
      state.now = pollAt;
      poll();
    }
    state.now = event.at;
    event.run();
    poll();
  }
  return { taken, stats: sequencer.stats, timestamp };
};

describe('createFrameSequencer: reorderWindowUs, a straggler from the group before', () => {
  const inOrder = [0, 1, 2].flatMap((groupId) => Array.from({ length: 47 }, (_, objectId) => [groupId, objectId]));

  it.each([
    [150_000, 20_000],
    [150_000, 45_000],
    [300_000, 21_000],
    [300_000, 43_000],
  ])(
    'with a %i µs window, keeps a frame of the previous group arriving %i µs after the next group’s first, in order',
    (windowUs, lateByUs) => {
      const { taken, stats } = straggler(windowUs, lateByUs);
      expect(taken).toEqual(inOrder);
      expect(stats).toMatchObject({ delivered: 141, late: 0, behind: 0 });
    },
  );

  it('drops it as behind without a window, as before', () => {
    const { taken, stats } = straggler(0, 30_000);
    expect(taken).toEqual(inOrder.filter(([groupId, objectId]) => !(groupId === 0 && objectId === 46)));
    expect(stats).toMatchObject({ delivered: 140, late: 0, behind: 1 });
  });

  it('holds for a group whose late frame is delivered after all, once another track resets the clock', () => {
    const { state, clock, sequencer, put } = harness({ grouping: 'frame', reorderWindowUs: 100_000 });
    const taken = () => sequencer.poll().frames.map((frame) => [frame.groupId, frame.objectId]);
    state.now = 1_000_000;
    put(0, 900_000, 0);
    expect(taken()).toEqual([]);
    expect(sequencer.stats.late).toBe(1);
    clock.reset();
    expect(taken()).toEqual([[0, 0]]);
    // Group 0 never ended: group 1 waits for its next frame.
    put(1, 1_000_000, 0);
    expect(taken()).toEqual([]);
    put(0, 920_000, 1);
    expect(taken()).toEqual([[0, 1]]);
    sequencer.groupEnded(0);
    expect(taken()).toEqual([[1, 0]]);
    expect(sequencer.stats).toMatchObject({ late: 0, behind: 0 });
  });

  it('holds for a group whose late frame a resync delivers', () => {
    const { state, clock, sequencer, put } = harness({ grouping: 'frame', reorderWindowUs: 100_000 });
    const taken = () => sequencer.poll().frames.map((frame) => [frame.groupId, frame.objectId, frame.discontinuity]);
    state.now = 1_000_000;
    put(0, 900_000, 0);
    expect(taken()).toEqual([]);
    state.now = 1_000_000 + clock.targetLatencyUs;
    expect(taken()).toEqual([[0, 0, 'resync']]);
    put(1, 1_000_000, 0);
    expect(taken()).toEqual([]);
    put(0, 920_000, 1);
    sequencer.groupEnded(0);
    expect(taken()).toEqual([
      [0, 1, undefined],
      [1, 0, undefined],
    ]);
  });

  it('keeps the end of a group that came while its late frame and a later one were held apart', () => {
    const { state, clock, sequencer, put, groupIds } = harness({ grouping: 'frame', reorderWindowUs: 100_000 });
    state.now = 1_000_000;
    put(0, 900_000, 0);
    expect(sequencer.poll().frames).toEqual([]);
    put(0, 920_000, 1);
    sequencer.groupEnded(0);
    clock.reset();
    expect(groupIds(sequencer.poll().frames)).toEqual([0, 0]);
    // Group 0 is over, so group 1 is not held.
    put(1, 1_000_000, 0);
    expect(groupIds(sequencer.poll().frames)).toEqual([1]);
  });

  it('keeps the end of a group that came while its late frame was the candidate, once a later frame of it takes over', () => {
    const { state, clock, sequencer, put, groupIds } = harness({ grouping: 'frame', reorderWindowUs: 100_000 });
    state.now = 1_000_000;
    put(0, 900_000, 0);
    expect(sequencer.poll().frames).toEqual([]);
    put(0, 905_000, 1);
    sequencer.groupEnded(0);
    // Object 1 is late too, and becomes the candidate in object 0's place.
    expect(sequencer.poll().frames).toEqual([]);
    expect(sequencer.stats.late).toBe(2);
    clock.reset();
    expect(groupIds(sequencer.poll().frames)).toEqual([0]);
    // Group 0 is over, so group 1 is not held.
    put(1, 1_000_000, 0);
    expect(groupIds(sequencer.poll().frames)).toEqual([1]);
  });

  it('drops it as behind once the window has passed, and the next group went out', () => {
    const { taken, stats } = straggler(20_000, 45_000);
    expect(taken).toEqual(inOrder.filter(([groupId, objectId]) => !(groupId === 0 && objectId === 46)));
    expect(stats).toMatchObject({ delivered: 140, behind: 1 });
  });
});

describe('createFrameSequencer: catchUpAfterUs', () => {
  it('refuses a value that is not positive and finite', () => {
    const clock = createPlayoutClock({ now: () => 0 });
    expect(() => createFrameSequencer({ clock, catchUpAfterUs: 0 })).toThrow(RangeError);
    expect(() => createFrameSequencer({ clock, catchUpAfterUs: -5 })).toThrow(RangeError);
    expect(() => createFrameSequencer({ clock, catchUpAfterUs: Number.POSITIVE_INFINITY })).toThrow(RangeError);
    expect(() => createFrameSequencer({ clock, catchUpAfterUs: Number.NaN })).toThrow();
    expect(() => createFrameSequencer({ clock, catchUpAfterUs: 1 })).not.toThrow();
    expect(() => createFrameSequencer({ clock, grouping: 'frame', catchUpAfterUs: 200_000 })).not.toThrow();
  });

  it('refuses a function whose result is not positive and finite, at creation and at each read', () => {
    const clock = createPlayoutClock({ now: () => 0 });
    expect(() => createFrameSequencer({ clock, catchUpAfterUs: () => 0 })).toThrow(RangeError);
    expect(() => createFrameSequencer({ clock, catchUpAfterUs: () => -1 })).toThrow(RangeError);
    expect(() => createFrameSequencer({ clock, catchUpAfterUs: () => Number.POSITIVE_INFINITY })).toThrow(RangeError);
    expect(() => createFrameSequencer({ clock, catchUpAfterUs: () => Number.NaN })).toThrow(TypeError);
    // @ts-expect-error the function must return a number
    expect(() => createFrameSequencer({ clock, catchUpAfterUs: () => undefined })).toThrow(TypeError);
    const seen: number[] = [];
    createFrameSequencer({
      clock,
      catchUpAfterUs: (t) => {
        seen.push(t);
        return t / 2;
      },
    });
    expect(seen).toEqual([2_000_000]);

    let result = 100_000;
    const { state, sequencer, put } = harness({ grouping: 'frame', catchUpAfterUs: () => result });
    put(0, 0);
    sequencer.poll();
    result = 0;
    state.now = 1_000_000;
    put(1, 100_000);
    expect(() => sequencer.poll()).toThrow(RangeError);
  });

  // The target latency follows the keyframe interval: keyframes 330 ms apart give 660 ms. A fixed 1 s threshold is
  // then above it, and the sequencer resyncs on the late frames before a catch-up; a function of the target follows
  // it down and catches up first.
  describe.each(['keyframe', 'frame'] as const)(
    'when the target latency drops below a fixed value, %s grouping',
    (grouping) => {
      const run = (catchUpAfterUs: number | ((targetLatencyUs: number) => number)) => {
        const state = { now: 0 };
        const clock = createPlayoutClock({ now: () => state.now });
        for (let i = 0; i < 4; i++) clock.reportKeyframeInterval(330_000);
        clock.due(0);
        const sequencer = createFrameSequencer({ clock, grouping, catchUpAfterUs });
        const frameUs = 33_000;
        // On time for ten frames, then 800 ms late from there on: past the 660 ms target, as behind a relay backlog.
        for (let k = 0; k < 120; k++) {
          state.now = k * frameUs;
          const timestampUs = k * frameUs - (k >= 10 ? 800_000 : 0);
          const [groupId, objectId] = grouping === 'frame' ? [k, 0] : [Math.floor(k / 10), k % 10];
          sequencer.object(object(groupId, objectId, [{ type: LOC_TIMESTAMP, value: timestampUs }]));
          const poll = sequencer.poll();
          const resync = poll.frames.some((frame) => frame.discontinuity === 'resync');
          // A poll that both resyncs and signals would have the reader replace a subscription it just resynced.
          if (poll.catchUp && resync) return { targetLatencyUs: clock.targetLatencyUs, first: 'both' };
          if (poll.catchUp) return { targetLatencyUs: clock.targetLatencyUs, first: 'catchUp' };
          if (resync) return { targetLatencyUs: clock.targetLatencyUs, first: 'resync' };
        }
        return { targetLatencyUs: clock.targetLatencyUs, first: 'neither' };
      };

      it('a fixed value above the target never catches up: the resync comes first', () => {
        expect(run(1_000_000)).toEqual({ targetLatencyUs: 660_000, first: 'resync' });
      });

      it('a function of the target latency catches up before the resync', () => {
        expect(run((t) => Math.min(1_000_000, t / 2))).toEqual({ targetLatencyUs: 660_000, first: 'catchUp' });
      });

      it('a threshold equal to the target resyncs alone', () => {
        expect(run((t) => t)).toEqual({ targetLatencyUs: 660_000, first: 'resync' });
      });

      // A poller that does not poll for a while finds both deadlines passed at once. Which comes first follows the
      // threshold: below the target the catch-up was due first, at or above it the resync was.
      const skip = (catchUpAfterUs: number | ((targetLatencyUs: number) => number)) => {
        const state = { now: 0 };
        const clock = createPlayoutClock({ now: () => state.now });
        for (let i = 0; i < 4; i++) clock.reportKeyframeInterval(330_000);
        clock.due(0);
        const sequencer = createFrameSequencer({ clock, grouping, catchUpAfterUs });
        const put = (k: number) => {
          const timestampUs = state.now - (k >= 10 ? 800_000 : 0);
          const [groupId, objectId] = grouping === 'frame' ? [k, 0] : [Math.floor(k / 10), k % 10];
          sequencer.object(object(groupId, objectId, [{ type: LOC_TIMESTAMP, value: timestampUs }]));
        };
        // Polled at every frame until one is dropped as late: the resync's wait starts.
        let k = 0;
        for (let poll = sequencer.poll(); poll.waitUs === undefined; k++) {
          state.now = k * 33_000;
          put(k);
          poll = sequencer.poll();
          expect(poll.catchUp).toBeUndefined();
        }
        // The next late frame, and the next poll, come 1.1 s later: past both deadlines.
        state.now += 1_100_000;
        put(k);
        return sequencer.poll();
      };

      it('a poll that finds both due resyncs alone when the threshold is above the target', () => {
        const poll = skip(1_000_000);
        expect(poll.catchUp).toBeUndefined();
        expect(poll.frames[0]?.discontinuity).toBe('resync');
      });

      it('a poll that finds both due signals the catch-up alone when the threshold is below the target', () => {
        const poll = skip((t) => t / 2);
        expect(poll.catchUp).toBe(true);
        expect(poll.frames).toEqual([]);
      });
    },
  );

  // The replacement's time is fixed when the catch-up is signalled: a target that drops afterwards does not cut it short.
  it.each(['keyframe', 'frame'] as const)(
    'keeps the replacement its time when the target latency drops after the signal, %s grouping',
    (grouping) => {
      const state = { now: 0 };
      const clock = createPlayoutClock({ now: () => state.now });
      clock.due(0);
      const sequencer = createFrameSequencer({ clock, grouping, catchUpAfterUs: (t) => Math.min(1_000_000, t / 2) });
      // 2.5 s late, past the 2 s target. Keyframe groups two IDs apart report no interval of their own.
      const lateFrame = (k: number) => {
        const [groupId, objectId] = grouping === 'frame' ? [k, 0] : [2 * Math.floor(k / 10), k % 10];
        sequencer.object(object(groupId, objectId, [{ type: LOC_TIMESTAMP, value: state.now - 2_500_000 }]));
      };
      let k = 0;
      let poll: ReturnType<typeof sequencer.poll> | undefined;
      for (state.now = 10_000_000; !poll?.catchUp; state.now += 10_000) {
        lateFrame(k++);
        poll = sequencer.poll();
        expect(poll.frames).toEqual([]);
      }
      // Signalled 1 s into the streak at the 2 s target: the replacement has 1 s.
      const signalledUs = state.now - 10_000;
      expect(signalledUs).toBe(11_000_000);
      // 10 ms later, keyframes 330 ms apart lower the target to 660 ms, which makes the resync overdue on its own.
      for (let i = 0; i < 4; i++) clock.reportKeyframeInterval(330_000);
      expect(clock.targetLatencyUs).toBe(660_000);
      for (; state.now < signalledUs + 1_000_000; state.now += 33_000) {
        lateFrame(k++);
        const later = sequencer.poll();
        expect(later.frames).toEqual([]);
        expect(later.catchUp).toBeUndefined();
      }
      expect(sequencer.stats.resyncs).toBe(0);
      // No replacement came: the resync falls back.
      state.now = signalledUs + 1_000_000;
      lateFrame(k);
      expect(sequencer.poll().frames[0]?.discontinuity).toBe('resync');
    },
  );

  // A late streak that began under the 2 s default: when keyframes 330 ms apart then lower the target to 660 ms, both
  // the catch-up and the resync are overdue at the next poll, and the catch-up comes first.
  it.each(['keyframe', 'frame'] as const)('reads a target latency that drops mid-streak, %s grouping', (grouping) => {
    const state = { now: 0 };
    const clock = createPlayoutClock({ now: () => state.now });
    clock.due(0);
    const seen: number[] = [];
    const sequencer = createFrameSequencer({
      clock,
      grouping,
      catchUpAfterUs: (t) => {
        seen.push(t);
        return Math.min(1_000_000, t / 2);
      },
    });
    // 2.5 s late, past the 2 s target. Keyframe groups two IDs apart report no interval of their own.
    const lateFrame = (k: number) => {
      const [groupId, objectId] = grouping === 'frame' ? [k, 0] : [2 * Math.floor(k / 10), k % 10];
      sequencer.object(object(groupId, objectId, [{ type: LOC_TIMESTAMP, value: state.now - 2_500_000 }]));
    };
    state.now = 10_000_000;
    let k = 0;
    for (; state.now < 10_700_000; state.now += 33_000) {
      lateFrame(k++);
      const poll = sequencer.poll();
      expect(poll.frames).toEqual([]);
      expect(poll.catchUp).toBeUndefined();
    }
    expect(seen.at(-1)).toBe(2_000_000);
    for (let i = 0; i < 4; i++) clock.reportKeyframeInterval(330_000);
    lateFrame(k);
    const poll = sequencer.poll();
    expect(poll.catchUp).toBe(true);
    expect(poll.frames).toEqual([]);
    expect(seen.at(-1)).toBe(660_000);
    expect(sequencer.stats.resyncs).toBe(0);
    // The replacement is asynchronous: the late subscription keeps delivering meanwhile. It has the target latency less
    // the threshold, 330 ms, before a resync, as when the catch-up comes in time.
    const signalledUs = state.now;
    for (state.now += 33_000; state.now < signalledUs + 330_000; state.now += 33_000) {
      lateFrame(++k);
      const later = sequencer.poll();
      expect(later.frames).toEqual([]);
      expect(later.waitUs).toBeGreaterThan(0);
    }
    expect(sequencer.stats.resyncs).toBe(0);
    // No replacement came: the resync falls back.
    state.now = signalledUs + 340_000;
    lateFrame(++k);
    expect(sequencer.poll().frames[0]?.discontinuity).toBe('resync');
  });

  it('signals a catch-up once frames have kept arriving late for that long with none delivered', () => {
    const { state, sequencer, put } = harness({ grouping: 'frame', catchUpAfterUs: 200_000 });
    put(0, 0);
    expect(sequencer.poll().frames).toHaveLength(1);
    state.now = 1_000_000;
    put(1, 100_000);
    expect(sequencer.poll().catchUp).toBeUndefined();
    state.now = 1_100_000;
    put(2, 200_000);
    expect(sequencer.poll().catchUp).toBeUndefined();
    state.now = 1_199_999;
    put(3, 300_000);
    expect(sequencer.poll().catchUp).toBeUndefined();
    state.now = 1_200_000;
    put(4, 400_000);
    const poll = sequencer.poll();
    expect(poll).toMatchObject({ frames: [], catchUp: true });
    expect(sequencer.stats.late).toBe(4);
  });

  it('signals it once, until a frame is delivered', () => {
    const { state, sequencer, put } = harness({ grouping: 'frame', catchUpAfterUs: 200_000 });
    put(0, 0);
    sequencer.poll();
    for (const at of [1_000_000, 1_250_000]) {
      state.now = at;
      put(Math.floor(at / 1000), at - 900_000);
      expect(sequencer.poll().catchUp).toBe(at === 1_250_000 ? true : undefined);
    }
    state.now = 1_400_000;
    put(2000, 500_000);
    expect(sequencer.poll().catchUp).toBeUndefined();
    state.now = 2_000_000;
    put(3000, 1_000_000);
    expect(sequencer.poll().catchUp).toBeUndefined();
  });

  it('is armed again by a delivery', () => {
    const { state, sequencer, put, groupIds } = harness({ grouping: 'frame', catchUpAfterUs: 200_000 });
    put(0, 0);
    sequencer.poll();
    state.now = 1_000_000;
    put(1, 100_000);
    sequencer.poll();
    state.now = 1_300_000;
    put(2, 200_000);
    expect(sequencer.poll().catchUp).toBe(true);
    // A frame on time: the backlog is gone.
    put(3, 1_300_000);
    const delivered = sequencer.poll();
    expect(groupIds(delivered.frames)).toEqual([3]);
    expect(delivered.catchUp).toBeUndefined();
    // Lateness counts from its start again, not from the earlier one.
    state.now = 2_000_000;
    put(4, 1_000_000);
    expect(sequencer.poll().catchUp).toBeUndefined();
    state.now = 2_300_000;
    put(5, 1_100_000);
    expect(sequencer.poll().catchUp).toBe(true);
  });

  it('does not count lateness that began before a delivery', () => {
    const { state, sequencer, put } = harness({ grouping: 'frame', catchUpAfterUs: 200_000 });
    put(0, 0);
    sequencer.poll();
    state.now = 1_000_000;
    put(1, 100_000);
    sequencer.poll();
    state.now = 1_150_000;
    put(2, 1_150_000);
    expect(sequencer.poll().frames).toHaveLength(1);
    state.now = 1_300_000;
    put(3, 200_000);
    expect(sequencer.poll().catchUp).toBeUndefined();
  });

  it('does not signal for one late frame followed by silence', () => {
    const { state, sequencer, put } = harness({ grouping: 'frame', catchUpAfterUs: 200_000 });
    put(0, 0);
    sequencer.poll();
    state.now = 1_000_000;
    put(1, 100_000);
    expect(sequencer.poll().catchUp).toBeUndefined();
    for (const at of [1_300_000, 3_000_000, 60_000_000]) {
      state.now = at;
      expect(sequencer.poll().catchUp).toBeUndefined();
    }
  });

  it('does not count a late frame judged again when another track moves the shared clock', () => {
    const { state, clock, sequencer, put } = harness({ grouping: 'frame', catchUpAfterUs: 200_000 });
    state.now = 1_000_000;
    put(0, 1_000_000);
    sequencer.poll();
    state.now = 1_100_000;
    put(1, 900_000);
    expect(sequencer.poll().catchUp).toBeUndefined();
    expect(sequencer.stats.late).toBe(1);
    // Audio on another track re-anchors the clock far ahead: the held candidate is judged late again, with no arrival.
    state.now = 1_500_000;
    clock.reportAudio(5_000_000);
    expect(sequencer.poll().catchUp).toBeUndefined();
    state.now = 2_000_000;
    expect(sequencer.poll().catchUp).toBeUndefined();
  });

  it('is never signalled when the option is not set', () => {
    const { state, sequencer, put } = harness({ grouping: 'frame' });
    put(0, 0);
    sequencer.poll();
    for (let step = 1; step <= 10; step++) {
      state.now = step * 100_000;
      put(step, 0);
      expect(sequencer.poll().catchUp).toBeUndefined();
    }
  });

  it('is never signalled when no frame is late, as with a limit of Infinity', () => {
    const { state, sequencer, put } = harness({
      grouping: 'frame',
      catchUpAfterUs: 100_000,
      lateDropUs: Number.POSITIVE_INFINITY,
    });
    put(0, 0);
    sequencer.poll();
    for (let step = 1; step <= 10; step++) {
      state.now = step * 100_000;
      put(step, 0);
      expect(sequencer.poll().catchUp).toBeUndefined();
    }
  });

  it('forgets the lateness seen before a restart', () => {
    const { state, clock, sequencer, put } = harness({ grouping: 'frame', catchUpAfterUs: 200_000 });
    put(0, 0);
    sequencer.poll();
    state.now = 1_000_000;
    put(1, 100_000);
    expect(sequencer.poll().catchUp).toBeUndefined();
    sequencer.restart();
    state.now = 1_150_000;
    clock.due(1_150_000);
    state.now = 1_250_000;
    put(2, 0);
    const poll = sequencer.poll();
    expect(poll.frames).toEqual([]);
    expect(poll.catchUp).toBeUndefined();
    expect(sequencer.stats.late).toBe(2);
  });

  it('signals a catch-up again after a restart once a frame has been delivered on the new subscription', () => {
    const { state, clock, sequencer, put } = harness({ grouping: 'frame', catchUpAfterUs: 200_000 });
    put(0, 0);
    sequencer.poll();
    state.now = 1_000_000;
    put(1, 100_000);
    sequencer.poll();
    state.now = 1_300_000;
    put(2, 200_000);
    expect(sequencer.poll().catchUp).toBe(true);
    sequencer.restart();
    clock.due(1_300_000);
    put(0, 1_300_000);
    expect(sequencer.poll().frames).toHaveLength(1);
    state.now = 2_000_000;
    put(1, 0);
    expect(sequencer.poll().catchUp).toBeUndefined();
    state.now = 2_200_000;
    put(2, 0);
    expect(sequencer.poll().catchUp).toBe(true);
  });

  // By design: a replacement that is late from its first frame does not catch up again until something is delivered
  // (a resync, at worst), so a link too slow for the track cannot make the subscription spin.
  it('does not signal again after a restart until a frame is delivered', () => {
    const { state, clock, sequencer, put } = harness({ grouping: 'frame', catchUpAfterUs: 200_000 });
    put(0, 0);
    sequencer.poll();
    state.now = 1_000_000;
    put(1, 100_000);
    sequencer.poll();
    state.now = 1_300_000;
    put(2, 200_000);
    expect(sequencer.poll().catchUp).toBe(true);
    sequencer.restart();
    clock.due(1_300_000);
    state.now = 2_000_000;
    put(0, 0);
    expect(sequencer.poll().catchUp).toBeUndefined();
    state.now = 2_200_000;
    put(1, 0);
    expect(sequencer.poll().catchUp).toBeUndefined();
  });
});

describe('createFrameSequencer: audio resuming on a shared clock', () => {
  const frames = (poll: { frames: SequencedFrame[] }) =>
    poll.frames.map((frame) => [frame.groupId, ...(frame.discontinuity ? [frame.discontinuity] : [])]);

  it('anchors the clock on the frame a resync delivers, so another track cannot re-anchor it first', () => {
    const { state, clock, sequencer, put } = harness({ grouping: 'frame' });
    state.now = 1_000_000;
    put(10, 500_000);
    expect(frames(sequencer.poll())).toEqual([]);
    state.now = 2_000_000;
    put(11, 1_500_000);
    sequencer.poll();
    state.now = 3_000_000;
    put(12, 2_500_000);
    expect(frames(sequencer.poll())).toEqual([[12, 'resync']]);
    expect(clock.position()).toBe(2_500_000);
    // The camera's next picture, ahead of the audio, waits instead of anchoring the clock on its own timeline.
    expect(clock.due(2_600_000)).toMatchObject({ action: 'wait' });
    state.now = 3_020_000;
    put(13, 2_520_000);
    expect(frames(sequencer.poll())).toEqual([[13]]);
    expect(sequencer.stats).toMatchObject({ late: 2, resyncs: 1, delivered: 2 });
  });

  it('anchors the clock on the frame it resyncs forward on', () => {
    const { state, clock, sequencer, put } = harness({ grouping: 'frame' });
    put(0, 0);
    sequencer.poll();
    state.now = 20_000;
    put(1, 2_100_000);
    expect(frames(sequencer.poll())).toEqual([[1, 'resync']]);
    expect(clock.position()).toBe(2_100_000);
  });

  it('leaves the clock to the player under timestamp playout', () => {
    const { state, clock, sequencer, put } = harness({ grouping: 'frame', timestampPlayout: true });
    for (const [at, group] of [
      [1_000_000, 10],
      [2_000_000, 11],
      [3_000_000, 12],
    ] as const) {
      state.now = at;
      put(group, at - 500_000);
      sequencer.poll();
    }
    expect(sequencer.stats.resyncs).toBe(1);
    expect(clock.position()).toBeUndefined();
  });

  it('paces from the frame that ends a silence under timestamp playout', () => {
    const { state, sequencer, put } = harness({ grouping: 'frame', timestampPlayout: { leadUs: 50_000 } });
    put(0, 0);
    sequencer.poll();
    // After a silence, the first frame is 50 ms late against the wall-paced clock; the next is a second ahead of it.
    state.now = 3_000_000;
    put(1, 2_950_000);
    put(2, 3_950_000);
    expect(sequencer.poll()).toMatchObject({ frames: [{ groupId: 1, discontinuity: 'resync' }], waitUs: 950_000 });
    state.now += 950_000;
    expect(frames(sequencer.poll())).toEqual([[2]]);
  });

  // During a ten-minute mute the camera re-anchored the shared clock on its own timeline,
  // about 50 ms ahead of the audio. Dropping the resumed audio as late kept the player from ever reporting, and each
  // catch-up's replacement was as late as the audio before it.
  it('resyncs at once on a frame that ends a silence, late by less than a quarter of the target latency', () => {
    const { state, clock, sequencer, put } = harness({ grouping: 'frame', catchUpAfterUs: 300_000 });
    put(0, 0);
    sequencer.poll();
    state.now = 600_000_000;
    clock.reset();
    clock.due(600_000_000);
    put(1, 599_950_000);
    expect(frames(sequencer.poll())).toEqual([[1, 'resync']]);
    expect(clock.position()).toBe(599_950_000);
    let catchUps = 0;
    for (let group = 2; group < 152; group++) {
      state.now += 20_000;
      // The camera, 50 ms ahead of the audio, waits on the clock audio anchored.
      expect(clock.due(state.now)).toMatchObject({ action: 'wait' });
      put(group, state.now - 50_000);
      const poll = sequencer.poll();
      expect(frames(poll)).toEqual([[group]]);
      if (poll.catchUp) catchUps++;
    }
    expect(catchUps).toBe(0);
    expect(sequencer.stats).toMatchObject({ late: 0, resyncs: 1, delivered: 152 });
  });

  it('drops a frame that ends a silence late by a quarter of the target latency or more, as a backlog', () => {
    // A relay that held the talker's audio through a stall, or holds it as they resume, delivers it that late.
    const { state, sequencer, put } = harness({ grouping: 'frame' });
    put(0, 0);
    sequencer.poll();
    state.now = 600_000_000;
    put(1, 599_500_000);
    expect(frames(sequencer.poll())).toEqual([]);
    expect(sequencer.stats).toMatchObject({ late: 1, resyncs: 0 });

    const other = harness({ grouping: 'frame' });
    other.put(0, 0);
    other.sequencer.poll();
    other.state.now = 600_000_000;
    other.put(1, 599_500_001);
    expect(frames(other.sequencer.poll())).toEqual([[1, 'resync']]);
  });

  it('does not count a silence shorter than the target latency', () => {
    const { state, sequencer, put } = harness({ grouping: 'frame' });
    put(0, 0);
    sequencer.poll();
    state.now = 1_999_999;
    put(1, 1_900_000);
    expect(frames(sequencer.poll())).toEqual([]);
    expect(sequencer.stats.late).toBe(1);
  });

  it('judges a frame that ends a silence late as usual while audio reports pace the clock', () => {
    const { state, clock, sequencer, put } = harness({ grouping: 'frame' });
    put(0, 0);
    sequencer.poll();
    state.now = 3_000_000;
    clock.reportAudio(3_000_000);
    put(1, 2_900_000);
    expect(frames(sequencer.poll())).toEqual([]);
    expect(sequencer.stats).toMatchObject({ late: 1, resyncs: 0 });
  });

  it("resyncs at once on a catch-up's late replacement, without arming the catch-up again", () => {
    const { state, clock, sequencer, put } = harness({ grouping: 'frame', catchUpAfterUs: 200_000 });
    put(0, 0);
    sequencer.poll();
    state.now = 1_000_000;
    put(1, 100_000);
    sequencer.poll();
    state.now = 1_300_000;
    put(2, 200_000);
    expect(sequencer.poll().catchUp).toBe(true);
    sequencer.restart();
    // The camera anchors the reset clock on its own timeline before the replacement's first frame arrives.
    clock.due(1_300_000);
    state.now = 1_320_000;
    put(0, 1_250_000);
    expect(frames(sequencer.poll())).toEqual([[0, 'restart']]);
    expect(clock.position()).toBe(1_250_000);
    expect(sequencer.stats.resyncs).toBe(1);
    // A link too slow for the track: the replacement falls behind again, and is not caught up with again.
    // (A replacement late by a quarter of the target latency or more is dropped as before: see 'does not signal again
    // after a restart until a frame is delivered'.)
    state.now = 1_700_000;
    put(1, 1_270_000);
    expect(frames(sequencer.poll())).toEqual([]);
    state.now = 2_000_000;
    put(2, 1_290_000);
    expect(sequencer.poll().catchUp).toBeUndefined();
  });
});

describe('createFrameSequencer: missingGroups', () => {
  it('is absent while group IDs follow one another', () => {
    const { state, sequencer, put } = harness({ grouping: 'frame' });
    state.now = 1_000;
    put(5, 1_000);
    put(6, 1_010);
    put(7, 1_020);
    const { frames } = sequencer.poll();
    expect(frames).toHaveLength(3);
    for (const frame of frames) expect('missingGroups' in frame).toBe(false);
  });

  it('names the group IDs skipped under frame grouping, inclusive', () => {
    const { state, sequencer, put } = harness({ grouping: 'frame' });
    state.now = 1_000;
    put(5, 1_000);
    put(6, 1_010);
    put(9, 1_020);
    put(10, 1_030);
    const { frames } = sequencer.poll();
    expect(frames.map((frame) => [frame.groupId, frame.missingGroups])).toEqual([
      [5, undefined],
      [6, undefined],
      [9, { firstGroupId: 7, lastGroupId: 8 }],
      [10, undefined],
    ]);
    expect(frames[2]?.discontinuity).toBe('gap');
  });

  it('includes a group dropped as late between two delivered', () => {
    const { state, sequencer, put } = harness({ grouping: 'frame' });
    state.now = 1_000_000;
    put(0, 1_000_000);
    put(1, 500_000);
    put(2, 1_000_000);
    const { frames } = sequencer.poll();
    expect(frames.map((frame) => [frame.groupId, frame.missingGroups])).toEqual([
      [0, undefined],
      [2, { firstGroupId: 1, lastGroupId: 1 }],
    ]);
  });

  it('is not set for a gap that the frames within one group make', () => {
    const { state, sequencer, put } = harness({ grouping: 'frame' });
    state.now = 1_000;
    put(3, 1_000, 0);
    put(3, 1_010, 5);
    const { frames } = sequencer.poll();
    expect(frames).toHaveLength(2);
    expect(frames[1]?.missingGroups).toBeUndefined();
  });

  it('is absent on the first frame after a restart, and counts again from it', () => {
    const { state, clock, sequencer, put } = harness({ grouping: 'frame' });
    state.now = 1_000;
    put(100, 1_000);
    expect(sequencer.poll().frames).toHaveLength(1);
    sequencer.restart();
    clock.due(1_000);
    put(3, 1_000);
    put(4, 1_010);
    put(8, 1_020);
    const { frames } = sequencer.poll();
    expect(frames.map((frame) => [frame.groupId, frame.discontinuity, frame.missingGroups])).toEqual([
      [3, 'restart', undefined],
      [4, undefined, undefined],
      [8, 'gap', { firstGroupId: 5, lastGroupId: 7 }],
    ]);
  });

  it('names the groups skipped under keyframe grouping too', () => {
    const { state, sequencer, put } = harness();
    state.now = 1_000_000;
    put(0, 1_000_000);
    sequencer.groupEnded(0);
    expect(sequencer.poll().frames.map((frame) => frame.missingGroups)).toEqual([undefined]);
    put(1, 1_100_000);
    sequencer.groupEnded(1);
    const second = sequencer.poll().frames;
    // Groups 2 and 3 never come; the later group goes out once the wait for them ends.
    state.now = 3_200_000;
    put(4, 3_200_000);
    const third = sequencer.poll().frames;
    expect([...second, ...third].map((frame) => [frame.groupId, frame.discontinuity, frame.missingGroups])).toEqual([
      [1, undefined, undefined],
      [4, 'gap', { firstGroupId: 2, lastGroupId: 3 }],
    ]);
  });

  it('is absent on the first keyframe-grouped frame after a restart', () => {
    const { state, clock, sequencer, put } = harness();
    state.now = 1_000_000;
    put(7, 1_000_000);
    sequencer.groupEnded(7);
    sequencer.poll();
    sequencer.restart();
    clock.due(1_000_000);
    put(2, 1_000_000);
    const { frames } = sequencer.poll();
    expect(frames).toEqual([expect.objectContaining({ groupId: 2, discontinuity: 'restart' })]);
    expect(frames[0]?.missingGroups).toBeUndefined();
  });
});

describe('createFrameSequencer: timestampPlayout', () => {
  const at = (groupId: number, timestampUs: number) =>
    object(groupId, 0, [{ type: LOC_TIMESTAMP, value: timestampUs }]);
  const ids = (frames: { groupId: number }[]) => frames.map((frame) => frame.groupId);
  // A burst: `count` 20 ms frames from timestamp `fromUs`, groups from `firstGroup`, all arriving now.
  const burst = (
    sequencer: ReturnType<typeof createFrameSequencer>,
    firstGroup: number,
    fromUs: number,
    count: number,
  ) => {
    for (let index = 0; index < count; index++) sequencer.object(at(firstGroup + index, fromUs + index * 20_000));
  };

  it('without it, a frame further ahead than the target latency resyncs forward', () => {
    let now = 0;
    const clock = createPlayoutClock({ now: () => now, targetLatencyUs: 500_000 });
    clock.reportAudio(0);
    const sequencer = createFrameSequencer({ clock, grouping: 'frame' });
    burst(sequencer, 0, 0, 50);
    // The frames up to the target latency, then a poll of its own for the resync.
    expect(sequencer.poll()).toMatchObject({ waitUs: 0 });
    now += 1;
    const { frames } = sequencer.poll();
    expect(frames[0]?.discontinuity).toBe('resync');
    expect(sequencer.stats.resyncs).toBe(1);
  });

  it('holds frames that arrive early and releases each once its timestamp is within the lead', () => {
    let now = 0;
    const clock = createPlayoutClock({ now: () => now, targetLatencyUs: 500_000 });
    clock.reportAudio(0);
    const sequencer = createFrameSequencer({ clock, grouping: 'frame', timestampPlayout: { leadUs: 50_000 } });
    // 3 s of audio at once, as a text-to-speech burst.
    burst(sequencer, 0, 0, 150);
    let poll = sequencer.poll();
    // Timestamps 0, 20 and 40 ms are within 50 ms of position 0; 60 ms waits 10 ms.
    expect(ids(poll.frames)).toEqual([0, 1, 2]);
    expect(poll.waitUs).toBe(10_000);
    expect(sequencer.stats).toMatchObject({ delivered: 3, late: 0, resyncs: 0, early: 1 });
    now = 10_000;
    poll = sequencer.poll();
    expect(ids(poll.frames)).toEqual([3]);
    expect(poll.waitUs).toBe(20_000);
    // The audio player reports every 20 ms, 10 ms behind local time, and the reader polls as each wait ends.
    const delivered: SequencedFrame[] = [];
    while (now < 2_000_000) {
      now += 10_000;
      if (now % 20_000 === 0) clock.reportAudio(now - 10_000);
      delivered.push(...sequencer.poll().frames);
    }
    expect(delivered.at(-1)?.timestampUs).toBe(2_040_000);
    expect(delivered.every((frame) => frame.discontinuity === undefined)).toBe(true);
    expect(sequencer.stats).toMatchObject({ delivered: 3 + 1 + delivered.length, late: 0, resyncs: 0 });
    // Every frame that waited was counted once: group 3, those delivered since, and the next, waiting now.
    expect(sequencer.stats.early).toBe(1 + delivered.length + 1);
  });

  it('anchors a position of its own while the clock has none, and gives way to the clock once it has one', () => {
    let now = 1_000;
    const clock = createPlayoutClock({ now: () => now, targetLatencyUs: 500_000 });
    const sequencer = createFrameSequencer({ clock, grouping: 'frame', timestampPlayout: { leadUs: 40_000 } });
    burst(sequencer, 0, 5_000_000, 100);
    // The first frame anchors: 5 s at local 1 ms.
    expect(ids(sequencer.poll().frames)).toEqual([0, 1, 2]);
    now += 100_000;
    expect(sequencer.poll().frames.at(-1)?.timestampUs).toBe(5_140_000);
    // The player reports audio behind the sequencer's own position: nothing more until the clock catches up.
    clock.reportAudio(5_000_000);
    const poll = sequencer.poll();
    expect(poll.frames).toEqual([]);
    expect(poll.waitUs).toBe(5_160_000 - 5_040_000);
  });

  it('starts over on a clock reset and on a restart', () => {
    let now = 0;
    const clock = createPlayoutClock({ now: () => now, targetLatencyUs: 500_000 });
    const sequencer = createFrameSequencer({ clock, grouping: 'frame', timestampPlayout: { leadUs: 0 } });
    burst(sequencer, 0, 0, 10);
    expect(ids(sequencer.poll().frames)).toEqual([0]);
    sequencer.restart();
    now = 7_000;
    burst(sequencer, 0, 9_000_000, 10);
    const poll = sequencer.poll();
    expect(poll.frames.map((frame) => [frame.timestampUs, frame.discontinuity])).toEqual([[9_000_000, 'restart']]);
    expect(poll.waitUs).toBe(20_000);
  });

  it('resyncs forward on a frame further ahead than the horizon', () => {
    const clock = createPlayoutClock({ now: () => 0, targetLatencyUs: 500_000 });
    clock.reportAudio(0);
    const options = { grouping: 'frame', timestampPlayout: { horizonUs: 10_000_000, leadUs: 0 } } as const;
    const sequencer = createFrameSequencer({ clock, ...options });
    sequencer.object(at(0, 0));
    sequencer.object(at(1, 9_000_000));
    expect(sequencer.poll()).toEqual({ frames: [expect.objectContaining({ groupId: 0 })], waitUs: 9_000_000 });
    expect(sequencer.stats.resyncs).toBe(0);
    const far = createFrameSequencer({ clock, ...options });
    far.object(at(0, 11_000_000));
    expect(far.poll().frames.map((frame) => [frame.groupId, frame.discontinuity])).toEqual([[0, 'resync']]);
    expect(far.stats.resyncs).toBe(1);
  });

  it('still drops a late frame as late', () => {
    const clock = createPlayoutClock({ now: () => 0, targetLatencyUs: 500_000 });
    clock.reportAudio(1_000_000);
    const sequencer = createFrameSequencer({ clock, grouping: 'frame', timestampPlayout: true });
    sequencer.object(at(0, 900_000));
    sequencer.object(at(1, 1_000_000));
    expect(ids(sequencer.poll().frames)).toEqual([1]);
    expect(sequencer.stats).toMatchObject({ late: 1, early: 0 });
  });

  it('reads a lead function at every poll, a bad value counting as the default 100 ms', () => {
    let lead: unknown = 20_000;
    const clock = createPlayoutClock({ now: () => 0, targetLatencyUs: 500_000 });
    clock.reportAudio(0);
    const sequencer = createFrameSequencer({
      clock,
      grouping: 'frame',
      timestampPlayout: { leadUs: () => lead as number },
    });
    burst(sequencer, 0, 0, 20);
    expect(ids(sequencer.poll().frames)).toEqual([0, 1]);
    lead = 60_000;
    expect(ids(sequencer.poll().frames)).toEqual([2, 3]);
    lead = Number.NaN;
    expect(ids(sequencer.poll().frames)).toEqual([4, 5]);
  });

  it('holds a whole horizon without dropping it', () => {
    const clock = createPlayoutClock({ now: () => 0, targetLatencyUs: 500_000 });
    clock.reportAudio(0);
    const sequencer = createFrameSequencer({ clock, grouping: 'frame', timestampPlayout: { leadUs: 0 } });
    // 29 s of 20 ms frames, more than the 1024 frames held without it.
    burst(sequencer, 0, 0, 1450);
    expect(ids(sequencer.poll().frames)).toEqual([0]);
    expect(sequencer.stats).toMatchObject({ late: 0, skippedGroups: 0 });
  });

  it('gives back delay that underruns added: frames go out early by it, less 40 ms, for the jitter buffer to trim', () => {
    let now = 0;
    const clock = createPlayoutClock({ now: () => now, targetLatencyUs: 500_000 });
    clock.reportAudio(0);
    const sequencer = createFrameSequencer({ clock, grouping: 'frame', timestampPlayout: { leadUs: 100_000 } });
    // The least delay: position 0 at local 0.
    sequencer.object(at(0, 0));
    expect(ids(sequencer.poll().frames)).toEqual([0]);
    // 1 s on, the player has fallen 300 ms behind local time (underruns while a queue built), and 2 s of frames
    // arrive at once as the queue drains.
    now = 1_000_000;
    clock.reportAudio(700_000);
    burst(sequencer, 1, 720_000, 100);
    const poll = sequencer.poll();
    // Released up to the position plus the lead plus 260 ms: 700 + 100 + 300 - 40 = 1,060 ms.
    expect(poll.frames.at(-1)?.timestampUs).toBe(1_060_000);
    expect(poll.waitUs).toBe(20_000);
    // Once the buffer's trim has moved the clock up to where it was, frames wait for the lead alone again.
    clock.reportAudio(1_000_000);
    const after = sequencer.poll();
    expect(after.frames.at(-1)?.timestampUs).toBe(1_100_000);
    expect(after.waitUs).toBe(20_000);
  });

  it('gives back nothing while the delay stays within 40 ms of the least, nor after a clock reset', () => {
    let now = 0;
    const clock = createPlayoutClock({ now: () => now, targetLatencyUs: 500_000 });
    clock.reportAudio(0);
    const sequencer = createFrameSequencer({ clock, grouping: 'frame', timestampPlayout: { leadUs: 100_000 } });
    sequencer.object(at(0, 0));
    sequencer.poll();
    now = 1_000_000;
    clock.reportAudio(970_000);
    burst(sequencer, 1, 980_000, 50);
    // 30 ms behind: within the tolerance, so up to 970 + 100 ms.
    expect(sequencer.poll().frames.at(-1)?.timestampUs).toBe(1_060_000);
    // A reset forgets the least delay: the delay after it is the new least.
    clock.reset();
    now = 2_000_000;
    clock.reportAudio(1_500_000);
    burst(sequencer, 51, 1_600_000, 50);
    expect(sequencer.poll().frames.at(-1)?.timestampUs).toBe(1_600_000);
  });

  it('gives back nothing when only the lead changes: a lead that grew and shrank moves no frame early', () => {
    let lead = 100_000;
    const clock = createPlayoutClock({ now: () => 0, targetLatencyUs: 500_000 });
    clock.reportAudio(0);
    const sequencer = createFrameSequencer({ clock, grouping: 'frame', timestampPlayout: { leadUs: () => lead } });
    burst(sequencer, 0, 0, 50);
    expect(sequencer.poll().frames.at(-1)?.timestampUs).toBe(100_000);
    lead = 300_000;
    expect(sequencer.poll().frames.at(-1)?.timestampUs).toBe(300_000);
    lead = 100_000;
    const poll = sequencer.poll();
    expect(poll.frames).toEqual([]);
    // The next held frame, 320 ms, waits for the 100 ms lead alone.
    expect(poll.waitUs).toBe(220_000);
  });

  it('resyncs forward past the horizon on its own position too, before the player reports', () => {
    let now = 0;
    const clock = createPlayoutClock({ now: () => now, targetLatencyUs: 500_000 });
    const sequencer = createFrameSequencer({ clock, grouping: 'frame', timestampPlayout: { leadUs: 0 } });
    sequencer.object(at(0, 0));
    expect(ids(sequencer.poll().frames)).toEqual([0]);
    now = 20_000;
    sequencer.object(at(1, 60_000_000));
    const poll = sequencer.poll();
    expect(poll.frames.map((frame) => [frame.groupId, frame.discontinuity])).toEqual([[1, 'resync']]);
    expect(sequencer.stats.resyncs).toBe(1);
    // Within the horizon it waits, as with the clock's position.
    sequencer.object(at(2, 61_000_000));
    expect(sequencer.poll()).toMatchObject({ frames: [], waitUs: 1_000_000 });
  });

  it('refuses keyframe grouping and bad options', () => {
    const clock = createPlayoutClock({ now: () => 0 });
    const make =
      (timestampPlayout: unknown, grouping: 'frame' | 'keyframe' = 'frame') =>
      () =>
        createFrameSequencer({ clock, grouping, timestampPlayout } as FrameSequencerOptions);
    expect(make(true, 'keyframe')).toThrow(RangeError);
    // @ts-expect-error timestampPlayout is frame grouping only.
    expect(() => createFrameSequencer({ clock, grouping: 'keyframe', timestampPlayout: true })).toThrow(RangeError);
    // @ts-expect-error timestampPlayout is frame grouping only, and keyframe grouping is the default.
    expect(() => createFrameSequencer({ clock, timestampPlayout: {} })).toThrow(RangeError);
    expect(make({ horizonUs: 0 })).toThrow(RangeError);
    expect(make({ horizonUs: Number.POSITIVE_INFINITY })).toThrow(RangeError);
    expect(make({ leadUs: -1 })).toThrow(RangeError);
    expect(make('yes')).toThrow(TypeError);
    expect(make(null)).toThrow(TypeError);
    expect(make(false, 'keyframe')).not.toThrow();
    expect(make({})).not.toThrow();
  });
});
