/** When `publishBroadcast` asks its encoder for a keyframe, and which keyframes open a group. */
import { describe, expect, it } from 'vitest';
import { createKeyframeSchedule } from '../packages/relay-browser/src/keyframe-schedule.js';

const FRAME = 33_333;
const key = (timestamp: number) => ({ type: 'key' as const, timestamp });
const delta = (timestamp: number) => ({ type: 'delta' as const, timestamp });

describe('createKeyframeSchedule', () => {
  it('requests one keyframe for a need, however many frames the encoder takes before it outputs it', () => {
    const schedule = createKeyframeSchedule(2_000_000);
    expect([0, 1, 2, 3].map((frame) => schedule.request(frame * FRAME, true))).toEqual([true, false, false, false]);
    expect(schedule.output(key(0), true)).toBe(true);
    expect(schedule.output(delta(FRAME), false)).toBe(false);
    expect(schedule.request(4 * FRAME, false)).toBe(false);
  });

  it('requests one every interval, counted from the last keyframe that opened a group', () => {
    const schedule = createKeyframeSchedule(100_000);
    expect(schedule.request(0, true)).toBe(true);
    schedule.output(key(0), true);
    expect(schedule.request(99_999, false)).toBe(false);
    expect(schedule.request(100_000, false)).toBe(true);
    expect(schedule.output(key(100_000), false)).toBe(true);
    // The writer lost its group, and a keyframe the encoder made on its own opened the next one.
    expect(schedule.output(key(150_000), true)).toBe(true);
    expect(schedule.request(200_000, false)).toBe(false);
    expect(schedule.request(250_000, false)).toBe(true);
  });

  it('opens a group at each requested keyframe when the encoder takes longer than the interval', () => {
    const schedule = createKeyframeSchedule(FRAME);
    expect(schedule.request(0, true)).toBe(true);
    const opened: number[] = [];
    // Each frame's output comes one frame after it went in, and every frame comes out as a keyframe.
    for (let frame = 1; frame <= 6; frame++) {
      schedule.request(frame * FRAME, frame === 1);
      if (schedule.output(key((frame - 1) * FRAME), frame === 1)) opened.push(frame - 1);
    }
    expect(opened).toEqual([0, 2, 4]);
  });

  it('requests again when a need arises after the requested keyframe came out', () => {
    const schedule = createKeyframeSchedule(2_000_000);
    schedule.request(0, true);
    schedule.output(key(0), true);
    expect(schedule.request(FRAME, true)).toBe(true);
  });

  it('requests again when the encoder gave a delta for the requested frame, or dropped it', () => {
    const ignored = createKeyframeSchedule(2_000_000);
    ignored.request(0, true);
    expect(ignored.output(delta(0), true)).toBe(false);
    expect(ignored.request(FRAME, true)).toBe(true);

    const dropped = createKeyframeSchedule(2_000_000);
    dropped.request(FRAME, true);
    expect(dropped.output(delta(0), true)).toBe(false);
    expect(dropped.request(2 * FRAME, true)).toBe(false); // the frame asked for may still come
    expect(dropped.output(delta(2 * FRAME), true)).toBe(false);
    expect(dropped.request(3 * FRAME, true)).toBe(true);
  });

  it('requests again after 2 s when the encoder outputs nothing at all', () => {
    const schedule = createKeyframeSchedule(100_000);
    schedule.request(0, true);
    expect(schedule.request(1_999_999, true)).toBe(false);
    expect(schedule.request(2_000_000, true)).toBe(true);
  });

  it('requests at the next frame after force(), and keeps waiting for that one when the old one comes out', () => {
    const schedule = createKeyframeSchedule(2_000_000);
    schedule.request(0, true);
    schedule.force();
    expect(schedule.request(FRAME, true)).toBe(true);
    schedule.output(delta(0), true);
    expect(schedule.request(2 * FRAME, true)).toBe(false);
    expect(schedule.output(key(FRAME), false)).toBe(true);
  });

  it('opens no group at a keyframe nobody asked for, unless the writer needs one', () => {
    const schedule = createKeyframeSchedule(2_000_000);
    schedule.request(0, true);
    expect(schedule.output(key(0), true)).toBe(true);
    expect(schedule.output(key(FRAME), false)).toBe(false);
    expect(schedule.output(key(2 * FRAME), true)).toBe(true);
  });
});
