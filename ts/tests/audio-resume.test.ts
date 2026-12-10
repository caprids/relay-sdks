/**
 * A listener's audio and camera on one playout clock, as Huddle wires them: a deterministic simulation of a call, to
 * check that a talker resuming after a long mute is heard at once and that a relay backlog is still caught up with.
 * Modelled on call aes-hehh-zyy (relay-dx5qiv): during a ten-minute mute the camera's Move reset the shared clock and
 * its next picture anchored wall pacing on a video timestamp, about 50 ms ahead of the audio that arrives with it.
 */
import type { MoqtObject } from '@caprid/moq-core';
import { createFrameSequencer, createPlayoutClock, LOC_TIMESTAMP, type SequencedFrame } from '@caprid/moq-media';
import { describe, expect, it } from 'vitest';

const MS = 1_000;
const AUDIO_FRAME_US = 20 * MS;
const VIDEO_FRAME_US = 33 * MS;
/** How long after its timestamp a picture reaches `due()`: capture, encode, path, decode. */
const VIDEO_DELAY_US = 100 * MS;
/** How long after its timestamp an audio frame arrives: the capture latency the sender subtracts, framing, path. */
const AUDIO_DELAY_US = 150 * MS;
/** The audio player's jitter target and output delay. */
const JITTER_FRAMES = 3;
const OUTPUT_DELAY_US = 40 * MS;
/** When the first picture is decoded: after the audio player has started, as when a call is joined. */
const VIDEO_START_US = 300 * MS;
/** From a catch-up's signal to the replacement subscription's restart. */
const CATCH_UP_RTT_US = 60 * MS;

interface Phase {
  /** How long the phase lasts. */
  us: number;
  /** The talker sends audio. */
  talking: boolean;
  /** Extra delay on audio sent in this phase, as a longer path adds: a catch-up does not remove it. */
  extraDelayUs?: number;
  /** Extra delay on audio sent in this phase while the relay holds a queue for this subscription: a catch-up drops it. */
  backlogUs?: number;
  /** Audio sent in this phase is held by the relay until the phase ends, then sent as a burst. */
  stalled?: boolean;
  /** The camera's want moves (a layer switch) this far into the phase: its sequencer's restart resets the clock. */
  videoMoveAtUs?: number;
}

interface Window {
  late: number;
  delivered: number;
  catchUps: number;
  resyncs: number;
}

/** Run a call through phases; report what the listener's audio did in each. */
function simulateCall(phases: Phase[]) {
  let now = 0;
  const clock = createPlayoutClock({ now: () => now, targetLatencyUs: 1_000_000 });
  const sequencer = createFrameSequencer({ clock, grouping: 'frame', catchUpAfterUs: 300 * MS });
  // Each catch-up replaces the subscription: frames sent before it that have not arrived never will.
  let subscription = 0;
  let restartAt: number | undefined;
  // Audio objects on their way: arrival time, timestamp, subscription.
  const inFlight: { at: number; timestampUs: number; groupId: number; subscription: number }[] = [];
  let nextGroup = 0;
  // The player: what it holds, and whether it plays (it starts once it holds its jitter target).
  const held: number[] = [];
  let playing = false;
  let catchUps = 0;
  let reports = 0;
  const deliveredAt: { at: number; frame: SequencedFrame }[] = [];

  const push = (frame: SequencedFrame) => {
    if (frame.discontinuity === 'resync' || frame.discontinuity === 'restart') {
      held.length = 0;
      playing = false;
    }
    deliveredAt.push({ at: now, frame });
    held.push(frame.timestampUs);
    if (held.length > 20) held.shift();
    if (held.length >= JITTER_FRAMES) playing = true;
  };
  const poll = () => {
    const result = sequencer.poll();
    for (const frame of result.frames) push(frame);
    if (result.catchUp) {
      catchUps++;
      restartAt ??= now + CATCH_UP_RTT_US;
    }
  };
  const object = (groupId: number, timestampUs: number): MoqtObject => ({
    groupId,
    objectId: 0,
    subgroupId: 0,
    status: 'normal',
    properties: [{ type: LOC_TIMESTAMP, value: timestampUs }],
    payload: new Uint8Array([1]),
  });

  const windows: (Window & { modeAtEnd: string; reportsAtEnd: number })[] = [];
  for (const phase of phases) {
    const start = now;
    const end = start + phase.us;
    const before = { ...sequencer.stats, catchUps };
    const stalled: typeof inFlight = [];
    const queued = subscription;
    for (; now < end; now += MS) {
      const t = now - start;
      // The sender: one audio frame every 20 ms while talking, timestamped at capture.
      if (phase.talking && now % AUDIO_FRAME_US === 0) {
        const timestampUs = now - AUDIO_DELAY_US;
        const flight = {
          at: now + (phase.extraDelayUs ?? 0) + (subscription === queued ? (phase.backlogUs ?? 0) : 0),
          timestampUs,
          groupId: nextGroup++,
          subscription,
        };
        (phase.stalled ? stalled : inFlight).push(flight);
      }
      if (phase.videoMoveAtUs !== undefined && t === phase.videoMoveAtUs) clock.reset();
      // The camera: a picture every 33 ms asks the clock when it is due. Its first comes after audio has started.
      if (now >= VIDEO_START_US && now % VIDEO_FRAME_US === 0) clock.due(now - VIDEO_DELAY_US);
      if (restartAt !== undefined && now >= restartAt) {
        // The replacement starts at the live edge: whatever the old subscription still had queued is gone.
        restartAt = undefined;
        subscription++;
        inFlight.length = 0;
        sequencer.restart();
      }
      while (inFlight.length > 0 && (inFlight[0] as { at: number }).at <= now) {
        const flight = inFlight.shift() as (typeof inFlight)[number];
        if (flight.subscription !== subscription) continue;
        sequencer.object(object(flight.groupId, flight.timestampUs));
        poll();
      }
      if (now % (10 * MS) === 0) poll();
      // The player renders a frame every 20 ms while it plays and reports what is audible after the output delay.
      if (now % AUDIO_FRAME_US === 10 * MS && playing) {
        const timestampUs = held.shift();
        if (timestampUs === undefined) playing = false;
        else {
          clock.reportAudio(timestampUs, now + OUTPUT_DELAY_US);
          reports++;
        }
      }
    }
    // A stalled relay sends what it held as a burst, and keeps the delay afterwards.
    for (const flight of stalled) inFlight.push({ ...flight, at: end });
    windows.push({
      late: sequencer.stats.late - before.late,
      delivered: sequencer.stats.delivered - before.delivered,
      catchUps: catchUps - before.catchUps,
      resyncs: sequencer.stats.resyncs - before.resyncs,
      modeAtEnd: clock.mode,
      reportsAtEnd: reports,
    });
  }
  return { windows, clock, deliveredAt };
}

/** Frames delivered in the last `us` of the call: 50 a second when nothing is lost. */
const lastSeconds = (deliveredAt: { at: number }[], us: number) => {
  const end = (deliveredAt.at(-1) as { at: number }).at;
  return deliveredAt.filter(({ at }) => at > end - us).length;
};

const TALK = (us: number, extra: Partial<Phase> = {}): Phase => ({ us, talking: true, ...extra });
const MUTE = (us: number, extra: Partial<Phase> = {}): Phase => ({ us, talking: false, ...extra });

describe('audio on a clock it shares with video (relay-dx5qiv)', () => {
  it('plays a talker who unmutes after ten minutes in which the camera re-anchored the clock', () => {
    // aes-hehh-zyy: muted 18:01:36-18:11:57, on for a second, muted again, on at 18:12:38.
    const { windows } = simulateCall([
      TALK(5_000_000),
      MUTE(600_000_000, { videoMoveAtUs: 60_000_000 }),
      TALK(1_000_000),
      MUTE(40_000_000, { videoMoveAtUs: 20_000_000 }),
      TALK(5_000_000),
    ]);
    const [before, , first, , second] = windows as Required<typeof windows>;
    expect(before).toMatchObject({ late: 0, catchUps: 0, modeAtEnd: 'audio' });
    for (const resumed of [first, second]) {
      // The first frame resyncs on audio's own timeline; nothing is dropped and the relay is not asked to catch up.
      expect(resumed).toMatchObject({ late: 0, catchUps: 0, resyncs: 1, modeAtEnd: 'audio' });
    }
    expect(second?.delivered).toBe(250);
  });

  it('plays a talker who resumes 50 ms behind a wall-paced clock (10 ms past the late-drop limit)', () => {
    // No video move: the clock paced by the wall from audio's last position, and audio now arrives later than then.
    const { windows, clock } = simulateCall([
      TALK(5_000_000),
      MUTE(600_000_000),
      TALK(5_000_000, { extraDelayUs: 150 * MS }),
    ]);
    expect(clock.lateDropUs).toBe(40_000);
    expect(windows[2]).toMatchObject({ late: 0, catchUps: 0, resyncs: 1, modeAtEnd: 'audio' });
  });

  it('still catches up once with a relay backlog after a stall shorter than the target latency', () => {
    const { windows, deliveredAt } = simulateCall([
      TALK(5_000_000),
      TALK(600_000, { stalled: true }),
      TALK(5_000_000, { backlogUs: 600 * MS }),
    ]);
    const after = windows[2] as Window;
    // What the relay held (30 frames) and what came late before the replacement (about 18); none after it.
    expect(after.catchUps).toBe(1);
    expect(after.late).toBeLessThan(50);
    expect(lastSeconds(deliveredAt, 3_000_000)).toBe(150);
    expect(windows[2]).toMatchObject({ modeAtEnd: 'audio' });
  });

  it('still catches up once with a relay backlog that builds up as a talker resumes after a mute', () => {
    const { windows, deliveredAt } = simulateCall([
      TALK(5_000_000),
      MUTE(600_000_000, { videoMoveAtUs: 60_000_000 }),
      TALK(600_000, { stalled: true }),
      TALK(5_000_000, { backlogUs: 600 * MS }),
    ]);
    const after = windows[3] as Window;
    expect(after.catchUps).toBe(1);
    expect(after.resyncs).toBe(1);
    expect(lastSeconds(deliveredAt, 3_000_000)).toBe(150);
    expect(windows[3]).toMatchObject({ modeAtEnd: 'audio' });
  });

  it('still catches up once with a relay backlog after a stall longer than the target latency', () => {
    const { windows, deliveredAt } = simulateCall([
      TALK(5_000_000),
      TALK(1_500_000, { stalled: true }),
      TALK(5_000_000, { backlogUs: 1_500 * MS }),
    ]);
    const after = windows[2] as Window;
    // What the relay held (75 frames) and what came late before the replacement (about 18); none after it.
    expect(after.catchUps).toBe(1);
    expect(after.late).toBeLessThan(100);
    expect(lastSeconds(deliveredAt, 3_000_000)).toBe(150);
    expect(windows[2]).toMatchObject({ modeAtEnd: 'audio' });
  });
});
