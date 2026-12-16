/**
 * Several audio inputs on one playout clock: which one's reports pace it, and how the others stay with it. The inputs
 * are stand-ins that keep what they are given; the test makes the reports a worklet would.
 */
import { type AudioPlayerFrame, createPlayoutClock } from '@caprid/moq-media';
import { expect, it, vi } from 'vitest';
import { createAudioSync } from '../packages/relay-browser/src/audio-sync.js';

function setup() {
  let nowUs = 0;
  const clock = createPlayoutClock({ now: () => nowUs });
  const sync = createAudioSync(clock);
  const join = () => {
    const member = sync.join();
    const pushed: number[] = [];
    const input = {
      playbackRate: 1,
      playoutLeadUs: 60_000,
      push: (frame: AudioPlayerFrame) => void pushed.push(frame.timestampUs),
    };
    member.attach(input);
    return {
      input,
      pushed,
      member,
      report: (timestampUs: number) => member.clock.reportAudio(timestampUs, nowUs, {} as never),
      push: (timestampUs: number) => member.push({ timestampUs } as AudioPlayerFrame),
    };
  };
  return {
    clock,
    join,
    advance: (us: number) => {
      nowUs += us;
    },
  };
}

it('lets one input lead the clock until it goes quiet or leaves', () => {
  const { clock, join, advance } = setup();
  const voice = join();
  const tab = join();
  voice.report(1_000_000);
  // The tab's buffer is 30 ms deeper: its reports do not step the position back.
  tab.report(970_000);
  expect(clock.position()).toBe(1_000_000);
  // The voice goes quiet: past the clock's audio timeout, the tab leads.
  advance(600_000);
  expect(clock.mode).toBe('wall');
  tab.report(1_570_000);
  expect(clock.position()).toBe(1_570_000);
  voice.report(1_600_000);
  expect(clock.position()).toBe(1_570_000);
  // A follower leaving changes nothing; the leader leaving hands the lead to the next report.
  voice.member.clock.stopAudio();
  expect(clock.mode).toBe('audio');
  const again = join();
  tab.member.clock.stopAudio();
  expect(clock.mode).toBe('wall');
  again.report(1_700_000);
  expect(clock.position()).toBe(1_700_000);
});

it('gives the leader frames at once, and a follower each frame when the clock nears it', () => {
  const { join, advance } = setup();
  const voice = join();
  const tab = join();
  // Nothing plays yet: no one waits.
  tab.push(900_000);
  expect(tab.pushed).toEqual([900_000]);
  voice.report(1_000_000);
  voice.push(1_300_000);
  expect(voice.pushed).toEqual([1_300_000]);
  // 60 ms of lead and a 20 ms margin.
  for (const timestampUs of [1_060_000, 1_080_000, 1_100_000, 1_120_000]) tab.push(timestampUs);
  expect(tab.pushed).toEqual([900_000, 1_060_000, 1_080_000]);
  advance(20_000);
  voice.report(1_020_000);
  expect(tab.pushed).toEqual([900_000, 1_060_000, 1_080_000, 1_100_000]);
  // Late audio passes: the input decides what to do with it, so a follower is never starved.
  const late = join();
  late.push(990_000);
  expect(late.pushed).toEqual([990_000]);
  // Another timeline, past the target latency, does not wait for the clock.
  late.push(9_000_000);
  expect(late.pushed).toEqual([990_000, 9_000_000]);
});

it('passes everything on once nothing leads, and drops what waits at a restart', () => {
  const { clock, join, advance } = setup();
  const voice = join();
  const tab = join();
  voice.report(1_000_000);
  tab.push(1_500_000);
  expect(tab.pushed).toEqual([]);
  advance(600_000);
  tab.push(1_520_000);
  expect(tab.pushed).toEqual([1_500_000, 1_520_000]);
  voice.report(1_600_000);
  tab.push(1_900_000);
  tab.member.reset();
  clock.reset();
  tab.push(2_000_000);
  expect(tab.pushed).toEqual([1_500_000, 1_520_000, 2_000_000]);
});

it('releases what waits when the leader leaves, or goes quiet before the follower has played', () => {
  vi.useFakeTimers();
  try {
    const { join, advance } = setup();
    const voice = join();
    const tab = join();
    voice.report(1_000_000);
    tab.push(1_500_000);
    voice.member.clock.stopAudio();
    expect(tab.pushed).toEqual([1_500_000]);
    const quiet = join();
    quiet.report(1_000_000);
    tab.push(1_700_000);
    expect(tab.pushed).toEqual([1_500_000]);
    advance(600_000);
    vi.advanceTimersByTime(600);
    expect(tab.pushed).toEqual([1_500_000, 1_700_000]);
    expect(vi.getTimerCount()).toBe(0);
  } finally {
    vi.useRealTimers();
  }
});

it('slows a follower that is ahead until it is level', () => {
  const { join } = setup();
  const voice = join();
  const tab = join();
  voice.report(1_000_000);
  tab.report(1_010_000);
  expect(tab.input.playbackRate).toBe(1);
  tab.report(1_030_000);
  expect(tab.input.playbackRate).toBe(0.97);
  tab.report(1_010_000);
  expect(tab.input.playbackRate).toBe(0.97);
  tab.report(1_004_000);
  expect(tab.input.playbackRate).toBe(1);
  expect(voice.input.playbackRate).toBe(1);
});

it('gives the lead to a follower that stays behind, which nothing else could wait for', () => {
  const { clock, join, advance } = setup();
  const voice = join();
  const tab = join();
  const both = (aheadUs: number) => {
    voice.report(clock.position() ?? 1_000_000);
    tab.report((clock.position() as number) + aheadUs);
  };
  both(-60_000);
  advance(400_000);
  both(-60_000);
  // Back within 40 ms: the count starts over.
  both(-30_000);
  both(-60_000);
  advance(400_000);
  both(-60_000);
  expect(clock.position()).toBe(1_800_000);
  tab.push(5_000_000 - 3_000_000);
  expect(tab.pushed).toEqual([]);
  advance(100_000);
  both(-60_000);
  expect(clock.position()).toBe(1_840_000);
  // The new leader waits for nothing, and the old one is ahead now.
  expect(tab.pushed).toEqual([2_000_000]);
  voice.report(1_900_000);
  expect(clock.position()).toBe(1_840_000);
  expect(voice.input.playbackRate).toBe(0.97);
});

it('counts an input as settled once it is level with the clock, until the clock resets, and says how far ahead it holds', () => {
  const { clock, join, advance } = setup();
  const voice = join();
  const tab = join();
  expect([voice.member.settled, tab.member.settled]).toEqual([false, false]);
  voice.report(1_000_000);
  tab.report(900_000);
  expect([voice.member.settled, tab.member.settled]).toEqual([true, false]);
  // Level, without leading: a third input within 40 ms is settled at once.
  const share = join();
  share.report(950_000);
  expect(share.member.settled).toBe(false);
  share.report(970_000);
  expect(share.member.settled).toBe(true);
  // Behind for long enough, the tab leads.
  advance(300_000);
  voice.report(1_300_000);
  tab.report(1_200_000);
  advance(300_000);
  voice.report(1_600_000);
  tab.report(1_500_000);
  expect(tab.member.settled).toBe(true);
  clock.reset();
  expect([voice.member.settled, tab.member.settled]).toEqual([false, false]);
  tab.report(2_000_000);
  voice.push(2_300_000);
  voice.push(2_320_000);
  expect(voice.member.waitingAheadUs).toBe(320_000);
  // Taken out before or after its player loaded, it holds nothing, and the rest play on.
  voice.member.leave();
  expect(voice.member.waitingAheadUs).toBe(0);
  expect(clock.mode).toBe('audio');
});
