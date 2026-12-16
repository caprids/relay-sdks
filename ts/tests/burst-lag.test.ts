/** The two-feed browser test's measure of audio delay, which decides whether its feeds are in sync. */
import { expect, it } from 'vitest';
import { burstAt, burstLag } from '../scripts/publish-broadcast/feeds.js';

const heard = (from: number, lags: readonly number[]) => lags.map((lag, index) => burstAt(from + index) * 1000 + lag);

it('tells a delay of whole bursts from none, wherever the onsets start', () => {
  for (const lag of [30, 150, 400, 650, 900, 1_150, 1_650]) {
    for (let from = 6; from < 26; from++) {
      const onsets = heard(
        from,
        Array.from({ length: 8 }, (_, index) => lag + ((index * 37) % 30) - 15),
      );
      expect(Math.abs((burstLag(onsets) as number) - lag), `${lag} ms from burst ${from}`).toBeLessThan(30);
    }
  }
});

it('is not led by a first onset at another delay', () => {
  expect(burstLag(heard(8, [550, 650, 650, 650, 650, 650, 650, 650]))).toBe(650);
  expect(burstLag(heard(8, [550, 550, 650, 650, 650, 650, 650, 650]))).toBe(650);
  expect(burstLag([])).toBeUndefined();
});
