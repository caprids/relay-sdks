// The audio-behind-video bench (`pnpm bench:websocket-audio`): kept out of `pnpm test`, since it runs for minutes and
// needs Playwright's Chromium. See bench.run.ts.
import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    include: ['scripts/websocket-audio/bench.run.ts'],
    pool: 'forks',
    testTimeout: 900_000,
    hookTimeout: 60_000,
  },
});
