import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { writeFile } from 'node:fs/promises';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { DEFAULT_ENDPOINT } from '@caprid/relay';
import { startModuleServer } from './module-server.js';

// The watchBroadcast browser test: scripts/watch-broadcast/scenario.ts publishes a two-rendition broadcast with audio by
// hand-wired WebCodecs and plays it with @caprid/relay-browser's watchBroadcast in the same page, in headless Chromium,
// switching renditions (WATCH_BROADCAST_BROWSER=firefox or webkit for another engine). It runs through the in-memory relay hub inside the page by default, or through the Relay with
// WATCH_BROADCAST_TRANSPORT=relay (RELAY_URL, RELAY_TOKEN, RELAY_NAMESPACE_PREFIX). WATCH_BROADCAST_PHASE_SECONDS sets
// each phase's length; WATCH_BROADCAST_OUT writes the full result as JSON. WATCH_BROADCAST_SCENARIO=audio-only plays a
// broadcast with no video instead, adds video, drops it, and sends the audio late.

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const transport = process.env.WATCH_BROADCAST_TRANSPORT ?? 'hub';
assert(['relay', 'hub'].includes(transport), `Unknown WATCH_BROADCAST_TRANSPORT: ${transport}`);
const endpoint = transport === 'hub' ? 'https://hub.invalid/' : (process.env.RELAY_URL ?? DEFAULT_ENDPOINT);
assert.equal(new URL(endpoint).protocol, 'https:', 'RELAY_URL must be an https URL');
const token = process.env.RELAY_TOKEN;
if (transport === 'relay') assert(token, 'RELAY_TOKEN is required');
const prefix = (process.env.RELAY_NAMESPACE_PREFIX ?? 'relay-sdk-smoke').split('/').filter(Boolean);
const browserName = process.env.WATCH_BROADCAST_BROWSER ?? 'chromium';
assert(['chromium', 'firefox', 'webkit'].includes(browserName), `Unknown WATCH_BROADCAST_BROWSER: ${browserName}`);
const scenario = process.env.WATCH_BROADCAST_SCENARIO ?? 'renditions';
assert(['renditions', 'audio-only'].includes(scenario), `Unknown WATCH_BROADCAST_SCENARIO: ${scenario}`);
const phaseSeconds = Number(process.env.WATCH_BROADCAST_PHASE_SECONDS ?? 4);
const redact = (value) => (token ? String(value).replaceAll(token, '[redacted]') : String(value));
const report = (value) => console.log(redact(typeof value === 'string' ? value : JSON.stringify(value)));

// Every phase shows the selected rendition within two keyframe intervals of selecting it, keeps showing it with no
// pause longer than half a second, decodes audio, and moves the feed's position on.
const SWITCH_LIMIT_MS = 2_500;
const MAX_GAP_MS = 500;
const verdict = (phase) =>
  phase.active === phase.selected &&
  phase.switchMs !== undefined &&
  phase.switchMs <= SWITCH_LIMIT_MS &&
  phase.shownAtSize >= ((phaseSeconds * 1000 - phase.switchMs) / 1000) * 15 &&
  phase.longestGapMs <= MAX_GAP_MS &&
  phase.audioDecoded >= phaseSeconds * 25 &&
  phase.positionMs >= phaseSeconds * 500;

// Audio keeps decoding through every phase with no restart or decoder reset (underruns and trims are reported, not judged:
// the jitter buffer makes both on a busy machine whatever the target), video shows only while it is
// listed. Late audio asks to catch up after the audio-only target's 250 ms of late frames and comes back after 500 ms,
// not the 1 s and 2 s of a 2 s target.
const AUDIO_ONLY_CATCH_UP_LIMIT_MS = 900;
const AUDIO_ONLY_BACK_LIMIT_MS = 1_500;
const audioVerdict = (phase) =>
  phase.audioDecoded >= phaseSeconds * 40 &&
  phase.decoderResets === 0 &&
  phase.restarts === 0 &&
  phase.stalls === 0 &&
  (phase.phase === 'video added' ? phase.shown >= phaseSeconds * 15 : phase.shown <= 15);

const server = await startModuleServer({
  modules: {
    '/sdk/': resolve(root, 'dist'),
    '/packages/': resolve(root, 'packages'),
    '/scripts/': resolve(root, 'scripts'),
    '/tests/helpers/': resolve(root, 'tests/helpers'),
  },
  importMap: {
    '@caprid/relay': '/sdk/index.js',
    '@caprid/relay/media': '/sdk/media.js',
    '@caprid/moq-core': '/packages/moq-core/dist/index.js',
    '@caprid/moq-media': '/packages/moq-media/dist/index.js',
  },
  transpile: true,
});
if (browserName === 'firefox') {
  // Headless Firefox keeps an AudioContext suspended without an audio server.
  try {
    execFileSync('pulseaudio', ['--check']);
  } catch {
    try {
      execFileSync('pulseaudio', ['--start', '--exit-idle-time=-1']);
    } catch {
      report('PulseAudio is not available; Firefox will keep its AudioContext suspended');
    }
  }
}
const playwright = await import('playwright');
const launch = {
  chromium: () => playwright.chromium.launch({ headless: true, args: ['--autoplay-policy=no-user-gesture-required'] }),
  firefox: () =>
    playwright.firefox.launch({
      headless: true,
      firefoxUserPrefs: { 'media.autoplay.default': 0, 'media.autoplay.block-webaudio': false },
    }),
  webkit: () => playwright.webkit.launch({ headless: true }),
};
let failed = true;
const browser = await launch[browserName]();
try {
  const page = await browser.newPage();
  page.on('pageerror', (error) => report({ pageerror: error.message }));
  await page.exposeFunction('reportPhase', (value) => report(value));
  await page.goto(`http://127.0.0.1:${server.address().port}/`);
  const namespace = [...prefix, `watch-broadcast-${randomUUID()}`];
  // A page that stops responding would otherwise hang the run forever.
  const budgetMs = (3 * phaseSeconds + 60) * 1000;
  let watchdog;
  const expired = new Promise((_, reject) => {
    watchdog = setTimeout(() => reject(new Error(`No result within ${budgetMs / 1000} s`)), budgetMs);
  });
  const evaluation = page.evaluate(
    async ({ transport, endpoint, token, namespace, phaseSeconds, scenario }) => {
      const { runAudioOnlyScenario, runWatchBroadcastScenario } = await import('/scripts/watch-broadcast/scenario.js');
      let hub;
      if (transport === 'hub') {
        const { createRelayHub } = await import('/tests/helpers/relay-hub.js');
        const created = createRelayHub();
        hub = { publisher: created.connectPublisher, subscriber: created.connectSubscriber };
      }
      try {
        return await (scenario === 'audio-only' ? runAudioOnlyScenario : runWatchBroadcastScenario)({
          endpoint,
          token,
          hub,
          namespace,
          phaseSeconds,
          report: window.reportPhase,
        });
      } catch (error) {
        // Only the message crosses page.evaluate; keep the name, the code and the cause in it.
        const describe = (value) =>
          value instanceof Error
            ? `${value.name}${value.code ? ` ${value.code}` : ''}: ${value.message}${value.cause ? ` (cause: ${describe(value.cause)})` : ''}`
            : String(value);
        throw new Error(describe(error));
      }
    },
    { transport, endpoint, token, namespace, phaseSeconds, scenario },
  );
  evaluation.catch(() => {});
  const result = await Promise.race([evaluation, expired]).finally(() => clearTimeout(watchdog));
  const judge = scenario === 'audio-only' ? audioVerdict : verdict;
  const phases = result.phases.map((phase) => ({ result: judge(phase) ? 'PASS' : 'FAIL', ...phase }));
  for (const phase of phases) report(phase);
  failed =
    phases.some((phase) => phase.result === 'FAIL') ||
    (scenario === 'audio-only'
      ? result.listedVideo ||
        !(result.catchUpMs <= AUDIO_ONLY_CATCH_UP_LIMIT_MS && result.audioBackMs <= AUDIO_ONLY_BACK_LIMIT_MS)
      : result.renditions.length !== 2 || result.errors > 0) ||
    result.state !== 'ready';
  const { phases: _, ...summary } = result;
  report({ browser: browserName, transport, scenario, result: failed ? 'FAIL' : 'PASS', ...summary });
  if (process.env.WATCH_BROADCAST_OUT) {
    await writeFile(process.env.WATCH_BROADCAST_OUT, redact(JSON.stringify(result, null, 2)));
  }
} catch (error) {
  report({ result: 'FAIL', error: redact(error instanceof Error ? error.message : error) });
} finally {
  await browser.close();
  await new Promise((resolve) => server.close(resolve));
}
process.exitCode = failed ? 1 : 0;
