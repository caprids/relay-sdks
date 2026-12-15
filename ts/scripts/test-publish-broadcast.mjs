import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { writeFile } from 'node:fs/promises';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { DEFAULT_ENDPOINT } from '@caprid/relay';
import { startModuleServer } from './module-server.js';

// The publishBroadcast browser test: scripts/publish-broadcast/scenario.ts publishes a canvas and a tone with
// @caprid/relay-browser's publishBroadcast and plays them with watchBroadcast in the same page, in headless Chromium
// (PUBLISH_BROADCAST_BROWSER=firefox or webkit for another engine), through a publisher rotation, both connections
// dropped, a mute and a switch to a track of another size. It runs through the in-memory relay hub inside the page by
// default, or through the Relay with PUBLISH_BROADCAST_TRANSPORT=relay (RELAY_URL, RELAY_TOKEN, RELAY_NAMESPACE_PREFIX).
// PUBLISH_BROADCAST_PHASE_SECONDS sets each phase's length; PUBLISH_BROADCAST_OUT writes the full result as JSON.
// PUBLISH_BROADCAST_TONE_GAPS=1 gates the tone a second on, a second off: Opus DTX sends little in the gaps, and the
// audio timestamps must keep pace with the wall clock through them.

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const transport = process.env.PUBLISH_BROADCAST_TRANSPORT ?? 'hub';
assert(['relay', 'hub'].includes(transport), `Unknown PUBLISH_BROADCAST_TRANSPORT: ${transport}`);
const endpoint = transport === 'hub' ? 'https://hub.invalid/' : (process.env.RELAY_URL ?? DEFAULT_ENDPOINT);
assert.equal(new URL(endpoint).protocol, 'https:', 'RELAY_URL must be an https URL');
const token = process.env.RELAY_TOKEN;
if (transport === 'relay') assert(token, 'RELAY_TOKEN is required');
const prefix = (process.env.RELAY_NAMESPACE_PREFIX ?? 'relay-sdk-smoke').split('/').filter(Boolean);
const browserName = process.env.PUBLISH_BROADCAST_BROWSER ?? 'chromium';
assert(['chromium', 'firefox', 'webkit'].includes(browserName), `Unknown PUBLISH_BROADCAST_BROWSER: ${browserName}`);
const phaseSeconds = Number(process.env.PUBLISH_BROADCAST_PHASE_SECONDS ?? 4);
const toneGaps = process.env.PUBLISH_BROADCAST_TONE_GAPS === '1';
const redact = (value) => (token ? String(value).replaceAll(token, '[redacted]') : String(value));
const report = (value) => console.log(redact(typeof value === 'string' ? value : JSON.stringify(value)));

// Video at 30 fps and audio at 50 frames a second: each phase must deliver at least half of each it should, with no
// pause longer than its kind of event allows, and at the configured size.
const FPS = 15;
const AUDIO = 25;
const verdicts = {
  steady: (phase) => phase.shownAtSize >= phaseSeconds * FPS && phase.longestGapMs <= 500,
  'publisher rotation': (phase) => phase.shownAtSize >= phaseSeconds * FPS && phase.longestGapMs <= 1_000,
  'both connections dropped': (phase) => phase.shownAtSize >= (phaseSeconds - 3) * FPS && phase.longestGapMs <= 3_000,
  'video muted': (phase) => phase.shown <= 30 && phase.video?.state === 'muted',
  'video switched': (phase) =>
    phase.shownAtSize >= (phaseSeconds - 1.5) * FPS &&
    phase.shownAtSize === phase.shown &&
    phase.video?.track === 'video' &&
    phase.video?.state === 'on',
};
// Capture to screen through the hub, the watcher's playout delay included: an encoder that held its output back would
// put the video seconds behind.
const MAX_LATENCY_MS = 1_000;
// With the tone gated, half of each phase is silence the encoder sends little of.
const audioWanted = toneGaps ? (phaseSeconds * AUDIO) / 2 : phaseSeconds * AUDIO;
// How far the audio timestamps may drift from the wall clock between the first phase and the last: a timeline that
// silence shortened would lose up to a second per gap.
const MAX_AUDIO_DRIFT_MS = 100;
const verdict = (phase) =>
  verdicts[phase.phase](phase) &&
  (phase.medianLatencyMs === undefined || phase.medianLatencyMs <= MAX_LATENCY_MS) &&
  phase.audioDecoded >= (phase.phase === 'both connections dropped' ? 1 : audioWanted) &&
  phase.positionMs >= (phase.phase === 'video muted' ? 0 : phaseSeconds * 500);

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
  const namespace = [...prefix, `publish-broadcast-${randomUUID()}`];
  // A page that stops responding would otherwise hang the run forever.
  const budgetMs = (5 * phaseSeconds + 60) * 1000;
  let watchdog;
  const expired = new Promise((_, reject) => {
    watchdog = setTimeout(() => reject(new Error(`No result within ${budgetMs / 1000} s`)), budgetMs);
  });
  const evaluation = page.evaluate(
    async ({ transport, endpoint, token, namespace, phaseSeconds, toneGaps }) => {
      const { runPublishBroadcastScenario } = await import('/scripts/publish-broadcast/scenario.js');
      let hub;
      if (transport === 'hub') {
        const { createRelayHub } = await import('/tests/helpers/relay-hub.js');
        const created = createRelayHub();
        hub = { publisher: created.connectPublisher, subscriber: created.connectSubscriber };
      }
      try {
        return await runPublishBroadcastScenario({
          endpoint,
          token,
          hub,
          namespace,
          generations: transport === 'relay',
          phaseSeconds,
          toneGaps,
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
    { transport, endpoint, token, namespace, phaseSeconds, toneGaps },
  );
  evaluation.catch(() => {});
  const result = await Promise.race([evaluation, expired]).finally(() => clearTimeout(watchdog));
  const phases = result.phases.map((phase) => ({ result: verdict(phase) ? 'PASS' : 'FAIL', ...phase }));
  for (const phase of phases) report(phase);
  const lags = result.phases.map((phase) => phase.audioStampLagMs).filter((lag) => lag !== undefined);
  const audioDriftMs = lags.length >= 2 ? Math.round(lags.at(-1) - lags[0]) : undefined;
  failed =
    audioDriftMs === undefined ||
    Math.abs(audioDriftMs) > MAX_AUDIO_DRIFT_MS ||
    phases.some((phase) => phase.result === 'FAIL') ||
    phases.length !== Object.keys(verdicts).length ||
    result.errors > 0 ||
    result.state !== 'ready';
  const { phases: _, ...summary } = result;
  report({ browser: browserName, transport, toneGaps, audioDriftMs, result: failed ? 'FAIL' : 'PASS', ...summary });
  if (process.env.PUBLISH_BROADCAST_OUT) {
    await writeFile(process.env.PUBLISH_BROADCAST_OUT, redact(JSON.stringify(result, null, 2)));
  }
} catch (error) {
  report({ result: 'FAIL', error: redact(error instanceof Error ? error.message : error) });
} finally {
  await browser.close();
  await new Promise((resolve) => server.close(resolve));
}
process.exitCode = failed ? 1 : 0;
