import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { realpathSync } from 'node:fs';
import { writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { DEFAULT_ENDPOINT } from '@caprid/relay';
import { startModuleServer } from './module-server.js';
import { launchSafari } from './safari.js';

// The publishBroadcast browser test: scripts/publish-broadcast/scenario.ts publishes a canvas and a tone with
// @caprid/relay-browser's publishBroadcast and plays them with watchBroadcast in the same page, in headless Chromium
// (PUBLISH_BROADCAST_BROWSER=firefox or webkit for another engine, or safari for the Safari installed on this Mac,
// driven through safaridriver: see safari.js), through a publisher rotation, both connections dropped, only the
// publisher's dropped, a mute and a switch to a track of another size. It runs through the in-memory relay hub inside the
// page by default, or through the Relay with PUBLISH_BROADCAST_TRANSPORT=relay (RELAY_URL, RELAY_TOKEN, RELAY_NAMESPACE_PREFIX: with a bare-host
// RELAY_URL, the prefix starts with the token's root). A relay run uses WebTransport, or @caprid/relay-websocket's QMux
// over WebSocket with PUBLISH_BROADCAST_WIRE=websocket, which is the transport to configure for Safari.
// PUBLISH_BROADCAST_PHASE_SECONDS sets each phase's length; PUBLISH_BROADCAST_OUT writes the full result as JSON.
// PUBLISH_BROADCAST_TONE_GAPS=1 gates the tone a second on, a second off: Opus DTX sends little in the gaps, and the
// audio timestamps must keep pace with the wall clock through them.
// PUBLISH_BROADCAST_SCENARIO=feeds runs scripts/publish-broadcast/feeds.ts instead: a camera with a microphone and a
// screen share with its audio in one broadcast, played picture-in-picture on one clock, with the share added, removed
// and added again while the camera plays on.
// PUBLISH_BROADCAST_OUTAGE_SECONDS keeps the publisher from reconnecting for that long after only its connection is
// dropped (default 0). The watcher must play on when it is back, so keep it under the watcher's 30 s.

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const transport = process.env.PUBLISH_BROADCAST_TRANSPORT ?? 'hub';
assert(['relay', 'hub'].includes(transport), `Unknown PUBLISH_BROADCAST_TRANSPORT: ${transport}`);
const endpoint = transport === 'hub' ? 'https://hub.invalid/' : (process.env.RELAY_URL ?? DEFAULT_ENDPOINT);
assert.equal(new URL(endpoint).protocol, 'https:', 'RELAY_URL must be an https URL');
const token = process.env.RELAY_TOKEN;
if (transport === 'relay') assert(token, 'RELAY_TOKEN is required');
const prefix = (process.env.RELAY_NAMESPACE_PREFIX ?? 'relay-sdk-smoke').split('/').filter(Boolean);
const browserName = process.env.PUBLISH_BROADCAST_BROWSER ?? 'chromium';
assert(
  ['chromium', 'firefox', 'webkit', 'safari'].includes(browserName),
  `Unknown PUBLISH_BROADCAST_BROWSER: ${browserName}`,
);
const wire = process.env.PUBLISH_BROADCAST_WIRE ?? 'webtransport';
assert(['webtransport', 'websocket'].includes(wire), `Unknown PUBLISH_BROADCAST_WIRE: ${wire}`);
const scenario = process.env.PUBLISH_BROADCAST_SCENARIO ?? 'main';
assert(['main', 'feeds'].includes(scenario), `Unknown PUBLISH_BROADCAST_SCENARIO: ${scenario}`);
const phaseSeconds = Number(process.env.PUBLISH_BROADCAST_PHASE_SECONDS ?? 4);
const toneGaps = process.env.PUBLISH_BROADCAST_TONE_GAPS === '1';
const outageSeconds = Number(process.env.PUBLISH_BROADCAST_OUTAGE_SECONDS ?? 0);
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
  'publisher connection dropped': (phase) =>
    phase.shownAtSize >= (phaseSeconds - 3) * FPS && phase.longestGapMs <= outageSeconds * 1_000 + 3_000,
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
  phase.audioDecoded >= (phase.phase.endsWith('dropped') ? 1 : audioWanted) &&
  phase.positionMs >= (phase.phase === 'video muted' ? 0 : phaseSeconds * 500);

// The two-feed scenario. A feed that plays shows half its frames or more; one being added or reconnected, less.
const played = (feed, seconds = phaseSeconds) => feed?.shown >= seconds * FPS && feed.rightPicture;
// Both pictures of one moment are on screen together, each feed's sound with its own picture, and the two sounds
// together. EBU R37 allows audio 40 ms early and 60 ms late; the measurement itself is good to about 20 ms.
const MAX_VIDEO_SKEW_MS = 50;
const MAX_AUDIO_SKEW_MS = 80;
const within = (value, limit) => value !== undefined && Math.abs(value) <= limit;
const inSync = ({ sync }) =>
  within(sync.videoToVideoMs, MAX_VIDEO_SKEW_MS) &&
  within(sync.audioToAudioMs, MAX_AUDIO_SKEW_MS) &&
  within(sync.mainAudioToVideoMs, MAX_AUDIO_SKEW_MS) &&
  within(sync.screenAudioToVideoMs, MAX_AUDIO_SKEW_MS);
const names = (phase) => phase.tracks.join(' ');
const PAIR = 'video audio screen-video screen-audio';
/** Neither picture froze for a second. */
const steady = (phase) => phase.main.longestGapMs <= 1_000 && phase.screen.longestGapMs <= 1_000;

const feedVerdicts = {
  'camera alone': (phase) => played(phase.main) && names(phase) === 'video audio' && !phase.screen,
  'screen added': (phase) =>
    played(phase.main) &&
    phase.main.longestGapMs <= 500 &&
    played(phase.screen, phaseSeconds - 2) &&
    names(phase) === PAIR,
  'both playing': (phase) => played(phase.main) && played(phase.screen) && steady(phase) && inSync(phase),
  'both connections dropped': (phase) =>
    played(phase.main, phaseSeconds - 3) && played(phase.screen, phaseSeconds - 3) && names(phase) === PAIR,
  'after the reconnect': (phase) => played(phase.main) && played(phase.screen) && steady(phase) && inSync(phase),
  'publisher rotation': (phase) =>
    played(phase.main, phaseSeconds - 1) &&
    phase.main.longestGapMs <= 1_000 &&
    played(phase.screen) &&
    phase.screen.longestGapMs <= 1_000,
  'screen removed': (phase) =>
    played(phase.main) && phase.main.longestGapMs <= 500 && names(phase) === 'video audio' && phase.screenEnded,
  'screen added again': (phase) =>
    played(phase.main) &&
    phase.main.longestGapMs <= 500 &&
    played(phase.screen, phaseSeconds - 2) &&
    names(phase) === 'video audio screen-video-2 screen-audio-2' &&
    inSync(phase),
};

/** The directory a package's entry point is in, through pnpm's symlinks. */
const packageDirectory = (specifier, from) => dirname(realpathSync(createRequire(from).resolve(specifier)));
const qmux = packageDirectory('@moq/qmux', resolve(root, 'packages/relay-websocket/package.json'));
const server = await startModuleServer({
  modules: {
    '/sdk/': resolve(root, 'dist'),
    '/packages/': resolve(root, 'packages'),
    '/scripts/': resolve(root, 'scripts'),
    '/tests/helpers/': resolve(root, 'tests/helpers'),
    '/qmux/': qmux,
    '/clock/': packageDirectory('@moq/clock', resolve(qmux, 'package.json')),
  },
  importMap: {
    '@caprid/relay': '/sdk/index.js',
    '@caprid/relay/media': '/sdk/media.js',
    '@caprid/moq-core': '/packages/moq-core/dist/index.js',
    '@caprid/moq-media': '/packages/moq-media/dist/index.js',
    '@caprid/relay-websocket': '/packages/relay-websocket/dist/index.js',
    '@moq/qmux': '/qmux/index.js',
    '@moq/clock': '/clock/index.js',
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
/** The scenario, run inside the page. Only the error's message crosses back, so its name, code and cause go in it. */
const inPage = async ({
  scenario,
  transport,
  wire,
  endpoint,
  token,
  namespace,
  phaseSeconds,
  toneGaps,
  outageSeconds,
}) => {
  const run =
    scenario === 'feeds'
      ? (await import('/scripts/publish-broadcast/feeds.js')).runFeedsScenario
      : (await import('/scripts/publish-broadcast/scenario.js')).runPublishBroadcastScenario;
  let hub;
  let createTransport;
  if (transport === 'hub') {
    const { createRelayHub } = await import('/tests/helpers/relay-hub.js');
    const created = createRelayHub();
    hub = { publisher: created.connectPublisher, subscriber: created.connectSubscriber };
  } else if (wire === 'websocket') {
    const { createWebSocketTransport } = await import('@caprid/relay-websocket');
    createTransport = { publisher: createWebSocketTransport(), subscriber: createWebSocketTransport() };
  }
  try {
    return await run({
      endpoint,
      token,
      hub,
      createTransport,
      namespace,
      generations: transport === 'relay',
      phaseSeconds,
      toneGaps,
      outageSeconds,
      report: window.reportPhase,
    });
  } catch (error) {
    const describe = (value) =>
      value instanceof Error
        ? `${value.name}${value.code ? ` ${value.code}` : ''}: ${value.message}${value.cause ? ` (cause: ${describe(value.cause)})` : ''}`
        : String(value);
    throw new Error(describe(error));
  }
};

/** Open the browser: `evaluate(url, argument)` runs `inPage` in a page at `url`, and `close()` ends the browser. */
async function openBrowser() {
  if (browserName === 'safari') {
    const safari = await launchSafari({ report });
    return { evaluate: (url, argument) => safari.evaluate(url, inPage, argument), close: safari.close };
  }
  const playwright = await import('playwright');
  const launch = {
    chromium: () =>
      playwright.chromium.launch({
        headless: true,
        args: ['--autoplay-policy=no-user-gesture-required'],
      }),
    firefox: () =>
      playwright.firefox.launch({
        headless: true,
        firefoxUserPrefs: { 'media.autoplay.default': 0, 'media.autoplay.block-webaudio': false },
      }),
    webkit: () => playwright.webkit.launch({ headless: true }),
  };
  const browser = await launch[browserName]();
  return {
    async evaluate(url, argument) {
      const page = await browser.newPage();
      page.on('pageerror', (error) => report({ pageerror: error.message }));
      await page.exposeFunction('reportPhase', (value) => report(value));
      await page.goto(url);
      return page.evaluate(inPage, argument);
    },
    close: () => browser.close(),
  };
}

let failed = true;
const browser = await openBrowser();
try {
  const namespace = [...prefix, `publish-broadcast-${randomUUID()}`];
  // A page that stops responding would otherwise hang the run forever.
  const budgetMs = ((scenario === 'feeds' ? 8 : 6) * phaseSeconds + outageSeconds + 60) * 1000;
  let watchdog;
  const expired = new Promise((_, reject) => {
    watchdog = setTimeout(() => reject(new Error(`No result within ${budgetMs / 1000} s`)), budgetMs);
  });
  const evaluation = browser.evaluate(`http://127.0.0.1:${server.address().port}/`, {
    scenario,
    transport,
    wire,
    endpoint,
    token,
    namespace,
    phaseSeconds,
    toneGaps,
    outageSeconds,
  });
  evaluation.catch(() => {});
  const result = await Promise.race([evaluation, expired]).finally(() => clearTimeout(watchdog));
  const feeds = scenario === 'feeds';
  const expected = feeds ? feedVerdicts : verdicts;
  const judge = feeds ? (phase) => feedVerdicts[phase.phase](phase) : verdict;
  const phases = result.phases.map((phase) => ({ result: judge(phase) ? 'PASS' : 'FAIL', ...phase }));
  for (const phase of phases) report(phase);
  const lags = result.phases.map((phase) => phase.audioStampLagMs).filter((lag) => lag !== undefined);
  const audioDriftMs = lags.length >= 2 ? Math.round(lags.at(-1) - lags[0]) : undefined;
  failed =
    (!feeds && (audioDriftMs === undefined || Math.abs(audioDriftMs) > MAX_AUDIO_DRIFT_MS)) ||
    phases.some((phase) => phase.result === 'FAIL') ||
    phases.length !== Object.keys(expected).length ||
    result.errors > 0 ||
    result.state !== 'ready';
  const { phases: _, ...summary } = result;
  report({
    scenario,
    browser: browserName,
    transport,
    wire: transport === 'relay' ? wire : undefined,
    toneGaps,
    audioDriftMs,
    result: failed ? 'FAIL' : 'PASS',
    ...summary,
  });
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
