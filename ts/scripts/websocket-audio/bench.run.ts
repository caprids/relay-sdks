/**
 * The audio-behind-video bench for a publisher on QMux over WebSocket (relay-uz72l4). Opt-in and offline: `pnpm
 * bench:websocket-audio` (it builds first; Playwright's Chromium must be installed for the default runtime).
 *
 * The publisher (`scenario.ts`) runs in headless Chromium, whose native `WebSocketStream` `@moq/qmux` uses as a Huddle
 * sender does, or in Node (`WS_AUDIO_RUNTIME=node`, the ponyfill over a plain `WebSocket`). It dials a WebSocket
 * server in this process whose `@moq/qmux` session the in-memory relay hub (`tests/helpers/relay-hub.ts`) serves as a
 * relay would. A subscriber on the hub times each audio object from capture to its arrival at the hub, which is what
 * the relay's catch-ups react to. It prints one line per window and a summary, and writes every sample to
 * `WS_AUDIO_OUT` when set.
 *
 * Two links. By default the shaping proxy in `link.ts`, on loopback, which needs nothing but is not a real uplink:
 * once it stops reading, the loopback socket buffers take megabytes from the browser, so its socket never pushes back.
 * With `WS_AUDIO_NETNS` (needs sudo, `netns.sh up` first) the publisher's TCP crosses a veth pair shaped by tc, and the
 * kernel's own congestion control and send buffer apply, as on a real uplink: measure with that one.
 *
 * Environment (all optional):
 *   WS_AUDIO_RUNTIME      chromium (default) or node
 *   WS_AUDIO_RUN_S        seconds of publishing, default 60
 *   WS_AUDIO_UP_KBPS      the uplink's rate, default 0 (no limit)
 *   WS_AUDIO_QUEUE_MS     the link's queue, in ms at its rate, before it stops reading the client, default 200
 *                         (Infinity: never stops, so the client's socket always drains into the link)
 *   WS_AUDIO_DELAY_MS     delay added each way, default 20. With WS_AUDIO_NETNS the publisher's bytes cross it twice
 *                         (to the forwarder, then back to the server), so they reach the relay 2x it after leaving
 *   WS_AUDIO_VIDEO_KBPS   video bit rate, default 1500; WS_AUDIO_VIDEO_LOW_KBPS with WS_AUDIO_SWITCH_S alternates
 *   WS_AUDIO_KEY_FACTOR   keyframe size in deltas, default 10; WS_AUDIO_GOP_MS keyframe interval, default 2000
 *   WS_AUDIO_PEER_WINDOW  the connection receive window (MAX_DATA) the server grants, default 67108864 as moq-relay's
 *   WS_AUDIO_SEND_BUFFER  an experiment: `@moq/qmux`'s send-buffer high-water mark in bytes (default 65536)
 *   WS_AUDIO_DIAG_MS      publish the client diagnostics tracks with this stats interval, subscribed, when set
 *   WS_AUDIO_WINDOW_S     seconds per printed window, default 10
 *   WS_AUDIO_NETNS        shape the link with the kernel instead (needs sudo): the namespace `netns.sh up` made,
 *                         default name wsbench. The runner shapes it with `netns.sh shape` from the settings above,
 *                         serves on 10.229.0.1 and dials through `forward.mjs` inside the namespace, so the publisher's
 *                         TCP meets a real qdisc and congestion control instead of the proxy's loopback buffers.
 *   WS_AUDIO_STALL_EVERY_S, WS_AUDIO_STALL_S
 *                         with WS_AUDIO_NETNS: every so many seconds, cut the uplink to 8 kbit/s for so long (an outage)
 *   WS_AUDIO_OUT          a file for the JSON samples
 */
import { execFileSync, spawn } from 'node:child_process';
import { realpathSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import type { AddressInfo } from 'node:net';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { Session } from '@moq/qmux';
import { chromium } from 'playwright';
import { expect, it } from 'vitest';
import { type WebSocket, WebSocketServer } from 'ws';
import { createWebSocketTransport } from '../../packages/relay-websocket/src/index.js';
import { connectRelaySubscriber } from '../../src/index.js';
import { createRelayHub, type PublisherServerTransport } from '../../tests/helpers/relay-hub.js';
// @ts-expect-error: a JavaScript module without declarations.
import { startModuleServer } from '../module-server.js';
import { type LinkStats, startLink } from './link.js';
import { type PublisherSample, runPublisherScenario } from './scenario.js';

const env = process.env;
const number = (name: string, fallback: number) => (env[name] === undefined ? fallback : Number(env[name]));
const runtime = env['WS_AUDIO_RUNTIME'] ?? 'chromium';
const runMs = number('WS_AUDIO_RUN_S', 60) * 1000;
const upKbps = number('WS_AUDIO_UP_KBPS', 0);
const queueMs = number('WS_AUDIO_QUEUE_MS', 200);
const delayMs = number('WS_AUDIO_DELAY_MS', 20);
const windowMs = number('WS_AUDIO_WINDOW_S', 10) * 1000;
const scenario = {
  videoKbps: number('WS_AUDIO_VIDEO_KBPS', 1500),
  keyframeFactor: number('WS_AUDIO_KEY_FACTOR', 10),
  keyframeIntervalMs: number('WS_AUDIO_GOP_MS', 2000),
  ...(env['WS_AUDIO_VIDEO_LOW_KBPS'] && env['WS_AUDIO_SWITCH_S']
    ? { videoLowKbps: number('WS_AUDIO_VIDEO_LOW_KBPS', 0), videoSwitchMs: number('WS_AUDIO_SWITCH_S', 0) * 1000 }
    : {}),
  ...(env['WS_AUDIO_DIAG_MS'] ? { diagnosticsStatsMs: number('WS_AUDIO_DIAG_MS', 0) } : {}),
  ...(env['WS_AUDIO_SEND_BUFFER'] ? { sendBufferBytes: number('WS_AUDIO_SEND_BUFFER', 0) } : {}),
};
const netns = env['WS_AUDIO_NETNS'];
/** The connection receive window the accepting end grants the publisher (moq-relay's: 64 MiB). */
const peerWindow = number('WS_AUDIO_PEER_WINDOW', 64 << 20);
const stallEveryMs = number('WS_AUDIO_STALL_EVERY_S', 0) * 1000;
const stallMs = number('WS_AUDIO_STALL_S', 0) * 1000;
const here = dirname(fileURLToPath(import.meta.url));
const root = resolve(here, '../..');
const HOST_ADDRESS = '10.229.0.1';
const NAMESPACE_ADDRESS = '10.229.0.2';
const FORWARD_PORT = 9000;
const shape = (kbps: number) =>
  execFileSync(
    'bash',
    [
      resolve(here, 'netns.sh'),
      'shape',
      `${kbps || 1_000_000}`,
      `${Number.isFinite(queueMs) ? queueMs : 10_000}`,
      `${delayMs}`,
    ],
    {
      env: { ...env, WS_AUDIO_NETNS: netns },
      stdio: 'inherit',
    },
  );
const QMUX = 'qmux-01.';
/** The directory of the package `specifier` resolves to from `from`, for the module server. */
const packageDirectory = (specifier: string, from: string) =>
  dirname(realpathSync(createRequire(from).resolve(specifier)));
const qmuxDirectory = packageDirectory('@moq/qmux', resolve(root, 'packages/relay-websocket/package.json'));
const clockDirectory = packageDirectory('@moq/clock', resolve(qmuxDirectory, 'package.json'));
const now = () => performance.timeOrigin + performance.now();

const quantile = (values: readonly number[], q: number): number => {
  if (values.length === 0) return Number.NaN;
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))] as number;
};
const ms = (value: number) => (Number.isNaN(value) ? '-' : `${Math.round(value)}`);
const max = (values: readonly number[]) => (values.length === 0 ? Number.NaN : Math.max(...values));

interface Arrival {
  /** Arrival time at the hub, wall clock ms. */
  at: number;
  /** Capture to arrival, ms. */
  delay: number;
  bytes: number;
}

it(`audio behind video on a WebSocket publisher (${runtime}, up ${upKbps || 'unlimited'} kbit/s)`, async () => {
  /** Run in reverse once the run ends, however it ends, so a failed run leaves no server, forwarder or tc timer. */
  const cleanups: (() => unknown)[] = [];
  const hub = createRelayHub();
  cleanups.push(() => hub.destroy());
  const wss = new WebSocketServer({
    host: netns ? HOST_ADDRESS : '127.0.0.1',
    port: 0,
    handleProtocols: (offered) => [...offered].find((protocol) => protocol.startsWith(QMUX)) ?? false,
  });
  cleanups.push(() => new Promise<void>((done) => wss.close(() => done())));
  /** The raw TCP socket of the newest publisher connection, whose bytesRead is what has crossed the link. */
  let accepted: { bytesRead: number } | undefined;
  /** What it had read when the WebSocket opened: the HTTP upgrade request, which the browser's count leaves out. */
  let handshakeBytes = 0;
  wss.on('connection', (socket: WebSocket) => {
    accepted = (socket as unknown as { _socket: { bytesRead: number } })._socket;
    handshakeBytes = accepted.bytesRead;
    // moq-relay's limits for a WebSocket peer: 100 000 streams each way, 64 MiB connection and 4 MiB stream windows.
    const session = Session.accept(socket as unknown as Parameters<typeof Session.accept>[0], {
      protocol: socket.protocol,
      config: { maxStreams: 100_000, receiveWindow: peerWindow, streamReceiveWindow: Math.min(peerWindow, 4 << 20) },
    });
    session.closed.catch(() => {});
    hub.acceptPublisher(session as unknown as PublisherServerTransport, socket.protocol.slice(QMUX.length));
  });
  const queueBytes =
    upKbps > 0 && Number.isFinite(queueMs) ? (upKbps * 125 * queueMs) / 1000 : Number.POSITIVE_INFINITY;
  const samples: (PublisherSample & { link: LinkStats; serverRead: number | undefined })[] = [];
  const arrivals: Record<'audio' | 'video', Arrival[]> = { audio: [], video: [] };
  /** When the publisher started publishing, from its first sample: windows and outages count from it. */
  let started: number | undefined;
  try {
    await new Promise<void>((done) => wss.once('listening', () => done()));
    const link = await startLink({ targetPort: (wss.address() as AddressInfo).port, upKbps, queueBytes, delayMs });
    cleanups.push(() => link.close());
    // The SDK takes only an https:// endpoint; the factory dials the link instead, on plain ws://.
    const url = 'https://hub.invalid/bench';
    let dial = `http://127.0.0.1:${link.port}/bench`;
    const stallTimers: ReturnType<typeof setTimeout>[] = [];
    if (netns) {
      shape(upKbps);
      cleanups.push(() => shape(upKbps));
      const user = execFileSync('id', ['-un']).toString().trim();
      const forwarder = spawn(
        'sudo',
        [
          ...['-n', 'ip', 'netns', 'exec', netns, 'sudo', '-n', '-u', user, process.execPath],
          resolve(here, 'forward.mjs'),
          `${FORWARD_PORT}`,
          HOST_ADDRESS,
          `${(wss.address() as AddressInfo).port}`,
        ],
        { stdio: ['ignore', 'pipe', 'inherit'] },
      );
      // The forwarder runs as root's grandchild under sudo: end it by the pid list of the namespace, which netns.sh
      // made for the bench alone.
      cleanups.push(() => {
        forwarder.kill('SIGTERM');
        for (const pid of execFileSync('sudo', ['-n', 'ip', 'netns', 'pids', netns]).toString().split('\n')) {
          if (pid) execFileSync('sudo', ['-n', 'kill', pid]);
        }
      });
      await new Promise<void>((done, fail) => {
        forwarder.stdout?.once('data', () => done());
        forwarder.once('error', fail);
        forwarder.once('exit', (code) => fail(new Error(`the forwarder exited with ${code} before it listened`)));
      });
      dial = `http://${NAMESPACE_ADDRESS}:${FORWARD_PORT}/bench`;
    }
    // Before the shape is restored, so no outage timer fires after it.
    cleanups.push(() => {
      for (const timer of stallTimers) clearTimeout(timer);
    });
    const startOutages = () => {
      if (!netns || stallEveryMs <= 0 || stallMs <= 0) return;
      const stall = () => {
        shape(8);
        stallTimers.push(setTimeout(() => shape(upKbps), stallMs));
        stallTimers.push(setTimeout(stall, stallEveryMs));
      };
      stallTimers.push(setTimeout(stall, stallEveryMs));
    };
    const namespace = ['bench', 'websocket-audio'];

    const subscriber = await connectRelaySubscriber({
      url: 'https://hub.invalid/',
      createTransport: hub.connectSubscriber,
    });
    cleanups.push(() => subscriber.close());
    for (const track of ['audio', 'video'] as const) {
      subscriber.subscribe(
        { namespace, track },
        {
          onObject: (object) => {
            if (object.payload.byteLength < 8) return;
            const captured = new DataView(object.payload.buffer, object.payload.byteOffset, 8).getFloat64(0);
            const at = now();
            arrivals[track].push({ at, delay: at - captured, bytes: object.payload.byteLength });
          },
        },
      );
    }
    if (scenario.diagnosticsStatsMs !== undefined) {
      hub.subscribeUpstream('diag.events');
      hub.subscribeUpstream('diag.stats');
    }

    const report = (sample: PublisherSample) => {
      if (started === undefined && sample.startedAt !== undefined) {
        started = sample.startedAt;
        startOutages();
      }
      samples.push({ ...sample, link: link.stats(), serverRead: accepted && accepted.bytesRead - handshakeBytes });
    };
    if (runtime === 'node') {
      const websocket = createWebSocketTransport();
      await runPublisherScenario({
        url,
        namespace,
        createTransport: (_url, protocols) => websocket(dial, protocols),
        runMs,
        report,
        ...scenario,
      });
    } else {
      const modules = await startModuleServer({
        transpile: true,
        modules: {
          '/sdk/': resolve(root, 'dist'),
          '/packages/': resolve(root, 'packages'),
          '/scripts/': resolve(root, 'scripts'),
          '/qmux/': qmuxDirectory,
          '/clock/': clockDirectory,
        },
        importMap: {
          '@caprid/relay': '/sdk/index.js',
          '@caprid/relay/media': '/sdk/media.js',
          '@caprid/relay/diagnostics': '/sdk/diagnostics.js',
          '@caprid/moq-core': '/packages/moq-core/dist/index.js',
          '@caprid/moq-media': '/packages/moq-media/dist/index.js',
          '@caprid/relay-websocket': '/packages/relay-websocket/dist/index.js',
          '@moq/qmux': '/qmux/index.js',
          '@moq/clock': '/clock/index.js',
        },
      });
      cleanups.push(() => new Promise((done) => modules.close(done)));
      const browser = await chromium.launch({ headless: true });
      cleanups.push(() => browser.close());
      const page = await browser.newPage();
      page.on('pageerror', (error) => console.log(`pageerror: ${error.message}`));
      await page.exposeFunction('benchReport', report);
      await page.goto(`http://127.0.0.1:${(modules.address() as AddressInfo).port}/`);
      const native = await page.evaluate(() => typeof (globalThis as { WebSocketStream?: unknown }).WebSocketStream);
      console.log(`chromium ${browser.version()}, native WebSocketStream: ${native}`);
      // A string, so vitest's transform leaves its dynamic imports to the page.
      const options = JSON.stringify({ url, namespace, runMs, ...scenario });
      const target = JSON.stringify(dial);
      await page.evaluate(`(async () => {
        const { createWebSocketTransport } = await import('@caprid/relay-websocket');
        const { runPublisherScenario } = await import('/scripts/websocket-audio/scenario.js');
        const websocket = createWebSocketTransport();
        await runPublisherScenario({
          ...${options},
          createTransport: (url, protocols) => websocket(${target}, protocols),
          report: (sample) => globalThis.benchReport(sample),
        });
      })()`);
    }
    // Let what is still in the link arrive.
    await new Promise((done) => setTimeout(done, 2000));
  } finally {
    for (const cleanup of cleanups.reverse()) {
      try {
        await cleanup();
      } catch (error) {
        console.log(`cleanup failed: ${error instanceof Error ? error.message : error}`);
      }
    }
  }
  const start = started ?? (samples[0]?.t ?? Date.now()) - 1000;
  /** A sample's time for the windows: the final one, taken after the writers closed, counts in the last. */
  const sampleAt = (sample: PublisherSample) => (sample.final ? Math.min(sample.t, start + runMs) : sample.t);

  // One line per window, by publisher sample time.
  const settings = `runtime ${runtime}, link ${netns ? `netns${stallEveryMs ? `, ${stallMs / 1000} s outage every ${stallEveryMs / 1000} s` : ''}` : 'proxy'}, up ${upKbps || 'unlimited'} kbit/s, queue ${
    Number.isFinite(queueBytes) ? `${Math.round(queueBytes / 1000)} kB (${queueMs} ms)` : 'unbounded'
  }, delay ${delayMs} ms, video ${scenario.videoKbps}${
    scenario.videoLowKbps === undefined
      ? ''
      : `/${scenario.videoLowKbps} every ${(scenario.videoSwitchMs ?? 0) / 1000} s`
  } kbit/s, diagnostics ${scenario.diagnosticsStatsMs ?? 'off'}, qmux send buffer ${
    scenario.sendBufferBytes ?? 65_536
  }, peer window ${peerWindow}`;
  console.log(settings);
  console.log(
    'window | audio write ms p50/p95/max >100ms | audio delay ms p50/p95/max | audio out | video kbit/s in | qmux send backlog kB max | proxy queue kB | below browser kB | timer lag ms',
  );
  const lines: string[] = [];
  for (let from = start; from < start + runMs; from += windowMs) {
    const inWindow = samples.filter((sample) => sampleAt(sample) > from && sampleAt(sample) <= from + windowMs);
    const writes = inWindow.flatMap((sample) => sample.audioWriteMs);
    const audio = arrivals.audio.filter(({ at }) => at > from && at <= from + windowMs);
    const videoBytes = arrivals.video
      .filter(({ at }) => at > from && at <= from + windowMs)
      .reduce((n, a) => n + a.bytes, 0);
    const outcomes: Record<string, number> = {};
    for (const sample of inWindow) {
      for (const [kind, n] of Object.entries(sample.audioOutcomes)) outcomes[kind] = (outcomes[kind] ?? 0) + n;
    }
    const last = inWindow.at(-1);
    // What the browser's socket took but the server has not read: in the browser's network stack, the kernel and the link.
    const below =
      last?.socketBytes === undefined || last.serverRead === undefined ? undefined : last.socketBytes - last.serverRead;
    lines.push(
      [
        `${Math.round((from - start) / 1000)}-${Math.round((from + windowMs - start) / 1000)}s`,
        `${ms(quantile(writes, 0.5))}/${ms(quantile(writes, 0.95))}/${ms(max(writes))} ${
          writes.filter((w) => w > 100).length
        }`,
        `${ms(
          quantile(
            audio.map((a) => a.delay),
            0.5,
          ),
        )}/${ms(
          quantile(
            audio.map((a) => a.delay),
            0.95,
          ),
        )}/${ms(max(audio.map((a) => a.delay)))}`,
        Object.entries(outcomes)
          .map(([kind, n]) => `${kind} ${n}`)
          .join(' '),
        `${Math.round((videoBytes * 8) / windowMs)}`,
        `${Math.round(Math.max(...inWindow.map((s) => s.sendBacklogMaxBytes ?? 0), 0) / 1000)}`,
        `${Math.round(Math.max(...inWindow.map((s) => s.link.queued), 0) / 1000)}`,
        below === undefined ? '-' : `${Math.round(below / 1000)}`,
        `${ms(Math.max(...inWindow.map((s) => s.timerLagMaxMs), 0))}`,
      ].join(' | '),
    );
  }
  for (const line of lines) console.log(line);
  const writes = samples.flatMap((sample) => sample.audioWriteMs);
  const delays = arrivals.audio.map((a) => a.delay);
  const summary = {
    settings,
    audioWrites: writes.length,
    audioWriteP50: quantile(writes, 0.5),
    audioWriteP95: quantile(writes, 0.95),
    audioWriteMax: Math.max(...writes),
    slowAudioWrites: writes.filter((w) => w > 100).length,
    audioArrived: delays.length,
    audioDelayP50: quantile(delays, 0.5),
    audioDelayP95: quantile(delays, 0.95),
    audioDelayMax: Math.max(...delays),
    audioLate500: delays.filter((d) => d > 500).length,
    videoKbpsIn: (arrivals.video.reduce((n, a) => n + a.bytes, 0) * 8) / runMs,
  };
  console.log(JSON.stringify(summary));
  if (env['WS_AUDIO_OUT']) writeFileSync(env['WS_AUDIO_OUT'], JSON.stringify({ summary, samples, arrivals }));
  expect(arrivals.audio.length).toBeGreaterThan(0);
}, 600_000);
