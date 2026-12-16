/**
 * The publishBroadcast scenario, run inside one browser page: `publishBroadcast` publishes an animated canvas and a
 * tone from `MediaStreamTrack`s on a supervised publisher, and `watchBroadcast` plays them on a supervised subscriber
 * in the same page. The phases play steadily, rotate the publisher's generation, drop both sides' connections with
 * both still running, drop only the publisher's, mute the video, and switch it to a track of another size. Every phase
 * is measured by what the watcher shows and decodes.
 */
import { canvasRenderer, locTimestampUs } from '@caprid/moq-media';
import {
  connectSupervisedPublisher,
  connectSupervisedSubscriber,
  type MoqtTransport,
  type RegisterTrackOptions,
  type RelayTrackWriter,
  type RelayTransportFactory,
  type SupervisedPublisher,
  type SupervisedSubscriber,
  webTransport,
} from '@caprid/relay';
// The package's sources, which the module server transpiles, as the other browser tests load the examples.
import { type BroadcastEvent, publishBroadcast, watchBroadcast } from '../../packages/relay-browser/src/index.js';

/** Options for {@link runPublishBroadcastScenario}. */
export interface ScenarioOptions {
  endpoint: string;
  token: string | undefined;
  /** Connect through the in-memory relay hub instead of the Relay at `endpoint`. */
  hub?: { publisher: RelayTransportFactory; subscriber: RelayTransportFactory } | undefined;
  /** The transport each side dials the Relay with, when there is no `hub`. Default: WebTransport. */
  createTransport?: { publisher: RelayTransportFactory; subscriber: RelayTransportFactory } | undefined;
  namespace: string[];
  /**
   * Whether the publisher serves generations and the watcher follows them. The in-memory hub serves no namespace
   * discovery, which a want with generations needs, so a hub run passes `false`.
   */
  generations: boolean;
  /** Seconds per phase. Default 4. */
  phaseSeconds?: number;
  /**
   * Gate the tone a second on, a second off, so the Opus encoder's DTX sends little or nothing in the gaps. The result
   * then says how far the audio timestamps drifted from the wall clock over the run: silence must not shorten it.
   */
  toneGaps?: boolean;
  /** How long the publisher's connections keep failing after only its connection is dropped, in seconds. Default 0. */
  outageSeconds?: number;
  /** Progress lines for the launcher. */
  report(value: object): unknown;
}

/** One phase's result. */
export interface PhaseResult {
  phase: string;
  /** Frames shown in the phase, and how many had the configured size. */
  shown: number;
  shownAtSize: number;
  /** The longest pause between two shown frames, in ms, counting from the phase's start. */
  longestGapMs: number;
  /** The median time from capture to showing, over the phase's frames, in ms. */
  medianLatencyMs: number | undefined;
  /** Audio frames decoded in the phase. */
  audioDecoded: number;
  /** How far the feed's position moved during the phase, in ms. */
  positionMs: number;
  /** The median of wall clock minus timestamp over the audio objects the publisher sent in the phase, in ms. */
  audioStampLagMs: number | undefined;
  /** The publisher's video stats at the phase's end. */
  video: { track: string | undefined; state: string; encoded: number; sent: number; rebuilds: number } | undefined;
}

const WIDTH = 640;
const HEIGHT = 360;
export const median = (values: number[]) =>
  values.length === 0 ? undefined : Math.round(values.sort((a, b) => a - b)[Math.floor(values.length / 2)] as number);
export const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/** A canvas track with a moving square, drawn at 30 fps, on a background of one `hue` or of all in turn. */
export function animatedTrack(width: number, height: number, signal: AbortSignal, hue?: number): MediaStreamTrack {
  const canvas = document.createElement('canvas');
  canvas.width = width;
  canvas.height = height;
  document.body.append(canvas);
  const draw = canvas.getContext('2d') as CanvasRenderingContext2D;
  let frame = 0;
  const timer = setInterval(() => {
    frame++;
    draw.fillStyle = `hsl(${hue ?? (frame * 6) % 360} 70% 50%)`;
    draw.fillRect(0, 0, width, height);
    draw.fillStyle = 'white';
    draw.fillRect((frame * 8) % width, height / 3, height / 6, height / 6);
  }, 1000 / 30);
  signal.addEventListener('abort', () => clearInterval(timer), { once: true });
  return canvas.captureStream(30).getVideoTracks()[0] as MediaStreamTrack;
}

/** A transport factory whose open transports the scenario can drop, as a network change would. */
export function droppable(factory: RelayTransportFactory) {
  const open = new Set<MoqtTransport>();
  let outUntil = 0;
  const create: RelayTransportFactory = (url, protocols) => {
    const connection = factory(url, protocols);
    if (performance.now() < outUntil) connection.transport.close({ closeCode: 0, reason: 'kept down by the test' });
    open.add(connection.transport);
    return connection;
  };
  return {
    create,
    drop(outageMs = 0) {
      outUntil = performance.now() + outageMs;
      for (const transport of open) transport.close({ closeCode: 0, reason: 'dropped by the test' });
      open.clear();
    },
  };
}

/** Run the scenario; resolves with the measurements, rejects on the first failure. */
export async function runPublishBroadcastScenario(options: ScenarioOptions) {
  const phaseMs = (options.phaseSeconds ?? 4) * 1000;
  const outageMs = (options.outageSeconds ?? 0) * 1000;
  const failures: unknown[] = [];
  const fail = (error: unknown) => failures.push(error);
  const check = () => {
    if (failures.length > 0) throw failures[0];
  };
  const closers: (() => unknown)[] = [];
  const stop = new AbortController();
  closers.push(() => stop.abort());
  let publisher: SupervisedPublisher | undefined;
  let subscriber: SupervisedSubscriber | undefined;
  try {
    const getToken = () => options.token;
    const { hub } = options;
    const fast = { initialDelayMs: 100, maxDelayMs: 500 };
    const publishing = droppable(hub?.publisher ?? options.createTransport?.publisher ?? webTransport());
    const watching = droppable(hub?.subscriber ?? options.createTransport?.subscriber ?? webTransport());

    // The sources: a canvas and a tone, captured in one 48 kHz context the page owns.
    const captureContext = new AudioContext({ sampleRate: 48_000 });
    await captureContext.resume();
    closers.push(() => captureContext.close());
    const tone = captureContext.createOscillator();
    tone.frequency.value = 440;
    const toneOut = captureContext.createMediaStreamDestination();
    const gate = captureContext.createGain();
    if (options.toneGaps) {
      for (let second = 0; second < (6 * phaseMs + outageMs) / 1000 + 60; second++) {
        gate.gain.setValueAtTime(second % 2 === 0 ? 1 : 0, captureContext.currentTime + second);
      }
    }
    tone.connect(gate).connect(toneOut);
    tone.start();
    const camera = animatedTrack(WIDTH, HEIGHT, stop.signal);
    const microphone = toneOut.stream.getAudioTracks()[0] as MediaStreamTrack;

    publisher = await connectSupervisedPublisher({
      url: options.endpoint,
      namespace: options.namespace,
      getToken,
      reconnect: fast,
      generations: options.generations,
      createTransport: publishing.create,
    });
    // Each audio object's timestamp against the wall clock as the publisher sends it: one object per group.
    const audioStamps: { atMs: number; lagMs: number }[] = [];
    const supervised = publisher;
    const watched = {
      get closed() {
        return supervised.closed;
      },
      registerTrack(registration: RegisterTrackOptions): RelayTrackWriter {
        const writer = supervised.registerTrack(registration);
        if (registration.track !== 'audio') return writer;
        const openGroup: typeof writer.openGroup = (group) => {
          const stamp = group?.properties && locTimestampUs(group.properties as Parameters<typeof locTimestampUs>[0]);
          if (stamp !== undefined) audioStamps.push({ atMs: performance.now(), lagMs: Date.now() - stamp / 1000 });
          return writer.openGroup(group);
        };
        return new Proxy(writer, {
          get(target, key) {
            if (key === 'openGroup') return openGroup;
            const value = Reflect.get(target, key, target);
            return typeof value === 'function' ? value.bind(target) : value;
          },
        });
      },
    };
    const broadcast = publishBroadcast(watched, {
      video: camera,
      audio: microphone,
      audioContext: captureContext,
      presence: { name: 'scenario' },
      onEvent: (event) => options.report({ publishEvent: event.type, ...event }),
    });
    closers.push(() => broadcast.close());
    void broadcast.closed.then(({ error }) => {
      if (error !== undefined && !stop.signal.aborted) fail(error);
    });
    await options.report({ phase: 'publishing' });

    subscriber = await connectSupervisedSubscriber({
      url: options.endpoint,
      getToken,
      reconnect: fast,
      createTransport: watching.create,
    });
    const context = new AudioContext({ sampleRate: 48_000, latencyHint: 'interactive' });
    await context.resume();
    closers.push(() => context.close());
    const canvas = document.createElement('canvas');
    document.body.append(canvas);
    const shown: { atMs: number; width: number; latencyMs: number }[] = [];
    const draw = canvasRenderer(canvas);
    const events: BroadcastEvent[] = [];
    const watcher = watchBroadcast(subscriber, options.namespace, {
      generations: options.generations,
      render(frame) {
        draw(frame);
        // The frame's timestamp is its capture time on the broadcast's Unix-epoch timeline.
        shown.push({
          atMs: performance.now(),
          width: frame.displayWidth,
          latencyMs: Date.now() - frame.timestamp / 1000,
        });
      },
      audio: { context },
      onEvent(event) {
        events.push(event);
        if (event.type === 'error') {
          options.report({ event: event.type, kind: event.kind, fatal: event.fatal, error: String(event.error) });
          if (event.fatal) fail(event.error);
        } else if (event.type === 'restart' || event.type === 'state' || event.type === 'feed-state')
          options.report({ event });
      },
    });
    closers.push(() => watcher.close());

    const deadline = performance.now() + 20_000;
    while (!watcher.feed('main')?.stats.firstFrameUs) {
      check();
      if (performance.now() > deadline) {
        throw new Error(
          `No frame within 20 s; the watcher is ${watcher.state}; the publisher: ${JSON.stringify(broadcast.stats)}`,
        );
      }
      await sleep(50);
    }
    const main = watcher.feed('main');
    if (!main) throw new Error('No main feed');
    // The audio player loads once the feed plays: wait for its first decoded frame, so every phase measures both kinds.
    for (const until = performance.now() + 10_000; !main.stats.audio?.decoded && performance.now() < until; ) {
      check();
      await sleep(50);
    }
    const catalogTracks = main.renditions.map(({ name, codec, width, height }) => ({ name, codec, width, height }));
    await options.report({ phase: 'watching', catalogTracks, contextState: context.state });

    const phases: PhaseResult[] = [];
    const runPhase = async (phase: string, action: () => unknown, lengthMs = phaseMs) => {
      const from = shown.length;
      const audioFrom = main.stats.audio?.decoded ?? 0;
      const stampsFrom = audioStamps.length;
      const positionFrom = main.positionUs ?? 0;
      const startedAt = performance.now();
      await action();
      for (const until = startedAt + lengthMs; performance.now() < until; ) {
        check();
        await sleep(100);
      }
      const inPhase = shown.slice(from);
      let longestGapMs = 0;
      let previous = startedAt;
      for (const { atMs } of inPhase) {
        longestGapMs = Math.max(longestGapMs, atMs - previous);
        previous = atMs;
      }
      longestGapMs = Math.max(longestGapMs, performance.now() - previous);
      const stats = broadcast.stats.feeds['main']?.video;
      const result: PhaseResult = {
        phase,
        shown: inPhase.length,
        shownAtSize: inPhase.filter(({ width }) => width === WIDTH).length,
        longestGapMs: Math.round(longestGapMs),
        medianLatencyMs: median(inPhase.map(({ latencyMs }) => latencyMs)),
        audioDecoded: (main.stats.audio?.decoded ?? 0) - audioFrom,
        positionMs: Math.round(((main.positionUs ?? 0) - positionFrom) / 1000),
        audioStampLagMs: median(audioStamps.slice(stampsFrom).map(({ lagMs }) => lagMs)),
        video: stats && {
          track: stats.track,
          state: stats.state,
          encoded: stats.encoded,
          sent: stats.sent,
          rebuilds: stats.rebuilds,
        },
      };
      phases.push(result);
      await options.report(result);
    };
    const feed = broadcast.feed('main');
    await runPhase('steady', () => {});
    await runPhase('publisher rotation', () => publisher?.rotate());
    await runPhase('both connections dropped', () => {
      publishing.drop();
      watching.drop();
    });
    // The watcher stays connected and sees the root go. It must play on when the publisher is back, not end.
    await runPhase('publisher connection dropped', () => publishing.drop(outageMs), outageMs + phaseMs);
    await runPhase('video muted', () => feed?.replace('video', null));
    // A camera of another size and shape: scaled into the configured size, on the same encoder and track name.
    await runPhase('video switched', () => feed?.replace('video', animatedTrack(320, 240, stop.signal)));
    check();
    return {
      catalogTracks,
      phases,
      state: watcher.state,
      feedState: main.state,
      errors: events.filter((event) => event.type === 'error').length,
      restarts: events.filter((event) => event.type === 'restart').length,
      publisher: broadcast.stats,
      media: feed?.media,
    };
  } finally {
    for (const close of closers.reverse()) {
      try {
        await close();
      } catch {}
    }
    subscriber?.close();
    await publisher?.close();
  }
}
