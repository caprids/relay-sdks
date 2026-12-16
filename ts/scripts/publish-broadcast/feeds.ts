/**
 * Two feeds in one broadcast, run inside one browser page: a camera with a microphone, and a screen share with its
 * audio, published by one `publishBroadcast` and played by one `watchBroadcast` picture-in-picture, the camera inset
 * over the screen. The share starts, stops and starts again while the camera plays on, both sides lose their
 * connections, and the publisher rotates.
 *
 * Sync is measured at the output. Both sources sound a burst at the same moments, at two pitches, and a worklet behind
 * the player times each pitch's onset. How long after capture a burst is heard, against how long after capture a frame
 * is shown, is a feed's audio against its video; the same number across feeds is one feed against the other.
 */
import { canvasRenderer } from '@caprid/moq-media';
import {
  connectSupervisedPublisher,
  connectSupervisedSubscriber,
  type SupervisedPublisher,
  type SupervisedSubscriber,
  webTransport,
} from '@caprid/relay';
import {
  type BroadcastEvent,
  type BroadcastFeed,
  publishBroadcast,
  watchBroadcast,
} from '../../packages/relay-browser/src/index.js';
import { animatedTrack, droppable, median, type ScenarioOptions, sleep } from './scenario.js';

const CAMERA = { width: 320, height: 180, hue: 0, pitchHz: 600 };
// No larger: Playwright has Chromium pass frames through files in /tmp, and on a busy disk drawing one can block the page
// for seconds. The more pixels, the more often.
const SCREEN = { width: 640, height: 360, hue: 240, pitchHz: 2_400 };
/**
 * When burst `n` sounds and for how long, in seconds. The spacing is irregular, so bursts heard whole bursts late do not
 * look on time.
 */
const BURST_LENGTH = 0.1;
const BURST_OFFSETS = [0, 0.25, 0.1, 0.05, 0.3, 0.2, 0.15];
export const burstAt = (n: number) => n * 0.5 + (BURST_OFFSETS[n % BURST_OFFSETS.length] as number);
/** The longest lag told apart: the offsets repeat after 3.5 s. */
const MAX_LAG_MS = 2_500;
/**
 * Bursts start at least 350 ms apart, so lags nearer than this match the same bursts. A lag counts only if every other
 * match fits the onsets worse, by this much per onset.
 */
const SAME_BURSTS_MS = 250;
const CLEAR_BY_MS = 15;

/** One feed's frames in a phase. */
export interface FeedPhase {
  shown: number;
  longestGapMs: number;
  /** Whether its canvas has its own source's size and colour: the feeds are not crossed. */
  rightPicture: boolean;
  /** Median time from capture to showing, and from capture to the speaker, in ms. */
  videoLagMs: number | undefined;
  audioLagMs: number | undefined;
}

/** One phase's result. */
export interface FeedsPhaseResult {
  phase: string;
  /** The published track names the catalog lists at the phase's end. */
  tracks: string[];
  main: FeedPhase | undefined;
  screen: FeedPhase | undefined;
  /** Whether the last screen feed the viewer had is over. */
  screenEnded: boolean;
  /** Differences of the lags: positive when the first named is later. */
  sync: {
    videoToVideoMs: number | undefined;
    audioToAudioMs: number | undefined;
    mainAudioToVideoMs: number | undefined;
    screenAudioToVideoMs: number | undefined;
  };
}

const TAP = `
class Tap extends AudioWorkletProcessor {
  quiet = [0, 0];
  process(inputs) {
    inputs.forEach((input, index) => {
      let at = -1;
      const samples = input[0] ?? [];
      for (let frame = 0; frame < samples.length && at < 0; frame++) if (Math.abs(samples[frame]) > 0.05) at = frame;
      if (at < 0) this.quiet[index] += 128;
      else {
        // An onset is sound after 100 ms without any.
        if (this.quiet[index] > sampleRate / 10) this.port.postMessage({ index, time: currentTime + at / sampleRate });
        this.quiet[index] = 0;
      }
    });
    return true;
  }
}
registerProcessor('onset-tap', Tap);
`;

/** When a context time is heard, or was captured, on `performance.now()`. */
const contextToPage = (context: AudioContext, time: number) => performance.now() + (time - context.currentTime) * 1000;

/** Route everything the player sends to the context's destination through a tap that reports each pitch's onsets. */
async function tapOutput(context: AudioContext, onOnset: (index: number, atMs: number) => void) {
  const url = URL.createObjectURL(new Blob([TAP], { type: 'text/javascript' }));
  await context.audioWorklet.addModule(url);
  URL.revokeObjectURL(url);
  const speaker = context.destination;
  const mix = context.createGain();
  mix.connect(speaker);
  const tap = new AudioWorkletNode(context, 'onset-tap', { numberOfInputs: 2, numberOfOutputs: 1 });
  tap.connect(speaker);
  for (const [index, { pitchHz }] of [CAMERA, SCREEN].entries()) {
    // Twice, so each pitch is gone from the other's band.
    const filters = [0, 1].map(() => new BiquadFilterNode(context, { type: 'bandpass', frequency: pitchHz, Q: 3 }));
    mix
      .connect(filters[0] as BiquadFilterNode)
      .connect(filters[1] as BiquadFilterNode)
      .connect(tap, 0, index);
  }
  tap.port.onmessage = ({ data }: MessageEvent<{ index: number; time: number }>) =>
    onOnset(
      data.index,
      contextToPage(context, data.time) + ((context.outputLatency ?? 0) + context.baseLatency) * 1000,
    );
  Object.defineProperty(context, 'destination', { value: mix });
}

/**
 * How long after their capture bursts were heard, given when they were, both in ms, from the first burst's capture. Which
 * burst an onset is is unknown, so every lag is tried, and the one that puts the onsets nearest to bursts is right.
 * `undefined` when another lag fits about as well, as it can when few bursts were heard.
 */
export function burstLag(onsets: readonly number[]): number | undefined {
  if (onsets.length === 0) return undefined;
  /** How long after the burst nearest to `at - lag` each onset is. */
  const latenesses = (lag: number) =>
    onsets.map((at) => {
      const around = Math.max(0, Math.round((at - lag) / 500));
      const near = [around - 1, around, around + 1].filter((n) => n >= 0).map((n) => at - burstAt(n) * 1000);
      return near.reduce((best, each) => (Math.abs(each - lag) < Math.abs(best - lag) ? each : best));
    });
  const fits: { lag: number; error: number }[] = [];
  for (let lag = 0; lag <= MAX_LAG_MS; lag += 5) {
    fits.push({ lag, error: latenesses(lag).reduce((sum, each) => sum + Math.abs(each - lag), 0) / onsets.length });
  }
  const best = fits.reduce((least, fit) => (fit.error < least.error ? fit : least));
  if (fits.some(({ lag, error }) => Math.abs(lag - best.lag) > SAME_BURSTS_MS && error < best.error + CLEAR_BY_MS)) {
    return undefined;
  }
  return median(latenesses(best.lag));
}

/** A canvas over or under the other, and what it showed. */
function screenOf(style: string, source: { width: number; hue: number }) {
  const canvas = document.createElement('canvas');
  canvas.style.cssText = `position: fixed; ${style}`;
  document.body.append(canvas);
  const draw = canvasRenderer(canvas);
  const shown: { atMs: number; lagMs: number }[] = [];
  return {
    shown,
    render(frame: VideoFrame) {
      draw(frame);
      // The frame's timestamp is its capture time on the broadcast's Unix-epoch timeline.
      shown.push({ atMs: performance.now(), lagMs: Date.now() - frame.timestamp / 1000 });
    },
    rightPicture() {
      const [red = 0, , blue = 0] = canvas.getContext('2d')?.getImageData(2, 2, 1, 1).data ?? [];
      return canvas.width === source.width && (source.hue === CAMERA.hue ? red > blue + 50 : blue > red + 50);
    },
  };
}

/** Run the scenario; resolves with the measurements, rejects on the first failure. */
export async function runFeedsScenario(options: ScenarioOptions) {
  const phaseMs = (options.phaseSeconds ?? 4) * 1000;
  const failures: unknown[] = [];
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

    const captureContext = new AudioContext({ sampleRate: 48_000 });
    await captureContext.resume();
    closers.push(() => captureContext.close());
    const firstBurst = captureContext.currentTime + 0.5;
    const bursts = (pitchHz: number) => {
      const tone = new OscillatorNode(captureContext, { frequency: pitchHz });
      const gate = new GainNode(captureContext, { gain: 0 });
      const out = captureContext.createMediaStreamDestination();
      tone.connect(gate).connect(out);
      for (let n = 0; n < 2 * (9 * (phaseMs / 1000) + 60); n++) {
        const time = firstBurst + burstAt(n);
        gate.gain.setValueAtTime(0.4, time);
        gate.gain.setValueAtTime(0, time + BURST_LENGTH);
      }
      tone.start();
      return out.stream.getAudioTracks()[0] as MediaStreamTrack;
    };
    const camera = animatedTrack(CAMERA.width, CAMERA.height, stop.signal, CAMERA.hue);
    const microphone = bursts(CAMERA.pitchHz);
    const screen = animatedTrack(SCREEN.width, SCREEN.height, stop.signal, SCREEN.hue);
    const screenAudio = bursts(SCREEN.pitchHz);

    publisher = await connectSupervisedPublisher({
      url: options.endpoint,
      namespace: options.namespace,
      getToken,
      reconnect: fast,
      generations: options.generations,
      createTransport: publishing.create,
    });
    const broadcast = publishBroadcast(publisher, {
      video: camera,
      audio: microphone,
      audioContext: captureContext,
      presence: { name: 'scenario' },
      onEvent: (event) => options.report({ publishEvent: event.type, ...event }),
    });
    closers.push(() => broadcast.close());
    void broadcast.closed.then(({ error }) => {
      if (error !== undefined && !stop.signal.aborted) failures.push(error);
    });

    subscriber = await connectSupervisedSubscriber({
      url: options.endpoint,
      getToken,
      reconnect: fast,
      createTransport: watching.create,
    });
    const context = new AudioContext({ sampleRate: 48_000, latencyHint: 'interactive' });
    await context.resume();
    closers.push(() => context.close());
    const heard: { index: number; atMs: number; sinceFirst: number }[] = [];
    await tapOutput(context, (index, atMs) => {
      heard.push({ index, atMs, sinceFirst: atMs - contextToPage(captureContext, firstBurst) });
    });
    // Picture-in-picture: the screen fills the page, and the camera sits in its corner.
    const large = screenOf('inset: 0; width: 100%; height: 100%; object-fit: contain', SCREEN);
    const inset = screenOf('right: 2%; bottom: 2%; width: 20%; z-index: 1', CAMERA);
    const events: BroadcastEvent[] = [];
    let lastScreen: BroadcastFeed | undefined;
    const watcher = watchBroadcast(subscriber, options.namespace, {
      generations: options.generations,
      onEvent(event) {
        events.push(event);
        if (event.type === 'feeds') {
          for (const feed of event.added) {
            if (feed.name === 'screen') lastScreen = feed;
            feed.play({ render: feed.name === 'screen' ? large.render : inset.render, audio: { context } });
          }
        }
        if (event.type === 'error') {
          options.report({ event: event.type, feed: event.feed, kind: event.kind, error: String(event.error) });
          if (event.fatal) failures.push(event.error);
        } else if (event.type === 'restart' || event.type === 'state' || event.type === 'feed-state') {
          options.report({ event });
        }
      },
    });
    closers.push(() => watcher.close());
    const ready = async (what: string, done: () => boolean) => {
      for (const until = performance.now() + 20_000; !done(); await sleep(50)) {
        check();
        if (performance.now() > until) throw new Error(`No ${what} within 20 s; ${JSON.stringify(broadcast.stats)}`);
      }
    };
    await ready('camera', () => inset.shown.length > 0 && heard.some(({ index }) => index === 0));

    const phases: FeedsPhaseResult[] = [];
    const runPhase = async (phase: string, action: () => unknown) => {
      const startedAt = performance.now();
      await action();
      for (const until = startedAt + phaseMs; performance.now() < until; await sleep(100)) check();
      const measure = (view: ReturnType<typeof screenOf>, index: number): FeedPhase | undefined => {
        const inPhase = view.shown.filter(({ atMs }) => atMs >= startedAt);
        if (inPhase.length === 0) return undefined;
        let longestGapMs = 0;
        // A feed added in the phase has no gap before its first frame.
        let previous = view.shown.some(({ atMs }) => atMs < startedAt) ? startedAt : (inPhase[0]?.atMs ?? startedAt);
        for (const atMs of [...inPhase.map((frame) => frame.atMs), performance.now()]) {
          longestGapMs = Math.max(longestGapMs, atMs - previous);
          previous = atMs;
        }
        const onsets = heard.filter((onset) => onset.index === index && onset.atMs >= startedAt);
        return {
          shown: inPhase.length,
          longestGapMs: Math.round(longestGapMs),
          rightPicture: view.rightPicture(),
          videoLagMs: median(inPhase.map(({ lagMs }) => lagMs)),
          audioLagMs: burstLag(onsets.map(({ sinceFirst }) => sinceFirst)),
        };
      };
      const main = measure(inset, 0);
      const shared = measure(large, 1);
      const minus = (a: number | undefined, b: number | undefined) =>
        a === undefined || b === undefined ? undefined : a - b;
      const result: FeedsPhaseResult = {
        phase,
        tracks: broadcast.feeds.flatMap(({ stats }) =>
          [stats.video, stats.audio].flatMap((kind) => (kind?.track ? [kind.track] : [])),
        ),
        main,
        screen: shared,
        screenEnded: lastScreen?.state === 'ended' && watcher.feed('screen') === undefined,
        sync: {
          videoToVideoMs: minus(shared?.videoLagMs, main?.videoLagMs),
          audioToAudioMs: minus(shared?.audioLagMs, main?.audioLagMs),
          mainAudioToVideoMs: minus(main?.audioLagMs, main?.videoLagMs),
          screenAudioToVideoMs: minus(shared?.audioLagMs, shared?.videoLagMs),
        },
      };
      phases.push(result);
      await options.report({
        ...result,
        // What each delay was measured from.
        onsetsMs: [CAMERA, SCREEN].map((_, index) =>
          heard
            .filter((onset) => onset.index === index && onset.atMs >= startedAt)
            .map((onset) => Math.round(onset.sinceFirst)),
        ),
        watching: Object.fromEntries(
          watcher.feeds.map(({ name, stats: { video, audio } }) => [
            name,
            {
              dropped: video?.dropped,
              jitterTargetUs: audio?.jitterTargetUs,
              bufferedUs: audio?.bufferedUs,
              underruns: audio?.underruns,
            },
          ]),
        ),
      });
    };
    const share = () => broadcast.addFeed('screen', { video: screen, audio: screenAudio, audioProfile: 'music' });
    await runPhase('camera alone', () => {});
    await runPhase('screen added', share);
    await runPhase('both playing', () => {});
    await runPhase('both connections dropped', () => {
      publishing.drop();
      watching.drop();
    });
    await runPhase('after the reconnect', () => {});
    await runPhase('publisher rotation', () => publisher?.rotate());
    await runPhase('screen removed', () => broadcast.removeFeed('screen'));
    await runPhase('screen added again', share);
    check();
    return {
      phases,
      state: watcher.state,
      errors: events.filter((event) => event.type === 'error').length,
      restarts: events.filter((event) => event.type === 'restart').length,
      publisher: broadcast.stats,
      media: Object.fromEntries(broadcast.feeds.map(({ name, media }) => [name, media])),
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
