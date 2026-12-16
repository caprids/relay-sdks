/**
 * The watchBroadcast scenario, run inside one browser page. A hand-wired WebCodecs publisher sends a two-rendition
 * broadcast (640x360 and 320x180 H.264 in one alternate group) with Opus audio, and `watchBroadcast` plays it with the
 * `{ render, audio }` shorthand, switching to the small rendition and back. Every phase must keep frames coming at the
 * rendition's size, with audio decoded on the same clock and no fatal error.
 */
import {
  buildMsfCatalog,
  CATALOG_TRACK,
  canvasRenderer,
  chunkToLocFrame,
  createBroadcastClock,
  type LocFrame,
  locTrackProperties,
  type MediaTrackInfo,
  videoTrackFromDecoderConfig,
} from '@caprid/moq-media';
import {
  connectRelayPublisher,
  connectSupervisedSubscriber,
  type RelayPublisher,
  type RelayTransportFactory,
  type SupervisedSubscriber,
} from '@caprid/relay';
import { createCatalogService, createFrameWriter, type FrameWriter, mediaTrackProperties } from '@caprid/relay/media';
// The package's sources, which the module server transpiles, as the other browser tests load the examples.
import { type BroadcastEvent, watchBroadcast } from '../../packages/relay-browser/src/index.js';
import { createKeyframeSchedule } from '../../packages/relay-browser/src/keyframe-schedule.js';

/** Options for {@link runWatchBroadcastScenario}. */
export interface ScenarioOptions {
  endpoint: string;
  token: string | undefined;
  /** Connect through the in-memory relay hub instead of the Relay at `endpoint`. */
  hub?: { publisher: RelayTransportFactory; subscriber: RelayTransportFactory } | undefined;
  namespace: string[];
  /** Seconds per phase. Default 4. */
  phaseSeconds?: number;
  /** Progress lines for the launcher. */
  report(value: object): unknown;
}

/** One phase's result. */
export interface PhaseResult {
  phase: string;
  /** The rendition the phase selected, and the one delivering at its end. */
  selected: string;
  active: string | undefined;
  /** Frames shown in the phase, and how many of those after the switch had the selected rendition's width. */
  shown: number;
  shownAtSize: number;
  /** Milliseconds from the phase's `select` to the first frame of the selected size. */
  switchMs: number | undefined;
  /** The longest pause between two shown frames after the switch, in ms. */
  longestGapMs: number;
  /** Audio frames decoded in the phase, and the input's underruns. */
  audioDecoded: number;
  underruns: number;
  /** How far the feed's position moved during the phase, in ms. */
  positionMs: number;
}

const KEYFRAME_INTERVAL_US = 1_000_000;
const RENDITIONS = [
  { name: 'video-360p', width: 640, height: 360, bitrate: 800_000 },
  { name: 'video-180p', width: 320, height: 180, bitrate: 250_000 },
] as const;
const FLUSH_EACH_FRAME = navigator.userAgent.includes('Firefox');
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/** Publish a moving pattern as two renditions and a tone as Opus, on one broadcast clock. Returns its stop. */
async function publishBroadcast(publisher: RelayPublisher, namespace: string[], fail: (error: unknown) => void) {
  const clock = createBroadcastClock();
  const controller = new AbortController();
  const { signal } = controller;
  const source = new OffscreenCanvas(640, 360);
  const draw = source.getContext('2d') as OffscreenCanvasRenderingContext2D;
  const register = (track: string, kind?: 'video' | 'audio') =>
    publisher.registerTrack({
      track,
      trackProperties: [
        ...locTrackProperties(),
        ...(kind === 'video' ? mediaTrackProperties('video', { keyframeIntervalUs: KEYFRAME_INTERVAL_US }) : []),
        ...(kind === 'audio' ? mediaTrackProperties('audio') : []),
      ],
    });
  const catalogTrack = register(CATALOG_TRACK);
  const tracks: MediaTrackInfo[] = [];
  const audioConfig = { codec: 'opus', sampleRate: 48_000, numberOfChannels: 1, bitrate: 32_000 };

  // Video: one encoder per rendition, each fed from its own canvas, each forcing a keyframe when its writer needs one.
  const videos = RENDITIONS.map((rendition) => {
    const canvas = new OffscreenCanvas(rendition.width, rendition.height);
    const track = register(rendition.name, 'video');
    const writer: FrameWriter<LocFrame> = createFrameWriter<LocFrame>(track);
    const state = {
      ...rendition,
      canvas,
      track,
      writer,
      keyframes: createKeyframeSchedule(KEYFRAME_INTERVAL_US),
      initData: undefined as Uint8Array | undefined,
      encoder: undefined as unknown as VideoEncoder,
    };
    state.encoder = new VideoEncoder({
      error: fail,
      output(chunk, metadata) {
        if (metadata?.decoderConfig && !state.initData) {
          const info = videoTrackFromDecoderConfig(metadata.decoderConfig);
          state.initData = info.initData;
          tracks.push({
            role: 'video',
            ...info,
            name: rendition.name,
            width: rendition.width,
            height: rendition.height,
            framerate: 30,
            bitrate: rendition.bitrate,
            altGroup: 1,
          });
          serveCatalog();
        }
        if (!state.initData) return;
        // Firefox makes a keyframe after each flush: only the ones asked for open a group.
        const key = state.keyframes.output(chunk, writer.keyframeNeeded);
        writer.write({ ...chunkToLocFrame(chunk, { videoConfig: state.initData }), key }).catch(fail);
      },
    });
    state.encoder.configure({
      codec: 'avc1.42001f',
      width: rendition.width,
      height: rendition.height,
      bitrate: rendition.bitrate,
      framerate: 30,
      latencyMode: 'realtime',
      avc: { format: 'avc' },
    });
    return state;
  });

  // Audio: a 440 Hz tone, 20 ms at a time, encoded as mono Opus, one group per frame.
  const audioWriter = createFrameWriter<LocFrame>(register('audio', 'audio'), { grouping: 'frame' });
  // Each 20 ms input comes out as one packet. Firefox 155 stamps every packet with the first input's timestamp, so
  // the packets are stamped here, in order, from the inputs'.
  const audioTimestamps: number[] = [];
  const audioEncoder = new AudioEncoder({
    error: fail,
    output(chunk) {
      const timestampOffsetUs = (audioTimestamps.shift() ?? chunk.timestamp) - chunk.timestamp;
      audioWriter.write(chunkToLocFrame(chunk, { timestampOffsetUs })).catch(fail);
    },
  });
  audioEncoder.configure(audioConfig);
  tracks.push({ role: 'audio', name: 'audio', channelConfig: '1', bitrate: audioConfig.bitrate });

  let catalogServed = false;
  function serveCatalog() {
    if (catalogServed || tracks.filter((track) => track.role === 'video').length < RENDITIONS.length) return;
    catalogServed = true;
    // Renditions in size order, then the audio, all in one render group.
    const ordered = [
      ...RENDITIONS.map((rendition) => tracks.find((track) => track.name === rendition.name) as MediaTrackInfo),
      ...tracks.filter((track) => track.role === 'audio'),
    ];
    createCatalogService(catalogTrack, buildMsfCatalog({ namespace, media: ordered }))
      .serve({ signal })
      .catch((error) => signal.aborted || fail(error));
  }

  let frame = 0;
  const videoLoop = (async () => {
    while (!signal.aborted) {
      frame++;
      draw.fillStyle = `hsl(${(frame * 6) % 360} 70% 50%)`;
      draw.fillRect(0, 0, 640, 360);
      draw.fillStyle = 'white';
      draw.fillRect((frame * 8) % 640, 150, 60, 60);
      const timestamp = clock.now();
      for (const video of videos) {
        // Before the catalog every rendition encodes, to learn its avcC; after, only those with demand.
        if (catalogServed && !video.track.hasDemand) continue;
        if (video.encoder.encodeQueueSize > 1 || video.writer.backlog > 0) continue;
        const context = video.canvas.getContext('2d') as OffscreenCanvasRenderingContext2D;
        context.drawImage(source, 0, 0, video.width, video.height);
        const keyFrame = video.keyframes.request(timestamp, video.writer.keyframeNeeded);
        const picture = new VideoFrame(video.canvas, { timestamp });
        try {
          video.encoder.encode(picture, { keyFrame });
        } finally {
          picture.close();
        }
        // Firefox's H.264 encoder holds its output back until a flush, even in realtime mode, which would put the
        // video seconds behind the audio: flush each frame out.
        if (FLUSH_EACH_FRAME) video.encoder.flush().catch(fail);
      }
      await sleep(1000 / 30);
    }
  })();
  const audioLoop = (async () => {
    const samples = 960;
    let sent = 0;
    const startUs = clock.now();
    while (!signal.aborted) {
      // Encode every 20 ms frame that is due, stamped on the broadcast clock's timeline.
      while (startUs + sent * 20_000 <= clock.now()) {
        const data = new Float32Array(samples);
        for (let index = 0; index < samples; index++) {
          data[index] = 0.2 * Math.sin((2 * Math.PI * 440 * (sent * samples + index)) / 48_000);
        }
        audioTimestamps.push(startUs + sent * 20_000);
        const audio = new AudioData({
          format: 'f32',
          sampleRate: 48_000,
          numberOfFrames: samples,
          numberOfChannels: 1,
          timestamp: startUs + sent * 20_000,
          data,
        });
        try {
          audioEncoder.encode(audio);
        } finally {
          audio.close();
        }
        sent++;
      }
      await sleep(10);
    }
  })();

  return async () => {
    controller.abort();
    await Promise.allSettled([videoLoop, audioLoop]);
    for (const video of videos) if (video.encoder.state !== 'closed') video.encoder.close();
    if (audioEncoder.state !== 'closed') audioEncoder.close();
    await Promise.allSettled([...videos.map((video) => video.writer.close()), audioWriter.close()]);
  };
}

/** Run the scenario; resolves with the measurements, rejects on the first failure. */
export async function runWatchBroadcastScenario(options: ScenarioOptions) {
  const phaseMs = (options.phaseSeconds ?? 4) * 1000;
  const failures: unknown[] = [];
  const fail = (error: unknown) => failures.push(error);
  const check = () => {
    if (failures.length > 0) throw failures[0];
  };
  const closers: (() => unknown)[] = [];
  let subscriber: SupervisedSubscriber | undefined;
  try {
    const getToken = () => options.token;
    const { hub } = options;
    const publisher = await connectRelayPublisher({
      url: options.endpoint,
      namespace: options.namespace,
      getToken,
      ...(hub ? { createTransport: hub.publisher } : {}),
    });
    closers.push(() => publisher.close());
    const stopPublishing = await publishBroadcast(publisher, options.namespace, fail);
    closers.push(stopPublishing);
    await publisher.announced;
    await options.report({ phase: 'publishing' });

    subscriber = await connectSupervisedSubscriber({
      url: options.endpoint,
      getToken,
      ...(hub ? { createTransport: hub.subscriber } : {}),
    });
    const context = new AudioContext({ sampleRate: 48_000, latencyHint: 'interactive' });
    await context.resume();
    closers.push(() => context.close());
    const canvas = document.createElement('canvas');
    document.body.append(canvas);
    const events: BroadcastEvent[] = [];
    const shown: { atMs: number; width: number }[] = [];
    const draw = canvasRenderer(canvas);
    const watcher = watchBroadcast(subscriber, options.namespace, {
      generations: false,
      render(frame) {
        draw(frame);
        shown.push({ atMs: performance.now(), width: frame.displayWidth });
      },
      audio: { context },
      onEvent(event) {
        events.push(event);
        if (event.type === 'error') {
          options.report({ event: event.type, kind: event.kind, fatal: event.fatal, error: String(event.error) });
          if (event.fatal) fail(event.error);
        } else if (event.type !== 'feeds') options.report({ event });
      },
    });
    closers.push(() => watcher.close());

    const deadline = performance.now() + 20_000;
    while (!watcher.feed('main')?.stats.firstFrameUs) {
      check();
      if (performance.now() > deadline) {
        const stats = watcher.feed('main')?.stats;
        throw new Error(
          `No frame within 20 s; the watcher is ${watcher.state}: ${JSON.stringify({ video: stats?.video, audio: stats?.audio })}`,
        );
      }
      await sleep(50);
    }
    const main = watcher.feed('main');
    if (!main) throw new Error('No main feed');
    const renditions = main.renditions.map(({ name, width, height }) => ({ name, width, height }));
    await options.report({
      phase: 'watching',
      renditions,
      contextState: context.state,
      waitingForGesture: main.waitingForGesture,
      audioJoin: main.stats.audioJoin,
    });

    const phases: PhaseResult[] = [];
    const runPhase = async (phase: string, rendition: (typeof RENDITIONS)[number]) => {
      const from = shown.length;
      const audioFrom = main.stats.audio?.decoded ?? 0;
      const underrunsFrom = main.stats.audio?.underruns ?? 0;
      const positionFrom = main.positionUs ?? 0;
      const selectedAt = performance.now();
      main.select(rendition.name);
      for (const until = selectedAt + phaseMs; performance.now() < until; ) {
        check();
        await sleep(100);
      }
      const inPhase = shown.slice(from);
      const firstAtSize = inPhase.findIndex(({ width }) => width === rendition.width);
      const after = firstAtSize === -1 ? [] : inPhase.slice(firstAtSize);
      let longestGapMs = 0;
      for (let index = 1; index < after.length; index++) {
        longestGapMs = Math.max(longestGapMs, (after[index]?.atMs ?? 0) - (after[index - 1]?.atMs ?? 0));
      }
      longestGapMs = Math.max(longestGapMs, after.length > 0 ? performance.now() - (after.at(-1)?.atMs ?? 0) : phaseMs);
      const result: PhaseResult = {
        phase,
        selected: rendition.name,
        active: main.active,
        shown: inPhase.length,
        shownAtSize: after.filter(({ width }) => width === rendition.width).length,
        switchMs: firstAtSize === -1 ? undefined : Math.round((inPhase[firstAtSize]?.atMs ?? 0) - selectedAt),
        longestGapMs: Math.round(longestGapMs),
        audioDecoded: (main.stats.audio?.decoded ?? 0) - audioFrom,
        underruns: (main.stats.audio?.underruns ?? 0) - underrunsFrom,
        positionMs: Math.round(((main.positionUs ?? 0) - positionFrom) / 1000),
      };
      phases.push(result);
      await options.report(result);
    };
    await runPhase('large', RENDITIONS[0]);
    await runPhase('small', RENDITIONS[1]);
    await runPhase('large again', RENDITIONS[0]);
    check();
    return {
      renditions,
      phases,
      state: watcher.state,
      feedState: main.state,
      errors: events.filter((event) => event.type === 'error').length,
      stalls: main.stats.stalls,
    };
  } finally {
    for (const close of closers.reverse()) {
      try {
        await close();
      } catch {}
    }
    subscriber?.close();
  }
}
