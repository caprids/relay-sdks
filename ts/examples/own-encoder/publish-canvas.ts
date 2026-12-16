/**
 * Bring your own encoder: a canvas through a `VideoEncoder` you configure, onto the Relay with the format helpers of
 * `@caprid/moq-media` and the publishing helpers of `@caprid/relay/media`. `publishBroadcast` in
 * `@caprid/relay-browser` does all of this and more; copy this file when you need a codec, an encoder or a frame source
 * it does not take.
 */
import {
  type BroadcastClock,
  buildMsfCatalog,
  CATALOG_TRACK,
  chunkToLocFrame,
  correctAvcLevel,
  createBroadcastClock,
  type LocFrame,
  locTrackProperties,
  VIDEO_TRACK,
  type VideoTrackInfo,
  videoTrackFromDecoderConfig,
} from '@caprid/moq-media';
import type { RelayPublisher, RelayTrackWriter, SupervisedPublisher } from '@caprid/relay';
import { createCatalogService, createFrameWriter, mediaTrackProperties } from '@caprid/relay/media';

/** The longest stretch between keyframes; the frame writer asks for one sooner when it needs it. */
const KEYFRAME_INTERVAL_US = 2_000_000;
const FRAMERATE = 30;

/** Options for {@link publishCanvas}. */
export interface PublishCanvasOptions {
  /** Aborting stops publishing. */
  signal: AbortSignal;
  /** The broadcast clock frames are stamped from. Share it with every other track of the broadcast. */
  clock?: BroadcastClock;
}

/**
 * Publish `canvas` as H.264 until `signal` aborts, then reject with its reason. Keep the canvas's size fixed meanwhile.
 * Takes a plain or a supervised publisher, and never closes it. On a supervised one the encoder keeps running through a
 * reconnect, and the writer asks for a keyframe on the new connection. An encoder error, a changed decoder
 * configuration and a track that ends are fatal here; `publishBroadcast` recovers from the first two.
 */
export async function publishCanvas(
  canvas: HTMLCanvasElement | OffscreenCanvas,
  publisher: Pick<RelayPublisher | SupervisedPublisher, 'registerTrack' | 'closed'>,
  options: PublishCanvasOptions,
): Promise<void> {
  const clock = options.clock ?? createBroadcastClock();
  const lifetime = new AbortController();
  const signal = AbortSignal.any([options.signal, lifetime.signal]);
  const fail = (error: unknown) => lifetime.abort(error);

  // 1. Configure the encoder. The `avc` format puts the decoder's avcC in the metadata, where the catalog needs it.
  const config = {
    codec: 'avc1.42001f',
    width: canvas.width,
    height: canvas.height,
    bitrate: 1_500_000,
    framerate: FRAMERATE,
    latencyMode: 'realtime',
    avc: { format: 'avc' },
  } as const satisfies VideoEncoderConfig;
  signal.throwIfAborted();
  const { supported } = await VideoEncoder.isConfigSupported(config);
  signal.throwIfAborted();
  if (!supported) throw new Error(`This browser cannot encode ${config.codec} at ${config.width}x${config.height}`);

  // 2. Register the tracks. The video track's delivery timeouts follow the keyframe interval.
  const catalogTrack = publisher.registerTrack({ track: CATALOG_TRACK, trackProperties: locTrackProperties() });
  let videoTrack: RelayTrackWriter;
  try {
    videoTrack = publisher.registerTrack({
      track: VIDEO_TRACK,
      trackProperties: [
        ...locTrackProperties(),
        ...mediaTrackProperties('video', { keyframeIntervalUs: KEYFRAME_INTERVAL_US }),
      ],
    });
  } catch (error) {
    catalogTrack.close(); // the name may be taken: leave no half of a broadcast behind
    throw error;
  }
  void publisher.closed.then(({ error }) => fail(error ?? new Error('The publisher closed')));

  // 3. The frame writer opens a group at each keyframe. It bounds its backlog. `keyframeNeeded` is true from the start,
  // after it drops a group and after each new relay subscription, until a keyframe is written.
  const writer = createFrameWriter<LocFrame>(videoTrack);
  // The keyframe the encoder still holds. The writer needs one until it comes out, so asking at every frame meanwhile
  // would send several a frame apart, and players size their buffers from the time between keyframes.
  let pendingKeyframeUs: number | undefined;

  // 4. Each chunk becomes a LOC frame. The first one brings the decoder configuration, and with it the catalog.
  let video: (VideoTrackInfo & { codec: string; initData: Uint8Array }) | undefined;
  const onDecoderConfig = (decoderConfig: VideoDecoderConfig) => {
    const track = videoTrackFromDecoderConfig(decoderConfig);
    if (!track.initData) throw new Error('The encoder gave no avcC: configure it with avc: { format: "avc" }');
    const size = { width: canvas.width, height: canvas.height, framerate: FRAMERATE };
    // Some encoders write an H.264 level that does not exist, which decoders refuse. buildMsfCatalog corrects it in the
    // catalog; correct it here too, for the copy each keyframe carries.
    const next = { ...track, ...size, bitrate: config.bitrate, initData: correctAvcLevel(track.initData, size) };
    if (!video) {
      video = next;
      // Built for the namespace each relay subscription arrives on: under a supervised publisher, its generation.
      const catalog = createCatalogService(catalogTrack, (namespace) => buildMsfCatalog({ namespace, video: next }));
      catalog.serve({ signal }).catch((error) => signal.aborted || fail(error));
    } else if (next.codec !== video.codec || String(next.initData) !== String(video.initData)) {
      // Viewers decode with the catalog's configuration, so a new one needs a new track (spec, "Track replacement").
      throw new Error('The decoder configuration changed: publish it on a new track');
    }
  };
  const encoder = new VideoEncoder({
    error: fail,
    output(chunk, metadata) {
      if (signal.aborted) return;
      if (pendingKeyframeUs !== undefined && chunk.timestamp >= pendingKeyframeUs) pendingKeyframeUs = undefined;
      try {
        if (metadata?.decoderConfig) onDecoderConfig(metadata.decoderConfig);
        if (!video) throw new Error('The first chunk came without a decoder configuration');
        // Not awaited: the writer keeps the order. It reports a lost frame in the outcome, and only `ended` is fatal.
        writer.write(chunkToLocFrame(chunk, { videoConfig: video.initData })).then((outcome) => {
          if (outcome.kind === 'ended') fail(outcome.error ?? new Error('The video track ended'));
        }, fail);
      } catch (error) {
        fail(error);
      }
    },
  });

  // 5. Capture. Viewers subscribe to the video only after they read the catalog, and the catalog needs the encoder's
  // first output: encode until there is one, and after that only while somebody watches and the writer keeps up.
  let lastKeyframeUs = Number.NEGATIVE_INFINITY;
  const capture = () => {
    if ((video && !videoTrack.hasDemand) || encoder.encodeQueueSize >= 2 || writer.backlog > 0) return;
    const timestamp = clock.now();
    const needed = writer.keyframeNeeded && pendingKeyframeUs === undefined;
    const keyFrame = needed || timestamp - lastKeyframeUs >= KEYFRAME_INTERVAL_US;
    if (keyFrame) {
      pendingKeyframeUs = timestamp;
      lastKeyframeUs = timestamp;
    }
    const frame = new VideoFrame(canvas, { timestamp });
    encoder.encode(frame, { keyFrame });
    frame.close();
  };
  let timer: ReturnType<typeof setInterval> | undefined;
  try {
    encoder.configure(config);
    capture();
    timer = setInterval(() => {
      try {
        if (catalogTrack.closed || videoTrack.closed) throw new Error('A track ended');
        capture();
      } catch (error) {
        fail(error);
      }
    }, 1000 / FRAMERATE);
    await new Promise((_, reject) => {
      if (signal.aborted) reject(signal.reason);
      signal.addEventListener('abort', () => reject(signal.reason), { once: true });
    });
  } finally {
    clearInterval(timer);
    lifetime.abort(new Error('Publishing finished'));
    if (encoder.state !== 'closed') encoder.close();
    // The tracks first: closing one ends a write the transport is still holding, which the writer waits for.
    for (const track of [catalogTrack, videoTrack]) track.close();
    await writer.close();
  }
}
