/**
 * What the browser tests of the players publish: a canvas, and a microphone the test captured itself. It encodes with
 * `@caprid/relay-browser`'s own encoders, and is put together by hand because the tests need what `publishBroadcast`
 * keeps inside: the capture (to tap its blocks and move it to another context), an `OffscreenCanvas` read at the moment
 * of capture, and data tracks in the catalog.
 */
import {
  AUDIO_TRACK,
  buildMsfCatalog,
  CATALOG_TRACK,
  chunkToLocFrame,
  type DataTrackInfo,
  type LocFrame,
  locTrackProperties,
  type MediaTrackInfo,
  VIDEO_TRACK,
  videoTrackFromDecoderConfig,
} from '@caprid/moq-media';
import type { RelayPublisher } from '@caprid/relay';
import { createCatalogService, createFrameWriter, type FrameOutcome, mediaTrackProperties } from '@caprid/relay/media';
import type { MicrophoneCapture } from '../../packages/relay-browser/src/capture-audio.js';
import {
  createAudioEncoding,
  supportedOpusConfig,
  voiceEncoderConfig,
} from '../../packages/relay-browser/src/encode-audio.js';
import { createVideoEncoding, resolveVideoEncoding } from '../../packages/relay-browser/src/encode-video.js';
import { createKeyframeSchedule } from '../../packages/relay-browser/src/keyframe-schedule.js';

const KEYFRAME_INTERVAL_MS = 1_000;

/** Options for {@link publishCanvas}. */
export interface PublishCanvasOptions {
  signal: AbortSignal;
  /** The microphone to publish on the canvas's timeline. Its `onblock` is set once the encoders run. */
  microphone: MicrophoneCapture;
  /** Data tracks to list in the catalog; the test registers and writes them. */
  data?: readonly DataTrackInfo[];
}

/** Publish until the signal aborts; rejects with its reason, or the first failure. */
export async function publishCanvas(
  canvas: HTMLCanvasElement | OffscreenCanvas,
  publisher: RelayPublisher,
  { signal: stopped, microphone, data }: PublishCanvasOptions,
): Promise<void> {
  const lifetime = new AbortController();
  const signal = AbortSignal.any([stopped, lifetime.signal]);
  const fail = (error: unknown) => lifetime.abort(error);
  const check = (outcome: FrameOutcome) => {
    if (outcome.kind === 'ended') fail(outcome.error ?? new Error('A track ended'));
  };
  const { clock } = microphone;
  const encoding = resolveVideoEncoding(
    { width: canvas.width, height: canvas.height, keyframeIntervalMs: KEYFRAME_INTERVAL_MS },
    {},
  );
  const opus = await supportedOpusConfig(voiceEncoderConfig, microphone.context.sampleRate);
  signal.throwIfAborted();
  const register = (track: string, properties: ReturnType<typeof mediaTrackProperties> = []) =>
    publisher.registerTrack({ track, trackProperties: [...locTrackProperties(), ...properties] });
  const catalogTrack = register(CATALOG_TRACK);
  const videoTrack = register(
    VIDEO_TRACK,
    mediaTrackProperties('video', { keyframeIntervalUs: KEYFRAME_INTERVAL_MS * 1000 }),
  );
  const audioTrack = register(AUDIO_TRACK, mediaTrackProperties('audio'));
  const videoWriter = createFrameWriter<LocFrame>(videoTrack);
  const audioWriter = createFrameWriter<LocFrame>(audioTrack, { grouping: 'duration' });

  const keyframes = createKeyframeSchedule(KEYFRAME_INTERVAL_MS * 1000);
  let initData: Uint8Array | undefined;
  const video = createVideoEncoding({
    encoding,
    onError: fail,
    onChunk({ chunk, config }) {
      if (signal.aborted) return;
      if (!initData) {
        const { width, height, framerate, bitrate } = encoding;
        const track = { ...videoTrackFromDecoderConfig(config), width, height, framerate, bitrate };
        initData = track.initData as Uint8Array;
        const media: MediaTrackInfo[] = [
          { role: 'video', ...track },
          { role: 'audio', codec: 'opus', samplerate: 48_000, channelConfig: '1' },
        ];
        const catalog = createCatalogService(catalogTrack, (namespace) =>
          buildMsfCatalog({ namespace, media, ...(data ? { data } : {}) }),
        );
        catalog.serve({ signal }).catch((error) => signal.aborted || fail(error));
      }
      const key = keyframes.output(chunk, videoWriter.keyframeNeeded);
      videoWriter.write({ ...chunkToLocFrame(chunk, { videoConfig: initData }), key }).then(check, fail);
    },
  });
  const audio = createAudioEncoding({
    config: opus,
    onError: fail,
    onFrame: (frame) => {
      if (!signal.aborted && audioTrack.hasDemand) audioWriter.write(frame).then(check, fail);
    },
  });
  microphone.onblock = audio.encode;
  const capture = () => {
    if ((initData && !videoTrack.hasDemand) || !video.ready || videoWriter.backlog > 0) return;
    const timestamp = clock.now();
    const keyFrame = keyframes.request(timestamp, videoWriter.keyframeNeeded);
    const frame = new VideoFrame(canvas, { timestamp });
    video.encode(frame, keyFrame);
    frame.close();
  };
  const timer = setInterval(capture, 1000 / encoding.framerate);
  try {
    await new Promise((_, reject) => {
      if (signal.aborted) reject(signal.reason);
      signal.addEventListener('abort', () => reject(signal.reason), { once: true });
    });
  } finally {
    clearInterval(timer);
    microphone.onblock = undefined;
    video.close();
    audio.close();
    for (const track of [catalogTrack, videoTrack, audioTrack]) track.close();
  }
}
