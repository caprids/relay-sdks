/**
 * H.264 encoding of captured video (spec/media-layer.md, "Browser broadcasts" → "Defaults"): the default configuration
 * from a size and rate, and an encoder wrapper that hands each chunk on with the avcC it decodes with.
 */
import { avcCodecString, correctAvcLevel } from '@caprid/moq-media';

/** The highest frame rate the package encodes at by default. */
export const MAX_FRAMERATE = 30;

/** The default video bitrate, in bits per second: `40 × (width × height)^0.75 × framerate / 30`. */
export function defaultVideoBitrate(width: number, height: number, framerate: number): number {
  return Math.round(40 * (width * height) ** 0.75 * (framerate / 30));
}

/** An avcC header with no parameter sets and an undefined level, which `correctAvcLevel` fills in. */
const CONSTRAINED_BASELINE = [0x42, 0xe0] as const;

/**
 * The codec string for H.264 Constrained Baseline at the lowest level whose frame size and macroblock rate fit
 * `width`×`height` at `framerate`, as `correctAvcLevel` picks it.
 */
export function constrainedBaselineCodec(width: number, height: number, framerate: number): string {
  const header = Uint8Array.of(1, ...CONSTRAINED_BASELINE, 0, 0xff, 0xe0);
  return avcCodecString(correctAvcLevel(header, { width, height, framerate }));
}

/** What a feed's video encodes at. Every field has a default. */
export interface VideoEncoding {
  /** Coded width in pixels, rounded down to even. Default: the track's width. */
  width?: number;
  /** Coded height in pixels, rounded down to even. Default: the track's height. */
  height?: number;
  /** Frames per second. Default: the track's frame rate, at most 30. */
  framerate?: number;
  /** Bits per second. Default `40 × (width × height)^0.75 × framerate / 30`. */
  bitrate?: number;
  /** The longest stretch between keyframes, in milliseconds. Default 2000. */
  keyframeIntervalMs?: number;
  /** A WebCodecs codec string. Default: H.264 Constrained Baseline at the level the size and rate need. */
  codec?: string;
}

/** A resolved {@link VideoEncoding}. */
export interface ResolvedVideoEncoding extends Required<VideoEncoding> {}

const even = (value: number) => Math.max(2, Math.floor(value / 2) * 2);

/** Fill in a feed's video encoding from the overrides and the track's settings. */
export function resolveVideoEncoding(
  encoding: VideoEncoding,
  settings: Pick<MediaTrackSettings, 'width' | 'height' | 'frameRate'>,
): ResolvedVideoEncoding {
  const width = even(encoding.width ?? settings.width ?? 640);
  const height = even(encoding.height ?? settings.height ?? 480);
  const framerate = encoding.framerate ?? Math.min(MAX_FRAMERATE, settings.frameRate || MAX_FRAMERATE);
  if (!(framerate > 0 && Number.isFinite(framerate))) throw new RangeError('framerate must be positive');
  const keyframeIntervalMs = encoding.keyframeIntervalMs ?? 2_000;
  if (!(keyframeIntervalMs > 0)) throw new RangeError('keyframeIntervalMs must be positive');
  return {
    width,
    height,
    framerate,
    bitrate: encoding.bitrate ?? defaultVideoBitrate(width, height, framerate),
    keyframeIntervalMs,
    codec: encoding.codec ?? constrainedBaselineCodec(width, height, framerate),
  };
}

/** The WebCodecs configuration for a resolved encoding: realtime, avcC-framed. */
export function videoEncoderConfig(encoding: ResolvedVideoEncoding): VideoEncoderConfig {
  return {
    codec: encoding.codec,
    width: encoding.width,
    height: encoding.height,
    bitrate: encoding.bitrate,
    framerate: encoding.framerate,
    latencyMode: 'realtime',
    avc: { format: 'avc' },
  };
}

/** An encoded chunk and the decoder configuration it decodes with, its avcC level corrected. */
export interface EncodedVideo {
  chunk: EncodedVideoChunk;
  config: VideoDecoderConfig;
}

/** Options for {@link createVideoEncoding}. */
export interface VideoEncodingOptions {
  encoding: ResolvedVideoEncoding;
  onChunk(encoded: EncodedVideo): void;
  /** The encoder failed. The encoding is dead: build another. */
  onError(error: unknown): void;
}

/** One video encoder. */
export interface VideoEncoderHandle {
  /** Encode one frame; the caller keeps ownership of it. */
  encode(frame: VideoFrame, keyFrame: boolean): void;
  /** Whether the encoder can take a frame now: nothing queued beyond one, and no flush in progress. */
  readonly ready: boolean;
  /** Whether it flushes after every frame, as it came to when the encoder held its output back. */
  readonly flushing: boolean;
  /** Frames handed to the encoder, and chunks out of it. */
  readonly inputs: number;
  readonly outputs: number;
  close(): void;
}

/**
 * Frames in, no chunk out, and nothing queued: the encoder holds its output until a flush, as Firefox's H.264 encoder
 * does even in realtime mode. From then on every frame is flushed out.
 */
const HELD_FRAMES = 3;

/** A WebCodecs `VideoEncoder` that knows the avcC it encodes with and flushes when the browser holds output back. */
export function createVideoEncoding(options: VideoEncodingOptions): VideoEncoderHandle {
  const { encoding } = options;
  let config: VideoDecoderConfig | undefined;
  let inputs = 0;
  let outputs = 0;
  let flushEachFrame = false;
  let flushing = false;
  let failed = false;
  const fail = (error: unknown) => {
    if (failed) return;
    failed = true;
    if (encoder.state !== 'closed') encoder.close();
    options.onError(error);
  };
  const encoder = new VideoEncoder({
    error: fail,
    output(chunk, metadata) {
      if (failed) return;
      try {
        const decoderConfig = metadata?.decoderConfig;
        if (decoderConfig) config = correctedConfig(decoderConfig, encoding);
        if (!config) throw new Error('The video encoder gave no decoder configuration with its first chunk');
        outputs++;
        options.onChunk({ chunk, config });
      } catch (error) {
        fail(error);
      }
    },
  });
  encoder.configure(videoEncoderConfig(encoding));
  return {
    encode(frame, keyFrame) {
      if (failed || encoder.state === 'closed') return;
      try {
        encoder.encode(frame, { keyFrame });
        inputs++;
        if (!flushEachFrame && outputs === 0 && inputs >= HELD_FRAMES && encoder.encodeQueueSize === 0) {
          flushEachFrame = true;
        }
        if (flushEachFrame) {
          flushing = true;
          encoder.flush().then(
            () => {
              flushing = false;
            },
            (error: unknown) => {
              flushing = false;
              // A flush cut short by close() is no failure.
              if (encoder.state !== 'closed') fail(error);
            },
          );
        }
      } catch (error) {
        fail(error);
      }
    },
    get ready() {
      return !failed && !flushing && encoder.state === 'configured' && encoder.encodeQueueSize < 2;
    },
    get flushing() {
      return flushEachFrame;
    },
    get inputs() {
      return inputs;
    },
    get outputs() {
      return outputs;
    },
    close() {
      failed = true;
      if (encoder.state !== 'closed') encoder.close();
    },
  };
}

/** The decoder configuration with its avcC's level corrected for the encoding's size and rate. */
function correctedConfig(decoderConfig: VideoDecoderConfig, encoding: ResolvedVideoEncoding): VideoDecoderConfig {
  const { description } = decoderConfig;
  if (!description || !decoderConfig.codec.startsWith('avc1.')) return decoderConfig;
  const bytes = ArrayBuffer.isView(description)
    ? new Uint8Array(description.buffer, description.byteOffset, description.byteLength).slice()
    : new Uint8Array(description).slice();
  const corrected = correctAvcLevel(bytes, {
    width: decoderConfig.codedWidth ?? encoding.width,
    height: decoderConfig.codedHeight ?? encoding.height,
    framerate: encoding.framerate,
  });
  return { ...decoderConfig, codec: avcCodecString(corrected), description: corrected };
}
