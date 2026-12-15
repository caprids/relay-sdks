/**
 * Opus encoding of captured microphone blocks (spec/media-layer.md, "Browser broadcasts" → "Defaults"): the voice and
 * music encoder configurations, and the encoder loop that stamps each packet on the broadcast timeline.
 */
import { chunkToLocFrame, type LocFrame } from '@caprid/moq-media';
import type { MicrophoneBlock } from './capture-audio.js';

/** Which Opus settings a feed's audio gets: `voice` for a microphone, `music` for tab or system audio. */
export type AudioProfile = 'voice' | 'music';

/** One Opus frame: every capture block is one encoder input of this length. */
export const OPUS_FRAME_US = 20_000;

/**
 * The voice encoder configuration the package uses for a microphone: Opus `voip` in 20 ms frames, DTX on, in-band FEC
 * off (WebCodecs' `AudioDecoder` cannot recover it), 32 kbps mono at 48 kHz.
 */
export const voiceEncoderConfig: AudioEncoderConfig = Object.freeze({
  codec: 'opus',
  sampleRate: 48_000,
  numberOfChannels: 1,
  bitrate: 32_000,
  opus: Object.freeze({
    application: 'voip',
    frameDuration: OPUS_FRAME_US,
    usedtx: true,
    useinbandfec: false,
  }),
}) as AudioEncoderConfig;

/** The music encoder configuration: Opus `audio` in 20 ms frames, DTX off, 96 kbps, with `channels` channels. */
export function musicEncoderConfig(channels: 1 | 2): AudioEncoderConfig {
  return {
    codec: 'opus',
    sampleRate: 48_000,
    numberOfChannels: channels,
    bitrate: 96_000,
    opus: { application: 'audio', frameDuration: OPUS_FRAME_US, usedtx: false, useinbandfec: false },
  } as AudioEncoderConfig;
}

/**
 * The configuration to encode with: `config` at the capture's sample rate when the browser takes it, else the minimal
 * Opus configuration with the same rate, channel count and bitrate. Rejects when the browser takes neither.
 */
export async function supportedOpusConfig(config: AudioEncoderConfig, sampleRate: number): Promise<AudioEncoderConfig> {
  const wanted = { ...config, sampleRate };
  if ((await AudioEncoder.isConfigSupported(wanted)).supported) return wanted;
  const minimal: AudioEncoderConfig = {
    codec: 'opus',
    sampleRate,
    numberOfChannels: config.numberOfChannels,
    ...(config.bitrate !== undefined ? { bitrate: config.bitrate } : {}),
  };
  if ((await AudioEncoder.isConfigSupported(minimal)).supported) return minimal;
  throw new DOMException('This browser cannot encode Opus', 'NotSupportedError');
}

/** Options for {@link createAudioEncoding}. */
export interface AudioEncodingOptions {
  /** The configuration, from {@link supportedOpusConfig}. */
  config: AudioEncoderConfig;
  /** Each encoded frame, stamped on the broadcast timeline. */
  onFrame(frame: LocFrame): void;
  /** The encoder failed. The encoding is dead: build another. */
  onError(error: unknown): void;
}

/** One Opus encoder fed with capture blocks. */
export interface AudioEncoding {
  /** Encode one block. */
  encode(block: MicrophoneBlock): void;
  /** Blocks waiting in the encoder. */
  readonly queued: number;
  /** Packets out so far. */
  readonly outputs: number;
  close(): void;
}

/**
 * An Opus encoder over capture blocks. Encoders do not carry input timestamps through faithfully: Chromium's count
 * samples from the first input and ignore gaps, Firefox's subtract the lookahead, and Firefox 155's stamp every packet
 * with the first input's timestamp. So the encoder gets one contiguous count of its own, each packet's place in that
 * count is the later of its own timestamp and the previous packet's end, and the place maps back to the block it
 * started in, then onto the broadcast timeline through that block's timeline and capture latency.
 */
export function createAudioEncoding(options: AudioEncodingOptions): AudioEncoding {
  const { config } = options;
  let fed: { encoderUs: number; block: MicrophoneBlock }[] = [];
  let framesFed = 0;
  let nextUs: number | undefined;
  let outputs = 0;
  let failed = false;
  const blockOf = (encoderUs: number) => {
    while (fed.length > 1 && (fed[1] as (typeof fed)[number]).encoderUs <= encoderUs) fed.shift();
    return fed[0];
  };
  const fail = (error: unknown) => {
    if (failed) return;
    failed = true;
    if (encoder.state !== 'closed') encoder.close();
    fed = [];
    options.onError(error);
  };
  const encoder = new AudioEncoder({
    error: fail,
    output(chunk) {
      if (failed) return;
      try {
        const duration = chunk.duration || OPUS_FRAME_US;
        const encoderUs = nextUs === undefined ? chunk.timestamp : Math.max(chunk.timestamp, nextUs);
        nextUs = encoderUs + duration;
        const from = blockOf(encoderUs);
        if (from === undefined) return;
        const { block } = from;
        const contextUs = block.contextUs + (encoderUs - from.encoderUs);
        // timestampUs subtracts the latency current now; put back the difference from the block's own.
        const timestampUs =
          block.timeline.timestampUs(contextUs) + block.timeline.captureLatencyUs - block.captureLatencyUs;
        outputs++;
        // Before the Unix epoch, as on a clock pinned near zero: LOC has no place for it.
        if (timestampUs < 0) return;
        options.onFrame(chunkToLocFrame(chunk, { timestampOffsetUs: timestampUs - chunk.timestamp }));
      } catch (error) {
        fail(error);
      }
    },
  });
  encoder.configure(config);
  return {
    encode(block) {
      if (failed || encoder.state === 'closed') return;
      try {
        const encoderUs = Math.round((framesFed * 1_000_000) / block.sampleRate);
        const frames = block.samples.length / block.channels;
        fed.push({ encoderUs, block });
        framesFed += frames;
        const data = new AudioData({
          format: 'f32-planar',
          sampleRate: block.sampleRate,
          numberOfFrames: frames,
          numberOfChannels: block.channels,
          timestamp: encoderUs,
          data: block.samples,
        });
        try {
          encoder.encode(data);
        } finally {
          data.close();
        }
      } catch (error) {
        fail(error);
      }
    },
    get queued() {
      return encoder.encodeQueueSize;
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
