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
 * off (WebCodecs' `AudioDecoder` cannot recover it), 32 kbps mono at 48 kHz. A broadcast turns DTX off in a browser
 * whose encoder would stamp the packet after a silence too early.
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

/** Silent inputs the DTX probe feeds before its tone: long enough for Opus to stop sending. */
const PROBE_SILENT_FRAMES = 40;
/** Tone inputs after the silence. */
const PROBE_TONE_FRAMES = 3;
/** How long the probe may take before it counts as a failure. */
const PROBE_TIMEOUT_MS = 1_000;

/**
 * Whether this browser's Opus encoder, configured with `config`, stamps the first packet after a DTX silence at its
 * input's place. Chromium (153) stamps each packet at the previous one's end, so the silence it sent nothing for
 * vanishes from the timeline; Firefox (155) stamps it from the input. False when the probe fails.
 */
async function dtxKeepsTime(config: AudioEncoderConfig): Promise<boolean> {
  const frames = Math.round((config.sampleRate * OPUS_FRAME_US) / 1_000_000);
  const channels = config.numberOfChannels;
  /** Where the packets put out so far end, by their own timestamps and durations. */
  let endUs = 0;
  let failed = false;
  const encoder = new AudioEncoder({
    output: (chunk) => {
      endUs = Math.max(endUs, chunk.timestamp + (chunk.duration || 0));
    },
    error: () => {
      failed = true;
    },
  });
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    encoder.configure(config);
    const inputs = PROBE_SILENT_FRAMES + PROBE_TONE_FRAMES;
    for (let input = 0; input < inputs; input++) {
      const samples = new Float32Array(frames * channels);
      if (input >= PROBE_SILENT_FRAMES) {
        for (let index = 0; index < samples.length; index++) {
          samples[index] =
            0.3 * Math.sin((2 * Math.PI * 440 * (input * frames + (index % frames))) / config.sampleRate);
        }
      }
      const data = new AudioData({
        format: 'f32-planar',
        sampleRate: config.sampleRate,
        numberOfFrames: frames,
        numberOfChannels: channels,
        timestamp: input * OPUS_FRAME_US,
        data: samples,
      });
      try {
        encoder.encode(data);
      } finally {
        data.close();
      }
    }
    const timeout = new Promise<'timeout'>((resolve) => {
      timer = setTimeout(() => resolve('timeout'), PROBE_TIMEOUT_MS);
    });
    if ((await Promise.race([encoder.flush(), timeout])) === 'timeout' || failed) return false;
    // The packets reach into the last input, less a lookahead shorter than it, only when the silence kept its length.
    // Compared by time, not by count: a frameDuration shorter than an input puts out several packets per input.
    return endUs > (inputs - 1) * OPUS_FRAME_US;
  } catch {
    return false;
  } finally {
    clearTimeout(timer);
    if (encoder.state !== 'closed') encoder.close();
  }
}

/**
 * The configuration to encode with: `config` at the capture's sample rate when the browser takes it, else the minimal
 * Opus configuration with the same rate, channel count and bitrate. Rejects when the browser takes neither. DTX asked
 * for is turned off where the browser's encoder would stamp the packet after a silence too early (see
 * {@link dtxKeepsTime}): the silence would shorten the broadcast timeline.
 */
export async function supportedOpusConfig(config: AudioEncoderConfig, sampleRate: number): Promise<AudioEncoderConfig> {
  const wanted = { ...config, sampleRate };
  if ((await AudioEncoder.isConfigSupported(wanted)).supported) {
    if (!wanted.opus?.usedtx || (await dtxKeepsTime(wanted))) return wanted;
    return { ...wanted, opus: { ...wanted.opus, usedtx: false } };
  }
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
 * with the first input's timestamp when inputs are stamped near the Unix epoch. So the encoder gets one contiguous
 * sample count of its own, starting at 0, and each packet's place in that count is its own timestamp, or the previous
 * packet's end when that is later (the lookahead). Placing packets by their timestamps, not by counting them, keeps
 * silence in time: with DTX on, both engines send few or no packets while it lasts, and stamp the next one past it.
 * The place maps back to the block it started in, then onto the broadcast timeline through that block's timeline and
 * capture latency.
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
