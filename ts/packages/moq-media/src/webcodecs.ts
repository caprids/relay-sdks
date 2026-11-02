/** WebCodecs input helpers. No runtime dependency on a browser or media engine. */

import { aacChannelCount, parseAudioSpecificConfig } from './aac.js';
import type { AudioTrackInfo, VideoTrackInfo } from './catalog.js';
import { avcCodecString } from './h264.js';
import { hevcCodecString, hevcHasParameterSets, parseHevcConfigurationRecord } from './h265.js';
import { type LocPropertiesOptions, locProperties } from './loc.js';
import type { MsfCatalogTrack } from './parse-catalog.js';

function copyDescription(description: AllowSharedBufferSource | undefined): Uint8Array | undefined {
  if (!description || description.byteLength === 0) return undefined;
  return ArrayBuffer.isView(description)
    ? new Uint8Array(description.buffer, description.byteOffset, description.byteLength).slice()
    : new Uint8Array(description).slice();
}

/** Options for {@link videoTrackFromDecoderConfig}: what a WebCodecs decoder config does not say. */
export interface VideoTrackFromDecoderConfigOptions {
  /**
   * The sample entry the track came from: `avc1`/`avc3` for AVC, `hvc1`/`hev1` for HEVC. Default: the config's codec
   * prefix. A demuxer that names every HEVC track `hev1`, as Mediabunny does, should pass the file's own (Mediabunny's
   * `getInternalCodecId()`), which `@caprid/moq-mediabunny`'s `videoTrackFromInputTrack` does.
   */
  sampleEntry?: 'avc1' | 'avc3' | 'hvc1' | 'hev1';
  /** Frames per second, when the caller knows it (a file's frame count over its duration). */
  framerate?: number;
}

function positiveDimensions(config: VideoDecoderConfig, codec: string): { width: number; height: number } {
  const { codedWidth: width, codedHeight: height } = config;
  if (!width || !Number.isSafeInteger(width) || width < 1 || !height || !Number.isSafeInteger(height) || height < 1)
    throw new Error(`${codec} requires positive integer codedWidth and codedHeight`);
  return { width, height };
}

function checkedFramerate(framerate: number | undefined): number | undefined {
  if (framerate === undefined) return undefined;
  if (!Number.isFinite(framerate) || framerate <= 0) throw new RangeError('framerate must be a positive number');
  return framerate;
}

/** The colour fields the config declares, or undefined when it declares none. */
function colorSpaceOf(config: VideoDecoderConfig): VideoTrackInfo['colorSpace'] {
  const space = config.colorSpace;
  if (!space) return undefined;
  const fields = Object.fromEntries(
    (['primaries', 'transfer', 'matrix', 'fullRange'] as const)
      .map((key) => [key, space[key]] as const)
      .filter(([, value]) => value !== undefined && value !== null)
  );
  return Object.keys(fields).length > 0 ? fields : undefined;
}

function avcTrack(config: VideoDecoderConfig, options: VideoTrackFromDecoderConfigOptions): VideoTrackInfo {
  const initData = copyDescription(config.description);
  if (!initData || initData.length < 7 || ((initData[4] ?? 0) & 3) !== 3) {
    throw new Error('AVC requires decoderConfig.description with four-byte NAL lengths; Annex B is not supported');
  }
  const sampleEntry = options.sampleEntry ?? config.codec.slice(0, 4);
  if (sampleEntry !== 'avc1' && sampleEntry !== 'avc3') throw new Error(`AVC cannot come from a ${sampleEntry} entry`);
  const codec = sampleEntry + avcCodecString(initData).slice(4);
  const framerate = checkedFramerate(options.framerate);
  return { codec, ...positiveDimensions(config, 'AVC'), ...(framerate ? { framerate } : {}), initData };
}

function hevcTrack(config: VideoDecoderConfig, options: VideoTrackFromDecoderConfigOptions): VideoTrackInfo {
  const initData = copyDescription(config.description);
  if (!initData) throw new Error('HEVC requires decoderConfig.description (an hvcC); Annex B is not supported');
  const record = parseHevcConfigurationRecord(initData);
  if (record.nalLengthSize !== 4) {
    throw new Error(`HEVC requires four-byte NAL lengths; this hvcC declares ${record.nalLengthSize}-byte lengths`);
  }
  const sampleEntry = options.sampleEntry ?? config.codec.slice(0, 4);
  if (sampleEntry !== 'hvc1' && sampleEntry !== 'hev1') throw new Error(`HEVC cannot come from a ${sampleEntry} entry`);
  // hvc1 promises every parameter set out of band; hev1 may carry them in the stream, so its record may hold none.
  if (sampleEntry === 'hvc1' && !hevcHasParameterSets(record)) {
    throw new Error('hvc1 requires a VPS, an SPS and a PPS in the hvcC; parameter sets in the stream need hev1');
  }
  const framerate = checkedFramerate(
    options.framerate ?? (record.avgFrameRate > 0 ? record.avgFrameRate / 256 : undefined)
  );
  const colorSpace = colorSpaceOf(config);
  return {
    codec: hevcCodecString(initData, sampleEntry),
    ...positiveDimensions(config, 'HEVC'),
    ...(framerate ? { framerate } : {}),
    bitDepth: record.bitDepthLuma,
    ...(colorSpace ? { colorSpace } : {}),
    initData,
  };
}

/**
 * Map a WebCodecs (or Mediabunny) video decoder config for AVC (`avc1`, `avc3`) or HEVC (`hvc1`, `hev1`). The
 * description, an avcC or hvcC with four-byte NAL lengths, is copied as the init data and the codec string is derived
 * from it; encoded packets must already be length-prefixed, since nothing converts Annex B. For HEVC the result also
 * carries the luma bit depth and the config's colour fields, which msf-01 has no catalog field for (see
 * {@link VideoTrackInfo}). An HEVC stream with Dolby Vision metadata maps as plain HEVC: the Dolby Vision
 * configuration box is not read, and its RPU NAL units stay in the payloads for a decoder to skip.
 */
export function videoTrackFromDecoderConfig(
  config: VideoDecoderConfig,
  options: VideoTrackFromDecoderConfigOptions = {}
): VideoTrackInfo {
  if (/^avc[13]\./.test(config.codec)) return avcTrack(config, options);
  if (/^(hvc1|hev1)\./.test(config.codec)) return hevcTrack(config, options);
  throw new Error('The video adapter supports AVC (H.264) and HEVC (H.265)');
}

function aacTrack(config: AudioDecoderConfig): AudioTrackInfo {
  const initData = copyDescription(config.description);
  if (!initData) {
    throw new Error('AAC requires decoderConfig.description (an AudioSpecificConfig); ADTS is not supported');
  }
  const asc = parseAudioSpecificConfig(initData);
  const samplerate =
    Number.isSafeInteger(config.sampleRate) && config.sampleRate > 0 ? config.sampleRate : asc.outputSamplingFrequency;
  const channels =
    Number.isSafeInteger(config.numberOfChannels) && config.numberOfChannels > 0
      ? config.numberOfChannels
      : aacChannelCount(asc.channelConfiguration);
  if (!channels) throw new Error('AAC requires a positive channel count');
  return { codec: `mp4a.40.${asc.audioObjectType}`, samplerate, channelConfig: String(channels), initData };
}

/**
 * Map an Opus or AAC (`mp4a.40.*`) audio decoder config. Opus keeps its channel count and uses the LOC/MSF 48 kHz
 * convention. AAC copies the AudioSpecificConfig (from the MP4's `esds`) as the init data, derives `mp4a.40.<object
 * type>` from it, and keeps the config's sample rate and channel count, falling back to the AudioSpecificConfig's.
 */
export function audioTrackFromDecoderConfig(config: AudioDecoderConfig): AudioTrackInfo {
  if (/^mp4a\.40\./.test(config.codec)) return aacTrack(config);
  if (config.codec !== 'opus') throw new Error('The audio adapter supports Opus and AAC (mp4a.40)');
  if (!Number.isSafeInteger(config.numberOfChannels) || config.numberOfChannels < 1) {
    throw new Error('Opus requires a positive channel count');
  }
  const initData = copyDescription(config.description);
  return {
    codec: 'opus',
    samplerate: 48000,
    channelConfig: String(config.numberOfChannels),
    ...(initData ? { initData } : {}),
  };
}

/**
 * The decoder config for a catalog's audio track: its codec, sample rate (default 48 kHz) and channel count (default
 * 2), and its init data as the description.
 */
export function audioDecoderConfigFromTrack(track: MsfCatalogTrack): AudioDecoderConfig {
  if (!track.codec) throw new Error(`Track ${track.name} declares no codec`);
  const channels = track.channelConfig === undefined ? 2 : Number(track.channelConfig);
  if (!Number.isSafeInteger(channels) || channels < 1) {
    throw new Error(`Track ${track.name} declares channels ${track.channelConfig} that are not a channel count`);
  }
  return {
    codec: track.codec,
    sampleRate: track.samplerate ?? 48_000,
    numberOfChannels: channels,
    ...(track.initData ? { description: track.initData } : {}),
  };
}

/** One encoded frame ready to publish as a LOC object: `write(payload, { properties })`. */
export interface LocFrame {
  /** Chunk helpers copy these bytes; packet adapters may borrow them. Keep stable until the write completes. */
  payload: Uint8Array;
  /** Presentation time in microseconds, after any timestamp offset. */
  timestampUs: number;
  /** Whether the frame is a key frame; start a new group on one. */
  key: boolean;
  /** The LOC object properties: Timestamp and Timescale, plus decoder configuration on key frames when supplied. */
  properties: ReturnType<typeof locProperties>;
}

/** Options for {@link chunkToLocFrame}. Decoder configuration is attached to key chunks only. */
export interface ChunkToLocFrameOptions extends LocPropertiesOptions {
  /** Added to the chunk timestamp. Use one shared offset across tracks to normalize negative timestamps. */
  timestampOffsetUs?: number;
}

/** Copy the chunk's encoded bytes unchanged and attach LOC metadata; no muxing or bitstream conversion. */
export function chunkToLocFrame(
  chunk: EncodedVideoChunk | EncodedAudioChunk,
  options: ChunkToLocFrameOptions = {}
): LocFrame {
  const offset = options.timestampOffsetUs ?? 0;
  if (!Number.isSafeInteger(offset)) throw new Error('timestampOffsetUs must be a safe integer');
  if (!Number.isSafeInteger(chunk.timestamp)) throw new Error('Chunk timestamp must be safe integer microseconds');
  const timestampUs = chunk.timestamp + offset;
  const key = chunk.type === 'key';
  const properties = locProperties(timestampUs, {
    ...(options.timescale !== undefined ? { timescale: options.timescale } : {}),
    ...(key && options.videoConfig ? { videoConfig: options.videoConfig } : {}),
    ...(key && options.audioConfig ? { audioConfig: options.audioConfig } : {}),
  });
  const payload = new Uint8Array(chunk.byteLength);
  chunk.copyTo(payload);
  return { payload, timestampUs, key, properties };
}
