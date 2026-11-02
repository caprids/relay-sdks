import {
  type AudioTrackInfo,
  audioTrackFromDecoderConfig,
  type LocFrame,
  type LocPropertiesOptions,
  locProperties,
  type VideoTrackFromDecoderConfigOptions,
  type VideoTrackInfo,
  videoTrackFromDecoderConfig,
} from '@caprid/moq-media';
import type { EncodedPacket, InputAudioTrack, InputVideoTrack } from 'mediabunny';

// Compatibility exports. New code should import the WebCodecs helpers/types from @caprid/moq-media.
export { audioTrackFromDecoderConfig, type LocFrame, videoTrackFromDecoderConfig } from '@caprid/moq-media';

const SAMPLE_ENTRIES = ['avc1', 'avc3', 'hvc1', 'hev1'] as const;

/** Options for {@link videoTrackFromInputTrack}. */
export interface VideoTrackFromInputTrackOptions {
  /** Frames per second, when the caller knows it; Mediabunny's decoder config does not say. */
  framerate?: number;
}

/**
 * Map a Mediabunny video track (AVC or HEVC) to the catalog's video track info through `videoTrackFromDecoderConfig`,
 * naming the file's own sample entry: Mediabunny's decoder config calls every HEVC track `hev1`, and an `hvc1` file
 * keeps `hvc1` here. Throws when the track has no decoder config or its codec is not mapped.
 */
export async function videoTrackFromInputTrack(
  track: InputVideoTrack,
  options: VideoTrackFromInputTrackOptions = {},
): Promise<VideoTrackInfo> {
  const config = await track.getDecoderConfig();
  if (!config) throw new Error(`The video track's codec (${track.codec ?? 'unknown'}) has no decoder config`);
  const id = await track.getInternalCodecId();
  const sampleEntry = SAMPLE_ENTRIES.find((entry) => entry === id);
  const mapped: VideoTrackFromDecoderConfigOptions = {
    ...(sampleEntry ? { sampleEntry } : {}),
    ...(options.framerate !== undefined ? { framerate: options.framerate } : {}),
  };
  return videoTrackFromDecoderConfig(config, mapped);
}

/**
 * Map a Mediabunny audio track (Opus, or AAC with its AudioSpecificConfig from `esds`) to the catalog's audio track
 * info through `audioTrackFromDecoderConfig`. Throws when the track has no decoder config or its codec is not mapped.
 */
export async function audioTrackFromInputTrack(track: InputAudioTrack): Promise<AudioTrackInfo> {
  const config = await track.getDecoderConfig();
  if (!config) throw new Error(`The audio track's codec (${track.codec ?? 'unknown'}) has no decoder config`);
  return audioTrackFromDecoderConfig(config);
}

/** Options for {@link packetToLocFrame}. Decoder configuration is attached to key packets only. */
export interface PacketToLocFrameOptions extends LocPropertiesOptions {
  /** Added to the packet timestamp. Use one shared offset for all tracks with negative file timestamps. */
  timestampOffsetUs?: number;
}

/** Preserve encoded bytes and presentation timing; attach decoder configuration only to key packets. */
export function packetToLocFrame(packet: EncodedPacket, options: PacketToLocFrameOptions = {}): LocFrame {
  if (packet.isMetadataOnly) throw new Error('LOC requires packet payloads; metadata-only packets cannot be published');
  const offset = options.timestampOffsetUs ?? 0;
  if (!Number.isSafeInteger(offset)) throw new Error('timestampOffsetUs must be a safe integer');
  const timestamp = packet.microsecondTimestamp;
  if (!Number.isSafeInteger(timestamp)) throw new Error('Packet timestamp must be safe integer microseconds');
  const timestampUs = timestamp + offset;
  const key = packet.type === 'key';
  const properties = locProperties(timestampUs, {
    ...(options.timescale !== undefined ? { timescale: options.timescale } : {}),
    ...(key && options.videoConfig ? { videoConfig: options.videoConfig } : {}),
    ...(key && options.audioConfig ? { audioConfig: options.audioConfig } : {}),
  });
  return { payload: packet.data, timestampUs, key, properties };
}
