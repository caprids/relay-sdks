/**
 * AAC AudioSpecificConfig (ISO/IEC 14496-3 §1.6.2.1) inspection: the bytes an MP4 carries in its `esds` box, and
 * WebCodecs in an `mp4a` decoder config's description. Nothing here builds one or reads ADTS.
 */

const SAMPLE_RATES = [96000, 88200, 64000, 48000, 44100, 32000, 24000, 22050, 16000, 12000, 11025, 8000, 7350];
/** Object types that signal SBR (5, HE-AAC) or PS (29, HE-AAC v2) explicitly, with an extension sample rate. */
const SBR = 5;
const PS = 29;
/** ER BSAC, whose explicit SBR signalling carries an extension channel configuration. */
const ER_BSAC = 22;

/** The fields of an AudioSpecificConfig that the mappers use. */
export interface AacAudioSpecificConfig {
  /** `audioObjectType`, e.g. 2 (AAC-LC), 5 (SBR, HE-AAC), 29 (PS, HE-AAC v2). */
  audioObjectType: number;
  /** The core sample rate in hertz. */
  samplingFrequency: number;
  /** The output sample rate in hertz: the extension rate for explicit SBR or PS, else the core rate. */
  outputSamplingFrequency: number;
  /** `channelConfiguration`: 1 to 7 name a layout, 0 defers to a program config element. */
  channelConfiguration: number;
  /**
   * The output channel count `channelConfiguration` names, or undefined for 0 and reserved values. Explicit PS (object
   * type 29) turns a mono core into stereo output.
   */
  outputChannels: number | undefined;
}

/** Read the object type, sample rates and channel configuration, refusing a truncated or malformed config. */
export function parseAudioSpecificConfig(asc: Uint8Array): AacAudioSpecificConfig {
  let position = 0;
  const bits = (count: number) => {
    let value = 0;
    for (let i = 0; i < count; i += 1, position += 1) {
      const byte = asc[position >> 3];
      if (byte === undefined) throw new Error('AudioSpecificConfig is truncated');
      value = value * 2 + ((byte >> (7 - (position & 7))) & 1);
    }
    return value;
  };
  const objectType = () => {
    const type = bits(5);
    return type === 31 ? 32 + bits(6) : type;
  };
  const sampleRate = () => {
    const index = bits(4);
    const rate = index === 15 ? bits(24) : SAMPLE_RATES[index];
    if (!rate) throw new Error(`AudioSpecificConfig has a reserved sampling frequency index ${index}`);
    return rate;
  };
  const audioObjectType = objectType();
  if (audioObjectType === 0) throw new Error('AudioSpecificConfig has object type 0');
  const samplingFrequency = sampleRate();
  const channelConfiguration = bits(4);
  let outputSamplingFrequency = samplingFrequency;
  if (audioObjectType === SBR || audioObjectType === PS) {
    // Explicit hierarchical signalling: the extension (output) rate, then the core's own object type.
    outputSamplingFrequency = sampleRate();
    const core = objectType();
    if (core === 0) throw new Error('AudioSpecificConfig has core object type 0 under SBR or PS');
    if (core === ER_BSAC) bits(4); // extensionChannelConfiguration
  }
  const coreChannels = aacChannelCount(channelConfiguration);
  const outputChannels = audioObjectType === PS && coreChannels === 1 ? 2 : coreChannels;
  return { audioObjectType, samplingFrequency, outputSamplingFrequency, channelConfiguration, outputChannels };
}

/** The channel count a `channelConfiguration` names (7 is 7.1, eight channels), or undefined for 0 and reserved. */
export function aacChannelCount(channelConfiguration: number): number | undefined {
  return [undefined, 1, 2, 3, 4, 5, 6, 8][channelConfiguration];
}

/**
 * The codec string an AudioSpecificConfig declares, in RFC 6381 form as the WebCodecs registry uses it:
 * `mp4a.40.<audioObjectType>`, e.g. `mp4a.40.2` for AAC-LC.
 */
export function aacCodecString(asc: Uint8Array): string {
  return `mp4a.40.${parseAudioSpecificConfig(asc).audioObjectType}`;
}
