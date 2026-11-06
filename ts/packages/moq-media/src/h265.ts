/**
 * HEVC decoder configuration record (`hvcC`, ISO/IEC 14496-15 §8.3.2.1) inspection. Encoders and demuxers supply the
 * record; nothing here builds one, parses an SPS, or converts Annex B.
 */

/** NAL unit types of the parameter sets an `hvcC` array can hold (ITU-T H.265 Table 7-1). */
const VPS = 32;
const SPS = 33;
const PPS = 34;

/** The fixed part of an `hvcC`, before its arrays. */
const HEADER_BYTES = 23;

/** One `hvcC` array: the NAL units of one type, and whether all of that type are here and none in the stream. */
export interface HevcParameterSetArray {
  /** NAL unit type, e.g. 32 (VPS), 33 (SPS), 34 (PPS), 39 (prefix SEI). */
  nalUnitType: number;
  /** `array_completeness`: every NAL unit of this type is in this array and none is in the stream. */
  complete: boolean;
  /** How many NAL units the array holds. */
  count: number;
}

/** The fields of an `hvcC` that the mappers use. */
export interface HevcConfigurationRecord {
  /** `general_profile_space`, 0 to 3. */
  profileSpace: number;
  /** `general_tier_flag`: `false` Main tier, `true` High tier. */
  highTier: boolean;
  /** `general_profile_idc`, e.g. 1 (Main), 2 (Main 10). */
  profileIdc: number;
  /** `general_profile_compatibility_flags`, as stored (flag 0 in the most significant bit). */
  compatibilityFlags: number;
  /** `general_constraint_indicator_flags`, the six bytes as stored. */
  constraintFlags: Uint8Array;
  /** `general_level_idc`: 30 times the level, e.g. 93 for level 3.1, 153 for 5.1. */
  levelIdc: number;
  /** `chroma_format_idc`: 0 monochrome, 1 4:2:0, 2 4:2:2, 3 4:4:4. */
  chromaFormat: number;
  /** Luma bit depth, `bitDepthLumaMinus8 + 8`. */
  bitDepthLuma: number;
  /** Chroma bit depth, `bitDepthChromaMinus8 + 8`. */
  bitDepthChroma: number;
  /** `avgFrameRate` in frames per 256 seconds; 0 when unspecified, which is what most muxers write. */
  avgFrameRate: number;
  /** Bytes of each NAL unit length prefix in the samples, `lengthSizeMinusOne + 1`: 1, 2 or 4. */
  nalLengthSize: number;
  /** The parameter set (and SEI) arrays, in record order. */
  arrays: HevcParameterSetArray[];
}

/** Read an `hvcC`'s header and walk its arrays, refusing a record that is truncated or not version 1. */
export function parseHevcConfigurationRecord(hvcc: Uint8Array): HevcConfigurationRecord {
  if (hvcc.length < HEADER_BYTES || hvcc[0] !== 1) throw new Error('not an HEVCDecoderConfigurationRecord');
  const at = (index: number) => hvcc[index] ?? 0;
  const lengthSizeMinusOne = at(21) & 3;
  if (lengthSizeMinusOne === 2) throw new Error('hvcC lengthSizeMinusOne 2 is reserved');
  const arrays: HevcParameterSetArray[] = [];
  let offset = HEADER_BYTES;
  for (let array = 0; array < at(22); array += 1) {
    if (offset + 3 > hvcc.length) throw new Error('hvcC is truncated in its parameter set arrays');
    const count = (at(offset + 1) << 8) | at(offset + 2);
    arrays.push({ nalUnitType: at(offset) & 0x3f, complete: (at(offset) & 0x80) !== 0, count });
    offset += 3;
    for (let nal = 0; nal < count; nal += 1) {
      if (offset + 2 > hvcc.length) throw new Error('hvcC is truncated in its parameter set arrays');
      offset += 2 + ((at(offset) << 8) | at(offset + 1));
      if (offset > hvcc.length) throw new Error('hvcC is truncated in its parameter set arrays');
    }
  }
  return {
    profileSpace: at(1) >> 6,
    highTier: (at(1) & 0x20) !== 0,
    profileIdc: at(1) & 0x1f,
    compatibilityFlags: ((at(2) << 24) | (at(3) << 16) | (at(4) << 8) | at(5)) >>> 0,
    constraintFlags: hvcc.slice(6, 12),
    levelIdc: at(12),
    chromaFormat: at(16) & 3,
    bitDepthLuma: (at(17) & 7) + 8,
    bitDepthChroma: (at(18) & 7) + 8,
    avgFrameRate: (at(19) << 8) | at(20),
    nalLengthSize: lengthSizeMinusOne + 1,
    arrays,
  };
}

/** Whether the record carries at least one VPS, SPS and PPS: what an `hvc1` sample entry promises. */
export function hevcHasParameterSets(record: HevcConfigurationRecord): boolean {
  return [VPS, SPS, PPS].every((type) => record.arrays.some((array) => array.nalUnitType === type && array.count > 0));
}

/** Reverse the bit order of a 32-bit value. */
function reverseBits32(value: number): number {
  let reversed = 0;
  for (let bit = 0; bit < 32; bit += 1) reversed = (reversed << 1) | ((value >>> bit) & 1);
  return reversed >>> 0;
}

/**
 * The codec string an `hvcC` declares, in ISO/IEC 14496-15 Annex E form (also RFC 6381 and the WebCodecs registry):
 * `<sample entry>.<profile space letter><profile idc>.<compatibility flags, bit-reversed hex>.<L|H><level idc>` and
 * then the constraint bytes in hex, dot-separated, trailing zero bytes left out. Every number is written without
 * leading zeroes, which the syntax allows ("in all numeric encodings, leading zeroes may be omitted"; 3GPP TS 26.244
 * A.2.2 restates Annex E.3 so), so a constraint byte 0x01 is `1`, not `01`. For example `hvc1.1.6.L93.B0` (Main, level
 * 3.1) or `hvc1.2.4.L153.B0` (Main 10, level 5.1). This reads the record's header only.
 */
export function hevcCodecString(hvcc: Uint8Array, sampleEntry: 'hvc1' | 'hev1' = 'hvc1'): string {
  const record = parseHevcConfigurationRecord(hvcc);
  const constraints = Array.from(record.constraintFlags);
  while (constraints.length > 0 && constraints.at(-1) === 0) constraints.pop();
  return [
    sampleEntry,
    `${['', 'A', 'B', 'C'][record.profileSpace]}${record.profileIdc}`,
    reverseBits32(record.compatibilityFlags).toString(16).toUpperCase(),
    `${record.highTier ? 'H' : 'L'}${record.levelIdc}`,
    ...constraints.map((byte) => byte.toString(16).toUpperCase()),
  ].join('.');
}
