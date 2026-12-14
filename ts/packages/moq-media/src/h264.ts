/** Codec derivation follows Video.js avc-codec.ts. Encoders supply the configuration record. */

/**
 * The `level_idc` values H.264 defines, with each level's MaxMBPS (macroblocks per second) and MaxFS (macroblocks per
 * frame), from ITU-T H.264 Table A-1. Level 1b is `level_idc` 9, or 11 with `constraint_set3_flag` in Baseline, Main
 * and Extended; correction never picks it.
 */
const AVC_LEVELS: readonly (readonly [levelIdc: number, maxMbps: number, maxFs: number])[] = [
  [10, 1485, 99],
  [11, 3000, 396],
  [12, 6000, 396],
  [13, 11880, 396],
  [20, 11880, 396],
  [21, 19800, 792],
  [22, 20250, 1620],
  [30, 40500, 1620],
  [31, 108000, 3600],
  [32, 216000, 5120],
  [40, 245760, 8192],
  [41, 245760, 8192],
  [42, 522240, 8704],
  [50, 589824, 22080],
  [51, 983040, 36864],
  [52, 2073600, 36864],
  [60, 4177920, 139264],
  [61, 8355840, 139264],
  [62, 16711680, 139264],
];

const DEFINED_LEVELS = new Set([9, ...AVC_LEVELS.map(([levelIdc]) => levelIdc)]);

/** The frame rate {@link correctAvcLevel} assumes when it is not told one: overstating a level is harmless. */
const ASSUMED_FRAMERATE = 60;

function assertAvcRecord(avcc: Uint8Array): void {
  if (avcc.length < 4 || avcc[0] !== 1) throw new Error('not an AVCDecoderConfigurationRecord');
}

/**
 * Read profile, constraint flags and level; this inspects the header, not SPS bitstream semantics. Throws on a
 * `level_idc` H.264 does not define, since no decoder accepts the codec string it would make; {@link correctAvcLevel}
 * replaces such a level.
 */
export function avcCodecString(avcc: Uint8Array): string {
  assertAvcRecord(avcc);
  const level = avcc[3] ?? 0;
  if (!DEFINED_LEVELS.has(level)) {
    throw new Error(
      `avcC declares H.264 level_idc ${level}, which H.264 does not define; correct it with correctAvcLevel`
    );
  }
  return `avc1.${Array.from(avcc.subarray(1, 4), (byte) => byte.toString(16).padStart(2, '0').toUpperCase()).join('')}`;
}

/**
 * Where each well-formed SPS in an avcC starts. An SPS opens with its NAL header, profile_idc, constraint flags and
 * level_idc: fixed bytes that come before any emulation prevention, so they can be read and patched in place.
 */
function spsOffsets(avcc: Uint8Array): number[] {
  const offsets: number[] = [];
  let offset = 6;
  for (let count = (avcc[5] ?? 0) & 0x1f; count > 0 && offset + 2 <= avcc.length; count--) {
    const length = ((avcc[offset] ?? 0) << 8) | (avcc[offset + 1] ?? 0);
    const sps = offset + 2;
    if (length >= 4 && sps + length <= avcc.length && ((avcc[sps] ?? 0) & 0x1f) === 7) offsets.push(sps);
    offset = sps + length;
  }
  return offsets;
}

/** The frame {@link correctAvcLevel} fits a level to. */
export interface AvcLevelFrame {
  /** Coded width in pixels. */
  width: number;
  /** Coded height in pixels. */
  height: number;
  /** Frames per second. Default: 60. */
  framerate?: number;
}

/**
 * An avcC whose H.264 level is one decoders accept. A record whose `level_idc` H.264 defines comes back as is. One
 * whose level it does not define, as Chrome on macOS writes for small renditions (level_idc 1), comes back as a copy
 * carrying the lowest level whose frame size and macroblock rate fit `frame`, in the record's header and in every SPS
 * it holds. Parameter sets repeated in the stream itself (`avc3`) are not rewritten. Throws when no level fits.
 */
export function correctAvcLevel(avcc: Uint8Array, frame: AvcLevelFrame): Uint8Array {
  assertAvcRecord(avcc);
  const level = avcc[3] ?? 0;
  if (DEFINED_LEVELS.has(level)) return avcc;
  const { width, height, framerate = ASSUMED_FRAMERATE } = frame;
  if (!(width > 0 && height > 0 && framerate > 0) || ![width, height, framerate].every(Number.isFinite)) {
    throw new Error(`cannot correct H.264 level_idc ${level} without a positive frame size and rate`);
  }
  const widthMbs = Math.ceil(width / 16);
  const heightMbs = Math.ceil(height / 16);
  const frameMbs = widthMbs * heightMbs;
  const sps = spsOffsets(avcc);
  // Level 11 means 1b in Baseline, Main and Extended when constraint_set3_flag is set, in the header or any SPS.
  const elevenIsOneB = [1, ...sps.map((offset) => offset + 1)].some(
    (at) => [66, 77, 88].includes(avcc[at] ?? 0) && ((avcc[at + 1] ?? 0) & 0x10) !== 0
  );
  const fit = AVC_LEVELS.find(
    ([levelIdc, maxMbps, maxFs]) =>
      !(levelIdc === 11 && elevenIsOneB) &&
      frameMbs <= maxFs &&
      frameMbs * framerate <= maxMbps &&
      // Table A-1 note: neither dimension may exceed sqrt(8 * MaxFS) macroblocks.
      Math.max(widthMbs, heightMbs) ** 2 <= 8 * maxFs
  );
  if (!fit)
    throw new Error(`no H.264 level fits ${width}x${height} at ${framerate} fps (avcC declares level_idc ${level})`);
  // A copy even for a Node Buffer, whose slice() shares memory.
  const corrected = new Uint8Array(avcc);
  for (const at of [3, ...sps.map((offset) => offset + 3)]) corrected[at] = fit[0];
  return corrected;
}
