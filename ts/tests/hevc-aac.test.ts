/**
 * HEVC and AAC mapping over the real fixtures in tests/fixtures/hevc (see tests/fixtures/README.md): Mediabunny's
 * demuxer feeds `videoTrackFromInputTrack` and `audioTrackFromInputTrack`, and hand-built hvcC and AudioSpecificConfig
 * bytes cover the cases no fixture has.
 */
import { readFileSync } from 'node:fs';
import {
  aacCodecString,
  audioDecoderConfigFromTrack,
  audioTrackFromDecoderConfig,
  buildMsfCatalog,
  hevcCodecString,
  parseMsfCatalog,
  videoTrackFromDecoderConfig,
} from '@caprid/moq-media';
import { audioTrackFromInputTrack, packetToLocFrame, videoTrackFromInputTrack } from '@caprid/moq-mediabunny';
import {
  ALL_FORMATS,
  BufferSource,
  type EncodedPacket,
  EncodedPacketSink,
  Input,
  type InputAudioTrack,
  type InputVideoTrack,
} from 'mediabunny';
import { describe, expect, it } from 'vitest';

const HEVC = 'hevc/';
const MAIN = 'main-hvc1.mp4';
const HEV1 = 'main10-hlg-hev1.mp4';
const HVC1 = 'main10-hlg-hvc1.mp4';
const DV = 'main10-hlg-dv84.mp4';

const HLG = { primaries: 'bt2020', transfer: 'hlg', matrix: 'bt2020-ncl', fullRange: false };
const ASC = Uint8Array.from(Buffer.from('119056e500', 'hex'));

/** What each fixture should map to: codec string, luma bit depth, colour fields. */
const EXPECTED = [
  { name: MAIN, codec: 'hvc1.1.6.L30.90', bitDepth: 8, colorSpace: { fullRange: false } },
  { name: HEV1, codec: 'hev1.2.4.L30.90', bitDepth: 10, colorSpace: HLG },
  { name: HVC1, codec: 'hvc1.2.4.L30.90', bitDepth: 10, colorSpace: HLG },
  { name: DV, codec: 'hvc1.2.4.L30.90', bitDepth: 10, colorSpace: HLG },
] as const;

interface Opened {
  bytes: Uint8Array;
  video: InputVideoTrack;
  audio: InputAudioTrack;
  /** The video decoder config's description (the hvcC), as Mediabunny gives it. */
  hvcc: Uint8Array;
  /** Every video packet in decode order. */
  packets: EncodedPacket[];
}

/** Open a fixture with Mediabunny, run `use`, and dispose of the input. */
async function withFixture<T>(name: string, use: (opened: Opened) => Promise<T>): Promise<T> {
  const bytes = new Uint8Array(readFileSync(new URL(`./fixtures/${HEVC}${name}`, import.meta.url)));
  const input = new Input({ source: new BufferSource(bytes), formats: ALL_FORMATS });
  try {
    const video = (await input.getPrimaryVideoTrack()) ?? expect.fail('no video track');
    const audio = (await input.getPrimaryAudioTrack()) ?? expect.fail('no audio track');
    const config = (await video.getDecoderConfig()) ?? expect.fail('no decoder config');
    const description = config.description as Uint8Array;
    const packets: EncodedPacket[] = [];
    for await (const packet of new EncodedPacketSink(video).packets()) packets.push(packet);
    return await use({ bytes, video, audio, hvcc: Uint8Array.from(description), packets });
  } finally {
    input.dispose();
  }
}

/** The NAL unit types of a length-prefixed payload; fails unless four-byte lengths cover the payload exactly. */
function nalTypes(payload: Uint8Array): number[] {
  const view = new DataView(payload.buffer, payload.byteOffset, payload.byteLength);
  const types: number[] = [];
  let offset = 0;
  while (offset < payload.length) {
    expect(offset + 4).toBeLessThanOrEqual(payload.length);
    const length = view.getUint32(offset);
    expect(length).toBeGreaterThan(1);
    expect(offset + 4 + length).toBeLessThanOrEqual(payload.length);
    types.push(((payload[offset + 4] ?? 0) >> 1) & 0x3f);
    offset += 4 + length;
  }
  expect(offset).toBe(payload.length);
  return types;
}

/** The payload of the first `hvcC` box in an MP4's bytes, read straight from the file. */
function hvccInFile(bytes: Uint8Array): Uint8Array {
  const at = Buffer.from(bytes).indexOf('hvcC');
  expect(at).toBeGreaterThanOrEqual(4);
  const size = new DataView(bytes.buffer, bytes.byteOffset).getUint32(at - 4);
  return bytes.slice(at + 4, at - 4 + size);
}

const hex = (bytes: Uint8Array | undefined) => Buffer.from(bytes ?? []).toString('hex');

describe('HEVC fixtures through videoTrackFromInputTrack', () => {
  it.each(EXPECTED)('maps $name to $codec', async ({ name, codec, bitDepth, colorSpace }) => {
    await withFixture(name, async ({ video, hvcc }) => {
      const track = await videoTrackFromInputTrack(video);
      expect(track.codec).toBe(codec);
      expect(track.width).toBe(64);
      expect(track.height).toBe(64);
      expect(track.bitDepth).toBe(bitDepth);
      expect(track.colorSpace).toEqual(colorSpace);
      expect(track.framerate).toBeUndefined();
      expect(track.initData).toEqual(hvcc);
    });
  });

  it('declares no primaries or transfer for the plain Main file', async () => {
    await withFixture(MAIN, async ({ video }) => {
      const { colorSpace } = await videoTrackFromInputTrack(video);
      expect(colorSpace?.primaries).toBeUndefined();
      expect(colorSpace?.transfer).toBeUndefined();
    });
  });

  it('passes a framerate option through', async () => {
    await withFixture(MAIN, async ({ video }) => {
      expect((await videoTrackFromInputTrack(video, { framerate: 10 })).framerate).toBe(10);
      await expect(videoTrackFromInputTrack(video, { framerate: 0 })).rejects.toThrow(RangeError);
    });
  });

  it.each(EXPECTED)('copies the init data of $name from Mediabunny, not sharing its buffer', async ({ name }) => {
    await withFixture(name, async ({ video, hvcc }) => {
      const config = (await video.getDecoderConfig()) ?? expect.fail('no decoder config');
      const description = config.description as Uint8Array;
      const track = await videoTrackFromInputTrack(video);
      expect(track.initData).toEqual(description);
      expect(track.initData?.buffer).not.toBe(description.buffer);
      const before = Uint8Array.from(hvcc);
      description.fill(0);
      expect(track.initData).toEqual(before);
    });
  });

  it.each(EXPECTED)('finds length-prefixed samples with four-byte lengths in $name', async ({ name }) => {
    await withFixture(name, async ({ packets, hvcc }) => {
      expect(hvcc[21]! & 3).toBe(3);
      expect(packets).toHaveLength(30);
      for (const packet of packets) {
        // Annex B would start 00 00 00 01 or 00 00 01; a length prefix of a few hundred bytes never does.
        nalTypes(packet.data);
      }
      expect(packets.filter((packet) => packet.type === 'key').map((packet) => packets.indexOf(packet))).toEqual([
        0, 10, 20,
      ]);
    });
  });
});

describe('hev1 and hvc1 parameter sets', () => {
  it('carries VPS, SPS and PPS in the keyframes of the hev1 file, and the hvcC verbatim', async () => {
    await withFixture(HEV1, async ({ bytes, video, hvcc, packets }) => {
      const types = nalTypes(packets[0]!.data);
      for (const type of [32, 33, 34]) expect(types).toContain(type);
      for (const [index, packet] of packets.entries()) {
        if (packet.type === 'key') expect(nalTypes(packet.data)).toEqual(expect.arrayContaining([32, 33, 34]));
        else
          expect(
            nalTypes(packet.data).filter((type) => type >= 32 && type <= 34),
            `frame ${index}`,
          ).toEqual([]);
      }
      const track = await videoTrackFromInputTrack(video);
      expect(track.initData).toEqual(hvccInFile(bytes));
      expect(track.initData).toEqual(hvcc);
      // Array count at byte 22; each array's first byte carries array_completeness in bit 0x80: 0 for hev1.
      const arrays = hvcc[22]!;
      expect(arrays).toBeGreaterThan(0);
      let offset = 23;
      for (let array = 0; array < arrays; array += 1) {
        expect(hvcc[offset]! & 0x80, `array ${array} completeness`).toBe(0);
        const count = (hvcc[offset + 1]! << 8) | hvcc[offset + 2]!;
        offset += 3;
        for (let nal = 0; nal < count; nal += 1) offset += 2 + ((hvcc[offset]! << 8) | hvcc[offset + 1]!);
      }
      expect(offset).toBe(hvcc.length);
    });
  });

  it.each([MAIN, HVC1, DV])('keeps parameter sets out of the keyframes of %s', async (name) => {
    await withFixture(name, async ({ video, hvcc, packets }) => {
      for (const packet of packets) {
        expect(nalTypes(packet.data).filter((type) => type >= 32 && type <= 34)).toEqual([]);
      }
      // The hvcC holds VPS, SPS and PPS arrays instead.
      let offset = 23;
      const types: number[] = [];
      for (let array = 0; array < hvcc[22]!; array += 1) {
        types.push(hvcc[offset]! & 0x3f);
        const count = (hvcc[offset + 1]! << 8) | hvcc[offset + 2]!;
        offset += 3;
        for (let nal = 0; nal < count; nal += 1) offset += 2 + ((hvcc[offset]! << 8) | hvcc[offset + 1]!);
      }
      expect(types).toEqual(expect.arrayContaining([32, 33, 34]));
      expect((await videoTrackFromInputTrack(video)).codec).toMatch(/^hvc1\./);
    });
  });
});

describe('Dolby Vision metadata', () => {
  it('maps exactly like the plain file, with the same packets', async () => {
    const plain = await withFixture(HVC1, async ({ video, audio, packets }) => ({
      video: await videoTrackFromInputTrack(video),
      audio: await audioTrackFromInputTrack(audio),
      packets,
    }));
    const dv = await withFixture(DV, async ({ video, audio, packets }) => ({
      video: await videoTrackFromInputTrack(video),
      audio: await audioTrackFromInputTrack(audio),
      packets,
    }));
    expect(dv.video).toEqual(plain.video);
    expect(dv.audio).toEqual(plain.audio);
    expect(dv.packets).toHaveLength(plain.packets.length);
    for (const [index, packet] of dv.packets.entries()) {
      expect(hex(packet.data), `packet ${index}`).toBe(hex(plain.packets[index]!.data));
      expect(packet.type).toBe(plain.packets[index]!.type);
      expect(packet.microsecondTimestamp).toBe(plain.packets[index]!.microsecondTimestamp);
    }
  });

  it('has a dvvC box in the file that the mapping ignores', async () => {
    const bytes = readFileSync(new URL(`./fixtures/${HEVC}${DV}`, import.meta.url));
    expect(bytes.includes('dvvC')).toBe(true);
    expect(readFileSync(new URL(`./fixtures/${HEVC}${HVC1}`, import.meta.url)).includes('dvvC')).toBe(false);
  });
});

describe('B-frames', () => {
  it.each(EXPECTED)('keeps presentation timestamps out of order in decode order in $name', async ({ name }) => {
    await withFixture(name, async ({ packets }) => {
      const timestamps = packets.map((packet) => packet.microsecondTimestamp);
      expect(timestamps.slice(0, 10)).toEqual([
        0, 300000, 200000, 100000, 600000, 500000, 400000, 900000, 800000, 700000,
      ]);
      expect(timestamps.some((value, i) => i > 0 && value < timestamps[i - 1]!)).toBe(true);
      expect([...timestamps].sort((a, b) => a - b)).toEqual(Array.from({ length: 30 }, (_, i) => i * 100000));
      const frames = packets.map((packet) => packetToLocFrame(packet));
      expect(frames.map((frame) => frame.timestampUs)).toEqual(timestamps);
      expect(frames.map((frame) => frame.key)).toEqual(packets.map((packet) => packet.type === 'key'));
      for (const [index, frame] of frames.entries()) expect(frame.payload).toBe(packets[index]!.data);
    });
  });
});

describe('the sample entry', () => {
  it('is hvc1 in the file but hev1 in Mediabunny’s decoder config', async () => {
    await withFixture(MAIN, async ({ video }) => {
      expect(await video.getInternalCodecId()).toBe('hvc1');
      const config = (await video.getDecoderConfig()) ?? expect.fail('no decoder config');
      expect(config.codec.startsWith('hev1.')).toBe(true);
      expect(videoTrackFromDecoderConfig(config).codec).toBe('hev1.1.6.L30.90');
      expect(videoTrackFromDecoderConfig(config, { sampleEntry: 'hvc1' }).codec).toBe('hvc1.1.6.L30.90');
      expect((await videoTrackFromInputTrack(video)).codec).toBe('hvc1.1.6.L30.90');
    });
  });

  it('is hev1 for the hev1 file whichever way it is mapped', async () => {
    await withFixture(HEV1, async ({ video }) => {
      expect(await video.getInternalCodecId()).toBe('hev1');
      const config = (await video.getDecoderConfig()) ?? expect.fail('no decoder config');
      expect(videoTrackFromDecoderConfig(config).codec).toBe('hev1.2.4.L30.90');
      expect((await videoTrackFromInputTrack(video)).codec).toBe('hev1.2.4.L30.90');
    });
  });

  it('refuses an AVC sample entry for an hvcC', async () => {
    await withFixture(MAIN, async ({ video }) => {
      const config = (await video.getDecoderConfig()) ?? expect.fail('no decoder config');
      expect(() => videoTrackFromDecoderConfig(config, { sampleEntry: 'avc1' })).toThrow(/cannot come from/);
    });
  });
});

describe('synthetic hvcC records', () => {
  /** The Main file's hvcC, to modify. */
  const main = async () => withFixture(MAIN, async ({ hvcc }) => hvcc);
  const config = (description?: Uint8Array, codec = 'hvc1.1.6.L30.90'): VideoDecoderConfig => ({
    codec,
    codedWidth: 64,
    codedHeight: 64,
    ...(description ? { description } : {}),
  });
  /** A header-only record: Main, level 93, four-byte lengths, no arrays. */
  const header = (edit: (record: Uint8Array) => void = () => {}): Uint8Array => {
    const record = new Uint8Array(23);
    record.set([1, 0x01, 0x60, 0, 0, 0, 0xb0, 0, 0, 0, 0, 0, 93], 0);
    record[21] = 0x03;
    edit(record);
    return record;
  };

  it('rejects one-byte and two-byte NAL lengths, and the reserved value', async () => {
    const hvcc = await main();
    for (const bits of [0, 1]) {
      const changed = hvcc.slice();
      changed[21] = (changed[21]! & 0xfc) | bits;
      expect(() => videoTrackFromDecoderConfig(config(changed)), `bits ${bits}`).toThrow(/four-byte/);
    }
    const reserved = hvcc.slice();
    reserved[21] = (reserved[21]! & 0xfc) | 2;
    expect(() => videoTrackFromDecoderConfig(config(reserved))).toThrow(/reserved/);
    expect(() => hevcCodecString(reserved)).toThrow(/reserved/);
  });

  it('rejects a record that is not version 1, is truncated, or is missing', async () => {
    const hvcc = await main();
    const version = hvcc.slice();
    version[0] = 0;
    expect(() => videoTrackFromDecoderConfig(config(version))).toThrow();
    expect(() => hevcCodecString(version)).toThrow();
    expect(() => videoTrackFromDecoderConfig(config(hvcc.slice(0, 10)))).toThrow();
    expect(() => videoTrackFromDecoderConfig(config(hvcc.slice(0, 22)))).toThrow();
    // Cut inside the arrays: after an array header, and in the middle of a NAL unit.
    expect(() => videoTrackFromDecoderConfig(config(hvcc.slice(0, 25)))).toThrow(/truncated/);
    expect(() => videoTrackFromDecoderConfig(config(hvcc.slice(0, hvcc.length - 1)))).toThrow(/truncated/);
    expect(() => videoTrackFromDecoderConfig(config())).toThrow(/Annex B/);
    expect(() => videoTrackFromDecoderConfig(config(new Uint8Array()))).toThrow(/Annex B/);
  });

  it('requires VPS, SPS and PPS in the hvcC for hvc1 but not for hev1', async () => {
    const hvcc = await main();
    const noArrays = hvcc.slice(0, 23);
    noArrays[22] = 0;
    expect(() => videoTrackFromDecoderConfig(config(noArrays))).toThrow(/hvc1 requires/);
    const track = videoTrackFromDecoderConfig(config(noArrays, 'hev1.1.6.L30.90'));
    expect(track.codec).toBe('hev1.1.6.L30.90');
    expect(track.initData).toEqual(noArrays);
    expect(() => videoTrackFromDecoderConfig(config(noArrays), { sampleEntry: 'hvc1' })).toThrow(/hvc1 requires/);
    expect(videoTrackFromDecoderConfig(config(noArrays), { sampleEntry: 'hev1' }).codec).toBe('hev1.1.6.L30.90');
  });

  it('requires all three parameter sets for hvc1, not just any array', async () => {
    // A record with one array, of prefix SEI (39) only: it has arrays, but no VPS, SPS or PPS.
    const record = header((bytes) => {
      bytes[22] = 1;
    });
    const withSei = new Uint8Array([...record, 39, 0, 1, 0, 2, 0x4e, 0x01]);
    expect(() => videoTrackFromDecoderConfig(config(withSei))).toThrow(/hvc1 requires/);
    expect(videoTrackFromDecoderConfig(config(withSei, 'hev1.1.6.L93')).initData).toEqual(withSei);
    // An array of the right type that holds no NAL unit does not count either.
    const emptyVps = new Uint8Array([...record, 32, 0, 0]);
    expect(() => videoTrackFromDecoderConfig(config(emptyVps))).toThrow(/hvc1 requires/);
  });

  it('writes profile space, tier, compatibility flags, level and constraint bytes into the codec string', () => {
    const record = new Uint8Array(23);
    record[0] = 1;
    record[1] = 0x62; // profile space 1, high tier, profile 2
    record.set([0x20, 0, 0, 0], 2); // compatibility flag 2
    record.set([0xb0, 0, 0, 0, 0, 0], 6);
    record[12] = 153;
    record[21] = 0x03;
    record[22] = 0;
    expect(hevcCodecString(record, 'hev1')).toBe('hev1.A2.4.H153.B0');
    expect(hevcCodecString(record)).toBe('hvc1.A2.4.H153.B0');
    // Constraint bytes after a zero byte stay, in hex without padding; only trailing zeros go.
    record.set([0x90, 0, 0, 0, 0x01, 0], 6);
    expect(hevcCodecString(record)).toBe('hvc1.A2.4.H153.90.0.0.0.1');
    // Profile spaces 2 and 3 are B and C.
    record[1] = 0x82;
    expect(hevcCodecString(record)).toMatch(/^hvc1\.B2\./);
    record[1] = 0xc2;
    expect(hevcCodecString(record)).toMatch(/^hvc1\.C2\./);
  });

  it('leaves out the constraint part when every constraint byte is zero', () => {
    const record = header((bytes) => bytes.fill(0, 6, 12));
    expect(hevcCodecString(record, 'hvc1')).toBe('hvc1.1.6.L93');
    expect(videoTrackFromDecoderConfig(config(record, 'hev1.1.6.L93')).codec).toBe('hev1.1.6.L93');
    expect(hevcCodecString(header())).toBe('hvc1.1.6.L93.B0');
  });

  it('reverses the compatibility flag bits into hex', () => {
    const flags = (bytes: number[]) => hevcCodecString(header((record) => record.set(bytes, 2)));
    expect(flags([0x60, 0, 0, 0])).toBe('hvc1.1.6.L93.B0');
    expect(flags([0x40, 0, 0, 0])).toBe('hvc1.1.2.L93.B0');
    expect(flags([0x00, 0, 0, 0x01])).toBe('hvc1.1.80000000.L93.B0');
    expect(flags([0xff, 0xff, 0xff, 0xff])).toBe('hvc1.1.FFFFFFFF.L93.B0');
  });

  it('takes the framerate from the option, else from the hvcC average frame rate, else leaves it out', async () => {
    const hvcc = await main();
    expect(videoTrackFromDecoderConfig(config(hvcc)).framerate).toBeUndefined();
    expect(videoTrackFromDecoderConfig(config(hvcc), { framerate: 29.97 }).framerate).toBe(29.97);
    const rated = hvcc.slice();
    rated[19] = 0x0a;
    rated[20] = 0x00; // 2560 / 256 = 10
    expect(videoTrackFromDecoderConfig(config(rated)).framerate).toBe(10);
    expect(videoTrackFromDecoderConfig(config(rated), { framerate: 24 }).framerate).toBe(24);
    for (const bad of [0, -1, Number.NaN, Number.POSITIVE_INFINITY]) {
      expect(() => videoTrackFromDecoderConfig(config(hvcc), { framerate: bad }), `${bad}`).toThrow(RangeError);
    }
  });

  it('requires positive integer dimensions', async () => {
    const hvcc = await main();
    expect(() => videoTrackFromDecoderConfig({ ...config(hvcc), codedWidth: 0 })).toThrow(/codedWidth/);
    expect(() => videoTrackFromDecoderConfig({ ...config(hvcc), codedHeight: 1.5 })).toThrow(/codedHeight/);
  });

  it('maps the colour fields that are defined, and none when none is', async () => {
    const hvcc = await main();
    expect(videoTrackFromDecoderConfig(config(hvcc)).colorSpace).toBeUndefined();
    expect(
      videoTrackFromDecoderConfig({ ...config(hvcc), colorSpace: { primaries: null, fullRange: true } }).colorSpace,
    ).toEqual({ fullRange: true });
    expect(
      videoTrackFromDecoderConfig({ ...config(hvcc), colorSpace: { primaries: null, matrix: null } }).colorSpace,
    ).toBeUndefined();
  });

  it('reports the luma bit depth from the record', () => {
    const record = header((bytes) => {
      bytes[17] = 0xf8 | 2; // luma 10 bits
      bytes[18] = 0xf8 | 0; // chroma 8 bits
    });
    expect(videoTrackFromDecoderConfig(config(record, 'hev1.1.6.L93')).bitDepth).toBe(10);
  });

  it('copies the description: changing it afterwards leaves the init data alone', async () => {
    const hvcc = await main();
    const description = hvcc.slice();
    const track = videoTrackFromDecoderConfig(config(description));
    expect(track.initData).toEqual(hvcc);
    expect(track.initData).not.toBe(description);
    description.fill(0);
    expect(track.initData).toEqual(hvcc);
    // The same through an ArrayBuffer.
    const buffer = hvcc.slice().buffer;
    const fromBuffer = videoTrackFromDecoderConfig({ ...config(), description: buffer });
    new Uint8Array(buffer).fill(0);
    expect(fromBuffer.initData).toEqual(hvcc);
  });

  it('refuses codecs that are neither AVC nor HEVC', async () => {
    const hvcc = await main();
    for (const codec of ['vp09.00.10.08', 'av01.0.04M.08', 'hvc2.1.6.L30', 'hevc']) {
      expect(() => videoTrackFromDecoderConfig(config(hvcc, codec)), codec).toThrow(/AVC \(H\.264\) and HEVC/);
    }
  });
});

describe('AAC', () => {
  /** An AudioSpecificConfig from (value, width in bits) fields, most significant bit first, zero padded. */
  function asc(...fields: [value: number, width: number][]): Uint8Array {
    const bits = fields.map(([value, width]) => value.toString(2).padStart(width, '0')).join('');
    const padded = bits.padEnd(Math.ceil(bits.length / 8) * 8, '0');
    return Uint8Array.from(padded.match(/.{8}/g)!.map((byte) => Number.parseInt(byte, 2)));
  }
  const aac = (description?: Uint8Array, codec = 'mp4a.40.2', sampleRate = 48000, numberOfChannels = 2) => ({
    codec,
    sampleRate,
    numberOfChannels,
    ...(description ? { description } : {}),
  });

  it.each(EXPECTED.map((expected) => expected.name))('maps the AAC-LC track of %s', async (name) => {
    await withFixture(name, async ({ audio }) => {
      const track = await audioTrackFromInputTrack(audio);
      expect(track).toEqual({ codec: 'mp4a.40.2', samplerate: 48000, channelConfig: '2', initData: ASC });
      expect(hex(track.initData)).toBe('119056e500');
      const config = (await audio.getDecoderConfig()) ?? expect.fail('no decoder config');
      expect(config.codec).toBe('mp4a.40.2');
      expect(config.description).toEqual(ASC);
      expect((config.description as Uint8Array).buffer).not.toBe(track.initData?.buffer);
    });
  });

  it('builds the test helper’s bit patterns as the standard writes them', () => {
    expect(hex(asc([2, 5], [3, 4], [2, 4]))).toBe('1190');
    expect(hex(asc([5, 5], [6, 4], [2, 4], [3, 4], [2, 5]))).toBe('2b1188');
  });

  it('derives mp4a.40.<audio object type> from the AudioSpecificConfig', () => {
    expect(aacCodecString(Uint8Array.of(0x11, 0x90))).toBe('mp4a.40.2');
    expect(aacCodecString(ASC)).toBe('mp4a.40.2');
    expect(aacCodecString(asc([1, 5], [4, 4], [1, 4]))).toBe('mp4a.40.1');
    expect(aacCodecString(asc([29, 5], [6, 4], [1, 4], [3, 4], [2, 5]))).toBe('mp4a.40.29');
    expect(aacCodecString(asc([5, 5], [6, 4], [2, 4], [3, 4], [2, 5]))).toBe('mp4a.40.5');
  });

  it('maps explicit HE-AAC, falling back to the extension sample rate and the config’s channels', () => {
    const description = asc([5, 5], [6, 4], [2, 4], [3, 4], [2, 5]);
    const track = audioTrackFromDecoderConfig(aac(description, 'mp4a.40.5', 0, 0));
    expect(track).toEqual({ codec: 'mp4a.40.5', samplerate: 48000, channelConfig: '2', initData: description });
    // The decoder config's own values win when it has them.
    expect(audioTrackFromDecoderConfig(aac(description, 'mp4a.40.5', 24000, 1))).toMatchObject({
      samplerate: 24000,
      channelConfig: '1',
    });
    // The codec string comes from the AudioSpecificConfig, not from what the config claims.
    expect(audioTrackFromDecoderConfig(aac(description, 'mp4a.40.2')).codec).toBe('mp4a.40.5');
  });

  it('falls back to stereo for explicit HE-AAC v2, whose parametric stereo widens a mono core', () => {
    const description = asc([29, 5], [6, 4], [1, 4], [3, 4], [2, 5]);
    const track = audioTrackFromDecoderConfig(aac(description, 'mp4a.40.29', 0, 0));
    expect(track).toEqual({ codec: 'mp4a.40.29', samplerate: 48000, channelConfig: '2', initData: description });
  });

  it('reads the core object type of explicit SBR and PS, refusing 0 and a truncated one', () => {
    // SBR, extension rate 48 kHz, core object type 0.
    expect(() => aacCodecString(Uint8Array.from(Buffer.from('2b1180', 'hex')))).toThrow(/core object type 0/);
    expect(() => audioTrackFromDecoderConfig(aac(asc([5, 5], [6, 4], [2, 4], [3, 4], [0, 5])))).toThrow(
      /core object type 0/,
    );
    // An escaped core object type that stops short.
    expect(() => aacCodecString(asc([5, 5], [6, 4], [2, 4], [3, 4], [31, 5]))).toThrow(/truncated/);
    // ER BSAC (22) under SBR carries a 4-bit extension channel configuration, which must be present.
    expect(aacCodecString(asc([5, 5], [6, 4], [2, 4], [3, 4], [22, 5], [2, 4]))).toBe('mp4a.40.5');
    expect(() => aacCodecString(Uint8Array.from(Buffer.from('2b11d8', 'hex')))).toThrow(/truncated/);
  });

  it('falls back to the core sample rate for an implicit SBR (object type 2)', () => {
    const track = audioTrackFromDecoderConfig(aac(asc([2, 5], [6, 4], [2, 4]), 'mp4a.40.2', 0, 0));
    expect(track.samplerate).toBe(24000);
    expect(track.channelConfig).toBe('2');
  });

  it('reads an escaped object type (31, then 6 more bits: 32 + n)', () => {
    const description = asc([31, 5], [9, 6], [4, 4], [2, 4]);
    expect(aacCodecString(description)).toBe('mp4a.40.41');
    const track = audioTrackFromDecoderConfig(aac(description, 'mp4a.40.41', 0, 0));
    expect(track).toMatchObject({ codec: 'mp4a.40.41', samplerate: 44100, channelConfig: '2' });
  });

  it('reads an explicit 24-bit sample rate (index 15)', () => {
    const description = asc([2, 5], [15, 4], [37800, 24], [1, 4]);
    expect(description).toHaveLength(5);
    const track = audioTrackFromDecoderConfig(aac(description, 'mp4a.40.2', 0, 0));
    expect(track).toMatchObject({ codec: 'mp4a.40.2', samplerate: 37800, channelConfig: '1' });
  });

  it('derives the channel count from the channel configuration', () => {
    const counts = [1, 2, 3, 4, 5, 6, 8];
    for (const [i, count] of counts.entries()) {
      const track = audioTrackFromDecoderConfig(aac(asc([2, 5], [3, 4], [i + 1, 4]), 'mp4a.40.2', 48000, 0));
      expect(track.channelConfig, `configuration ${i + 1}`).toBe(String(count));
    }
  });

  it('refuses a channel configuration that names no channel count when the config has none', () => {
    const fromProgramConfig = asc([2, 5], [3, 4], [0, 4]);
    expect(() => audioTrackFromDecoderConfig(aac(fromProgramConfig, 'mp4a.40.2', 48000, 0))).toThrow(/channel count/);
    expect(audioTrackFromDecoderConfig(aac(fromProgramConfig, 'mp4a.40.2', 48000, 6)).channelConfig).toBe('6');
  });

  it('refuses a reserved sampling frequency index', () => {
    for (const index of [13, 14]) {
      const description = asc([2, 5], [index, 4], [2, 4]);
      expect(() => aacCodecString(description), `index ${index}`).toThrow(/reserved/);
      expect(() => audioTrackFromDecoderConfig(aac(description))).toThrow(/reserved/);
    }
    // The extension rate of explicit SBR has the same rule.
    expect(() => aacCodecString(asc([5, 5], [6, 4], [2, 4], [13, 4], [2, 5]))).toThrow(/reserved/);
  });

  it('refuses a truncated AudioSpecificConfig and object type 0', () => {
    expect(() => aacCodecString(Uint8Array.of(0x11))).toThrow(/truncated/);
    expect(() => aacCodecString(new Uint8Array())).toThrow(/truncated/);
    expect(() => audioTrackFromDecoderConfig(aac(Uint8Array.of(0x11)))).toThrow(/truncated/);
    expect(() => aacCodecString(asc([31, 5], [9, 6]))).toThrow(/truncated/);
    // Explicit SBR without its extension fields.
    expect(() => aacCodecString(Uint8Array.of(0x2b, 0x11))).toThrow(/truncated/);
    expect(() => aacCodecString(asc([0, 5], [3, 4], [2, 4]))).toThrow(/object type 0/);
  });

  it('refuses AAC without a description (ADTS) and codecs it does not map', () => {
    expect(() => audioTrackFromDecoderConfig(aac(undefined))).toThrow(/ADTS/);
    expect(() => audioTrackFromDecoderConfig(aac(new Uint8Array()))).toThrow(/ADTS/);
    for (const codec of ['mp4a.69', 'mp4a.6B', 'ac-3', 'aac', 'mp3', 'flac']) {
      expect(() => audioTrackFromDecoderConfig(aac(ASC, codec)), codec).toThrow(/supports Opus and AAC/);
    }
  });

  it('copies the description: changing it afterwards leaves the init data alone', () => {
    const description = ASC.slice();
    const track = audioTrackFromDecoderConfig(aac(description));
    expect(track.initData).toEqual(ASC);
    expect(track.initData).not.toBe(description);
    description.fill(0);
    expect(track.initData).toEqual(ASC);
  });

  it('still maps Opus as before', () => {
    expect(audioTrackFromDecoderConfig({ codec: 'opus', sampleRate: 24000, numberOfChannels: 1 })).toEqual({
      codec: 'opus',
      samplerate: 48000,
      channelConfig: '1',
    });
  });
});

describe('the catalog of an HEVC and AAC file', () => {
  it.each(EXPECTED)('round-trips $name through buildMsfCatalog and parseMsfCatalog', async ({ name, codec }) => {
    await withFixture(name, async ({ video, audio, hvcc }) => {
      const videoInfo = await videoTrackFromInputTrack(video, { framerate: 10 });
      const audioInfo = await audioTrackFromInputTrack(audio);
      const namespace = ['demo', 'hevc'];
      const bytes = buildMsfCatalog({
        namespace,
        video: { ...videoInfo, name: 'video' },
        audio: { ...audioInfo, name: 'audio' },
      });
      const text = new TextDecoder().decode(bytes);
      expect(text).not.toContain('bitDepth');
      expect(text).not.toContain('colorSpace');
      const parsed = parseMsfCatalog(bytes, { catalogNamespace: namespace });
      expect(parsed.tracks.map((track) => track.name)).toEqual(['video', 'audio']);
      const [parsedVideo, parsedAudio] = parsed.tracks;
      expect(parsedVideo).toMatchObject({ role: 'video', codec, width: 64, height: 64, framerate: 10 });
      expect(parsedVideo?.initData).toEqual(hvcc);
      expect(parsedAudio).toMatchObject({ role: 'audio', codec: 'mp4a.40.2', samplerate: 48000, channelConfig: '2' });
      expect(parsedAudio?.initData).toEqual(ASC);
      expect(hex(parsedAudio?.initData)).toBe('119056e500');
      expect(audioDecoderConfigFromTrack(parsedAudio!)).toEqual({
        codec: 'mp4a.40.2',
        sampleRate: 48000,
        numberOfChannels: 2,
        description: ASC,
      });
    });
  });

  it('keeps the hev1 prefix in the catalog entry of the hev1 file', async () => {
    await withFixture(HEV1, async ({ video }) => {
      const info = await videoTrackFromInputTrack(video);
      const bytes = buildMsfCatalog({ namespace: ['n'], video: info });
      const [track] = parseMsfCatalog(bytes, { catalogNamespace: ['n'] }).tracks;
      expect(track?.codec).toBe('hev1.2.4.L30.90');
      // The catalog states the framerate only when the caller knew it.
      expect(track?.framerate).toBeUndefined();
    });
  });
});
