import {
  audioTrackFromDecoderConfig,
  avcCodecString,
  buildMsfCatalog,
  chunkToLocFrame,
  correctAvcLevel,
  LOC_AUDIO_CONFIG,
  LOC_TIMESTAMP,
  LOC_VIDEO_CONFIG,
  videoTrackFromDecoderConfig,
} from '@caprid/moq-media';
import { describe, expect, it } from 'vitest';

const avcc = Uint8Array.from(Buffer.from('0142c014ffe1000a6742c014da05067e784001000468ce3c80', 'hex'));
const config = { codec: 'avc1.42001F', codedWidth: 320, codedHeight: 180, description: avcc };

it.each(['view', 'buffer', 'shared'] as const)('copies the exact decoder description bytes from a %s', (kind) => {
  const backing = kind === 'shared' ? new SharedArrayBuffer(avcc.length + 4) : new ArrayBuffer(avcc.length + 4);
  new Uint8Array(backing).set(avcc, 2);
  const description = kind === 'buffer' ? avcc.slice().buffer : new DataView(backing, 2, avcc.length);
  const video = videoTrackFromDecoderConfig({ ...config, codec: 'avc3.000000', description });
  expect(video.initData).toEqual(avcc);
  expect(video.codec).toBe('avc3.42C014');
  new Uint8Array(backing).fill(0);
  if (description instanceof ArrayBuffer) new Uint8Array(description).fill(0);
  expect(video.initData).toEqual(avcc);
});

it('rejects Annex B, unsupported codecs, and non-four-byte NAL framing before advertising a track', () => {
  const { description: _, ...annexb } = config;
  expect(() => videoTrackFromDecoderConfig(annexb)).toThrow(/Annex B/);
  expect(() => videoTrackFromDecoderConfig({ ...config, description: new Uint8Array() })).toThrow();
  expect(() => videoTrackFromDecoderConfig({ ...config, codec: 'vp8' })).toThrow(/AVC/);
  const shortLengths = avcc.slice();
  shortLengths[4] = 0xfd;
  expect(() => videoTrackFromDecoderConfig({ ...config, description: shortLengths })).toThrow(/four-byte/);
});

describe('an H.264 level the standard does not define', () => {
  // Chrome on macOS encodes small renditions with level_idc 1; the avcC header and its SPS both carry it.
  const levelOne = Uint8Array.from(Buffer.from('0142c001ffe1000a6742c001da05067e784001000468ce3c80', 'hex'));
  const levelsOf = (record: Uint8Array) => [record[3], record[8 + 3]];

  it('is refused by avcCodecString, naming the level', () => {
    expect(() => avcCodecString(levelOne)).toThrow(/level_idc 1\b/);
  });

  it('is corrected in the codec string at 60 fps, keeping the description exact for the catalog', () => {
    const video = videoTrackFromDecoderConfig({ ...config, codedWidth: 160, codedHeight: 120, description: levelOne });
    expect(video.codec).toBe('avc1.42C00C');
    expect(video.initData).toEqual(levelOne);
  });

  it('is corrected by the catalog for the frame rate a caller spreads in', () => {
    const video = videoTrackFromDecoderConfig({ ...config, codedWidth: 160, codedHeight: 120, description: levelOne });
    const catalog = JSON.parse(
      new TextDecoder().decode(buildMsfCatalog({ namespace: ['ns'], video: { ...video, framerate: 120 } })),
    );
    const initData = Buffer.from(catalog.initDataList[0].data, 'base64');
    expect(catalog.tracks[0].codec).toBe('avc1.42C00D');
    expect(levelsOf(initData)).toEqual([0x0d, 0x0d]);
  });

  it.each([
    [160, 120, 30, 0x0b],
    [160, 120, 15, 0x0a],
    [320, 180, 30, 0x0d],
    [1280, 720, 30, 0x1f],
    [1920, 1080, 60, 0x2a],
  ])('picks the lowest level that fits %sx%s at %s fps', (width, height, framerate, level) => {
    expect(levelsOf(correctAvcLevel(levelOne, { width, height, framerate }))).toEqual([level, level]);
  });

  it('skips level 11 when constraint_set3 makes it mean level 1b', () => {
    const record = levelOne.slice();
    record[2] = record[8 + 2] = 0xd0;
    expect(levelsOf(correctAvcLevel(record, { width: 160, height: 120, framerate: 30 }))).toEqual([0x0c, 0x0c]);
  });

  it('skips level 11 when only an SPS sets constraint_set3', () => {
    const record = levelOne.slice();
    record[8 + 2] = 0xd0;
    expect(levelsOf(correctAvcLevel(record, { width: 160, height: 120, framerate: 30 }))).toEqual([0x0c, 0x0c]);
  });

  it('leaves a Node Buffer it was given untouched', () => {
    const buffer = Buffer.from(levelOne);
    correctAvcLevel(buffer, { width: 160, height: 120, framerate: 30 });
    expect(new Uint8Array(buffer)).toEqual(levelOne);
  });

  it('corrects level 0 and leaves a defined level alone', () => {
    const zero = levelOne.slice();
    zero[3] = zero[8 + 3] = 0;
    expect(levelsOf(correctAvcLevel(zero, { width: 160, height: 120, framerate: 15 }))).toEqual([0x0a, 0x0a]);
    expect(correctAvcLevel(avcc, { width: 7680, height: 4320 })).toBe(avcc);
  });

  it('cannot be corrected by a catalog that states no frame size', () => {
    expect(() => buildMsfCatalog({ namespace: ['ns'], video: { codec: 'avc1', initData: levelOne } })).toThrow(
      /level_idc 1\b/,
    );
  });

  it('throws when no level fits the frame', () => {
    expect(() => correctAvcLevel(levelOne, { width: 16384, height: 16384, framerate: 30 })).toThrow(/16384x16384/);
  });
});

describe('video orientation from a decoder config', () => {
  // The DOM typings lack rotation and flip.
  const withFields = (fields: Record<string, unknown>) => ({ ...config, ...fields }) as VideoDecoderConfig;

  it('leaves rotation and flip out of a config without them', () => {
    const video = videoTrackFromDecoderConfig(config);
    expect('rotation' in video).toBe(false);
    expect('flip' in video).toBe(false);
    expect(video.width).toBe(320);
    expect(video.height).toBe(180);
  });

  it.each([90, 180, 270])('keeps rotation %i', (rotation) => {
    const video = videoTrackFromDecoderConfig(withFields({ rotation }));
    expect(video.rotation).toBe(rotation);
    expect('flip' in video).toBe(false);
    expect(video.width).toBe(320);
    expect(video.height).toBe(180);
  });

  it('leaves out rotation 0 and flip false', () => {
    for (const fields of [{ rotation: 0 }, { flip: false }, { rotation: 0, flip: false }, { rotation: 360 }]) {
      const video = videoTrackFromDecoderConfig(withFields(fields));
      expect('rotation' in video).toBe(false);
      expect('flip' in video).toBe(false);
    }
  });

  it('keeps flip true, alone or with a rotation', () => {
    const alone = videoTrackFromDecoderConfig(withFields({ flip: true }));
    expect(alone.flip).toBe(true);
    expect('rotation' in alone).toBe(false);
    const both = videoTrackFromDecoderConfig(withFields({ rotation: 90, flip: true }));
    expect(both.rotation).toBe(90);
    expect(both.flip).toBe(true);
  });

  it.each([
    [-90, 270],
    [-180, 180],
    [-270, 90],
    [450, 90],
    [360, undefined],
    [-360, undefined],
    [720, undefined],
    [540, 180],
  ])('normalizes rotation %i to %s', (rotation, expected) => {
    expect(videoTrackFromDecoderConfig(withFields({ rotation })).rotation).toBe(expected);
  });

  it('does not report a negative zero as a rotation', () => {
    expect('rotation' in videoTrackFromDecoderConfig(withFields({ rotation: -0 }))).toBe(false);
  });

  it.each([45, 90.5, -45, 91, Number.NaN, Number.POSITIVE_INFINITY, '90', null])('rejects rotation %j', (rotation) => {
    expect(() => videoTrackFromDecoderConfig(withFields({ rotation }))).toThrow(/rotation/);
  });

  it.each(['yes', 1, 0, null, 'true'])('rejects flip %j', (flip) => {
    expect(() => videoTrackFromDecoderConfig(withFields({ flip }))).toThrow(/flip/);
  });

  it('copies the decoder description whatever the orientation', () => {
    expect(videoTrackFromDecoderConfig(withFields({ rotation: 270, flip: true })).initData).toEqual(avcc);
  });
});

it('maps mono Opus decoder configuration', () => {
  const audio = audioTrackFromDecoderConfig({ codec: 'opus', sampleRate: 24000, numberOfChannels: 1 });
  expect(audio).toEqual({ codec: 'opus', samplerate: 48000, channelConfig: '1' });
  expect(() => audioTrackFromDecoderConfig({ codec: 'aac', sampleRate: 48000, numberOfChannels: 2 })).toThrow();
  expect(() => audioTrackFromDecoderConfig({ codec: 'opus', sampleRate: 48000, numberOfChannels: 0 })).toThrow();
});

// Structural WebCodecs chunk: the package must not require a browser runtime to import or call.
function chunk(timestamp: number, type: EncodedVideoChunkType = 'key'): EncodedVideoChunk {
  const bytes = new Uint8Array([0, 0, 0, 2, 0x65, 0x88]);
  return {
    timestamp,
    type,
    duration: 33333,
    byteLength: bytes.length,
    copyTo(destination) {
      const view = ArrayBuffer.isView(destination)
        ? new Uint8Array(destination.buffer, destination.byteOffset, destination.byteLength)
        : new Uint8Array(destination);
      view.set(bytes);
    },
  };
}

it('copies unchanged encoded bytes, preserves microseconds, and attaches config only to key chunks', () => {
  const input = chunk(123456);
  const frame = chunkToLocFrame(input, { videoConfig: avcc });
  expect(frame.payload).toEqual(new Uint8Array([0, 0, 0, 2, 0x65, 0x88]));
  expect(frame.timestampUs).toBe(123456);
  expect(frame.key).toBe(true);
  expect(frame.properties).toContainEqual({ type: LOC_TIMESTAMP, value: 123456 });
  expect(frame.properties).toContainEqual({ type: LOC_VIDEO_CONFIG, value: avcc });
  frame.payload.fill(0);
  expect(chunkToLocFrame(input).payload[4]).toBe(0x65);
  const delta = chunkToLocFrame(chunk(156789, 'delta'), { videoConfig: avcc });
  expect(delta.key).toBe(false);
  expect(delta.properties).toHaveLength(2);
});

it('accepts audio chunks and copies the supplied audio configuration', () => {
  const input: EncodedAudioChunk = chunk(20000);
  const description = new Uint8Array([1, 2]);
  const audio = audioTrackFromDecoderConfig({ codec: 'opus', sampleRate: 48000, numberOfChannels: 2, description });
  const frame = chunkToLocFrame(input, { audioConfig: audio.initData! });
  description.fill(0);
  expect(frame.properties).toContainEqual({ type: LOC_AUDIO_CONFIG, value: new Uint8Array([1, 2]) });
});

it('preserves output order and normalizes negative presentation timestamps only with an explicit offset', () => {
  expect([0, 300000, 100000, 200000].map((pts) => chunkToLocFrame(chunk(pts)).timestampUs)).toEqual([
    0, 300000, 100000, 200000,
  ]);
  expect(() => chunkToLocFrame(chunk(-20000))).toThrow();
  const frame = chunkToLocFrame(chunk(-20000), { timestampOffsetUs: 30000, timescale: 90000 });
  expect(frame.timestampUs).toBe(10000);
  expect(frame.properties[0]).toEqual({ type: LOC_TIMESTAMP, value: 900 });
  expect(() => chunkToLocFrame(chunk(0.5), { timestampOffsetUs: 0.5 })).toThrow();
  expect(() => chunkToLocFrame(chunk(0.5))).toThrow();
  expect(() => chunkToLocFrame(chunk(Number.MAX_SAFE_INTEGER), { timestampOffsetUs: 1 })).toThrow();
});
