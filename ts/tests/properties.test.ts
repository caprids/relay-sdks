/** Typed property constructors and readers (spec/behavior.md, "Typed properties"). */
import * as media from '@caprid/moq-media';
import { describe, expect, expectTypeOf, it } from 'vitest';
import {
  bytesProperty,
  DEFAULT_PUBLISHER_PRIORITY,
  intProperty,
  type KeyValuePair,
  OBJECT_DELIVERY_TIMEOUT,
  type PublishProperty,
  prop,
  publisherPriorityOf,
  SUBGROUP_DELIVERY_TIMEOUT,
} from '../src/index.js';
import { mediaTrackProperties } from '../src/media.js';

describe('prop', () => {
  it('builds an integer property under an even type', () => {
    expect(prop.int(OBJECT_DELIVERY_TIMEOUT, 500)).toEqual({ type: 0x02, value: 500 });
    expect(prop.int(SUBGROUP_DELIVERY_TIMEOUT, 0)).toEqual({ type: 0x06, value: 0 });
  });

  it('builds a byte property under an odd type from a copy of the bytes the view spans', () => {
    const backing = new Uint8Array([9, 1, 2, 9]);
    const property = prop.bytes(media.LOC_VIDEO_CONFIG, new DataView(backing.buffer, 1, 2));
    backing[1] = 7;
    expect(property).toEqual({ type: 0x0d, value: new Uint8Array([1, 2]) });
  });

  it('refuses the wrong parity, naming the other constructor', () => {
    expect(() => prop.int(0x0d, 1)).toThrow(/0x0D is odd, so it carries bytes: use prop\.bytes/);
    expect(() => prop.bytes(media.LOC_TIMESTAMP, new Uint8Array(1))).toThrow(
      /0x10 is even, so it carries an integer: use prop\.int/,
    );
  });

  it('refuses the values the property lists refuse, with the same error types', () => {
    expect(() => prop.int(-2, 1)).toThrow(TypeError);
    expect(() => prop.int(0x02, -1)).toThrow(TypeError);
    expect(() => prop.int(0x02, 1.5)).toThrow(TypeError);
    expect(() => prop.bytes(0x0d, new Uint8Array(0x10000))).toThrow(RangeError);
  });

  it('is typed so that each constructor takes only its own value form', () => {
    // @ts-expect-error an integer property takes a number, not bytes.
    expect(() => prop.int(0x10, new Uint8Array([1]))).toThrow(TypeError);
    // @ts-expect-error a byte property takes an ArrayBufferView, not a number.
    expect(() => prop.bytes(0x0d, 1)).toThrow(TypeError);
    expectTypeOf(prop.int(0x10, 1)).toEqualTypeOf<KeyValuePair>();
    expectTypeOf(prop.bytes(0x0d, new Uint8Array())).toExtend<PublishProperty>();
  });
});

describe('property readers', () => {
  const pairs: KeyValuePair[] = [
    { type: 0x0d, value: new Uint8Array([1]) },
    { type: 0x10, value: 42 },
    { type: 0x10, value: 43 },
  ];

  it('return the first value of the type in its own form', () => {
    expect(intProperty(pairs, 0x10)).toBe(42);
    expect(bytesProperty(pairs, 0x0d)).toEqual(new Uint8Array([1]));
    expect(intProperty(pairs, 0x02)).toBeUndefined();
    expect(bytesProperty(pairs, 0x0f)).toBeUndefined();
    expectTypeOf(intProperty(pairs, 0x10)).toEqualTypeOf<number | undefined>();
    expectTypeOf(bytesProperty(pairs, 0x0d)).toEqualTypeOf<Uint8Array | undefined>();
  });

  it('skip a hand-built pair whose value has the other form', () => {
    const wrong = [
      { type: 0x10, value: new Uint8Array([1]) },
      { type: 0x0d, value: 7 },
      { type: 0x10, value: 5 },
    ];
    expect(intProperty(wrong, 0x10)).toBe(5);
    expect(bytesProperty(wrong as KeyValuePair[], 0x0d)).toBeUndefined();
  });

  it("read a track's Default Publisher Priority", () => {
    expect(DEFAULT_PUBLISHER_PRIORITY).toBe(0x0e);
    expect(publisherPriorityOf(mediaTrackProperties('audio'))).toBe(16);
    expect(publisherPriorityOf([prop.int(DEFAULT_PUBLISHER_PRIORITY, 200)])).toBe(200);
    expect(publisherPriorityOf([])).toBeUndefined();
  });

  it('read LOC Timescale and Video Config', () => {
    const properties = media.locProperties(1_000, { timescale: 90_000, videoConfig: new Uint8Array([1, 2]) });
    expect(media.locTimescale(properties)).toBe(90_000);
    expect(media.locVideoConfig(properties)).toEqual(new Uint8Array([1, 2]));
    expect(media.locVideoConfig(media.locProperties(1_000))).toBeUndefined();
    expect(media.locTimescale([{ type: media.LOC_TIMESCALE, value: 0 }, ...media.locTrackProperties(48_000)])).toBe(
      48_000,
    );
    expect(media.locTimescale([])).toBeUndefined();
  });
});
