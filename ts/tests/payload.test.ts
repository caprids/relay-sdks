import { runInNewContext } from 'node:vm';
import { describe, expect, it } from 'vitest';
import { readJSON, readText } from '../src/index.js';
import { encodeJSON } from '../src/payload.js';

const object = (text: string) => ({ payload: new TextEncoder().encode(text) });

describe('payload readers', () => {
  it('decodes only the payload view and preserves the input', () => {
    const bytes = new Uint8Array([0xff, 65, 0xff]);
    expect(readText({ payload: bytes.subarray(1, 2) })).toBe('A');
    expect(bytes).toEqual(new Uint8Array([0xff, 65, 0xff]));
    expect(readText(object('\uFEFFhello'))).toBe('\uFEFFhello');
  });

  it.each([[0xff], [0xc3], [0xed, 0xa0, 0x80]])('rejects malformed UTF-8 %j', (...bytes) => {
    const input = { payload: new Uint8Array(bytes) };
    expect(() => readText(input)).toThrow(TypeError);
    expect(() => readJSON(input)).toThrow(TypeError);
    expect(readText(object('valid'))).toBe('valid');
  });

  it.each(['', '{', 'undefined', 'NaN', 'Infinity', '{"x":1,}', '\uFEFFnull'])('rejects invalid JSON %j', (text) =>
    expect(() => readJSON(object(text))).toThrow(SyntaxError),
  );

  it.each([null, false, 0, '', [1, 2], { text: '世界 🌍' }].map((value) => ({ value })))(
    'reads JSON values $value',
    ({ value }) => {
      expect(readJSON(object(JSON.stringify(value)))).toEqual(value);
    },
  );
});

describe('encodeJSON', () => {
  const text = (value: unknown) => new TextDecoder().decode(encodeJSON(value));
  const shared = { n: 1 };

  it.each<[string, unknown, string]>([
    ['NaN', Number.NaN, 'NaN'],
    ['Infinity', { v: Number.POSITIVE_INFINITY }, 'Infinity at v'],
    ['-Infinity', [0, Number.NEGATIVE_INFINITY], '-Infinity at [1]'],
    ['a boxed NaN', { v: new Object(Number.NaN) }, 'NaN at v'],
    ['a Map', new Map([['a', 1]]), 'a Map'],
    ['an empty Map', { v: new Map() }, 'a Map at v'],
    ['a Map with its own fields', { v: Object.assign(new Map([['a', 1]]), { name: 'x' }) }, 'a Map at v'],
    ['a Set', { v: [new Set([1])] }, 'a Set at v[0]'],
    ["another realm's Map", { v: runInNewContext('new Map([[1, 2]])') }, 'a Map at v'],
    ["another realm's Set", { v: runInNewContext('new Set([1])') }, 'a Set at v'],
    ["another realm's boxed NaN", { v: runInNewContext('new Number(NaN)') }, 'NaN at v'],
    ['a Proxy of a Map', { v: new Proxy(new Map([['a', 1]]), {}) }, 'a Map at v'],
    ['a Proxy of a Set', { v: new Proxy(new Set([1]), {}) }, 'a Set at v'],
    ['a NaN from toJSON', { v: { toJSON: () => ({ n: Number.NaN }) } }, 'NaN at v.n'],
    ['a value after siblings', { a: { b: [1, { c: 2 }] }, d: [{ e: 1 }, { 'f g': Number.NaN }] }, 'NaN at d[1]["f g"]'],
    ['a value beside a shared object', { a: shared, b: { c: shared, d: Number.NaN } }, 'NaN at b.d'],
  ])('refuses %s and says where it is', (_, value, where) => {
    let error: unknown;
    try {
      encodeJSON(value);
    } catch (caught) {
      error = caught;
    }
    expect(error).toBeInstanceOf(TypeError);
    expect((error as TypeError).message).toMatch(/^Value cannot be serialized as JSON: /);
    expect((error as TypeError).message.split(': ')[1]?.split(';')[0]).toBe(where);
  });

  it('writes every other value as JSON.stringify does', () => {
    class Tags extends Map<string, number> {
      toJSON() {
        return Object.fromEntries(this);
      }
    }
    const values: unknown[] = [
      null,
      -0,
      1e21,
      Number.MAX_VALUE,
      '\ud800 世界',
      [undefined, () => {}, Symbol('s'), null],
      new Array(2),
      { skipped: undefined, kept: null, nested: { empty: {}, list: [] }, '': 0, 2: 'b', 1: 'a' },
      { at: new Date(0), invalid: new Date(Number.NaN), tags: new Tags([['a', 1]]), boxed: new Object(5) },
      { a: shared, b: [shared, shared] },
      { [Symbol.toStringTag]: 'Number', x: 1 },
      { [Symbol.toStringTag]: 'Map', x: 1 },
      { [Symbol.toStringTag]: 'Set', x: 1 },
      Object.assign(Object.create(Number.prototype), { x: 1, valueOf: () => 42 }),
      runInNewContext('({ at: new Date(0), list: [1, { n: new Number(2) }] })'),
      new Uint8Array([1, 2]),
      Object.assign(Object.create(null), { x: 1 }),
    ];
    for (const value of values) expect(text(value)).toBe(JSON.stringify(value));
  });

  it('converts a boxed number once', () => {
    let calls = 0;
    const boxed = Object.assign(new Object(0) as object, { valueOf: () => (++calls === 1 ? 42 : Number.NaN) });
    expect(text({ v: boxed })).toBe('{"v":42}');
    // JSON.stringify refuses a BigInt here, where Number() would round it.
    expect(() => encodeJSON(Object.assign(new Object(0) as object, { valueOf: () => 1n }))).toThrow(TypeError);
  });

  it('calls toJSON once per value', () => {
    let calls = 0;
    expect(text({ v: { toJSON: () => ++calls } })).toBe('{"v":1}');
    expect(calls).toBe(1);
  });
});
