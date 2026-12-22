/**
 * `roomEndpoint`: the cases come from spec/vectors/room-endpoint.json and run in every SDK, per
 * "Room-rooted endpoints" in spec/behavior.md; the local cases hold what JSON cannot carry.
 */
import { readFile } from 'node:fs/promises';
import { describe, expect, it } from 'vitest';
import { DEFAULT_ENDPOINT, roomEndpoint } from '../src/index.js';
import { endpointUrl } from '../src/room-endpoint.js';

type ErrorKind = 'type' | 'range';
interface RoomEndpointCase {
  name: string;
  endpoint: unknown;
  room: unknown;
  expected?: string;
  error?: ErrorKind;
}
const vectors = JSON.parse(
  await readFile(new URL('../../spec/vectors/room-endpoint.json', import.meta.url), 'utf8'),
) as { cases: RoomEndpointCase[] };
const endpointPaths = JSON.parse(
  await readFile(new URL('../../spec/vectors/endpoint-path.json', import.meta.url), 'utf8'),
) as { cases: { name: string; url: string; expected: string }[] };
const ERROR_CLASS: Record<ErrorKind, ErrorConstructor> = { type: TypeError, range: RangeError };
const build = (endpoint: unknown, room: unknown) => roomEndpoint(endpoint as string, room as readonly string[]);

describe('spec/vectors/room-endpoint.json', () => {
  it.each(vectors.cases.filter((item) => item.error === undefined))('$name', ({ endpoint, room, expected }) => {
    expect(build(endpoint, room)).toBe(expected);
  });

  it.each(vectors.cases.filter((item) => item.error !== undefined))('$name is refused', ({ endpoint, room, error }) => {
    expect(() => build(endpoint, room)).toThrow(ERROR_CLASS[error as ErrorKind]);
  });
});

describe('spec/vectors/endpoint-path.json', () => {
  it.each(endpointPaths.cases)('$name', ({ url, expected }) => {
    expect(endpointUrl(url).href).toBe(expected);
  });
});

describe('roomEndpoint', () => {
  it('roots the default endpoint when given only a room', () => {
    expect(roomEndpoint(['acme', 'rooms', '42'])).toBe('https://relay.mux.global/acme/rooms/42');
    expect(roomEndpoint(['acme'])).toBe(roomEndpoint(DEFAULT_ENDPOINT, ['acme']));
  });

  it('checks a room given alone as it checks one given with an endpoint', () => {
    expect(() => roomEndpoint(['acme', 'a b'])).toThrow(/Room field 1/);
    expect(() => roomEndpoint([])).toThrow(TypeError);
  });

  it('names the refused field and points at the bare host', () => {
    expect(() => roomEndpoint('https://relay.example', ['acme', 'a b'])).toThrow(/Room field 1 \("a b"\).*bare host/);
    expect(() => roomEndpoint('https://relay.example', ['..'])).toThrow(/Room field 0 is "\.\."/);
  });

  it('refuses a sparse room as a type error, as the namespace rule does', () => {
    // biome-ignore lint/suspicious/noSparseArray: the hole is the case under test.
    expect(() => build('https://relay.example', ['acme', , 'rooms'])).toThrow(TypeError);
  });

  it('does not change the room it was given', () => {
    const room = ['acme', 'rooms'];
    roomEndpoint('https://relay.example', room);
    expect(room).toEqual(['acme', 'rooms']);
  });
});
