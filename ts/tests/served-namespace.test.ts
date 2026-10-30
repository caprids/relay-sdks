import { afterEach, describe, expect, it, vi } from 'vitest';
import { StreamReader } from '../packages/moq-core/src/protocol/bytes.js';
import {
  type ControlMessage,
  encodeFetch,
  encodeSetup,
  encodeSubscribeNamespace,
  type Location,
  type MessageParameters,
  REQUEST_ERROR_CODE,
} from '../packages/moq-core/src/protocol/control-messages.js';
import {
  type FetchStreamEntry,
  readFetchEntries,
  readFetchHeader,
  STREAM_TYPE,
} from '../packages/moq-core/src/protocol/object-stream.js';
import { openRawRequest, type RawRequest, rawSubscribe } from '../packages/moq-core/src/tests/helpers/raw-peer.js';
import { createTransportPair } from '../packages/moq-core/src/tests/helpers/transport-pair.js';
import {
  connectRelayPublisher,
  type RelayServedNamespace,
  type StoredObject,
  type StoredObjectRequest,
  type StoredTrackDefinition,
  type StoredTrackRequest,
} from '../src/index.js';

const namespace = ['live', 'recording'];
const url = 'https://relay.example.com/moq';
/** The last stored object of every served track: 4 groups, 3 objects each. */
const LARGEST: Location = { group: 3, object: 2 };
const OBJECTS_PER_GROUP = 3;
const TRACK_PROPERTY = { type: 0x02, value: 90_000 };

const cleanup: (() => void | Promise<void>)[] = [];

afterEach(async () => {
  for (const dispose of cleanup.splice(0).reverse()) await dispose();
});

/** Payload and properties of one stored object, derived from its Location so a mix-up shows. */
function objectAt(group: number, object: number): StoredObject {
  return {
    objectId: object,
    payload: new Uint8Array([group, object, 0xaa, 0x55, group + object]),
    // In ascending type order, which is how properties go on the wire.
    properties: [
      { type: 0x03, value: new Uint8Array([group, object]) },
      { type: 0x10, value: 1_000_000 + group * 100 + object },
    ],
  };
}

async function readGroup(request: StoredObjectRequest): Promise<StoredObject[]> {
  const objects: StoredObject[] = [];
  if (request.group > LARGEST.group) return objects;
  for (let object = request.startObject; object < OBJECTS_PER_GROUP; object += 1) {
    if (request.endObject !== undefined && object > request.endObject) break;
    objects.push(objectAt(request.group, object));
  }
  return objects;
}

/** What a resolver answers for a track it finds. */
function definition(overrides: Partial<StoredTrackDefinition> = {}): StoredTrackDefinition {
  return { trackProperties: [TRACK_PROPERTY], largestObject: LARGEST, readObjects: readGroup, ...overrides };
}

/** A recorded resolver answering `answer`, a found track unless it says otherwise. */
function resolver(
  answer: (request: StoredTrackRequest) => ReturnType<typeof definition> | unknown = () => definition(),
) {
  return vi.fn((request: StoredTrackRequest) => answer(request) as StoredTrackDefinition | null | undefined);
}

type Resolver = ReturnType<typeof resolver>;

const requestsOf = (resolve: Resolver) =>
  resolve.mock.calls.map(([{ path, track, kind }]) => ({ path: [...path], track, kind }));

// ---------------------------------------------------------------------------
// The relay: a raw peer on the other end of an in-memory transport
// ---------------------------------------------------------------------------

function concat(chunks: Uint8Array[]): Uint8Array {
  const bytes = new Uint8Array(chunks.reduce((length, chunk) => length + chunk.length, 0));
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.length;
  }
  return bytes;
}

function readableOf(bytes: Uint8Array): ReadableStream<Uint8Array> {
  return new ReadableStream<Uint8Array>({
    start(controller) {
      controller.enqueue(bytes);
      controller.close();
    },
  });
}

interface IncomingStream {
  bytes(): Uint8Array;
  /** False until the publisher finished or reset the stream. */
  settled(): boolean;
}

function collect(readable: ReadableStream<Uint8Array>): IncomingStream {
  const chunks: Uint8Array[] = [];
  let settled = false;
  void (async () => {
    const reader = readable.getReader();
    try {
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        chunks.push(value);
      }
    } catch {
      // A reset ends the stream with what came before it.
    }
    settled = true;
  })();
  return { bytes: () => concat(chunks), settled: () => settled };
}

/** A publisher connected to a scripted relay that solicits the namespace, subscribes and fetches. */
async function connectRelay() {
  const pair = createTransportPair();
  const control = await pair.server.createUnidirectionalStream();
  await control.getWriter().write(encodeSetup([]));

  const publisher = await connectRelayPublisher({
    url,
    namespace,
    createTransport: () => ({ transport: pair.client, ready: Promise.resolve() }),
  });
  cleanup.push(() => publisher.close());

  const incoming: IncomingStream[] = [];
  const uni = pair.server.incomingUnidirectionalStreams.getReader();
  void (async () => {
    while (true) {
      const { done, value } = await uni.read();
      if (done) break;
      incoming.push(collect(value));
    }
  })().catch(() => {});
  cleanup.push(() => uni.cancel().catch(() => {}));

  let nextRequestId = 1;
  const requestId = () => {
    const id = nextRequestId;
    nextRequestId += 2;
    return id;
  };

  /** Wait for the fetch stream that answers `id` to finish, and decode it. */
  const fetchStream = async (id: number) => {
    let found: { entries: FetchStreamEntry[] } | undefined;
    await vi.waitFor(async () => {
      for (const stream of incoming) {
        if (!stream.settled()) continue;
        const reader = new StreamReader(readableOf(stream.bytes()));
        const decoded = await (async () => {
          if ((await reader.readVarint()) !== STREAM_TYPE.FETCH_HEADER) return undefined;
          const header = await readFetchHeader(reader);
          const entries: FetchStreamEntry[] = [];
          for await (const entry of readFetchEntries(reader, 'ascending')) entries.push(entry);
          return { requestId: header.requestId, entries };
        })().catch(() => undefined);
        if (decoded?.requestId === id) {
          found = decoded;
          return;
        }
      }
      throw new Error(`no finished fetch stream for request ${id}`);
    });
    return found!;
  };

  async function fetch(parameters: MessageParameters, track: string, trackNamespace: readonly string[]) {
    const id = requestId();
    const request = await openRawRequest(
      pair.server,
      encodeFetch({ requestId: id, trackNamespace: [...trackNamespace], trackName: track, parameters }),
    );
    return { id, request };
  }

  return {
    pair,
    publisher,
    incoming,
    /** SUBSCRIBE_NAMESPACE, as moq-relay sends it right after SETUP. */
    solicit: () =>
      openRawRequest(
        pair.server,
        encodeSubscribeNamespace({ requestId: requestId(), trackNamespacePrefix: namespace }),
      ),
    /** A SUBSCRIBE for `track` under `path` beneath the publisher's namespace. */
    subscribe: (track: string, path: readonly string[] = []) =>
      rawSubscribe(pair.server, [...namespace, ...path], track, requestId()),
    /** A FETCH for one whole group of `track` under `path` beneath the publisher's namespace. */
    fetchGroup: (group: number, track: string, path: readonly string[] = []) =>
      fetch({ locationFilter: { type: 'absolute', start: { group, object: 0 }, endGroupDelta: 0 } }, track, [
        ...namespace,
        ...path,
      ]),
    /** A FETCH for a namespace given in full. */
    fetchIn: (trackNamespace: readonly string[], track: string) => fetch({}, track, trackNamespace),
    fetchStream,
    settled: (request: RawRequest) => vi.waitFor(() => expect(request.ended()).toBe(true)),
  };
}

type Relay = Awaited<ReturnType<typeof connectRelay>>;

const kinds = (messages: readonly ControlMessage[]) => messages.map((message) => message.kind);

/** Send a FETCH for a group of `track` and give the one message the publisher answered on its request stream. */
async function firstAnswer(relay: Relay, track: string, path: readonly string[] = []): Promise<ControlMessage> {
  const { request } = await relay.fetchGroup(1, track, path);
  await relay.settled(request);
  expect(request.failure()).toBeUndefined();
  return request.received[0]!;
}

const doesNotExist = { kind: 'request-error', errorCode: REQUEST_ERROR_CODE.DOES_NOT_EXIST };
const internalError = { kind: 'request-error', errorCode: REQUEST_ERROR_CODE.INTERNAL_ERROR };

describe('serveNamespace', () => {
  describe('what resolve is asked', () => {
    it('gets the path beneath the publisher namespace and the prefix, the track and the kind of the request', async () => {
      const relay = await connectRelay();
      const resolve = resolver();
      relay.publisher.serveNamespace({ prefix: ['recordings'], resolve });

      expect(await firstAnswer(relay, 'video', ['recordings', '2026', 'june'])).toMatchObject({ kind: 'fetch-ok' });

      expect(requestsOf(resolve)).toEqual([{ path: ['2026', 'june'], track: 'video', kind: 'fetch' }]);
      expect(resolve.mock.calls[0]![0].signal).toBeInstanceOf(AbortSignal);
      expect(resolve.mock.calls[0]![0].signal.aborted).toBe(false);
    });

    it('gets an empty path for a request naming exactly the prefix', async () => {
      const relay = await connectRelay();
      const resolve = resolver();
      relay.publisher.serveNamespace({ prefix: ['recordings', 'archive'], resolve });

      expect(await firstAnswer(relay, 'catalog', ['recordings', 'archive'])).toMatchObject({ kind: 'fetch-ok' });

      expect(requestsOf(resolve)).toEqual([{ path: [], track: 'catalog', kind: 'fetch' }]);
    });

    it('serves everything beneath the publisher namespace by default, its own namespace included', async () => {
      const relay = await connectRelay();
      const resolve = resolver();
      const served: RelayServedNamespace = relay.publisher.serveNamespace({ resolve });

      expect(served.prefix).toEqual([]);
      expect(await firstAnswer(relay, 'direct')).toMatchObject({ kind: 'fetch-ok' });
      expect(await firstAnswer(relay, 'deep', ['a', 'b', 'c'])).toMatchObject({ kind: 'fetch-ok' });

      expect(requestsOf(resolve)).toEqual([
        { path: [], track: 'direct', kind: 'fetch' },
        { path: ['a', 'b', 'c'], track: 'deep', kind: 'fetch' },
      ]);
    });

    it('names the kind of a SUBSCRIBE', async () => {
      const relay = await connectRelay();
      const resolve = resolver();
      relay.publisher.serveNamespace({ prefix: ['recordings'], resolve });

      const subscription = await relay.subscribe('video', ['recordings', 'x']);
      await vi.waitFor(() => expect(subscription.received.length).toBeGreaterThan(0));

      expect(subscription.received[0]).toMatchObject({
        kind: 'subscribe-ok',
        parameters: { largestObject: LARGEST },
        trackProperties: [TRACK_PROPERTY],
      });
      expect(requestsOf(resolve)).toEqual([{ path: ['x'], track: 'video', kind: 'subscribe' }]);
    });

    it('is not asked about a namespace outside the publisher namespace and the prefix', async () => {
      const relay = await connectRelay();
      const resolve = resolver();
      relay.publisher.serveNamespace({ prefix: ['recordings'], resolve });

      // The publisher's own namespace, a sibling of the prefix, and a namespace that merely starts like the prefix.
      for (const path of [[], ['other'], ['recording'], ['recordings2']]) {
        expect(await firstAnswer(relay, 'video', path)).toMatchObject({
          kind: 'request-error',
          errorCode: REQUEST_ERROR_CODE.NOT_SUPPORTED,
        });
      }

      const request = await relay.fetchIn(['elsewhere', 'recordings'], 'video');
      await relay.settled(request.request);
      expect(request.request.received).toMatchObject([{ errorCode: REQUEST_ERROR_CODE.NOT_SUPPORTED }]);

      const subscription = await relay.subscribe('video', ['other']);
      await relay.settled(subscription);
      expect(subscription.received).toMatchObject([doesNotExist]);
      expect(resolve).not.toHaveBeenCalled();
    });

    it('answers a registered track before it asks resolve', async () => {
      const relay = await connectRelay();
      const resolve = resolver();
      relay.publisher.serveNamespace({ resolve });
      relay.publisher.registerStoredTrack({
        track: 'registered',
        largestObject: { group: 1, object: 0 },
        readObjects: readGroup,
      });

      const { request } = await relay.fetchGroup(1, 'registered');
      await relay.settled(request);
      expect(request.received).toMatchObject([{ kind: 'fetch-ok', endLocation: { group: 1, object: 0 } }]);
      expect(resolve).not.toHaveBeenCalled();
    });
  });

  describe('what a found track serves', () => {
    it('answers a FETCH with FETCH_OK and the stored objects, byte for byte, with their properties', async () => {
      const relay = await connectRelay();
      relay.publisher.serveNamespace({ prefix: ['recordings'], resolve: () => definition() });

      const { id, request } = await relay.fetchGroup(2, 'video', ['recordings', 'a']);
      await relay.settled(request);
      expect(request.failure()).toBeUndefined();
      expect(request.received).toMatchObject([
        {
          kind: 'fetch-ok',
          endOfTrack: false,
          endLocation: { group: 2, object: OBJECTS_PER_GROUP - 1 },
          trackProperties: [TRACK_PROPERTY],
        },
      ]);

      const fetched = await relay.fetchStream(id);
      expect(fetched.entries).toHaveLength(OBJECTS_PER_GROUP);
      fetched.entries.forEach((entry, index) => {
        if (entry.kind !== 'object') throw new Error('expected an object');
        const expected = objectAt(2, index);
        expect([entry.groupId, entry.objectId]).toEqual([2, index]);
        expect([...entry.payload]).toEqual([...(expected.payload as Uint8Array)]);
        expect(entry.properties).toEqual(expected.properties);
      });
    });

    it('reports End Of Track by default for a range ending at the largest object, and not when the definition says so', async () => {
      const relay = await connectRelay();
      relay.publisher.serveNamespace({
        resolve: ({ track }) => definition(track === 'continues' ? { endOfTrack: false } : {}),
      });

      expect(await firstAnswerAt(relay, 'ends', LARGEST.group)).toMatchObject({
        kind: 'fetch-ok',
        endOfTrack: true,
        endLocation: LARGEST,
      });
      expect(await firstAnswerAt(relay, 'continues', LARGEST.group)).toMatchObject({
        kind: 'fetch-ok',
        endOfTrack: false,
        endLocation: LARGEST,
      });
    });

    it('serves each track from its own definition', async () => {
      const relay = await connectRelay();
      relay.publisher.serveNamespace({
        resolve: ({ track }) => definition({ largestObject: { group: 1, object: track === 'short' ? 0 : 1 } }),
      });

      expect(await firstAnswerAt(relay, 'short', 0)).toMatchObject({ endLocation: { group: 0, object: 2 } });
      const long = await relay.fetchIn(namespace, 'long');
      await relay.settled(long.request);
      expect(long.request.received).toMatchObject([{ kind: 'fetch-ok', endLocation: { group: 1, object: 1 } }]);
    });

    it('asks resolve once for a track it found and reads it for every later request', async () => {
      const relay = await connectRelay();
      const resolve = resolver();
      relay.publisher.serveNamespace({ resolve });

      for (const group of [0, 1, 2])
        expect(await firstAnswerAt(relay, 'video', group)).toMatchObject({ kind: 'fetch-ok' });

      expect(resolve).toHaveBeenCalledTimes(1);
    });

    it('asks again once the found track has been idle for idleTimeoutMs', async () => {
      const relay = await connectRelay();
      const resolve = resolver();
      relay.publisher.serveNamespace({ resolve, idleTimeoutMs: 100 });

      expect(await firstAnswerAt(relay, 'video', 0)).toMatchObject({ kind: 'fetch-ok' });
      expect(resolve).toHaveBeenCalledTimes(1);
      await new Promise((done) => setTimeout(done, 400));
      expect(await firstAnswerAt(relay, 'video', 0)).toMatchObject({ kind: 'fetch-ok' });
      expect(resolve).toHaveBeenCalledTimes(2);
    });

    it('keeps at most maxTracks found tracks', async () => {
      const relay = await connectRelay();
      const resolve = resolver();
      relay.publisher.serveNamespace({ resolve, maxTracks: 1 });

      await firstAnswerAt(relay, 'a', 0);
      await firstAnswerAt(relay, 'b', 0);
      expect(resolve).toHaveBeenCalledTimes(2);
      await firstAnswerAt(relay, 'b', 0);
      expect(resolve).toHaveBeenCalledTimes(2);
      await firstAnswerAt(relay, 'a', 0);
      expect(resolve).toHaveBeenCalledTimes(3);
    });

    it('lets the announce out, as a first registered track does', async () => {
      const relay = await connectRelay();
      const solicitation = await relay.solicit();
      await vi.waitFor(() => expect(kinds(solicitation.received)).toEqual(['request-ok']));
      await new Promise((done) => setTimeout(done, 20));
      expect(kinds(solicitation.received)).toEqual(['request-ok']);

      relay.publisher.serveNamespace({ prefix: ['recordings'], resolve: () => null });

      await vi.waitFor(() => expect(kinds(solicitation.received)).toEqual(['request-ok', 'namespace']));
      expect(solicitation.received[1]).toMatchObject({ kind: 'namespace', trackNamespaceSuffix: [] });
    });
  });

  describe('when resolve finds nothing or fails', () => {
    it('refuses with DOES_NOT_EXIST for null and for undefined', async () => {
      const relay = await connectRelay();
      relay.publisher.serveNamespace({
        prefix: ['recordings'],
        resolve: ({ track }) => (track === 'nil' ? null : undefined),
      });

      expect(await firstAnswer(relay, 'nil', ['recordings'])).toMatchObject(doesNotExist);
      expect(await firstAnswer(relay, 'undef', ['recordings'])).toMatchObject(doesNotExist);
    });

    it('refuses with INTERNAL_ERROR for a throw and a rejection, and keeps the connection', async () => {
      const relay = await connectRelay();
      const resolve = resolver(({ track }) => {
        if (track === 'throws') throw new Error('store is down');
        if (track === 'rejects') return Promise.reject(new Error('store is down'));
        return definition();
      });
      relay.publisher.serveNamespace({ resolve });

      expect(await firstAnswer(relay, 'throws')).toMatchObject(internalError);
      expect(await firstAnswer(relay, 'rejects')).toMatchObject(internalError);
      expect(await firstAnswer(relay, 'fine')).toMatchObject({ kind: 'fetch-ok' });
    });

    it.each([
      ['a largestObject that is not a Location', { largestObject: { group: -1, object: 0 } }],
      ['a largestObject with a fractional object', { largestObject: { group: 0, object: 0.5 } }],
      ['no largestObject', { largestObject: undefined }],
      ['an endOfTrack that is not a boolean', { endOfTrack: 'yes' }],
      ['a readObjects that is not a function', { readObjects: undefined }],
      ['track properties that are not pairs', { trackProperties: 'video' }],
    ])('refuses a definition with %s with INTERNAL_ERROR, and keeps the connection', async (_label, broken) => {
      const relay = await connectRelay();
      const resolve = resolver(({ track }) => (track === 'broken' ? { ...definition(), ...broken } : definition()));
      relay.publisher.serveNamespace({ resolve });

      expect(await firstAnswer(relay, 'broken')).toMatchObject(internalError);

      // Nothing was kept for the failure, the connection is open, and a sound definition is served.
      expect(await firstAnswer(relay, 'sound')).toMatchObject({ kind: 'fetch-ok' });
      expect(await firstAnswer(relay, 'broken')).toMatchObject(internalError);
      expect(resolve.mock.calls.filter(([{ track }]) => track === 'broken')).toHaveLength(2);
    });

    it('refuses a definition that is not an object with INTERNAL_ERROR', async () => {
      const relay = await connectRelay();
      relay.publisher.serveNamespace({ resolve: (() => 'a string') as never });

      expect(await firstAnswer(relay, 'video')).toMatchObject(internalError);
    });

    it('refuses the objects of a reader that answers badly, and keeps the connection', async () => {
      const relay = await connectRelay();
      relay.publisher.serveNamespace({
        resolve: ({ track }) =>
          definition({ readObjects: track === 'bad' ? async () => 'objects' as never : readGroup }),
      });

      const bad = await relay.fetchGroup(1, 'bad');
      await relay.settled(bad.request);
      expect(kinds(bad.request.received)).not.toContain('fetch-ok');
      expect(await firstAnswer(relay, 'good')).toMatchObject({ kind: 'fetch-ok' });
    });
  });

  describe('arguments', () => {
    it.each([
      ['an empty field', ['a', '']],
      ['a field that is not a string', ['a', 3]],
      ['a prefix that is not a sequence', 'recordings'],
      ['a null prefix', null],
      ['an empty string', ''],
      ['an empty byte array', new Uint8Array(0)],
      ['an empty array-like', { length: 0 }],
    ])('throws a TypeError for a prefix with %s', async (_label, prefix) => {
      const relay = await connectRelay();

      expect(() => relay.publisher.serveNamespace({ prefix: prefix as never, resolve: () => null })).toThrow(TypeError);
    });

    it('throws a RangeError when the namespace and the prefix have more than 32 fields', async () => {
      const relay = await connectRelay();
      const fields = (count: number) => Array.from({ length: count }, (_, index) => `f${index}`);

      // The namespace has two fields.
      expect(() => relay.publisher.serveNamespace({ prefix: fields(31), resolve: () => null })).toThrow(RangeError);
      expect(() => relay.publisher.serveNamespace({ prefix: fields(33), resolve: () => null })).toThrow(RangeError);
      const served = relay.publisher.serveNamespace({ prefix: fields(30), resolve: () => null });
      expect(served.prefix).toEqual(fields(30));
    });

    it.each([
      ['undefined', undefined],
      ['null', null],
      ['an object', {}],
      ['a string', 'resolve'],
    ])('throws a TypeError for a resolve that is %s', async (_label, resolve) => {
      const relay = await connectRelay();

      expect(() => relay.publisher.serveNamespace({ resolve: resolve as never })).toThrow(TypeError);
      expect(() => relay.publisher.serveNamespace({ prefix: ['a'], resolve: resolve as never })).toThrow(TypeError);
    });

    it.each([
      ['maxTracks of 0', { maxTracks: 0 }],
      ['a fractional maxTracks', { maxTracks: 1.5 }],
      ['a negative idleTimeoutMs', { idleTimeoutMs: -1 }],
    ])('throws a RangeError for %s', async (_label, limits) => {
      const relay = await connectRelay();

      expect(() => relay.publisher.serveNamespace({ resolve: () => null, ...limits })).toThrow(RangeError);
    });

    it('checks the arguments before it serves anything, so a refused call leaves nothing behind', async () => {
      const relay = await connectRelay();

      expect(() => relay.publisher.serveNamespace({ prefix: [''], resolve: () => null })).toThrow(TypeError);
      expect(() => relay.publisher.serveNamespace({ resolve: 3 as never })).toThrow(TypeError);

      // Neither call took the prefix, so this one does not overlap anything.
      expect(() => relay.publisher.serveNamespace({ resolve: () => null })).not.toThrow();
    });

    it('throws a RangeError for overlapping prefixes, either containing the other', async () => {
      const relay = await connectRelay();
      relay.publisher.serveNamespace({ prefix: ['a', 'b'], resolve: () => null });

      expect(() => relay.publisher.serveNamespace({ prefix: ['a'], resolve: () => null })).toThrow(RangeError);
      expect(() => relay.publisher.serveNamespace({ resolve: () => null })).toThrow(RangeError);
      expect(() => relay.publisher.serveNamespace({ prefix: ['a', 'b', 'c'], resolve: () => null })).toThrow(
        RangeError,
      );
      expect(() => relay.publisher.serveNamespace({ prefix: ['a', 'b'], resolve: () => null })).toThrow(RangeError);
      expect(() => relay.publisher.serveNamespace({ prefix: ['a', 'c'], resolve: () => null })).not.toThrow();
    });

    it('copies the prefix it is given', async () => {
      const relay = await connectRelay();
      const prefix = ['recordings'];
      const resolve = resolver();
      const served = relay.publisher.serveNamespace({ prefix, resolve });

      prefix[0] = 'changed';

      expect(served.prefix).toEqual(['recordings']);
      expect(await firstAnswer(relay, 'video', ['recordings'])).toMatchObject({ kind: 'fetch-ok' });
    });

    it('throws once the publisher is closed', async () => {
      const relay = await connectRelay();
      await relay.publisher.close();

      expect(() => relay.publisher.serveNamespace({ resolve: () => null })).toThrow();
    });
  });

  describe('closing', () => {
    it('sets closed on close(), idempotently, and keeps the publisher open', async () => {
      const relay = await connectRelay();
      const served = relay.publisher.serveNamespace({ prefix: ['recordings'], resolve: () => definition() });

      expect(served.closed).toBe(false);
      served.close();
      expect(served.closed).toBe(true);
      expect(() => served.close()).not.toThrow();
      expect(served.closed).toBe(true);

      // The prefix is free again, and the publisher still serves.
      const again = relay.publisher.serveNamespace({ prefix: ['recordings'], resolve: () => definition() });
      expect(again.closed).toBe(false);
      expect(await firstAnswer(relay, 'video', ['recordings'])).toMatchObject({ kind: 'fetch-ok' });
    });

    it('is set on every served namespace by publisher.close()', async () => {
      const relay = await connectRelay();
      const first = relay.publisher.serveNamespace({ prefix: ['a'], resolve: () => null });
      const second = relay.publisher.serveNamespace({ prefix: ['b'], resolve: () => null });
      const closedEarly = relay.publisher.serveNamespace({ prefix: ['c'], resolve: () => null });
      closedEarly.close();

      await relay.publisher.close();

      expect([first.closed, second.closed, closedEarly.closed]).toEqual([true, true, true]);
    });

    it('is set when the connection ends', async () => {
      const relay = await connectRelay();
      const served = relay.publisher.serveNamespace({ resolve: () => null });

      relay.pair.server.close({ closeCode: 0, reason: 'relay went away' });

      await vi.waitFor(() => expect(served.closed).toBe(true));
    });

    it('aborts the signal of a pending resolve', async () => {
      const relay = await connectRelay();
      let release!: (found: StoredTrackDefinition) => void;
      const resolve = resolver(
        () =>
          new Promise<StoredTrackDefinition>((done) => {
            release = done;
          }),
      );
      const served = relay.publisher.serveNamespace({ resolve });

      const { request } = await relay.fetchGroup(1, 'video');
      await vi.waitFor(() => expect(resolve).toHaveBeenCalledTimes(1));
      const { signal } = resolve.mock.calls[0]![0];
      expect(signal.aborted).toBe(false);

      served.close();
      expect(signal.aborted).toBe(true);

      // Whatever it answers now is of no use to anyone.
      release(definition());
      await relay.settled(request);
      expect(request.received).toMatchObject([doesNotExist]);
    });

    it('ends the relay’s subscription to a found track with TRACK_ENDED and refuses later SUBSCRIBEs', async () => {
      const relay = await connectRelay();
      const resolve = resolver();
      const served = relay.publisher.serveNamespace({ prefix: ['recordings'], resolve });
      const subscription = await relay.subscribe('video', ['recordings']);
      await vi.waitFor(() => expect(subscription.received.length).toBeGreaterThan(0));

      served.close();

      await vi.waitFor(() => expect(kinds(subscription.received)).toContain('publish-done'));
      expect(subscription.received.find((message) => message.kind === 'publish-done')).toMatchObject({ statusCode: 2 });
      await subscription.fin();

      const later = await relay.subscribe('video', ['recordings']);
      await relay.settled(later);
      expect(later.received).toMatchObject([doesNotExist]);
      expect(resolve).toHaveBeenCalledTimes(1);
    });
  });
});

/** Send a FETCH for one whole group `group` of `track` directly under the publisher's namespace; give the answer. */
async function firstAnswerAt(relay: Relay, track: string, group: number): Promise<ControlMessage> {
  const { request } = await relay.fetchGroup(group, track);
  await relay.settled(request);
  expect(request.failure()).toBeUndefined();
  return request.received[0]!;
}
