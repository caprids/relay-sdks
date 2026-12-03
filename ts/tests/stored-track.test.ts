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
  STREAM_RESET_CODE,
} from '../packages/moq-core/src/protocol/control-messages.js';
import {
  type FetchStreamEntry,
  readFetchEntries,
  readFetchHeader,
  STREAM_TYPE,
} from '../packages/moq-core/src/protocol/object-stream.js';
import { openRawRequest, type RawRequest, rawSubscribe } from '../packages/moq-core/src/tests/helpers/raw-peer.js';
import { createTransportPair, type PairTransportError } from '../packages/moq-core/src/tests/helpers/transport-pair.js';
import {
  connectRelayPublisher,
  type PublishProperty,
  type RelayPublisher,
  type StoredObject,
  type StoredObjectRequest,
} from '../src/index.js';

const namespace = ['live', 'recording'];
const url = 'https://relay.example.com/moq';
const TRACK = 'video';
/** The last stored object: 4 groups, 3 objects each. */
const LARGEST: Location = { group: 3, object: 2 };
const OBJECTS_PER_GROUP = 3;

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

function groupObjects(group: number, request: StoredObjectRequest): StoredObject[] {
  const objects: StoredObject[] = [];
  for (let object = request.startObject; object < OBJECTS_PER_GROUP; object += 1) {
    if (request.endObject !== undefined && object > request.endObject) break;
    objects.push(objectAt(group, object));
  }
  return objects;
}

type ReadObjects = (request: StoredObjectRequest) => Promise<readonly StoredObject[] | undefined>;

/** A reader over groups 0..3 that records every request, with `override` taking over for groups it answers. */
function makeReader(
  override?: (request: StoredObjectRequest) => Promise<readonly StoredObject[] | undefined> | 'default',
) {
  const calls: StoredObjectRequest[] = [];
  const readObjects: ReadObjects = async (request) => {
    calls.push(request);
    const answer = override?.(request) ?? 'default';
    if (answer !== 'default') return answer;
    return request.group <= LARGEST.group ? groupObjects(request.group, request) : [];
  };
  return { readObjects, calls };
}

// ---------------------------------------------------------------------------
// The relay: a raw peer on the other end of an in-memory transport
// ---------------------------------------------------------------------------

type Outcome = { fin: true } | { fin: false; code: number | null };

interface IncomingStream {
  bytes(): Uint8Array;
  /** Undefined until the publisher finished or reset the stream. */
  outcome(): Outcome | undefined;
}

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

function collect(readable: ReadableStream<Uint8Array>): IncomingStream {
  const chunks: Uint8Array[] = [];
  let outcome: Outcome | undefined;
  void (async () => {
    const reader = readable.getReader();
    try {
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;
        chunks.push(value);
      }
      outcome = { fin: true };
    } catch (error) {
      outcome = { fin: false, code: (error as PairTransportError).streamErrorCode };
    }
  })();
  return { bytes: () => concat(chunks), outcome: () => outcome };
}

interface DecodedFetch {
  requestId: number;
  entries: FetchStreamEntry[];
  outcome: Outcome | undefined;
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

  const decode = async (stream: IncomingStream) => {
    const reader = new StreamReader(readableOf(stream.bytes()));
    const type = await reader.readVarint();
    if (type !== STREAM_TYPE.FETCH_HEADER) return undefined;
    const { requestId } = await readFetchHeader(reader);
    const entries: FetchStreamEntry[] = [];
    try {
      for await (const entry of readFetchEntries(reader, 'ascending')) entries.push(entry);
    } catch {
      // A stream reset mid-object leaves a partial tail; what decoded before it is what was delivered.
    }
    return { requestId, entries, outcome: stream.outcome() };
  };

  /** Wait for the fetch stream that answers `id` to finish, and decode it. */
  const fetchStream = async (id: number): Promise<DecodedFetch> => {
    let found: DecodedFetch | undefined;
    await vi.waitFor(async () => {
      for (const stream of incoming) {
        if (stream.outcome() === undefined) continue;
        const decoded = await decode(stream).catch(() => undefined);
        if (decoded?.requestId === id) {
          found = decoded;
          return;
        }
      }
      throw new Error(`no finished fetch stream for request ${id}`);
    });
    return found!;
  };

  const settled = (request: RawRequest) => vi.waitFor(() => expect(request.ended()).toBe(true));

  /** SUBSCRIBE_NAMESPACE, as moq-relay sends it right after SETUP. */
  const solicit = () => openRawRequest(pair.server, encodeSolicitation(requestId()));

  return {
    pair,
    publisher,
    incoming,
    solicit,
    subscribe: (track = TRACK) => rawSubscribe(pair.server, namespace, track, requestId()),
    /** Send a FETCH for one whole group. */
    fetchGroup: (group: number, track = TRACK) =>
      fetch({ locationFilter: { type: 'absolute', start: { group, object: 0 }, endGroupDelta: 0 } }, track),
    fetch,
    fetchStream,
    settled,
  };

  async function fetch(parameters: MessageParameters, track = TRACK) {
    const id = requestId();
    const request = await openRawRequest(
      pair.server,
      encodeFetch({ requestId: id, trackNamespace: namespace, trackName: track, parameters }),
    );
    return { id, request };
  }
}

function encodeSolicitation(requestId: number): Uint8Array {
  return encodeSubscribeNamespace({ requestId, trackNamespacePrefix: namespace });
}

const kinds = (messages: readonly ControlMessage[]) => messages.map((message) => message.kind);

function register(publisher: RelayPublisher, readObjects: ReadObjects, options: { endOfTrack?: boolean } = {}) {
  return publisher.registerStoredTrack({
    track: TRACK,
    trackProperties: [{ type: 0x02, value: 90_000 }],
    largestObject: LARGEST,
    readObjects,
    ...options,
  });
}

/** The objects of a decoded fetch stream, as `group/object`. */
const locations = (entries: FetchStreamEntry[]) =>
  entries.map((entry) => (entry.kind === 'object' ? `${entry.groupId}/${entry.objectId}` : `${entry.status}`));

describe('registerStoredTrack', () => {
  it('sends no objects at registration, then answers SUBSCRIBE with the largest object', async () => {
    const relay = await connectRelay();
    const solicitation = await relay.solicit();
    await vi.waitFor(() => expect(kinds(solicitation.received)).toEqual(['request-ok']));
    const { readObjects, calls } = makeReader();

    const stored = register(relay.publisher, readObjects);
    // The first track makes the publisher announce the namespace on the solicitation, as registerTrack does.
    await vi.waitFor(() => expect(kinds(solicitation.received)).toEqual(['request-ok', 'namespace']));
    await new Promise((resolve) => setTimeout(resolve, 20));

    expect(stored.track).toBe(TRACK);
    expect(stored.closed).toBe(false);
    expect(kinds(solicitation.received)).toEqual(['request-ok', 'namespace']);
    // Only the publisher's control stream is open: no data stream, no read.
    expect(relay.incoming).toHaveLength(1);
    expect(calls).toEqual([]);

    const subscription = await relay.subscribe();
    await vi.waitFor(() => expect(subscription.received.length).toBeGreaterThan(0));
    expect(subscription.received[0]).toMatchObject({
      kind: 'subscribe-ok',
      parameters: { largestObject: LARGEST },
    });
  });

  it('answers a FETCH for a whole group with FETCH_OK and the objects from readObjects, byte for byte', async () => {
    const relay = await connectRelay();
    await relay.solicit();
    const { readObjects, calls } = makeReader();
    register(relay.publisher, readObjects);

    const { id, request } = await relay.fetchGroup(2);
    await relay.settled(request);
    expect(request.failure()).toBeUndefined();
    expect(request.received).toMatchObject([
      { kind: 'fetch-ok', endOfTrack: false, endLocation: { group: 2, object: OBJECTS_PER_GROUP - 1 } },
    ]);

    const fetched = await relay.fetchStream(id);
    expect(fetched.outcome).toEqual({ fin: true });
    expect(locations(fetched.entries)).toEqual(['2/0', '2/1', '2/2']);
    for (const entry of fetched.entries) {
      if (entry.kind !== 'object') throw new Error('expected an object');
      const expected = objectAt(entry.groupId, entry.objectId);
      expect([...entry.payload]).toEqual([...(expected.payload as Uint8Array)]);
      expect(entry.properties).toEqual(expected.properties);
    }

    expect(calls).toHaveLength(1);
    expect(calls[0]).toMatchObject({ group: 2, startObject: 0, endObject: undefined });
    expect(calls[0]!.signal).toBeInstanceOf(AbortSignal);
  });

  it('reports End Of Track in FETCH_OK for a range that ends at the largest object', async () => {
    const relay = await connectRelay();
    await relay.solicit();
    register(relay.publisher, makeReader().readObjects);

    const { request } = await relay.fetchGroup(LARGEST.group);
    await relay.settled(request);
    expect(request.received).toMatchObject([{ kind: 'fetch-ok', endOfTrack: true, endLocation: LARGEST }]);
  });

  it('copies the payload: changing the returned buffer afterwards changes nothing that was sent', async () => {
    const relay = await connectRelay();
    await relay.solicit();
    const original = [1, 2, 3, 4];
    const { readObjects } = makeReader((request) => {
      const payload = new Uint8Array(original);
      // The reader resolves, the publisher copies, and only then does a later task overwrite the buffer.
      setTimeout(() => payload.fill(0xee), 0);
      return Promise.resolve([{ objectId: request.startObject, payload }]);
    });
    register(relay.publisher, readObjects);

    const { id, request } = await relay.fetchGroup(1);
    await relay.settled(request);
    const fetched = await relay.fetchStream(id);
    expect(fetched.entries).toHaveLength(1);
    const [entry] = fetched.entries;
    expect(entry?.kind === 'object' && [...entry.payload]).toEqual(original);
  });

  it('sends exactly the bytes an ArrayBufferView spans: a DataView and a subarray of a larger buffer', async () => {
    const relay = await connectRelay();
    await relay.solicit();
    const backing = new Uint8Array([9, 9, 1, 2, 3, 9, 9, 9]);
    const { readObjects } = makeReader(() =>
      Promise.resolve([
        { objectId: 0, payload: new DataView(backing.buffer, 2, 3) },
        { objectId: 1, payload: backing.subarray(2, 5) },
        { objectId: 2, payload: new Uint16Array(new Uint8Array([7, 0, 8, 0]).buffer) },
      ]),
    );
    register(relay.publisher, readObjects);

    const { id, request } = await relay.fetchGroup(0);
    await relay.settled(request);
    const fetched = await relay.fetchStream(id);
    expect(fetched.entries.map((entry) => entry.kind === 'object' && [...entry.payload])).toEqual([
      [1, 2, 3],
      [1, 2, 3],
      [7, 0, 8, 0],
    ]);
  });
});

describe('registerStoredTrack arguments', () => {
  const valid = { track: 'stored', largestObject: { group: 1, object: 0 }, readObjects: makeReader().readObjects };

  async function publisher() {
    const relay = await connectRelay();
    return relay.publisher;
  }

  it.each([
    ['missing', undefined],
    ['null', null],
    ['a negative group', { group: -1, object: 0 }],
    ['a negative object', { group: 0, object: -1 }],
    ['a fractional group', { group: 1.5, object: 0 }],
    ['a fractional object', { group: 0, object: 0.5 }],
    ['a string group', { group: '1', object: 0 }],
    ['a missing object', { group: 1 }],
    ['not a safe integer', { group: Number.MAX_SAFE_INTEGER + 1, object: 0 }],
    ['NaN', { group: Number.NaN, object: 0 }],
  ])(
    'rejects a largestObject that is %s with a TypeError, before anything is registered',
    async (_name, largestObject) => {
      const target = await publisher();
      expect(() =>
        target.registerStoredTrack({ ...valid, largestObject: largestObject as unknown as Location }),
      ).toThrow(TypeError);
      // The name is still free.
      expect(() => target.registerStoredTrack(valid)).not.toThrow();
    },
  );

  it('rejects a readObjects that is not a function with a TypeError', async () => {
    const target = await publisher();
    for (const readObjects of [undefined, null, 'read', {}]) {
      expect(() =>
        target.registerStoredTrack({ ...valid, readObjects: readObjects as unknown as ReadObjects }),
      ).toThrow(TypeError);
    }
    expect(() => target.registerStoredTrack(valid)).not.toThrow();
  });

  it('rejects an endOfTrack that is not a boolean with a TypeError', async () => {
    const target = await publisher();
    for (const endOfTrack of ['true', 1, null]) {
      expect(() => target.registerStoredTrack({ ...valid, endOfTrack: endOfTrack as unknown as boolean })).toThrow(
        TypeError,
      );
    }
    expect(() => target.registerStoredTrack({ ...valid, endOfTrack: false })).not.toThrow();
  });

  it('rejects a track name that is empty or not a string with a TypeError', async () => {
    const target = await publisher();
    expect(() => target.registerStoredTrack({ ...valid, track: '' })).toThrow(TypeError);
    expect(() => target.registerStoredTrack({ ...valid, track: 7 as unknown as string })).toThrow(TypeError);
  });

  it('rejects a name that a written track already holds, and the reverse, with a RangeError', async () => {
    const target = await publisher();
    target.registerTrack({ track: 'written' });
    target.registerStoredTrack(valid);

    expect(() => target.registerStoredTrack({ ...valid, track: 'written' })).toThrow(RangeError);
    expect(() => target.registerTrack({ track: 'stored' })).toThrow(RangeError);
    expect(() => target.registerStoredTrack(valid)).toThrow(RangeError);
  });

  it('rejects invalid track properties with the error registerTrack gives', async () => {
    const target = await publisher();
    const cases: PublishProperty[][] = [
      [{ type: 2, value: -1 }],
      [{ type: 2, value: 1.5 }],
      [{ type: 3, value: 1 }],
      [{ type: 0x0e, value: 256 }],
      [{ type: 0x22, value: 3 }],
    ];
    for (const trackProperties of cases) {
      const expected = captured(() => target.registerTrack({ track: 'written', trackProperties }));
      expect(expected).toBeInstanceOf(Error);
      const actual = captured(() => target.registerStoredTrack({ ...valid, trackProperties }));
      expect(actual).toBeInstanceOf((expected as Error).constructor);
      expect((actual as Error).message).toBe((expected as Error).message);
    }
    // Neither registered anything.
    expect(() => target.registerStoredTrack(valid)).not.toThrow();
    expect(() => target.registerTrack({ track: 'written' })).not.toThrow();
  });
});

function captured(run: () => unknown): unknown {
  try {
    run();
  } catch (error) {
    return error;
  }
  return undefined;
}

describe('a readObjects that answers something invalid', () => {
  const invalid: [string, unknown][] = [
    ['a negative objectId', [{ objectId: -1, payload: new Uint8Array([1]) }]],
    ['a fractional objectId', [{ objectId: 0.5, payload: new Uint8Array([1]) }]],
    ['a missing objectId', [{ payload: new Uint8Array([1]) }]],
    ['a string payload', [{ objectId: 0, payload: 'text' }]],
    ['an ArrayBuffer payload', [{ objectId: 0, payload: new ArrayBuffer(2) }]],
    ['a missing payload', [{ objectId: 0 }]],
    ['something that is not an array', { objectId: 0, payload: new Uint8Array([1]) }],
    ['an objectId out of order', [objectAt(0, 1), objectAt(0, 1)]],
  ];

  it.each(invalid)(
    'refuses a FETCH whose end group read returns %s, and serves the next FETCH',
    async (_name, answer) => {
      const relay = await connectRelay();
      await relay.solicit();
      let broken = true;
      const { readObjects } = makeReader((request) =>
        broken && request.group === 1 ? Promise.resolve(answer as StoredObject[]) : 'default',
      );
      register(relay.publisher, readObjects);

      const { request } = await relay.fetchGroup(1);
      await relay.settled(request);
      expect(request.received).toMatchObject([{ kind: 'request-error', errorCode: REQUEST_ERROR_CODE.INTERNAL_ERROR }]);
      expect(kinds(request.received)).not.toContain('fetch-ok');

      broken = false;
      const next = await relay.fetchGroup(1);
      await relay.settled(next.request);
      expect(next.request.received).toMatchObject([{ kind: 'fetch-ok', endLocation: { group: 1, object: 2 } }]);
      const fetched = await relay.fetchStream(next.id);
      expect(locations(fetched.entries)).toEqual(['1/0', '1/1', '1/2']);
    },
  );

  it.each(invalid)(
    'resets the fetch stream with UNKNOWN_OBJECT_STATUS when an earlier group read returns %s',
    async (_name, answer) => {
      const relay = await connectRelay();
      await relay.solicit();
      let broken = true;
      const { readObjects } = makeReader((request) =>
        broken && request.group === 0 ? Promise.resolve(answer as StoredObject[]) : 'default',
      );
      register(relay.publisher, readObjects);

      // Groups 0 and 1: FETCH_OK comes from reading group 1, the failure from group 0 after it.
      const { id, request } = await relay.fetch({
        locationFilter: { type: 'absolute', start: { group: 0, object: 0 }, endGroupDelta: 1 },
      });
      await relay.settled(request);
      expect(request.received).toMatchObject([{ kind: 'fetch-ok', endLocation: { group: 1, object: 2 } }]);
      const fetched = await relay.fetchStream(id);
      expect(fetched.outcome).toEqual({ fin: false, code: STREAM_RESET_CODE.UNKNOWN_OBJECT_STATUS });
      expect(fetched.entries.filter((entry) => entry.kind === 'object')).toEqual([]);

      broken = false;
      const next = await relay.fetchGroup(0);
      await relay.settled(next.request);
      expect(next.request.received).toMatchObject([{ kind: 'fetch-ok', endLocation: { group: 0, object: 2 } }]);
      const again = await relay.fetchStream(next.id);
      expect(again.outcome).toEqual({ fin: true });
      expect(locations(again.entries)).toEqual(['0/0', '0/1', '0/2']);
    },
  );

  it('resets the fetch stream with UNKNOWN_OBJECT_STATUS when readObjects rejects after FETCH_OK', async () => {
    const relay = await connectRelay();
    await relay.solicit();
    const { readObjects } = makeReader((request) =>
      request.group === 0 ? Promise.reject(new Error('disk gone')) : 'default',
    );
    register(relay.publisher, readObjects);

    const { id, request } = await relay.fetch({
      locationFilter: { type: 'absolute', start: { group: 0, object: 0 }, endGroupDelta: 1 },
    });
    await relay.settled(request);
    const fetched = await relay.fetchStream(id);
    expect(fetched.outcome).toEqual({ fin: false, code: STREAM_RESET_CODE.UNKNOWN_OBJECT_STATUS });

    // The publisher is still usable.
    const next = await relay.fetchGroup(2);
    await relay.settled(next.request);
    expect((await relay.fetchStream(next.id)).outcome).toEqual({ fin: true });
  });
});

describe('closing a stored track', () => {
  it('sets closed, ends the relay subscription with TRACK_ENDED, and refuses later FETCHes', async () => {
    const relay = await connectRelay();
    await relay.solicit();
    const stored = register(relay.publisher, makeReader().readObjects);
    const subscription = await relay.subscribe();
    await vi.waitFor(() => expect(subscription.received.length).toBeGreaterThan(0));

    stored.close();

    expect(stored.closed).toBe(true);
    await vi.waitFor(() => expect(kinds(subscription.received)).toContain('publish-done'));
    expect(subscription.received.find((message) => message.kind === 'publish-done')).toMatchObject({
      statusCode: 2,
    });
    // The relay FINs its side, as moq-relay does, so the publisher's close need not wait for the acknowledgment.
    await subscription.fin();

    const { request } = await relay.fetchGroup(1);
    await relay.settled(request);
    expect(request.received).toMatchObject([{ kind: 'request-error', errorCode: REQUEST_ERROR_CODE.DOES_NOT_EXIST }]);
    expect(REQUEST_ERROR_CODE.DOES_NOT_EXIST).toBe(0x10);

    // Idempotent, and the publisher stays open for other tracks.
    expect(() => stored.close()).not.toThrow();
    expect(() => relay.publisher.registerTrack({ track: 'other' })).not.toThrow();
  });

  it('aborts the signal of a read in flight', async () => {
    const relay = await connectRelay();
    await relay.solicit();
    let started!: () => void;
    const reading = new Promise<void>((resolve) => {
      started = resolve;
    });
    const signals: AbortSignal[] = [];
    const stored = register(relay.publisher, (request) => {
      signals.push(request.signal);
      started();
      // Never answers on its own; it settles when the publisher gives up on it.
      return new Promise((_resolve, reject) =>
        request.signal.addEventListener('abort', () => reject(new Error('aborted')), { once: true }),
      );
    });

    const { request } = await relay.fetchGroup(1);
    await reading;
    expect(signals[0]!.aborted).toBe(false);
    expect(request.received).toEqual([]);

    stored.close();

    await vi.waitFor(() => expect(signals[0]!.aborted).toBe(true));
    // The FETCH was never answered with objects.
    await vi.waitFor(() => expect(request.ended()).toBe(true));
    expect(kinds(request.received)).not.toContain('fetch-ok');
  });

  it('is done by publisher.close(), which closes stored tracks', async () => {
    const relay = await connectRelay();
    await relay.solicit();
    const stored = register(relay.publisher, makeReader().readObjects);
    const other = relay.publisher.registerStoredTrack({
      track: 'audio',
      largestObject: { group: 0, object: 0 },
      readObjects: makeReader().readObjects,
    });
    expect(stored.closed).toBe(false);

    await relay.publisher.close();

    expect(stored.closed).toBe(true);
    expect(other.closed).toBe(true);
    expect(() => register(relay.publisher, makeReader().readObjects)).toThrow();
  });
});

describe('tracks registered with registerTrack', () => {
  it('still answer FETCH with NOT_SUPPORTED', async () => {
    const relay = await connectRelay();
    await relay.solicit();
    relay.publisher.registerTrack({ track: 'written' });
    register(relay.publisher, makeReader().readObjects);

    const { request } = await relay.fetchGroup(0, 'written');
    await relay.settled(request);
    expect(request.received).toMatchObject([{ kind: 'request-error', errorCode: REQUEST_ERROR_CODE.NOT_SUPPORTED }]);
    expect(REQUEST_ERROR_CODE.NOT_SUPPORTED).toBe(0x3);

    // The stored track on the same publisher is served.
    const stored = await relay.fetchGroup(0);
    await relay.settled(stored.request);
    expect(stored.request.received).toMatchObject([{ kind: 'fetch-ok' }]);
  });
});
