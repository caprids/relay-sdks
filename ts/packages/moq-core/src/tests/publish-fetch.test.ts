/**
 * FETCH and fills for a stored track on the publish session (§3.2, §3.4, §9.11, §9.12). The peer is raw, acting as the
 * relay: it opens a request stream with FETCH, reads the answer there, and decodes the one fetch stream the session
 * opens. Every FETCH test runs on both protocol versions.
 */
import { describe, expect, it, vi } from 'vitest';

import { StreamReader } from '../protocol/bytes.js';
import {
  type ControlMessage,
  ControlMessageDeframer,
  decodeControlMessage,
  encodeFetch,
  encodeSetup,
  type KeyValuePair,
  type Location,
  type MessageParameters,
  MOQT_PROTOCOL_IDS,
  type MoqtProtocolId,
  REQUEST_ERROR_CODE,
  STREAM_RESET_CODE,
} from '../protocol/control-messages.js';
import {
  type FetchStreamEntry,
  isSubgroupHeaderType,
  MAX_OBJECT_PAYLOAD_LENGTH,
  type MoqtObject,
  readFetchEntries,
  readFetchHeader,
  readSubgroupHeader,
  readSubgroupObjects,
  STREAM_TYPE,
  type SubgroupHeader,
} from '../protocol/object-stream.js';
import { createMoqtPublishSession, type RegisteredTrack } from '../protocol/publish-session.js';
import type { StoredObject, StoredObjectRequest, StoredObjectSource } from '../protocol/stored-objects.js';
import { openRawRequest, type RawRequest, rawSubscribe } from './helpers/raw-peer.js';
import { createTransportPair, type PairTransportError, type PipeEvent } from './helpers/transport-pair.js';

const NAMESPACE = ['live', 'abc123'];
const TRACK = 'stored';
const LARGEST: Location = { group: 4, object: 2 };
/** DEFAULT_PUBLISHER_PRIORITY (0x0e) is the priority every fetched object carries; the other property is echoed. */
const TRACK_PROPERTIES: KeyValuePair[] = [
  { type: 0x04, value: 9 },
  { type: 0x0e, value: 77 },
];
const GROUPS = 5;
const OBJECTS_PER_GROUP = 3;

// ---------------------------------------------------------------------------
// The stored source
// ---------------------------------------------------------------------------

function deferred() {
  let resolve!: () => void;
  const promise = new Promise<void>((done) => {
    resolve = done;
  });

  return { promise, resolve };
}

function storedObject(group: number, object: number): StoredObject {
  return {
    objectId: object,
    payload: new Uint8Array([group, object]),
    properties: [{ type: 2, value: group * 10 + object }],
  };
}

/** What a group answers instead of its objects 0..2. */
type GroupBehavior =
  /** The group's status is unknown. */
  | 'unknown'
  /** The read fails. */
  | Error
  /** Exactly these objects, whatever the range. */
  | StoredObject[]
  /** The objects, less these Object IDs. */
  | { omit: number[] }
  /** The read waits for `release` (or its signal aborting) and then answers the objects. */
  | { hold: Promise<void> }
  /** The read waits for `stuck` alone, ignoring its signal, and then answers the objects. */
  | { stuck: Promise<void> };

/** A recorded `readObjects` call. */
interface ReadCall extends StoredObjectRequest {}

/** Groups 0..4, each with objects 0..2, answering as `groups` says; every call is recorded. */
function makeStore({
  endOfTrack = true,
  groups = {},
}: {
  endOfTrack?: boolean;
  groups?: Record<number, GroupBehavior>;
} = {}) {
  const calls: ReadCall[] = [];
  const source: StoredObjectSource = {
    endOfTrack,
    async readObjects(request) {
      calls.push({ ...request });

      const behavior = groups[request.group];

      if (behavior instanceof Error) throw behavior;
      if (behavior === 'unknown') return undefined;
      if (Array.isArray(behavior)) return behavior;

      if (behavior && 'hold' in behavior) {
        await new Promise<void>((resolve) => {
          void behavior.hold.then(resolve);
          request.signal.addEventListener('abort', () => resolve(), { once: true });
        });
      }

      if (behavior && 'stuck' in behavior) await behavior.stuck;

      const omit = behavior && 'omit' in behavior ? behavior.omit : [];
      const objects: StoredObject[] = [];

      for (let object = request.startObject; object < OBJECTS_PER_GROUP; object += 1) {
        if (request.endObject !== undefined && object > request.endObject) break;
        if (request.group < GROUPS && !omit.includes(object)) objects.push(storedObject(request.group, object));
      }

      return objects;
    },
  };

  return { source, calls, callFor: (group: number) => calls.filter((call) => call.group === group) };
}

// ---------------------------------------------------------------------------
// The peer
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

/** How the session ended a stream, as the receiving end sees it. */
type Outcome = { fin: true } | { fin: false; code: number | null };

async function outcomeOf(readable: ReadableStream<Uint8Array>): Promise<Outcome> {
  const reader = readable.getReader();

  try {
    while (!(await reader.read()).done) {
      // Drain.
    }

    return { fin: true };
  } catch (error) {
    return { fin: false, code: (error as PairTransportError).streamErrorCode };
  }
}

/** A publish session with a raw peer, which keeps every unidirectional stream the session opens. */
async function makeHarness(protocol: MoqtProtocolId) {
  const events: PipeEvent[] = [];
  const pair = createTransportPair({ events, protocol });
  const writables: WritableStream<Uint8Array>[] = [];
  const incoming: ReadableStream<Uint8Array>[] = [];
  const create = pair.client.createUnidirectionalStream.bind(pair.client);

  pair.client.createUnidirectionalStream = async (options) => {
    const stream = await create(options);

    writables.push(stream);
    return stream;
  };

  const session = createMoqtPublishSession(pair.client);
  const streams = pair.server.incomingUnidirectionalStreams.getReader();

  void (async () => {
    while (true) {
      const { done, value } = await streams.read();
      if (done) break;

      incoming.push(value);
    }
  })().catch(() => {});

  const control = await pair.server.createUnidirectionalStream();

  await control.getWriter().write(encodeSetup());
  await session.ready;

  /** The `index`th unidirectional stream the session opened after its control stream. */
  async function dataStream(index: number) {
    await vi.waitFor(() => {
      expect(writables.length).toBeGreaterThan(index + 1);
      expect(incoming.length).toBeGreaterThan(index + 1);
    });

    const writable = writables[index + 1]!;
    const readable = incoming[index + 1]!;
    const mine = (kind: PipeEvent['kind']) =>
      events.filter((event) => event.stream === writable && event.kind === kind);

    return {
      readable,
      /** Every byte the session wrote, even those a reset would have discarded. */
      bytes: () => concat(mine('write').map((event) => event.bytes)),
      aborted: () => mine('abort').length > 0,
      closed: () => mine('close').length > 0,
      outcome: () => outcomeOf(readable),
    };
  }

  return {
    protocol,
    pair,
    session,
    events,
    /** How many unidirectional streams the session opened besides its control stream. */
    streamCount: () => writables.length - 1,
    dataStream,
    finish: async () => {
      session.destroy();
      await streams.cancel().catch(() => {});
    },
  };
}

type Harness = Awaited<ReturnType<typeof makeHarness>>;

function register(
  harness: Harness,
  store: ReturnType<typeof makeStore> | undefined,
  options: { largest?: Location | undefined } = {}
): RegisteredTrack {
  // An explicit `undefined` is a track with nothing published, so it is not the default.
  const largest = 'largest' in options ? options.largest : LARGEST;

  return harness.session.registerTrack({
    trackNamespace: NAMESPACE,
    trackName: TRACK,
    trackProperties: TRACK_PROPERTIES,
    getLargestObject: () => largest,
    ...(store ? { storedObjects: store.source } : {}),
  });
}

function sendFetch(
  harness: Harness,
  parameters: MessageParameters,
  trackName = TRACK,
  requestId = 1
): Promise<RawRequest> {
  return openRawRequest(
    harness.pair.server,
    encodeFetch({ requestId, trackNamespace: NAMESPACE, trackName, parameters }, harness.protocol)
  );
}

/** The control messages the session wrote on a request stream, decoded for the protocol. */
function messagesOf(request: RawRequest, protocol: MoqtProtocolId): ControlMessage[] {
  const deframer = new ControlMessageDeframer();

  return [...deframer.push(request.raw())].map((frame) => decodeControlMessage(frame, protocol));
}

const ended = (request: RawRequest) => vi.waitFor(() => expect(request.ended()).toBe(true));

/** A FETCH_HEADER and the entries after it, decoded from the bytes of a fetch stream. */
async function decodeFetchStream(bytes: Uint8Array, groupOrder: 'ascending' | 'descending' = 'ascending') {
  const reader = new StreamReader(readableOf(bytes));
  const type = await reader.readVarint();
  const { requestId } = await readFetchHeader(reader);
  const entries: FetchStreamEntry[] = [];

  for await (const entry of readFetchEntries(reader, groupOrder)) entries.push(entry);

  return { type, requestId, entries };
}

/** Entries as `group/object`, or `unknown@group/object` for an End of Unknown Range. */
function locations(entries: FetchStreamEntry[]): string[] {
  return entries.map((entry) =>
    entry.kind === 'object'
      ? `${entry.groupId}/${entry.objectId}`
      : `${entry.status}@${entry.groupId}/${entry.objectId}`
  );
}

/** The `group/object` of every object of `groups`, each with objects `0..2`, in the order given. */
function allOf(...groups: number[]): string[] {
  return groups.flatMap((group) => Array.from({ length: OBJECTS_PER_GROUP }, (_, object) => `${group}/${object}`));
}

/** Send a FETCH, wait for it to finish, and decode the response and the one fetch stream it opened. */
async function fetchAll(
  harness: Harness,
  parameters: MessageParameters,
  { groupOrder = 'ascending' as 'ascending' | 'descending' } = {}
) {
  const request = await sendFetch(harness, parameters);

  await ended(request);

  const messages = messagesOf(request, harness.protocol);
  const stream = await harness.dataStream(0);
  const outcome = await stream.outcome();
  const decoded = await decodeFetchStream(stream.bytes(), groupOrder);

  return { request, messages, stream, outcome, ...decoded };
}

/** A FETCH the session refuses: one REQUEST_ERROR, the request stream finished, no fetch stream. */
async function fetchRefused(harness: Harness, parameters: MessageParameters, trackName = TRACK) {
  const request = await sendFetch(harness, parameters, trackName);

  await ended(request);
  expect(request.failure()).toBeUndefined();
  expect(harness.streamCount()).toBe(0);

  return messagesOf(request, harness.protocol);
}

/** Reset the peer's request stream with an application code, as a requester cancelling a FETCH does. */
const CANCEL_REASON = { streamErrorCode: STREAM_RESET_CODE.CANCELLED };

describe.each(MOQT_PROTOCOL_IDS)('FETCH of a stored track on %s', (protocol) => {
  describe('ranges', () => {
    it('serves a whole group with the End Location read from its last object', async () => {
      const harness = await makeHarness(protocol);
      const store = makeStore();

      register(harness, store);

      const { request, messages, stream, outcome, type, requestId, entries } = await fetchAll(harness, {
        locationFilter: { type: 'absolute', start: { group: 2, object: 0 }, endGroupDelta: 0 },
      });

      expect(messages).toEqual([
        {
          kind: 'fetch-ok',
          endOfTrack: false,
          endLocation: { group: 2, object: 2 },
          parameters: {},
          trackProperties: TRACK_PROPERTIES,
        },
      ]);
      expect(type).toBe(STREAM_TYPE.FETCH_HEADER);
      expect(requestId).toBe(1);
      expect(locations(entries)).toEqual(allOf(2));
      expect(entries.map((entry) => entry.kind === 'object' && [...entry.payload])).toEqual([
        [2, 0],
        [2, 1],
        [2, 2],
      ]);
      expect(entries.map((entry) => entry.kind === 'object' && entry.properties)).toEqual([
        [{ type: 2, value: 20 }],
        [{ type: 2, value: 21 }],
        [{ type: 2, value: 22 }],
      ]);
      // The end group was read once, for the End Location, and served from that read.
      expect(store.calls).toHaveLength(1);
      expect(store.calls[0]).toMatchObject({ group: 2, startObject: 0, endObject: undefined });
      expect(outcome).toEqual({ fin: true });
      expect(stream.closed()).toBe(true);
      expect(stream.aborted()).toBe(false);
      // The request stream finished too, without a reset.
      expect(request.failure()).toBeUndefined();
      await harness.finish();
    });

    it('serves an object range across groups, reading each group with its own bounds', async () => {
      const harness = await makeHarness(protocol);
      const store = makeStore();

      register(harness, store);

      const { messages, outcome, entries } = await fetchAll(harness, {
        locationFilter: { type: 'absolute', start: { group: 1, object: 1 }, endGroupDelta: 2, endObject: 1 },
      });

      expect(messages[0]).toMatchObject({ kind: 'fetch-ok', endOfTrack: false, endLocation: { group: 3, object: 1 } });
      expect(locations(entries)).toEqual(['1/1', '1/2', ...allOf(2), '3/0', '3/1']);
      expect(store.calls.map(({ group, startObject, endObject }) => ({ group, startObject, endObject }))).toEqual([
        { group: 1, startObject: 1, endObject: undefined },
        { group: 2, startObject: 0, endObject: undefined },
        { group: 3, startObject: 0, endObject: 1 },
      ]);
      expect(outcome).toEqual({ fin: true });
      await harness.finish();
    });

    it('serves the whole track when there is no filter, and reports End Of Track', async () => {
      const harness = await makeHarness(protocol);

      register(harness, makeStore());

      const { messages, outcome, entries } = await fetchAll(harness, {});

      expect(messages).toEqual([
        { kind: 'fetch-ok', endOfTrack: true, endLocation: LARGEST, parameters: {}, trackProperties: TRACK_PROPERTIES },
      ]);
      expect(locations(entries)).toEqual(allOf(0, 1, 2, 3, 4));
      expect(entries).toHaveLength(15);
      expect(outcome).toEqual({ fin: true });
      await harness.finish();
    });

    it('cuts an end past Largest Object at it', async () => {
      const harness = await makeHarness(protocol);

      register(harness, makeStore());

      const { messages, entries } = await fetchAll(harness, {
        locationFilter: { type: 'absolute', start: { group: 3, object: 0 }, endGroupDelta: 5 },
      });

      expect(messages[0]).toMatchObject({ kind: 'fetch-ok', endOfTrack: true, endLocation: LARGEST });
      expect(locations(entries)).toEqual(allOf(3, 4));
      await harness.finish();
    });

    it('does not report End Of Track when the source says the track continues', async () => {
      const harness = await makeHarness(protocol);

      register(harness, makeStore({ endOfTrack: false }));

      const { messages } = await fetchAll(harness, {});

      expect(messages[0]).toMatchObject({ kind: 'fetch-ok', endOfTrack: false, endLocation: LARGEST });
      await harness.finish();
    });

    it('refuses a start past Largest Object with INVALID_RANGE and opens no fetch stream', async () => {
      const harness = await makeHarness(protocol);

      register(harness, makeStore());

      const past = await fetchRefused(harness, {
        locationFilter: { type: 'absolute', start: { group: 5, object: 0 } },
      });

      expect(past).toMatchObject([{ kind: 'request-error', errorCode: REQUEST_ERROR_CODE.INVALID_RANGE }]);
      await harness.finish();
    });

    it('refuses a start at the next object with INVALID_RANGE', async () => {
      const harness = await makeHarness(protocol);

      register(harness, makeStore());

      const next = await fetchRefused(harness, {
        locationFilter: { type: 'absolute', start: { group: 4, object: 3 } },
      });

      expect(next).toMatchObject([{ kind: 'request-error', errorCode: REQUEST_ERROR_CODE.INVALID_RANGE }]);
      await harness.finish();
    });

    it('refuses with INVALID_RANGE when nothing has been published', async () => {
      const harness = await makeHarness(protocol);
      const store = makeStore();

      register(harness, store, { largest: undefined });

      const messages = await fetchRefused(harness, {});

      expect(messages).toMatchObject([{ kind: 'request-error', errorCode: REQUEST_ERROR_CODE.INVALID_RANGE }]);
      expect(store.calls).toEqual([]);
      await harness.finish();
    });

    it('refuses a stored track with no getLargestObject with INVALID_RANGE', async () => {
      const harness = await makeHarness(protocol);

      harness.session.registerTrack({
        trackNamespace: NAMESPACE,
        trackName: TRACK,
        storedObjects: makeStore().source,
      });

      const messages = await fetchRefused(harness, {});

      expect(messages).toMatchObject([{ kind: 'request-error', errorCode: REQUEST_ERROR_CODE.INVALID_RANGE }]);
      await harness.finish();
    });

    it('serves the last object when the start is Largest Object itself', async () => {
      const harness = await makeHarness(protocol);

      register(harness, makeStore());

      const { messages, entries } = await fetchAll(harness, {
        locationFilter: { type: 'absolute', start: LARGEST },
      });

      expect(messages[0]).toMatchObject({ kind: 'fetch-ok', endOfTrack: true, endLocation: LARGEST });
      expect(locations(entries)).toEqual(['4/2']);
      await harness.finish();
    });
  });

  describe('group order and properties', () => {
    it('delivers groups in descending order with objects ascending within each', async () => {
      const harness = await makeHarness(protocol);
      const store = makeStore();

      register(harness, store);

      const { messages, outcome, entries } = await fetchAll(
        harness,
        {
          locationFilter: { type: 'absolute', start: { group: 1, object: 0 }, endGroupDelta: 2 },
          groupOrder: 'descending',
        },
        { groupOrder: 'descending' }
      );

      expect(messages[0]).toMatchObject({ kind: 'fetch-ok', endLocation: { group: 3, object: 2 } });
      expect(locations(entries)).toEqual(allOf(3, 2, 1));
      expect(store.calls.map((call) => call.group)).toEqual([3, 2, 1]);
      expect(outcome).toEqual({ fin: true });
      await harness.finish();
    });

    it('gives every object the track’s default publisher priority', async () => {
      const harness = await makeHarness(protocol);

      register(harness, makeStore());

      const { entries } = await fetchAll(harness, {
        locationFilter: { type: 'absolute', start: { group: 0, object: 0 }, endGroupDelta: 0 },
      });

      expect(entries.every((entry) => entry.kind === 'object' && entry.priority === 77)).toBe(true);
      await harness.finish();
    });

    it('uses priority 128 when the track has no default publisher priority', async () => {
      const harness = await makeHarness(protocol);

      harness.session.registerTrack({
        trackNamespace: NAMESPACE,
        trackName: TRACK,
        getLargestObject: () => LARGEST,
        storedObjects: makeStore().source,
      });

      const { messages, entries } = await fetchAll(harness, {
        locationFilter: { type: 'absolute', start: LARGEST },
      });

      expect(messages[0]).toMatchObject({ kind: 'fetch-ok', trackProperties: [] });
      expect(entries.map((entry) => entry.kind === 'object' && entry.priority)).toEqual([128]);
      await harness.finish();
    });

    it('sends empty Track Properties when INCLUDE_PROPERTIES is 0', async () => {
      const harness = await makeHarness(protocol);

      register(harness, makeStore());

      const { messages, entries } = await fetchAll(harness, {
        includeProperties: 0,
        locationFilter: { type: 'absolute', start: { group: 4, object: 0 } },
      });

      expect(messages).toMatchObject([{ kind: 'fetch-ok', trackProperties: [] }]);
      // Object Properties are not Track Properties: the objects keep theirs.
      expect(entries.map((entry) => entry.kind === 'object' && entry.properties)).toEqual([
        [{ type: 2, value: 40 }],
        [{ type: 2, value: 41 }],
        [{ type: 2, value: 42 }],
      ]);
      await harness.finish();
    });
  });

  describe('gaps', () => {
    it('leaves missing objects and empty groups out without markers', async () => {
      const harness = await makeHarness(protocol);

      register(harness, makeStore({ groups: { 2: { omit: [1] }, 3: [] } }));

      const { messages, outcome, entries } = await fetchAll(harness, {
        locationFilter: { type: 'absolute', start: { group: 1, object: 0 }, endGroupDelta: 3, endObject: 2 },
      });

      expect(messages[0]).toMatchObject({ kind: 'fetch-ok', endLocation: LARGEST });
      expect(locations(entries)).toEqual([...allOf(1), '2/0', '2/2', ...allOf(4)]);
      expect(entries.some((entry) => entry.kind === 'end-of-range')).toBe(false);
      expect(outcome).toEqual({ fin: true });
      await harness.finish();
    });

    it('marks a range whose every group is unknown with one End of Unknown Range at the End Location', async () => {
      const harness = await makeHarness(protocol);

      register(harness, makeStore({ groups: { 3: 'unknown', 4: 'unknown' } }));

      const { messages, outcome, entries } = await fetchAll(harness, {
        locationFilter: { type: 'absolute', start: { group: 3, object: 0 } },
      });

      expect(messages[0]).toMatchObject({ kind: 'fetch-ok', endLocation: LARGEST });
      expect(entries).toEqual([{ kind: 'end-of-range', status: 'unknown', groupId: 4, objectId: 2 }]);
      // A FIN, not a reset: the marker covers the whole range, which is all unknown.
      expect(outcome).toEqual({ fin: true });
      await harness.finish();
    });

    it('resets the fetch stream with UNKNOWN_OBJECT_STATUS when an unknown group follows known ones', async () => {
      const harness = await makeHarness(protocol);

      register(harness, makeStore({ groups: { 4: 'unknown' } }));

      const { messages, outcome, entries } = await fetchAll(harness, {
        locationFilter: { type: 'absolute', start: { group: 2, object: 0 } },
      });

      // A marker would also cover group 3's tail, which is known not to exist; the reset says only that the next
      // object's status is unknown.
      expect(messages[0]).toMatchObject({ kind: 'fetch-ok', endLocation: LARGEST });
      expect(locations(entries)).toEqual(allOf(2, 3));
      expect(entries.some((entry) => entry.kind === 'end-of-range')).toBe(false);
      expect(outcome).toEqual({ fin: false, code: STREAM_RESET_CODE.UNKNOWN_OBJECT_STATUS });
      await harness.finish();
    });

    it('resets the fetch stream when a known empty group follows an unknown one', async () => {
      const harness = await makeHarness(protocol);

      register(harness, makeStore({ groups: { 3: 'unknown', 4: [] } }));

      const { outcome, entries } = await fetchAll(harness, {
        locationFilter: { type: 'absolute', start: { group: 3, object: 0 }, endGroupDelta: 1, endObject: 2 },
      });

      expect(entries).toEqual([]);
      expect(outcome).toEqual({ fin: false, code: STREAM_RESET_CODE.UNKNOWN_OBJECT_STATUS });
      await harness.finish();
    });

    it('refuses a whole-group FETCH whose end group has unknown status with INTERNAL_ERROR', async () => {
      const harness = await makeHarness(protocol);
      const store = makeStore({ groups: { 2: 'unknown' } });

      register(harness, store);

      // Its End Location, the group's last object, is unknown, so there is no FETCH_OK to send.
      const messages = await fetchRefused(harness, {
        locationFilter: { type: 'absolute', start: { group: 2, object: 0 }, endGroupDelta: 0 },
      });

      expect(messages).toMatchObject([{ kind: 'request-error', errorCode: REQUEST_ERROR_CODE.INTERNAL_ERROR }]);
      expect(store.calls).toHaveLength(1);
      await harness.finish();
    });

    it('resets the fetch stream with UNKNOWN_OBJECT_STATUS when an unknown group is followed by objects', async () => {
      const harness = await makeHarness(protocol);

      register(harness, makeStore({ groups: { 2: 'unknown' } }));

      const { request, messages, stream, outcome, entries } = await fetchAll(harness, {
        locationFilter: { type: 'absolute', start: { group: 1, object: 0 }, endGroupDelta: 2 },
      });

      // FETCH_OK went out first, then the objects ahead of the unknown group, then the reset.
      expect(messages).toMatchObject([{ kind: 'fetch-ok', endLocation: { group: 3, object: 2 } }]);
      expect(locations(entries)).toEqual(allOf(1));
      expect(stream.aborted()).toBe(true);
      expect(outcome).toEqual({ fin: false, code: STREAM_RESET_CODE.UNKNOWN_OBJECT_STATUS });
      expect(STREAM_RESET_CODE.UNKNOWN_OBJECT_STATUS).toBe(6);
      // The request stream still finishes cleanly.
      expect(request.failure()).toBeUndefined();
      await harness.finish();
    });
  });

  describe('reader failures', () => {
    it('resets the fetch stream with UNKNOWN_OBJECT_STATUS when a read fails after FETCH_OK', async () => {
      const harness = await makeHarness(protocol);

      register(harness, makeStore({ groups: { 3: new Error('disk gone') } }));

      const { request, messages, outcome, entries } = await fetchAll(harness, {
        locationFilter: { type: 'absolute', start: { group: 1, object: 0 }, endGroupDelta: 3, endObject: 2 },
      });

      expect(messages).toMatchObject([{ kind: 'fetch-ok', endLocation: LARGEST }]);
      expect(locations(entries)).toEqual(allOf(1, 2));
      expect(outcome).toEqual({ fin: false, code: STREAM_RESET_CODE.UNKNOWN_OBJECT_STATUS });
      expect(request.failure()).toBeUndefined();
      await harness.finish();
    });

    it('ends the request stream normally when a read fails after FETCH_OK: no reset, no STOP_SENDING', async () => {
      const harness = await makeHarness(protocol);

      register(harness, makeStore({ groups: { 3: new Error('disk gone') } }));

      // The peer's own request stream, so its writer can be checked after the failure.
      const stream = await harness.pair.server.createBidirectionalStream();
      const writer = stream.writable.getWriter();
      const parameters = {
        locationFilter: { type: 'absolute' as const, start: { group: 1, object: 0 }, endGroupDelta: 3, endObject: 2 },
      };

      await writer.write(
        encodeFetch({ requestId: 1, trackNamespace: NAMESPACE, trackName: TRACK, parameters }, harness.protocol)
      );
      expect(await outcomeOf(stream.readable)).toEqual({ fin: true });
      expect(await (await harness.dataStream(0)).outcome()).toEqual({
        fin: false,
        code: STREAM_RESET_CODE.UNKNOWN_OBJECT_STATUS,
      });
      await new Promise((resolve) => setTimeout(resolve, 20));
      // A cancellation would have stopped the peer's side too (STOP_SENDING), failing this FIN.
      await expect(writer.close()).resolves.toBeUndefined();
      await harness.finish();
    });

    it('resets the fetch stream with UNKNOWN_OBJECT_STATUS for an object the stream cannot carry, and FINs the request', async () => {
      const harness = await makeHarness(protocol);
      const oversize = { objectId: 0, payload: new Uint8Array(MAX_OBJECT_PAYLOAD_LENGTH + 1) };

      register(harness, makeStore({ groups: { 3: [oversize] } }));

      const { request, messages, outcome, entries } = await fetchAll(harness, {
        locationFilter: { type: 'absolute', start: { group: 1, object: 0 }, endGroupDelta: 3, endObject: 2 },
      });

      expect(messages).toMatchObject([{ kind: 'fetch-ok', endLocation: LARGEST }]);
      expect(locations(entries)).toEqual(allOf(1, 2));
      // Not CANCELLED: the publisher could not send the next object.
      expect(outcome).toEqual({ fin: false, code: STREAM_RESET_CODE.UNKNOWN_OBJECT_STATUS });
      expect(request.failure()).toBeUndefined();
      await harness.finish();
    });

    it('resets the fetch stream with UNKNOWN_OBJECT_STATUS when a read answers objects outside its range', async () => {
      const harness = await makeHarness(protocol);

      register(harness, makeStore({ groups: { 2: [storedObject(2, 0), storedObject(2, 5)] } }));

      const { outcome, entries } = await fetchAll(harness, {
        locationFilter: { type: 'absolute', start: { group: 1, object: 0 }, endGroupDelta: 1, endObject: 2 },
      });

      // The answer is checked before any of it is written.
      expect(locations(entries)).toEqual(allOf(1));
      expect(outcome).toEqual({ fin: false, code: STREAM_RESET_CODE.UNKNOWN_OBJECT_STATUS });
      await harness.finish();
    });

    it('answers REQUEST_ERROR INTERNAL_ERROR when the end group of a whole-group FETCH cannot be read', async () => {
      const harness = await makeHarness(protocol);
      const store = makeStore({ groups: { 3: new Error('disk gone') } });

      register(harness, store);

      const messages = await fetchRefused(harness, {
        locationFilter: { type: 'absolute', start: { group: 3, object: 0 }, endGroupDelta: 0 },
      });

      expect(messages).toMatchObject([{ kind: 'request-error', errorCode: REQUEST_ERROR_CODE.INTERNAL_ERROR }]);
      expect(store.calls).toHaveLength(1);
      await harness.finish();
    });
  });

  describe('cancellation', () => {
    it('resets the fetch stream with CANCELLED and aborts the read when the peer resets the request stream', async () => {
      const harness = await makeHarness(protocol);
      const hold = deferred();
      const store = makeStore({ groups: { 2: { hold: hold.promise } } });

      register(harness, store);

      const request = await sendFetch(harness, {
        locationFilter: { type: 'absolute', start: { group: 1, object: 0 }, endGroupDelta: 3, endObject: 2 },
      });

      await vi.waitFor(() => expect(store.callFor(2)).toHaveLength(1));

      const signal = store.callFor(2)[0]!.signal;
      const stream = await harness.dataStream(0);

      expect(signal.aborted).toBe(false);
      expect(store.callFor(1)[0]!.signal).toBe(signal);

      await request.reset(CANCEL_REASON);
      await vi.waitFor(() => expect(signal.aborted).toBe(true));

      expect(await stream.outcome()).toEqual({ fin: false, code: STREAM_RESET_CODE.CANCELLED });
      expect(stream.aborted()).toBe(true);
      // What was written before the cancel is whole objects of group 1, and nothing after the held group.
      const { entries } = await decodeFetchStream(stream.bytes());

      expect(locations(entries)).toEqual(allOf(1));
      // The held read never produces output: no read of a later group.
      expect(store.callFor(3)).toEqual([]);
      expect(store.callFor(4)).toEqual([]);
      hold.resolve();
      await harness.finish();
    });

    it('resets the fetch stream at once on cancel even while a read ignores its signal', async () => {
      const harness = await makeHarness(protocol);
      const stuck = deferred();
      const store = makeStore({ groups: { 2: { stuck: stuck.promise } } });

      register(harness, store);

      const request = await sendFetch(harness, {
        locationFilter: { type: 'absolute', start: { group: 1, object: 0 }, endGroupDelta: 3, endObject: 2 },
      });

      await vi.waitFor(() => expect(store.callFor(2)).toHaveLength(1));

      const stream = await harness.dataStream(0);

      await request.reset(CANCEL_REASON);

      // The read is still pending, and the stream is reset anyway.
      expect(await stream.outcome()).toEqual({ fin: false, code: STREAM_RESET_CODE.CANCELLED });
      expect(store.callFor(2)[0]!.signal.aborted).toBe(true);
      stuck.resolve();
      await harness.finish();
    });

    it('aborts the read and resets the request stream when the peer stops the fetch stream', async () => {
      const harness = await makeHarness(protocol);
      const hold = deferred();
      const store = makeStore({ groups: { 2: { hold: hold.promise } } });

      register(harness, store);

      const request = await sendFetch(harness, {
        locationFilter: { type: 'absolute', start: { group: 1, object: 0 }, endGroupDelta: 3, endObject: 2 },
      });

      await vi.waitFor(() => expect(store.callFor(2)).toHaveLength(1));

      const signal = store.callFor(2)[0]!.signal;
      const stream = await harness.dataStream(0);

      expect(signal.aborted).toBe(false);

      // STOP_SENDING on the fetch stream.
      await stream.readable.getReader().cancel(CANCEL_REASON);
      await vi.waitFor(() => expect(signal.aborted).toBe(true));
      await ended(request);

      // The response side is reset with CANCELLED (§3.2.4), after FETCH_OK.
      expect(request.failure()).toMatchObject({ streamErrorCode: STREAM_RESET_CODE.CANCELLED });
      expect(messagesOf(request, protocol)).toMatchObject([{ kind: 'fetch-ok' }]);
      expect(store.callFor(3)).toEqual([]);
      hold.resolve();
      await harness.finish();
    });

    it('cancels a fetch in flight when the track ends', async () => {
      const harness = await makeHarness(protocol);
      const hold = deferred();
      const store = makeStore({ groups: { 2: { hold: hold.promise } } });
      const registered = register(harness, store);

      const request = await sendFetch(harness, {
        locationFilter: { type: 'absolute', start: { group: 1, object: 0 }, endGroupDelta: 3, endObject: 2 },
      });

      await vi.waitFor(() => expect(store.callFor(2)).toHaveLength(1));

      const signal = store.callFor(2)[0]!.signal;
      const stream = await harness.dataStream(0);

      expect(signal.aborted).toBe(false);
      registered.end();
      await vi.waitFor(() => expect(signal.aborted).toBe(true));

      expect(await stream.outcome()).toEqual({ fin: false, code: STREAM_RESET_CODE.CANCELLED });
      await ended(request);
      expect(request.failure()).toMatchObject({ streamErrorCode: STREAM_RESET_CODE.CANCELLED });
      expect(store.callFor(3)).toEqual([]);
      hold.resolve();
      await harness.finish();
    });

    it('stops reading when the session is destroyed mid-fetch', async () => {
      const harness = await makeHarness(protocol);
      const store = makeStore({ groups: { 2: { hold: new Promise<void>(() => {}) } } });

      register(harness, store);
      await sendFetch(harness, {
        locationFilter: { type: 'absolute', start: { group: 1, object: 0 }, endGroupDelta: 3, endObject: 2 },
      });
      await vi.waitFor(() => expect(store.callFor(2)).toHaveLength(1));

      const signal = store.callFor(2)[0]!.signal;

      harness.session.destroy();
      await vi.waitFor(() => expect(signal.aborted).toBe(true));
      await harness.finish();
    });
  });

  describe('tracks that are not stored', () => {
    it('refuses a live track with NOT_SUPPORTED', async () => {
      const harness = await makeHarness(protocol);

      register(harness, undefined);

      const messages = await fetchRefused(harness, {});

      expect(messages).toMatchObject([{ kind: 'request-error', errorCode: REQUEST_ERROR_CODE.NOT_SUPPORTED }]);
      await harness.finish();
    });

    it('refuses a live track without a Largest Object with NOT_SUPPORTED', async () => {
      const harness = await makeHarness(protocol);

      harness.session.registerTrack({ trackNamespace: NAMESPACE, trackName: TRACK });

      const messages = await fetchRefused(harness, {});

      expect(messages).toMatchObject([{ kind: 'request-error', errorCode: REQUEST_ERROR_CODE.NOT_SUPPORTED }]);
      await harness.finish();
    });

    it('refuses an unregistered track name with NOT_SUPPORTED', async () => {
      const harness = await makeHarness(protocol);

      register(harness, makeStore());

      const messages = await fetchRefused(harness, {}, 'missing');

      expect(messages).toMatchObject([{ kind: 'request-error', errorCode: REQUEST_ERROR_CODE.NOT_SUPPORTED }]);
      await harness.finish();
    });
  });
});

// ---------------------------------------------------------------------------
// Fills
// ---------------------------------------------------------------------------

/** The relay's pull of the stored track: Next Object, plus a fill of the current group. */
async function subscribeForFill(harness: Harness, requestId = 1) {
  return rawSubscribe(harness.pair.server, NAMESPACE, TRACK, requestId, harness.protocol);
}

/** Wait for `count` data streams, and name each by its type: the fill fetch stream and the subgroup streams. */
async function classifyStreams(harness: Harness, count: number) {
  await vi.waitFor(() => expect(harness.streamCount()).toBe(count));

  const fetches: Awaited<ReturnType<Harness['dataStream']>>[] = [];
  const subgroups: Awaited<ReturnType<Harness['dataStream']>>[] = [];

  for (let index = 0; index < count; index += 1) {
    const stream = await harness.dataStream(index);

    await vi.waitFor(() => expect(stream.bytes().length).toBeGreaterThan(0));

    const type = await new StreamReader(readableOf(stream.bytes())).readVarint();

    if (type === STREAM_TYPE.FETCH_HEADER) fetches.push(stream);
    else if (isSubgroupHeaderType(type)) subgroups.push(stream);
  }

  return { fetches, subgroups };
}

async function decodeSubgroupStream(bytes: Uint8Array) {
  const reader = new StreamReader(readableOf(bytes));
  const header: SubgroupHeader = await readSubgroupHeader(reader, await reader.readVarint());
  const objects: MoqtObject[] = [];

  for await (const object of readSubgroupObjects(reader, header)) objects.push(object);

  return { header, objects };
}

describe.each(MOQT_PROTOCOL_IDS)('fills of a stored track on %s', (protocol) => {
  it('serves the fill on a fetch stream and ends the track with an End of Track object', async () => {
    const harness = await makeHarness(protocol);
    const store = makeStore();

    register(harness, store);

    const subscription = await subscribeForFill(harness, 7);

    await vi.waitFor(() => expect(subscription.received.length).toBeGreaterThan(0));
    expect(messagesOf(subscription, protocol)[0]).toMatchObject({
      kind: 'subscribe-ok',
      parameters: { largestObject: LARGEST },
    });

    const { fetches, subgroups } = await classifyStreams(harness, 2);

    expect(fetches).toHaveLength(1);
    expect(subgroups).toHaveLength(1);

    // The fill: group 4 from its start through Largest Object, then a FIN.
    const fill = await decodeFetchStream(fetches[0]!.bytes());

    expect(fill.requestId).toBe(7);
    expect(locations(fill.entries)).toEqual(allOf(4));
    expect(await fetches[0]!.outcome()).toEqual({ fin: true });
    expect(store.calls.map(({ group, startObject, endObject }) => ({ group, startObject, endObject }))).toEqual([
      { group: 4, startObject: 0, endObject: 2 },
    ]);

    // End of Track: one object right after Largest Object, on a subgroup stream of the subscription's alias.
    const end = await decodeSubgroupStream(subgroups[0]!.bytes());

    expect(end.header.trackAlias).toBe(7);
    expect(end.header.groupId).toBe(4);
    expect(end.header.firstObject).toBe(false);
    expect(end.objects).toHaveLength(1);
    expect(end.objects[0]).toMatchObject({
      groupId: 4,
      objectId: 3,
      status: 'end-of-track',
      payload: new Uint8Array(0),
    });
    expect(await subgroups[0]!.outcome()).toEqual({ fin: true });

    // The subscription itself carries on.
    expect(subscription.ended()).toBe(false);
    expect(messagesOf(subscription, protocol).map((message) => message.kind)).toEqual(['subscribe-ok']);
    await harness.finish();
  });

  it('tries the End of Track object again when its stream cannot be opened', async () => {
    const harness = await makeHarness(protocol);

    register(harness, makeStore());

    // The first stream for the subscription's alias fails to open, as under a transient transport error.
    const open = harness.session.openUniStream.bind(harness.session);
    let failures = 0;

    harness.session.openUniStream = async (trackAlias, options) => {
      if (failures === 0) {
        failures += 1;
        throw new Error('stream refused for now');
      }

      return open(trackAlias, options);
    };

    const subscription = await subscribeForFill(harness, 7);
    const { fetches, subgroups } = await classifyStreams(harness, 2);

    expect(failures).toBe(1);
    expect(fetches).toHaveLength(1);
    expect(subgroups).toHaveLength(1);

    const end = await decodeSubgroupStream(subgroups[0]!.bytes());

    expect(end.objects).toHaveLength(1);
    expect(end.objects[0]).toMatchObject({ groupId: 4, objectId: 3, status: 'end-of-track' });
    expect(await subgroups[0]!.outcome()).toEqual({ fin: true });
    expect(subscription.ended()).toBe(false);
    await harness.finish();
  });

  it('serves the fill without an End of Track object when the track continues', async () => {
    const harness = await makeHarness(protocol);

    register(harness, makeStore({ endOfTrack: false }));

    const subscription = await subscribeForFill(harness, 9);

    await vi.waitFor(() => expect(subscription.received.length).toBeGreaterThan(0));

    const { fetches, subgroups } = await classifyStreams(harness, 1);

    expect(subgroups).toEqual([]);

    const fill = await decodeFetchStream(fetches[0]!.bytes());

    expect(fill.requestId).toBe(9);
    expect(locations(fill.entries)).toEqual(allOf(4));
    expect(await fetches[0]!.outcome()).toEqual({ fin: true });
    // Nothing else opens: give a stray subgroup stream the chance to appear.
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(harness.streamCount()).toBe(1);
    expect(subscription.ended()).toBe(false);
    await harness.finish();
  });

  it('resets the fill stream with UNKNOWN_OBJECT_STATUS when a read fails, keeping the subscription', async () => {
    const harness = await makeHarness(protocol);

    register(harness, makeStore({ endOfTrack: false, groups: { 4: new Error('disk gone') } }));

    const subscription = await subscribeForFill(harness, 11);

    await vi.waitFor(() => expect(subscription.received.length).toBeGreaterThan(0));

    const { fetches } = await classifyStreams(harness, 1);

    expect(await fetches[0]!.outcome()).toEqual({ fin: false, code: STREAM_RESET_CODE.UNKNOWN_OBJECT_STATUS });
    expect((await decodeFetchStream(fetches[0]!.bytes())).requestId).toBe(11);

    await new Promise((resolve) => setTimeout(resolve, 20));
    // No PUBLISH_DONE: the subscription is live, a failed fill does not end it (§3.4.1).
    expect(messagesOf(subscription, protocol).map((message) => message.kind)).toEqual(['subscribe-ok']);
    expect(subscription.ended()).toBe(false);
    await harness.finish();
  });
});
