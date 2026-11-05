/**
 * Served namespaces on the publish session (`serveNamespace`): a SUBSCRIBE, FETCH or TRACK_STATUS for a track no
 * registered track answers, beneath a served prefix, is answered from the stored track `resolve` finds. The peer is raw,
 * acting as the relay, and every test runs on both protocol versions.
 */
import { setFlagsFromString } from 'node:v8';
import { runInNewContext } from 'node:vm';
import { describe, expect, it, vi } from 'vitest';

import { StreamReader } from '../protocol/bytes.js';
import {
  type ControlMessage,
  ControlMessageDeframer,
  decodeControlMessage,
  encodeFetch,
  encodeSetup,
  encodeSubscribe,
  encodeTrackStatus,
  type Location,
  type MessageParameters,
  MOQT_PROTOCOL_IDS,
  type MoqtProtocolId,
  PUBLISH_DONE_STATUS,
  REQUEST_ERROR_CODE,
  type TrackNamespace,
} from '../protocol/control-messages.js';
import { type FetchStreamEntry, readFetchEntries, readFetchHeader } from '../protocol/object-stream.js';
import {
  createMoqtPublishSession,
  DEFAULT_SERVED_MAX_TRACKS,
  MAX_REQUEST_STREAM_CREDIT,
  type MoqtPublishSessionCallbacks,
  SERVED_REQUEST_STREAM_MARGIN,
  type ServedNamespace,
  type ServeNamespaceOptions,
  type StoredTrackDefinition,
  type StoredTrackRequest,
} from '../protocol/publish-session.js';
import type { StoredObject } from '../protocol/stored-objects.js';
import { openRawRequest, type RawRequest, solicitNamespace } from './helpers/raw-peer.js';
import { createTransportPair } from './helpers/transport-pair.js';

const PREFIX = ['live', 'abc'];
const LARGEST: Location = { group: 4, object: 2 };
const TRACK_PROPERTIES = [
  { type: 0x04, value: 9 },
  { type: 0x0e, value: 77 },
];
const GROUPS = 5;
const OBJECTS_PER_GROUP = 3;

type Kind = StoredTrackRequest['kind'];
const KINDS: Kind[] = ['subscribe', 'fetch', 'track-status'];

// ---------------------------------------------------------------------------
// The stored definition a resolver answers
// ---------------------------------------------------------------------------

function storedObject(group: number, object: number): StoredObject {
  return {
    objectId: object,
    payload: new Uint8Array([group, object]),
    properties: [{ type: 2, value: group * 10 + object }],
  };
}

/** Groups 0..4 of objects 0..2, every payload `[group, object]`. */
function definition(
  options: {
    /** An explicit `undefined` is a track with nothing published. */
    largestObject?: Location | undefined;
    endOfTrack?: boolean;
  } = {}
): StoredTrackDefinition {
  const { endOfTrack = true } = options;

  return {
    trackProperties: TRACK_PROPERTIES,
    largestObject: 'largestObject' in options ? options.largestObject : LARGEST,
    storedObjects: {
      endOfTrack,
      async readObjects({ group, startObject, endObject }) {
        const objects: StoredObject[] = [];

        for (let object = startObject; object < OBJECTS_PER_GROUP; object += 1) {
          if (endObject !== undefined && object > endObject) break;
          if (group < GROUPS) objects.push(storedObject(group, object));
        }

        return objects;
      },
    },
  };
}

function deferred<T = void>() {
  let resolve!: (value: T) => void;
  let reject!: (reason: unknown) => void;
  const promise = new Promise<T>((done, fail) => {
    resolve = done;
    reject = fail;
  });

  return { promise, resolve, reject };
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

// ---------------------------------------------------------------------------
// The peer
// ---------------------------------------------------------------------------

/** Read a stream to its end (or its reset), whichever comes first, and give what arrived. */
async function drain(readable: ReadableStream<Uint8Array>): Promise<Uint8Array> {
  const reader = readable.getReader();
  const chunks: Uint8Array[] = [];

  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;

      chunks.push(value);
    }
  } catch {
    // A reset ends the read; what came before it is all there is.
  }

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

/** A FETCH_HEADER and the entries after it, decoded from the bytes of a fetch stream. */
async function decodeFetchStream(bytes: Uint8Array) {
  const reader = new StreamReader(readableOf(bytes));
  const type = await reader.readVarint();
  const { requestId } = await readFetchHeader(reader);
  const entries: FetchStreamEntry[] = [];

  for await (const entry of readFetchEntries(reader, 'ascending')) entries.push(entry);

  return { type, requestId, entries };
}

/** A publish session with a raw peer, which reads every unidirectional stream the session opens after its control one. */
async function makeHarness(
  protocol: MoqtProtocolId,
  callbacks: MoqtPublishSessionCallbacks = {},
  options: { forgetStreams?: boolean } = {}
) {
  const pair = createTransportPair({ protocol, ...options });
  const session = createMoqtPublishSession(pair.client, { callbacks });
  const streams = pair.server.incomingUnidirectionalStreams.getReader();
  const uni: Promise<Uint8Array>[] = [];

  void (async () => {
    let control = true;

    while (true) {
      const { done, value } = await streams.read();
      if (done) break;

      // The first is the session's control stream, which no test reads.
      if (control) control = false;
      else uni.push(drain(value));
    }
  })().catch(() => {});

  const setup = await pair.server.createUnidirectionalStream();

  await setup.getWriter().write(encodeSetup());
  await session.ready;

  let requestId = -1;
  const nextRequestId = () => {
    requestId += 2;
    return requestId;
  };

  /** The control messages the session wrote on a request stream so far, decoded for the protocol. */
  function messagesOf(request: RawRequest): ControlMessage[] {
    return [...new ControlMessageDeframer().push(request.raw())].map((frame) => decodeControlMessage(frame, protocol));
  }

  function send(
    kind: Kind,
    trackNamespace: TrackNamespace,
    trackName: string,
    parameters: MessageParameters = {}
  ): Promise<RawRequest> {
    const request = { requestId: nextRequestId(), trackNamespace, trackName, parameters };
    const encode = { subscribe: encodeSubscribe, fetch: encodeFetch, 'track-status': encodeTrackStatus }[kind];

    return openRawRequest(pair.server, encode(request, protocol));
  }

  /** A SUBSCRIBE that asks for nothing already published. */
  const subscribe = (trackNamespace: TrackNamespace, trackName: string) =>
    send('subscribe', trackNamespace, trackName, {
      forward: 1,
      subscriberPriority: 0,
      locationFilter: { type: 'next-object' },
    });

  const fetch = (trackNamespace: TrackNamespace, trackName: string, parameters: MessageParameters = {}) =>
    send('fetch', trackNamespace, trackName, parameters);

  /** Wait for the session to finish the request stream, and give what it wrote there. */
  async function finished(request: RawRequest): Promise<ControlMessage[]> {
    await vi.waitFor(() => expect(request.ended()).toBe(true));
    expect(request.failure()).toBeUndefined();
    return messagesOf(request);
  }

  /** Wait for the session's first message on a request stream that stays open (a live subscription). */
  async function firstMessage(request: RawRequest): Promise<ControlMessage> {
    await vi.waitFor(() => expect(messagesOf(request).length).toBeGreaterThan(0));
    return messagesOf(request)[0]!;
  }

  /** Send a request of `kind` and give what the session answered, for a request the session refuses. */
  async function refused(kind: Kind, trackNamespace: TrackNamespace, trackName: string) {
    const messages = await finished(await send(kind, trackNamespace, trackName));

    expect(messages).toHaveLength(1);
    return messages[0]!;
  }

  /** A FETCH over the whole track, finished: the FETCH_OK and the entries of the fetch stream it opened. */
  async function fetchedAll(trackNamespace: TrackNamespace, trackName: string, index: number) {
    const messages = await finished(await fetch(trackNamespace, trackName));

    if (messages[0]?.kind !== 'fetch-ok') return { messages, entries: [] as FetchStreamEntry[] };

    await vi.waitFor(() => expect(uni.length).toBeGreaterThan(index));
    return { messages, ...(await decodeFetchStream(await uni[index]!)) };
  }

  return {
    protocol,
    pair,
    session,
    send,
    subscribe,
    fetch,
    finished,
    firstMessage,
    refused,
    fetchedAll,
    messagesOf,
    /** How many unidirectional streams the session opened besides its control stream. */
    streamCount: () => uni.length,
    finish: async () => {
      session.destroy();
      await streams.cancel().catch(() => {});
    },
  };
}

type Harness = Awaited<ReturnType<typeof makeHarness>>;

/** `serveNamespace` over `PREFIX`, with a recorded resolver that finds `definition()` unless `answer` says otherwise. */
function serve(
  harness: Harness,
  answer: (request: StoredTrackRequest) => ReturnType<ServeNamespaceOptions['resolve']> = () => definition(),
  options: Partial<Omit<ServeNamespaceOptions, 'resolve'>> = {}
) {
  const resolve = vi.fn(answer);
  const served: ServedNamespace = harness.session.serveNamespace({
    trackNamespacePrefix: PREFIX,
    resolve,
    ...options,
  });

  return { resolve, served };
}

const requestsOf = (resolve: ReturnType<typeof serve>['resolve']) =>
  resolve.mock.calls.map(([{ path, trackName, kind }]) => ({ path: [...path], trackName, kind }));

describe.each(MOQT_PROTOCOL_IDS)('served namespaces on %s', (protocol) => {
  describe('answering from resolve', () => {
    it('answers a SUBSCRIBE beneath the prefix, resolving the path after the prefix', async () => {
      const harness = await makeHarness(protocol);
      const { resolve } = serve(harness);
      const request = await harness.subscribe([...PREFIX, 'cam', 'hd'], 'video');
      const first = await harness.firstMessage(request);

      expect(first).toMatchObject({
        kind: 'subscribe-ok',
        parameters: { largestObject: LARGEST },
        trackProperties: TRACK_PROPERTIES,
      });
      expect(requestsOf(resolve)).toEqual([{ path: ['cam', 'hd'], trackName: 'video', kind: 'subscribe' }]);
      expect(resolve.mock.calls[0]![0].signal.aborted).toBe(false);
      await harness.finish();
    });

    it('answers a FETCH, with FETCH_OK and the objects on the fetch stream', async () => {
      const harness = await makeHarness(protocol);
      const { resolve } = serve(harness);
      const request = await harness.fetch([...PREFIX, 'cam'], 'video', {
        locationFilter: { type: 'absolute', start: { group: 2, object: 0 }, endGroupDelta: 0 },
      });
      const messages = await harness.finished(request);

      expect(messages).toEqual([
        {
          kind: 'fetch-ok',
          endOfTrack: false,
          endLocation: { group: 2, object: 2 },
          parameters: {},
          trackProperties: TRACK_PROPERTIES,
        },
      ]);
      await vi.waitFor(() => expect(harness.streamCount()).toBe(1));
      expect(requestsOf(resolve)).toEqual([{ path: ['cam'], trackName: 'video', kind: 'fetch' }]);
      await harness.finish();
    });

    it('serves the objects of a FETCH from the resolved reader, as a registered stored track would', async () => {
      const harness = await makeHarness(protocol);

      serve(harness);

      const { messages, entries } = await harness.fetchedAll([...PREFIX, 'cam'], 'video', 0);

      expect(messages).toEqual([
        {
          kind: 'fetch-ok',
          endOfTrack: true,
          endLocation: LARGEST,
          parameters: {},
          trackProperties: TRACK_PROPERTIES,
        },
      ]);
      expect(entries).toHaveLength(GROUPS * OBJECTS_PER_GROUP);
      expect(entries.map((entry) => entry.kind === 'object' && [...entry.payload])).toEqual(
        Array.from({ length: GROUPS * OBJECTS_PER_GROUP }, (_, index) => [
          Math.floor(index / OBJECTS_PER_GROUP),
          index % OBJECTS_PER_GROUP,
        ])
      );
      expect(entries[4]).toMatchObject({
        kind: 'object',
        groupId: 1,
        objectId: 1,
        properties: [{ type: 2, value: 11 }],
      });
      await harness.finish();
    });

    it('reports End Of Track false when the resolved reader says the track continues', async () => {
      const harness = await makeHarness(protocol);

      serve(harness, () => definition({ endOfTrack: false }));

      const { messages } = await harness.fetchedAll([...PREFIX, 'cam'], 'video', 0);

      expect(messages[0]).toMatchObject({ kind: 'fetch-ok', endOfTrack: false, endLocation: LARGEST });
      await harness.finish();
    });

    it('refuses a FETCH with INVALID_RANGE for a resolved track with nothing published', async () => {
      const harness = await makeHarness(protocol);

      serve(harness, () => definition({ largestObject: undefined }));

      const error = await harness.refused('fetch', [...PREFIX, 'cam'], 'video');

      expect(error).toMatchObject({ kind: 'request-error', errorCode: REQUEST_ERROR_CODE.INVALID_RANGE });
      expect(harness.streamCount()).toBe(0);
      await harness.finish();
    });

    it('answers TRACK_STATUS with the properties and the Largest Object', async () => {
      const harness = await makeHarness(protocol);
      const { resolve } = serve(harness);
      const messages = await harness.finished(await harness.send('track-status', [...PREFIX, 'cam'], 'video'));

      expect(messages).toHaveLength(1);
      expect(messages[0]).toMatchObject({
        kind: 'request-ok',
        parameters: { largestObject: LARGEST },
        trackProperties: TRACK_PROPERTIES,
      });
      expect(requestsOf(resolve)).toEqual([{ path: ['cam'], trackName: 'video', kind: 'track-status' }]);
      await harness.finish();
    });

    it('answers TRACK_STATUS for a track with nothing published without a LARGEST_OBJECT', async () => {
      const harness = await makeHarness(protocol);

      serve(harness, () => definition({ largestObject: undefined }));

      const messages = await harness.finished(await harness.send('track-status', [...PREFIX, 'cam'], 'video'));

      expect(messages[0]).toMatchObject({ kind: 'request-ok' });
      expect((messages[0] as { parameters: object }).parameters).not.toHaveProperty('largestObject');
      await harness.finish();
    });

    it.each(KINDS)('resolves an empty path for a %s naming exactly the prefix namespace', async (kind) => {
      const harness = await makeHarness(protocol);
      const { resolve } = serve(harness);
      const request = await harness.send(kind, PREFIX, 'catalog');

      if (kind === 'subscribe') await harness.firstMessage(request);
      else await harness.finished(request);

      expect(requestsOf(resolve)).toEqual([{ path: [], trackName: 'catalog', kind }]);
      await harness.finish();
    });

    it('lets resolve answer asynchronously', async () => {
      const harness = await makeHarness(protocol);
      const { resolve } = serve(harness, async () => {
        await sleep(10);
        return definition();
      });
      const messages = await harness.finished(await harness.send('track-status', [...PREFIX, 'cam'], 'video'));

      expect(messages[0]).toMatchObject({ kind: 'request-ok', parameters: { largestObject: LARGEST } });
      expect(resolve).toHaveBeenCalledTimes(1);
      await harness.finish();
    });

    it('does not report a served track’s subscription through onTrackBinding', async () => {
      const bindings: unknown[] = [];
      const harness = await makeHarness(protocol, { onTrackBinding: (binding) => bindings.push(binding) });
      const { served } = serve(harness);
      const request = await harness.subscribe([...PREFIX, 'cam'], 'video');

      expect((await harness.firstMessage(request)).kind).toBe('subscribe-ok');
      await sleep(20);
      expect(bindings).toEqual([]);

      // Nor does its end: closing the namespace ends the subscription with PUBLISH_DONE.
      served.close();
      await vi.waitFor(() => expect(harness.messagesOf(request).map((m) => m.kind)).toContain('publish-done'));
      expect(bindings).toEqual([]);
      await harness.finish();
    });
  });

  describe('when resolve finds no track or fails', () => {
    it.each(KINDS)('refuses a %s with DOES_NOT_EXIST for null', async (kind) => {
      const harness = await makeHarness(protocol);
      const { resolve } = serve(harness, () => null);
      const error = await harness.refused(kind, [...PREFIX, 'cam'], 'video');

      expect(error).toMatchObject({
        kind: 'request-error',
        errorCode: REQUEST_ERROR_CODE.DOES_NOT_EXIST,
        reason: 'unknown track',
      });
      expect(resolve).toHaveBeenCalledTimes(1);
      expect(harness.streamCount()).toBe(0);
      await harness.finish();
    });

    it.each(KINDS)('refuses a %s with DOES_NOT_EXIST for undefined', async (kind) => {
      const harness = await makeHarness(protocol);

      serve(harness, () => undefined);

      const error = await harness.refused(kind, [...PREFIX, 'cam'], 'video');

      expect(error).toMatchObject({ kind: 'request-error', errorCode: REQUEST_ERROR_CODE.DOES_NOT_EXIST });
      await harness.finish();
    });

    it.each(KINDS)('refuses a %s with INTERNAL_ERROR when resolve throws, and serves the next', async (kind) => {
      const harness = await makeHarness(protocol);
      const { resolve } = serve(harness);

      resolve.mockImplementationOnce(() => {
        throw new Error('boom');
      });

      const error = await harness.refused(kind, [...PREFIX, 'cam'], 'video');

      expect(error).toMatchObject({
        kind: 'request-error',
        errorCode: REQUEST_ERROR_CODE.INTERNAL_ERROR,
        reason: 'could not resolve the track',
      });
      expect(harness.streamCount()).toBe(0);

      // The session is up: the same request now finds the track.
      const status = await harness.finished(await harness.send('track-status', [...PREFIX, 'cam'], 'video'));

      expect(status[0]).toMatchObject({ kind: 'request-ok', parameters: { largestObject: LARGEST } });
      expect(resolve).toHaveBeenCalledTimes(2);
      await harness.finish();
    });

    it.each(KINDS)('refuses a %s with INTERNAL_ERROR when resolve rejects, and serves the next', async (kind) => {
      const harness = await makeHarness(protocol);
      const { resolve } = serve(harness);

      resolve.mockImplementationOnce(() => Promise.reject(new Error('boom')));

      const error = await harness.refused(kind, [...PREFIX, 'cam'], 'video');

      expect(error).toMatchObject({
        kind: 'request-error',
        errorCode: REQUEST_ERROR_CODE.INTERNAL_ERROR,
        reason: 'could not resolve the track',
      });

      const fetched = await harness.fetchedAll([...PREFIX, 'cam'], 'video', 0);

      expect(fetched.messages[0]).toMatchObject({ kind: 'fetch-ok' });
      expect(resolve).toHaveBeenCalledTimes(2);
      await harness.finish();
    });

    it('does not cache a null answer or a failure', async () => {
      const harness = await makeHarness(protocol);
      const { resolve } = serve(harness);

      resolve.mockImplementationOnce(() => null);
      resolve.mockImplementationOnce(() => {
        throw new Error('boom');
      });

      expect((await harness.refused('fetch', [...PREFIX, 'cam'], 'video')).kind).toBe('request-error');
      expect((await harness.refused('fetch', [...PREFIX, 'cam'], 'video')).kind).toBe('request-error');
      expect(resolve).toHaveBeenCalledTimes(2);

      const status = await harness.finished(await harness.send('track-status', [...PREFIX, 'cam'], 'video'));

      expect(status[0]).toMatchObject({ kind: 'request-ok' });
      expect(resolve).toHaveBeenCalledTimes(3);
      await harness.finish();
    });

    it('refuses a definition with no reader with INTERNAL_ERROR', async () => {
      const harness = await makeHarness(protocol);

      serve(harness, () => ({ largestObject: LARGEST }) as unknown as StoredTrackDefinition);

      const error = await harness.refused('track-status', [...PREFIX, 'cam'], 'video');

      expect(error).toMatchObject({ kind: 'request-error', errorCode: REQUEST_ERROR_CODE.INTERNAL_ERROR });
      await harness.finish();
    });
  });

  describe('sharing a resolve', () => {
    it('answers requests that arrive together from one resolve', async () => {
      const harness = await makeHarness(protocol);
      const release = deferred<StoredTrackDefinition>();
      const { resolve } = serve(harness, () => release.promise);
      const first = await harness.fetch([...PREFIX, 'cam'], 'video');

      await vi.waitFor(() => expect(resolve).toHaveBeenCalledTimes(1));

      const second = await harness.fetch([...PREFIX, 'cam'], 'video');
      const subscription = await harness.subscribe([...PREFIX, 'cam'], 'video');

      // Let the later two reach the session while the resolve is pending.
      await sleep(30);
      expect(resolve).toHaveBeenCalledTimes(1);
      expect(harness.messagesOf(first)).toEqual([]);
      expect(harness.messagesOf(second)).toEqual([]);
      expect(harness.messagesOf(subscription)).toEqual([]);

      release.resolve(definition());

      expect((await harness.finished(first))[0]).toMatchObject({ kind: 'fetch-ok' });
      expect((await harness.finished(second))[0]).toMatchObject({ kind: 'fetch-ok' });
      expect(await harness.firstMessage(subscription)).toMatchObject({ kind: 'subscribe-ok' });
      // The request that asked first named the kind.
      expect(requestsOf(resolve)).toEqual([{ path: ['cam'], trackName: 'video', kind: 'fetch' }]);
      expect(resolve).toHaveBeenCalledTimes(1);
      await harness.finish();
    });

    it('shares a pending resolve with a request of another kind, and fails them all together', async () => {
      const harness = await makeHarness(protocol);
      const release = deferred<StoredTrackDefinition>();
      const { resolve } = serve(harness, () => release.promise);
      const subscription = await harness.subscribe([...PREFIX, 'cam'], 'video');

      await vi.waitFor(() => expect(resolve).toHaveBeenCalledTimes(1));

      const status = await harness.send('track-status', [...PREFIX, 'cam'], 'video');
      const fetching = await harness.fetch([...PREFIX, 'cam'], 'video');

      await sleep(30);
      release.reject(new Error('boom'));

      for (const request of [subscription, status, fetching]) {
        expect((await harness.finished(request))[0]).toMatchObject({
          kind: 'request-error',
          errorCode: REQUEST_ERROR_CODE.INTERNAL_ERROR,
        });
      }

      expect(requestsOf(resolve)).toEqual([{ path: ['cam'], trackName: 'video', kind: 'subscribe' }]);
      await harness.finish();
    });

    it('resolves different track names and different paths separately', async () => {
      const harness = await makeHarness(protocol);
      const { resolve } = serve(harness);

      for (const [path, trackName] of [
        [['a'], 'one'],
        [['a'], 'two'],
        [['b'], 'one'],
        [[], 'one'],
      ] as const) {
        const messages = await harness.finished(await harness.send('track-status', [...PREFIX, ...path], trackName));

        expect(messages[0]).toMatchObject({ kind: 'request-ok' });
      }

      expect(requestsOf(resolve)).toEqual([
        { path: ['a'], trackName: 'one', kind: 'track-status' },
        { path: ['a'], trackName: 'two', kind: 'track-status' },
        { path: ['b'], trackName: 'one', kind: 'track-status' },
        { path: [], trackName: 'one', kind: 'track-status' },
      ]);
      await harness.finish();
    });

    it('runs separate pending resolves side by side for different tracks', async () => {
      const harness = await makeHarness(protocol);
      const releases = new Map<string, ReturnType<typeof deferred<StoredTrackDefinition>>>();
      const { resolve } = serve(harness, ({ trackName }) => {
        const release = deferred<StoredTrackDefinition>();

        releases.set(trackName, release);
        return release.promise;
      });
      const one = await harness.fetch([...PREFIX, 'cam'], 'one');
      const two = await harness.fetch([...PREFIX, 'cam'], 'two');

      await vi.waitFor(() => expect(resolve).toHaveBeenCalledTimes(2));
      releases.get('two')!.resolve(definition());
      expect((await harness.finished(two))[0]).toMatchObject({ kind: 'fetch-ok' });
      expect(harness.messagesOf(one)).toEqual([]);
      releases.get('one')!.resolve(definition());
      expect((await harness.finished(one))[0]).toMatchObject({ kind: 'fetch-ok' });
      await harness.finish();
    });
  });

  describe('track identity', () => {
    it('keeps namespaces apart whose fields would join to the same string', async () => {
      const harness = await makeHarness(protocol);
      const { resolve } = serve(harness);

      expect((await harness.finished(await harness.fetch([...PREFIX, 'a/b'], 'video')))[0]).toMatchObject({
        kind: 'fetch-ok',
      });
      expect((await harness.finished(await harness.fetch([...PREFIX, 'a', 'b'], 'video')))[0]).toMatchObject({
        kind: 'fetch-ok',
      });
      expect(requestsOf(resolve).map(({ path }) => path)).toEqual([['a/b'], ['a', 'b']]);
      await harness.finish();
    });
  });

  describe('a resolve that settles after the session began closing', () => {
    it('serves nothing from it', async () => {
      const harness = await makeHarness(protocol);
      const release = deferred<StoredTrackDefinition>();
      const { resolve } = serve(harness, () => release.promise);
      const request = await harness.send('subscribe', [...PREFIX, 'cam'], 'video');

      await vi.waitFor(() => expect(resolve).toHaveBeenCalledTimes(1));
      harness.session.close();
      release.resolve(definition());
      await vi.waitFor(() => expect(request.ended()).toBe(true));

      expect(harness.messagesOf(request).map((message) => message.kind)).not.toContain('subscribe-ok');
      expect(harness.streamCount()).toBe(0);
      await harness.finish();
    });
  });

  describe('keeping found tracks', () => {
    it('keeps a found track for the requests after it', async () => {
      const harness = await makeHarness(protocol);
      const { resolve } = serve(harness);

      expect((await harness.fetchedAll([...PREFIX, 'cam'], 'video', 0)).messages[0]).toMatchObject({
        kind: 'fetch-ok',
      });
      expect(resolve).toHaveBeenCalledTimes(1);

      // The first FETCH is over; a second, and a TRACK_STATUS and a SUBSCRIBE, are served from the kept track.
      expect((await harness.fetchedAll([...PREFIX, 'cam'], 'video', 1)).messages[0]).toMatchObject({
        kind: 'fetch-ok',
      });

      const status = await harness.finished(await harness.send('track-status', [...PREFIX, 'cam'], 'video'));

      expect(status[0]).toMatchObject({ kind: 'request-ok' });

      const subscription = await harness.subscribe([...PREFIX, 'cam'], 'video');

      expect((await harness.firstMessage(subscription)).kind).toBe('subscribe-ok');
      expect(resolve).toHaveBeenCalledTimes(1);
      await harness.finish();
    });

    it('evicts a found track once it has been idle for idleTimeoutMs', async () => {
      const harness = await makeHarness(protocol);
      const { resolve } = serve(harness, undefined, { idleTimeoutMs: 150 });

      await harness.fetchedAll([...PREFIX, 'cam'], 'video', 0);
      expect(resolve).toHaveBeenCalledTimes(1);

      // Within the timeout the track is kept.
      await harness.finished(await harness.send('track-status', [...PREFIX, 'cam'], 'video'));
      expect(resolve).toHaveBeenCalledTimes(1);

      await sleep(500);

      const messages = await harness.finished(await harness.send('track-status', [...PREFIX, 'cam'], 'video'));

      expect(messages[0]).toMatchObject({ kind: 'request-ok' });
      expect(resolve).toHaveBeenCalledTimes(2);
      await harness.finish();
    });

    it('does not start the idle timer while a request holds the track', async () => {
      const harness = await makeHarness(protocol);
      const { resolve } = serve(harness, undefined, { idleTimeoutMs: 30 });
      const subscription = await harness.subscribe([...PREFIX, 'cam'], 'video');

      await harness.firstMessage(subscription);
      await sleep(150);

      const status = await harness.finished(await harness.send('track-status', [...PREFIX, 'cam'], 'video'));

      expect(status[0]).toMatchObject({ kind: 'request-ok' });
      expect(resolve).toHaveBeenCalledTimes(1);
      expect(harness.messagesOf(subscription).map((message) => message.kind)).toEqual(['subscribe-ok']);
      await harness.finish();
    });

    it('evicts the least recently used track past maxTracks', async () => {
      const harness = await makeHarness(protocol);
      const { resolve } = serve(harness, undefined, { maxTracks: 2 });
      const status = async (trackName: string) =>
        (await harness.finished(await harness.send('track-status', [...PREFIX, 'cam'], trackName)))[0];
      const names = () => requestsOf(resolve).map((request) => request.trackName);

      await status('a');
      await status('b');
      // Using `a` again makes `b` the least recently used.
      await status('a');
      expect(names()).toEqual(['a', 'b']);

      await status('c');
      expect(names()).toEqual(['a', 'b', 'c']);

      // `a` and `c` are kept; `b` was evicted.
      await status('a');
      await status('c');
      expect(names()).toEqual(['a', 'b', 'c']);

      expect(await status('b')).toMatchObject({ kind: 'request-ok' });
      expect(names()).toEqual(['a', 'b', 'c', 'b']);
      await harness.finish();
    });

    it('bounds found tracks by FETCH use as well', async () => {
      const harness = await makeHarness(protocol);
      const { resolve } = serve(harness, undefined, { maxTracks: 2 });

      await harness.fetchedAll([...PREFIX, 'cam'], 'a', 0);
      await harness.fetchedAll([...PREFIX, 'cam'], 'b', 1);
      await harness.fetchedAll([...PREFIX, 'cam'], 'c', 2);
      expect(resolve).toHaveBeenCalledTimes(3);

      // `c` and `b` stayed.
      await harness.fetchedAll([...PREFIX, 'cam'], 'c', 3);
      await harness.fetchedAll([...PREFIX, 'cam'], 'b', 4);
      expect(resolve).toHaveBeenCalledTimes(3);

      // `a` was the least recently used.
      await harness.fetchedAll([...PREFIX, 'cam'], 'a', 5);
      expect(resolve).toHaveBeenCalledTimes(4);
      await harness.finish();
    });

    it('never evicts a track with a live subscription, however small the bound and the timeout', async () => {
      const harness = await makeHarness(protocol);
      // `endOfTrack: false`, so the subscription opens no data stream of its own.
      const { resolve } = serve(harness, () => definition({ endOfTrack: false }), { maxTracks: 1, idleTimeoutMs: 0 });
      const subscription = await harness.subscribe([...PREFIX, 'cam'], 'a');

      expect((await harness.firstMessage(subscription)).kind).toBe('subscribe-ok');

      // Another track is found: the namespace is over its bound, and the one in use stays.
      expect((await harness.fetchedAll([...PREFIX, 'cam'], 'b', 0)).messages[0]).toMatchObject({ kind: 'fetch-ok' });
      await sleep(30);
      expect(resolve).toHaveBeenCalledTimes(2);
      expect(harness.messagesOf(subscription).map((message) => message.kind)).toEqual(['subscribe-ok']);

      // A FETCH for the track in use is served from it, without resolving.
      const meanwhile = await harness.fetchedAll([...PREFIX, 'cam'], 'a', 1);

      expect(meanwhile.messages[0]).toMatchObject({ kind: 'fetch-ok' });
      expect(resolve).toHaveBeenCalledTimes(2);
      expect(requestsOf(resolve).map((request) => request.trackName)).toEqual(['a', 'b']);
      expect(harness.messagesOf(subscription).map((message) => message.kind)).toEqual(['subscribe-ok']);

      // The one that was not in use did leave.
      await harness.fetchedAll([...PREFIX, 'cam'], 'b', 2);
      expect(resolve).toHaveBeenCalledTimes(3);
      expect(harness.messagesOf(subscription).map((message) => message.kind)).toEqual(['subscribe-ok']);
      await harness.finish();
    });

    it('holds a track while a FETCH on it is in flight', async () => {
      const harness = await makeHarness(protocol);
      const release = deferred();
      const { resolve } = serve(
        harness,
        ({ trackName }) => {
          const found = definition();

          if (trackName === 'slow') {
            const { readObjects } = found.storedObjects;

            found.storedObjects.readObjects = async (request) => {
              await release.promise;
              return readObjects.call(found.storedObjects, request);
            };
          }

          return found;
        },
        { maxTracks: 1, idleTimeoutMs: 0 }
      );
      const slow = await harness.fetch([...PREFIX, 'cam'], 'slow');

      await vi.waitFor(() => expect(resolve).toHaveBeenCalledTimes(1));
      await sleep(20);

      // Another track is found while the FETCH reads: the bound is exceeded, but `slow` is held.
      const other = await harness.finished(await harness.send('track-status', [...PREFIX, 'cam'], 'other'));

      expect(other[0]).toMatchObject({ kind: 'request-ok' });
      expect(slow.ended()).toBe(false);
      expect(resolve).toHaveBeenCalledTimes(2);

      // The FETCH holds `slow` meanwhile: another request for it is served without resolving.
      const again = await harness.finished(await harness.send('track-status', [...PREFIX, 'cam'], 'slow'));

      expect(again[0]).toMatchObject({ kind: 'request-ok' });
      expect(resolve).toHaveBeenCalledTimes(2);

      release.resolve();
      expect((await harness.finished(slow))[0]).toMatchObject({ kind: 'fetch-ok' });
      await vi.waitFor(() => expect(harness.streamCount()).toBe(1));
      await harness.finish();
    });

    it('trims back to maxTracks once the subscriptions that held tracks past it have ended', async () => {
      const harness = await makeHarness(protocol);
      const { resolve } = serve(harness, () => definition({ endOfTrack: false }), { maxTracks: 2 });
      const status = async (trackName: string) =>
        (await harness.finished(await harness.send('track-status', [...PREFIX, 'cam'], trackName)))[0];
      const subscriptions: RawRequest[] = [];

      // Three found tracks, each with a live subscription: all stay, over the bound.
      for (const name of ['a', 'b', 'c']) {
        subscriptions.push(await harness.subscribe([...PREFIX, 'cam'], name));
        expect((await harness.firstMessage(subscriptions.at(-1)!)).kind).toBe('subscribe-ok');
      }

      expect(resolve).toHaveBeenCalledTimes(3);
      await status('a');
      await status('b');
      await status('c');
      expect(resolve).toHaveBeenCalledTimes(3);

      // Two subscriptions end; a fourth track is found by FETCH.
      await subscriptions[0]!.fin();
      await subscriptions[1]!.fin();
      await vi.waitFor(() => expect(subscriptions[0]!.ended() && subscriptions[1]!.ended()).toBe(true));
      expect((await harness.fetchedAll([...PREFIX, 'cam'], 'd', 0)).messages[0]).toMatchObject({ kind: 'fetch-ok' });
      expect(resolve).toHaveBeenCalledTimes(4);

      // `c` is still subscribed and `d` is the newest; `a` and `b` left.
      await status('c');
      await status('d');
      expect(resolve).toHaveBeenCalledTimes(4);
      await status('b');
      expect(resolve).toHaveBeenCalledTimes(5);
      await status('a');
      expect(resolve).toHaveBeenCalledTimes(6);
      expect(requestsOf(resolve).map((request) => request.trackName)).toEqual(['a', 'b', 'c', 'd', 'b', 'a']);

      // The subscription of `c` was never touched.
      expect(harness.messagesOf(subscriptions[2]!).map((message) => message.kind)).toEqual(['subscribe-ok']);
      await harness.finish();
    });

    it('evicts by when a track was last asked for, not by when its last request ended', async () => {
      const harness = await makeHarness(protocol);
      const { resolve } = serve(harness, () => definition({ endOfTrack: false }), { maxTracks: 2 });
      const names = () => requestsOf(resolve).map((request) => request.trackName);

      // `x` is asked for first and held by a subscription; `y` is asked for after it and served at once.
      const x = await harness.subscribe([...PREFIX, 'cam'], 'x');

      expect((await harness.firstMessage(x)).kind).toBe('subscribe-ok');
      await harness.fetchedAll([...PREFIX, 'cam'], 'y', 0);

      // `x`'s request ends after `y`'s did, but `x` was asked for first, so it is the least recently used.
      await x.fin();
      await vi.waitFor(() => expect(x.ended()).toBe(true));
      await harness.fetchedAll([...PREFIX, 'cam'], 'z', 1);
      expect(names()).toEqual(['x', 'y', 'z']);

      await harness.fetchedAll([...PREFIX, 'cam'], 'y', 2);
      expect(names()).toEqual(['x', 'y', 'z']);
      await harness.fetchedAll([...PREFIX, 'cam'], 'x', 3);
      expect(names()).toEqual(['x', 'y', 'z', 'x']);
      await harness.finish();
    });

    it('keeps exactly the maxTracks most recently used tracks through many evictions', async () => {
      const harness = await makeHarness(protocol);
      const { resolve } = serve(harness, undefined, { maxTracks: 3 });
      const names = Array.from({ length: 20 }, (_, index) => `t${index}`);

      for (const [index, name] of names.entries()) await harness.fetchedAll([...PREFIX, 'cam'], name, index);

      expect(resolve).toHaveBeenCalledTimes(20);

      // The last three stay.
      for (const [index, name] of names.slice(-3).entries()) {
        await harness.fetchedAll([...PREFIX, 'cam'], name, names.length + index);
      }

      expect(resolve).toHaveBeenCalledTimes(20);

      // The one before them was evicted: it is found again, and the oldest of the three goes for it.
      await harness.fetchedAll([...PREFIX, 'cam'], 't16', 23);
      expect(resolve).toHaveBeenCalledTimes(21);
      await harness.fetchedAll([...PREFIX, 'cam'], 't19', 24);
      await harness.fetchedAll([...PREFIX, 'cam'], 't18', 25);
      expect(resolve).toHaveBeenCalledTimes(21);
      await harness.fetchedAll([...PREFIX, 'cam'], 't17', 26);
      expect(resolve).toHaveBeenCalledTimes(22);
      await harness.finish();
    });

    it('counts a served namespace\u2019s tracks from nothing again once it was closed and served anew', async () => {
      const harness = await makeHarness(protocol);
      const first = serve(harness, undefined, { maxTracks: 3 });

      for (let index = 0; index < 8; index += 1) {
        await harness.fetchedAll([...PREFIX, 'cam'], `t${index}`, index);
      }

      first.served.close();

      const second = serve(harness, undefined, { maxTracks: 2 });

      for (let index = 0; index < 5; index += 1) {
        await harness.fetchedAll([...PREFIX, 'cam'], `u${index}`, 8 + index);
      }

      expect(second.resolve).toHaveBeenCalledTimes(5);
      await harness.fetchedAll([...PREFIX, 'cam'], 'u4', 13);
      await harness.fetchedAll([...PREFIX, 'cam'], 'u3', 14);
      expect(second.resolve).toHaveBeenCalledTimes(5);
      await harness.fetchedAll([...PREFIX, 'cam'], 'u2', 15);
      expect(second.resolve).toHaveBeenCalledTimes(6);
      expect(first.resolve).toHaveBeenCalledTimes(8);
      await harness.finish();
    });
  });

  describe('registered tracks', () => {
    it('serves a registered track at a namespace inside the prefix without calling resolve', async () => {
      const harness = await makeHarness(protocol);
      const { resolve } = serve(harness);

      harness.session.registerTrack({
        trackNamespace: [...PREFIX, 'reg'],
        trackName: 'r',
        trackProperties: [{ type: 0x04, value: 1 }],
        getLargestObject: () => ({ group: 1, object: 0 }),
        storedObjects: definition().storedObjects,
      });

      const status = await harness.finished(await harness.send('track-status', [...PREFIX, 'reg'], 'r'));

      expect(status[0]).toMatchObject({
        kind: 'request-ok',
        parameters: { largestObject: { group: 1, object: 0 } },
        trackProperties: [{ type: 0x04, value: 1 }],
      });

      const fetched = await harness.fetchedAll([...PREFIX, 'reg'], 'r', 0);

      expect(fetched.messages[0]).toMatchObject({ kind: 'fetch-ok', endLocation: { group: 1, object: 0 } });

      const subscription = await harness.subscribe([...PREFIX, 'reg'], 'r');

      expect((await harness.firstMessage(subscription)).kind).toBe('subscribe-ok');
      expect(resolve).not.toHaveBeenCalled();
      await harness.finish();
    });

    it.each(KINDS)(
      'refuses a %s for an ended registered track with DOES_NOT_EXIST, without calling resolve',
      async (kind) => {
        const harness = await makeHarness(protocol);
        const { resolve } = serve(harness);
        const track = harness.session.registerTrack({
          trackNamespace: [...PREFIX, 'reg'],
          trackName: 'r',
          getLargestObject: () => LARGEST,
          storedObjects: definition().storedObjects,
        });

        track.end();

        const error = await harness.refused(kind, [...PREFIX, 'reg'], 'r');

        expect(error).toMatchObject({ kind: 'request-error', errorCode: REQUEST_ERROR_CODE.DOES_NOT_EXIST });
        expect(resolve).not.toHaveBeenCalled();
        await harness.finish();
      }
    );

    it('still resolves the other tracks of a namespace where one track is registered', async () => {
      const harness = await makeHarness(protocol);
      const { resolve } = serve(harness);

      harness.session.registerTrack({ trackNamespace: [...PREFIX, 'reg'], trackName: 'r' });

      const status = await harness.finished(await harness.send('track-status', [...PREFIX, 'reg'], 'other'));

      expect(status[0]).toMatchObject({ kind: 'request-ok' });
      expect(requestsOf(resolve)).toEqual([{ path: ['reg'], trackName: 'other', kind: 'track-status' }]);
      await harness.finish();
    });

    it('leaves a registered track outside the prefix as it was', async () => {
      const harness = await makeHarness(protocol);
      const { resolve } = serve(harness);

      harness.session.registerTrack({ trackNamespace: ['other'], trackName: 'live', getLargestObject: () => LARGEST });

      const status = await harness.finished(await harness.send('track-status', ['other'], 'live'));

      expect(status[0]).toMatchObject({ kind: 'request-ok', parameters: { largestObject: LARGEST } });
      expect(resolve).not.toHaveBeenCalled();
      await harness.finish();
    });
  });

  describe('outside the prefix', () => {
    it.each([
      ['a sibling namespace', ['live', 'other']],
      ['a namespace above the prefix', ['live']],
      ['an unrelated namespace', ['elsewhere', 'abc']],
    ])('is unchanged for %s', async (_label, namespace) => {
      const harness = await makeHarness(protocol);
      const { resolve } = serve(harness);

      expect(await harness.refused('subscribe', namespace, 'video')).toMatchObject({
        kind: 'request-error',
        errorCode: REQUEST_ERROR_CODE.DOES_NOT_EXIST,
      });
      expect(await harness.refused('fetch', namespace, 'video')).toMatchObject({
        kind: 'request-error',
        errorCode: REQUEST_ERROR_CODE.NOT_SUPPORTED,
        reason: 'publish-only endpoint',
      });
      expect(await harness.refused('track-status', namespace, 'video')).toMatchObject({
        kind: 'request-error',
        errorCode: REQUEST_ERROR_CODE.DOES_NOT_EXIST,
      });
      expect(resolve).not.toHaveBeenCalled();
      await harness.finish();
    });

    it('answers a FETCH for an unserved namespace NOT_SUPPORTED with no serveNamespace at all', async () => {
      const harness = await makeHarness(protocol);

      expect(await harness.refused('fetch', PREFIX, 'video')).toMatchObject({
        kind: 'request-error',
        errorCode: REQUEST_ERROR_CODE.NOT_SUPPORTED,
      });
      expect(await harness.refused('subscribe', PREFIX, 'video')).toMatchObject({
        kind: 'request-error',
        errorCode: REQUEST_ERROR_CODE.DOES_NOT_EXIST,
      });
      await harness.finish();
    });
  });

  describe('overlapping prefixes', () => {
    it('throws a RangeError for a prefix that contains a served one, or lies within it, or equals it', async () => {
      const harness = await makeHarness(protocol);
      const resolve = () => null;

      harness.session.serveNamespace({ trackNamespacePrefix: ['a', 'b'], resolve });

      expect(() => harness.session.serveNamespace({ trackNamespacePrefix: ['a'], resolve })).toThrow(RangeError);
      expect(() => harness.session.serveNamespace({ trackNamespacePrefix: [], resolve })).toThrow(RangeError);
      expect(() => harness.session.serveNamespace({ trackNamespacePrefix: ['a', 'b', 'c'], resolve })).toThrow(
        RangeError
      );
      expect(() => harness.session.serveNamespace({ trackNamespacePrefix: ['a', 'b'], resolve })).toThrow(RangeError);
      await harness.finish();
    });

    it('accepts a sibling prefix, and answers each from its own resolve', async () => {
      const harness = await makeHarness(protocol);
      const first = vi.fn((_request: StoredTrackRequest) => definition());
      const second = vi.fn((_request: StoredTrackRequest) => definition());

      harness.session.serveNamespace({ trackNamespacePrefix: ['a', 'b'], resolve: first });
      harness.session.serveNamespace({ trackNamespacePrefix: ['a', 'c'], resolve: second });
      // A prefix sharing only a leading field is a sibling, not an overlap; field boundaries are respected.
      harness.session.serveNamespace({ trackNamespacePrefix: ['a', 'bb'], resolve: () => null });

      await harness.finished(await harness.send('track-status', ['a', 'c', 'x'], 'video'));
      expect(first).not.toHaveBeenCalled();
      expect(second).toHaveBeenCalledTimes(1);
      expect(second.mock.calls[0]![0].path).toEqual(['x']);

      await harness.finished(await harness.send('track-status', ['a', 'b'], 'video'));
      expect(first).toHaveBeenCalledTimes(1);
      expect(first.mock.calls[0]![0].path).toEqual([]);
      await harness.finish();
    });

    it('accepts an overlapping prefix once the served one is closed', async () => {
      const harness = await makeHarness(protocol);
      const first = harness.session.serveNamespace({ trackNamespacePrefix: ['a', 'b'], resolve: () => null });

      first.close();
      expect(() => harness.session.serveNamespace({ trackNamespacePrefix: ['a'], resolve: () => null })).not.toThrow();
      await harness.finish();
    });

    it('reports the served prefix', async () => {
      const harness = await makeHarness(protocol);
      const { served } = serve(harness);

      expect(served.trackNamespacePrefix).toEqual(PREFIX);
      await harness.finish();
    });
  });

  describe('close()', () => {
    it('aborts the signal of a pending resolve and refuses the request waiting on it', async () => {
      const harness = await makeHarness(protocol);
      const release = deferred<StoredTrackDefinition>();
      const { resolve, served } = serve(harness, () => release.promise);
      const request = await harness.fetch([...PREFIX, 'cam'], 'video');

      await vi.waitFor(() => expect(resolve).toHaveBeenCalledTimes(1));

      const { signal } = resolve.mock.calls[0]![0];

      expect(signal.aborted).toBe(false);
      served.close();
      expect(signal.aborted).toBe(true);

      release.resolve(definition());

      const messages = await harness.finished(request);

      expect(messages).toHaveLength(1);
      expect(messages[0]).toMatchObject({ kind: 'request-error', errorCode: REQUEST_ERROR_CODE.DOES_NOT_EXIST });
      expect(harness.streamCount()).toBe(0);
      await harness.finish();
    });

    it('refuses the requests waiting on a resolve that ignores its signal at once', async () => {
      const harness = await makeHarness(protocol);
      const { resolve, served } = serve(harness, () => new Promise<StoredTrackDefinition>(() => {}));
      const request = await harness.fetch([...PREFIX, 'cam'], 'video');

      await vi.waitFor(() => expect(resolve).toHaveBeenCalledTimes(1));
      served.close();

      expect(await harness.finished(request)).toMatchObject([
        { kind: 'request-error', errorCode: REQUEST_ERROR_CODE.DOES_NOT_EXIST },
      ]);
      await harness.finish();
    });

    it('answers DOES_NOT_EXIST, not INTERNAL_ERROR, when the resolve rejects because it was aborted', async () => {
      const harness = await makeHarness(protocol);
      const { resolve, served } = serve(
        harness,
        ({ signal }) =>
          new Promise<StoredTrackDefinition>((_, reject) => {
            signal.addEventListener('abort', () => reject(signal.reason), { once: true });
          })
      );
      const request = await harness.send('subscribe', [...PREFIX, 'cam'], 'video');

      await vi.waitFor(() => expect(resolve).toHaveBeenCalledTimes(1));
      served.close();

      expect(await harness.finished(request)).toMatchObject([
        { kind: 'request-error', errorCode: REQUEST_ERROR_CODE.DOES_NOT_EXIST },
      ]);
      await harness.finish();
    });

    it('ends a live subscription on a found track with PUBLISH_DONE', async () => {
      const harness = await makeHarness(protocol);
      const { served } = serve(harness);
      const subscription = await harness.subscribe([...PREFIX, 'cam'], 'video');

      expect((await harness.firstMessage(subscription)).kind).toBe('subscribe-ok');
      served.close();
      await vi.waitFor(() =>
        expect(harness.messagesOf(subscription).map((message) => message.kind)).toContain('publish-done')
      );

      expect(harness.messagesOf(subscription)[1]).toMatchObject({
        kind: 'publish-done',
        statusCode: PUBLISH_DONE_STATUS.TRACK_ENDED,
      });
      await harness.finish();
    });

    /** After close() the prefix is a namespace nothing serves: SUBSCRIBE and TRACK_STATUS refused DOES_NOT_EXIST, FETCH NOT_SUPPORTED. */
    async function laterRequestRefused(kind: Kind) {
      const harness = await makeHarness(protocol);
      const { resolve, served } = serve(harness);
      const errorCode = kind === 'fetch' ? REQUEST_ERROR_CODE.NOT_SUPPORTED : REQUEST_ERROR_CODE.DOES_NOT_EXIST;

      // One track is found first, so close() has something to end.
      await harness.finished(await harness.send('track-status', [...PREFIX, 'cam'], 'video'));
      expect(resolve).toHaveBeenCalledTimes(1);

      served.close();

      expect(await harness.refused(kind, [...PREFIX, 'cam'], 'video')).toMatchObject({
        kind: 'request-error',
        errorCode,
      });
      expect(await harness.refused(kind, [...PREFIX, 'cam'], 'other')).toMatchObject({
        kind: 'request-error',
        errorCode,
      });
      expect(resolve).toHaveBeenCalledTimes(1);
      await harness.finish();
    }

    it.each(['subscribe', 'track-status', 'fetch'] as const)(
      'refuses a later %s as for a namespace nothing serves, without calling resolve',
      laterRequestRefused
    );

    it('is idempotent', async () => {
      const harness = await makeHarness(protocol);
      const { served } = serve(harness);

      served.close();
      expect(() => served.close()).not.toThrow();
      await harness.finish();
    });

    it('stops the session resolving anything once the session is destroyed, and aborts a pending resolve', async () => {
      const harness = await makeHarness(protocol);
      const release = deferred<StoredTrackDefinition>();
      const { resolve } = serve(harness, () => release.promise);

      await harness.fetch([...PREFIX, 'cam'], 'video');
      await vi.waitFor(() => expect(resolve).toHaveBeenCalledTimes(1));

      const { signal } = resolve.mock.calls[0]![0];

      harness.session.destroy();
      // The session drains its streams before it closes the transport, which is when the signal aborts.
      await vi.waitFor(() => expect(signal.aborted).toBe(true), { timeout: 5000 });
      release.resolve(definition());
      await harness.finish();
    });
  });

  describe('announcing', () => {
    it('lets a deferred announce out for a served namespace alone', async () => {
      const announced: TrackNamespace[] = [];
      const harness = await makeHarness(protocol, { onAnnounced: ({ namespace }) => announced.push(namespace) });

      harness.session.announce(PREFIX);

      const solicitation = await solicitNamespace(harness.pair.server, []);

      await vi.waitFor(() => expect(solicitation.received.map((m) => m.kind)).toEqual(['request-ok']));
      await sleep(20);
      expect(solicitation.received).toHaveLength(1);
      expect(announced).toEqual([]);

      serve(harness);
      await vi.waitFor(() => expect(solicitation.received.map((m) => m.kind)).toEqual(['request-ok', 'namespace']));
      expect(solicitation.received[1]).toMatchObject({ kind: 'namespace', trackNamespaceSuffix: PREFIX });
      expect(announced).toEqual([PREFIX]);
      await harness.finish();
    });

    it('announces at once when the served namespace is there before the solicitation', async () => {
      const announced: TrackNamespace[] = [];
      const harness = await makeHarness(protocol, { onAnnounced: ({ namespace }) => announced.push(namespace) });

      harness.session.announce(PREFIX);
      serve(harness);

      const solicitation = await solicitNamespace(harness.pair.server, []);

      await vi.waitFor(() => expect(solicitation.received.map((m) => m.kind)).toEqual(['request-ok', 'namespace']));
      expect(announced).toEqual([PREFIX]);
      await harness.finish();
    });
  });

  describe('request stream credit', () => {
    /** Install a spy for the transport's `raiseIncomingBidirectionalStreamLimit` on the session's end of the pair. */
    function spyOnCredit(harness: Harness) {
      const raise = vi.fn<(count: number) => void>();

      harness.pair.client.raiseIncomingBidirectionalStreamLimit = raise;
      return raise;
    }

    const valuesOf = (raise: ReturnType<typeof spyOnCredit>) => raise.mock.calls.map(([count]) => count);

    /** A request stream the peer opened and wrote nothing on, so the session's handler waits on it. */
    async function openIdle(harness: Harness, count: number) {
      const streams: Awaited<ReturnType<typeof harness.pair.server.createBidirectionalStream>>[] = [];

      for (let i = 0; i < count; i += 1) streams.push(await harness.pair.server.createBidirectionalStream());

      return streams;
    }

    it.each([
      { maxTracks: undefined, asked: SERVED_REQUEST_STREAM_MARGIN + DEFAULT_SERVED_MAX_TRACKS, label: 'by default' },
      { maxTracks: 10, asked: 266, label: 'for maxTracks 10' },
      { maxTracks: 70_000, asked: MAX_REQUEST_STREAM_CREDIT, label: 'for a maxTracks past the cap' },
    ])('asks the transport for $asked streams once, $label', async ({ maxTracks, asked }) => {
      const harness = await makeHarness(protocol);
      const raise = spyOnCredit(harness);

      expect(raise).not.toHaveBeenCalled();
      serve(harness, undefined, maxTracks === undefined ? {} : { maxTracks });

      expect(raise).toHaveBeenCalledTimes(1);
      expect(raise).toHaveBeenCalledWith(asked);
      expect(raise.mock.contexts[0]).toBe(harness.pair.client);
      await harness.finish();
    });

    it('does not ask again for a second namespace with a smaller bound, and asks for a larger one', async () => {
      const harness = await makeHarness(protocol);
      const raise = spyOnCredit(harness);

      serve(harness, undefined, { maxTracks: 100 });
      expect(valuesOf(raise)).toEqual([356]);

      harness.session.serveNamespace({ trackNamespacePrefix: ['live', 'other'], resolve: () => null, maxTracks: 10 });
      harness.session.serveNamespace({ trackNamespacePrefix: ['live', 'same'], resolve: () => null, maxTracks: 100 });
      expect(valuesOf(raise)).toEqual([356]);

      harness.session.serveNamespace({ trackNamespacePrefix: ['live', 'big'], resolve: () => null, maxTracks: 2000 });
      expect(valuesOf(raise)).toEqual([356, 2256]);
      expect(raise.mock.contexts.every((context) => context === harness.pair.client)).toBe(true);
      await harness.finish();
    });

    it('does not lower the credit when a served namespace closes', async () => {
      const harness = await makeHarness(protocol);
      const raise = spyOnCredit(harness);
      const { served } = serve(harness, undefined, { maxTracks: 100 });

      served.close();
      harness.session.serveNamespace({ trackNamespacePrefix: ['live', 'other'], resolve: () => null, maxTracks: 10 });
      expect(valuesOf(raise)).toEqual([356]);
      await harness.finish();
    });

    it('never asks without a served namespace, however many requests are open', async () => {
      const harness = await makeHarness(protocol);
      const raise = spyOnCredit(harness);

      harness.session.registerTrack({
        trackNamespace: ['registered'],
        trackName: 'r',
        getLargestObject: () => LARGEST,
        storedObjects: definition().storedObjects,
      });

      const idle = await openIdle(harness, 300);

      // The streams are accepted in order: once this one is answered, the 300 before it were accepted.
      const status = await harness.finished(await harness.send('track-status', ['registered'], 'r'));

      expect(status[0]).toMatchObject({ kind: 'request-ok' });
      expect(raise).not.toHaveBeenCalled();

      await Promise.all(idle.map((stream) => stream.writable.abort().catch(() => {})));
      await harness.finish();
    });

    it('doubles the credit whenever more than half of it is in use', async () => {
      const harness = await makeHarness(protocol);
      const raise = spyOnCredit(harness);

      serve(harness, undefined, { maxTracks: 1 });
      expect(valuesOf(raise)).toEqual([257]);

      // 127 idle streams and one answered one: 128 requests, which is not more than half of 257.
      const open = await openIdle(harness, 127);

      expect((await harness.finished(await harness.send('track-status', [...PREFIX, 'cam'], 'a')))[0]).toMatchObject({
        kind: 'request-ok',
      });
      open.push(...(await openIdle(harness, 1)));
      await sleep(30);
      expect(valuesOf(raise)).toEqual([257]);

      // The 129th request stream is more than half.
      open.push(...(await openIdle(harness, 1)));
      await vi.waitFor(() => expect(valuesOf(raise)).toEqual([257, 514]));

      // 257 are not more than half of 514; the 258th is.
      open.push(...(await openIdle(harness, 128)));
      await sleep(30);
      expect(valuesOf(raise)).toEqual([257, 514]);

      open.push(...(await openIdle(harness, 1)));
      await vi.waitFor(() => expect(valuesOf(raise)).toEqual([257, 514, 1028]));
      expect(raise.mock.contexts.every((context) => context === harness.pair.client)).toBe(true);

      // The streams end: nothing lowers the credit, and a new request needs no more.
      await Promise.all(open.map((stream) => stream.writable.abort().catch(() => {})));
      await Promise.all(open.map((stream) => stream.readable.cancel().catch(() => {})));
      expect((await harness.finished(await harness.send('track-status', [...PREFIX, 'cam'], 'b')))[0]).toMatchObject({
        kind: 'request-ok',
      });
      expect(valuesOf(raise)).toEqual([257, 514, 1028]);
      await harness.finish();
    });

    it('stops counting a request once it has been answered: FETCHes, refusals and TRACK_STATUS', async () => {
      const harness = await makeHarness(protocol);
      const raise = spyOnCredit(harness);

      serve(harness, (request) => (request.trackName.startsWith('gone') ? null : definition()), { maxTracks: 1 });

      // 100 answered requests one after another: were they still counted, the idle ones below would raise sooner.
      for (let i = 0; i < 40; i += 1) await harness.fetchedAll([...PREFIX, 'cam'], `t${i % 3}`, i);
      for (let i = 0; i < 30; i += 1) await harness.refused('fetch', [...PREFIX, 'cam'], `gone${i}`);
      for (let i = 0; i < 30; i += 1)
        await harness.finished(await harness.send('track-status', [...PREFIX, 'cam'], `t${i}`));
      await sleep(30);
      expect(valuesOf(raise)).toEqual([257]);

      // None of them still counts: 128 open now are not more than half, the 129th is.
      const open = await openIdle(harness, 128);

      await sleep(30);
      expect(valuesOf(raise)).toEqual([257]);
      open.push(...(await openIdle(harness, 1)));
      await vi.waitFor(() => expect(valuesOf(raise)).toEqual([257, 514]));
      await harness.finish();
    }, 30_000);

    it('counts a live subscription as an open request until the peer ends it', async () => {
      const harness = await makeHarness(protocol);
      const raise = spyOnCredit(harness);

      serve(harness, () => definition({ endOfTrack: false }), { maxTracks: 1 });

      const subscriptions: RawRequest[] = [];

      // Half of 257 is 128.5: 129 live subscriptions are more than half.
      for (let i = 0; i < 128; i += 1) subscriptions.push(await harness.subscribe([...PREFIX, 'cam'], `t${i}`));

      expect((await harness.firstMessage(subscriptions[127]!)).kind).toBe('subscribe-ok');
      expect(valuesOf(raise)).toEqual([257]);

      // Ending one makes room for the next without a raise.
      await subscriptions[0]!.fin();
      await vi.waitFor(() => expect(subscriptions[0]!.ended()).toBe(true));
      await sleep(30);
      subscriptions.push(await harness.subscribe([...PREFIX, 'cam'], 't128'));
      expect((await harness.firstMessage(subscriptions[128]!)).kind).toBe('subscribe-ok');
      expect(valuesOf(raise)).toEqual([257]);

      subscriptions.push(await harness.subscribe([...PREFIX, 'cam'], 't129'));
      await vi.waitFor(() => expect(valuesOf(raise)).toEqual([257, 514]));
      await harness.finish();
    });

    it('keeps serving requests when the transport method throws', async () => {
      const harness = await makeHarness(protocol);
      const raise = vi.fn(() => {
        throw new Error('the transport is going away');
      });

      harness.pair.client.raiseIncomingBidirectionalStreamLimit = raise;

      const { resolve } = serve(harness, undefined, { maxTracks: 1 });
      const request = await harness.subscribe([...PREFIX, 'cam'], 'video');

      expect((await harness.firstMessage(request)).kind).toBe('subscribe-ok');
      expect(resolve).toHaveBeenCalledTimes(1);

      // Enough open requests for a raise, which throws too.
      const open = await openIdle(harness, 129);

      await vi.waitFor(() => expect(raise).toHaveBeenCalledTimes(2));

      const status = await harness.finished(await harness.send('track-status', [...PREFIX, 'cam'], 'other'));

      expect(status[0]).toMatchObject({ kind: 'request-ok' });
      await Promise.all(open.map((stream) => stream.writable.abort().catch(() => {})));
      await harness.finish();
    });

    it('serves a namespace on a transport without the method', async () => {
      const harness = await makeHarness(protocol);

      expect(harness.pair.client.raiseIncomingBidirectionalStreamLimit).toBeUndefined();
      serve(harness, undefined, { maxTracks: 1 });

      const open = await openIdle(harness, 200);
      const status = await harness.finished(await harness.send('track-status', [...PREFIX, 'cam'], 'video'));

      expect(status[0]).toMatchObject({ kind: 'request-ok' });
      await Promise.all(open.map((stream) => stream.writable.abort().catch(() => {})));
      await harness.finish();
    });
  });

  describe('subscriptions by track alias', () => {
    it('opens a data stream for the alias asked and for no other, however many subscriptions are live', async () => {
      const harness = await makeHarness(protocol);
      const { served } = serve(harness, () => definition({ endOfTrack: false }));
      const subscriptions: RawRequest[] = [];
      // The harness numbers the peer's requests 1, 3, 5, ..., and a SUBSCRIBE's request ID is its track alias.
      const aliasOf = (index: number) => 2 * index + 1;

      for (let i = 0; i < 40; i += 1) subscriptions.push(await harness.subscribe([...PREFIX, 'cam'], `t${i}`));
      for (const subscription of subscriptions)
        expect((await harness.firstMessage(subscription)).kind).toBe('subscribe-ok');

      expect(harness.streamCount()).toBe(0);

      const stream = await harness.session.openUniStream(aliasOf(11));

      await stream.close();
      await vi.waitFor(() => expect(harness.streamCount()).toBe(1));

      await expect(harness.session.openUniStream(aliasOf(40))).rejects.toThrow('no live subscription for track alias');
      await expect(harness.session.openUniStream(2)).rejects.toThrow('no live subscription for track alias');
      await expect(harness.session.openUniStream(aliasOf(0) - 1)).rejects.toThrow('no live subscription');
      await expect(harness.session.openUniStream(1_000_001)).rejects.toThrow('no live subscription');

      // The stream was counted by the subscription of its alias and by no other.
      served.close();
      await Promise.all(
        subscriptions.map((subscription) =>
          vi.waitFor(() => expect(harness.messagesOf(subscription).map((m) => m.kind)).toContain('publish-done'))
        )
      );

      subscriptions.forEach((subscription, index) => {
        expect(harness.messagesOf(subscription)[1]).toMatchObject({
          kind: 'publish-done',
          streamCount: index === 11 ? 1 : 0,
        });
      });
      await harness.finish();
    });

    it('refuses an alias once its subscription ended, and leaves the others open', async () => {
      const harness = await makeHarness(protocol);

      serve(harness, () => definition({ endOfTrack: false }));

      const subscriptions: RawRequest[] = [];

      for (let i = 0; i < 25; i += 1) subscriptions.push(await harness.subscribe([...PREFIX, 'cam'], `t${i}`));
      for (const subscription of subscriptions) await harness.firstMessage(subscription);

      // The peer cancels the subscription of track alias 7 (the fourth request) and finishes the one of alias 21.
      await (await harness.session.openUniStream(7)).close();
      await subscriptions[3]!.reset();
      await vi.waitFor(() => expect(harness.session.openUniStream(7)).rejects.toThrow('no live subscription'));
      await subscriptions[10]!.fin();
      await vi.waitFor(() => expect(harness.session.openUniStream(21)).rejects.toThrow('no live subscription'));

      for (const index of [0, 1, 2, 4, 9, 11, 24]) {
        await (await harness.session.openUniStream(2 * index + 1)).close();
      }

      await harness.finish();
    });
  });
});

describe('a refused request leaves nothing behind', () => {
  /** A full collection, through `gc` exposed at run time, since vitest starts Node without --expose-gc. */
  function collect(): void {
    setFlagsFromString('--expose-gc');
    (runInNewContext('gc') as () => void)();
  }

  it('keeps the heap flat over 20,000 requests that resolve refuses', async () => {
    const protocol = MOQT_PROTOCOL_IDS[0]!;
    // The pair forgets each stream it hands out, and the resolver is no vi.fn, which would keep every call's arguments.
    const harness = await makeHarness(protocol, {}, { forgetStreams: true });
    harness.session.serveNamespace({ trackNamespacePrefix: PREFIX, resolve: () => null });
    let requestId = -1;

    /** `count` TRACK_STATUS requests for tracks resolve refuses, 200 at a time, each read to its end. */
    async function refuse(count: number): Promise<void> {
      for (let sent = 0; sent < count; sent += 200) {
        await Promise.all(
          Array.from({ length: 200 }, async (_, index) => {
            requestId += 2;
            const request = {
              requestId,
              trackNamespace: [...PREFIX, 'cam'],
              trackName: `t${sent + index}`,
              parameters: {},
            };
            const stream = await harness.pair.server.createBidirectionalStream();
            const writer = stream.writable.getWriter();

            await writer.write(encodeTrackStatus(request, protocol));
            await drain(stream.readable);
            await writer.close().catch(() => {});
          })
        );
      }
    }

    // Warm up first, so what the session allocates once is in the baseline.
    await refuse(2_000);
    collect();
    const before = process.memoryUsage().heapUsed;

    await refuse(20_000);
    collect();
    const grown = process.memoryUsage().heapUsed - before;

    // A resolve that left a reaction on a promise living as long as the served namespace kept about 300 bytes per
    // request, 6 MB here; without it the heap grows by under 1 MB.
    expect(grown).toBeLessThan(3_000_000);
    await harness.finish();
  }, 60_000);
});
