import { setFlagsFromString } from 'node:v8';
import { runInNewContext } from 'node:vm';

import { afterEach, beforeEach, describe, expect, it, type MockInstance, vi } from 'vitest';

import { ByteWriter, StreamReader, utf8Encode } from '../protocol/bytes.js';
import {
  type ControlMessage,
  ControlMessageDeframer,
  decodeControlMessage,
  encodeFetchOk,
  encodeGoaway,
  encodeNamespace,
  encodeNamespaceDone,
  encodePublish,
  encodePublishDone,
  encodePublishNamespace,
  encodePublishStateNotify,
  encodeRequestError,
  encodeRequestOk,
  encodeSetup,
  encodeSubscribe,
  encodeSubscribeOk,
  encodeSubscribeTracks,
  type KeyValuePair,
  type LocationFilter,
  type MessageParameters,
  MOQT_PROTOCOL_ID,
  MOQT_PROTOCOL_IDS,
  type MoqtProtocolId,
  PUBLISH_DONE_STATUS,
  REQUEST_ERROR_CODE,
  SETUP_OPTION,
} from '../protocol/control-messages.js';
import { MoqtProtocolError, SESSION_ERROR } from '../protocol/errors.js';
import type { MoqtObject } from '../protocol/object-stream.js';
import type { BidirectionalStreamLike } from '../protocol/request-stream.js';
import {
  createMoqtSession,
  isStreamFailure,
  type MoqtSession,
  type MoqtSessionCallbacks,
  type MoqtSessionConfig,
  type MoqtTransport,
} from '../protocol/session.js';

// ============================================================================
// In-memory transport fake — the same seam pattern as SPF's fetch injection.
// ============================================================================

interface PushChannel<T> {
  stream: ReadableStream<T>;
  push(value: T): void;
  close(): void;
}

function pushChannel<T>(): PushChannel<T> {
  let controller!: ReadableStreamDefaultController<T>;
  const stream = new ReadableStream<T>({
    start(c) {
      controller = c;
    },
  });

  return {
    stream,
    push: (value) => controller.enqueue(value),
    close: () => controller.close(),
  };
}

/** Server-side view of one client-initiated bidirectional stream. */
interface ServerRequestStream {
  /** Decoded control messages received from the client, in order. */
  messages: ControlMessage[];
  /** The client's bytes as they arrived. */
  raw: Uint8Array[];
  /** Resolves when the first client message has been decoded. */
  firstMessage: Promise<ControlMessage>;
  /** Resolves when the client's direction ends: `fin` for a clean FIN, `reset` for a reset. */
  clientEnd: Promise<'fin' | 'reset'>;
  send(bytes: Uint8Array): Promise<void>;
  fin(): Promise<void>;
  reset(reason?: unknown): void;
}

function createFakeTransport(protocol: MoqtProtocolId = MOQT_PROTOCOL_ID) {
  const incomingUni = pushChannel<ReadableStream<Uint8Array>>();
  const incomingBidi = pushChannel<BidirectionalStreamLike>();
  const clientUniStreams: ReadableStream<Uint8Array>[] = [];
  const requestStreams: ServerRequestStream[] = [];
  const requestWaiters: ((stream: ServerRequestStream) => void)[] = [];
  let closeInfo: { closeCode?: number; reason?: string } | undefined;
  let resolveClosed!: (info: unknown) => void;
  const closed = new Promise<unknown>((resolve) => {
    resolveClosed = resolve;
  });

  const transport: MoqtTransport = {
    protocol,
    incomingUnidirectionalStreams: incomingUni.stream,
    incomingBidirectionalStreams: incomingBidi.stream,
    async createUnidirectionalStream() {
      const pipe = new TransformStream<Uint8Array, Uint8Array>();

      clientUniStreams.push(pipe.readable);
      return pipe.writable;
    },
    async createBidirectionalStream() {
      const clientToServer = new TransformStream<Uint8Array, Uint8Array>();
      const serverToClient = new TransformStream<Uint8Array, Uint8Array>();
      const writer = serverToClient.writable.getWriter();

      const messages: ControlMessage[] = [];
      const raw: Uint8Array[] = [];
      let resolveFirst!: (message: ControlMessage) => void;
      const firstMessage = new Promise<ControlMessage>((resolve) => {
        resolveFirst = resolve;
      });
      let resolveClientEnd!: (end: 'fin' | 'reset') => void;
      const clientEnd = new Promise<'fin' | 'reset'>((resolve) => {
        resolveClientEnd = resolve;
      });

      // Server-side read pump for the client's messages.
      void (async () => {
        const reader = clientToServer.readable.getReader();
        const deframer = new ControlMessageDeframer();

        try {
          while (true) {
            const { done, value } = await reader.read();
            if (done) {
              resolveClientEnd('fin');
              break;
            }

            raw.push(value);

            for (const frame of deframer.push(value)) {
              const message = decodeControlMessage(frame, protocol);

              messages.push(message);

              if (messages.length === 1) resolveFirst(message);
            }
          }
        } catch {
          // client reset its sending direction
          resolveClientEnd('reset');
        }
      })();

      const serverStream: ServerRequestStream = {
        messages,
        raw,
        firstMessage,
        clientEnd,
        send: (bytes) => writer.write(bytes),
        fin: () => writer.close(),
        reset: (reason) => {
          writer.abort(reason).catch(() => {});
        },
      };

      requestStreams.push(serverStream);
      requestWaiters.shift()?.(serverStream);
      return { readable: serverToClient.readable, writable: clientToServer.writable };
    },
    close(info) {
      closeInfo = info;
      resolveClosed(info);
    },
    closed,
  };

  return {
    transport,
    /** The SETUP control stream the client opened (first client uni stream). */
    async clientControlStream(): Promise<StreamReader> {
      await vi.waitFor(() => {
        if (clientUniStreams.length === 0) throw new Error('no client uni stream yet');
      });
      return new StreamReader(clientUniStreams[0]!);
    },
    /** Wait for the next client-initiated request stream. */
    nextRequestStream(): Promise<ServerRequestStream> {
      const existing = requestStreams.shift();
      if (existing) return Promise.resolve(existing);

      return new Promise((resolve) => requestWaiters.push(resolve));
    },
    /** Open the server's control stream and send its SETUP. */
    sendServerSetup(options: KeyValuePair[] = []): void {
      const pipe = new TransformStream<Uint8Array, Uint8Array>();
      const writer = pipe.writable.getWriter();

      void writer.write(encodeSetup(options));
      incomingUni.push(pipe.readable);
    },
    /** Open a unidirectional data stream to the client. */
    openDataStream(bytes: Uint8Array): void {
      const pipe = new TransformStream<Uint8Array, Uint8Array>();
      const writer = pipe.writable.getWriter();

      void writer.write(bytes).then(() => writer.close());
      incomingUni.push(pipe.readable);
    },
    /** Open a unidirectional data stream the test writes to (and may reset). */
    openControlledDataStream(): { write(bytes: Uint8Array): Promise<void>; reset(error: unknown): void } {
      const pipe = new TransformStream<Uint8Array, Uint8Array>();
      const writer = pipe.writable.getWriter();

      incomingUni.push(pipe.readable);
      return {
        write: (bytes) => writer.write(bytes),
        reset: (error) => {
          writer.abort(error).catch(() => {});
        },
      };
    },
    openIncomingBidi(bytes: Uint8Array): { responses: Promise<Uint8Array[]> } {
      const serverToClient = new TransformStream<Uint8Array, Uint8Array>();
      const clientToServer = new TransformStream<Uint8Array, Uint8Array>();
      const writer = serverToClient.writable.getWriter();

      void writer.write(bytes).then(() => writer.close());
      incomingBidi.push({ readable: serverToClient.readable, writable: clientToServer.writable });
      const responses = (async () => {
        const chunks: Uint8Array[] = [];
        const reader = clientToServer.readable.getReader();

        while (true) {
          const { done, value } = await reader.read();
          if (done) break;

          chunks.push(value);
        }

        return chunks;
      })();

      return { responses };
    },
    clientUniStreamCount: () => clientUniStreams.length,
    /** A client-opened unidirectional stream, read raw (the control stream is index 0). */
    clientUniStream: (index: number) => clientUniStreams[index]!,
    getCloseInfo: () => closeInfo,
    /** Simulate a transport-side drop (peer/network close, not a local `close()`). */
    dropTransport: () => resolveClosed(undefined),
  };
}

/** Encode a one-object subgroup stream for `trackAlias` (type 0x38: subgroup 0, default priority, end-of-group). */
function encodeSubgroup(trackAlias: number, groupId: number, payload: Uint8Array, objectId = 0): Uint8Array {
  const writer = new ByteWriter();

  writer.writeVarint(0x38);
  writer.writeVarint(trackAlias);
  writer.writeVarint(groupId);
  writer.writeVarint(objectId); // first object id (absolute)
  writer.writeVarint(payload.length);
  writer.writeBytes(payload);
  return writer.toBytes();
}

function concat(chunks: readonly Uint8Array[]): Uint8Array {
  const merged = new Uint8Array(chunks.reduce((total, chunk) => total + chunk.length, 0));
  let offset = 0;

  for (const chunk of chunks) {
    merged.set(chunk, offset);
    offset += chunk.length;
  }

  return merged;
}

function containsBytes(haystack: Uint8Array, needle: readonly number[]): boolean {
  return haystack.some((_, start) => needle.every((byte, i) => haystack[start + i] === byte));
}

/** The fetch range playback would ask for if it fetched: the current group from its start. */
const CURRENT_GROUP: LocationFilter = { type: 'relative-group', groupsBeforeNext: 1 };

function createSessionHarness(
  callbacks?: MoqtSessionCallbacks,
  protocol?: MoqtProtocolId,
  perspective?: MoqtSessionConfig['perspective']
) {
  const fake = createFakeTransport(protocol);
  const session = createMoqtSession(fake.transport, { callbacks, unknownAliasTimeoutMs: 200, perspective });

  return { ...fake, session };
}

describe('createMoqtSession', () => {
  describe('negotiated protocol', () => {
    it.each(MOQT_PROTOCOL_IDS)('encodes and decodes LOCATION_FILTER for %s', async (protocol) => {
      const harness = createSessionHarness(undefined, protocol);
      const parameters: MessageParameters = {
        locationFilter: { type: 'next-object' },
        fillParameters: { locationFilter: CURRENT_GROUP },
      };

      harness.sendServerSetup();
      await harness.session.ready;
      harness.session.subscribe({ trackNamespace: ['live'], trackName: 'video', parameters }, {});

      const stream = await harness.nextRequestStream();

      expect(await stream.firstMessage).toMatchObject({ kind: 'subscribe', parameters });
      expect(concat(stream.raw)).toEqual(
        encodeSubscribe({ requestId: 0, trackNamespace: ['live'], trackName: 'video', parameters }, protocol)
      );
      // Draft-22 spells Next Object as its type alone; draft-20 as a length-prefixed {0,0}.
      expect(containsBytes(concat(stream.raw), protocol === 'moqt-22' ? [0x21, 0x05] : [0x21, 0x02, 0x00, 0x00])).toBe(
        true
      );

      // A filter the publisher reports in PUBLISH_STATE_NOTIFY decodes for the same draft.
      const update = { locationFilter: { type: 'absolute', start: { group: 4, object: 0 } } } as const;
      const notified = new Promise<MessageParameters>((resolve) => {
        harness.session.subscribe(
          { trackNamespace: ['live'], trackName: 'audio' },
          { onStateNotify: (notifiedParameters) => resolve(notifiedParameters) }
        );
      });
      const audio = await harness.nextRequestStream();

      await audio.firstMessage;
      await audio.send(encodeSubscribeOk(2, {}, [], protocol));
      await audio.send(encodePublishStateNotify(update, protocol));
      expect(await notified).toEqual(update);
      harness.session.destroy();
    });
  });

  it('sends SETUP on a fresh unidirectional control stream', async () => {
    const harness = createSessionHarness();
    const control = await harness.clientControlStream();
    const type = await control.readVarint();

    expect(type).toBe(0x2f00);
    const high = await control.readUint8();
    const low = await control.readUint8();
    const body = await control.readBytes(high * 256 + low);
    const setup = decodeControlMessage({ type, body });

    expect(setup.kind).toBe('setup');
    harness.session.destroy();
  });

  it('resolves ready and reports server options once the server SETUP arrives', async () => {
    const onReady = vi.fn();
    const harness = createSessionHarness({ onReady });

    harness.sendServerSetup();
    await harness.session.ready;
    expect(onReady).toHaveBeenCalledWith([]);
    harness.session.destroy();
  });

  it('subscribes on a new request stream and routes objects by track alias', async () => {
    const harness = createSessionHarness();

    harness.sendServerSetup();

    const onOk = vi.fn();
    const objects: MoqtObject[] = [];
    const subgroupEnds: unknown[] = [];

    harness.session.subscribe(
      { trackNamespace: ['live', 'stream1'], trackName: 'video' },
      {
        onOk,
        onObject: (object) => objects.push(object),
        onSubgroupEnd: (info) => subgroupEnds.push(info),
      }
    );

    const request = await harness.nextRequestStream();
    const message = await request.firstMessage;

    expect(message).toMatchObject({
      kind: 'subscribe',
      requestId: 0,
      trackNamespace: ['live', 'stream1'],
      trackName: 'video',
    });

    await request.send(encodeSubscribeOk(11));
    await vi.waitFor(() => expect(onOk).toHaveBeenCalled());
    expect(onOk).toHaveBeenCalledWith(expect.objectContaining({ trackAlias: 11 }));

    harness.openDataStream(encodeSubgroup(11, 41, utf8Encode('frame')));
    await vi.waitFor(() => expect(objects).toHaveLength(1));
    expect(objects[0]).toMatchObject({ groupId: 41, objectId: 0, subgroupId: 0, status: 'normal' });
    await vi.waitFor(() => expect(subgroupEnds).toHaveLength(1));
    expect(subgroupEnds[0]).toEqual({ groupId: 41, subgroupId: 0, endOfGroup: true });

    harness.session.destroy();
  });

  it('reports a peer reset with a shape-only stream error as onSubgroupReset (TA-19, TA-22)', async () => {
    const harness = createSessionHarness();

    harness.sendServerSetup();

    const onOk = vi.fn();
    const onError = vi.fn();
    const objects: MoqtObject[] = [];
    const subgroupEnds: unknown[] = [];
    const resets: unknown[] = [];

    harness.session.subscribe(
      { trackNamespace: ['live'], trackName: 'video' },
      {
        onOk,
        onError,
        onObject: (object) => objects.push(object),
        onSubgroupEnd: (info) => subgroupEnds.push(info),
        onSubgroupReset: (info) => resets.push(info),
      }
    );
    const request = await harness.nextRequestStream();

    await request.firstMessage;
    await request.send(encodeSubscribeOk(11));
    await vi.waitFor(() => expect(onOk).toHaveBeenCalled());

    const dataStream = harness.openControlledDataStream();

    await dataStream.write(encodeSubgroup(11, 41, utf8Encode('frame')));
    await vi.waitFor(() => expect(objects).toHaveLength(1));
    // A non-browser adapter's RESET_STREAM: the TA-22 shape, with no WebTransportError name.
    const reset = Object.assign(new Error('peer reset the stream'), { source: 'stream', streamErrorCode: 2 });
    dataStream.reset(reset);

    await vi.waitFor(() => expect(resets).toEqual([{ groupId: 41, error: reset }]));
    expect(subgroupEnds).toEqual([]);
    expect(onError).not.toHaveBeenCalled();

    harness.session.destroy();
  });

  it('buffers a data stream that arrives before SUBSCRIBE_OK registers the alias', async () => {
    const harness = createSessionHarness();

    harness.sendServerSetup();

    const objects: MoqtObject[] = [];

    harness.session.subscribe(
      { trackNamespace: ['live'], trackName: 'audio' },
      { onObject: (object) => objects.push(object) }
    );
    const request = await harness.nextRequestStream();

    await request.firstMessage;

    // Objects outrace the SUBSCRIBE_OK.
    harness.openDataStream(encodeSubgroup(5, 100, utf8Encode('early')));
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(objects).toHaveLength(0);

    await request.send(encodeSubscribeOk(5));
    await vi.waitFor(() => expect(objects).toHaveLength(1));
    expect(objects[0]).toMatchObject({ groupId: 100 });

    harness.session.destroy();
  });

  it('drops a data stream whose alias never registers (timeout)', async () => {
    const harness = createSessionHarness();

    harness.sendServerSetup();
    // No subscription at all — stream must be cancelled after the timeout,
    // and the session must survive.
    harness.openDataStream(encodeSubgroup(99, 1, utf8Encode('orphan')));
    await new Promise((resolve) => setTimeout(resolve, 300));
    expect(harness.getCloseInfo()).toBeUndefined();
    harness.session.destroy();
  });

  it('surfaces REQUEST_ERROR to the subscription handlers', async () => {
    const harness = createSessionHarness();

    harness.sendServerSetup();

    const onError = vi.fn();

    harness.session.subscribe({ trackNamespace: ['live'], trackName: 'nope' }, { onError });
    const request = await harness.nextRequestStream();

    await request.firstMessage;
    await request.send(encodeRequestError(REQUEST_ERROR_CODE.DOES_NOT_EXIST, 'no such track'));

    await vi.waitFor(() => expect(onError).toHaveBeenCalled());
    expect(onError).toHaveBeenCalledWith(
      expect.objectContaining({ errorCode: REQUEST_ERROR_CODE.DOES_NOT_EXIST, reason: 'no such track' })
    );
    expect(isStreamFailure(onError.mock.calls[0]![0])).toBe(false);
    harness.session.destroy();
  });

  // §6.4.2.2 leaves "was this FIN premature?" to the caller; the session is the
  // only layer that knows a SUBSCRIBE needs a SUBSCRIBE_OK. Without these the
  // subscription sits pending forever with neither response nor error.
  it('fails a subscription when the peer FINs before SUBSCRIBE_OK', async () => {
    const harness = createSessionHarness();

    harness.sendServerSetup();

    const onError = vi.fn();

    harness.session.subscribe({ trackNamespace: ['live'], trackName: 'video' }, { onError });
    const request = await harness.nextRequestStream();

    await request.firstMessage;
    await request.fin();

    await vi.waitFor(() => expect(onError).toHaveBeenCalled());
    expect(onError).toHaveBeenCalledWith(
      expect.objectContaining({ reason: 'request stream closed before a response' })
    );
    harness.session.destroy();
  });

  it('fails a subscription when the request stream is reset before SUBSCRIBE_OK', async () => {
    const harness = createSessionHarness();

    harness.sendServerSetup();

    const onError = vi.fn();

    harness.session.subscribe({ trackNamespace: ['live'], trackName: 'video' }, { onError });
    const request = await harness.nextRequestStream();

    await request.firstMessage;
    request.reset(new Error('stream reset'));

    await vi.waitFor(() => expect(onError).toHaveBeenCalled());
    harness.session.destroy();
  });

  it('does not fail a subscription when the FIN follows SUBSCRIBE_OK', async () => {
    const harness = createSessionHarness();

    harness.sendServerSetup();

    const onOk = vi.fn();
    const onError = vi.fn();

    harness.session.subscribe({ trackNamespace: ['live'], trackName: 'video' }, { onOk, onError });
    const request = await harness.nextRequestStream();

    await request.firstMessage;
    await request.send(encodeSubscribeOk(7));
    await vi.waitFor(() => expect(onOk).toHaveBeenCalled());
    await request.fin();

    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(onError).not.toHaveBeenCalled();
    harness.session.destroy();
  });

  it('fails a subscription that gets no response before the request timeout', async () => {
    const fake = createFakeTransport();
    const session = createMoqtSession(fake.transport, { requestTimeoutMs: 10 });

    fake.sendServerSetup();

    const onError = vi.fn();

    session.subscribe({ trackNamespace: ['live'], trackName: 'video' }, { onError });
    const request = await fake.nextRequestStream();

    await request.firstMessage;

    await vi.waitFor(() => expect(onError).toHaveBeenCalled());
    expect(onError).toHaveBeenCalledWith(expect.objectContaining({ errorCode: REQUEST_ERROR_CODE.TIMEOUT }));
    expect(isStreamFailure(onError.mock.calls[0]![0])).toBe(true);
    session.destroy();
  });

  it('ignores a response that arrives after the request timeout', async () => {
    const fake = createFakeTransport();
    const session = createMoqtSession(fake.transport, { requestTimeoutMs: 10, unknownAliasTimeoutMs: 50 });

    fake.sendServerSetup();

    const onOk = vi.fn();
    const onError = vi.fn();
    const objects: MoqtObject[] = [];

    session.subscribe(
      { trackNamespace: ['live'], trackName: 'video' },
      { onOk, onError, onObject: (object) => objects.push(object) }
    );
    const request = await fake.nextRequestStream();

    await request.firstMessage;
    await vi.waitFor(() => expect(onError).toHaveBeenCalled());

    // A SUBSCRIBE_OK after the timeout must not fire onOk after onError,
    // and must not resurrect the alias route of the dead subscription.
    await request.send(encodeSubscribeOk(11)).catch(() => {});
    fake.openDataStream(encodeSubgroup(11, 41, utf8Encode('late')));
    await new Promise((resolve) => setTimeout(resolve, 80));
    expect(onOk).not.toHaveBeenCalled();
    expect(objects).toHaveLength(0);
    session.destroy();
  });

  it('fails a pending trackStatus when the transport drops', async () => {
    const harness = createSessionHarness();

    harness.sendServerSetup();

    const onError = vi.fn();

    harness.session.trackStatus({ trackNamespace: ['live'], trackName: 'video' }, { onError });
    await (await harness.nextRequestStream()).firstMessage;
    harness.dropTransport();

    await vi.waitFor(() => expect(onError).toHaveBeenCalled());
    expect(onError).toHaveBeenCalledWith(
      expect.objectContaining({ reason: 'session closed before the request was answered' })
    );
  });

  it('fails pending requests when the transport drops, but not on a local close()', async () => {
    const dropped = createSessionHarness();

    dropped.sendServerSetup();
    const onDropError = vi.fn();

    dropped.session.subscribe({ trackNamespace: ['live'], trackName: 'video' }, { onError: onDropError });
    await (await dropped.nextRequestStream()).firstMessage;
    dropped.dropTransport();
    await vi.waitFor(() => expect(onDropError).toHaveBeenCalled());

    const closed = createSessionHarness();

    closed.sendServerSetup();
    const onCloseError = vi.fn();

    closed.session.subscribe({ trackNamespace: ['live'], trackName: 'video' }, { onError: onCloseError });
    await (await closed.nextRequestStream()).firstMessage;
    closed.session.close();
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(onCloseError).not.toHaveBeenCalled();
  });

  it('surfaces PUBLISH_DONE and keeps late subgroups flowing until cancel', async () => {
    const harness = createSessionHarness();

    harness.sendServerSetup();

    const onDone = vi.fn();
    const objects: MoqtObject[] = [];
    const subscription = harness.session.subscribe(
      { trackNamespace: ['live'], trackName: 'video' },
      { onDone, onObject: (object) => objects.push(object) }
    );
    const request = await harness.nextRequestStream();

    await request.firstMessage;
    await request.send(encodeSubscribeOk(7));
    await request.send(encodePublishDone(PUBLISH_DONE_STATUS.TRACK_ENDED, 1, 'ended'));

    await vi.waitFor(() => expect(onDone).toHaveBeenCalled());
    expect(onDone).toHaveBeenCalledWith(expect.objectContaining({ statusCode: PUBLISH_DONE_STATUS.TRACK_ENDED }));

    // A late-opening stream still routes (PUBLISH_DONE often beats data).
    harness.openDataStream(encodeSubgroup(7, 1, utf8Encode('late')));
    await vi.waitFor(() => expect(objects).toHaveLength(1));

    subscription.cancel();
    harness.session.destroy();
  });

  it("FINs its request stream once the publisher's FIN follows PUBLISH_DONE", async () => {
    const harness = createSessionHarness();

    harness.sendServerSetup();

    const objects: MoqtObject[] = [];
    const subscription = harness.session.subscribe(
      { trackNamespace: ['live'], trackName: 'video' },
      { onObject: (object) => objects.push(object) }
    );
    const request = await harness.nextRequestStream();
    let clientEnd: 'fin' | 'reset' | undefined;

    void request.clientEnd.then((end) => {
      clientEnd = end;
    });
    await request.firstMessage;
    await request.send(encodeSubscribeOk(7));
    await request.send(encodePublishDone(PUBLISH_DONE_STATUS.TRACK_ENDED, 0, 'ended'));
    await new Promise((resolve) => setTimeout(resolve, 20));

    // PUBLISH_DONE alone does not complete the request (§6.4.2.2): the publisher's FIN does.
    expect(clientEnd).toBeUndefined();

    await request.fin();
    await vi.waitFor(() => expect(clientEnd).toBe('fin'));

    // Late data still routes, and an update() after the FIN writes nothing.
    harness.openDataStream(encodeSubgroup(7, 1, utf8Encode('late')));
    await vi.waitFor(() => expect(objects).toHaveLength(1));
    subscription.update({ forward: 0 });
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(request.messages).toHaveLength(1);

    subscription.cancel();
    harness.session.destroy();
  });

  it('does not FIN back for a publisher FIN without PUBLISH_DONE', async () => {
    const harness = createSessionHarness();

    harness.sendServerSetup();
    harness.session.subscribe({ trackNamespace: ['live'], trackName: 'video' });

    const request = await harness.nextRequestStream();
    let clientEnd: 'fin' | 'reset' | undefined;

    void request.clientEnd.then((end) => {
      clientEnd = end;
    });
    await request.firstMessage;
    await request.send(encodeSubscribeOk(7));
    await request.fin();
    await new Promise((resolve) => setTimeout(resolve, 20));

    expect(clientEnd).toBeUndefined();

    harness.session.destroy();
  });

  it('allocates even request IDs starting at 0', async () => {
    const harness = createSessionHarness();

    harness.sendServerSetup();
    const first = harness.session.subscribe({ trackNamespace: ['a'], trackName: 'x' });
    const second = harness.session.subscribe({ trackNamespace: ['a'], trackName: 'y' });

    expect(first.requestId).toBe(0);
    expect(second.requestId).toBe(2);
    harness.session.destroy();
  });

  it('routes fetch streams by request id', async () => {
    const harness = createSessionHarness();

    harness.sendServerSetup();

    harness.session.subscribe({ trackNamespace: ['live'], trackName: 'catalog' });
    const subscribeStream = await harness.nextRequestStream();

    await subscribeStream.firstMessage;

    const entries: unknown[] = [];
    const onEnd = vi.fn();

    harness.session.fetch(
      { trackNamespace: ['live'], trackName: 'catalog', parameters: { locationFilter: CURRENT_GROUP } },
      { onEntry: (entry) => entries.push(entry), onEnd }
    );
    const fetchStream = await harness.nextRequestStream();
    const fetchMessage = await fetchStream.firstMessage;

    expect(fetchMessage).toMatchObject({
      kind: 'fetch',
      request: {
        requestId: 2,
        trackNamespace: ['live'],
        trackName: 'catalog',
        parameters: { locationFilter: CURRENT_GROUP },
      },
    });

    // Fetch data stream: FETCH_HEADER + one object.
    const writer = new ByteWriter();

    writer.writeVarint(0x05);
    writer.writeVarint(2); // fetch request id
    writer.writeVarint(0x1c); // group delta + object delta + priority present
    writer.writeVarint(41); // group (absolute)
    writer.writeVarint(0); // object (absolute)
    writer.writeUint8(128);
    const payload = utf8Encode('{"version":"1"}');

    writer.writeVarint(payload.length);
    writer.writeBytes(payload);
    harness.openDataStream(writer.toBytes());

    await vi.waitFor(() => expect(entries).toHaveLength(1));
    expect(entries[0]).toMatchObject({ kind: 'object', groupId: 41, objectId: 0 });
    await vi.waitFor(() => expect(onEnd).toHaveBeenCalled());

    harness.session.destroy();
  });

  it('tolerates REQUEST_OK in place of FETCH_OK on a fetch stream (relay deviation)', async () => {
    const onClosed = vi.fn();
    const harness = createSessionHarness({ onClosed });

    harness.sendServerSetup();

    harness.session.subscribe({ trackNamespace: ['live'], trackName: 'catalog' });

    await harness.nextRequestStream();

    const entries: unknown[] = [];
    const onEnd = vi.fn();

    harness.session.fetch(
      { trackNamespace: ['live'], trackName: 'catalog', parameters: { locationFilter: CURRENT_GROUP } },
      { onEntry: (entry) => entries.push(entry), onEnd }
    );
    const fetchStream = await harness.nextRequestStream();

    await fetchStream.firstMessage;
    await fetchStream.send(encodeRequestOk());

    // The data stream still delivers normally — REQUEST_OK on the bidi
    // stream has no bearing on the separate unidirectional data stream.
    const writer = new ByteWriter();

    writer.writeVarint(0x05);
    writer.writeVarint(2); // fetch request id
    writer.writeVarint(0x1c); // group delta + object delta + priority present
    writer.writeVarint(41); // group (absolute)
    writer.writeVarint(0); // object (absolute)
    writer.writeUint8(128);
    const payload = utf8Encode('{"version":"1"}');

    writer.writeVarint(payload.length);
    writer.writeBytes(payload);
    harness.openDataStream(writer.toBytes());

    await vi.waitFor(() => expect(entries).toHaveLength(1));
    await vi.waitFor(() => expect(onEnd).toHaveBeenCalled());
    expect(onClosed).not.toHaveBeenCalled();

    harness.session.destroy();
  });

  // REQUEST_OK *is* the response on such a relay, so it has to disarm the
  // response timer. If it doesn't, the deadline fires on an answered fetch,
  // deletes the record, and `#runFetchStream` then cancels the data stream
  // instead of delivering it — the replay vanishes with no protocol error.
  it('settles a fetch answered with REQUEST_OK so the request timeout cannot fail it', async () => {
    const fake = createFakeTransport();
    // 25ms: below the 30ms wait (an un-disarmed timer would still fire in
    // time to be observed) with headroom for the REQUEST_OK on slow CI.
    const session = createMoqtSession(fake.transport, { requestTimeoutMs: 25, unknownAliasTimeoutMs: 200 });

    fake.sendServerSetup();

    session.subscribe({ trackNamespace: ['live'], trackName: 'catalog' });

    await fake.nextRequestStream();

    const onError = vi.fn();
    const entries: unknown[] = [];

    session.fetch(
      { trackNamespace: ['live'], trackName: 'catalog', parameters: { locationFilter: CURRENT_GROUP } },
      { onEntry: (entry) => entries.push(entry), onError }
    );
    const fetchStream = await fake.nextRequestStream();

    await fetchStream.firstMessage;
    await fetchStream.send(encodeRequestOk());

    await new Promise((resolve) => setTimeout(resolve, 30));
    expect(onError).not.toHaveBeenCalled();

    // The data stream arrives after the deadline would have passed.
    const writer = new ByteWriter();

    writer.writeVarint(0x05);
    writer.writeVarint(2); // fetch request id
    writer.writeVarint(0x1c); // group delta + object delta + priority present
    writer.writeVarint(41); // group (absolute)
    writer.writeVarint(0); // object (absolute)
    writer.writeUint8(128);
    const payload = utf8Encode('{"version":"1"}');

    writer.writeVarint(payload.length);
    writer.writeBytes(payload);
    fake.openDataStream(writer.toBytes());

    await vi.waitFor(() => expect(entries).toHaveLength(1));
    session.destroy();
  });

  it('rejects ready when the session closes before the server SETUP', async () => {
    const harness = createSessionHarness();

    harness.session.close();
    await expect(harness.session.ready).rejects.toThrow('session closed before server SETUP');
  });

  it('reports a transport drop before the server SETUP as an error close', async () => {
    const onClosed = vi.fn();
    const harness = createSessionHarness({ onClosed });

    harness.dropTransport();

    // Callback-only consumers must observe the failure too — a clean
    // `onClosed({})` would read as a normal session close.
    await vi.waitFor(() => expect(onClosed).toHaveBeenCalled());
    expect(onClosed).toHaveBeenCalledWith({
      error: expect.objectContaining({ message: 'session closed before server SETUP' }),
    });
    await expect(harness.session.ready).rejects.toThrow('session closed before server SETUP');
  });

  it('writes nothing on the control stream after SETUP when closed: no GOAWAY', async () => {
    // A GOAWAY sent as the transport closes gives the peer nothing to act on, so close() sends none;
    // the fake keeps every written byte.
    const harness = createSessionHarness();
    const frames: ControlMessage[] = [];

    void (async () => {
      await vi.waitFor(() => {
        if (harness.clientUniStreamCount() === 0) throw new Error('no client uni stream yet');
      });
      const reader = harness.clientUniStream(0).getReader();
      const deframer = new ControlMessageDeframer();

      while (true) {
        const { done, value } = await reader.read();
        if (done) break;

        for (const frame of deframer.push(value)) frames.push(decodeControlMessage(frame));
      }
    })();

    harness.sendServerSetup();
    await harness.session.ready;
    await vi.waitFor(() => expect(frames).toHaveLength(1));

    harness.session.close();
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(frames.map((frame) => frame.kind)).toEqual(['setup']);
    expect(harness.getCloseInfo()).toEqual({ closeCode: 0, reason: '' });
  });

  it('reports a local close() before the server SETUP as a clean close', async () => {
    const onClosed = vi.fn();
    const harness = createSessionHarness({ onClosed });

    harness.session.close();

    await vi.waitFor(() => expect(onClosed).toHaveBeenCalled());
    expect(onClosed).toHaveBeenCalledWith({});
  });

  it('reports a reset fetch stream as onReset, not a clean onEnd', async () => {
    const harness = createSessionHarness();

    harness.sendServerSetup();

    harness.session.subscribe({ trackNamespace: ['live'], trackName: 'catalog' });
    const subscribeStream = await harness.nextRequestStream();

    await subscribeStream.firstMessage;

    const entries: unknown[] = [];
    const onEnd = vi.fn();
    const onReset = vi.fn();

    harness.session.fetch(
      { trackNamespace: ['live'], trackName: 'catalog', parameters: { locationFilter: CURRENT_GROUP } },
      { onEntry: (entry) => entries.push(entry), onEnd, onReset }
    );
    const fetchStream = await harness.nextRequestStream();

    await fetchStream.firstMessage;

    // Fetch data stream: header + one full entry, then a reset mid-replay.
    const writer = new ByteWriter();

    writer.writeVarint(0x05);
    writer.writeVarint(2); // fetch request id
    writer.writeVarint(0x1c); // group delta + object delta + priority present
    writer.writeVarint(41);
    writer.writeVarint(0);
    writer.writeUint8(128);
    const payload = utf8Encode('{"version":"1"}');

    writer.writeVarint(payload.length);
    writer.writeBytes(payload);
    const dataStream = harness.openControlledDataStream();

    await dataStream.write(writer.toBytes());
    await vi.waitFor(() => expect(entries).toHaveLength(1));
    dataStream.reset(new Error('reset mid-replay'));

    await vi.waitFor(() => expect(onReset).toHaveBeenCalled());
    expect(onEnd).not.toHaveBeenCalled();

    harness.session.destroy();
  });

  // #419: a fetch whose data stream had ended stayed in the session, so its handlers, and every payload they kept,
  // lived as long as the session did. With nothing else pointing at them, they must be collectable once its data
  // stream and its response have both arrived, in either order.
  it('holds nothing of a fetch once its data stream ends or resets', async () => {
    setFlagsFromString('--expose-gc');
    const gc = runInNewContext('gc') as () => void;
    const harness = createSessionHarness();
    const held: WeakRef<object>[] = [];

    harness.sendServerSetup();
    await harness.session.ready;

    const fetchOnce = async (end: 'fin' | 'reset' | 'data-first') => {
      const payloads: Uint8Array[] = [];
      let done!: () => void;
      const finished = new Promise<void>((resolve) => {
        done = resolve;
      });
      let answered!: () => void;
      const ok = new Promise<void>((resolve) => {
        answered = resolve;
      });
      const handlers = {
        onOk: () => answered(),
        onEntry: (entry: { kind: string; payload?: Uint8Array }) => {
          if (entry.payload) payloads.push(entry.payload);
        },
        onEnd: () => done(),
        onReset: () => done(),
      };

      held.push(new WeakRef(handlers), new WeakRef(payloads));
      // The handle is dropped too: only the session could keep the fetch.
      const { requestId } = harness.session.fetch(
        { trackNamespace: ['live'], trackName: 'video', parameters: { locationFilter: CURRENT_GROUP } },
        handlers
      );
      const request = await harness.nextRequestStream();

      await request.firstMessage;
      if (end !== 'data-first') await request.send(encodeRequestOk());

      const writer = new ByteWriter();

      writer.writeVarint(0x05);
      writer.writeVarint(requestId);
      writer.writeVarint(0x1c); // group delta + object delta + priority present
      writer.writeVarint(41);
      writer.writeVarint(0);
      writer.writeUint8(128);
      writer.writeVarint(1024);
      writer.writeBytes(new Uint8Array(1024));

      if (end !== 'reset') {
        harness.openDataStream(writer.toBytes());
      } else {
        const data = harness.openControlledDataStream();

        await data.write(writer.toBytes());
        await vi.waitFor(() => expect(payloads).toHaveLength(1));
        data.reset(new Error('reset mid-replay'));
      }

      await finished;

      // The data stream beat the response: the fetch goes once FETCH_OK arrives.
      if (end === 'data-first') {
        await request.send(encodeFetchOk(false, { group: 41, object: 0 }));
        await ok;
      }
    };

    for (let i = 0; i < 4; i++) {
      await fetchOnce('fin');
      await fetchOnce('reset');
      await fetchOnce('data-first');
    }

    expect(held).toHaveLength(24);

    // WeakRef targets stay alive until the current job ends, so collect from a later one.
    await new Promise((resolve) => setTimeout(resolve, 0));
    gc();
    expect(held.filter((ref) => ref.deref() !== undefined)).toHaveLength(0);

    harness.session.destroy();
  });

  it('still fails a fetch whose data stream ended before its response when the transport drops', async () => {
    const harness = createSessionHarness();
    const onEnd = vi.fn();
    const onError = vi.fn();

    harness.sendServerSetup();
    await harness.session.ready;

    const { requestId } = harness.session.fetch(
      { trackNamespace: ['live'], trackName: 'video', parameters: { locationFilter: CURRENT_GROUP } },
      { onEnd, onError }
    );

    await (await harness.nextRequestStream()).firstMessage;

    const writer = new ByteWriter();

    writer.writeVarint(0x05);
    writer.writeVarint(requestId);
    writer.writeVarint(0x1c); // group delta + object delta + priority present
    writer.writeVarint(41);
    writer.writeVarint(0);
    writer.writeUint8(128);
    writer.writeVarint(0);
    harness.openDataStream(writer.toBytes());
    await vi.waitFor(() => expect(onEnd).toHaveBeenCalled());

    // No response yet, so the request is still pending: the transport dropping fails it, as before #419.
    harness.dropTransport();
    await vi.waitFor(() => expect(onError).toHaveBeenCalledTimes(1));
  });

  it('treats a truncated response frame on a request stream as a protocol error', async () => {
    const onClosed = vi.fn();
    const harness = createSessionHarness({ onClosed });

    harness.sendServerSetup();
    await harness.session.ready;

    harness.session.subscribe({ trackNamespace: ['live'], trackName: 'video' });
    const request = await harness.nextRequestStream();

    await request.firstMessage;

    // A frame header promising a 100-byte body, then FIN with none of it.
    const partial = new ByteWriter();

    partial.writeVarint(0x04);
    partial.writeUint16(100);
    await request.send(partial.toBytes());
    await request.fin();

    await vi.waitFor(() => expect(onClosed).toHaveBeenCalled());
    expect(harness.getCloseInfo()).toMatchObject({ closeCode: 0x3 });
  });

  it('reports GOAWAY from the control stream', async () => {
    const onGoaway = vi.fn();
    const harness = createSessionHarness({ onGoaway });
    // Server control stream with SETUP then GOAWAY.
    const writer = new ByteWriter();
    const setup = encodeSetup([]);

    writer.writeBytes(setup);
    // GOAWAY with a migration URI.
    const goawayBody = new ByteWriter();
    const uri = utf8Encode('https://relay2.example.com/moq');

    goawayBody.writeVarint(uri.length);
    goawayBody.writeBytes(uri);
    goawayBody.writeVarint(1000);
    const goawayFrame = new ByteWriter();

    goawayFrame.writeVarint(0x10);
    goawayFrame.writeUint16(goawayBody.length);
    goawayFrame.writeBytes(goawayBody.toBytes());
    writer.writeBytes(goawayFrame.toBytes());
    harness.openDataStream(writer.toBytes());

    await vi.waitFor(() => expect(onGoaway).toHaveBeenCalled());
    expect(onGoaway).toHaveBeenCalledWith(
      expect.objectContaining({ newSessionUri: 'https://relay2.example.com/moq', timeout: 1000 })
    );
    harness.session.destroy();
  });

  it('rejects incoming PUBLISH with UNINTERESTED by default', async () => {
    const harness = createSessionHarness();

    harness.sendServerSetup();

    // Server-initiated PUBLISH request stream.
    const publishBody = new ByteWriter();

    publishBody.writeVarint(1); // server request id (odd)
    publishBody.writeVarint(1); // namespace field count
    const field = utf8Encode('live');

    publishBody.writeVarint(field.length);
    publishBody.writeBytes(field);
    const name = utf8Encode('unwanted');

    publishBody.writeVarint(name.length);
    publishBody.writeBytes(name);
    publishBody.writeVarint(9); // track alias
    publishBody.writeVarint(0); // parameter count
    const publishFrame = new ByteWriter();

    publishFrame.writeVarint(0x1d);
    publishFrame.writeUint16(publishBody.length);
    publishFrame.writeBytes(publishBody.toBytes());

    const { responses } = harness.openIncomingBidi(publishFrame.toBytes());
    const chunks = await responses;
    const deframer = new ControlMessageDeframer();
    const messages = chunks.flatMap((chunk) => deframer.push(chunk)).map((frame) => decodeControlMessage(frame));

    expect(messages[0]).toMatchObject({ kind: 'request-error', errorCode: REQUEST_ERROR_CODE.UNINTERESTED });

    harness.session.destroy();
  });

  it('rejects incoming PUBLISH_NAMESPACE with NOT_SUPPORTED by default', async () => {
    const harness = createSessionHarness();

    harness.sendServerSetup();

    // Server-initiated PUBLISH_NAMESPACE request stream — relays commonly
    // announce active namespaces unsolicited to newly connected clients.
    const { responses } = harness.openIncomingBidi(encodePublishNamespace({ requestId: 1, trackNamespace: ['anon'] }));
    const chunks = await responses;
    const deframer = new ControlMessageDeframer();
    const messages = chunks.flatMap((chunk) => deframer.push(chunk)).map((frame) => decodeControlMessage(frame));

    expect(messages[0]).toMatchObject({ kind: 'request-error', errorCode: REQUEST_ERROR_CODE.NOT_SUPPORTED });

    harness.session.destroy();
  });

  it('rejects incoming SUBSCRIBE_TRACKS with NOT_SUPPORTED and keeps the session open', async () => {
    const harness = createSessionHarness();

    harness.sendServerSetup();

    // A draft-22 §9.18 SUBSCRIBE_TRACKS request this SDK does not serve: it
    // must be answered with REQUEST_ERROR NOT_SUPPORTED, not by tearing down
    // the session (spec/behavior.md, draft-22 §1.6).
    const { responses } = harness.openIncomingBidi(
      encodeSubscribeTracks({ requestId: 1, trackNamespacePrefix: ['live'] })
    );
    const chunks = await responses;
    const deframer = new ControlMessageDeframer();
    const messages = chunks.flatMap((chunk) => deframer.push(chunk)).map((frame) => decodeControlMessage(frame));

    expect(messages[0]).toMatchObject({ kind: 'request-error', errorCode: REQUEST_ERROR_CODE.NOT_SUPPORTED });
    expect(harness.getCloseInfo()).toBeUndefined();

    harness.session.destroy();
  });

  describe('subscribeNamespace', () => {
    it('sends SUBSCRIBE_NAMESPACE and reports REQUEST_OK, then NAMESPACE and NAMESPACE_DONE suffixes', async () => {
      const harness = createSessionHarness();

      harness.sendServerSetup();

      const events: unknown[] = [];

      harness.session.subscribeNamespace(
        { trackNamespacePrefix: ['room'] },
        {
          onOk: () => events.push('ok'),
          onNamespace: (suffix) => events.push(['namespace', suffix]),
          onNamespaceDone: (suffix) => events.push(['done', suffix]),
        }
      );
      const request = await harness.nextRequestStream();

      expect(await request.firstMessage).toEqual({
        kind: 'subscribe-namespace',
        requestId: 0,
        trackNamespacePrefix: ['room'],
        parameters: {},
      });
      await request.send(encodeRequestOk());
      await request.send(encodeNamespace(['alice']));
      await request.send(encodeNamespace([]));
      await request.send(encodeNamespaceDone(['alice']));

      await vi.waitFor(() => expect(events).toHaveLength(4));
      expect(events).toEqual(['ok', ['namespace', ['alice']], ['namespace', []], ['done', ['alice']]]);
      harness.session.destroy();
    });

    it('surfaces REQUEST_ERROR and does not report an end after it', async () => {
      const harness = createSessionHarness();

      harness.sendServerSetup();

      const onError = vi.fn();
      const onEnd = vi.fn();

      harness.session.subscribeNamespace({ trackNamespacePrefix: ['room'] }, { onError, onEnd });
      const request = await harness.nextRequestStream();

      await request.firstMessage;
      await request.send(encodeRequestError(REQUEST_ERROR_CODE.UNAUTHORIZED, 'no'));
      await request.fin();

      await vi.waitFor(() => expect(onError).toHaveBeenCalled());
      expect(onError).toHaveBeenCalledWith(
        expect.objectContaining({ errorCode: REQUEST_ERROR_CODE.UNAUTHORIZED, reason: 'no' })
      );
      await vi.waitFor(() => expect(request.clientEnd).resolves.toBe('fin'));
      expect(onEnd).not.toHaveBeenCalled();
      harness.session.destroy();
    });

    it('fails the request when the peer FINs before REQUEST_OK', async () => {
      const harness = createSessionHarness();

      harness.sendServerSetup();

      const onError = vi.fn();

      harness.session.subscribeNamespace({ trackNamespacePrefix: ['room'] }, { onError });
      const request = await harness.nextRequestStream();

      await request.firstMessage;
      await request.fin();

      await vi.waitFor(() => expect(onError).toHaveBeenCalled());
      expect(isStreamFailure(onError.mock.calls[0]![0])).toBe(true);
      // The failed request's own direction ends too; teardown cannot reach it once its record is gone.
      await expect(request.clientEnd).resolves.toBe('reset');
      harness.session.destroy();
    });

    it('closes the session on NAMESPACE_DONE for a namespace never named (§9.15)', async () => {
      const harness = createSessionHarness();

      harness.sendServerSetup();

      const onNamespaceDone = vi.fn();

      harness.session.subscribeNamespace({ trackNamespacePrefix: ['room'] }, { onNamespaceDone });
      const request = await harness.nextRequestStream();

      await request.firstMessage;
      await request.send(encodeRequestOk());
      await request.send(encodeNamespace(['alice']));
      await request.send(encodeNamespaceDone(['bob']));

      await vi.waitFor(() => expect(harness.getCloseInfo()?.closeCode).toBe(SESSION_ERROR.PROTOCOL_VIOLATION));
      expect(onNamespaceDone).not.toHaveBeenCalled();
    });

    it('withdraws each active namespace when the accepted request ends (§9.15)', async () => {
      for (const ending of ['fin', 'reset'] as const) {
        const harness = createSessionHarness();

        harness.sendServerSetup();

        const calls: unknown[] = [];

        harness.session.subscribeNamespace(
          { trackNamespacePrefix: ['room'] },
          {
            onNamespaceDone: (suffix, { requestEnded }) => calls.push(['done', suffix, requestEnded]),
            onEnd: (info) => calls.push(['end', 'error' in info]),
          }
        );
        const request = await harness.nextRequestStream();

        await request.firstMessage;
        await request.send(encodeRequestOk());
        await request.send(encodeNamespace(['alice']));
        await request.send(encodeNamespace(['bob']));
        await request.send(encodeNamespaceDone(['bob']));
        if (ending === 'fin') await request.fin();
        else request.reset(new Error('gone'));

        await vi.waitFor(() => expect(calls).toHaveLength(3));
        expect(calls).toEqual([
          ['done', ['bob'], false],
          ['done', ['alice'], true],
          ['end', ending === 'reset'],
        ]);
        harness.session.destroy();
      }
    });

    it('reports a FIN after REQUEST_OK as a clean end and FINs back', async () => {
      const harness = createSessionHarness();

      harness.sendServerSetup();

      const onEnd = vi.fn();

      harness.session.subscribeNamespace({ trackNamespacePrefix: ['room'] }, { onEnd });
      const request = await harness.nextRequestStream();

      await request.firstMessage;
      await request.send(encodeRequestOk());
      await request.fin();

      await vi.waitFor(() => expect(onEnd).toHaveBeenCalledWith({}));
      await expect(request.clientEnd).resolves.toBe('fin');
      harness.session.destroy();
    });

    it('reports a reset after REQUEST_OK as an end with the error', async () => {
      const harness = createSessionHarness();

      harness.sendServerSetup();

      const onEnd = vi.fn();
      const onError = vi.fn();

      harness.session.subscribeNamespace({ trackNamespacePrefix: ['room'] }, { onEnd, onError });
      const request = await harness.nextRequestStream();

      await request.firstMessage;
      await request.send(encodeRequestOk());
      request.reset(new Error('gone'));

      await vi.waitFor(() => expect(onEnd).toHaveBeenCalledWith({ error: expect.anything() }));
      expect(onError).not.toHaveBeenCalled();
      await expect(request.clientEnd).resolves.toBe('reset');
      harness.session.destroy();
    });

    it('closes the session on NAMESPACE before REQUEST_OK', async () => {
      const harness = createSessionHarness();

      harness.sendServerSetup();
      harness.session.subscribeNamespace({ trackNamespacePrefix: ['room'] });
      const request = await harness.nextRequestStream();

      await request.firstMessage;
      await request.send(encodeNamespace(['alice']));

      await vi.waitFor(() => expect(harness.getCloseInfo()?.closeCode).toBe(SESSION_ERROR.PROTOCOL_VIOLATION));
    });

    it('closes the session on NAMESPACE after REQUEST_ERROR, without reporting it', async () => {
      const harness = createSessionHarness();

      harness.sendServerSetup();

      const onNamespace = vi.fn();

      harness.session.subscribeNamespace({ trackNamespacePrefix: ['room'] }, { onNamespace });
      const request = await harness.nextRequestStream();
      const error = encodeRequestError(REQUEST_ERROR_CODE.UNAUTHORIZED, 'no');
      const entry = encodeNamespace(['alice']);
      const both = new Uint8Array(error.length + entry.length);

      both.set(error);
      both.set(entry, error.length);
      await request.firstMessage;
      await request.send(both);

      await vi.waitFor(() => expect(harness.getCloseInfo()?.closeCode).toBe(SESSION_ERROR.PROTOCOL_VIOLATION));
      expect(onNamespace).not.toHaveBeenCalled();
    });

    it('reports no entry decoded after a frame that closed the session', async () => {
      const harness = createSessionHarness();

      harness.sendServerSetup();

      const onNamespace = vi.fn();

      harness.session.subscribeNamespace({ trackNamespacePrefix: ['room'] }, { onNamespace });
      const request = await harness.nextRequestStream();
      const frames = [encodeRequestOk(), encodeRequestOk(), encodeNamespace(['alice'])];
      const chunk = new Uint8Array(frames.reduce((length, frame) => length + frame.length, 0));
      let offset = 0;

      for (const frame of frames) {
        chunk.set(frame, offset);
        offset += frame.length;
      }
      await request.firstMessage;
      await request.send(chunk);

      await vi.waitFor(() => expect(harness.getCloseInfo()?.closeCode).toBe(SESSION_ERROR.PROTOCOL_VIOLATION));
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(onNamespace).not.toHaveBeenCalled();
    });

    it('cancels without reporting anything further', async () => {
      const harness = createSessionHarness();

      harness.sendServerSetup();

      const onNamespace = vi.fn();
      const onEnd = vi.fn();
      const handle = harness.session.subscribeNamespace({ trackNamespacePrefix: ['room'] }, { onNamespace, onEnd });
      const request = await harness.nextRequestStream();

      await request.firstMessage;
      await request.send(encodeRequestOk());
      handle.cancel();
      await expect(request.clientEnd).resolves.toBe('reset');
      await request.send(encodeNamespace(['alice'])).catch(() => {});

      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(onNamespace).not.toHaveBeenCalled();
      expect(onEnd).not.toHaveBeenCalled();
      harness.session.destroy();
    });

    it('fails a pending request when the transport drops', async () => {
      const harness = createSessionHarness();

      harness.sendServerSetup();

      const onError = vi.fn();

      harness.session.subscribeNamespace({ trackNamespacePrefix: ['room'] }, { onError });
      const request = await harness.nextRequestStream();

      await request.firstMessage;
      harness.dropTransport();

      await vi.waitFor(() => expect(onError).toHaveBeenCalled());
    });
  });

  describe('inbound request IDs (§6.4.2.1)', () => {
    const publish = (requestId: number) =>
      encodePublish({ requestId, trackNamespace: ['live'], trackName: 'offered', trackAlias: 9 });
    const publishNamespace = (requestId: number) => encodePublishNamespace({ requestId, trackNamespace: ['anon'] });
    const subscribeTracks = (requestId: number) => encodeSubscribeTracks({ requestId, trackNamespacePrefix: ['live'] });

    async function expectInvalidRequestId(harness: ReturnType<typeof createSessionHarness>, reason: string) {
      await vi.waitFor(() => expect(harness.getCloseInfo()).toBeDefined());
      expect(harness.getCloseInfo()).toEqual({ closeCode: SESSION_ERROR.INVALID_REQUEST_ID, reason });
    }

    it('closes with INVALID_REQUEST_ID on an even PUBLISH id, before offering it', async () => {
      const onIncomingPublish = vi.fn();
      const harness = createSessionHarness({ onIncomingPublish });

      harness.sendServerSetup();
      harness.openIncomingBidi(publish(2));

      await expectInvalidRequestId(harness, 'peer sent even request id 2');
      expect(onIncomingPublish).not.toHaveBeenCalled();
    });

    it('closes with INVALID_REQUEST_ID on a reused PUBLISH id', async () => {
      const onIncomingPublish = vi.fn((_publish, responder) => responder.accept());
      const harness = createSessionHarness({ onIncomingPublish });

      harness.sendServerSetup();
      await harness.openIncomingBidi(publish(1)).responses;
      harness.openIncomingBidi(publish(1));

      await expectInvalidRequestId(harness, 'peer reused request id 1');
      expect(onIncomingPublish).toHaveBeenCalledTimes(1);
    });

    it('closes with INVALID_REQUEST_ID on an even id of a kind it rejects', async () => {
      const harness = createSessionHarness();

      harness.sendServerSetup();
      harness.openIncomingBidi(publishNamespace(4));

      await expectInvalidRequestId(harness, 'peer sent even request id 4');
    });

    it('counts a rejected request as consuming its id', async () => {
      const harness = createSessionHarness();

      harness.sendServerSetup();
      await harness.openIncomingBidi(publishNamespace(1)).responses;
      harness.openIncomingBidi(publish(1));

      await expectInvalidRequestId(harness, 'peer reused request id 1');
    });

    it('closes with INVALID_REQUEST_ID on an even SUBSCRIBE_TRACKS id, before answering it', async () => {
      const harness = createSessionHarness();

      harness.sendServerSetup();
      harness.openIncomingBidi(subscribeTracks(4));

      await expectInvalidRequestId(harness, 'peer sent even request id 4');
    });

    it('counts a rejected SUBSCRIBE_TRACKS as consuming its id', async () => {
      const harness = createSessionHarness();

      harness.sendServerSetup();
      await harness.openIncomingBidi(subscribeTracks(1)).responses;
      harness.openIncomingBidi(publish(1));

      await expectInvalidRequestId(harness, 'peer reused request id 1');
    });

    it("allocates odd ids from 1 in the 'server' perspective", async () => {
      const harness = createSessionHarness(undefined, undefined, 'server');

      harness.sendServerSetup();
      await harness.session.ready;
      harness.session.subscribe({ trackNamespace: ['live'], trackName: 'video' }, {});
      harness.session.trackStatus({ trackNamespace: ['live'], trackName: 'video' }, {});
      harness.session.fetch({ trackNamespace: ['live'], trackName: 'video' }, {});

      const ids: number[] = [];

      for (let i = 0; i < 3; i++) {
        const message = await (await harness.nextRequestStream()).firstMessage;

        ids.push(message.kind === 'fetch' ? message.request.requestId : (message as { requestId: number }).requestId);
      }
      expect(ids).toEqual([1, 3, 5]);
      harness.session.destroy();
    });

    it("closes with INVALID_REQUEST_ID on an odd id in the 'server' perspective, before offering it", async () => {
      const onIncomingPublish = vi.fn();
      const harness = createSessionHarness({ onIncomingPublish }, undefined, 'server');

      harness.sendServerSetup();
      harness.openIncomingBidi(publish(1));

      await expectInvalidRequestId(harness, 'peer sent odd request id 1');
      expect(onIncomingPublish).not.toHaveBeenCalled();
    });

    it("answers distinct even ids in the 'server' perspective and stays open", async () => {
      const onIncomingPublish = vi.fn((_publish, responder) => responder.accept());
      const harness = createSessionHarness({ onIncomingPublish }, undefined, 'server');

      harness.sendServerSetup();
      await harness.openIncomingBidi(publish(0)).responses;
      await harness.openIncomingBidi(publishNamespace(2)).responses;
      expect(onIncomingPublish).toHaveBeenCalledTimes(1);
      expect(harness.getCloseInfo()).toBeUndefined();

      harness.openIncomingBidi(publish(2));
      await expectInvalidRequestId(harness, 'peer reused request id 2');
    });

    it('answers distinct odd ids and stays open', async () => {
      const harness = createSessionHarness();

      harness.sendServerSetup();
      await harness.openIncomingBidi(publish(1)).responses;
      const chunks = await harness.openIncomingBidi(publishNamespace(3)).responses;
      const deframer = new ControlMessageDeframer();
      const messages = chunks.flatMap((chunk) => deframer.push(chunk)).map((frame) => decodeControlMessage(frame));

      expect(messages[0]).toMatchObject({ kind: 'request-error', errorCode: REQUEST_ERROR_CODE.NOT_SUPPORTED });
      expect(harness.getCloseInfo()).toBeUndefined();

      harness.session.destroy();
    });
  });

  it('closes the session when an incoming request frame has a truncated body', async () => {
    const onClosed = vi.fn();
    const harness = createSessionHarness({ onClosed });

    harness.sendServerSetup();

    // A PUBLISH_NAMESPACE frame whose declared body length cuts the
    // namespace off — decoding must terminate the session, not vanish as
    // an unhandled RangeError in the accept loop.
    const frame = new ByteWriter();

    frame.writeVarint(0x06); // PUBLISH_NAMESPACE
    frame.writeUint16(1);
    frame.writeVarint(1); // request id, then no namespace at all
    harness.openIncomingBidi(frame.toBytes());

    await vi.waitFor(() => expect(onClosed).toHaveBeenCalled());
    expect(harness.getCloseInfo()).toMatchObject({ closeCode: 0x3 });
  });

  it('closes the session with PROTOCOL_VIOLATION on an unknown data stream type', async () => {
    const onClosed = vi.fn();
    const harness = createSessionHarness({ onClosed });

    harness.sendServerSetup();

    const writer = new ByteWriter();

    writer.writeVarint(0x0f); // not a valid unidirectional stream type
    harness.openDataStream(writer.toBytes());

    await vi.waitFor(() => expect(onClosed).toHaveBeenCalled());
    expect(harness.getCloseInfo()).toMatchObject({ closeCode: 0x3 });
  });

  it('closes the session with PROTOCOL_VIOLATION when a subgroup object carries properties on a non-Normal status', async () => {
    const onClosed = vi.fn();
    const harness = createSessionHarness({ onClosed });

    harness.sendServerSetup();
    const onObject = vi.fn();
    const onSubgroupReset = vi.fn();

    harness.session.subscribe(
      { trackNamespace: ['live'], trackName: 'video' },
      { onOk: vi.fn(), onObject, onSubgroupReset }
    );
    const request = await harness.nextRequestStream();

    await request.firstMessage;
    await request.send(encodeSubscribeOk(11));

    // 0x39 = 0x38 | PROPERTIES: the subgroup header promises a per-object Properties block.
    const writer = new ByteWriter();

    writer.writeVarint(0x39);
    writer.writeVarint(11); // track alias
    writer.writeVarint(7); // group id
    writer.writeVarint(0); // first object id (absolute)
    // Non-empty Properties block: one KVP, type 0x06 (Timestamp) with varint value 90000.
    const props = new ByteWriter();

    props.writeVarint(0x06);
    props.writeVarint(90_000);
    writer.writeVarint(props.length);
    writer.writeBytes(props.toBytes());
    writer.writeVarint(0); // payload length 0
    writer.writeVarint(0x3); // status 3 = end-of-group, not Normal — illegal with properties above.
    harness.openDataStream(writer.toBytes());

    await vi.waitFor(() => expect(onClosed).toHaveBeenCalled());
    expect(harness.getCloseInfo()).toMatchObject({ closeCode: 0x3 });
    // The violation is fatal — it closes the session and is not surfaced as a per-subgroup reset, nor is the
    // offending object delivered.
    expect(onObject).not.toHaveBeenCalled();
    expect(onSubgroupReset).not.toHaveBeenCalled();
  });

  it('surfaces PUBLISH_STATE_NOTIFY to the subscription without replying', async () => {
    const harness = createSessionHarness();

    harness.sendServerSetup();

    const onStateNotify = vi.fn();

    harness.session.subscribe({ trackNamespace: ['live'], trackName: 'video' }, { onStateNotify });
    const request = await harness.nextRequestStream();

    await request.firstMessage;
    await request.send(encodeSubscribeOk(7));
    await request.send(encodePublishStateNotify({ largestObject: { group: 12, object: 3 } }));

    await vi.waitFor(() => expect(onStateNotify).toHaveBeenCalled());
    expect(onStateNotify).toHaveBeenCalledWith({ largestObject: { group: 12, object: 3 } });

    // §9.10: unilateral — no REQUEST_OK or REQUEST_ERROR goes back.
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(request.messages).toHaveLength(1);
    harness.session.destroy();
  });

  it('closes the session on PUBLISH_STATE_NOTIFY over a fetch stream', async () => {
    const onClosed = vi.fn();
    const harness = createSessionHarness({ onClosed });

    harness.sendServerSetup();
    harness.session.fetch({ trackNamespace: ['live'], trackName: 'catalog' });
    const request = await harness.nextRequestStream();

    await request.firstMessage;
    await request.send(encodePublishStateNotify({}));

    await vi.waitFor(() => expect(onClosed).toHaveBeenCalled());
    expect(harness.getCloseInfo()).toMatchObject({ closeCode: 0x3 });
  });

  // §6.4.2.1 counts REQUEST_UPDATE among the messages that consume a Request
  // ID; reusing the subscription's would be a duplicate the peer closes on.
  it('gives each REQUEST_UPDATE a fresh request id', async () => {
    const harness = createSessionHarness();

    harness.sendServerSetup();

    const subscription = harness.session.subscribe({ trackNamespace: ['live'], trackName: 'video' });
    const request = await harness.nextRequestStream();

    await request.firstMessage;
    subscription.update({ forward: 0 });
    subscription.update({ forward: 1 });

    await vi.waitFor(() => expect(request.messages).toHaveLength(3));
    expect(request.messages[1]).toMatchObject({ kind: 'request-update', requestId: 2, parameters: { forward: 0 } });
    expect(request.messages[2]).toMatchObject({ kind: 'request-update', requestId: 4, parameters: { forward: 1 } });
    harness.session.destroy();
  });

  it('reports an uncountable PUBLISH_DONE stream count as undefined instead of failing the session', async () => {
    const onClosed = vi.fn();
    const harness = createSessionHarness({ onClosed });

    harness.sendServerSetup();

    const onDone = vi.fn();

    harness.session.subscribe({ trackNamespace: ['live'], trackName: 'video' }, { onDone });
    const request = await harness.nextRequestStream();

    await request.firstMessage;
    await request.send(encodeSubscribeOk(7));

    // Status, the 9-byte varint 2^64-1 (§9.9's sentinel), empty reason.
    const body = Uint8Array.of(PUBLISH_DONE_STATUS.TRACK_ENDED, ...new Array<number>(9).fill(0xff), 0x00);
    const frame = new ByteWriter();

    frame.writeVarint(0x0b);
    frame.writeUint16(body.length);
    frame.writeBytes(body);
    await request.send(frame.toBytes());

    await vi.waitFor(() => expect(onDone).toHaveBeenCalled());
    expect(onDone).toHaveBeenCalledWith(
      expect.objectContaining({ statusCode: PUBLISH_DONE_STATUS.TRACK_ENDED, streamCount: undefined, reason: '' })
    );
    expect(onClosed).not.toHaveBeenCalled();
    harness.session.destroy();
  });
});

describe('subscriber max age (MAX_AGE)', () => {
  const declared: KeyValuePair[] = [{ type: SETUP_OPTION.MAX_AGE, value: 1 }];
  const parameters: MessageParameters = { maxAge: 500, subscriberPriority: 16 };
  const track = { trackNamespace: ['live'], trackName: 'audio' };

  it('is not supported before the server SETUP arrives', () => {
    const harness = createSessionHarness();

    expect(harness.session.maxAgeSupported).toBe(false);
    harness.session.destroy();
  });

  it('is supported once a server SETUP declares it, and sends maxAge on SUBSCRIBE', async () => {
    const harness = createSessionHarness();

    harness.sendServerSetup(declared);
    await harness.session.ready;
    expect(harness.session.maxAgeSupported).toBe(true);

    harness.session.subscribe({ ...track, parameters }, {});
    const request = await harness.nextRequestStream();

    expect(await request.firstMessage).toMatchObject({
      kind: 'subscribe',
      parameters: { maxAge: 500, subscriberPriority: 16 },
    });
    harness.session.destroy();
  });

  it('counts the option as declared whatever its value', async () => {
    const harness = createSessionHarness();

    harness.sendServerSetup([{ type: SETUP_OPTION.MAX_AGE, value: 0 }]);
    await harness.session.ready;
    expect(harness.session.maxAgeSupported).toBe(true);

    harness.session.subscribe({ ...track, parameters }, {});
    expect(await (await harness.nextRequestStream()).firstMessage).toMatchObject({
      kind: 'subscribe',
      parameters: { maxAge: 500 },
    });
    harness.session.destroy();
  });

  it('leaves maxAge off SUBSCRIBE when the server SETUP did not declare it', async () => {
    const harness = createSessionHarness();

    harness.sendServerSetup([{ type: SETUP_OPTION.SOLICIT, value: 1 }]);
    await harness.session.ready;
    expect(harness.session.maxAgeSupported).toBe(false);

    harness.session.subscribe({ ...track, parameters }, {});
    const message = await (await harness.nextRequestStream()).firstMessage;

    expect(message).toMatchObject({ kind: 'subscribe', parameters: { subscriberPriority: 16 } });
    expect(message.kind === 'subscribe' && 'maxAge' in message.parameters).toBe(false);
    harness.session.destroy();
  });

  it('omits maxAge from a SUBSCRIBE issued before the server SETUP arrives', async () => {
    const harness = createSessionHarness();

    harness.session.subscribe({ ...track, parameters }, {});
    const request = await harness.nextRequestStream();
    const message = await request.firstMessage;

    expect(message).toMatchObject({ kind: 'subscribe', parameters: { subscriberPriority: 16 } });
    expect(message.kind === 'subscribe' && 'maxAge' in message.parameters).toBe(false);

    harness.sendServerSetup(declared);
    await harness.session.ready;
    expect(harness.session.maxAgeSupported).toBe(true);
    harness.session.destroy();
  });

  it.each([
    { name: 'declared', setup: declared, sent: true },
    { name: 'not declared', setup: [], sent: false },
  ])('sends maxAge on REQUEST_UPDATE only when $name', async ({ setup, sent }) => {
    const harness = createSessionHarness();

    harness.sendServerSetup(setup);
    await harness.session.ready;

    const subscription = harness.session.subscribe({ ...track, parameters: { subscriberPriority: 16 } }, {});
    const request = await harness.nextRequestStream();

    await request.firstMessage;
    await request.send(encodeSubscribeOk(7));
    subscription.update({ maxAge: 900, forward: 1 });

    await vi.waitFor(() => expect(request.messages).toHaveLength(2));
    expect(request.messages[1]).toMatchObject({ kind: 'request-update', parameters: { forward: 1 } });
    expect(request.messages[1]!.kind === 'request-update' && request.messages[1]!.parameters.maxAge).toBe(
      sent ? 900 : undefined
    );
    harness.session.destroy();
  });

  it('never sends maxAge on FETCH or TRACK_STATUS, even when declared', async () => {
    const harness = createSessionHarness();

    harness.sendServerSetup(declared);
    await harness.session.ready;
    expect(harness.session.maxAgeSupported).toBe(true);

    harness.session.fetch({ ...track, parameters: { maxAge: 500, locationFilter: CURRENT_GROUP } }, {});
    const fetchMessage = await (await harness.nextRequestStream()).firstMessage;

    expect(fetchMessage).toMatchObject({ kind: 'fetch', request: { parameters: { locationFilter: CURRENT_GROUP } } });
    expect(fetchMessage.kind === 'fetch' && 'maxAge' in (fetchMessage.request.parameters ?? {})).toBe(false);

    harness.session.trackStatus({ ...track, parameters: { maxAge: 500, subscriberPriority: 16 } }, {});
    const statusMessage = await (await harness.nextRequestStream()).firstMessage;

    expect(statusMessage).toMatchObject({ kind: 'track-status', parameters: { subscriberPriority: 16 } });
    expect(statusMessage.kind === 'track-status' && 'maxAge' in statusMessage.parameters).toBe(false);
    harness.session.destroy();
  });

  it('never sends maxAge on SUBSCRIBE_NAMESPACE, even when declared, and keeps the other parameters', async () => {
    const harness = createSessionHarness();
    const caller: MessageParameters = { maxAge: 500, includeProperties: 0 };

    harness.sendServerSetup(declared);
    await harness.session.ready;
    expect(harness.session.maxAgeSupported).toBe(true);

    harness.session.subscribeNamespace({ trackNamespacePrefix: ['room'], parameters: caller }, {});
    const message = await (await harness.nextRequestStream()).firstMessage;

    expect(message).toMatchObject({
      kind: 'subscribe-namespace',
      trackNamespacePrefix: ['room'],
      parameters: { includeProperties: 0 },
    });
    expect(message.kind === 'subscribe-namespace' && 'maxAge' in (message.parameters ?? {})).toBe(false);
    expect(caller).toEqual({ maxAge: 500, includeProperties: 0 });
    harness.session.destroy();
  });

  it("does not change the caller's parameters", async () => {
    const harness = createSessionHarness();
    const caller: MessageParameters = { maxAge: 500, subscriberPriority: 16 };
    const update: MessageParameters = { maxAge: 900 };

    harness.sendServerSetup([]);
    await harness.session.ready;

    const subscription = harness.session.subscribe({ ...track, parameters: caller }, {});

    await (await harness.nextRequestStream()).firstMessage;
    subscription.update(update);
    harness.session.fetch({ ...track, parameters: caller }, {});
    await harness.nextRequestStream();
    harness.session.trackStatus({ ...track, parameters: caller }, {});
    await harness.nextRequestStream();

    expect(caller).toEqual({ maxAge: 500, subscriberPriority: 16 });
    expect(update).toEqual({ maxAge: 900 });
    harness.session.destroy();
  });
});

describe('MoQ Active Count (ACTIVE_COUNT)', () => {
  const ACTIVE_COUNT: KeyValuePair = { type: SETUP_OPTION.ACTIVE_COUNT, value: 1 };

  async function activeCountHarness({ client = true, server = true } = {}) {
    const fake = createFakeTransport();
    const session = createMoqtSession(fake.transport, { setupOptions: client ? [ACTIVE_COUNT] : [] });

    fake.sendServerSetup(server ? [ACTIVE_COUNT] : []);
    await session.ready;
    return { ...fake, session };
  }

  async function recordNamespaces(harness: Awaited<ReturnType<typeof activeCountHarness>>) {
    const events: unknown[] = [];

    harness.session.subscribeNamespace(
      { trackNamespacePrefix: ['room'] },
      {
        onOk: (info) => events.push(['ok', info]),
        onSynced: () => events.push('synced'),
        onNamespace: (suffix) => events.push(['namespace', suffix]),
        onNamespaceDone: (suffix) => events.push(['done', suffix]),
        onEnd: (info) => events.push(['end', 'error' in info]),
      }
    );
    const request = await harness.nextRequestStream();

    await request.firstMessage;
    return { events, request };
  }

  it('reports the count on REQUEST_OK and syncs right after the Count-th NAMESPACE, a repeat counted', async () => {
    const harness = await activeCountHarness();
    const { events, request } = await recordNamespaces(harness);

    await request.send(encodeRequestOk({ activeCount: 2 }));
    await request.send(encodeNamespace(['alice']));
    await request.send(encodeNamespace(['alice']));
    await request.send(encodeNamespace(['bob']));
    await request.send(encodeNamespaceDone(['bob']));

    await vi.waitFor(() => expect(events).toHaveLength(6));
    expect(events).toEqual([
      ['ok', { activeCount: 2 }],
      ['namespace', ['alice']],
      ['namespace', ['alice']],
      'synced',
      ['namespace', ['bob']],
      ['done', ['bob']],
    ]);
    expect(harness.getCloseInfo()).toBeUndefined();
    harness.session.destroy();
  });

  it('syncs right after REQUEST_OK on a count of 0, and a FIN after it is a clean end', async () => {
    const harness = await activeCountHarness();
    const { events, request } = await recordNamespaces(harness);

    await request.send(encodeRequestOk({ activeCount: 0 }));
    await request.fin();

    await vi.waitFor(() => expect(events).toHaveLength(3));
    expect(events).toEqual([['ok', { activeCount: 0 }], 'synced', ['end', false]]);
    expect(harness.getCloseInfo()).toBeUndefined();
    harness.session.destroy();
  });

  it.each([
    { name: 'only this session declares it', client: true, server: false },
    { name: 'only the server declares it', client: false, server: true },
  ])('reports no count and never syncs when $name', async ({ client, server }) => {
    const harness = await activeCountHarness({ client, server });
    const { events, request } = await recordNamespaces(harness);

    await request.send(encodeRequestOk());
    await request.send(encodeNamespace(['alice']));
    await request.send(encodeNamespaceDone(['alice']));

    await vi.waitFor(() => expect(events).toHaveLength(3));
    expect(events).toEqual([
      ['ok', {}],
      ['namespace', ['alice']],
      ['done', ['alice']],
    ]);
    expect(harness.getCloseInfo()).toBeUndefined();
    harness.session.destroy();
  });

  it.each([
    {
      name: 'REQUEST_OK omits the count while negotiated',
      server: true,
      script: [encodeRequestOk()],
    },
    {
      name: 'REQUEST_OK carries the count while not negotiated',
      server: false,
      script: [encodeRequestOk({ activeCount: 0 })],
    },
    {
      name: 'a NAMESPACE_DONE comes inside the counted set',
      server: true,
      script: [encodeRequestOk({ activeCount: 2 }), encodeNamespace(['alice']), encodeNamespaceDone(['alice'])],
    },
    {
      name: 'a GOAWAY comes inside the counted set',
      server: true,
      script: [encodeRequestOk({ activeCount: 1 }), encodeGoaway()],
    },
    {
      name: 'the stream finishes inside the counted set',
      server: true,
      script: [encodeRequestOk({ activeCount: 2 }), encodeNamespace(['alice']), 'fin' as const],
    },
  ])('closes the session with PROTOCOL_VIOLATION when $name', async ({ server, script }) => {
    const harness = await activeCountHarness({ server });
    const { events, request } = await recordNamespaces(harness);

    for (const step of script) {
      if (step === 'fin') await request.fin();
      else await request.send(step);
    }

    await vi.waitFor(() => expect(harness.getCloseInfo()?.closeCode).toBe(SESSION_ERROR.PROTOCOL_VIOLATION));
    expect(events).not.toContain('synced');
    expect(events.some((event) => Array.isArray(event) && event[0] === 'end')).toBe(false);
  });

  it('ends the request without closing the session when the stream resets inside the counted set', async () => {
    const harness = await activeCountHarness();
    const { events, request } = await recordNamespaces(harness);

    await request.send(encodeRequestOk({ activeCount: 2 }));
    await request.send(encodeNamespace(['alice']));
    request.reset(new Error('gone'));

    await vi.waitFor(() => expect(events).toHaveLength(4));
    expect(events).toEqual([
      ['ok', { activeCount: 2 }],
      ['namespace', ['alice']],
      ['done', ['alice']],
      ['end', true],
    ]);
    expect(harness.getCloseInfo()).toBeUndefined();
    harness.session.destroy();
  });

  it.each([{ negotiated: true }, { negotiated: false }])(
    'closes the session when a REQUEST_OK answering TRACK_STATUS carries the count (negotiated: $negotiated)',
    async ({ negotiated }) => {
      const harness = await activeCountHarness({ server: negotiated });
      const onOk = vi.fn();

      harness.session.trackStatus({ trackNamespace: ['room'], trackName: 'video' }, { onOk });
      const request = await harness.nextRequestStream();

      await request.firstMessage;
      await request.send(encodeRequestOk({ activeCount: 0 }));

      await vi.waitFor(() => expect(harness.getCloseInfo()?.closeCode).toBe(SESSION_ERROR.PROTOCOL_VIOLATION));
      expect(onOk).not.toHaveBeenCalled();
    }
  );

  it("closes the session when REQUEST_UPDATE's REQUEST_OK carries the count, and accepts one without it", async () => {
    const harness = await activeCountHarness();
    const onUpdateOk = vi.fn();
    const subscription = harness.session.subscribe({ trackNamespace: ['room'], trackName: 'video' }, { onUpdateOk });
    const request = await harness.nextRequestStream();

    await request.firstMessage;
    await request.send(encodeSubscribeOk(7));
    subscription.update({ forward: 1 });
    await request.send(encodeRequestOk());
    await vi.waitFor(() => expect(onUpdateOk).toHaveBeenCalledTimes(1));

    subscription.update({ forward: 0 });
    await request.send(encodeRequestOk({ activeCount: 0 }));

    await vi.waitFor(() => expect(harness.getCloseInfo()?.closeCode).toBe(SESSION_ERROR.PROTOCOL_VIOLATION));
    expect(onUpdateOk).toHaveBeenCalledTimes(1);
  });
});

// #575: the core contains every application handler it calls. A throw is logged with the handler's error as `cause`,
// and is never read as a stream reset, a protocol violation or a reason to cancel the request.
describe('a handler that throws', () => {
  let logged: MockInstance<typeof console.error>;

  beforeEach(() => {
    logged = vi.spyOn(console, 'error').mockImplementation(() => {});
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  /** The errors the core logged, by their `cause`. */
  const causes = () => logged.mock.calls.map(([error]) => (error as Error).cause);

  /** A one-subgroup stream of `payloads` for `trackAlias`, objects 0, 1, ... in group `groupId`. */
  function encodeObjects(trackAlias: number, groupId: number, payloads: string[]): Uint8Array {
    const writer = new ByteWriter();

    writer.writeVarint(0x38);
    writer.writeVarint(trackAlias);
    writer.writeVarint(groupId);
    for (const payload of payloads) {
      const bytes = utf8Encode(payload);

      writer.writeVarint(0); // object 0, then each a delta of 0 from the one before
      writer.writeVarint(bytes.length);
      writer.writeBytes(bytes);
    }
    return writer.toBytes();
  }

  /** A fetch stream for request `requestId` carrying `payloads` as objects 0, 1, ... of group 41. */
  function encodeFetchEntries(requestId: number, payloads: string[]): Uint8Array {
    const writer = new ByteWriter();

    writer.writeVarint(0x05);
    writer.writeVarint(requestId);
    payloads.forEach((payload, index) => {
      const bytes = utf8Encode(payload);

      if (index === 0) {
        writer.writeVarint(0x1c); // group delta + object delta + priority present
        writer.writeVarint(41);
        writer.writeVarint(0);
        writer.writeUint8(128);
      } else {
        writer.writeVarint(0x00); // same group, next object, prior priority
      }
      writer.writeVarint(bytes.length);
      writer.writeBytes(bytes);
    });
    return writer.toBytes();
  }

  async function acceptedSubscription(
    handlers: Parameters<MoqtSession['subscribe']>[1],
    callbacks?: MoqtSessionCallbacks
  ) {
    const onClosed = vi.fn();
    const harness = createSessionHarness({ ...callbacks, onClosed });

    harness.sendServerSetup();
    const subscription = harness.session.subscribe({ trackNamespace: ['live'], trackName: 'video' }, handlers);
    const request = await harness.nextRequestStream();
    let clientEnd: 'fin' | 'reset' | undefined;

    void request.clientEnd.then((end) => {
      clientEnd = end;
    });
    await request.firstMessage;
    await request.send(encodeSubscribeOk(11));
    return { harness, subscription, request, onClosed, clientEnd: () => clientEnd };
  }

  it('delivers the rest of a subgroup after onObject throws, with no reset and nothing ended', async () => {
    const failure = new Error('app');
    const objects: string[] = [];
    const onSubgroupEnd = vi.fn();
    const onSubgroupReset = vi.fn();
    const { harness, onClosed } = await acceptedSubscription({
      onObject: (object) => {
        objects.push(new TextDecoder().decode(object.payload));
        if (objects.length === 1) throw failure;
      },
      onSubgroupEnd,
      onSubgroupReset,
    });

    harness.openDataStream(encodeObjects(11, 4, ['a', 'b']));
    await vi.waitFor(() => expect(onSubgroupEnd).toHaveBeenCalledWith({ groupId: 4, subgroupId: 0, endOfGroup: true }));
    expect(objects).toEqual(['a', 'b']);
    expect(onSubgroupReset).not.toHaveBeenCalled();
    expect(onClosed).not.toHaveBeenCalled();
    expect(causes()).toEqual([failure]);
    harness.session.destroy();
  });

  it('reports no reset when onSubgroupEnd throws', async () => {
    const failure = new Error('app');
    const onSubgroupReset = vi.fn();
    const onSubgroupEnd = vi.fn(() => {
      throw failure;
    });
    const { harness } = await acceptedSubscription({ onSubgroupEnd, onSubgroupReset });

    harness.openDataStream(encodeObjects(11, 4, ['a']));
    await vi.waitFor(() => expect(onSubgroupEnd).toHaveBeenCalled());
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(onSubgroupReset).not.toHaveBeenCalled();
    expect(causes()).toEqual([failure]);
    harness.session.destroy();
  });

  it("does not read a handler's MoqtProtocolError as the peer's protocol violation", async () => {
    const failure = new MoqtProtocolError('app');
    const objects: string[] = [];
    const onGoaway = vi.fn();
    const { harness, request, onClosed } = await acceptedSubscription({
      onObject: (object) => {
        objects.push(new TextDecoder().decode(object.payload));
        if (objects.length === 1) throw failure;
      },
      onDone: () => {
        throw failure;
      },
      onGoaway,
    });

    harness.openDataStream(encodeObjects(11, 4, ['a', 'b']));
    await vi.waitFor(() => expect(objects).toEqual(['a', 'b']));
    await request.send(encodePublishDone(PUBLISH_DONE_STATUS.TRACK_ENDED, 1, 'ended'));
    await request.send(encodeGoaway());
    await vi.waitFor(() => expect(onGoaway).toHaveBeenCalled());
    expect(onClosed).not.toHaveBeenCalled();
    expect(harness.getCloseInfo()).toBeUndefined();
    expect(causes()).toEqual([failure, failure]);
    harness.session.destroy();
  });

  it('keeps the request open and delivering after a control handler throws', async () => {
    const thrown: string[] = [];
    const fail = (name: string) => () => {
      thrown.push(name);
      throw new Error(name);
    };
    const onError = vi.fn();
    const { harness, subscription, request, onClosed, clientEnd } = await acceptedSubscription({
      onOk: fail('onOk'),
      onDone: fail('onDone'),
      onStateNotify: fail('onStateNotify'),
      onGoaway: fail('onGoaway'),
      onUpdateOk: fail('onUpdateOk'),
      onError: (error) => {
        onError(error);
        throw new Error('onError');
      },
    });

    await vi.waitFor(() => expect(thrown).toEqual(['onOk']));
    await request.send(encodePublishStateNotify({ forward: 0 }));
    await request.send(encodePublishDone(PUBLISH_DONE_STATUS.TRACK_ENDED, 1, 'ended'));
    await request.send(encodeGoaway());
    subscription.update({ forward: 1 });
    await vi.waitFor(() => expect(request.messages).toHaveLength(2));
    await request.send(encodeRequestOk());
    await vi.waitFor(() => expect(thrown).toEqual(['onOk', 'onStateNotify', 'onDone', 'onGoaway', 'onUpdateOk']));
    // No raise cancelled the request on the wire.
    expect(clientEnd()).toBeUndefined();
    await request.send(encodeRequestError(REQUEST_ERROR_CODE.INTERNAL_ERROR, 'gone'));
    await vi.waitFor(() => expect(onError).toHaveBeenCalledWith(expect.objectContaining({ reason: 'gone' })));
    expect(onClosed).not.toHaveBeenCalled();
    expect(causes().map((cause) => (cause as Error).message)).toEqual([...thrown, 'onError']);
    harness.session.destroy();
  });

  it('delivers the rest of a fetch after onEntry throws, ending it cleanly', async () => {
    const failure = new Error('app');
    const entries: unknown[] = [];
    const onEnd = vi.fn();
    const onReset = vi.fn();
    const onOk = vi.fn(() => {
      throw failure;
    });
    const harness = createSessionHarness();

    harness.sendServerSetup();
    harness.session.fetch(
      { trackNamespace: ['live'], trackName: 'catalog', parameters: { locationFilter: CURRENT_GROUP } },
      {
        onOk,
        onEntry: (entry) => {
          entries.push(entry);
          if (entries.length === 1) throw failure;
        },
        onEnd,
        onReset,
      }
    );
    const request = await harness.nextRequestStream();
    let clientEnd: 'fin' | 'reset' | undefined;

    void request.clientEnd.then((end) => {
      clientEnd = end;
    });
    await request.firstMessage;
    await request.send(encodeFetchOk(false, { group: 41, object: 1 }));
    await vi.waitFor(() => expect(onOk).toHaveBeenCalled());
    harness.openDataStream(encodeFetchEntries(0, ['a', 'b']));
    await vi.waitFor(() => expect(onEnd).toHaveBeenCalled());
    expect(entries).toHaveLength(2);
    expect(onReset).not.toHaveBeenCalled();
    expect(clientEnd).not.toBe('reset');
    expect(causes()).toEqual([failure, failure]);
    harness.session.destroy();
  });

  it('reports no reset when a fetch onEnd throws', async () => {
    const failure = new Error('app');
    const onReset = vi.fn();
    const onEnd = vi.fn(() => {
      throw failure;
    });
    const harness = createSessionHarness();

    harness.sendServerSetup();
    harness.session.fetch(
      { trackNamespace: ['live'], trackName: 'catalog', parameters: { locationFilter: CURRENT_GROUP } },
      { onEnd, onReset }
    );
    await (await harness.nextRequestStream()).firstMessage;
    harness.openDataStream(encodeFetchEntries(0, ['a']));
    await vi.waitFor(() => expect(onEnd).toHaveBeenCalled());
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(onReset).not.toHaveBeenCalled();
    expect(causes()).toEqual([failure]);
    harness.session.destroy();
  });

  it('logs a track status onOk that throws and keeps the session', async () => {
    const failure = new MoqtProtocolError('app');
    const onClosed = vi.fn();
    const harness = createSessionHarness({ onClosed });
    const onOk = vi.fn(() => {
      throw failure;
    });

    harness.sendServerSetup();
    harness.session.trackStatus({ trackNamespace: ['live'], trackName: 'video' }, { onOk });
    const request = await harness.nextRequestStream();

    await request.firstMessage;
    await request.send(encodeRequestOk());
    await vi.waitFor(() => expect(onOk).toHaveBeenCalled());
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(onClosed).not.toHaveBeenCalled();
    expect(causes()).toEqual([failure]);
    harness.session.destroy();
  });

  it('keeps the session when onReady or a control-stream onGoaway throws', async () => {
    const failure = new MoqtProtocolError('app');
    const onClosed = vi.fn();
    const onGoaway = vi.fn(() => {
      throw failure;
    });
    const harness = createSessionHarness({
      onReady: () => {
        throw failure;
      },
      onGoaway,
      onClosed,
    });
    const control = new ByteWriter();

    control.writeBytes(encodeSetup([]));
    control.writeBytes(encodeGoaway());
    const stream = harness.openControlledDataStream();

    await stream.write(control.toBytes());
    await harness.session.ready;
    await vi.waitFor(() => expect(onGoaway).toHaveBeenCalled());
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(onClosed).not.toHaveBeenCalled();
    expect(causes()).toEqual([failure, failure]);
    harness.session.destroy();
  });

  it('finishes teardown when a pending request or onClosed throws', async () => {
    const onClosed = vi.fn(() => {
      throw new Error('onClosed');
    });
    const harness = createSessionHarness({ onClosed });
    const second = vi.fn();

    harness.sendServerSetup();
    harness.session.subscribe(
      { trackNamespace: ['live'], trackName: 'video' },
      {
        onError: () => {
          throw new Error('first');
        },
      }
    );
    harness.session.subscribe({ trackNamespace: ['live'], trackName: 'audio' }, { onError: second });
    await (await harness.nextRequestStream()).firstMessage;
    await (await harness.nextRequestStream()).firstMessage;
    harness.dropTransport();

    await vi.waitFor(() => expect(onClosed).toHaveBeenCalled());
    expect(second).toHaveBeenCalled();
    expect(causes().map((cause) => (cause as Error).message)).toEqual(['first', 'onClosed']);
  });
});
