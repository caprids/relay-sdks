import { createMoqtSession, type MoqtObject, type MoqtTransport } from '@caprid/moq-core';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { encodeSubscribeOk } from '../packages/moq-core/src/protocol/control-messages.js';
import { STREAM_TYPE } from '../packages/moq-core/src/protocol/object-stream.js';
import { encodeVarint } from '../packages/moq-core/src/protocol/varint.js';
import { solicitNamespace } from '../packages/moq-core/src/tests/helpers/raw-peer.js';
import { createTransportPair } from '../packages/moq-core/src/tests/helpers/transport-pair.js';
import {
  type ConnectRelaySubscriberOptions,
  connectRelay,
  connectRelayPublisher,
  connectRelaySubscriber,
  connectSupervisedSubscriber,
  type RelayTransportFactory,
} from '../src/index.js';
import { watchTransport } from '../src/keep-alive.js';
import { createFakeTransport, encodeSubgroup, type FakeTransport } from './helpers/relay.js';

const endpoint = 'https://relay.example.com/moq';
const cleanup: (() => unknown)[] = [];

afterEach(async () => {
  for (const dispose of cleanup.splice(0).reverse()) await dispose();
  vi.useRealTimers();
});

/** A subscriber on the fake transport, with fake timers running from the moment it is connected. */
async function connectFake(
  options: Partial<ConnectRelaySubscriberOptions> = {},
  framing?: 'webtransport' | 'native-quic' | 'websocket',
) {
  vi.useFakeTimers();
  const fake = createFakeTransport();
  const createTransport = vi.fn<RelayTransportFactory>(() => ({
    transport: fake.transport,
    ready: Promise.resolve(),
    ...(framing === undefined ? {} : { framing }),
  }));
  const connecting = connectRelaySubscriber({ url: endpoint, createTransport, ...options });
  fake.sendServerSetup();
  const connection = await connecting;
  cleanup.push(() => connection.close());
  return { ...fake, connection };
}

/** The unidirectional streams the client opened after its control stream: on a subscriber, only PADDING streams. */
const paddingStreams = (fake: FakeTransport) => fake.clientUniStreams().slice(1);

async function readAll(stream: ReadableStream<Uint8Array>): Promise<Uint8Array> {
  const reader = stream.getReader();
  const bytes: number[] = [];
  while (true) {
    const { done, value } = await reader.read();
    if (done) return Uint8Array.from(bytes);
    bytes.push(...value);
  }
}

/** The stream type 0x132B3E28 in the core's varint codec: a PADDING stream as the keep-alive opens it. */
const PADDING = encodeVarint(STREAM_TYPE.PADDING);

describe('keep-alive', () => {
  it('opens one PADDING stream once the session has carried nothing for 1 s, by default', async () => {
    const fake = await connectFake();
    await vi.advanceTimersByTimeAsync(999);
    expect(paddingStreams(fake)).toHaveLength(0);
    await vi.advanceTimersByTimeAsync(1);
    expect(paddingStreams(fake)).toHaveLength(1);

    // The stream type and FIN, nothing else (draft-22 Section 11.5.1).
    expect(await readAll(paddingStreams(fake)[0]!)).toEqual(PADDING);
  });

  it('opens another every interval while the session stays silent', async () => {
    const fake = await connectFake();
    await vi.advanceTimersByTimeAsync(3000);
    expect(paddingStreams(fake)).toHaveLength(3);
    await vi.advanceTimersByTimeAsync(999);
    expect(paddingStreams(fake)).toHaveLength(3);
    await vi.advanceTimersByTimeAsync(1);
    expect(paddingStreams(fake)).toHaveLength(4);
    for (const stream of paddingStreams(fake)) expect(await readAll(stream)).toEqual(PADDING);
  });

  it('sends none while objects arrive, and starts again 1 s after the last', async () => {
    const fake = await connectFake();
    const objects: MoqtObject[] = [];
    fake.connection.subscribe({ namespace: ['live'], track: 'audio' }, { onObject: (object) => objects.push(object) });
    const request = await fake.nextRequestStream();
    await request.firstMessage;
    await request.send(encodeSubscribeOk(11));

    for (let group = 0; group < 10; group++) {
      fake.openDataStream(encodeSubgroup(11, group, Uint8Array.of(group)));
      await vi.advanceTimersByTimeAsync(900);
    }
    expect(objects).toHaveLength(10);
    expect(paddingStreams(fake)).toHaveLength(0);

    // The last object arrived 900 ms ago.
    await vi.advanceTimersByTimeAsync(99);
    expect(paddingStreams(fake)).toHaveLength(0);
    await vi.advanceTimersByTimeAsync(1);
    expect(paddingStreams(fake)).toHaveLength(1);
  });

  it('counts every chunk read from a stream, not only the stream opening', async () => {
    const fake = await connectFake();
    const objects: MoqtObject[] = [];
    fake.connection.subscribe({ namespace: ['live'], track: 'audio' }, { onObject: (object) => objects.push(object) });
    const request = await fake.nextRequestStream();
    await request.firstMessage;
    await request.send(encodeSubscribeOk(11));

    // One object whose payload arrives a byte at a time, 900 ms apart.
    const payload = Uint8Array.from({ length: 6 }, (_, i) => i);
    const subgroup = encodeSubgroup(11, 0, payload);
    const stream = fake.openControlledDataStream();
    void stream.write(subgroup.subarray(0, subgroup.length - payload.length));
    for (const byte of payload) {
      await vi.advanceTimersByTimeAsync(900);
      void stream.write(Uint8Array.of(byte));
    }
    await vi.waitFor(() => expect(objects).toHaveLength(1));
    expect(objects[0]?.payload).toEqual(payload);
    await vi.advanceTimersByTimeAsync(900);
    expect(paddingStreams(fake)).toHaveLength(0);
    await vi.advanceTimersByTimeAsync(100);
    expect(paddingStreams(fake)).toHaveLength(1);
  });

  it('counts a reset read from a stream', async () => {
    const fake = await connectFake();
    fake.connection.subscribe({ namespace: ['live'], track: 'audio' });
    const request = await fake.nextRequestStream();
    await request.firstMessage;
    await request.send(encodeSubscribeOk(11));
    const subgroup = encodeSubgroup(11, 0, Uint8Array.of(1, 2, 3));
    const stream = fake.openControlledDataStream();
    void stream.write(subgroup.subarray(0, subgroup.length - 3));
    await vi.advanceTimersByTimeAsync(900);
    stream.reset(new Error('relay reset the subgroup'));
    await vi.advanceTimersByTimeAsync(100);
    expect(paddingStreams(fake)).toHaveLength(0);
    await vi.advanceTimersByTimeAsync(899);
    expect(paddingStreams(fake)).toHaveLength(0);
    await vi.advanceTimersByTimeAsync(1);
    expect(paddingStreams(fake)).toHaveLength(1);
  });

  describe('a PADDING stream the transport holds back', () => {
    /** A subscriber whose next stream open waits for `release()`, as one without stream credit does. */
    async function connectHeld() {
      vi.useFakeTimers();
      const fake = createFakeTransport();
      let held: Promise<void> | undefined;
      let release = (): void => {};
      const transport: MoqtTransport = {
        ...fake.transport,
        async createUnidirectionalStream(...args) {
          if (held) await held;
          return fake.transport.createUnidirectionalStream(...args);
        },
      };
      const connecting = connectRelaySubscriber({
        url: endpoint,
        createTransport: () => ({ transport, ready: Promise.resolve() }),
      });
      fake.sendServerSetup();
      const connection = await connecting;
      cleanup.push(() => connection.close());
      const hold = () => {
        held = new Promise((resolve) => {
          release = () => {
            held = undefined;
            resolve();
          };
        });
      };
      return { ...fake, connection, hold, release: () => release() };
    }

    it('is reset, not written, when the session carried something meanwhile', async () => {
      const fake = await connectHeld();
      fake.hold();
      await vi.advanceTimersByTimeAsync(1000);
      fake.connection.subscribe({ namespace: ['live'], track: 'audio' });
      await (await fake.nextRequestStream()).firstMessage;
      fake.release();
      await vi.advanceTimersByTimeAsync(0);
      expect(paddingStreams(fake)).toHaveLength(1);
      const outcome = await readAll(paddingStreams(fake)[0]!).then(
        () => 'written',
        () => 'reset',
      );
      expect(outcome).toBe('reset');
    });

    it('is written if the session has been silent for an interval again by the time it opens', async () => {
      const fake = await connectHeld();
      fake.hold();
      await vi.advanceTimersByTimeAsync(1000);
      // Traffic at 1500 ms, then silence: by 2700 ms the session has carried nothing for 1200 ms.
      await vi.advanceTimersByTimeAsync(500);
      fake.connection.subscribe({ namespace: ['live'], track: 'audio' });
      await (await fake.nextRequestStream()).firstMessage;
      await vi.advanceTimersByTimeAsync(1200);
      fake.release();
      await vi.advanceTimersByTimeAsync(0);
      expect(paddingStreams(fake)).toHaveLength(1);
      expect(await readAll(paddingStreams(fake)[0]!)).toEqual(PADDING);
      // The next is due an interval after that write (3700 ms), not after a tick that ran while the open waited.
      await vi.advanceTimersByTimeAsync(999);
      expect(paddingStreams(fake)).toHaveLength(1);
      await vi.advanceTimersByTimeAsync(1);
      expect(paddingStreams(fake)).toHaveLength(2);
    });

    it('pads an interval after the real last traffic once a reset open is behind it', async () => {
      const fake = await connectHeld();
      fake.hold();
      await vi.advanceTimersByTimeAsync(1000);
      // Traffic at 2000 ms; the open completes at 2500 ms and is reset, since the session was not silent for an interval.
      await vi.advanceTimersByTimeAsync(1000);
      fake.connection.subscribe({ namespace: ['live'], track: 'audio' });
      await (await fake.nextRequestStream()).firstMessage;
      await vi.advanceTimersByTimeAsync(500);
      fake.release();
      await vi.advanceTimersByTimeAsync(0);
      expect(paddingStreams(fake)).toHaveLength(1);
      const outcome = await readAll(paddingStreams(fake)[0]!).then(
        () => 'written',
        () => 'reset',
      );
      expect(outcome).toBe('reset');
      // The next is due at 3000 ms, an interval after the traffic.
      await vi.advanceTimersByTimeAsync(499);
      expect(paddingStreams(fake)).toHaveLength(1);
      await vi.advanceTimersByTimeAsync(1);
      expect(paddingStreams(fake)).toHaveLength(2);
      expect(await readAll(paddingStreams(fake)[1]!)).toEqual(PADDING);
    });

    it('counts the silence from its write, not from the attempt', async () => {
      const fake = await connectHeld();
      fake.hold();
      await vi.advanceTimersByTimeAsync(1999);
      fake.release();
      await vi.advanceTimersByTimeAsync(0);
      expect(paddingStreams(fake)).toHaveLength(1);
      // The attempt was at 1000 ms and the write at 1999 ms: the next is due at 2999 ms, not 2000 ms.
      await vi.advanceTimersByTimeAsync(999);
      expect(paddingStreams(fake)).toHaveLength(1);
      await vi.advanceTimersByTimeAsync(1);
      expect(paddingStreams(fake)).toHaveLength(2);
      for (const stream of paddingStreams(fake)) expect(await readAll(stream)).toEqual(PADDING);
    });
  });

  it('counts what the session sends: a request resets the silence', async () => {
    const fake = await connectFake();
    await vi.advanceTimersByTimeAsync(600);
    fake.connection.subscribe({ namespace: ['live'], track: 'audio' });
    await (await fake.nextRequestStream()).firstMessage;
    await vi.advanceTimersByTimeAsync(999);
    expect(paddingStreams(fake)).toHaveLength(0);
    await vi.advanceTimersByTimeAsync(1);
    expect(paddingStreams(fake)).toHaveLength(1);
  });

  it('sends none from a publisher writing objects, and pads one waiting for demand', async () => {
    vi.useFakeTimers();
    const pair = createTransportPair();
    const created: Uint8Array[][] = [];
    // Records the first bytes written on each stream the publisher opens.
    const client: MoqtTransport = {
      get protocol() {
        return pair.client.protocol;
      },
      incomingUnidirectionalStreams: pair.client.incomingUnidirectionalStreams,
      incomingBidirectionalStreams: pair.client.incomingBidirectionalStreams,
      async createUnidirectionalStream(...args) {
        const writer = (await pair.client.createUnidirectionalStream(...args)).getWriter();
        const chunks: Uint8Array[] = [];
        created.push(chunks);
        return new WritableStream<Uint8Array>({
          write: (chunk) => {
            chunks.push(chunk.slice());
            return writer.write(chunk);
          },
          close: () => writer.close(),
          abort: (reason) => writer.abort(reason),
        });
      },
      createBidirectionalStream: () => pair.client.createBidirectionalStream(),
      close: (info) => pair.client.close(info),
      get closed() {
        return pair.client.closed;
      },
    };
    const paddings = () =>
      created.filter((chunks) => chunks[0]?.length === PADDING.length && chunks[0].every((b, i) => b === PADDING[i]));
    const relay = createMoqtSession(pair.server, { perspective: 'server' });
    const publisher = await connectRelayPublisher({
      url: endpoint,
      namespace: ['live', 'example'],
      createTransport: () => ({ transport: client, ready: Promise.resolve() }),
    });
    cleanup.push(() => relay.destroy());
    // An orderly close waits out bounded drains on timers, which only advance here.
    cleanup.push(async () => {
      const closing = publisher.close();
      await vi.advanceTimersByTimeAsync(10_000);
      await closing;
    });
    const track = publisher.registerTrack({ track: 'events' });

    // Registered but not yet solicited: nothing to send, so it pads.
    await vi.advanceTimersByTimeAsync(1000);
    expect(paddings()).toHaveLength(1);

    // A raw request ID clear of the relay session's own (1, 3, ...): one session, one request ID space.
    const solicitation = await solicitNamespace(pair.server, ['live'], 101);
    await vi.waitFor(() => expect(solicitation.received).toHaveLength(2));
    const objects: MoqtObject[] = [];
    relay.subscribe(
      { trackNamespace: ['live', 'example'], trackName: 'events' },
      { onObject: (object) => objects.push(object) },
    );
    for (let i = 0; i < 10; i++) {
      await track.write(Uint8Array.of(i));
      await vi.advanceTimersByTimeAsync(900);
    }
    // The relay's session read the PADDING stream and discarded it: every object still arrived.
    expect(objects.map((object) => object.payload[0])).toEqual([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
    expect(paddings()).toHaveLength(1);

    await vi.advanceTimersByTimeAsync(100);
    expect(paddings()).toHaveLength(2);
  });

  it('takes the interval from keepAlive.intervalMs', async () => {
    const fake = await connectFake({ keepAlive: { intervalMs: 250 } });
    await vi.advanceTimersByTimeAsync(249);
    expect(paddingStreams(fake)).toHaveLength(0);
    await vi.advanceTimersByTimeAsync(1);
    expect(paddingStreams(fake)).toHaveLength(1);
    await vi.advanceTimersByTimeAsync(250);
    expect(paddingStreams(fake)).toHaveLength(2);
  });

  it('keeps the 1 s default for an empty object', async () => {
    const fake = await connectFake({ keepAlive: {} });
    await vi.advanceTimersByTimeAsync(999);
    expect(paddingStreams(fake)).toHaveLength(0);
    await vi.advanceTimersByTimeAsync(1);
    expect(paddingStreams(fake)).toHaveLength(1);
  });

  it('sends nothing with keepAlive: false', async () => {
    const fake = await connectFake({ keepAlive: false });
    await vi.advanceTimersByTimeAsync(10_000);
    expect(paddingStreams(fake)).toHaveLength(0);
  });

  it.each(['native-quic', 'websocket'] as const)('sends nothing on a %s framing', async (framing) => {
    const fake = await connectFake({}, framing);
    await vi.advanceTimersByTimeAsync(10_000);
    expect(paddingStreams(fake)).toHaveLength(0);
  });

  it("pads on an explicit 'webtransport' framing", async () => {
    const fake = await connectFake({}, 'webtransport');
    await vi.advanceTimersByTimeAsync(1000);
    expect(paddingStreams(fake)).toHaveLength(1);
  });

  it('stops when the connection closes', async () => {
    const fake = await connectFake();
    await vi.advanceTimersByTimeAsync(1000);
    expect(paddingStreams(fake)).toHaveLength(1);
    fake.connection.close();
    await vi.advanceTimersByTimeAsync(10_000);
    expect(paddingStreams(fake)).toHaveLength(1);
  });

  it('stops when the relay drops the transport', async () => {
    const fake = await connectFake();
    fake.dropTransport();
    await fake.connection.closed;
    await vi.advanceTimersByTimeAsync(10_000);
    expect(paddingStreams(fake)).toHaveLength(0);
  });

  it.each([
    [true, TypeError],
    [null, TypeError],
    ['1000', TypeError],
    [1000, TypeError],
    [{ intervalMs: '1000' }, TypeError],
    [{ intervalMs: 0 }, RangeError],
    [{ intervalMs: -1 }, RangeError],
    [{ intervalMs: Number.NaN }, RangeError],
    [{ intervalMs: 2_147_483_648 }, RangeError],
  ])('refuses keepAlive %o with a %o before dialing', async (keepAlive, Refusal) => {
    const createTransport = vi.fn<RelayTransportFactory>();
    await expect(
      connectRelaySubscriber({
        url: endpoint,
        createTransport,
        keepAlive: keepAlive as NonNullable<ConnectRelaySubscriberOptions['keepAlive']>,
      }),
    ).rejects.toBeInstanceOf(Refusal);
    expect(createTransport).not.toHaveBeenCalled();
  });

  it('reaches a supervised connection through its connection options', async () => {
    vi.useFakeTimers();
    const fakes: FakeTransport[] = [];
    const supervised = connectSupervisedSubscriber({
      url: endpoint,
      keepAlive: { intervalMs: 500 },
      createTransport: () => {
        const fake = createFakeTransport();
        fakes.push(fake);
        fake.sendServerSetup();
        return { transport: fake.transport, ready: Promise.resolve() };
      },
    });
    const subscriber = await supervised;
    cleanup.push(() => subscriber.close());
    await vi.advanceTimersByTimeAsync(500);
    expect(fakes).toHaveLength(1);
    expect(paddingStreams(fakes[0]!)).toHaveLength(1);
  });

  it('pads a connection that both publishes and subscribes (connectRelay) while it carries nothing', async () => {
    vi.useFakeTimers();
    const fake = createFakeTransport();
    const connecting = connectRelay({
      url: endpoint,
      createTransport: () => ({ transport: fake.transport, ready: Promise.resolve() }),
    });
    fake.sendServerSetup();
    const session = await connecting;
    // An orderly close waits out bounded drains on timers, which only advance here.
    cleanup.push(async () => {
      const closing = session.close();
      await vi.advanceTimersByTimeAsync(10_000);
      await closing;
    });
    await vi.advanceTimersByTimeAsync(999);
    expect(paddingStreams(fake)).toHaveLength(0);
    await vi.advanceTimersByTimeAsync(1);
    expect(paddingStreams(fake)).toHaveLength(1);
    expect(await readAll(paddingStreams(fake)[0]!)).toEqual(PADDING);
  });

  describe('a transport that is ending', () => {
    /** The keep-alive alone on a fake transport, with every stream open counted. */
    function watchFake(incomingUnidirectionalStreams?: ReadableStream<ReadableStream<Uint8Array>>) {
      vi.useFakeTimers();
      const fake = createFakeTransport();
      const opens = vi.fn(fake.transport.createUnidirectionalStream);
      const keepAlive = watchTransport({
        ...fake.transport,
        ...(incomingUnidirectionalStreams ? { incomingUnidirectionalStreams } : {}),
        createUnidirectionalStream: opens,
      });
      cleanup.push(() => keepAlive.stop());
      keepAlive.start(1000);
      return { fake, opens, keepAlive };
    }

    it('is asked for no stream once its closed has settled, before the session tears down', async () => {
      const { fake, opens } = watchFake();
      await vi.advanceTimersByTimeAsync(1000);
      expect(opens).toHaveBeenCalledTimes(1);
      fake.dropTransport();
      await vi.advanceTimersByTimeAsync(10_000);
      expect(opens).toHaveBeenCalledTimes(1);
    });

    it.each(['end', 'fail'] as const)("is asked for no stream once the peer's incoming streams %s", async (how) => {
      let controller!: ReadableStreamDefaultController<ReadableStream<Uint8Array>>;
      const incoming = new ReadableStream<ReadableStream<Uint8Array>>({
        start: (c) => {
          controller = c;
        },
      });
      const { opens, keepAlive } = watchFake(incoming);
      // The session's accept loop.
      const read = keepAlive.transport.incomingUnidirectionalStreams.getReader().read();
      read.catch(() => {});
      if (how === 'end') controller.close();
      else controller.error(new Error('The session is closed.'));
      await read.catch(() => {});
      await vi.advanceTimersByTimeAsync(10_000);
      expect(opens).not.toHaveBeenCalled();
    });

    it('fails nothing when a stream it opened refuses a writer', async () => {
      vi.useFakeTimers();
      const fake = createFakeTransport();
      const refusing = {
        getWriter: () => {
          throw new TypeError('the stream is errored');
        },
        abort: () => Promise.reject(new TypeError('the stream is errored')),
      } as unknown as WritableStream<Uint8Array>;
      const opens = vi.fn(async () => refusing);
      const keepAlive = watchTransport({ ...fake.transport, createUnidirectionalStream: opens });
      cleanup.push(() => keepAlive.stop());
      keepAlive.start(1000);
      await vi.advanceTimersByTimeAsync(1000);
      expect(opens).toHaveBeenCalledTimes(1);
      // Nothing thrown or left unhandled, and the next interval tries again.
      await vi.advanceTimersByTimeAsync(1000);
      expect(opens).toHaveBeenCalledTimes(2);
    });
  });
});
