/**
 * Which transport a connection runs on: `framing` on the three plain connections, fixed for the connection's life, and on
 * the three supervised ones, following the connection that serves (spec/behavior.md, "Supervised connections").
 */
import type { AddressInfo } from 'node:net';
import { Session } from '@moq/qmux';
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { type WebSocket, WebSocketServer } from 'ws';
import { encodeSetup } from '../packages/moq-core/src/protocol/control-messages.js';
import { FallbackTransport } from '../packages/relay-websocket/src/fallback.js';
import { withWebSocketFallback } from '../packages/relay-websocket/src/index.js';
import { connectRelaySubscriber } from '../src/connect.js';
import type { RelayTransportFactory, TransportFraming } from '../src/connect-session.js';
import { connectRelayPublisher } from '../src/publish.js';
import { connectRelay, type RelaySession } from '../src/relay-session.js';
import { superviseRelayPublisher } from '../src/supervised-publisher.js';
import { superviseRelay } from '../src/supervised-relay.js';
import { superviseRelaySubscriber } from '../src/supervised-subscriber.js';
import type { SupervisedStatus } from '../src/supervision.js';
import { createFakeTransport } from './helpers/relay.js';
import { fakePublisher, fakeSession, fakeSubscriber, until } from './helpers/supervision-fakes.js';

const url = 'https://relay.example.com/moq';
const fast = { initialDelayMs: 0, maxDelayMs: 0 };
const cleanup: (() => unknown)[] = [];
afterEach(async () => {
  for (const close of cleanup.splice(0)) await close();
});

/** A factory over a scripted transport whose relay answers SETUP at once, naming `framing` (or none). */
function answering(framing?: TransportFraming): RelayTransportFactory {
  return () => {
    const fake = createFakeTransport();
    fake.sendServerSetup();
    return { transport: fake.transport, ready: Promise.resolve(), ...(framing ? { framing } : {}) };
  };
}

describe('framing on a connection', () => {
  it('is what the factory named once ready, on each kind of connection', async () => {
    const subscriber = await connectRelaySubscriber({ url, createTransport: answering('native-quic') });
    cleanup.push(() => subscriber.close());
    const publisher = await connectRelayPublisher({
      url,
      namespace: ['room'],
      createTransport: answering('websocket'),
    });
    cleanup.push(() => publisher.close());
    const session = await connectRelay({ url, createTransport: answering('webtransport') });
    cleanup.push(() => session.close());

    expect([subscriber.framing, publisher.framing, session.framing]).toEqual([
      'native-quic',
      'websocket',
      'webtransport',
    ]);
  });

  it('is WebTransport for a factory that names none, as the connection’s SETUP takes it', async () => {
    const subscriber = await connectRelaySubscriber({ url, createTransport: answering() });
    cleanup.push(() => subscriber.close());
    const publisher = await connectRelayPublisher({ url, namespace: ['room'], createTransport: answering() });
    cleanup.push(() => publisher.close());

    expect([subscriber.framing, publisher.framing]).toEqual(['webtransport', 'webtransport']);
  });

  it('reads the factory’s framing once its transport is ready, not while it dials', async () => {
    // The shape of a fallback factory's result: what it says while dialing is not what it says once a dial won.
    let won = false;
    const fake = createFakeTransport();
    const subscriber = await connectRelaySubscriber({
      url,
      createTransport: () => ({
        transport: fake.transport,
        ready: Promise.resolve().then(() => {
          won = true;
          fake.sendServerSetup();
        }),
        get framing() {
          return won ? 'websocket' : 'webtransport';
        },
      }),
    });
    cleanup.push(() => subscriber.close());

    expect(subscriber.framing).toBe('websocket');
  });
});

describe('framing on a WebSocket fallback connection', () => {
  let server: WebSocketServer;
  let origin: string;

  // A relay over QMux over WebSocket on plain `ws:`, which answers SETUP and nothing else.
  beforeAll(async () => {
    server = new WebSocketServer({
      host: '127.0.0.1',
      port: 0,
      handleProtocols: (offered) => offered.values().next().value ?? false,
    });
    server.on('connection', (socket: WebSocket) => {
      const session = Session.accept(socket as unknown as Parameters<typeof Session.accept>[0], {
        protocol: socket.protocol,
      });
      session.closed.catch(() => {});
      void session.createUnidirectionalStream().then((stream) => stream.getWriter().write(encodeSetup([])));
    });
    await new Promise<void>((resolve) => server.once('listening', resolve));
    origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  });

  afterAll(async () => {
    for (const socket of server.clients) socket.terminate();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  });

  it('says WebSocket once the WebSocket dial won, where the runtime has no WebTransport', async () => {
    const fallback = withWebSocketFallback();
    let transport: FallbackTransport | undefined;
    const subscriber = await connectRelaySubscriber({
      url: 'https://relay.example.com/moq',
      // Endpoints are HTTPS; this relay listens on plain `ws:` so no certificate is involved.
      createTransport: (endpoint, protocols) => {
        const connection = fallback(endpoint.replace('https://relay.example.com', origin), protocols);
        transport = connection.transport;
        return connection;
      },
    });
    cleanup.push(() => subscriber.close());

    expect(subscriber.framing).toBe('websocket');
    expect(transport?.framing).toBe('websocket');
  });

  it('says WebSocket once the session moved there because the relay sent no SETUP over WebTransport (#544)', async () => {
    // A WebTransport whose session comes up and takes the client's SETUP, but whose relay never answers.
    class StalledWebTransport {
      get protocol() {
        return 'moqt-22';
      }
      #resolveClosed!: (info: { closeCode: number; reason: string }) => void;
      readonly ready = Promise.resolve();
      readonly closed = new Promise<{ closeCode: number; reason: string }>((resolve) => {
        this.#resolveClosed = resolve;
      });
      readonly incomingUnidirectionalStreams = new ReadableStream();
      readonly incomingBidirectionalStreams = new ReadableStream();
      close() {
        this.#resolveClosed({ closeCode: 0, reason: '' });
      }
      async createUnidirectionalStream() {
        return new WritableStream<Uint8Array>();
      }
      async createBidirectionalStream(): Promise<never> {
        throw new Error('not used');
      }
    }
    vi.stubGlobal('WebTransport', StalledWebTransport);
    try {
      let transport: FallbackTransport | undefined;
      const subscriber = await connectRelaySubscriber({
        url: 'https://relay.example.com/moq',
        connectTimeoutMs: 5_000,
        createTransport: (endpoint, protocols) => {
          transport = new FallbackTransport(endpoint.replace('https://relay.example.com', origin), protocols, {
            webSocketDelayMs: 50,
          });
          return {
            transport,
            ready: transport.ready,
            get framing() {
              return transport?.framing ?? 'webtransport';
            },
            get fallback() {
              return transport?.fallback;
            },
          };
        },
      });
      cleanup.push(() => subscriber.close());

      expect(subscriber.framing).toBe('websocket');
      expect(transport?.fallback).toMatchObject({ from: 'webtransport', to: 'websocket', reason: 'failed' });
    } finally {
      vi.unstubAllGlobals();
    }
  });
});

describe('a credentials refusal before SETUP through the WebSocket fallback (#544)', () => {
  // A WebTransport the relay refuses after reading CLIENT_SETUP: it errors the session's streams, then settles `closed`
  // with UNAUTHORIZED, as a runtime may in either order.
  class RefusingWebTransport {
    #resolveClosed!: (info: { closeCode: number; reason: string }) => void;
    #streams: WritableStreamDefaultController[] = [];
    #incoming!: ReadableStreamDefaultController<ReadableStream<Uint8Array>>;
    get protocol() {
      return 'moqt-22';
    }
    readonly ready = Promise.resolve();
    readonly closed = new Promise<{ closeCode: number; reason: string }>((resolve) => {
      this.#resolveClosed = resolve;
    });
    readonly incomingUnidirectionalStreams = new ReadableStream<ReadableStream<Uint8Array>>({
      start: (controller) => {
        this.#incoming = controller;
      },
    });
    readonly incomingBidirectionalStreams = new ReadableStream();
    close() {
      this.#resolveClosed({ closeCode: 0, reason: '' });
    }
    async createUnidirectionalStream() {
      return new WritableStream<Uint8Array>({
        start: (controller) => {
          this.#streams.push(controller);
        },
        // The relay reads the CLIENT_SETUP and refuses the token.
        write: () => {
          setTimeout(() => {
            const error = Object.assign(new Error('session closed'), { source: 'session' });
            for (const stream of this.#streams) stream.error(error);
            try {
              this.#incoming.error(error);
            } catch {}
            this.#resolveClosed({ closeCode: 0x2, reason: 'unauthorized' });
          }, 0);
        },
      });
    }
    async createBidirectionalStream(): Promise<never> {
      throw new Error('not used');
    }
  }

  const factory: RelayTransportFactory = (endpoint, protocols) => {
    const transport = new FallbackTransport(endpoint, protocols, { webSocketDelayMs: 1_000 });
    return { transport, ready: transport.ready, framing: 'webtransport' };
  };

  for (const [name, connect] of [
    ['a publisher', () => connectRelayPublisher({ url, namespace: ['room'], createTransport: factory })],
    ['a subscriber', () => connectRelaySubscriber({ url, createTransport: factory })],
  ] as const) {
    it(`reports UNAUTHORIZED to ${name}, not a transport error`, async () => {
      vi.stubGlobal('WebTransport', RefusingWebTransport);
      try {
        await expect(connect()).rejects.toMatchObject({ code: 'UNAUTHORIZED', phase: 'connecting' });
      } finally {
        vi.unstubAllGlobals();
      }
    });
  }
});

/** One supervised kind, driven through fake connections that each run on the framing given for them, in turn. */
interface Kind {
  name: string;
  /** Open the supervised connection; each attempt takes the next framing. */
  open(
    framings: TransportFraming[],
    hooks: {
      onStatus(status: SupervisedStatus): void;
      onGeneration?(): void;
    },
  ): Promise<{
    readonly framing: TransportFraming | undefined;
    readonly status: SupervisedStatus;
    /** End the connection that serves now, as a lost transport does. */
    end(): void;
    connections(): number;
    rotate(): void;
    close(): unknown;
  }>;
}

const kinds: Kind[] = [
  {
    name: 'a supervised publisher',
    async open(framings, hooks) {
      const connections: ReturnType<typeof fakePublisher>[] = [];
      const publisher = await superviseRelayPublisher(
        async (options) => {
          const fake = fakePublisher([...options.namespace], undefined, framings[connections.length]);
          connections.push(fake);
          return fake;
        },
        { url, namespace: ['room'], reconnect: fast, ...hooks },
      );
      return Object.assign(Object.create(publisher) as typeof publisher, {
        end: () => connections.at(-1)?.end(new Error('lost')),
        connections: () => connections.length,
      });
    },
  },
  {
    name: 'a supervised subscriber',
    async open(framings, { onStatus }) {
      const connections: ReturnType<typeof fakeSubscriber>[] = [];
      const subscriber = await superviseRelaySubscriber(
        async () => {
          const fake = fakeSubscriber(undefined, framings[connections.length]);
          connections.push(fake);
          return fake;
        },
        { url, reconnect: fast, onStatus },
      );
      return Object.assign(Object.create(subscriber) as typeof subscriber, {
        end: () => connections.at(-1)?.end(new Error('lost')),
        connections: () => connections.length,
      });
    },
  },
  {
    name: 'a supervised relay',
    async open(framings, hooks) {
      const connections: ReturnType<typeof fakeSession>[] = [];
      const relay = await superviseRelay(
        async () => {
          const fake = fakeSession(undefined, framings[connections.length]);
          connections.push(fake);
          return fake as unknown as RelaySession;
        },
        { url, reconnect: fast, ...hooks },
      );
      return Object.assign(Object.create(relay) as typeof relay, {
        end: () => connections.at(-1)?.end(new Error('lost')),
        connections: () => connections.length,
      });
    },
  },
];

describe.each(kinds)('framing on $name', (kind) => {
  it('holds the new connection’s framing at onStatus(live), none while reconnecting, and the replacement’s after a rotation', async () => {
    const seen: [string, TransportFraming | undefined][] = [];
    let supervised!: Awaited<ReturnType<Kind['open']>>;
    const record = (what: string) => seen.push([what, supervised?.framing]);
    supervised = await kind.open(['native-quic', 'websocket', 'webtransport'], {
      onStatus: (status) => record(status),
      // Only the publisher and the relay have generations; a subscriber's rotation has no callback.
      onGeneration: () => record('generation'),
    });
    cleanup.push(() => supervised.close());
    expect(supervised.framing).toBe('native-quic');

    supervised.end();
    await until(() => supervised.connections() === 2 && supervised.status === 'live', 'reconnect');
    expect(supervised.framing).toBe('websocket');

    supervised.rotate();
    await until(() => supervised.connections() === 3 && supervised.framing === 'webtransport', 'rotation');
    expect(supervised.status).toBe('live');

    await supervised.close();
    expect(supervised.framing).toBeUndefined();

    expect(seen.filter(([what]) => what !== 'generation')).toEqual([
      // The connect call has not returned the handle yet when the first `live` is reported.
      ['live', undefined],
      ['reconnecting', undefined],
      ['live', 'websocket'],
      ['closed', undefined],
    ]);
    // A generation is reported once its connection serves, the replacement's framing already in place. A supervised
    // subscriber has none.
    const generations = seen.filter(([what]) => what === 'generation');
    if (kind.name === 'a supervised subscriber') expect(generations).toEqual([]);
    else
      expect(generations).toEqual([
        ['generation', undefined],
        ['generation', 'websocket'],
        ['generation', 'webtransport'],
      ]);
  });
});
