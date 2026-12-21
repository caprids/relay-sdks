/**
 * `@caprid/relay-websocket` against an in-process QMux-over-WebSocket accepting end (`@moq/qmux` over `ws`), on plain
 * `ws://` so no certificate is involved. The conformance suite covers the contract rule by rule
 * (`conformance/websocket.conformance.js`); these cover the factories, the URL mapping and the fallback policy.
 */
import { type AddressInfo, connect, createServer, type Server, type Socket } from 'node:net';
import { Session, StreamError } from '@moq/qmux';
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { type WebSocket, WebSocketServer } from 'ws';
import { resetCode, resetReason, WebSocketSessionError } from '../errors.js';
import { assertFallbackOptions, FallbackTransport, toWebSocketUrl } from '../fallback.js';
import {
  createWebSocketTransport,
  type WebSocketFallbackOptions,
  type WebSocketMoqtTransport,
  withWebSocketFallback,
} from '../index.js';

interface Accepted {
  session: Session;
  socket: WebSocket;
  path: string;
  offered: string[];
}

let server: WebSocketServer;
let origin: string;
let accepted: Accepted[] = [];
let select: (offered: Set<string>) => string | false = (offered) => offered.values().next().value ?? false;

beforeAll(async () => {
  server = new WebSocketServer({ host: '127.0.0.1', port: 0, handleProtocols: (offered) => select(offered) });
  server.on('connection', (socket: WebSocket, request) => {
    const session = Session.accept(socket as unknown as Parameters<typeof Session.accept>[0], {
      protocol: socket.protocol,
    });
    session.closed.catch(() => {});
    accepted.push({
      session,
      socket,
      path: request.url ?? '',
      offered: String(request.headers['sec-websocket-protocol'] ?? '')
        .split(',')
        .map((value) => value.trim())
        .filter(Boolean),
    });
  });
  await new Promise<void>((resolve) => server.once('listening', resolve));
  origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
});

afterEach(() => {
  for (const { session } of accepted) session.close();
  accepted = [];
  select = (offered) => offered.values().next().value ?? false;
  vi.unstubAllGlobals();
});

// `server.close()` waits for every connection still open, and ends none of them. Node 24.22's WebSocket (undici 7.30)
// leaves one TCP connection open after the no-protocol dial's closing handshake, which held the close past the hook's
// timeout; ending what is left first keeps the teardown independent of how each client closes.
afterAll(async () => {
  for (const socket of server.clients) socket.terminate();
  await new Promise<void>((resolve) => server.close(() => resolve()));
});

async function nextAccepted(): Promise<Accepted> {
  await vi.waitFor(() => expect(accepted.length).toBeGreaterThan(0));
  return accepted[accepted.length - 1] as Accepted;
}

async function expectPayload(stream: ReadableStream<Uint8Array>, id: number): Promise<void> {
  const reader = stream.getReader();
  const bytes: number[] = [];
  for (;;) {
    const result = await reader.read();
    if (result.done) break;
    bytes.push(...result.value);
  }
  expect(bytes).toEqual([id, id + 1]);
}

/** Round trip on a different queue so earlier uni frames have arrived without accepting any uni streams. */
async function roundTrip(peer: Session, transport: WebSocketMoqtTransport) {
  const bidi = await peer.createBidirectionalStream();
  await bidi.writable.getWriter().write(Uint8Array.of(1));
  const { value } = await transport.incomingBidirectionalStreams.getReader().read();
  if (!value) throw new Error('missing round-trip stream');
  await value.writable.getWriter().write(Uint8Array.of(2));
  expect((await bidi.readable.getReader().read()).value).toEqual(Uint8Array.of(2));
}

describe('incoming streams without a pending read (TA-12, TA-13)', () => {
  it.each(['uni', 'bidi', 'unclean'] as const)('delivers payloads and FIN in order before ending: %s', async (kind) => {
    const { transport, ready } = createWebSocketTransport()(`${origin}/`, ['moqt-22']);
    await ready;
    const peer = await nextAccepted();
    for (let id = 1; id <= 3; id++) {
      const send =
        kind === 'bidi'
          ? (await peer.session.createBidirectionalStream()).writable
          : await peer.session.createUnidirectionalStream();
      const writer = send.getWriter();
      await writer.write(Uint8Array.of(id));
      await writer.write(Uint8Array.of(id + 1));
      await writer.close();
    }
    if (kind === 'unclean') {
      await roundTrip(peer.session, transport);
      peer.socket.terminate();
      await expect(transport.closed).rejects.toMatchObject({ source: 'session' });
    } else {
      peer.session.close({ closeCode: 4, reason: 'done' });
      await expect(transport.closed).resolves.toEqual({ closeCode: 4, reason: 'done' });
    }
    const incoming =
      kind === 'bidi'
        ? transport.incomingBidirectionalStreams.getReader()
        : transport.incomingUnidirectionalStreams.getReader();
    for (let id = 1; id <= 3; id++) {
      const { value } = await incoming.read();
      if (!value) throw new Error(`missing stream ${id}`);
      await expectPayload('readable' in value ? value.readable : value, id);
    }
    if (kind === 'unclean') await expect(incoming.read()).rejects.toMatchObject({ source: 'session' });
    else expect((await incoming.read()).done).toBe(true);
  });

  it('does not return MAX_STREAMS credit for finished uni streams until the consumer reads', async () => {
    const { transport, ready } = createWebSocketTransport()(`${origin}/`, ['moqt-22']);
    await ready;
    const { session } = await nextAccepted();
    for (let id = 0; id < 100; id++) {
      const writer = (await session.createUnidirectionalStream()).getWriter();
      await writer.write(Uint8Array.of(id, id + 1));
      await writer.close();
    }
    await roundTrip(session, transport);
    await expect(session.createUnidirectionalStream({ waitUntilAvailable: false })).rejects.toMatchObject({
      name: 'NetworkError',
    });
    const next = session.createUnidirectionalStream();
    const incoming = transport.incomingUnidirectionalStreams.getReader();
    const first = await incoming.read();
    if (first.done) throw new Error('missing first stream');
    await expectPayload(first.value, 0);
    await (await next).close();
    session.close();
    await transport.closed;
    for (let id = 1; id < 100; id++) {
      const entry = await incoming.read();
      if (entry.done) throw new Error(`missing stream ${id}`);
      await expectPayload(entry.value, id);
    }
    expect((await incoming.read()).done).toBe(false);
    expect((await incoming.read()).done).toBe(true);
  });

  it('cancelling during handoff releases both halves of an undelivered bidi stream', async () => {
    const { transport, ready } = createWebSocketTransport()(`${origin}/`, ['moqt-22']);
    await ready;
    const { session } = await nextAccepted();
    const bidi = await session.createBidirectionalStream();
    const writer = bidi.writable.getWriter();
    await writer.write(Uint8Array.of(1));
    // A later uni frame proves the bidi stream is waiting in QMux before we pull it.
    await (await session.createUnidirectionalStream()).close();
    await transport.incomingUnidirectionalStreams.getReader().read();
    const incoming = transport.incomingBidirectionalStreams.getReader();
    const pending = incoming.read();
    await incoming.cancel({ streamErrorCode: 7 });
    expect((await pending).done).toBe(true);
    await expect(writer.closed).rejects.toMatchObject({ source: 'stream', streamErrorCode: 7 });
    await expect(bidi.readable.getReader().read()).rejects.toMatchObject({ source: 'stream', streamErrorCode: 7 });
    transport.close();
  });

  it('cancelling the incoming queue stops unclaimed streams but leaves accepted streams usable', async () => {
    const { transport, ready } = createWebSocketTransport()(`${origin}/`, ['moqt-22']);
    await ready;
    const { session } = await nextAccepted();
    const first = (await session.createUnidirectionalStream()).getWriter();
    await first.write(Uint8Array.of(1));
    const incoming = transport.incomingUnidirectionalStreams.getReader();
    const accepted = await incoming.read();
    if (accepted.done) throw new Error('missing first stream');
    const second = (await session.createUnidirectionalStream()).getWriter();
    await second.write(Uint8Array.of(2));
    await roundTrip(session, transport);
    await incoming.cancel();
    await expect(second.closed).rejects.toMatchObject({ source: 'stream' });
    await first.write(Uint8Array.of(2));
    await first.close();
    await expectPayload(accepted.value, 1);
    transport.close();
  });
});

describe('toWebSocketUrl', () => {
  it('maps https to wss and http to ws, keeping the path and query exactly', () => {
    expect(toWebSocketUrl('https://relay.example.com/moq?jwt=a.b.c&x=%2F')).toBe(
      'wss://relay.example.com/moq?jwt=a.b.c&x=%2F',
    );
    expect(toWebSocketUrl('http://127.0.0.1:4443/?')).toBe('ws://127.0.0.1:4443/?');
    expect(toWebSocketUrl('wss://relay.example.com/')).toBe('wss://relay.example.com/');
  });

  it('refuses any other scheme', () => {
    expect(() => toWebSocketUrl('moqt://relay.example.com/')).toThrow(TypeError);
  });
});

describe('resetCode (TA-17)', () => {
  it("takes the reason's integer streamErrorCode from 0 to 2^32-1, and 0 for anything else", () => {
    expect(resetCode({ streamErrorCode: 7 })).toBe(7);
    expect(resetCode({ streamErrorCode: 0xffff_ffff })).toBe(0xffff_ffff);
    for (const code of [-1, 1.5, 0x1_0000_0000, Number.NaN, '7', null]) {
      expect(resetCode({ streamErrorCode: code })).toBe(0);
    }
    expect(resetCode(undefined)).toBe(0);
    expect(resetCode('reset')).toBe(0);
    // @moq/qmux would wrap -1 to 2^32-1; the reason it is handed carries the checked code.
    expect(resetReason({ streamErrorCode: -1 })).toEqual({ streamErrorCode: 0 });
  });
});

describe('createWebSocketTransport', () => {
  it('offers each protocol on qmux-01, dials the URL as given and declares its framing', async () => {
    const { transport, ready, framing } = createWebSocketTransport()(`${origin}/moq?jwt=token`, ['moqt-22', 'moqt-20']);
    expect(framing).toBe('websocket');
    expect(transport.protocol).toBe('');
    await ready;
    expect(transport.protocol).toBe('moqt-22');
    const peer = await nextAccepted();
    expect(peer.path).toBe('/moq?jwt=token');
    expect(peer.offered).toEqual(['qmux-01.moqt-22', 'qmux-01.moqt-20']);
    transport.close({ closeCode: 4, reason: 'done' });
    await expect(transport.closed).resolves.toEqual({ closeCode: 4, reason: 'done' });
    await expect(peer.session.closed).resolves.toEqual({ closeCode: 4, reason: 'done' });
  });

  it('carries streams both ways and reports a peer reset as a stream error with its code', async () => {
    const { transport, ready } = createWebSocketTransport()(`${origin}/`, ['moqt-22']);
    await ready;
    const peer = await nextAccepted();

    const writer = (await transport.createUnidirectionalStream()).getWriter();
    await writer.write(Uint8Array.of(1, 2, 3));
    await writer.close();
    const incoming = (await peer.session.incomingUnidirectionalStreams.getReader().read()).value;
    const read = await incoming?.getReader().read();
    expect([...(read?.value ?? [])]).toEqual([1, 2, 3]);

    const sent = (await peer.session.createUnidirectionalStream()).getWriter();
    await sent.write(Uint8Array.of(9));
    const reader = (await transport.incomingUnidirectionalStreams.getReader().read()).value?.getReader();
    expect([...((await reader?.read())?.value ?? [])]).toEqual([9]);
    await sent.abort(new StreamError(11));
    await expect(reader?.read()).rejects.toMatchObject({ source: 'stream', streamErrorCode: 11 });
    transport.close();
  });

  it('closes with a reason too long for one QMux record, cut short', async () => {
    const { transport, ready } = createWebSocketTransport()(`${origin}/`, ['moqt-22']);
    await ready;
    const peer = await nextAccepted();
    transport.close({ closeCode: 3, reason: 'é'.repeat(20_000) });
    const closed = (await transport.closed) as { closeCode: number; reason: string };
    expect(closed.closeCode).toBe(3);
    expect(new TextEncoder().encode(closed.reason).byteLength).toBeLessThanOrEqual(1024);
    expect(closed.reason).toBe('é'.repeat(512));
    await expect(peer.session.closed).resolves.toEqual(closed);
  });

  it('errors a receive stream holding an unread chunk as soon as the session ends', async () => {
    const { transport, ready } = createWebSocketTransport()(`${origin}/`, ['moqt-22']);
    await ready;
    const peer = await nextAccepted();
    const sent = (await peer.session.createUnidirectionalStream()).getWriter();
    await sent.write(Uint8Array.of(1));
    const reader = (await transport.incomingUnidirectionalStreams.getReader().read()).value?.getReader();
    // Let the adapter's read-ahead take the chunk, then end the session without reading it.
    await new Promise((resolve) => setTimeout(resolve, 50));
    peer.session.close({ closeCode: 8, reason: 'gone' });
    await expect(reader?.closed).rejects.toMatchObject({ source: 'session', closeCode: 8, reason: 'gone' });
  });

  it('fails ready with a session error when the peer selects no protocol', async () => {
    select = () => false;
    const { transport, ready } = createWebSocketTransport()(`${origin}/`, ['moqt-22']);
    await expect(ready).rejects.toBeInstanceOf(WebSocketSessionError);
    await expect(transport.closed).rejects.toMatchObject({ source: 'session' });
  });

  it('fails ready with a session error when nothing listens', async () => {
    const { transport, ready } = createWebSocketTransport()('http://127.0.0.1:1/', ['moqt-22']);
    await expect(ready).rejects.toMatchObject({ source: 'session' });
    await expect(transport.closed).rejects.toMatchObject({ source: 'session' });
  });
});

/**
 * A runtime WebTransport whose handshake fails, hangs, succeeds, or completes when the test calls `complete`. Once ready
 * it takes send streams, keeping what is written to them in `sent`, and the test plays the relay with `setup()` (its
 * first stream, the relay's SETUP) and `peerClose()`.
 */
/** `refuse`: the constructor throws, as a runtime that refuses the dial does. */
type Handshake = 'fail' | 'hang' | 'succeed' | 'manual' | 'refuse';

/** A WebTransport stand-in; given a list, each dial takes the next handshake in it, the last one from then on. */
function fakeWebTransport(handshakes: Handshake | readonly Handshake[]) {
  const dialled: string[] = [];
  const control = {
    dialled,
    closed: 0,
    /** What the session wrote on each send stream it opened, in order. */
    sent: [] as number[][],
    /** Set to hold every write on a send stream, as flow control does; aborts are counted in `aborted`. */
    blockWrites: false,
    aborted: 0,
    /** Set to hold a send stream's close (its FIN) until the test calls it. */
    finishClose: undefined as (() => void) | undefined,
    holdCloses: false,
    complete: () => {},
    fail: () => {},
    /** The relay opens its first stream, as its SETUP does. */
    setup: () => {},
    /** The relay closes the session. */
    peerClose: (_info: { closeCode: number; reason: string }) => {},
  };
  class FakeWebTransport {
    // On the prototype, as in a runtime whose WebTransport negotiates protocols.
    get protocol() {
      return this.#ready ? 'moqt-22' : '';
    }
    readonly ready: Promise<void>;
    readonly closed: Promise<{ closeCode: number; reason: string }>;
    readonly incomingUnidirectionalStreams: ReadableStream<ReadableStream<Uint8Array>>;
    readonly incomingBidirectionalStreams = new ReadableStream();
    #ready = false;
    #ended = false;
    #reject!: (error: unknown) => void;
    #resolveClosed!: (info: { closeCode: number; reason: string }) => void;
    #incoming!: ReadableStreamDefaultController<ReadableStream<Uint8Array>>;
    constructor(url: string) {
      dialled.push(url);
      const handshake =
        typeof handshakes === 'string'
          ? handshakes
          : (handshakes[Math.min(dialled.length, handshakes.length) - 1] as Handshake);
      if (handshake === 'refuse') throw new Error('refused by policy');
      this.incomingUnidirectionalStreams = new ReadableStream({
        start: (controller) => {
          this.#incoming = controller;
        },
      });
      this.ready = new Promise<void>((resolve, reject) => {
        this.#reject = reject;
        const succeed = () => {
          this.#ready = true;
          resolve();
        };
        if (handshake === 'succeed') succeed();
        if (handshake === 'manual') control.complete = succeed;
        if (handshake === 'manual') control.fail = () => reject(new Error('Opening handshake failed.'));
        if (handshake === 'fail') reject(new Error('Opening handshake failed.'));
      });
      this.ready.catch(() => {});
      this.closed = new Promise((resolve) => {
        this.#resolveClosed = resolve;
      });
      control.setup = () =>
        this.#incoming.enqueue(
          new ReadableStream({
            start: (controller) => controller.enqueue(Uint8Array.of(0x2f, 0)),
          }),
        );
      control.peerClose = (info) => this.#end(info);
    }
    #end(info: { closeCode: number; reason: string }) {
      if (this.#ended) return;
      this.#ended = true;
      this.#reject(new Error('closed'));
      this.#resolveClosed(info);
      try {
        this.#incoming.close();
      } catch {}
    }
    close(info: { closeCode?: number; reason?: string } = {}) {
      control.closed += 1;
      this.#end({ closeCode: info.closeCode ?? 0, reason: info.reason ?? '' });
    }
    createUnidirectionalStream() {
      if (!this.#ready || this.#ended) return Promise.reject(new Error('not ready'));
      const chunks: number[] = [];
      control.sent.push(chunks);
      // Opened a task later, as a runtime's stream is once the peer has granted it.
      return new Promise<void>((resolve) => setTimeout(resolve, 0)).then(
        () =>
          new WritableStream<Uint8Array>({
            write: (chunk) => {
              if (control.blockWrites) return new Promise<void>(() => {});
              chunks.push(...chunk);
              return undefined;
            },
            close: () => {
              if (!control.holdCloses) return undefined;
              return new Promise<void>((resolve) => {
                control.finishClose = resolve;
              });
            },
            // As a runtime's stream does, it resets at once on abort, not after a write in flight.
            start: (controller) => {
              controller.signal.addEventListener('abort', () => {
                control.aborted += 1;
              });
            },
          }),
      );
    }
    createBidirectionalStream() {
      return Promise.reject(new Error('not used'));
    }
    async getStats() {
      return { smoothedRtt: 12.5, minRtt: 9 };
    }
  }
  vi.stubGlobal('WebTransport', FakeWebTransport);
  return control;
}

/** Read everything a peer's next incoming send stream carries until it has `length` bytes. */
async function readBytes(session: Session, length: number): Promise<number[]> {
  const stream = (await session.incomingUnidirectionalStreams.getReader().read()).value;
  const reader = (stream as ReadableStream<Uint8Array>).getReader();
  const bytes: number[] = [];
  while (bytes.length < length) {
    const { done, value } = await reader.read();
    if (done) break;
    bytes.push(...value);
  }
  reader.releaseLock();
  return bytes;
}

/** A TCP server that accepts and never answers, so a WebSocket dial to it stays in progress until closed. */
async function silentServer(): Promise<{ origin: string; sockets: Socket[]; ended: number; server: Server }> {
  const silent = { origin: '', sockets: [] as Socket[], ended: 0, server: createServer() };
  silent.server.on('connection', (socket) => {
    silent.sockets.push(socket);
    socket.on('error', () => {});
    socket.on('close', () => {
      silent.ended += 1;
    });
    socket.resume();
  });
  await new Promise<void>((resolve) => silent.server.listen(0, '127.0.0.1', resolve));
  silent.origin = `http://127.0.0.1:${(silent.server.address() as AddressInfo).port}`;
  return silent;
}

/**
 * A TCP server that holds each connection until `release()`, then joins it to the WebSocket server at `target`: a
 * WebSocket dial to it is in progress until then, and ready soon after.
 */
async function heldServer(
  target: string,
): Promise<{ origin: string; server: Server; sockets: Socket[]; release(): void }> {
  const held = {
    origin: '',
    server: createServer(),
    sockets: [] as Socket[],
    release() {
      const { port } = new URL(target);
      for (const socket of held.sockets) {
        const upstream = connect(Number(port), '127.0.0.1');
        upstream.on('error', () => socket.destroy());
        socket.pipe(upstream);
        upstream.pipe(socket);
        socket.resume();
      }
    },
  };
  held.server.on('connection', (socket) => {
    socket.on('error', () => {});
    socket.pause();
    held.sockets.push(socket);
  });
  await new Promise<void>((resolve) => held.server.listen(0, '127.0.0.1', resolve));
  held.origin = `http://127.0.0.1:${(held.server.address() as AddressInfo).port}`;
  return held;
}

async function stop({ server, sockets }: { server: Server; sockets: Socket[] }): Promise<void> {
  for (const socket of sockets) socket.destroy();
  await new Promise<void>((resolve) => server.close(() => resolve()));
}

describe('withWebSocketFallback', () => {
  it('falls back to WebSocket when the runtime refuses to construct the WebTransport', async () => {
    class RefusingWebTransport {
      get protocol() {
        return '';
      }
      constructor() {
        throw new Error('refused by policy');
      }
    }
    vi.stubGlobal('WebTransport', RefusingWebTransport);
    const onFallback = vi.fn();
    const connection = withWebSocketFallback({ onFallback })(`${origin}/`, ['moqt-22']);
    await connection.ready;
    expect(connection.framing).toBe('websocket');
    expect(onFallback).toHaveBeenCalledOnce();
    expect(onFallback.mock.calls[0]?.[0]).toBe(connection.fallback);
    expect(connection.fallback).toMatchObject({ from: 'webtransport', to: 'websocket', reason: 'unavailable' });
    expect(String(connection.fallback?.error)).toMatch(/refused by policy/);
    connection.transport.close();
  });

  it('takes a cancel of an incoming readable before the dial is won, and the session still works', async () => {
    fakeWebTransport('fail');
    const connection = withWebSocketFallback()(`${origin}/`, ['moqt-22']);
    await connection.transport.incomingUnidirectionalStreams.cancel('not reading');
    await connection.ready;
    const peer = await nextAccepted();
    // The peer's streams go to a cancelled queue; the dialer's own still flow.
    const sent = (await peer.session.createUnidirectionalStream()).getWriter();
    await sent.write(Uint8Array.of(1));
    const writer = (await connection.transport.createUnidirectionalStream()).getWriter();
    await writer.write(Uint8Array.of(2));
    await writer.close();
    const incoming = (await peer.session.incomingUnidirectionalStreams.getReader().read()).value;
    expect([...((await incoming?.getReader().read())?.value ?? [])]).toEqual([2]);
    connection.transport.close();
  });

  it("hands a stream's send order to QMux's scheduler through the fallback (TA-28)", async () => {
    fakeWebTransport('fail');
    const create = vi.spyOn(Session.prototype, 'createUnidirectionalStream');
    const connection = withWebSocketFallback()(`${origin}/`, ['moqt-22']);
    await connection.ready;
    const opened = await connection.transport.createUnidirectionalStream({ sendOrder: -17 });
    expect(create).toHaveBeenLastCalledWith({ sendOrder: -17 });
    await opened.getWriter().close();
    create.mockRestore();
    connection.transport.close();
  });

  it('keeps a WebTransport session that comes up, and never dials WebSocket', async () => {
    const webTransport = fakeWebTransport('succeed');
    const { dialled } = webTransport;
    const onFallback = vi.fn();
    const connection = withWebSocketFallback({ onFallback })(`${origin}/moq`, ['moqt-22']);
    expect(connection.transport.framing).toBeUndefined();
    await connection.ready;
    webTransport.setup();
    // The relay's SETUP stream is the first the session reads.
    const first = (await connection.transport.incomingUnidirectionalStreams.getReader().read()).value;
    expect([...((await first?.getReader().read())?.value ?? [])]).toEqual([0x2f, 0]);
    expect(connection.framing).toBe('webtransport');
    expect(connection.transport.framing).toBe('webtransport');
    expect(connection.transport.protocol).toBe('moqt-22');
    expect(dialled).toEqual([`${origin}/moq`]);
    expect(onFallback).not.toHaveBeenCalled();
    expect(accepted).toEqual([]);
    // No fallback to report, and the stats are the WebTransport session's own.
    expect(connection.fallback).toBeUndefined();
    await expect(connection.transport.getStats?.()).resolves.toEqual({ smoothedRtt: 12.5, minRtt: 9 });
    connection.transport.close({ closeCode: 1, reason: 'bye' });
    await expect(connection.transport.closed).resolves.toEqual({ closeCode: 1, reason: 'bye' });
  });

  it('falls back to WebSocket when the WebTransport handshake fails', async () => {
    fakeWebTransport('fail');
    const onFallback = vi.fn();
    const connection = withWebSocketFallback({ onFallback })(`${origin}/moq?jwt=t`, ['moqt-22']);
    // While dialing, the connection says WebTransport and the transport says nothing yet.
    expect(connection.framing).toBe('webtransport');
    expect(connection.transport.framing).toBeUndefined();
    await connection.ready;
    expect(connection.framing).toBe('websocket');
    expect(connection.transport.framing).toBe('websocket');
    expect(connection.transport.protocol).toBe('moqt-22');
    expect(onFallback).toHaveBeenCalledOnce();
    expect(onFallback.mock.calls[0]?.[0]).toBe(connection.fallback);
    expect(connection.fallback).toMatchObject({ from: 'webtransport', to: 'websocket', reason: 'failed' });
    expect(String(connection.fallback?.error)).toMatch(/Opening handshake failed/);
    // WebSocket keeps no stats, so the transport offers no getStats() to read.
    expect(connection.transport.getStats).toBeUndefined();
    expect((await nextAccepted()).path).toBe('/moq?jwt=t');

    // The winner's incoming streams come through the fallback transport.
    const peer = await nextAccepted();
    const sent = (await peer.session.createUnidirectionalStream()).getWriter();
    await sent.write(Uint8Array.of(5));
    const reader = (await connection.transport.incomingUnidirectionalStreams.getReader().read()).value?.getReader();
    expect([...((await reader?.read())?.value ?? [])]).toEqual([5]);
    connection.transport.close();
    await expect(connection.transport.closed).resolves.toEqual({ closeCode: 0, reason: '' });
  });

  it('dials WebSocket once WebTransport has had its head start, and closes WebTransport when WebSocket wins', async () => {
    const webTransport = fakeWebTransport('hang');
    const onFallback = vi.fn();
    const started = performance.now();
    const connection = withWebSocketFallback({ webSocketDelayMs: 200, onFallback })(`${origin}/`, ['moqt-22']);
    await connection.ready;
    expect(performance.now() - started).toBeGreaterThanOrEqual(190);
    expect(connection.framing).toBe('websocket');
    expect(webTransport.closed).toBe(1);
    expect(onFallback).toHaveBeenCalledOnce();
    expect(onFallback.mock.calls[0]?.[0]).toBe(connection.fallback);
    // The losing WebTransport dial, closed, fails its handshake: the report stays `slow`.
    expect(connection.fallback).toEqual({ from: 'webtransport', to: 'websocket', reason: 'slow' });
    // The WebTransport dial that lost has getStats(), but the session runs on WebSocket.
    expect(connection.transport.getStats).toBeUndefined();
    connection.transport.close();
  });

  it('reports unavailable to onFallback where the runtime has no WebTransport', async () => {
    vi.stubGlobal('WebTransport', undefined);
    const onFallback = vi.fn();
    const connection = withWebSocketFallback({ onFallback })(`${origin}/`, ['moqt-22']);
    await connection.ready;
    expect(onFallback).toHaveBeenCalledOnce();
    expect(onFallback.mock.calls[0]?.[0]).toBe(connection.fallback);
    expect(connection.fallback).toEqual({ from: 'webtransport', to: 'websocket', reason: 'unavailable' });
    connection.transport.close();
  });

  it('reports failed, not slow, when a slow WebTransport handshake fails before the WebSocket is ready', async () => {
    const webTransport = fakeWebTransport('manual');
    const onFallback = vi.fn();
    const connection = withWebSocketFallback({ webSocketDelayMs: 0, onFallback })(`${origin}/`, ['moqt-22']);
    // A timer set after the fallback's own runs straight after it: the WebSocket dial has started, as `slow`, and
    // cannot be ready yet when the handshake fails.
    const whenDialled = await new Promise((resolve) =>
      setTimeout(() => {
        resolve(connection.fallback);
        webTransport.fail();
      }, 0),
    );
    expect(whenDialled).toEqual({ from: 'webtransport', to: 'websocket', reason: 'slow' });
    await connection.ready;
    expect(connection.framing).toBe('websocket');
    expect(onFallback).toHaveBeenCalledOnce();
    expect(onFallback.mock.calls[0]?.[0]).toBe(connection.fallback);
    expect(connection.fallback).toMatchObject({ from: 'webtransport', to: 'websocket', reason: 'failed' });
    expect(String(connection.fallback?.error)).toMatch(/Opening handshake failed/);
    connection.transport.close();
  });

  it('treats a close() from onFallback as a close of the winner, after ready', async () => {
    fakeWebTransport('fail');
    let transport: { close(info?: { closeCode?: number; reason?: string }): void } | undefined;
    const connection = withWebSocketFallback({
      onFallback: () => transport?.close({ closeCode: 7, reason: 'not on WebSocket' }),
    })(`${origin}/`, ['moqt-22']);
    transport = connection.transport;
    await connection.ready;
    expect(connection.framing).toBe('websocket');
    await expect(connection.transport.closed).resolves.toEqual({ closeCode: 7, reason: 'not on WebSocket' });
  });

  it('gives WebTransport a 250 ms head start by default', async () => {
    fakeWebTransport('hang');
    const started = performance.now();
    const connection = withWebSocketFallback()(`${origin}/`, ['moqt-22']);
    await connection.ready;
    const elapsed = performance.now() - started;
    expect(elapsed).toBeGreaterThanOrEqual(240);
    expect(elapsed).toBeLessThan(2_000);
    expect(connection.framing).toBe('websocket');
    connection.transport.close();
  });

  it('keeps a WebTransport session ready during the race and closes the WebSocket dial', async () => {
    const silent = await silentServer();
    try {
      const webTransport = fakeWebTransport('manual');
      const onFallback = vi.fn();
      const connection = withWebSocketFallback({ webSocketDelayMs: 0, onFallback })(`${silent.origin}/`, ['moqt-22']);
      await vi.waitFor(() => expect(silent.sockets.length).toBe(1));
      webTransport.complete();
      await connection.ready;
      expect(connection.framing).toBe('webtransport');
      expect(connection.transport.protocol).toBe('moqt-22');
      // The WebSocket dial is kept until the relay's SETUP arrives over WebTransport.
      expect(silent.ended).toBe(0);
      webTransport.setup();
      expect(onFallback).not.toHaveBeenCalled();
      await vi.waitFor(() => expect(silent.ended).toBe(silent.sockets.length));
      connection.transport.close();
    } finally {
      await stop(silent);
    }
  });

  it('waits for WebTransport when the WebSocket dial fails first', async () => {
    const webTransport = fakeWebTransport('manual');
    const connection = withWebSocketFallback({ webSocketDelayMs: 0 })('http://127.0.0.1:1/', ['moqt-22']);
    await new Promise((resolve) => setTimeout(resolve, 100));
    webTransport.complete();
    await connection.ready;
    expect(connection.framing).toBe('webtransport');
    connection.transport.close();
  });

  it("fails with the WebSocket dial's failure once both dials have failed", async () => {
    fakeWebTransport('fail');
    const onFallback = vi.fn();
    const connection = withWebSocketFallback({ onFallback })('http://127.0.0.1:1/', ['moqt-22']);
    await expect(connection.ready).rejects.toMatchObject({ source: 'session' });
    expect(onFallback).not.toHaveBeenCalled();
    // The WebSocket dial started, and why, though it failed too.
    expect(connection.fallback).toMatchObject({ from: 'webtransport', to: 'websocket', reason: 'failed' });
  });

  it('cancels both dials when closed during the race', async () => {
    const silent = await silentServer();
    try {
      const webTransport = fakeWebTransport('hang');
      const onFallback = vi.fn();
      const connection = withWebSocketFallback({ webSocketDelayMs: 0, onFallback })(`${silent.origin}/`, ['moqt-22']);
      await vi.waitFor(() => expect(silent.sockets.length).toBe(1));
      connection.transport.close();
      await expect(connection.ready).rejects.toMatchObject({ source: 'session' });
      expect(webTransport.closed).toBe(1);
      await vi.waitFor(() => expect(silent.ended).toBe(silent.sockets.length));
      expect(onFallback).not.toHaveBeenCalled();
    } finally {
      await stop(silent);
    }
  });

  it('cancels a dial closed during the WebTransport handshake without dialing WebSocket', async () => {
    fakeWebTransport('hang');
    const onFallback = vi.fn();
    const connection = withWebSocketFallback({ onFallback })(`${origin}/`, ['moqt-22']);
    connection.transport.close();
    await expect(connection.ready).rejects.toMatchObject({ source: 'session' });
    await expect(connection.transport.closed).rejects.toMatchObject({ source: 'session' });
    expect(onFallback).not.toHaveBeenCalled();
    expect(accepted).toEqual([]);
  });

  it('ends its incoming readables with a failed dial', async () => {
    vi.stubGlobal('WebTransport', undefined);
    const connection = withWebSocketFallback()('http://127.0.0.1:1/', ['moqt-22']);
    expect(connection.fallback).toEqual({ from: 'webtransport', to: 'websocket', reason: 'unavailable' });
    await expect(connection.ready).rejects.toMatchObject({ source: 'session' });
    await expect(connection.transport.incomingUnidirectionalStreams.getReader().read()).rejects.toMatchObject({
      source: 'session',
    });
  });

  it('checks the WebSocket delay when the factory is made', () => {
    expect(assertFallbackOptions({})).toBe(250);
    expect(assertFallbackOptions({ webSocketDelayMs: 0 })).toBe(0);
    expect(() => withWebSocketFallback({ webSocketDelayMs: -1 })).toThrow(RangeError);
    expect(() => withWebSocketFallback({ webSocketDelayMs: 2_147_483_648 })).toThrow(RangeError);
    expect(() => withWebSocketFallback({ webSocketDelayMs: '250' as unknown as number })).toThrow(TypeError);
    expect(() => withWebSocketFallback({ handshakeTimeoutMs: 4000 } as WebSocketFallbackOptions)).toThrow(
      /replaced by webSocketDelayMs/,
    );
  });
});

describe('withWebSocketFallback when the relay sends no SETUP over WebTransport (#544)', () => {
  it('moves the session to WebSocket, replaying what it wrote, when the SETUP has not come by the end of the head start', async () => {
    const webTransport = fakeWebTransport('succeed');
    const onFallback = vi.fn();
    const transport = new FallbackTransport(`${origin}/moq`, ['moqt-22'], { onFallback, webSocketDelayMs: 100 });
    await transport.ready;
    expect(transport.framing).toBe('webtransport');
    // The session's CLIENT_SETUP goes out on WebTransport, which never answers.
    const writer = (await transport.createUnidirectionalStream()).getWriter();
    await writer.write(Uint8Array.of(0x2f, 1, 2));
    // The WebSocket is not dialed while the head start lasts.
    expect(accepted).toEqual([]);
    await vi.waitFor(() => expect(webTransport.sent).toEqual([[0x2f, 1, 2]]));

    const peer = await nextAccepted();
    expect(peer.path).toBe('/moq');
    // The relay on WebSocket reads the CLIENT_SETUP, and what the session writes next follows it on the same stream.
    const read = readBytes(peer.session, 4);
    await writer.write(Uint8Array.of(3));
    expect(await read).toEqual([0x2f, 1, 2, 3]);
    await vi.waitFor(() => expect(transport.framing).toBe('websocket'));
    expect(webTransport.closed).toBe(1);
    expect(transport.getStats).toBeUndefined();
    expect(onFallback).toHaveBeenCalledOnce();
    expect(onFallback.mock.calls[0]?.[0]).toBe(transport.fallback);
    expect(transport.fallback).toMatchObject({ from: 'webtransport', to: 'websocket', reason: 'failed' });
    expect(String(transport.fallback?.error)).toMatch(/no SETUP .* within 100 ms/);

    // The relay's streams reach the session from WebSocket.
    const sent = (await peer.session.createUnidirectionalStream()).getWriter();
    await sent.write(Uint8Array.of(9));
    const incoming = (await transport.incomingUnidirectionalStreams.getReader().read()).value?.getReader();
    expect([...((await incoming?.read())?.value ?? [])]).toEqual([9]);
    transport.close({ closeCode: 2, reason: 'done' });
    await expect(transport.closed).resolves.toEqual({ closeCode: 2, reason: 'done' });
  });

  it('keeps a WebTransport session whose SETUP arrives within the head start, without dialing WebSocket', async () => {
    const webTransport = fakeWebTransport('succeed');
    const transport = new FallbackTransport(`${origin}/`, ['moqt-22'], { webSocketDelayMs: 100 });
    await transport.ready;
    const writer = (await transport.createUnidirectionalStream()).getWriter();
    await writer.write(Uint8Array.of(0x2f));
    webTransport.setup();
    const first = (await transport.incomingUnidirectionalStreams.getReader().read()).value;
    expect([...((await first?.getReader().read())?.value ?? [])]).toEqual([0x2f, 0]);
    await new Promise((resolve) => setTimeout(resolve, 200));
    expect(accepted).toEqual([]);
    expect(transport.framing).toBe('webtransport');
    expect(transport.fallback).toBeUndefined();
    await writer.write(Uint8Array.of(4));
    await vi.waitFor(() => expect(webTransport.sent).toEqual([[0x2f, 4]]));
    transport.close();
  });

  it('moves to a WebSocket dial already under way when it is ready before the WebTransport SETUP', async () => {
    const webTransport = fakeWebTransport('manual');
    const transport = new FallbackTransport(`${origin}/`, ['moqt-22'], { webSocketDelayMs: 0 });
    // The WebSocket dial starts as `slow`, and WebTransport is ready before it.
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(transport.fallback).toEqual({ from: 'webtransport', to: 'websocket', reason: 'slow' });
    webTransport.complete();
    await transport.ready;
    const writer = (await transport.createUnidirectionalStream()).getWriter();
    await writer.write(Uint8Array.of(0x2f, 7));
    // The WebSocket is ready while WebTransport still waits for its SETUP, and takes the session at once.
    const peer = await nextAccepted();
    expect(await readBytes(peer.session, 2)).toEqual([0x2f, 7]);
    await vi.waitFor(() => expect(transport.framing).toBe('websocket'));
    expect(accepted).toHaveLength(1);
    expect(webTransport.closed).toBe(1);
    expect(transport.fallback).toMatchObject({ reason: 'failed' });
    expect(String(transport.fallback?.error)).toMatch(/no SETUP .* before the WebSocket was ready/);
    transport.close();
  });

  it('does not retry over WebSocket when the relay closes WebTransport before its SETUP', async () => {
    const webTransport = fakeWebTransport('succeed');
    const transport = new FallbackTransport(`${origin}/`, ['moqt-22'], { webSocketDelayMs: 100 });
    await transport.ready;
    webTransport.peerClose({ closeCode: 0x2, reason: 'unauthorized' });
    await expect(transport.closed).resolves.toEqual({ closeCode: 0x2, reason: 'unauthorized' });
    await new Promise((resolve) => setTimeout(resolve, 200));
    expect(accepted).toEqual([]);
    expect(transport.framing).toBe('webtransport');
  });

  it('stays on WebTransport when the relay closes it before its SETUP while the WebSocket dial is under way', async () => {
    const silent = await silentServer();
    try {
      const webTransport = fakeWebTransport('succeed');
      const transport = new FallbackTransport(`${silent.origin}/`, ['moqt-22'], { webSocketDelayMs: 0 });
      await transport.ready;
      // The head start is over and the WebSocket dial has reached the relay, which has not answered it.
      await vi.waitFor(() => expect(silent.sockets.length).toBeGreaterThan(0));
      expect(silent.ended).toBe(0);
      webTransport.peerClose({ closeCode: 0x2, reason: 'unauthorized' });
      await expect(transport.closed).resolves.toEqual({ closeCode: 0x2, reason: 'unauthorized' });
      expect(transport.framing).toBe('webtransport');
      // The refusal is WebTransport's to report: the WebSocket dial is dropped, not waited for.
      await vi.waitFor(() => expect(silent.ended).toBe(silent.sockets.length));
    } finally {
      await stop(silent);
    }
  });

  it('stays on WebTransport when the WebSocket dial fails, and reports why', async () => {
    fakeWebTransport('succeed');
    const transport = new FallbackTransport('http://127.0.0.1:1/', ['moqt-22'], { webSocketDelayMs: 50 });
    await transport.ready;
    await vi.waitFor(() => expect(transport.fallback?.toError).toBeDefined());
    // WebTransport still carries the session: its SETUP was late, and it did not fail.
    expect(transport.fallback).toMatchObject({ reason: 'slow' });
    expect(String(transport.fallback?.error)).toMatch(/no SETUP/);
    expect(transport.framing).toBe('webtransport');
    transport.close();
  });

  it('reports the WebSocket dial failure while the WebTransport handshake still hangs', async () => {
    fakeWebTransport('hang');
    const connection = withWebSocketFallback({ webSocketDelayMs: 0 })('http://127.0.0.1:1/', ['moqt-22']);
    await vi.waitFor(() => expect(connection.fallback?.toError).toMatchObject({ source: 'session' }));
    expect(connection.fallback).toMatchObject({ from: 'webtransport', to: 'websocket', reason: 'slow' });
    connection.transport.close();
    await expect(connection.ready).rejects.toBeDefined();
  });

  it('sends what was written while held, even when the caller reuses its buffer', async () => {
    const webTransport = fakeWebTransport('succeed');
    const transport = new FallbackTransport(`${origin}/`, ['moqt-22'], { webSocketDelayMs: 60_000 });
    await transport.ready;
    const writer = (await transport.createUnidirectionalStream()).getWriter();
    const buffer = Uint8Array.of(1, 2, 3);
    await writer.write(buffer);
    buffer.fill(9);
    // A Node Buffer, whose slice() is a view, not a copy.
    const nodeBuffer = Buffer.from([4, 5]);
    await writer.write(nodeBuffer);
    nodeBuffer.fill(9);
    await vi.waitFor(() => expect(webTransport.sent).toEqual([[1, 2, 3, 4, 5]]));
    transport.close();
  });

  it('aborts a send stream at once while a write to it is blocked (TA-16)', async () => {
    const webTransport = fakeWebTransport('succeed');
    const transport = new FallbackTransport(`${origin}/`, ['moqt-22'], { webSocketDelayMs: 60_000 });
    await transport.ready;
    const writer = (await transport.createUnidirectionalStream()).getWriter();
    webTransport.setup();
    await vi.waitFor(() => expect(transport.fallback).toBeUndefined());
    await new Promise((resolve) => setTimeout(resolve, 0));
    webTransport.blockWrites = true;
    const blocked = writer.write(Uint8Array.of(1));
    blocked.catch(() => {});
    await writer.abort(new Error('stop'));
    await expect(blocked).rejects.toThrow('stop');
    expect(webTransport.aborted).toBe(1);
    transport.close();
  });

  it('resolves the close of a stream opened before SETUP only once the stream that carries it has closed (TA-15)', async () => {
    const webTransport = fakeWebTransport('succeed');
    const transport = new FallbackTransport(`${origin}/`, ['moqt-22'], { webSocketDelayMs: 60_000 });
    await transport.ready;
    const writer = (await transport.createUnidirectionalStream()).getWriter();
    await writer.write(Uint8Array.of(1));
    webTransport.holdCloses = true;
    let closed = false;
    const closing = writer.close().then(() => {
      closed = true;
    });
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(closed).toBe(false);
    webTransport.setup();
    // Decided, and the close reached the stream, whose FIN has not gone out yet.
    await vi.waitFor(() => expect(webTransport.finishClose).toBeDefined());
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(closed).toBe(false);
    webTransport.finishClose?.();
    await closing;
    expect(webTransport.sent).toEqual([[1]]);
    transport.close();
  });

  it('reports slow, not failed, when a late SETUP keeps WebTransport while the WebSocket still connects', async () => {
    const silent = await silentServer();
    try {
      const webTransport = fakeWebTransport('succeed');
      const onFallback = vi.fn();
      const transport = new FallbackTransport(`${silent.origin}/`, ['moqt-22'], { onFallback, webSocketDelayMs: 50 });
      await transport.ready;
      // The head start ends: the WebSocket dial starts, and cannot be ready.
      await vi.waitFor(() => expect(silent.sockets.length).toBe(1));
      expect(transport.fallback).toMatchObject({ from: 'webtransport', to: 'websocket', reason: 'slow' });
      expect(String(transport.fallback?.error)).toMatch(/no SETUP .* within 50 ms/);
      webTransport.setup();
      await vi.waitFor(() => expect(silent.ended).toBe(silent.sockets.length));
      expect(transport.framing).toBe('webtransport');
      expect(transport.fallback).toMatchObject({ reason: 'slow' });
      expect(onFallback).not.toHaveBeenCalled();
      transport.close();
    } finally {
      await stop(silent);
    }
  });
});

describe('withWebSocketFallback when WebTransport fails while the WebSocket dial hangs', () => {
  /** A silent server's next accepted connection: the WebSocket dial is in progress, and will stay so. */
  const accepting = (silent: { server: Server }) =>
    new Promise<void>((resolve) => silent.server.once('connection', () => resolve()));

  afterEach(() => {
    vi.useRealTimers();
  });

  it('dials WebTransport again after 1 second and lets it carry the session, not waiting on the WebSocket', async () => {
    const silent = await silentServer();
    try {
      vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
      // A path blip: the handshake fails at once, and the WebSocket's TCP connect stalls; by the retry it is back.
      const webTransport = fakeWebTransport(['fail', 'succeed']);
      const onFallback = vi.fn();
      const connected = accepting(silent);
      const transport = new FallbackTransport(`${silent.origin}/moq`, ['moqt-22'], { onFallback });
      let ready = false;
      transport.ready.then(() => {
        ready = true;
      });
      await connected;
      expect(transport.fallback).toMatchObject({ from: 'webtransport', to: 'websocket', reason: 'failed' });
      await vi.advanceTimersByTimeAsync(999);
      expect(webTransport.dialled).toHaveLength(1);
      expect(ready).toBe(false);
      await vi.advanceTimersByTimeAsync(1);
      expect(webTransport.dialled).toEqual([`${silent.origin}/moq`, `${silent.origin}/moq`]);
      await transport.ready;
      expect(transport.framing).toBe('webtransport');
      // Kept until the relay's SETUP arrives over WebTransport, as for any WebTransport session ready during the race.
      expect(silent.ended).toBe(0);
      webTransport.setup();
      const first = (await transport.incomingUnidirectionalStreams.getReader().read()).value;
      expect([...((await first?.getReader().read())?.value ?? [])]).toEqual([0x2f, 0]);
      vi.useRealTimers();
      await vi.waitFor(() => expect(silent.ended).toBe(silent.sockets.length));
      expect(transport.framing).toBe('webtransport');
      expect(onFallback).not.toHaveBeenCalled();
      // The report says why the WebSocket was dialed; the session stayed on WebTransport.
      expect(transport.fallback).toMatchObject({ reason: 'failed' });
      expect(String(transport.fallback?.error)).toMatch(/Opening handshake failed/);
      await expect(transport.getStats?.()).resolves.toEqual({ smoothedRtt: 12.5, minRtt: 9 });
      transport.close();
    } finally {
      await stop(silent);
    }
  });

  it('backs off between WebTransport dials, one at a time, until one carries the session', async () => {
    const silent = await silentServer();
    try {
      vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
      const webTransport = fakeWebTransport(['fail', 'fail', 'fail', 'manual']);
      const connected = accepting(silent);
      const transport = new FallbackTransport(`${silent.origin}/`, ['moqt-22'], {});
      await connected;
      // Dialed again at 1 s, 3 s and 7 s: 1, then 2, then 4 seconds after each failure.
      await vi.advanceTimersByTimeAsync(1_000);
      expect(webTransport.dialled).toHaveLength(2);
      await vi.advanceTimersByTimeAsync(1_999);
      expect(webTransport.dialled).toHaveLength(2);
      await vi.advanceTimersByTimeAsync(1);
      expect(webTransport.dialled).toHaveLength(3);
      await vi.advanceTimersByTimeAsync(3_999);
      expect(webTransport.dialled).toHaveLength(3);
      await vi.advanceTimersByTimeAsync(1);
      expect(webTransport.dialled).toHaveLength(4);
      // No further dial while that one is in progress.
      await vi.advanceTimersByTimeAsync(20_000);
      expect(webTransport.dialled).toHaveLength(4);
      webTransport.complete();
      await transport.ready;
      expect(transport.framing).toBe('webtransport');
      transport.close();
    } finally {
      await stop(silent);
    }
  });

  it('stays on a WebSocket that is ready before the retry, with no further WebTransport dial', async () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
    // A network that refuses UDP: every WebTransport handshake fails at once, and the WebSocket connects.
    const webTransport = fakeWebTransport('fail');
    const onFallback = vi.fn();
    const transport = new FallbackTransport(`${origin}/`, ['moqt-22'], { onFallback });
    await transport.ready;
    expect(transport.framing).toBe('websocket');
    expect(onFallback).toHaveBeenCalledOnce();
    expect(transport.fallback).toMatchObject({ from: 'webtransport', to: 'websocket', reason: 'failed' });
    await vi.advanceTimersByTimeAsync(30_000);
    expect(webTransport.dialled).toHaveLength(1);
    expect(transport.framing).toBe('websocket');
    transport.close();
  });

  it('settles on a WebSocket that is ready while a WebTransport dial made again is in progress', async () => {
    const held = await heldServer(origin);
    try {
      vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
      const webTransport = fakeWebTransport(['fail', 'hang']);
      const onFallback = vi.fn();
      const connected = accepting(held);
      const transport = new FallbackTransport(`${held.origin}/`, ['moqt-22'], { onFallback });
      await connected;
      await vi.advanceTimersByTimeAsync(1_000);
      expect(webTransport.dialled).toHaveLength(2);
      held.release();
      await transport.ready;
      expect(transport.framing).toBe('websocket');
      // Each WebTransport dial is closed: the one that failed, and the one the WebSocket beat.
      expect(webTransport.closed).toBe(2);
      expect(onFallback).toHaveBeenCalledOnce();
      expect(transport.fallback).toMatchObject({ from: 'webtransport', to: 'websocket', reason: 'failed' });
      expect(String(transport.fallback?.error)).toMatch(/Opening handshake failed/);
      transport.close();
    } finally {
      await stop(held);
    }
  });

  it('moves to a WebSocket that is ready before the SETUP arrives on a WebTransport dial made again', async () => {
    const held = await heldServer(origin);
    try {
      vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
      const webTransport = fakeWebTransport(['fail', 'succeed']);
      const onFallback = vi.fn();
      const connected = accepting(held);
      const transport = new FallbackTransport(`${held.origin}/`, ['moqt-22'], { onFallback });
      await connected;
      await vi.advanceTimersByTimeAsync(1_000);
      expect(webTransport.dialled).toHaveLength(2);
      await transport.ready;
      expect(transport.framing).toBe('webtransport');
      held.release();
      vi.useRealTimers();
      await vi.waitFor(() => expect(transport.framing).toBe('websocket'));
      expect(webTransport.closed).toBe(2);
      expect(onFallback).toHaveBeenCalledOnce();
      expect(transport.fallback).toMatchObject({ from: 'webtransport', to: 'websocket', reason: 'failed' });
      expect(String(transport.fallback?.error)).toMatch(/no SETUP over WebTransport before the WebSocket was ready/);
      transport.close();
    } finally {
      await stop(held);
    }
  });

  it('reports a WebTransport dial made again that the runtime refuses, and makes no further one', async () => {
    const held = await heldServer(origin);
    try {
      vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
      const webTransport = fakeWebTransport(['fail', 'refuse']);
      const onFallback = vi.fn();
      const connected = accepting(held);
      const transport = new FallbackTransport(`${held.origin}/`, ['moqt-22'], { onFallback });
      await connected;
      await vi.advanceTimersByTimeAsync(1_000);
      expect(webTransport.dialled).toHaveLength(2);
      expect(transport.fallback).toMatchObject({ reason: 'failed' });
      expect(String(transport.fallback?.error)).toMatch(/refused by policy/);
      await vi.advanceTimersByTimeAsync(30_000);
      expect(webTransport.dialled).toHaveLength(2);
      held.release();
      await transport.ready;
      expect(transport.framing).toBe('websocket');
      expect(onFallback).toHaveBeenCalledOnce();
      expect(String(onFallback.mock.calls[0]?.[0]?.error)).toMatch(/refused by policy/);
      transport.close();
    } finally {
      await stop(held);
    }
  });

  it('waits for a WebTransport dial made again when the WebSocket dial fails during it', async () => {
    const silent = await silentServer();
    try {
      vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
      const webTransport = fakeWebTransport(['fail', 'hang']);
      const connected = accepting(silent);
      const transport = new FallbackTransport(`${silent.origin}/`, ['moqt-22'], {});
      await connected;
      await vi.advanceTimersByTimeAsync(1_000);
      expect(webTransport.dialled).toHaveLength(2);
      // The WebSocket dial that was stalled now fails: the WebTransport dial in progress still may carry the session.
      for (const socket of silent.sockets) socket.destroy();
      await vi.advanceTimersByTimeAsync(0);
      vi.useRealTimers();
      await vi.waitFor(() => expect(transport.fallback?.toError).toBeDefined());
      let settled = false;
      transport.ready.then(
        () => (settled = true),
        () => (settled = true),
      );
      await new Promise((resolve) => setTimeout(resolve, 50));
      expect(settled).toBe(false);
      transport.close();
      await expect(transport.ready).rejects.toMatchObject({ source: 'session' });
      // The first dial, closed when it failed, and the one in progress, cancelled.
      expect(webTransport.closed).toBe(2);
    } finally {
      await stop(silent);
    }
  });

  it('fails with the WebSocket dial failure when the WebTransport dial made again fails after it', async () => {
    const silent = await silentServer();
    try {
      vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
      const webTransport = fakeWebTransport(['fail', 'manual']);
      const onFallback = vi.fn();
      const connected = accepting(silent);
      const transport = new FallbackTransport(`${silent.origin}/`, ['moqt-22'], { onFallback });
      await connected;
      await vi.advanceTimersByTimeAsync(1_000);
      expect(webTransport.dialled).toHaveLength(2);
      for (const socket of silent.sockets) socket.destroy();
      await vi.advanceTimersByTimeAsync(0);
      vi.useRealTimers();
      await vi.waitFor(() => expect(transport.fallback?.toError).toBeDefined());
      const webSocketError = transport.fallback?.toError;
      vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
      // The dial in progress fails too: neither can carry the session now.
      webTransport.fail();
      await expect(transport.ready).rejects.toBe(webSocketError);
      await expect(transport.closed).rejects.toBe(webSocketError);
      expect(transport.fallback).toMatchObject({ reason: 'failed', toError: webSocketError });
      await vi.advanceTimersByTimeAsync(30_000);
      expect(webTransport.dialled).toHaveLength(2);
      expect(onFallback).not.toHaveBeenCalled();
    } finally {
      await stop(silent);
    }
  });

  it('settles on a WebTransport dial made again that is ready after the WebSocket dial failed', async () => {
    const silent = await silentServer();
    try {
      vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
      const webTransport = fakeWebTransport(['fail', 'manual']);
      const onFallback = vi.fn();
      const connected = accepting(silent);
      const transport = new FallbackTransport(`${silent.origin}/`, ['moqt-22'], { onFallback });
      await connected;
      await vi.advanceTimersByTimeAsync(1_000);
      expect(webTransport.dialled).toHaveLength(2);
      for (const socket of silent.sockets) socket.destroy();
      await vi.advanceTimersByTimeAsync(0);
      vi.useRealTimers();
      await vi.waitFor(() => expect(transport.fallback?.toError).toBeDefined());
      const webSocketError = transport.fallback?.toError;
      // With no WebSocket left to move to, a WebTransport session that is ready carries it without waiting for SETUP.
      webTransport.complete();
      await transport.ready;
      expect(transport.framing).toBe('webtransport');
      expect(transport.fallback).toMatchObject({ reason: 'failed', toError: webSocketError });
      expect(String(transport.fallback?.error)).toMatch(/Opening handshake failed/);
      expect(onFallback).not.toHaveBeenCalled();
      // Settled for good, not waiting on the relay's SETUP: its stats are the connection's.
      await expect(transport.getStats?.()).resolves.toEqual({ smoothedRtt: 12.5, minRtt: 9 });
      transport.close();
      // The first dial, closed when it failed, and the winner, closed by close().
      expect(webTransport.closed).toBe(2);
    } finally {
      await stop(silent);
    }
  });

  it('fails at once when the WebSocket dial fails while it waits to dial WebTransport again', async () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
    const webTransport = fakeWebTransport('fail');
    const transport = new FallbackTransport('http://127.0.0.1:1/', ['moqt-22'], {});
    await expect(transport.ready).rejects.toMatchObject({ source: 'session' });
    await vi.advanceTimersByTimeAsync(30_000);
    expect(webTransport.dialled).toHaveLength(1);
  });

  it('cancels a WebTransport dial it waits to make again when closed', async () => {
    const silent = await silentServer();
    try {
      vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
      const webTransport = fakeWebTransport('fail');
      const connected = accepting(silent);
      const transport = new FallbackTransport(`${silent.origin}/`, ['moqt-22'], {});
      await connected;
      transport.close();
      await expect(transport.ready).rejects.toMatchObject({ source: 'session' });
      await vi.advanceTimersByTimeAsync(30_000);
      expect(webTransport.dialled).toHaveLength(1);
    } finally {
      await stop(silent);
    }
  });
});
