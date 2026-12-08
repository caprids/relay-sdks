/**
 * The final size of a RESET_STREAM the adapter sends when the peer stops a stream in the middle of a write.
 *
 * RFC 9000 §4.5: a RESET_STREAM's final size is the stream's whole length, so it must cover every STREAM frame the
 * sender put on the wire, before or after the reset, and nothing may follow beyond it. A peer that enforces this (kuic's
 * QMux in moq-relay 0.22.0) closes the whole connection with FINAL_SIZE_ERROR on a lower one. `@moq/qmux` up to 0.3.6
 * counted a STREAM frame as sent only once the socket had drained below the send-buffer mark, so a STOP_SENDING that
 * arrived while the socket was backed up answered with the offset before that frame, and the rest of the write then
 * went out after the reset (moq-dev/moq #8230, fixed in 0.4.0). The relay closed a WebSocket publisher's connection
 * after two mid-group subscriber cancels.
 *
 * The peer here is `@moq/qmux`'s accepting end over `ws`, with every message the adapter sends decoded on the side: that
 * decoding is the check, since `@moq/qmux` 0.4.0 itself tolerates a final size below the bytes it received. The
 * adapter's WebSocket reports a full send buffer while the test holds it, so the write it started stays in flight, as
 * on a slow uplink, while the stop arrives.
 */
import type { AddressInfo } from 'node:net';
import { Session, StreamError } from '@moq/qmux';
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { type RawData, type WebSocket as ServerSocket, WebSocketServer } from 'ws';
import { createWebSocketTransport } from '../index.js';

/** A STREAM or RESET_STREAM frame the adapter sent, decoded off the wire. */
type SentFrame =
  | { type: 'stream'; id: bigint; offset: bigint; length: number; fin: boolean }
  | { type: 'reset'; id: bigint; code: bigint; finalSize: bigint };

/** A QUIC variable-length integer at `at` (RFC 9000 §16), and the offset after it. */
function varint(bytes: Uint8Array, at: number): [bigint, number] {
  const first = bytes[at];
  if (first === undefined) throw new RangeError('truncated varint');
  const length = 1 << (first >> 6);
  let value = BigInt(first & 0x3f);
  for (let i = 1; i < length; i++) {
    const next = bytes[at + i];
    if (next === undefined) throw new RangeError('truncated varint');
    value = (value << 8n) | BigInt(next);
  }
  return [value, at + length];
}

/**
 * The STREAM and RESET_STREAM frames in one QMux record (one WebSocket message on `qmux-01`). It stops at the first frame
 * type it does not size, which is harmless: `@moq/qmux` writes each frame it sends as a record of its own.
 */
function decodeRecord(record: Uint8Array): SentFrame[] {
  const frames: SentFrame[] = [];
  let at = 0;
  while (at < record.byteLength) {
    const [type, afterType] = varint(record, at);
    at = afterType;
    if (type >= 0x08n && type <= 0x0fn) {
      let id: bigint;
      let offset = 0n;
      let length: bigint;
      [id, at] = varint(record, at);
      if (type & 0x04n) [offset, at] = varint(record, at);
      if (type & 0x02n) [length, at] = varint(record, at);
      else length = BigInt(record.byteLength - at);
      frames.push({ type: 'stream', id, offset, length: Number(length), fin: (type & 0x01n) !== 0n });
      at += Number(length);
    } else if (type === 0x04n || type === 0x24n) {
      let id: bigint;
      let code: bigint;
      let finalSize: bigint;
      [id, at] = varint(record, at);
      [code, at] = varint(record, at);
      [finalSize, at] = varint(record, at);
      if (type === 0x24n) [, at] = varint(record, at); // RESET_STREAM_AT's reliable size
      frames.push({ type: 'reset', id, code, finalSize });
    } else if (type === 0x05n || type === 0x11n || type === 0x15n) {
      [, at] = varint(record, at); // STOP_SENDING, MAX_STREAM_DATA, STREAM_DATA_BLOCKED: a stream ID and one more value
      [, at] = varint(record, at);
    } else if (type >= 0x10n && type <= 0x17n) {
      [, at] = varint(record, at); // MAX_DATA, MAX_STREAMS, DATA_BLOCKED, STREAMS_BLOCKED: one value
    } else {
      break;
    }
  }
  return frames;
}

function bytesOf(data: RawData): Uint8Array {
  if (Array.isArray(data)) return new Uint8Array(Buffer.concat(data));
  return data instanceof ArrayBuffer ? new Uint8Array(data) : new Uint8Array(data);
}

/** The runtime's WebSocket, reporting a send buffer far over any mark while {@link held} is set. */
let held = false;
/** The STOP_SENDING frames the adapter received, by stream ID. */
let stops: bigint[] = [];
class HeldWebSocket extends globalThis.WebSocket {
  constructor(...args: ConstructorParameters<typeof WebSocket>) {
    super(...args);
    // Added before `@moq/qmux` sets `onmessage`, so it runs first for each message.
    this.addEventListener('message', (event) => {
      if (!(event.data instanceof ArrayBuffer)) return;
      const record = new Uint8Array(event.data);
      const [type, at] = varint(record, 0);
      if (type === 0x05n) stops.push(varint(record, at)[0]);
    });
  }

  override get bufferedAmount(): number {
    return super.bufferedAmount + (held ? 1 << 30 : 0);
  }
}

interface Peer {
  session: Session;
  /** Every STREAM and RESET_STREAM frame the adapter sent, in wire order. */
  sent: SentFrame[];
}

let server: WebSocketServer;
let origin: string;
let peers: Peer[] = [];
/** The receive window, in bytes, the peer grants each stream the adapter opens; `@moq/qmux`'s own when unset. */
let streamReceiveWindow: number | undefined;

beforeAll(async () => {
  server = new WebSocketServer({
    host: '127.0.0.1',
    port: 0,
    handleProtocols: (offered) => offered.values().next().value ?? false,
  });
  server.on('connection', (socket: ServerSocket) => {
    const sent: SentFrame[] = [];
    // Registered before the session takes the socket, so the tap sees every record the session reads.
    socket.on('message', (data: RawData) => sent.push(...decodeRecord(bytesOf(data))));
    const session = Session.accept(socket as unknown as Parameters<typeof Session.accept>[0], {
      protocol: socket.protocol,
      ...(streamReceiveWindow === undefined ? {} : { config: { streamReceiveWindow } }),
    });
    session.closed.catch(() => {});
    peers.push({ session, sent });
  });
  await new Promise<void>((resolve) => server.once('listening', resolve));
  origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
});

afterEach(() => {
  held = false;
  stops = [];
  streamReceiveWindow = undefined;
  for (const { session } of peers) session.close();
  peers = [];
  vi.unstubAllGlobals();
});

afterAll(async () => {
  for (const socket of server.clients) socket.terminate();
  await new Promise<void>((resolve) => server.close(() => resolve()));
});

/** Whether `promise` is still pending after the tasks already queued have run. */
async function pending(promise: Promise<unknown>): Promise<boolean> {
  const marker = Symbol('pending');
  const settled = await Promise.race([
    promise.then(
      () => undefined,
      () => undefined,
    ),
    new Promise((resolve) => setTimeout(() => resolve(marker), 50)),
  ]);
  return settled === marker;
}

describe('a peer STOP_SENDING in the middle of a write', () => {
  // One STREAM frame in flight, and a write of several records (16382 bytes each), stopped after its first.
  it.each([1_000, 40_000])('resets a %i-byte write with a final size covering every byte sent', async (size) => {
    vi.stubGlobal('WebSocket', HeldWebSocket);
    const { transport, ready } = createWebSocketTransport()(`${origin}/`, ['moqt-22']);
    transport.closed.catch(() => {});
    await ready;
    await vi.waitFor(() => expect(peers).toHaveLength(1));
    const peer = peers[0] as Peer;

    const writer = (await transport.createUnidirectionalStream()).getWriter();
    await writer.write(new Uint8Array(100).fill(1));
    const accepted = peer.session.incomingUnidirectionalStreams.getReader();
    const incoming = (await accepted.read()).value;
    if (!incoming) throw new Error('the adapter opened no stream');
    const reader = incoming.getReader();
    expect((await reader.read()).value?.byteLength).toBe(100);
    const stream = peer.sent.find((frame) => frame.type === 'stream')?.id;

    // The socket backs up: the next write's first frame goes out, and the write waits for the buffer to drain.
    held = true;
    const write = writer.write(new Uint8Array(size).fill(2));
    write.catch(() => {});
    await vi.waitFor(() =>
      expect(peer.sent.some((frame) => frame.type === 'stream' && frame.id === stream && frame.offset === 100n)).toBe(
        true,
      ),
    );
    expect(await pending(write)).toBe(true);

    // The peer stops the stream while that write is in flight. The session answers it at once; the RESET_STREAM waits
    // behind the frame on the socket.
    await reader.cancel(new StreamError(5));
    await vi.waitFor(() => expect(stops).toContain(stream));
    await new Promise((resolve) => setTimeout(resolve, 20));

    // The socket drains: the RESET_STREAM goes out, and whatever else the write still had.
    held = false;
    await expect(writer.closed).rejects.toMatchObject({ source: 'stream', streamErrorCode: 5 });
    await vi.waitFor(() => expect(peer.sent.some((frame) => frame.type === 'reset' && frame.id === stream)).toBe(true));
    // Anything the sender still had queued would follow the reset at once.
    await new Promise((resolve) => setTimeout(resolve, 100));

    const frames = peer.sent.filter((frame) => frame.id === stream);
    const resets = frames.filter((frame) => frame.type === 'reset');
    expect(resets).toHaveLength(1);
    const reset = resets[0] as Extract<SentFrame, { type: 'reset' }>;
    expect(reset.code).toBe(5n);
    // The end of the stream's data on the wire, before the reset or after it.
    let end = 0n;
    for (const frame of frames) {
      const frameEnd = frame.type === 'stream' ? frame.offset + BigInt(frame.length) : 0n;
      if (frameEnd > end) end = frameEnd;
    }
    expect(end).toBeGreaterThan(100n);
    expect(reset.finalSize).toBeGreaterThanOrEqual(end);

    // The session outlives the stream and carries the next one.
    expect(await pending(peer.session.closed)).toBe(true);
    const next = (await transport.createUnidirectionalStream()).getWriter();
    await next.write(Uint8Array.of(7));
    await next.close();
    const after = (await accepted.read()).value?.getReader();
    expect([...((await after?.read())?.value ?? [])]).toEqual([7]);
    transport.close();
  });
});

describe('an abort while a write waits for stream credit', () => {
  it('resets the stream at once, with the final size of the bytes sent', async () => {
    streamReceiveWindow = 1_000;
    const { transport, ready } = createWebSocketTransport()(`${origin}/`, ['moqt-22']);
    transport.closed.catch(() => {});
    await ready;
    await vi.waitFor(() => expect(peers).toHaveLength(1));
    const peer = peers[0] as Peer;

    // The peer reads nothing, so it grants no more credit: the write sends 1000 bytes and waits for the rest.
    const writer = (await transport.createUnidirectionalStream()).getWriter();
    const write = writer.write(new Uint8Array(5_000));
    write.catch(() => {});
    await vi.waitFor(() => expect(peer.sent.some((frame) => frame.type === 'stream')).toBe(true));
    const stream = peer.sent.find((frame) => frame.type === 'stream')?.id;
    expect(await pending(write)).toBe(true);

    // `@moq/qmux` up to 0.3.6 held the RESET_STREAM until the peer granted credit and the write finished (TA-16).
    await writer.abort({ streamErrorCode: 9 });
    await vi.waitFor(() => expect(peer.sent.some((frame) => frame.type === 'reset' && frame.id === stream)).toBe(true));
    expect(peer.sent.filter((frame) => frame.id === stream)).toEqual([
      { type: 'stream', id: stream, offset: 0n, length: 1_000, fin: false },
      { type: 'reset', id: stream, code: 9n, finalSize: 1_000n },
    ]);
    transport.close();
  });
});
