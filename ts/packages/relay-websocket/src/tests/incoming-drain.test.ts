/**
 * Regression guards for un-pulled incoming streams at session end (TA-13): streams the peer opens while the consumer
 * has no read pending must still appear on the matching incoming readable, then the readable closes (clean end) or
 * errors (otherwise) only after they are yielded (TA-12). `@moq/qmux`'s incoming-stream queue drops un-pulled entries
 * on session end, so `WebSocketTransport.#incoming` drains it eagerly and buffers the wrapped streams. These exercise
 * the idle-consumer case that no prior unit or conformance test covered. The peer is `@moq/qmux`'s accepting end over
 * `ws`, on plain `ws://` so no certificate is involved.
 */
import type { AddressInfo } from 'node:net';
import { Session } from '@moq/qmux';
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { type WebSocket, WebSocketServer } from 'ws';
import { createWebSocketTransport } from '../index.js';

interface Accepted {
  session: Session;
  socket: WebSocket;
}

let server: WebSocketServer;
let origin: string;
let accepted: Accepted[] = [];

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
    accepted.push({ session, socket });
  });
  await new Promise<void>((resolve) => server.once('listening', resolve));
  origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
});

afterEach(() => {
  for (const { session } of accepted) session.close();
  accepted = [];
});

afterAll(async () => {
  for (const socket of server.clients) socket.terminate();
  await new Promise<void>((resolve) => server.close(() => resolve()));
});

async function nextAccepted(): Promise<Accepted> {
  await vi.waitFor(() => expect(accepted.length).toBeGreaterThan(0));
  return accepted[accepted.length - 1] as Accepted;
}

describe('incoming streams the peer opened while no read was pending (TA-13)', () => {
  it('yields every unidirectional stream the peer opened before a clean end, then closes (TA-13, TA-12)', async () => {
    // The consumer never reads until after the session ended: with the pull-only wrapper this lost every stream the
    // peer opened while idle; the eager drain accepts and buffers them so each one appears before the close.
    const { transport, ready } = createWebSocketTransport()(`${origin}/`, ['moqt-22']);
    transport.closed.catch(() => {});
    await ready;
    const peer = await nextAccepted();

    const count = 3;
    for (let i = 0; i < count; i++) {
      const writer = (await peer.session.createUnidirectionalStream()).getWriter();
      await writer.write(Uint8Array.of(i + 1));
      await writer.close();
    }
    peer.session.close({ closeCode: 0, reason: 'done' });
    await expect(transport.closed).resolves.toEqual({ closeCode: 0, reason: 'done' });

    const reader = transport.incomingUnidirectionalStreams.getReader();
    for (let i = 0; i < count; i++) {
      const { done, value } = await reader.read();
      expect(done).toBe(false);
      expect(value).toBeInstanceOf(ReadableStream);
    }
    expect((await reader.read()).done).toBe(true);
  });

  it('yields every bidirectional stream the peer opened before a clean end, then closes (TA-13, TA-12)', async () => {
    const { transport, ready } = createWebSocketTransport()(`${origin}/`, ['moqt-22']);
    transport.closed.catch(() => {});
    await ready;
    const peer = await nextAccepted();

    const count = 3;
    for (let i = 0; i < count; i++) {
      const bidi = await peer.session.createBidirectionalStream();
      const writer = bidi.writable.getWriter();
      await writer.write(Uint8Array.of(i + 1));
      await writer.close();
    }
    peer.session.close({ closeCode: 4, reason: 'bye' });
    await expect(transport.closed).resolves.toEqual({ closeCode: 4, reason: 'bye' });

    const reader = transport.incomingBidirectionalStreams.getReader();
    for (let i = 0; i < count; i++) {
      const { done, value } = await reader.read();
      expect(done).toBe(false);
      expect(value).toHaveProperty('readable');
      expect(value).toHaveProperty('writable');
    }
    expect((await reader.read()).done).toBe(true);
  });

  it('yields every unidirectional stream the peer opened before an unclean end, then errors (TA-12, TA-13)', async () => {
    const { transport, ready } = createWebSocketTransport()(`${origin}/`, ['moqt-22']);
    transport.closed.catch(() => {});
    await ready;
    const peer = await nextAccepted();

    const count = 2;
    for (let i = 0; i < count; i++) {
      const writer = (await peer.session.createUnidirectionalStream()).getWriter();
      await writer.write(Uint8Array.of(i + 1));
      await writer.close();
    }
    // Let the adapter accept the streams before the socket drops, as a peer that finishes then disconnects.
    await new Promise((resolve) => setTimeout(resolve, 50));
    peer.socket.terminate();
    await expect(transport.closed).rejects.toMatchObject({ source: 'session' });

    const reader = transport.incomingUnidirectionalStreams.getReader();
    for (let i = 0; i < count; i++) {
      const { done, value } = await reader.read();
      expect(done).toBe(false);
      expect(value).toBeInstanceOf(ReadableStream);
    }
    await expect(reader.read()).rejects.toMatchObject({ source: 'session' });
  });
});
