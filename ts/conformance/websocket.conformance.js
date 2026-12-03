/**
 * The conformance suite against `@caprid/relay-websocket` in Node, with the Node accepting end (`scripts/websocket-peer.js`)
 * as its peer. Not part of `pnpm test`: Node must trust the peer's certificate from the start, so
 * `pnpm test:conformance:websocket` runs it with `vitest.websocket.config.js`, which arranges that.
 */
import { fileURLToPath } from 'node:url';
import { createWebSocketTransport, withWebSocketFallback } from '@caprid/relay-websocket';
import { afterAll, describe, expect, it, vi } from 'vitest';
import { startConformancePeer } from '../scripts/conformance-peer.js';
import { checkProcessLifetime } from './targets/lifetime.js';
import { createWebSocketTarget } from './targets/websocket.js';
import { describeConformance } from './vitest.js';

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const peer = await startConformancePeer({ framing: 'websocket' });
afterAll(() => peer.stop());

const lifetimeScript = fileURLToPath(new URL('./targets/websocket-lifetime.js', import.meta.url));
const browserTarget = createWebSocketTarget({
  name: '@caprid/relay-websocket in Node',
  port: peer.port,
  call: peer.call,
});
const target = {
  ...browserTarget,
  capabilities: [...browserTarget.capabilities, 'process'],
  checkProcessLifetime: (kind) => checkProcessLifetime(lifetimeScript, [browserTarget.origin, kind], kind),
};
describeConformance(target);

it('TA-11 a dial cancelled before ready leaves nothing that keeps the process alive', async () => {
  await peer.call('prepare', { handshake: 'hold' });
  await target.checkProcessLifetime('exits-after-cancel');
}, 20_000);

it('grants the peer 100 bidirectional streams at once, and a stream that ends returns its credit', async () => {
  // moq-relay keeps a request stream open for every stored track it caches. @moq/qmux 0.3.3 grants the peer 100
  // bidirectional streams and returns a stream's credit once the stream is accepted and has ended, not on accept, and
  // it has no way to raise the limit during a session, so the adapter offers no raiseIncomingBidirectionalStreamLimit
  // (TA-29) and a publisher serving a namespace over WebSocket holds at most 100 relay requests (Known deviations).
  await peer.call('prepare');
  const { transport, ready } = createWebSocketTransport()(`https://localhost:${peer.port}/credit`, ['moqt-22']);
  transport.closed.catch(() => {});
  await ready;
  expect(transport.raiseIncomingBidirectionalStreamLimit).toBeUndefined();
  const incoming = transport.incomingBidirectionalStreams.getReader();
  const accepted = [];
  const accepting = (async () => {
    // Accept each stream at once, as the publish session does.
    while (true) {
      const { done, value } = await incoming.read();
      if (done) return;
      const reader = value.readable.getReader();
      await reader.read();
      accepted.push({ reader, writable: value.writable });
    }
  })().catch(() => {});
  const opened = [];
  for (let i = 0; i < 100; i++) {
    const stream = await peer.call('openBi');
    await peer.call('write', { stream, data: [7] });
    opened.push(stream);
  }
  await vi.waitFor(() => expect(accepted).toHaveLength(100));
  const extra = peer.call('openBi');
  const waited = await Promise.race([extra.then(() => 'opened'), sleep(500).then(() => 'waiting')]);
  expect(waited).toBe('waiting');

  // One held stream ends both ways: its credit comes back, and the waiting one opens.
  await peer.call('finish', { stream: opened[0] });
  expect((await accepted[0].reader.read()).done).toBe(true);
  await accepted[0].writable.close();
  const stream = await extra;
  await peer.call('write', { stream, data: [7] });
  await vi.waitFor(() => expect(accepted).toHaveLength(101));
  transport.close();
  await transport.closed;
  await accepting;
}, 30_000);

it('rejects a URL that is not https', () => {
  expect(() => createWebSocketTransport()(`ftp://localhost:${peer.port}/`, ['moqt-22'])).toThrow(TypeError);
});

describe('withWebSocketFallback', () => {
  it('dials WebSocket at once where the runtime has no WebTransport, and says so', async () => {
    await peer.call('prepare');
    const reports = [];
    const factory = withWebSocketFallback({ onFallback: (report) => reports.push(report) });
    const connection = factory(`https://localhost:${peer.port}/fallback?jwt=t`, ['moqt-22']);
    connection.transport.closed.catch(() => {});
    await connection.ready;
    expect(connection.framing).toBe('websocket');
    expect(connection.transport.protocol).toBe('moqt-22');
    expect(reports).toEqual([{ from: 'webtransport', to: 'websocket', reason: 'unavailable' }]);
    expect(reports[0]).toBe(connection.fallback);
    expect(await peer.call('observedDial')).toMatchObject({ path: '/fallback?jwt=t' });

    // The winner's streams, both ways.
    const writer = (await connection.transport.createUnidirectionalStream()).getWriter();
    await writer.write(new TextEncoder().encode('hi'));
    await writer.close();
    const id = await peer.call('acceptUni');
    expect(await peer.call('read', { stream: id })).toMatchObject({ bytes: [104, 105], fin: true });

    connection.transport.close({ closeCode: 3, reason: 'done' });
    await expect(connection.transport.closed).resolves.toEqual({ closeCode: 3, reason: 'done' });
  });

  it('cancels the dial when closed before ready', async () => {
    await peer.call('prepare', { handshake: 'hold' });
    const connection = withWebSocketFallback()(`https://localhost:${peer.port}/`, ['moqt-22']);
    connection.transport.closed.catch(() => {});
    await new Promise((resolve) => setTimeout(resolve, 100));
    connection.transport.close();
    await expect(connection.ready).rejects.toMatchObject({ source: 'session' });
    await expect(connection.transport.closed).rejects.toMatchObject({ source: 'session' });
    await peer.call('releaseHandshake');
  });

  it('rejects a WebSocket delay a timer cannot hold, and the handshake timeout it replaced', () => {
    expect(() => withWebSocketFallback({ webSocketDelayMs: -1 })).toThrow(RangeError);
    expect(() => withWebSocketFallback({ webSocketDelayMs: '250' })).toThrow(TypeError);
    expect(() => withWebSocketFallback({ handshakeTimeoutMs: 4000 })).toThrow(TypeError);
  });
});
