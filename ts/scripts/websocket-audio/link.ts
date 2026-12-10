/**
 * A loopback TCP proxy that shapes the uplink (client to server) as a bottleneck link would: a token bucket at
 * `upKbps`, a queue of at most `queueBytes` before it stops reading from the client (TCP backpressure, so the
 * client's own buffers fill next), and a one-way `delayMs` each way. The downlink is not rate-limited. Byte counts let
 * the bench say where a backlog sat: in the client, in the kernel between it and the proxy, or in the link's queue.
 */
import { type AddressInfo, createConnection, createServer, type Server, type Socket } from 'node:net';

/** Options for {@link startLink}. */
export interface LinkOptions {
  /** The server's port on 127.0.0.1. */
  targetPort: number;
  /** The uplink's rate in kbit/s; 0 for no limit. */
  upKbps: number;
  /** The most bytes the link queues before it stops reading from the client; Infinity never stops. */
  queueBytes: number;
  /** One-way delay added in each direction, ms. */
  delayMs: number;
}

/** What the link has carried, cumulatively, for its newest connection. */
export interface LinkStats {
  /** Bytes read from the client. */
  received: number;
  /** Bytes the link has passed on toward the server. */
  forwarded: number;
  /** Bytes in the link's queue now (received, not yet sent on at the link's rate). */
  queued: number;
  /** Whether the link has stopped reading from the client. */
  paused: boolean;
}

export interface Link {
  readonly port: number;
  stats(): LinkStats;
  /** Change the uplink's rate from now on. */
  setUpKbps(kbps: number): void;
  close(): Promise<void>;
}

const TICK_MS = 2;
/** The bucket holds at most this many bytes of credit, a few packets: a link has no burst allowance to speak of. */
const BURST_BYTES = 6_000;

/** Start the link on a free port of 127.0.0.1. */
export async function startLink(options: LinkOptions): Promise<Link> {
  let upKbps = options.upKbps;
  const stats: LinkStats = { received: 0, forwarded: 0, queued: 0, paused: false };
  const sockets = new Set<Socket>();
  const server: Server = createServer((client) => {
    stats.received = 0;
    stats.forwarded = 0;
    stats.queued = 0;
    stats.paused = false;
    client.setNoDelay(true);
    const upstream = createConnection({ host: '127.0.0.1', port: options.targetPort });
    upstream.setNoDelay(true);
    sockets.add(client);
    sockets.add(upstream);
    const queue: Buffer[] = [];
    const later = (send: () => void) => {
      if (options.delayMs > 0) setTimeout(send, options.delayMs);
      else send();
    };
    let credit = 0;
    let last = performance.now();
    const pace = setInterval(() => {
      const now = performance.now();
      credit = Math.min(BURST_BYTES, credit + (upKbps * 125 * (now - last)) / 1000);
      last = now;
      while (queue.length > 0 && (upKbps === 0 || credit >= 1)) {
        const head = queue[0] as Buffer;
        const take = upKbps === 0 ? head.byteLength : Math.min(head.byteLength, Math.floor(credit));
        const chunk = head.subarray(0, take);
        if (take === head.byteLength) queue.shift();
        else queue[0] = head.subarray(take);
        credit -= take;
        stats.queued -= take;
        stats.forwarded += take;
        later(() => upstream.write(chunk));
      }
      if (stats.paused && stats.queued <= options.queueBytes / 2) {
        stats.paused = false;
        client.resume();
      }
    }, TICK_MS);
    client.on('data', (data: Buffer) => {
      stats.received += data.byteLength;
      stats.queued += data.byteLength;
      queue.push(data);
      if (stats.queued > options.queueBytes && !stats.paused) {
        stats.paused = true;
        client.pause();
      }
    });
    upstream.on('data', (data: Buffer) => later(() => client.write(data)));
    const end = () => {
      clearInterval(pace);
      client.destroy();
      upstream.destroy();
      sockets.delete(client);
      sockets.delete(upstream);
    };
    client.on('close', end);
    upstream.on('close', end);
    client.on('error', end);
    upstream.on('error', end);
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  return {
    port: (server.address() as AddressInfo).port,
    stats: () => ({ ...stats }),
    setUpKbps: (kbps) => {
      upKbps = kbps;
    },
    close: async () => {
      for (const socket of sockets) socket.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}
