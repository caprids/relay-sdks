import type { BidirectionalStreamLike, MoqtTransport } from '@caprid/moq-core';

/**
 * A PADDING stream as the keep-alive sends it: the stream type 0x132B3E28, then FIN. Draft-22 Section 11.5.1: "The
 * receiver MUST discard all data received on a padding stream". moq-relay 0.17.9 and 0.17.10 read it to its end and
 * drop it, on moqt-20 and moqt-22. The bytes are the type in the core's varint codec (`F0` then the four value bytes);
 * the SDK may import only the core's index, which leaves the codec out, and tests/keep-alive.test.ts checks them
 * against it.
 */
const PADDING_STREAM = Uint8Array.of(0xf0, 0x13, 0x2b, 0x3e, 0x28);

/** The keep-alive's interval when `keepAlive` is left out: 1 second. */
export const DEFAULT_KEEP_ALIVE_MS = 1000;

/** A transport whose MoQT traffic is watched, and the keep-alive that runs on it. */
export interface KeepAlive {
  /** The transport to give the session: the original, with every stream it reads or writes watched. */
  transport: MoqtTransport;
  /**
   * Start sending: a PADDING stream once nothing was sent or received for `intervalMs`, and again every `intervalMs`
   * while that stays true. Silence counts from the last traffic before the call, the SETUP exchange included.
   */
  start(intervalMs: number): void;
  /** Stop for good: no timer, and a stream still opening is reset rather than written. Idempotent. */
  stop(): void;
}

const ignore = (): void => {};

/** Streams already watched, so a stream read twice through a getter is wrapped once. */
const watched = new WeakSet<object>();

/**
 * Watch a transport's MoQT traffic for a keep-alive (spec/behavior.md, "Keep-alive"). Every chunk, FIN or reset read from a
 * stream, every stream the peer opens, and every write, FIN or reset on a stream the session opens or accepts counts as
 * traffic. Opening a stream does not: it sends nothing until the first write.
 *
 * The streams stay the transport's own objects: only `getReader` and `getWriter` are replaced on each instance, and the
 * readers and writers they return are the native ones with `read`, or `write`, `close` and `abort`, wrapped. Everything
 * else a session relies on (a WebTransport writer's `commit()`, `closed`, `desiredSize`, a send stream's `sendOrder`,
 * reset codes) is untouched. A pipe reads a stream internally and is not seen; nothing in the SDK pipes a transport
 * stream, and a missed chunk only costs a PADDING stream that was not needed.
 */
export function watchTransport(transport: MoqtTransport): KeepAlive {
  /** When the session last sent or received anything: only real traffic, never the keep-alive's own. */
  let lastTraffic = performance.now();
  /** When the keep-alive last asked for a PADDING stream, or wrote one: silence counts from the later of the two. */
  let lastPadding = Number.NEGATIVE_INFINITY;
  const traffic = (): void => {
    lastTraffic = performance.now();
  };
  /** The interval `start` was given. */
  let interval = Number.POSITIVE_INFINITY;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let stopped = false;
  let opening = false;
  const stop = (): void => {
    stopped = true;
    clearTimeout(timer);
    timer = undefined;
  };
  // A transport that is ending must not be asked for another stream: Chromium has been seen to crash when a torn-down
  // WebTransport is. So the keep-alive stops at the first sign of the end, before the session's own teardown reaches
  // stop(): `closed` settling, or the peer's incoming streams ending or failing.
  try {
    Promise.resolve(transport.closed).then(stop, stop);
  } catch {
    stop();
  }

  const watchBidirectional = (stream: BidirectionalStreamLike): void => {
    watchReadable(stream.readable, traffic);
    watchWritable(stream.writable, traffic);
  };

  const session: MoqtTransport = {
    get protocol() {
      return transport.protocol;
    },
    // Read through, like `closed`, as a transport's own getters may answer differently over its life.
    get incomingUnidirectionalStreams() {
      return watchReadable(
        transport.incomingUnidirectionalStreams,
        traffic,
        (stream) => watchReadable(stream, traffic),
        stop,
      );
    },
    get incomingBidirectionalStreams() {
      return watchReadable(transport.incomingBidirectionalStreams, traffic, watchBidirectional, stop);
    },
    async createUnidirectionalStream(...args) {
      return watchWritable(await transport.createUnidirectionalStream(...args), traffic);
    },
    async createBidirectionalStream() {
      const stream = await transport.createBidirectionalStream();
      watchBidirectional(stream);
      return stream;
    },
    close: (...args) => transport.close(...args),
    get closed() {
      return transport.closed;
    },
  };

  /**
   * Open one PADDING stream on the transport itself, so it is no traffic of the session's. One open at a time. An open
   * the transport holds back (no stream credit) is written only if the session has still carried nothing for an
   * interval when it completes, and the silence then counts from that write; otherwise it is reset.
   */
  const sendPadding = (): void => {
    if (stopped || opening) return;
    opening = true;
    lastPadding = performance.now();
    let opened: Promise<WritableStream<Uint8Array>>;
    try {
      opened = transport.createUnidirectionalStream();
    } catch {
      opening = false;
      return;
    }
    opened.then(
      (stream) => {
        opening = false;
        const now = performance.now();
        if (stopped || now - lastTraffic < interval) {
          stream.abort().catch(ignore);
          return;
        }
        lastPadding = now;
        // A stream the transport errored meanwhile can refuse even a writer; the keep-alive never fails the session.
        try {
          const writer = stream.getWriter();
          writer.write(PADDING_STREAM).catch(ignore);
          writer.close().catch(ignore);
        } catch {
          try {
            stream.abort().catch(ignore);
          } catch {
            // Locked or already errored: the transport's end disposes of it.
          }
        }
      },
      () => {
        // A closing transport refuses streams; the session reports the closure, not the keep-alive.
        opening = false;
      },
    );
  };

  return {
    transport: session,
    start(intervalMs) {
      if (stopped || timer !== undefined) return;
      interval = intervalMs;
      const tick = (): void => {
        timer = undefined;
        if (stopped) return;
        // Silence counts from the last real traffic, or from the last PADDING attempt or write, whichever is later: a
        // held-back open is not retried before another interval, and a tick while it waits changes nothing.
        const silent = performance.now() - Math.max(lastTraffic, lastPadding);
        if (silent >= intervalMs) {
          sendPadding();
          timer = setTimeout(tick, intervalMs);
        } else {
          timer = setTimeout(tick, intervalMs - silent);
        }
      };
      timer = setTimeout(tick, Math.max(0, intervalMs - (performance.now() - lastTraffic)));
    },
    stop,
  };
}

/**
 * Count every chunk, FIN and reset read from `stream` as traffic, and hand each chunk to `each` first (used to watch the
 * streams an incoming-streams stream yields). `ended` hears the stream end or fail. Returns the same stream.
 */
function watchReadable<T>(
  stream: ReadableStream<T>,
  traffic: () => void,
  each?: (value: T) => void,
  ended?: () => void,
): ReadableStream<T> {
  if (watched.has(stream)) return stream;
  watched.add(stream);
  const getReader = stream.getReader as (this: ReadableStream<T>, ...args: unknown[]) => ReadableStreamDefaultReader<T>;
  Object.defineProperty(stream, 'getReader', {
    configurable: true,
    writable: true,
    value: (...args: unknown[]) => {
      const reader = getReader.apply(stream, args);
      const read = reader.read;
      // A chunk, a FIN (done) and a reset (a rejected read) each came from the peer.
      reader.read = (...readArgs: unknown[]) =>
        (read as (...a: unknown[]) => Promise<ReadableStreamReadResult<T>>).apply(reader, readArgs).then(
          (result) => {
            if (result.done) ended?.();
            else each?.(result.value);
            traffic();
            return result;
          },
          (error: unknown) => {
            ended?.();
            traffic();
            throw error;
          },
        );
      return reader;
    },
  });
  return stream;
}

/** Count every write, FIN and reset on `stream` as traffic. Returns the same stream. */
function watchWritable(stream: WritableStream<Uint8Array>, traffic: () => void): WritableStream<Uint8Array> {
  if (watched.has(stream)) return stream;
  watched.add(stream);
  const getWriter = stream.getWriter;
  Object.defineProperty(stream, 'getWriter', {
    configurable: true,
    writable: true,
    value: () => {
      const writer = getWriter.call(stream);
      const { write, close, abort } = writer;
      writer.write = (chunk) => {
        traffic();
        return write.call(writer, chunk);
      };
      writer.close = () => {
        traffic();
        return close.call(writer);
      };
      writer.abort = (reason) => {
        traffic();
        return abort.call(writer, reason);
      };
      return writer;
    },
  });
  return stream;
}
