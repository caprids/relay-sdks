/**
 * WebTransport first, then QMux over WebSocket racing it: the fallback policy (spec/behavior.md, "Transport
 * fallback"). One transport stands for whichever dial wins, so the SDK's connect call sees a single factory.
 */
import type { BidirectionalStreamLike, MoqtSendStreamOptions, MoqtTransport } from '@caprid/moq-core';
import { type CloseInfo, WebSocketSessionError } from './errors.js';
import { WebSocketTransport } from './transport.js';

/** The transport one dial runs on: the runtime's `WebTransport`, or the WebSocket adapter. */
type Dial = MoqtTransport & { readonly protocol: string; readonly ready: Promise<void> };

/**
 * Why a {@link FallbackTransport} dialed WebSocket. {@link WebSocketFallbackOptions.onFallback} is called with it, and
 * it is readable as the transport's and the connection's `fallback`. It has the shape of the SDK's
 * `TransportFallback`, which its supervisors read for client diagnostics.
 */
export interface WebSocketFallbackReport {
  /** The framing it fell back from. */
  readonly from: 'webtransport';
  /** The framing it dialed instead; it carries the session unless WebTransport is ready first and brings the relay's SETUP. */
  readonly to: 'websocket';
  /**
   * `unavailable`: the runtime has no usable `WebTransport`, or refused the dial outright (`error`). `slow`: the
   * WebTransport handshake had not completed within the WebSocket delay, or the relay's SETUP had not arrived on it
   * within 2 seconds (with `error`); WebTransport may still carry the session. `failed`: the handshake failed, or the
   * session moved to the WebSocket because the SETUP was late, with `error`.
   */
  readonly reason: 'unavailable' | 'slow' | 'failed';
  /**
   * What the WebTransport dial failed with (the last one's, when it was dialed again while the WebSocket dial was in
   * progress), or what refused it; or, once WebTransport was ready, an error saying the relay's SETUP did not arrive on
   * it in time.
   */
  readonly error?: unknown;
  /**
   * What the WebSocket dial failed with, when it failed while WebTransport was still dialing or waiting for the relay's
   * SETUP: why the WebSocket did not help a connection that then failed or timed out on WebTransport.
   */
  readonly toError?: unknown;
}

/** Options for {@link withWebSocketFallback}. */
export interface WebSocketFallbackOptions {
  /**
   * The WebTransport dial's head start, in milliseconds: if its handshake has not completed by then, the WebSocket dial
   * starts too and the first to be ready carries the session. Default 250, the Connection Attempt Delay of Happy
   * Eyeballs (RFC 8305). 0 starts both dials at once. A WebTransport handshake that fails sooner starts the WebSocket
   * dial straight away, and WebTransport is dialed again 1 second later, then after 2, 4 and so on, for as long as
   * the WebSocket dial is still in progress: whichever is ready first carries the session.
   */
  webSocketDelayMs?: number;
  /**
   * Called once when a connection ends up on WebSocket, with why WebTransport was not used. Branch on `report.reason`:
   * `unavailable` where the runtime has no usable `WebTransport` or refused the dial, `slow` where the WebSocket was
   * ready before the WebTransport handshake completed, `failed` where that handshake failed or the session moved off
   * WebTransport because the relay's SETUP did not arrive on it within 2 seconds. `report.error` holds what failed or refused it. The report is the one the
   * connection's `fallback` holds. Not called for a connection
   * that stays on WebTransport, or one where both dials fail. For logging; it cannot change the outcome.
   */
  onFallback?: (report: WebSocketFallbackReport) => void;
}

/** The runtime's WebTransport, when it can negotiate protocols; Deno 2.x has one that cannot. */
function usableWebTransport(): typeof WebTransport | undefined {
  if (typeof WebTransport === 'undefined') return undefined;
  return 'protocol' in WebTransport.prototype ? WebTransport : undefined;
}

/**
 * The WebSocket delay the options give, 250 ms when unset; a TypeError or RangeError for one a timer cannot hold, or
 * for `handshakeTimeoutMs`, which it replaced.
 */
export function assertFallbackOptions(options: WebSocketFallbackOptions): number {
  if ('handshakeTimeoutMs' in options)
    throw new TypeError(
      'handshakeTimeoutMs was replaced by webSocketDelayMs: the WebSocket dial now races WebTransport',
    );
  const value: unknown = options.webSocketDelayMs;
  if (value === undefined) return 250;
  if (typeof value !== 'number') throw new TypeError('webSocketDelayMs must be a number of milliseconds');
  if (!Number.isFinite(value) || value < 0 || value > 2_147_483_647)
    throw new RangeError('webSocketDelayMs must be between 0 and 2147483647 milliseconds');
  return value;
}

function closeQuietly(transport: Dial, info?: { closeCode?: number; reason?: string }): void {
  try {
    transport.close(info);
  } catch {
    // A failed handshake may leave a transport that already refuses close().
  }
}

/**
 * How long a WebTransport session that is ready has to bring the relay's SETUP before the session moves to the
 * WebSocket (#544). A relay sends its SETUP within a round trip of the session's own.
 */
const SETUP_DEADLINE_MS = 2_000;

/**
 * How long after a failed WebTransport handshake, while the WebSocket dial is still in progress, WebTransport is dialed
 * again; doubled after each further failure. A short path blip fails the handshake at once and can hold up the WebSocket
 * dial's TCP connect for seconds: the retry lets WebTransport carry the session once the path is back, instead of
 * waiting for the connection deadline. A WebSocket ready sooner, as on a network that blocks UDP, never
 * sees one.
 */
const WEBTRANSPORT_RETRY_MS = 1_000;

/**
 * A send stream the session opened on a WebTransport whose relay has not sent its SETUP yet. It keeps what is written,
 * so that it can be written again on the WebSocket if the session moves there, and passes writes on without waiting
 * for them. Once the dial is settled it is a plain pass-through to the stream that carries it.
 */
class HeldSendStream {
  readonly writable: WritableStream<Uint8Array>;
  /** What the session opened it with, to open its replacement with. */
  readonly options: MoqtSendStreamOptions | undefined;
  /** What was written while held; unset once the dial is settled. */
  #chunks: Uint8Array[] | undefined = [];
  /** Resolves once the stream that carries it is decided: by {@link keep} or {@link moveTo}. */
  readonly #decided: Promise<void>;
  #decide!: () => void;
  #aborted: { reason: unknown } | undefined;
  #target: Promise<WritableStreamDefaultWriter<Uint8Array>>;
  #controller!: WritableStreamDefaultController;
  /** Rejects once the stream is aborted or fails, so a step blocked on the stream that carries it settles at once. */
  readonly #failed: Promise<never>;
  #fail!: (error: unknown) => void;
  /** The transport's `closed`, which a failure waits for (see {@link #follow}). */
  readonly #transportClosed: Promise<unknown>;

  constructor(
    opened: Promise<WritableStream<Uint8Array>>,
    options: MoqtSendStreamOptions | undefined,
    transportClosed: Promise<unknown>,
  ) {
    this.options = options;
    this.#transportClosed = transportClosed.catch(() => {});
    this.#target = opened.then((stream) => stream.getWriter());
    this.#target.catch(() => {});
    this.#failed = new Promise<never>((_, reject) => {
      this.#fail = reject;
    });
    this.#failed.catch(() => {});
    this.#decided = new Promise<void>((resolve) => {
      this.#decide = resolve;
    });
    const pending = <T>(step: Promise<T>): Promise<T> => Promise.race([step, this.#failed]);
    this.writable = new WritableStream<Uint8Array>({
      start: (controller) => {
        this.#controller = controller;
        // An abort reaches the stream that carries it at once, not after a write blocked on flow control (TA-16).
        controller.signal.addEventListener(
          'abort',
          () => {
            const reason = controller.signal.reason;
            this.#aborted = { reason };
            this.#fail(reason);
            this.#target.then((writer) => writer.abort(reason)).catch(() => {});
          },
          { once: true },
        );
      },
      write: async (chunk) => {
        // A copy (not slice(), which a Node Buffer answers with a view): the caller may reuse its buffer once the write
        // resolves, which it does at once while held.
        const bytes = new Uint8Array(chunk);
        if (this.#chunks) {
          this.#chunks.push(bytes);
          this.#target.then((writer) => writer.write(bytes)).catch(() => {});
          return;
        }
        await pending(this.#target.then((writer) => writer.write(bytes)));
      },
      // Not before the stream that carries it is decided, so the close resolves only once that stream's FIN is sent
      // (TA-15), and is not sent on a stream the session then moves off.
      close: async () => {
        await pending(this.#decided);
        await pending(this.#target.then((writer) => writer.close()));
      },
    });
  }

  /** The stream it was opened on carries it: from now on its failures are the session's. */
  keep(): void {
    this.#chunks = undefined;
    this.#follow();
    this.#decide();
  }

  /** Carry it on `opened` instead, written again from the start. */
  moveTo(opened: Promise<WritableStream<Uint8Array>>): void {
    const chunks = this.#chunks ?? [];
    this.#chunks = undefined;
    this.#target = opened.then((stream) => {
      const writer = stream.getWriter();
      if (this.#aborted) {
        writer.abort(this.#aborted.reason).catch(() => {});
        return writer;
      }
      for (const chunk of chunks) writer.write(chunk).catch(() => {});
      return writer;
    });
    this.#target.catch(() => {});
    this.#follow();
    this.#decide();
  }

  /**
   * Fail the stream the session holds when the one that carries it fails. Not before the transport's `closed` has had
   * the chance to settle: a relay that ends the session before its SETUP, a credentials refusal among them, fails the
   * streams too, and the session must read the close code first. The fallback's `closed` follows the dial's a few
   * steps behind; a reset of this stream alone waits one task.
   */
  #follow(): void {
    const fail = async (error: unknown) => {
      await Promise.race([this.#transportClosed, new Promise((resolve) => setTimeout(resolve, 0))]);
      if (this.#aborted) return;
      this.#fail(error);
      try {
        this.#controller.error(error);
      } catch {}
    };
    this.#target.then((writer) => writer.closed.catch(fail), fail);
  }
}

/**
 * A transport that dials WebTransport and, unless that is ready within the WebSocket delay, QMux over WebSocket
 * alongside it. The race is decided on the relay's SETUP, not on the handshake alone (#544): a WebTransport session
 * that is ready carries the session at once, but until the relay's first stream (its SETUP) arrives on it the
 * WebSocket dial is kept, and if that SETUP has not arrived within 2 seconds the session moves to the
 * WebSocket, its first writes written again there. A WebSocket ready before WebTransport carries the session outright.
 * A WebTransport handshake that fails while the WebSocket dial is in progress is tried again after 1 second, then 2, 4
 * and so on, one WebTransport dial at a time, until one of the dials is ready or the WebSocket dial fails: a short path
 * blip that fails the handshake at once can hold up the WebSocket's TCP connect for seconds too.
 * Before `ready` it stands in for the dials in progress; after, it is the dial's that carries the session.
 */
export class FallbackTransport implements MoqtTransport {
  /** Resolves once one of the dials is ready; rejects with the WebSocket dial's failure, or when closed first. */
  readonly ready: Promise<void>;
  /**
   * The `closed` of the dial that carries the session, with the application close code and reason from either end;
   * rejects with the dial's failure when neither came up (TA-9).
   */
  readonly closed: Promise<{
    /** The application close code. */
    closeCode: number;
    /** The close reason. */
    reason: string;
  }>;
  /** The incoming unidirectional streams of the dial that carries the session. */
  readonly incomingUnidirectionalStreams: ReadableStream<ReadableStream<Uint8Array>>;
  /** The incoming bidirectional streams of the dial that carries the session. */
  readonly incomingBidirectionalStreams: ReadableStream<BidirectionalStreamLike>;

  /** The dials not yet settled: in progress, ready and waiting for the relay's SETUP, or held in reserve. */
  readonly #dials = new Set<Dial>();
  /**
   * The WebTransport session's `getStats()`, once it carries the session for good and when it has one (a browser's
   * `WebTransport`). Absent before then and on WebSocket, which keeps none, so a reader that looks for the method finds
   * no stats to read.
   */
  getStats?: () => Promise<unknown>;

  /** The dial that carries the session for good. */
  #winner: Dial | undefined;
  /** A WebTransport session that is ready and carries the session while the relay's SETUP has not arrived on it. */
  #provisional: Dial | undefined;
  /** The send streams opened on {@link #provisional}. */
  readonly #held = new Set<HeldSendStream>();
  /** The provisional WebTransport's incoming unidirectional streams, read for the relay's SETUP, and that read. */
  #watch:
    | {
        dial: Dial;
        reader: ReadableStreamDefaultReader<ReadableStream<Uint8Array>>;
        next: Promise<ReadableStreamReadResult<ReadableStream<Uint8Array>>>;
      }
    | undefined;
  #framing: 'webtransport' | 'websocket' | undefined;
  #fallback: WebSocketFallbackReport | undefined;
  /** Ends the race without a winner; unset once it has ended. */
  #cancel: ((info?: { closeCode?: number; reason?: string }) => void) | undefined;
  /** The first dial to be ready. */
  readonly #ready: Promise<Dial>;
  /** The dial that carries the session for good. */
  readonly #settled: Promise<Dial>;

  /**
   * @param setupDeadlineMs How long a ready WebTransport session has to bring the relay's SETUP; internal, for tests.
   * @param retryMs How long after a failed WebTransport handshake it is dialed again while the WebSocket dial is in
   * progress, doubled after each failure; internal, for tests.
   */
  constructor(
    url: string,
    protocols: readonly string[],
    options: WebSocketFallbackOptions = {},
    setupDeadlineMs = SETUP_DEADLINE_MS,
    retryMs = WEBTRANSPORT_RETRY_MS,
  ) {
    const delayMs = assertFallbackOptions(options);

    const { ready, settled } = this.#race(url, protocols, delayMs, setupDeadlineMs, retryMs, options.onFallback);
    this.#ready = ready;
    this.#settled = settled;
    ready.catch(() => {});
    settled.catch(() => {});
    this.ready = ready.then(() => undefined);
    this.closed = settled.then((winner) => winner.closed as Promise<CloseInfo>);
    this.closed.catch(() => {});
    this.incomingUnidirectionalStreams = this.#incoming((winner) => winner.incomingUnidirectionalStreams, true);
    this.incomingBidirectionalStreams = this.#incoming((winner) => winner.incomingBidirectionalStreams, false);
  }

  /**
   * Which transport the session runs on, `@caprid/relay`'s `TransportFraming` narrowed to the two this transport
   * dials. `undefined` until `ready` resolves. It changes once, from `'webtransport'` to `'websocket'`, when the relay
   * sent no SETUP over WebTransport in time and the session moved.
   */
  get framing(): 'webtransport' | 'websocket' | undefined {
    return this.#framing;
  }

  /**
   * Why the WebSocket dial started, once it has: set whichever dial then carries the session. Given the late-SETUP
   * error, still `slow`, when WebTransport is ready but the relay's SETUP does not arrive on it in time; updated to
   * `failed` when a slow WebTransport handshake fails or the session moves to the WebSocket, and given each later
   * WebTransport dial's failure as its `error`; and given `toError` when the WebSocket dial fails, while the race is
   * undecided. A WebTransport dial made again that then carries the session leaves it as it was. It does not change once one
   * dial carries the session for good. `undefined` while WebTransport alone is dialing, or once it won alone.
   */
  get fallback(): WebSocketFallbackReport | undefined {
    return this.#fallback;
  }

  /** The protocol the peer of the dial carrying the session selected (TA-8); empty until `ready` resolves. */
  get protocol(): string {
    return (this.#winner ?? this.#provisional)?.protocol ?? '';
  }

  async createUnidirectionalStream(options?: MoqtSendStreamOptions): Promise<WritableStream<Uint8Array>> {
    const first = await this.#ready;
    if (this.#provisional === first) {
      const held = new HeldSendStream(first.createUnidirectionalStream(options), options, this.closed);
      this.#held.add(held);
      return held.writable;
    }
    return (await this.#settled).createUnidirectionalStream(options);
  }

  /** Opened once the race is decided: the session opens none before the relay's SETUP. */
  async createBidirectionalStream(): Promise<BidirectionalStreamLike> {
    return (await this.#settled).createBidirectionalStream();
  }

  /** Close the dial that carries the session (TA-10); before `ready`, cancel every dial in progress (TA-11). */
  close(info: { closeCode?: number; reason?: string } = {}): void {
    if (this.#winner) closeQuietly(this.#winner, info);
    else this.#cancel?.(info);
  }

  #race(
    url: string,
    protocols: readonly string[],
    delayMs: number,
    setupDeadlineMs: number,
    retryMs: number,
    onFallback: ((report: WebSocketFallbackReport) => void) | undefined,
  ): { ready: Promise<Dial>; settled: Promise<Dial> } {
    let resolveReady!: (dial: Dial) => void;
    let rejectReady!: (error: unknown) => void;
    let resolveSettled!: (dial: Dial) => void;
    let rejectSettled!: (error: unknown) => void;
    const ready = new Promise<Dial>((resolve, reject) => {
      resolveReady = resolve;
      rejectReady = reject;
    });
    const settled = new Promise<Dial>((resolve, reject) => {
      resolveSettled = resolve;
      rejectSettled = reject;
    });
    const fail = (error: unknown) => {
      rejectReady(error);
      rejectSettled(error);
    };

    let headStart: ReturnType<typeof setTimeout> | undefined;
    let setupTimer: ReturnType<typeof setTimeout> | undefined;
    /** Dials WebTransport again, while the WebSocket dial is in progress after a WebTransport handshake failed. */
    let retryTimer: ReturnType<typeof setTimeout> | undefined;
    let nextRetryMs = retryMs;
    let webTransportPending = false;
    let webTransportFailure: unknown;
    let webTransportFailed = false;
    /** Set when the runtime refused to construct the dial at all. */
    let webTransportRefused = false;
    /** Set when WebTransport was ready but the relay's SETUP did not arrive on it in time. */
    let setupMissed: WebSocketSessionError | undefined;
    let webSocketStarted = false;
    let webSocketReady: WebSocketTransport | undefined;
    let webSocketFailure: { error: unknown } | undefined;

    const end = (info?: { closeCode?: number; reason?: string }) => {
      this.#cancel = undefined;
      clearTimeout(headStart);
      clearTimeout(setupTimer);
      clearTimeout(retryTimer);
      for (const dial of this.#dials) closeQuietly(dial, info);
      this.#dials.clear();
    };
    this.#cancel = (info) => {
      // A WebTransport session the session already runs on is kept, and closed as the winner.
      const provisional = this.#provisional;
      if (provisional) {
        settle(provisional, 'webtransport');
        closeQuietly(provisional, info);
        return;
      }
      end(info);
      fail(new WebSocketSessionError('the dial was cancelled'));
    };
    /** `dial` carries the session for good: every other dial is closed. */
    const settle = (dial: Dial, framing: 'webtransport' | 'websocket') => {
      // A dial ready after the race ended lost it, or was cancelled.
      if (!this.#cancel) return closeQuietly(dial);
      this.#dials.delete(dial);
      end();
      if (framing === 'webtransport') for (const held of this.#held) held.keep();
      this.#held.clear();
      this.#provisional = undefined;
      this.#winner = dial;
      this.#framing = framing;
      const stats = (dial as Dial & { getStats?: unknown }).getStats;
      if (framing === 'webtransport' && typeof stats === 'function') {
        this.getStats = () => (stats as () => Promise<unknown>).call(dial);
      }
      // Settled before the callback, so a close() from it closes the winner rather than cancelling a dial.
      resolveReady(dial);
      resolveSettled(dial);
      // Nothing changes the report once the race has ended.
      if (framing === 'websocket' && this.#fallback) {
        try {
          onFallback?.(this.#fallback);
        } catch {}
      }
    };
    /** WebTransport is ready: the session runs on it while the relay's SETUP is awaited. */
    const provisional = (dial: Dial) => {
      if (!this.#cancel) return closeQuietly(dial);
      webTransportPending = false;
      // With no WebSocket to move to, there is nothing to wait for.
      if (webSocketFailure) return settle(dial, 'webtransport');
      clearTimeout(headStart);
      this.#provisional = dial;
      this.#framing = 'webtransport';
      const reader = dial.incomingUnidirectionalStreams.getReader();
      const next = reader.read();
      next.catch(() => {});
      this.#watch = { dial, reader, next };
      // The relay's first stream is its SETUP. One that ends the session before it, a credentials refusal among them,
      // is the session's to report, and is not retried over WebSocket.
      const keep = () => {
        if (this.#provisional === dial) settle(dial, 'webtransport');
      };
      next.then(keep, keep);
      Promise.resolve(dial.closed).then(keep, keep);
      setupTimer = setTimeout(() => missSetup(dial), setupDeadlineMs);
      resolveReady(dial);
    };
    const missSetup = (dial: Dial) => {
      if (this.#provisional !== dial || !this.#cancel) return;
      setupMissed = new WebSocketSessionError(
        `the relay sent no SETUP over WebTransport within ${setupDeadlineMs} ms of its session being ready`,
      );
      if (!webSocketStarted) return dialWebSocket();
      // Late, not failed: WebTransport may yet carry the session if its SETUP comes before the WebSocket is ready.
      this.#fallback = { from: 'webtransport', to: 'websocket', reason: 'slow', error: setupMissed };
      if (webSocketReady) moveTo(webSocketReady);
    };
    /** Move the session from the provisional WebTransport to the WebSocket, writing again what it wrote. */
    const moveTo = (webSocket: WebSocketTransport) => {
      const from = this.#provisional as Dial;
      // The session's writes so far were encoded for the version WebTransport selected.
      if (webSocket.protocol !== from.protocol) return settle(from, 'webtransport');
      // Now WebTransport has failed to carry the session.
      this.#fallback = { from: 'webtransport', to: 'websocket', reason: 'failed', error: setupMissed };
      for (const held of this.#held) held.moveTo(webSocket.createUnidirectionalStream(held.options));
      this.#held.clear();
      this.#watch?.reader.cancel().catch(() => {});
      this.#watch = undefined;
      settle(webSocket, 'websocket');
    };
    // Neither dial can still carry the session: the connection fails with the WebSocket dial's failure.
    const failIfLost = () => {
      if (!this.#cancel || webTransportPending || !webSocketFailure) return;
      if (this.#provisional) return settle(this.#provisional, 'webtransport');
      end();
      fail(webSocketFailure.error);
    };
    const webSocketFailed = (error: unknown) => {
      webSocketFailure = { error };
      // Only a WebTransport dial already under way can still carry the session.
      clearTimeout(retryTimer);
      if (this.#cancel && this.#fallback) this.#fallback = { ...this.#fallback, toError: error };
      failIfLost();
    };
    const dialWebSocket = () => {
      if (!this.#cancel || webSocketStarted) return;
      // WebTransport is ready: the WebSocket is dialed only once its SETUP is late.
      if (this.#provisional && !setupMissed) return;
      webSocketStarted = true;
      this.#fallback = setupMissed
        ? { from: 'webtransport', to: 'websocket', reason: 'slow', error: setupMissed }
        : webTransportPending
          ? { from: 'webtransport', to: 'websocket', reason: 'slow' }
          : webTransportFailed
            ? {
                from: 'webtransport',
                to: 'websocket',
                reason: webTransportRefused ? 'unavailable' : 'failed',
                error: webTransportFailure,
              }
            : { from: 'webtransport', to: 'websocket', reason: 'unavailable' };
      clearTimeout(headStart);
      let webSocket: WebSocketTransport;
      try {
        webSocket = new WebSocketTransport(toWebSocketUrl(url), protocols);
      } catch (error) {
        return webSocketFailed(error);
      }
      this.#dials.add(webSocket);
      webSocket.ready.then(
        () => {
          if (!this.#cancel) return closeQuietly(webSocket);
          webSocketReady = webSocket;
          // Held while WebTransport's SETUP may still come; moved to at once when it is already late.
          if (!this.#provisional) return settle(webSocket, 'websocket');
          if (setupMissed) return moveTo(webSocket);
          // A held WebSocket that ends is no longer one to move to.
          const lost = (outcome: unknown) => {
            if (webSocketReady !== webSocket || this.#winner === webSocket || !this.#cancel) return;
            webSocketReady = undefined;
            this.#dials.delete(webSocket);
            webSocketFailed(
              outcome instanceof Error
                ? outcome
                : new WebSocketSessionError('the WebSocket closed while held in reserve', {
                    close: outcome as CloseInfo,
                  }),
            );
          };
          webSocket.closed.then(lost, lost);
        },
        (error: unknown) => {
          this.#dials.delete(webSocket);
          webSocketFailed(error);
        },
      );
    };

    const NativeWebTransport = usableWebTransport();
    /** Dial WebTransport; false when the runtime refused to construct the dial. */
    const dialWebTransport = (Native: typeof WebTransport): boolean => {
      let dial: Dial;
      try {
        dial = new Native(url, { protocols: [...protocols] }) as unknown as Dial;
      } catch (error) {
        // A runtime that refuses the dial outright (a policy, a URL it will not take) falls back too. Refusing one
        // made again, it is the last WebTransport failure, and no further one is made.
        webTransportFailure = error;
        webTransportFailed = true;
        webTransportRefused = true;
        if (this.#cancel && this.#fallback) this.#fallback = { ...this.#fallback, error };
        return false;
      }
      dial.closed.catch(() => {});
      this.#dials.add(dial);
      webTransportPending = true;
      dial.ready.then(
        () => provisional(dial),
        (error: unknown) => {
          webTransportPending = false;
          webTransportFailure = error;
          webTransportFailed = true;
          // Slow, then failed: the WebSocket dial is already under way, and now WebTransport could not have won. A
          // retry that fails too gives the report its own failure.
          if (this.#cancel && this.#fallback && this.#fallback.reason !== 'unavailable') {
            this.#fallback = {
              from: 'webtransport',
              to: 'websocket',
              reason: 'failed',
              error,
              ...(webSocketFailure ? { toError: webSocketFailure.error } : {}),
            };
          }
          if (this.#dials.delete(dial)) closeQuietly(dial);
          dialWebSocket();
          failIfLost();
          retryLater(Native);
        },
      );
      return true;
    };
    /**
     * WebTransport failed while the WebSocket dial is in progress: dial it again after a backoff, racing the WebSocket,
     * so a path that failed the handshake for a moment does not leave the connection waiting on a WebSocket dial alone.
     */
    const retryLater = (Native: typeof WebTransport) => {
      if (!this.#cancel || !webSocketStarted || webSocketReady || webSocketFailure || webTransportPending) return;
      clearTimeout(retryTimer);
      retryTimer = setTimeout(() => {
        retryTimer = undefined;
        if (!this.#cancel || webSocketReady || webSocketFailure || webTransportPending) return;
        dialWebTransport(Native);
      }, nextRetryMs);
      nextRetryMs = Math.min(nextRetryMs * 2, 2_147_483_647);
    };
    if (!NativeWebTransport || !dialWebTransport(NativeWebTransport)) {
      dialWebSocket();
      return { ready, settled };
    }
    headStart = setTimeout(dialWebSocket, delayMs);
    return { ready, settled };
  }

  /**
   * The incoming streams of the dial that carries the session, one at a time; the readable ends with that dial's
   * (TA-12). `watched` is the unidirectional one, whose first stream a provisional WebTransport may already have read.
   */
  #incoming<S>(select: (winner: Dial) => ReadableStream<S>, watched: boolean): ReadableStream<S> {
    let reader: ReadableStreamDefaultReader<S> | undefined;
    let cancelled: { reason: unknown } | undefined;
    /** Settles once the stream read while watching for the relay's SETUP, if any, is enqueued. */
    let primed: Promise<void> = Promise.resolve();
    return new ReadableStream<S>(
      {
        start: (controller) => {
          this.#settled.then(
            (winner) => {
              const watch = watched && this.#watch?.dial === winner ? this.#watch : undefined;
              if (watched) this.#watch = undefined;
              // Cancelled before the race was decided: the winner's streams are refused, not left unread.
              if (cancelled) {
                (watch ? watch.reader.cancel(cancelled.reason) : select(winner).cancel(cancelled.reason)).catch(
                  () => {},
                );
                return;
              }
              reader = (watch?.reader as ReadableStreamDefaultReader<S> | undefined) ?? select(winner).getReader();
              const taken = reader;
              primed = (async () => {
                if (watch) {
                  const first = await watch.next.catch(() => undefined);
                  if (first && !first.done) {
                    try {
                      controller.enqueue(first.value as S);
                    } catch {}
                  }
                }
                taken.closed.then(
                  () => {
                    try {
                      controller.close();
                    } catch {}
                  },
                  (error: unknown) => {
                    try {
                      controller.error(error);
                    } catch {}
                  },
                );
              })();
            },
            (error: unknown) => {
              try {
                controller.error(error);
              } catch {}
            },
          );
        },
        pull: async (controller) => {
          try {
            await this.#settled;
          } catch {
            return;
          }
          await primed;
          // `start` took the reader in the turn the race was decided, ahead of any pull.
          if (!reader) return;
          const result = await reader.read().catch(() => undefined);
          if (!result || result.done) return;
          try {
            controller.enqueue(result.value);
          } catch {}
        },
        cancel: async (reason) => {
          if (reader) await reader.cancel(reason);
          else cancelled = { reason };
        },
      },
      { highWaterMark: 0 },
    );
  }
}

/** The `wss:` URL for an `https:` endpoint (and `ws:` for `http:`), path and query unchanged. */
export function toWebSocketUrl(url: string): string {
  const parsed = new URL(url);
  switch (parsed.protocol) {
    case 'https:':
    case 'wss:':
      return `wss:${url.slice(parsed.protocol.length)}`;
    case 'http:':
    case 'ws:':
      return `ws:${url.slice(parsed.protocol.length)}`;
    default:
      throw new TypeError(`a WebSocket transport dials an https: URL, not ${parsed.protocol}`);
  }
}
