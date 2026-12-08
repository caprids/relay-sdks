import {
  type Goaway,
  type KeyValuePair,
  MOQT_PROTOCOL_IDS,
  type MoqtProtocolId,
  type MoqtSessionCallbacks,
  type MoqtTransport,
  SETUP_OPTION,
} from '@caprid/moq-core';

import { connectedError, connectingError, isCredentialRefusal, RelayError, transportError } from './errors.js';
import { DEFAULT_KEEP_ALIVE_MS, type KeepAlive, watchTransport } from './keep-alive.js';
import { DEFAULT_ENDPOINT, endpointUrl, roomEndpoint } from './room-endpoint.js';

/** setTimeout stores its delay in a signed 32-bit integer; a larger one wraps and fires at once. */
export const MAX_TIMEOUT_MS = 2_147_483_647;

/**
 * Reject a deadline a timer cannot hold, so a larger number never means a shorter wait. A value
 * that is not a number is a TypeError; a number outside (0, 2147483647] is a RangeError.
 */
export function assertTimeoutMs(name: string, value: unknown): void {
  if (typeof value !== 'number') throw new TypeError(`${name} must be a number of milliseconds`);
  if (!Number.isFinite(value) || value <= 0 || value > MAX_TIMEOUT_MS) {
    throw new RangeError(`${name} must be between 0 (exclusive) and ${MAX_TIMEOUT_MS} milliseconds`);
  }
}

/**
 * Supply a browser transport or a compatible implementation in another runtime. Called once per
 * connection with the endpoint URL (the token already in its `jwt` query parameter) and the MOQT
 * protocol IDs to offer, in preference order: `moqt-22`, then `moqt-20` as a fallback.
 */
export type RelayTransportFactory = (
  url: string,
  protocols: string[],
) => {
  /** The transport the MOQT session runs on. */
  transport: MoqtTransport;
  /** Resolves once the transport can open streams; a rejection fails the connect call. */
  ready: Promise<void>;
  /**
   * What the transport carries. `'webtransport'` (the default) is a WebTransport session, whose
   * CONNECT request carries the URL. `'native-quic'` is MOQT directly on a QUIC connection: the
   * adapter dials only the URL's host and port, and the core sends the path, query and authority
   * in SETUP. `'websocket'` is QMux over a WebSocket (`@caprid/relay-websocket`), whose upgrade
   * request carries the URL as a CONNECT does. Read once `ready` has resolved, for the SETUP, and again once the relay's
   * SETUP has arrived, for what the connection reports: a fallback factory may move the session from one transport to
   * another between the two, as long as both take the same SETUP.
   */
  framing?: TransportFraming;
  /**
   * For client diagnostics, optional: set by a factory that falls back from one transport to another, saying why. Read
   * when the connection attempt ends, ready or failed. `@caprid/relay-websocket`'s `withWebSocketFallback` sets it
   * once its WebSocket dial starts.
   */
  readonly fallback?: TransportFallback | undefined;
};

/** What carries a connection: a {@link RelayTransportFactory}'s `framing`. */
export type TransportFraming = 'webtransport' | 'native-quic' | 'websocket';

/** Why a transport factory dialed a second transport: a {@link RelayTransportFactory}'s `fallback`. */
export interface TransportFallback {
  /** The framing it fell back from. */
  readonly from: TransportFraming;
  /** The framing it dialed instead. Whichever the factory settled on carries the connection: see its `framing`. */
  readonly to: TransportFraming;
  /**
   * `unavailable`: the runtime has no usable `from` transport. `slow`: its handshake had not completed within the
   * factory's head start, or (with `error`) the relay's SETUP was late on it; `from` may still carry the connection.
   * `failed`: it failed, or the connection moved off it, with `error`.
   */
  readonly reason: 'unavailable' | 'slow' | 'failed';
  /**
   * What the `from` dial failed with, or what refused it: with `failed`, with `unavailable` when the runtime refused the
   * dial outright, and with `slow` when the relay's SETUP was late on it.
   */
  readonly error?: unknown;
  /**
   * What the `to` dial failed with, when it failed while the `from` dial could still carry the connection: why the
   * fallback did not help a connection that then failed or timed out. A `CONNECTION_TIMEOUT` carries it as its `cause`.
   */
  readonly toError?: unknown;
}

/**
 * A token together with when the relay stops honoring it. moq-relay ends a session at its grant's deadline, which is
 * the token's expiry, and a live session cannot take a new token; supervised connections replace theirs before then.
 */
export interface RelayCredential {
  /** The token, carried in the endpoint's jwt query parameter. An empty one sends no token. */
  token: string;
  /** When the relay ends a session the token admitted: the JWT's `exp`, or the grant's deadline if it is earlier. */
  expiresAt: Date;
}

/** How a WebTransport session keeps its path alive while it carries nothing: {@link ConnectRelayOptions.keepAlive}. */
export interface RelayKeepAliveOptions {
  /**
   * How long the session may go without sending or receiving any MoQT data before it opens a PADDING stream, and how
   * often it opens another while that stays true. Default 1000, maximum 2147483647.
   */
  intervalMs?: number;
}

/**
 * Connection options shared by connectRelaySubscriber and connectRelayPublisher: endpoint, token,
 * lifetime signal, connection deadline, and transport injection. Each role's options extend this
 * with what only that role uses: {@link ConnectRelaySubscriberOptions} and
 * `ConnectRelayPublisherOptions`.
 */
export interface ConnectRelayOptions {
  /**
   * Relay's HTTPS WebTransport endpoint, including any endpoint path. Left out, the connection dials
   * {@link DEFAULT_ENDPOINT} rooted at the token's `root` claim, read without verifying the token: the URL `roomEndpoint`
   * builds from that root. `getToken` is then required, and a token that names no usable root is a TypeError or
   * RangeError before the transport is used. Pass `url` for another relay, region or room.
   */
  url?: string;
  /**
   * Resolve a connection token. Relay carries it in the endpoint's jwt query parameter.
   * An explicit jwt in the URL wins, and the provider is not called in that case. An empty jwt
   * in the URL is a RangeError, raised before the provider or the transport is used. Return a
   * {@link RelayCredential} to say when the token expires; for a bare token the connection reads
   * the JWT's `exp` claim, without verifying it. The provider runs once per connection: a live
   * session keeps the token it connected with until the relay ends it at that expiry.
   */
  getToken?: () => string | RelayCredential | undefined | Promise<string | RelayCredential | undefined>;
  /** Aborting closes the connection, including after the connect call has resolved. */
  signal?: AbortSignal;
  /** Deadline for token resolution, transport connection, and protocol SETUP. Default 10 seconds, maximum 2147483647. */
  connectTimeoutMs?: number;
  /**
   * Create the transport. Defaults to {@link webTransport}, the runtime's WebTransport; a runtime without it, or whose
   * WebTransport cannot negotiate protocols, fails with `TRANSPORT_UNAVAILABLE` unless this is supplied. Wrap
   * `webTransport()` to observe or close the transports a connection opens.
   */
  createTransport?: RelayTransportFactory;
  /**
   * Keep a WebTransport session's path alive while it carries nothing. Once the session has neither sent nor received
   * any MoQT data (a stream opened, a chunk read or written, a control message) for `intervalMs`, it opens one MoQT
   * PADDING stream (type 0x132B3E28, which the relay reads and discards), and another every `intervalMs` while that
   * stays true. A session that is sending or receiving media sends none. Without it a browser page that only listens
   * sends nothing, so after a network change the relay never learns its new address, and the session ends at the
   * browser's idle timeout (about 9 s in Chrome against moq-relay 0.17.x) instead of migrating.
   *
   * On by default, every 1000 ms; `{ intervalMs }` sets the interval and `false` turns it off. Only a `'webtransport'`
   * framing uses it: native QUIC (`@caprid/relay-quic`) has its transport's own keep-alive, and a WebSocket runs over
   * TCP.
   */
  keepAlive?: false | RelayKeepAliveOptions;
}

/** Options for connectRelaySubscriber: the shared connection options plus the request deadline. */
export interface ConnectRelaySubscriberOptions extends ConnectRelayOptions {
  /** Deadline for an initial subscription response, not for silence on an accepted track. Default 10 seconds, maximum 2147483647. */
  requestTimeoutMs?: number;
}

interface Session {
  ready: Promise<void>;
  destroy(error?: unknown): void;
}

/** A connected session together with the connection lifetime its public handle exposes. */
interface RelaySessionLifetime<T extends Session> {
  session: T;
  /** Settles once the connection has ended, carrying the error that ended it if any. */
  closed: Promise<{ error?: unknown }>;
  /**
   * Observe the closure in the turn it happens, before the session tears its requests down; an
   * observer added after the end is told at once. The returned function removes the observer.
   */
  observeClosed(observer: (error?: unknown) => void): () => void;
  transportClosed: MoqtTransport['closed'];
  /** The MOQT version the transport negotiated, which selects the core's parameter codec. */
  protocol: MoqtProtocolId;
  /** When the relay ends the session for the credential's expiry, if known. */
  expiresAt: Date | undefined;
  /** Which transport carries the connection: the factory's `framing`, `'webtransport'` when it named none. */
  framing: TransportFraming;
  /**
   * Whether the session's token grants no publishing at all, read from its claims without verifying it (see
   * {@link grantsNoPublishing}). A session's grant cannot change, so the relay will never solicit any namespace.
   */
  noPublishGrant: boolean;
  /** Throws the closing error once the connection has ended. */
  assertOpen(): void;
  /** Close the connection. Idempotent. */
  close(): void;
}

const dialWebTransport: RelayTransportFactory = (url, protocols) => {
  if (typeof WebTransport === 'undefined') {
    throw new RelayError(
      'TRANSPORT_UNAVAILABLE',
      'WebTransport is unavailable; in Node, import from @caprid/relay/node (needs @caprid/relay-quic), or supply createTransport with a transport adapter for this runtime',
      'connecting',
    );
  }
  // Deno 2.x and Firefox before 155 have a global that ignores protocols and has no protocol getter, so
  // it could never agree on a MOQT version; refuse it here rather than hang waiting for a SETUP that cannot come.
  if (!('protocol' in WebTransport.prototype)) {
    throw new RelayError(
      'TRANSPORT_UNAVAILABLE',
      'WebTransport in this runtime cannot negotiate protocols (Firefox needs 155 or later); supply createTransport with a transport adapter for this runtime',
      'connecting',
    );
  }

  const transport = new WebTransport(url, { protocols });
  return { transport, ready: transport.ready, framing: 'webtransport' };
};

/**
 * The transport factory the connect functions use when `createTransport` is left out: the runtime's `WebTransport`,
 * offering the MOQT protocols as WebTransport protocols, with `framing: 'webtransport'`. A runtime without
 * `WebTransport`, or whose `WebTransport` cannot negotiate protocols (Deno 2.x, Firefox before 155), fails the
 * connection with `TRANSPORT_UNAVAILABLE`.
 *
 * Wrap it to watch or interrupt the transports a connection opens, such as closing them to test recovery:
 *
 * ```ts
 * const dial = webTransport();
 * const open = new Set<MoqtTransport>();
 * const createTransport: RelayTransportFactory = (url, protocols) => {
 *   const connection = dial(url, protocols);
 *   open.add(connection.transport);
 *   return connection;
 * };
 * ```
 */
export function webTransport(): RelayTransportFactory {
  return dialWebTransport;
}

const utf8 = new TextEncoder();

/**
 * The setup options the endpoint URL needs in CLIENT_SETUP for a framing (TA-6). On native QUIC,
 * PATH (the path-abempty and `?query`, the resolved jwt included) and AUTHORITY take the place of
 * the CONNECT request a WebTransport session sends; on a WebTransport session, or a WebSocket whose
 * upgrade request carries the URL as a CONNECT does, neither may be sent (draft-22 §9.1.2, §9.1.1).
 */
function endpointSetupOptions(framing: unknown, url: URL): KeyValuePair[] {
  if (framing === undefined || framing === 'webtransport' || framing === 'websocket') return [];
  if (framing !== 'native-quic')
    throw new RelayError(
      'TRANSPORT_ERROR',
      `createTransport returned an unknown framing ${JSON.stringify(framing)}; expected 'webtransport', 'native-quic' or 'websocket'`,
      'connecting',
    );
  // URL.search is empty for both an absent and an empty query, but `?` with nothing after it is a
  // present, empty query that PATH keeps. A path cannot contain `?` and the endpoint has no
  // fragment, so the query is everything in href from the first `?`.
  const queryStart = url.href.indexOf('?');
  const path = url.pathname + (queryStart === -1 ? '' : url.href.slice(queryStart));
  return [
    { type: SETUP_OPTION.PATH, value: utf8.encode(path) },
    { type: SETUP_OPTION.AUTHORITY, value: utf8.encode(url.host) },
  ];
}

/**
 * The keep-alive interval the options ask for, or `undefined` for none: {@link DEFAULT_KEEP_ALIVE_MS} when left out. A
 * value that is neither `false` nor an object is a TypeError; an interval a timer cannot hold, as for any deadline.
 */
function keepAliveIntervalMs(option: unknown): number | undefined {
  if (option === undefined) return DEFAULT_KEEP_ALIVE_MS;
  if (option === false) return undefined;
  if (typeof option !== 'object' || option === null)
    throw new TypeError('keepAlive must be false, or an object such as { intervalMs: 1000 }');
  const { intervalMs = DEFAULT_KEEP_ALIVE_MS } = option as { intervalMs?: unknown };
  assertTimeoutMs('keepAlive.intervalMs', intervalMs);
  return intervalMs as number;
}

/**
 * Fail the connection unless the transport negotiated one of the offered protocols, `moqt-22` or `moqt-20` (TA-8). It
 * backs up TA-7, which makes `ready` reject on no selection or an unoffered one; Chromium resolves `ready` anyway, with
 * an empty `protocol`.
 */
function assertNegotiatedProtocol(protocol: unknown): void {
  if ((MOQT_PROTOCOL_IDS as readonly unknown[]).includes(protocol)) return;
  const received = typeof protocol === 'string' && protocol.length > 0 ? JSON.stringify(protocol) : 'none';
  const offered = MOQT_PROTOCOL_IDS.map((id) => `"${id}"`).join(', ');
  throw new RelayError(
    'TRANSPORT_ERROR',
    `Relay transport negotiated ${received}, not one of the offered protocols ${offered}`,
    'connecting',
  );
}

/**
 * Internal to the SDK's entry points, never part of the public options: resolves the transport factory in place of
 * `createTransport`, inside the connection's deadline and signal and after the token. `@caprid/relay/node` loads its
 * adapter here. A failure is passed through as it is thrown.
 */
export const resolveTransport = Symbol('resolveTransport');

/**
 * Internal to the supervisors, never part of the public options: told the endpoint a connection dialed, before the
 * provider's token was added, and what carries it, once the connection is up. A supervisor given no `url` dials the
 * endpoint from then on; one with diagnostics records the framing.
 */
export const reportEndpoint = Symbol('reportEndpoint');

/**
 * Internal to the supervisors, never part of the public options: a GOAWAY on a connection whose SETUP the relay has
 * sent goes here, with its New Session URI and timeout, even one read with the SETUP before the connect call returns,
 * and the connection keeps serving until the relay closes it or the supervisor does (draft-22 §6.6.1). It can be told
 * more than once for one connection: a duplex connection hears the GOAWAY on both its halves. Without it, a GOAWAY
 * ends the connection with `GOAWAY`, as the primitives document. A GOAWAY before the relay's SETUP fails the attempt
 * either way.
 */
export const onSessionGoaway = Symbol('onSessionGoaway');

/**
 * Internal to the supervisors, never part of the public options: told how each connection attempt went, once it ends,
 * ready or failed, for client diagnostics. See {@link DialReport}.
 */
export const reportDial = Symbol('reportDial');

/** What a connection attempt reached, as {@link reportDial} hears it. Each field is absent when the attempt never got that far. */
export interface DialReport {
  /** The endpoint dialed, before the provider's token was added. */
  endpoint?: string;
  /** What carries the connection, once ready; on a failure, what the factory said at the end. */
  framing?: TransportFraming;
  /** Why the factory fell back to a second transport, if it did. */
  fallback?: TransportFallback;
  /** The transport, once the connection is up. */
  transport?: MoqtTransport;
}

/**
 * The options only the SDK's own entry points and supervisors pass: see {@link resolveTransport}, {@link reportEndpoint},
 * {@link reportDial}, {@link onSessionGoaway}.
 */
export interface RelaySessionHooks {
  [resolveTransport]?: () => Promise<RelayTransportFactory>;
  [reportEndpoint]?: (endpoint: string, framing: TransportFraming) => void;
  [reportDial]?: (report: DialReport) => void;
  [onSessionGoaway]?: (goaway: Goaway) => void;
}

/** The options {@link openRelaySession} reads: the public ones, plus the internal hooks. */
export type RelaySessionOptions = ConnectRelayOptions & RelaySessionHooks;

/**
 * Shared transport/auth lifetime for the subscribe and publish session drivers. It validates only
 * the shared options; each role checks its own options before calling it.
 */
export async function openRelaySession<T extends Session>(
  options: RelaySessionOptions,
  createSession: (
    transport: MoqtTransport,
    callbacks: Pick<MoqtSessionCallbacks, 'onReady' | 'onClosed' | 'onGoaway'>,
    setupOptions: KeyValuePair[],
  ) => T,
): Promise<RelaySessionLifetime<T>> {
  const given = options.url === undefined ? undefined : endpointUrl(options.url);
  if (!given && !options.getToken) throw new TypeError(noRoot('there is no getToken'));

  const timeoutMs = options.connectTimeoutMs ?? 10_000;
  assertTimeoutMs('connectTimeoutMs', timeoutMs);
  const keepAliveMs = keepAliveIntervalMs(options.keepAlive);

  options.signal?.throwIfAborted();

  let transport: MoqtTransport | undefined;
  let session: T | undefined;
  /** Watches the session's traffic on a WebTransport session with the keep-alive on; started once the session is up. */
  let keepAlive: KeepAlive | undefined;
  let stopped = false;
  let stopError: unknown;
  let rejectConnect!: (error: unknown) => void;
  let resolveClosed!: (info: { error?: unknown }) => void;
  const interrupted = new Promise<never>((_, reject) => {
    rejectConnect = reject;
  });
  const closed = new Promise<{ error?: unknown }>((resolve) => {
    resolveClosed = resolve;
  });
  const closureObservers = new Set<(error?: unknown) => void>();
  let closedInfo: { error?: unknown } = {};

  const finish = (info: { error?: unknown } = {}): void => {
    if (stopped) return;

    stopped = true;
    closedInfo = info;
    stopError =
      info.error !== undefined ? info.error : new RelayError('CLOSED', 'Relay connection is closed', 'connection');
    clearTimeout(timer);
    keepAlive?.stop();
    options.signal?.removeEventListener('abort', onAbort);

    // Settle before synchronous user callbacks run during session teardown.
    resolveClosed(info);
    rejectConnect(stopError);
    // Subscriptions hear the closure in this turn. The session fails a pending request before it
    // reports an unexpected closure, so this is how a lost connection is kept from reading as a
    // rejection.
    for (const observer of [...closureObservers]) observer(info.error);
    closureObservers.clear();

    if (session) {
      session.destroy(info.error);
    } else {
      try {
        transport?.close();
      } catch {
        // A failed handshake may leave a transport that already refuses close().
      }
    }
  };

  const onAbort = (): void => finish({ error: options.signal?.reason });
  const timer = setTimeout(() => {
    // A fallback dial that failed while the first transport hung is why the fallback did not help.
    const cause = readQuietly(() => dial.created?.fallback?.toError);
    finish({
      error: new RelayError(
        'CONNECTION_TIMEOUT',
        'Relay connection timed out',
        'connecting',
        cause === undefined ? undefined : { cause },
      ),
    });
  }, timeoutMs);

  options.signal?.addEventListener('abort', onAbort, { once: true });

  const assertOpen = (): void => {
    if (stopped) throw stopError;
  };

  let established = false;
  let usingTransport = false;
  /** What the attempt reached, for {@link reportDial}. */
  const dial: { endpoint?: string; created?: ReturnType<RelayTransportFactory> } = {};
  let expiresAt: Date | undefined;
  let noPublishGrant = false;
  let peerClose: unknown;
  // Set in the turn server SETUP arrives, ahead of `established`: a failure in between is no credentials refusal.
  let setupReceived = false;
  const connectFailure = (error: unknown): RelayError =>
    setupReceived ? transportError(error, 'connecting') : connectingError(error, peerClose);
  const establish = async (): Promise<{
    session: T;
    transport: MoqtTransport;
    endpoint: string;
    framing: TransportFraming;
  }> => {
    let issued: Issued | undefined;
    if (!given?.searchParams.has('jwt') && options.getToken) {
      const resolved = await options.getToken();

      assertOpen();
      issued = credential(resolved);
    }
    const target = dialTarget(given, issued);
    const { url, endpoint } = target;
    expiresAt = target.expiresAt;
    noPublishGrant = target.noPublishGrant;
    dial.endpoint = endpoint;

    let createTransport = options.createTransport ?? dialWebTransport;
    const resolve = options[resolveTransport];
    if (resolve) {
      assertOpen();
      createTransport = await resolve();
    }

    assertOpen();
    usingTransport = true;
    const created = createTransport(url.href, [...MOQT_PROTOCOL_IDS]);
    dial.created = created;

    transport = created.transport;
    // WebTransport.closed may reject alongside ready, before a session can observe it. Registered before the
    // session's own handler, so a peer close is recorded by the time the session reports it.
    void transport.closed.then(
      (info) => {
        peerClose = info;
      },
      () => {},
    );
    // A custom factory can synchronously abort before returning its transport.
    if (stopped) {
      void created.ready.catch(() => {});
      try {
        transport.close();
      } catch {
        // The factory may have closed it while aborting.
      }
      assertOpen();
    }

    await created.ready;
    assertOpen();
    assertNegotiatedProtocol(transport.protocol);
    // Read once, so the connection reports the framing its SETUP was built for.
    const framing: unknown = created.framing;
    const setupOptions = endpointSetupOptions(framing, url);
    // endpointSetupOptions admitted the framing: undefined is a WebTransport session.
    if (keepAliveMs !== undefined && (framing ?? 'webtransport') === 'webtransport')
      keepAlive = watchTransport(transport);

    session = createSession(
      keepAlive?.transport ?? transport,
      {
        onReady: () => {
          setupReceived = true;
        },
        onClosed: (info) => {
          if (info.error !== undefined) {
            finish({ error: established ? connectedError(info.error, peerClose) : connectFailure(info.error) });
          } else if (established && isCredentialRefusal(peerClose)) {
            // The session reports the peer's close without its code; a credentials code ends a live session too.
            finish({ error: connectedError(peerClose) });
          } else {
            finish(info);
          }
        },
        onGoaway: (goaway) => {
          const migrate = options[onSessionGoaway];
          // From the relay's SETUP on, the session serves: a GOAWAY read with it, before this call returns, is the
          // supervisor's to rotate on, as one after it is. Only a GOAWAY before SETUP fails the attempt.
          if (setupReceived && migrate) {
            if (!stopped) migrate(goaway);
            return;
          }
          finish({
            error: new RelayError(
              'GOAWAY',
              'Relay requested session migration; open a new connection',
              established ? 'connection' : 'connecting',
            ),
          });
        },
      },
      setupOptions,
    );

    await session.ready;
    assertOpen();
    // A fallback factory may have moved the session to another transport that takes the same SETUP before the relay's
    // arrived; endpointSetupOptions admitted the first read, one of the three or absent, which is WebTransport.
    const carried = readQuietly(() => created.framing);
    const final =
      framing !== 'native-quic' && (carried === 'webtransport' || carried === 'websocket')
        ? carried
        : ((framing ?? 'webtransport') as TransportFraming);
    return { session, transport, endpoint, framing: final };
  };

  let connected: Awaited<ReturnType<typeof establish>>;

  try {
    connected = await Promise.race([establish(), interrupted]);
    assertOpen();
  } catch (error) {
    const failure = stopped ? stopError : usingTransport ? connectFailure(error) : error;
    finish({ error: failure });
    reportAttempt(options, dial);
    throw failure;
  }

  clearTimeout(timer);
  established = true;
  // Only once the session is up, so the setup exchange is the first thing on the wire, and only while WebTransport
  // still carries it.
  if (keepAliveMs !== undefined && connected.framing === 'webtransport') keepAlive?.start(keepAliveMs);
  else keepAlive?.stop();
  reportAttempt(options, dial, connected.framing, connected.transport);
  options[reportEndpoint]?.(connected.endpoint, connected.framing);

  return {
    session: connected.session,
    closed,
    observeClosed: (observer) => {
      if (stopped) {
        observer(closedInfo.error);
        return () => {};
      }
      closureObservers.add(observer);
      return () => {
        closureObservers.delete(observer);
      };
    },
    transportClosed: connected.transport.closed,
    // assertNegotiatedProtocol admitted it before the session started.
    protocol: connected.transport.protocol as MoqtProtocolId,
    expiresAt,
    framing: connected.framing,
    noPublishGrant,
    assertOpen,
    close: () => finish(),
  };
}

/** What `get` returns, or `undefined` when it throws: a factory's fields may be getters. */
function readQuietly<T>(get: () => T): T | undefined {
  try {
    return get();
  } catch {
    return undefined;
  }
}

/**
 * Tell {@link reportDial} what an attempt reached. A factory's `framing` and `fallback` may be getters: one that throws
 * reads as absent, and a report that throws is the supervisor's, not the connection's, failure.
 */
function reportAttempt(
  options: RelaySessionOptions,
  dial: { endpoint?: string; created?: ReturnType<RelayTransportFactory> },
  framing?: TransportFraming,
  transport?: MoqtTransport,
): void {
  const report = options[reportDial];
  if (!report) return;
  const read = <T>(get: () => T): T | undefined => {
    try {
      return get();
    } catch {
      return undefined;
    }
  };
  const fallback = read(() => dial.created?.fallback);
  // A factory that names no framing is WebTransport, as a ready connection reads it.
  const reached = framing ?? (dial.created ? (read(() => dial.created?.framing) ?? 'webtransport') : undefined);
  try {
    report({
      ...(dial.endpoint === undefined ? {} : { endpoint: dial.endpoint }),
      ...(reached === undefined ? {} : { framing: reached }),
      ...(fallback ? { fallback } : {}),
      ...(transport === undefined ? {} : { transport }),
    });
  } catch {
    // Diagnostics never fail a connection.
  }
}

/** A token the provider returned, and its expiry if the provider gave one. */
interface Issued {
  token: string;
  expiresAt?: Date;
}

/** Check what `getToken` returned and split it into the token and its expiry, if given. */
function credential(resolved: unknown): Issued {
  if (resolved === undefined) return { token: '' };
  if (typeof resolved === 'string') return { token: resolved };
  if (typeof resolved !== 'object' || resolved === null)
    throw new TypeError('getToken must return a string, a RelayCredential or undefined');
  const { token, expiresAt } = resolved as { token?: unknown; expiresAt?: unknown };
  if (typeof token !== 'string') throw new TypeError('RelayCredential.token must be a string');
  if (!(expiresAt instanceof Date)) throw new TypeError('RelayCredential.expiresAt must be a Date');
  if (Number.isNaN(expiresAt.getTime())) throw new RangeError('RelayCredential.expiresAt is an invalid Date');
  return { token, expiresAt: new Date(expiresAt.getTime()) };
}

/**
 * Where a connection dials: the endpoint as given, or with none DEFAULT_ENDPOINT rooted at the token's `root` claim
 * ("Token-rooted endpoint" in spec/behavior.md). `url` carries the provider's token in `jwt`, and `endpoint` is the URL
 * before it was added. Without `issued`, the token is the `jwt` already on the endpoint, if any.
 */
function dialTarget(
  given: URL | undefined,
  issued: Issued | undefined,
): { url: URL; endpoint: string; expiresAt: Date | undefined; noPublishGrant: boolean } {
  const token = issued ? issued.token : (given?.searchParams.get('jwt') ?? '');
  const claims = jwtClaims(token);
  const url = given ?? tokenRootedEndpoint(token, claims);
  const endpoint = url.href;
  if (issued && token.length > 0) url.searchParams.set('jwt', token);
  return {
    url,
    endpoint,
    expiresAt: issued?.expiresAt ?? claimsExpiry(claims),
    noPublishGrant: grantsNoPublishing(claims),
  };
}

/** Why a connection given no endpoint has none to dial, and what to do instead. */
const noRoot = (reason: string): string =>
  `With no url, the endpoint is rooted at the token's root claim, but ${reason}; pass url to choose the endpoint yourself`;

/**
 * DEFAULT_ENDPOINT rooted at the token's `root` claim, for a connection given no endpoint. The root's fields, without
 * its leading and trailing `/`, follow roomEndpoint's rule, and an empty root is the whole relay.
 */
function tokenRootedEndpoint(token: string, claims: JwtClaims | undefined): URL {
  if (token.length === 0) throw new TypeError(noRoot('getToken returned no token'));
  if (!claims) throw new TypeError(noRoot('the token is not a JWT with a JSON object payload'));
  const { root } = claims;
  if (typeof root !== 'string') throw new TypeError(noRoot('the token has no string root claim'));
  const room = root.replace(/^\/+|\/+$/g, '');
  if (room.length === 0) return new URL(DEFAULT_ENDPOINT);
  try {
    return new URL(roomEndpoint(DEFAULT_ENDPOINT, room.split('/')));
  } catch (error) {
    const Refusal = error instanceof RangeError ? RangeError : TypeError;
    throw new Refusal(noRoot(`its root cannot be an endpoint path: ${(error as Error).message}`), { cause: error });
  }
}

/** A JWT part: unpadded base64url (RFC 7515 §2). */
const BASE64URL = /^[A-Za-z0-9_-]+$/;

/** The claims the SDK reads, unchecked. */
interface JwtClaims {
  exp?: unknown;
  root?: unknown;
  put?: unknown;
  get?: unknown;
  publish?: unknown;
  subscribe?: unknown;
}

/**
 * A JWT's claims, read without verifying the token: the relay verifies it and stays the authority. The SDK reads only
 * when the session will end (`exp`), with no endpoint where to dial (`root`), and whether the token grants no
 * publishing at all (`put` and `get`, see {@link grantsNoPublishing}). Anything that is not a JWT with a JSON object
 * payload has none.
 */
function jwtClaims(token: string): JwtClaims | undefined {
  const parts = token.split('.');
  const payload = parts[1];
  if (parts.length !== 3 || payload === undefined || !BASE64URL.test(payload)) return undefined;
  try {
    const base64 = payload.replace(/-/g, '+').replace(/_/g, '/');
    const json = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(
      Uint8Array.from(atob(base64.padEnd(base64.length + ((4 - (base64.length % 4)) % 4), '=')), (c) =>
        c.charCodeAt(0),
      ),
    );
    const claims: unknown = JSON.parse(json);
    return typeof claims === 'object' && claims !== null && !Array.isArray(claims) ? (claims as JwtClaims) : undefined;
  } catch {
    return undefined;
  }
}

/**
 * Whether the token grants subscribing and no publishing: a `get` claim and no `put` claim ("Publishing" in
 * spec/behavior.md). Switchboard omits `put` when it is empty, so a get-only token has no `put` at all. The check is
 * narrow, so that only a token that certainly cannot publish fails early:
 *
 * - `get` must be a string or a non-empty array of strings. A token with no usable `get` is skipped.
 * - `put` must be absent or an empty array. A string (`""` is everything under the root), a non-empty array, `null`
 *   or any other type is skipped.
 * - A token with `publish` or `subscribe` claims uses moq-auth's pattern encoding, which a token never mixes with
 *   `put` and `get`. It is skipped.
 *
 * The SDK never matches `put` prefixes against a namespace: a grant that covers some other namespace is the relay's
 * to report.
 */
function grantsNoPublishing(claims: JwtClaims | undefined): boolean {
  if (!claims) return false;
  const has = (name: keyof JwtClaims) => Object.hasOwn(claims, name);
  if (has('publish') || has('subscribe')) return false;
  const { get, put } = claims;
  const subscribes =
    typeof get === 'string' ||
    (Array.isArray(get) && get.length > 0 && get.every((prefix) => typeof prefix === 'string'));
  if (!subscribes) return false;
  return !has('put') || (Array.isArray(put) && put.length === 0);
}

/** When the token expires: its numeric `exp` claim. Anything else has no known expiry. */
function claimsExpiry(claims: JwtClaims | undefined): Date | undefined {
  const exp = claims?.exp;
  if (typeof exp !== 'number' || !Number.isFinite(exp)) return undefined;
  const expiresAt = new Date(exp * 1000);
  return Number.isNaN(expiresAt.getTime()) ? undefined : expiresAt;
}
