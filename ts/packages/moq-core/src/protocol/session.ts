/**
 * Pure MOQT session protocol driver (moq-transport draft-22), subscribe side only.
 *
 * Owns the protocol mechanics over an established transport: the SETUP exchange on paired unidirectional control
 * streams (§6.3), request-stream bookkeeping keyed by Request ID (§6.4.2.1 — client IDs are even, starting at 0), routing
 * of incoming data streams to subscriptions (by Track Alias) and fetches (by Request ID), GOAWAY handling, and session
 * termination.
 *
 * Deliberately callback-shaped with NO signals (like `onMediaSourceReadyStateChange`) — signal awareness enters at the
 * `playback/` layer, where the moq-session actor binds these callbacks to SPF state. The transport is a structural
 * subset of `WebTransport`, so tests drive the driver with an in-memory fake and the DOM layer passes a real
 * `WebTransport` unchanged.
 *
 * Version negotiation happens at connection time (ALPN / `WT-Available-Protocols`, `MOQT_PROTOCOL_ID`), before this
 * driver sees the transport.
 *
 * Datagram reception is not implemented: MSF maps every object to its own stream, so a subscribe-only MSF engine never
 * legitimately receives OBJECT_DATAGRAMs.
 */
import { StreamReader, utf8Encode } from './bytes.js';
import {
  type ControlMessage,
  decodeControlMessage,
  encodeFetch,
  encodeRequestError,
  encodeRequestOk,
  encodeRequestUpdate,
  encodeSetup,
  encodeSubscribe,
  encodeSubscribeNamespace,
  encodeTrackStatus,
  type FetchRequest,
  type KeyValuePair,
  MESSAGE_TYPE,
  type MessageParameters,
  type MoqtProtocolId,
  REQUEST_ERROR_CODE,
  type Redirect,
  resolveMoqtProtocol,
  SETUP_OPTION,
  type TrackNamespace,
} from './control-messages.js';
import { isMoqtProtocolError, MoqtProtocolError, SESSION_ERROR } from './errors.js';
import { callHandler } from './handlers.js';
import {
  type FetchStreamEntry,
  isSubgroupHeaderType,
  type MoqtObject,
  readFetchEntries,
  readFetchHeader,
  readSubgroupHeader,
  readSubgroupObjects,
  STREAM_TYPE,
  type SubgroupHeader,
} from './object-stream.js';
import { type BidirectionalStreamLike, openRequestStream, type RequestStream, readRequest } from './request-stream.js';
import { isSessionError } from './transport-error.js';

// ============================================================================
// Transport seam
// ============================================================================

/**
 * How the transport schedules a stream's bytes against the session's other streams: the W3C `WebTransportSendOptions`
 * subset the publisher uses.
 */
export interface MoqtSendStreamOptions {
  /**
   * The W3C WebTransport send order: while a stream with a higher value has bytes queued, a lower one waits. The
   * default, and the value of every stream opened without one, is 0. A transport without send priorities ignores it.
   */
  sendOrder?: number;
}

/**
 * Structural subset of `WebTransport` the session driver needs. A real `WebTransport` instance satisfies this; tests
 * provide an in-memory fake (the same seam pattern as SPF's fetch injection).
 */
export interface MoqtTransport {
  /**
   * The protocol the peer selected from those offered: the negotiated ALPN on native QUIC, the `WT-Protocol` response
   * header on a WebTransport session. Read once, when a session is created over the ready transport (TA-8); it selects
   * the parameter codec.
   *
   * Optional because a browser `WebTransport` may lack the attribute, and TypeScript's DOM types lack it. A transport
   * that does not report a protocol in {@link @caprid/moq-core!index.MOQT_PROTOCOL_IDS} gets the `moqt-22` codec, so one that cannot report it
   * must offer only `moqt-22`: a peer that selected `moqt-20` would misread every LOCATION_FILTER. The SDK's own
   * adapters always report it.
   */
  readonly protocol?: string | undefined;
  /** Unidirectional streams the peer opens: its control stream and data streams. */
  readonly incomingUnidirectionalStreams: ReadableStream<ReadableStream<Uint8Array>>;
  /** Bidirectional streams the peer opens: its request streams. */
  readonly incomingBidirectionalStreams: ReadableStream<BidirectionalStreamLike>;
  /** Open a unidirectional stream to the peer, scheduled by `options.sendOrder` where the transport supports it. */
  createUnidirectionalStream(options?: MoqtSendStreamOptions): Promise<WritableStream<Uint8Array>>;
  /** Open a bidirectional stream to the peer. */
  createBidirectionalStream(): Promise<BidirectionalStreamLike>;
  /**
   * Let the peer have at least `count` bidirectional streams open at once from now on: raise the MAX_STREAMS credit
   * this end grants (RFC 9000 §4.6) when it is lower, and never lower it (TA-29). `count` is an integer from 1 to 65535.
   *
   * Optional: a transport that cannot change the credit during a session lacks it. The publish session calls it while
   * it serves a namespace, because the relay holds a request stream open for every track it caches.
   */
  raiseIncomingBidirectionalStreamLimit?(count: number): void;
  /** Close the transport session with an optional application close code and reason. */
  close(closeInfo?: { closeCode?: number; reason?: string }): void;
  /** Settles when the transport session has closed. */
  readonly closed: Promise<unknown>;
}

// ============================================================================
// Public session surface
// ============================================================================

/**
 * A failed request: a REQUEST_ERROR from the peer, or a failure the session synthesized from a stream event (see
 * {@link isStreamFailure}).
 */
export interface RequestError {
  /** A {@link @caprid/moq-core!index.REQUEST_ERROR_CODE} value; the session uses `INTERNAL_ERROR` or `TIMEOUT` for failures it synthesizes. */
  errorCode: number;
  /** REQUEST_ERROR's Retry Interval as received; `0` for failures the session synthesizes. */
  retryInterval: number;
  /** Reason phrase; empty when the peer gave none. */
  reason: string;
  /** Where to re-issue the request, present when `errorCode` is `REDIRECT`. */
  redirect?: Redirect;
}

/** SUBSCRIBE_OK: the peer accepted a subscription. */
export interface SubscribeOk {
  /** Track Alias the publisher assigned; incoming subgroup streams name the subscription by it. */
  trackAlias: number;
  /** Message parameters SUBSCRIBE_OK carried. */
  parameters: MessageParameters;
  /** Track Properties SUBSCRIBE_OK carried. */
  trackProperties: KeyValuePair[];
}

/** PUBLISH_DONE: the publisher ended a subscription. */
export interface PublishDone {
  /** A {@link @caprid/moq-core!index.PUBLISH_DONE_STATUS} value. */
  statusCode: number;
  /** Data streams the publisher opened; `undefined` when it could not count them (§9.9). */
  streamCount: number | undefined;
  /** Reason phrase; empty when the publisher gave none. */
  reason: string;
}

/**
 * Callbacks for {@link MoqtSession.subscribe}. Each must be synchronous; an async function throws `TypeError`. A
 * callback that throws is logged with `console.error`, and delivery carries on.
 */
export interface SubscriptionHandlers {
  /** SUBSCRIBE_OK arrived. */
  onOk?(ok: SubscribeOk): void;
  /** The subscription failed before or instead of SUBSCRIBE_OK: REQUEST_ERROR, or a stream failure. */
  onError?(error: RequestError): void;
  /** An object arrived on one of the subscription's subgroup streams. */
  onObject?(object: MoqtObject): void;
  /** A subgroup stream finished cleanly (FIN). */
  onSubgroupEnd?(info: { groupId: number; subgroupId: number; endOfGroup: boolean }): void;
  /**
   * A subgroup stream was reset — objects from it may be missing. Reported for every reset the session receives; a
   * relay that drops a reset instead of forwarding it leaves nothing to report.
   */
  onSubgroupReset?(info: { groupId: number; error: unknown }): void;
  /** PUBLISH_DONE arrived. Subgroup streams already in flight still deliver until the subscription is cancelled. */
  onDone?(done: PublishDone): void;
  /** Response to a REQUEST_UPDATE sent on this subscription. */
  onUpdateOk?(): void;
  /**
   * PUBLISH_STATE_NOTIFY (§9.10): the publisher changed subscription state on its own — `parameters` carries only what
   * changed, with LARGEST_OBJECT marking where. Informational; the session sends no reply.
   */
  onStateNotify?(parameters: MessageParameters): void;
  /** GOAWAY on this request stream: re-issue the request (possibly elsewhere). */
  onGoaway?(goaway: Goaway): void;
}

/** Validate once; returned promises are diagnosed and observed, never awaited by delivery. */
function synchronousSubscriptionHandlers(handlers: SubscriptionHandlers): SubscriptionHandlers {
  const result: SubscriptionHandlers = {};
  const names = [
    'onOk',
    'onError',
    'onObject',
    'onSubgroupEnd',
    'onSubgroupReset',
    'onDone',
    'onUpdateOk',
    'onStateNotify',
    'onGoaway',
  ] as const;
  for (const name of names) {
    const callback = handlers[name];
    if (!callback) continue;
    if (Object.prototype.toString.call(callback) === '[object AsyncFunction]') {
      throw new TypeError(`${name} must be synchronous; use Relay subscribeEvents() for async consumption`);
    }
    let reportedAsyncResult = false;
    Object.assign(result, {
      [name]: (...args: unknown[]) => {
        const returned: unknown = Reflect.apply(callback, handlers, args);
        if (
          returned &&
          (typeof returned === 'object' || typeof returned === 'function') &&
          'then' in returned &&
          typeof returned.then === 'function'
        ) {
          // JS promises cannot be cancelled. Observe failures without serializing delivery.
          void Promise.resolve(returned).catch(() => {});
          if (!reportedAsyncResult) {
            reportedAsyncResult = true;
            // biome-ignore lint/suspicious/noConsole: public diagnostic for unsupported async callbacks
            console.error(
              new TypeError(`${name} returned a promise; callbacks must be synchronous; use Relay subscribeEvents()`)
            );
          }
        }
      },
    });
  }
  return result;
}

/** A live subscription returned by {@link MoqtSession.subscribe}. */
export interface Subscription {
  /** Request ID of the SUBSCRIBE. */
  readonly requestId: number;
  /** Modify the subscription (REQUEST_UPDATE, §9.5). */
  update(parameters: MessageParameters): void;
  /** Tear the subscription down. MOQT has no UNSUBSCRIBE message — teardown is the request stream's lifecycle (§6.4.2.3). */
  cancel(reason?: unknown): void;
}

/** FETCH_OK: the peer accepted a fetch. */
export interface FetchOk {
  /** FETCH_OK's End Of Track flag. */
  endOfTrack: boolean;
  /** FETCH_OK's End Location, the last Location the fetch covers (inclusive, §9.12). */
  endLocation: {
    /** Group ID. */
    group: number;
    /** Object ID within the group. */
    object: number;
  };
  /** Message parameters FETCH_OK carried. */
  parameters: MessageParameters;
  /** Track Properties FETCH_OK carried. */
  trackProperties: KeyValuePair[];
}

/** Callbacks for {@link MoqtSession.fetch}. A callback that throws is logged with `console.error`, and delivery carries on. */
export interface FetchHandlers {
  /** FETCH_OK arrived. Not called when the peer answers with a bare REQUEST_OK instead. */
  onOk?(ok: FetchOk): void;
  /** The fetch failed: REQUEST_ERROR, or a stream failure. */
  onError?(error: RequestError): void;
  /** An entry arrived on the fetch data stream. */
  onEntry?(entry: FetchStreamEntry): void;
  /** The fetch data stream finished cleanly (FIN). */
  onEnd?(): void;
  /** The fetch data stream was reset — delivered entries may be incomplete. */
  onReset?(info: { error: unknown }): void;
  /** GOAWAY on this request stream: re-issue the request (possibly elsewhere). */
  onGoaway?(goaway: Goaway): void;
}

/** A fetch in progress, returned by {@link MoqtSession.fetch}. */
export interface FetchHandle {
  /** Request ID of the FETCH. */
  readonly requestId: number;
  /** Stop the fetch: cancel its request stream and deliver no further entries. */
  cancel(reason?: unknown): void;
}

/** Callbacks for {@link MoqtSession.trackStatus}. A callback that throws is logged with `console.error`. */
export interface TrackStatusHandlers {
  /** REQUEST_OK arrived with the track's current parameters and Track Properties. */
  onOk?(status: { parameters: MessageParameters; trackProperties: KeyValuePair[] }): void;
  /** The request failed: REQUEST_ERROR, or a stream failure. */
  onError?(error: RequestError): void;
}

/** The prefix and parameters for a SUBSCRIBE_NAMESPACE. */
export interface MoqtSubscribeNamespaceOptions {
  /** Namespace prefix to discover; NAMESPACE entries name namespaces relative to it. */
  trackNamespacePrefix: TrackNamespace;
  /** Message parameters to send with the request. */
  parameters?: MessageParameters | undefined;
}

/**
 * Callbacks for {@link MoqtSession.subscribeNamespace}. NAMESPACE and NAMESPACE_DONE entries name a namespace by its
 * suffix relative to the requested prefix; an empty suffix is the prefix itself. A callback that throws is logged with
 * `console.error`, and delivery carries on.
 */
export interface NamespaceSubscriptionHandlers {
  /**
   * REQUEST_OK arrived: the peer accepted the request, and entries follow on the same stream. `activeCount` is MoQ
   * Active Count's promise, how many NAMESPACE messages come before the first change; absent when the session did not
   * negotiate the extension.
   */
  onOk?(info: { activeCount?: number }): void;
  /**
   * MoQ Active Count only: the `activeCount` NAMESPACE messages REQUEST_OK promised have all been passed to
   * `onNamespace`, repeats included, so the peer's view as of its answer is complete. Called right after the last of
   * them, or right after `onOk` on a count of 0. Never called when `onOk` had no `activeCount`.
   */
  onSynced?(): void;
  /** The request failed before or instead of REQUEST_OK: REQUEST_ERROR, or a stream failure. */
  onError?(error: RequestError): void;
  /**
   * NAMESPACE (§9.16): a namespace under the prefix is available. A peer may name one again (moq-relay does when its
   * route changes); each call is passed on.
   */
  onNamespace?(trackNamespaceSuffix: TrackNamespace): void;
  /**
   * NAMESPACE_DONE (§9.17): a namespace the peer named is no longer available. Also called for each namespace still
   * active when the accepted request ends (§9.15), just before `onEnd`, with `requestEnded` true. One for a namespace
   * never named closes the session with PROTOCOL_VIOLATION (§9.15).
   */
  onNamespaceDone?(trackNamespaceSuffix: TrackNamespace, info: { requestEnded: boolean }): void;
  /**
   * The accepted request ended: the peer finished its side of the stream (no `error`), or the stream failed (`error`
   * is the transport's). No entry follows. Not called for a local cancel or the session ending.
   */
  onEnd?(info: { error?: unknown }): void;
  /** GOAWAY on this request stream: re-issue the request (possibly elsewhere). */
  onGoaway?(goaway: Goaway): void;
}

/** A namespace subscription returned by {@link MoqtSession.subscribeNamespace}. */
export interface NamespaceSubscription {
  /** Request ID of the SUBSCRIBE_NAMESPACE. */
  readonly requestId: number;
  /** Tear the request down; the peer withdraws nothing it already sent. */
  cancel(reason?: unknown): void;
}

/** GOAWAY: the peer asks the client to stop making requests on this session and move to a new one. */
export interface Goaway {
  /** New Session URI; empty when the peer names none. */
  newSessionUri: string;
  /** GOAWAY's Timeout field as received. */
  timeout: number;
}

/** A server-initiated PUBLISH, passed to `onIncomingPublish`. */
export interface IncomingPublish {
  /** Request ID of the PUBLISH. */
  requestId: number;
  /** Track namespace being published. */
  trackNamespace: TrackNamespace;
  /** Track name being published. */
  trackName: string;
  /** Track Alias the publisher assigned. */
  trackAlias: number;
  /** Message parameters the PUBLISH carried. */
  parameters: MessageParameters;
}

/**
 * Session-level event callbacks for {@link createMoqtSession}. All are optional. A callback that throws is logged with
 * `console.error`, and the session carries on.
 */
export interface MoqtSessionCallbacks {
  /** The server's SETUP arrived; the session is fully established. */
  onReady?(serverOptions: KeyValuePair[]): void;
  /** GOAWAY on the control stream: stop initiating requests, migrate. */
  onGoaway?(goaway: Goaway): void;
  /**
   * A server-initiated PUBLISH arrived. Call exactly one of the responders. Absent, the session rejects with
   * UNINTERESTED (a subscribe-only client).
   *
   * `accept` sends a bare PUBLISH_OK: since draft-20 the subscription parameters (FORWARD, LOCATION_FILTER, …) are
   * legal only on PUBLISH and REQUEST_UPDATE, and a parameter in the wrong message is a PROTOCOL_VIOLATION (§9.20.1).
   */
  onIncomingPublish?(
    publish: IncomingPublish,
    respond: { accept(): void; reject(errorCode?: number, reason?: string): void }
  ): void;
  /**
   * The session ended — transport closed, or a fatal protocol error. It is the last callback: no session callback and
   * no request handler runs after it, and a request started afterwards does nothing.
   */
  onClosed?(info: { error?: unknown }): void;
}

/** Options for {@link createMoqtSession}. */
export interface MoqtSessionConfig {
  /**
   * The peer's consumed Request IDs (§6.4.2.1). Sessions sharing one transport pass the same set, so an ID one of them
   * consumed is a reuse to the other; `createMoqtDuplexSession` does. Default: the session's own.
   */
  peerRequestIds?: Set<number>;
  /** Extra Setup Options to send (an implementation identifier is added automatically). */
  setupOptions?: KeyValuePair[];
  /** Identifies this implementation in SETUP (§9.1.5). */
  implementationName?: string;
  /**
   * Which endpoint of the session this one is, for Request IDs (§6.4.2.1). A `'client'` (the default) allocates even
   * IDs from 0 and requires the peer's to be odd; a `'server'` allocates odd IDs from 1 and requires the peer's to be
   * even. A subscriber always dials as the client; `'server'` lets a test stand this session in for a relay against a
   * publish session.
   */
  perspective?: 'client' | 'server' | undefined;
  /**
   * How long to hold an incoming data stream whose Track Alias has no registered subscription yet (objects can outrace
   * SUBSCRIBE_OK). §11.3.1 allows brief buffering; expired streams are dropped. Default 2000ms.
   */
  unknownAliasTimeoutMs?: number;
  /**
   * How long to wait for a request's first response (SUBSCRIBE_OK / FETCH_OK / REQUEST_OK / REQUEST_ERROR) before
   * failing it. The draft expects implementations to bound control exchanges (§12.2's CONTROL_MESSAGE_TIMEOUT); without
   * this a relay that accepts the stream and then goes quiet leaves the request pending forever. Default 10000ms.
   */
  requestTimeoutMs?: number | undefined;
  /** Session-level event callbacks. */
  callbacks?: MoqtSessionCallbacks | undefined;
}

/** The track and parameters for a SUBSCRIBE (also used by TRACK_STATUS). */
export interface MoqtSubscribeOptions {
  /** Track namespace to request. */
  trackNamespace: TrackNamespace;
  /** Track name to request. */
  trackName: string;
  /** Message parameters to send with the request. */
  parameters?: MessageParameters | undefined;
}

/**
 * FETCH (§9.11) takes the SUBSCRIBE shape; the range is `parameters.locationFilter`, read with fetch rules (§3.3.1): a
 * relative start counts back from Largest Object, an omitted end stops there, no filter means `{0,0}` up to Largest
 * Object. A subscription reads the same filter with subscription rules; see `LocationFilter` in control-messages.ts.
 */
export type MoqtFetchOptions = MoqtSubscribeOptions;

/** A subscribe-side MOQT session over an established transport. Created by {@link createMoqtSession}. */
export interface MoqtSession {
  /** Resolves when the server's SETUP has been received. */
  readonly ready: Promise<void>;
  /** Send SUBSCRIBE (§9.6) on a new request stream. Results arrive through `handlers`. */
  subscribe(options: MoqtSubscribeOptions, handlers?: SubscriptionHandlers): Subscription;
  /** Send FETCH (§9.11) on a new request stream. Results arrive through `handlers`. */
  fetch(options: MoqtFetchOptions, handlers?: FetchHandlers): FetchHandle;
  /** Send TRACK_STATUS (§9.13) on a new request stream and report its one response through `handlers`. */
  trackStatus(options: MoqtSubscribeOptions, handlers?: TrackStatusHandlers): void;
  /**
   * Whether the server's SETUP declared subscriber max age (`SETUP_OPTION.MAX_AGE`, the MoQ Timestamp extension), so
   * `parameters.maxAge` goes out on SUBSCRIBE and REQUEST_UPDATE. While false, and before the server's SETUP has
   * arrived, the session leaves `maxAge` off them, as the extension requires; it never sends it on FETCH,
   * TRACK_STATUS or SUBSCRIBE_NAMESPACE. moq-dev main declares it; moq-relay 0.17.x does not, and on draft-17 and later
   * would fail a SUBSCRIBE that carried the parameter.
   */
  readonly maxAgeSupported: boolean;
  /**
   * Send SUBSCRIBE_NAMESPACE (§9.15) on a new request stream: the peer answers REQUEST_OK, then names the namespaces
   * under the prefix with NAMESPACE / NAMESPACE_DONE on the same stream. A relay that pushes unsolicited
   * PUBLISH_NAMESPACE instead only stops doing so when SETUP carried `SETUP_OPTION.SOLICIT`.
   */
  subscribeNamespace(
    options: MoqtSubscribeNamespaceOptions,
    handlers?: NamespaceSubscriptionHandlers
  ): NamespaceSubscription;
  /** Close the transport session. Sends no GOAWAY (spec/behavior.md, "Relay interop deviations"). */
  close(closeCode?: number, reason?: string): void;
  /** End locally; an error also fails requests still awaiting their first response. */
  destroy(error?: unknown): void;
}

const DEFAULT_UNKNOWN_ALIAS_TIMEOUT_MS = 2000;
const DEFAULT_REQUEST_TIMEOUT_MS = 10_000;
const DEFAULT_IMPLEMENTATION_NAME = '@caprid/moq-core';

/**
 * A request failure that arrives as a _stream_ event — FIN before any response, a transport reset, or the response
 * timeout — rather than as a REQUEST_ERROR message. Shaped as a `RequestError` so consumers have one failure path
 * regardless of how the request died.
 */
function streamFailure(reason: string, errorCode: number = REQUEST_ERROR_CODE.INTERNAL_ERROR): RequestError {
  const failure = { errorCode, retryInterval: 0, reason };

  streamFailures.add(failure);
  return failure;
}

const streamFailures = new WeakSet<RequestError>();

/**
 * Whether the session synthesized this request failure from a stream event (FIN before any response, a stream reset,
 * a failed stream open, the response timeout, or the session ending) rather than receiving a REQUEST_ERROR message.
 * A real transport can fail a request's stream some tasks before it reports its own closure, so a consumer that wants
 * to tell a lost connection from a rejection waits for `closed` before trusting such a failure.
 */
export function isStreamFailure(error: RequestError): boolean {
  return streamFailures.has(error);
}

// ============================================================================
// Internal records
// ============================================================================

/** Bookkeeping `#openRequest` manages for every request kind. */
interface RequestRecordBase {
  cancelled: boolean;
  pendingCancelReason?: unknown;
  stream?: RequestStream;
  /**
   * The request's first response (an OK or a REQUEST_ERROR) arrived. Until it does, a FIN / reset / timeout on the
   * stream is a failure; after it, those are ordinary end-of-request events.
   */
  settled: boolean;
  responseTimer?: ReturnType<typeof setTimeout> | undefined;
}

interface SubscriptionRecord extends RequestRecordBase {
  readers: Set<StreamReader>;
  requestId: number;
  handlers: SubscriptionHandlers;
  trackAlias?: number;
  /** PUBLISH_DONE arrived, so the publisher's FIN that follows completes the request. */
  publisherDone?: boolean;
}

interface FetchRecord extends RequestRecordBase {
  requestId: number;
  handlers: FetchHandlers;
  groupOrder: 'ascending' | 'descending';
  /** The data stream being read, so a cancel stops it at once rather than at the next entry. */
  reader?: StreamReader | undefined;
  /** The data stream ended or reset. The session forgets the fetch once its request is answered too (#419). */
  dataEnded?: boolean;
}

interface TrackStatusRecord extends RequestRecordBase {
  requestId: number;
  handlers: TrackStatusHandlers;
}

interface NamespaceSubscriptionRecord extends RequestRecordBase {
  requestId: number;
  handlers: NamespaceSubscriptionHandlers;
  /** REQUEST_OK arrived. Settlement alone is not acceptance: REQUEST_ERROR settles the request too. */
  accepted?: boolean;
  /** Suffixes named by NAMESPACE and not yet withdrawn, keyed by their JSON. */
  active: Map<string, TrackNamespace>;
  owed: number;
}

function declares(options: readonly KeyValuePair[], type: number): boolean {
  return options.some((option) => option.type === type);
}

type RequestKind = 'subscribe' | 'fetch' | 'track-status' | 'subscribe-namespace';

const PENDING = Symbol('pending');

/** Whether `promise` had already settled when this was called: one microtask turn, whichever handler runs first. */
async function settled(promise: Promise<unknown>): Promise<boolean> {
  try {
    return (await Promise.race([promise, Promise.resolve(PENDING)])) !== PENDING;
  } catch {
    return true;
  }
}

function activeCountViolation(
  answers: RequestKind,
  negotiated: boolean,
  parameters: MessageParameters
): string | undefined {
  const carried = parameters.activeCount !== undefined;

  if (answers !== 'subscribe-namespace') {
    return carried ? `ACTIVE_COUNT on a REQUEST_OK answering ${answers}` : undefined;
  }

  if (negotiated && !carried) return 'REQUEST_OK omits ACTIVE_COUNT, which the session negotiated';
  if (!negotiated && carried) return 'REQUEST_OK carries ACTIVE_COUNT, which the session did not negotiate';
  return undefined;
}

type CountedInput = 'namespace' | 'namespace-done' | 'goaway' | 'fin' | 'stream-failed';

function countedStep(owed: number, input: CountedInput): { owed: number; synced: boolean } | { violation: string } {
  if (owed === 0) return { owed, synced: false };

  switch (input) {
    case 'namespace':
      return { owed: owed - 1, synced: owed === 1 };
    case 'namespace-done':
      return { violation: 'NAMESPACE_DONE inside the ACTIVE_COUNT set' };
    case 'goaway':
      return { violation: 'GOAWAY inside the ACTIVE_COUNT set' };
    case 'fin':
      return { violation: 'subscribe-namespace stream finished inside the ACTIVE_COUNT set' };
    case 'stream-failed':
      return { owed, synced: false };
  }
}

interface AliasWaiter {
  resolve(record: SubscriptionRecord | undefined): void;
  timer: ReturnType<typeof setTimeout>;
}

// ============================================================================
// Session driver
// ============================================================================

class MoqtSessionImpl implements MoqtSession {
  readonly ready: Promise<void>;

  #transport: MoqtTransport;
  /** The negotiated draft, which selects the parameter codec. */
  #protocol: MoqtProtocolId;
  #config: MoqtSessionConfig;
  #callbacks: MoqtSessionCallbacks;

  /** Client request IDs are even, starting at 0; a server's are odd, starting at 1 (§6.4.2.1). */
  #nextRequestId: number;
  /** Every inbound request ID ever seen. Reuse, or this endpoint's own parity, closes the session (§6.4.2.1). */
  #peerRequestIds: Set<number>;
  #subscriptions = new Map<number, SubscriptionRecord>();
  #fetches = new Map<number, FetchRecord>();
  #trackStatuses = new Map<number, TrackStatusRecord>();
  #namespaceSubscriptions = new Map<number, NamespaceSubscriptionRecord>();
  #aliasRoutes = new Map<number, SubscriptionRecord>();
  #aliasWaiters = new Map<number, AliasWaiter[]>();
  /**
   * Every request stream with a direction still open, answered or not: teardown cancels them all, whatever the maps
   * still hold.
   * Held weakly, so a request the session has forgotten (#419) keeps nothing alive here; one the transport still
   * holds is still reached.
   */
  #requestStreams = new Set<WeakRef<RequestStream>>();
  /** Every incoming data stream still being read. The peer's control stream is not one: stopping it ends the session. */
  #dataReaders = new Set<StreamReader>();
  /** Drops each incoming request the application has yet to answer. */
  #incomingRequests = new Set<() => void>();

  #resolveReady!: () => void;
  #rejectReady!: (error: unknown) => void;
  #controlWriter: WritableStreamDefaultWriter<Uint8Array> | undefined;
  #receivedServerSetup = false;
  /** The server's SETUP declared SETUP_OPTION.MAX_AGE. */
  #maxAgeSupported = false;
  #activeCountNegotiated = false;
  #receivedControlGoaway = false;
  #destroyed = false;

  constructor(transport: MoqtTransport, config: MoqtSessionConfig = {}) {
    this.#transport = transport;
    this.#protocol = resolveMoqtProtocol(transport.protocol);
    this.#config = config;
    this.#peerRequestIds = config.peerRequestIds ?? new Set();
    this.#callbacks = config.callbacks ?? {};
    this.#nextRequestId = config.perspective === 'server' ? 1 : 0;
    this.ready = new Promise((resolve, reject) => {
      this.#resolveReady = resolve;
      this.#rejectReady = reject;
    });
    // Consumers may observe readiness through `onClosed` alone.
    this.ready.catch(() => {});

    void this.#start();
  }

  get maxAgeSupported(): boolean {
    return this.#maxAgeSupported;
  }

  /**
   * `parameters` as this session may send them: MAX_AGE only on a SUBSCRIBE or REQUEST_UPDATE (`subscription`) to a
   * peer that declared it (the MoQ Timestamp extension: an endpoint MUST NOT send it to one that did not; on draft-17
   * and later a peer that does not know it fails the message).
   */
  #outgoingParameters(parameters: MessageParameters | undefined, subscription: boolean): MessageParameters | undefined {
    if (parameters?.maxAge === undefined || (subscription && this.#maxAgeSupported)) return parameters;

    const { maxAge: _omitted, ...rest } = parameters;
    return rest;
  }

  // --------------------------------------------------------------------------
  // Session lifecycle
  // --------------------------------------------------------------------------

  async #start(): Promise<void> {
    // Accept loops start first: the peer's streams must be processed even
    // while our own SETUP write is still propagating (either peer may send
    // stream data first, §6.3).
    void this.#acceptUnidirectionalStreams();
    void this.#acceptBidirectionalStreams();
    void this.#transport.closed.then(
      () => this.#handleClosed(undefined),
      (error) => this.#handleClosed(error)
    );

    try {
      const control = await this.#transport.createUnidirectionalStream();

      this.#controlWriter = control.getWriter();
      // A control stream MUST stay open for the session's lifetime (§6.3): a peer stopping it has ended the session, as
      // the publish driver also treats it. A clean local close resolves the writer instead, and #fatal no-ops once
      // #handleClosed has run. A session-wide failure (a peer's clean close fails every stream as it settles `closed`)
      // is the transport's to report: `closed` says whether it was clean.
      void this.#controlWriter.closed.catch(async (error: unknown) => {
        if (isSessionError(error) || (await settled(this.#transport.closed))) return;
        this.#fatal(error);
      });
      const options: KeyValuePair[] = [
        {
          type: SETUP_OPTION.MOQT_IMPLEMENTATION,
          value: utf8Encode(this.#config.implementationName ?? DEFAULT_IMPLEMENTATION_NAME),
        },
        ...(this.#config.setupOptions ?? []),
      ];

      await this.#controlWriter.write(encodeSetup(options));
    } catch (error) {
      this.#fatal(error);
    }
  }

  #fatal(error: unknown): void {
    if (this.#destroyed) return;

    const closeCode = isMoqtProtocolError(error) ? error.code : SESSION_ERROR.INTERNAL_ERROR;

    try {
      this.#transport.close({ closeCode, reason: error instanceof Error ? error.message : 'session error' });
    } catch {
      // transport already gone
    }

    this.#handleClosed(error);
  }

  #handleClosed(error: unknown, { expected = false }: { expected?: boolean } = {}): void {
    if (this.#destroyed) return;

    this.#destroyed = true;
    const setupError = this.#receivedServerSetup
      ? undefined
      : (error ?? new MoqtProtocolError('session closed before server SETUP'));

    if (setupError !== undefined) this.#rejectReady(setupError);

    for (const waiters of this.#aliasWaiters.values()) {
      for (const waiter of waiters) {
        clearTimeout(waiter.timer);
        waiter.resolve(undefined);
      }
    }

    this.#aliasWaiters.clear();

    // Requests still awaiting their first response die with the session. An
    // unexpected close (transport drop) is a failure each of them has to
    // hear about — otherwise a dropped transport leaves subscribers pending
    // forever. A deliberate `close()` is ordinary teardown, and cancelled
    // requests already have their answer.
    const records = [
      ...this.#subscriptions.values(),
      ...this.#fetches.values(),
      ...this.#trackStatuses.values(),
      ...this.#namespaceSubscriptions.values(),
    ];
    const pending = expected ? [] : records.filter((r) => !r.settled && !r.cancelled);

    for (const record of records) this.#settleRequest(record);
    for (const stream of this.#requestStreams) stream.deref()?.cancel(error);
    for (const drop of this.#incomingRequests) drop();
    this.#incomingRequests.clear();
    for (const reader of this.#dataReaders) void reader.cancel(error).catch(() => {});
    this.#requestStreams.clear();
    this.#dataReaders.clear();

    for (const record of this.#subscriptions.values()) this.#removeSubscription(record);
    this.#subscriptions.clear();
    this.#fetches.clear();
    this.#trackStatuses.clear();
    this.#namespaceSubscriptions.clear();
    this.#aliasRoutes.clear();
    this.#controlWriter = undefined;

    const failure = streamFailure(
      error instanceof Error ? error.message : 'session closed before the request was answered'
    );

    for (const record of pending) callHandler(record.handlers, 'onError', failure);

    // A transport that drops before server SETUP is a session failure even
    // when the close itself was clean — callback-only consumers observing
    // `onClosed` alone must see the error too. A deliberate local `close()`
    // stays a clean close.
    const closeError = error ?? (expected ? undefined : setupError);

    callHandler(this.#callbacks, 'onClosed', closeError === undefined ? {} : { error: closeError });
  }

  close(closeCode = SESSION_ERROR.NO_ERROR, reason = ''): void {
    this.#close(closeCode, reason);
  }

  #close(closeCode: number, reason: string, error?: unknown): void {
    if (this.#destroyed) return;

    // No GOAWAY: one written as the transport closes gives the peer nothing to act on, and the
    // session has no drain to offer. The publisher follows the same rule; see spec/behavior.md,
    // "Relay interop deviations".
    try {
      this.#transport.close({ closeCode, reason });
    } catch {
      // transport already gone
    }

    this.#handleClosed(error, { expected: error === undefined });
  }

  destroy(error?: unknown): void {
    this.#close(SESSION_ERROR.NO_ERROR, '', error);
  }

  // --------------------------------------------------------------------------
  // Requests
  // --------------------------------------------------------------------------

  #allocateRequestId(): number {
    const id = this.#nextRequestId;

    this.#nextRequestId += 2;
    return id;
  }

  /**
   * Request IDs are consumed once per session (§6.4.2.1), by every request-initiating message, accepted or not. The
   * peer's ids have the other parity from this endpoint's own (odd for a client, even for a server); a reused id or
   * one of this endpoint's parity closes the session with INVALID_REQUEST_ID.
   */
  #claimPeerRequestId(requestId: number): void {
    if (requestId % 2 === this.#nextRequestId % 2) {
      const parity = requestId % 2 === 0 ? 'even' : 'odd';

      throw new MoqtProtocolError(`peer sent ${parity} request id ${requestId}`, SESSION_ERROR.INVALID_REQUEST_ID);
    }

    if (this.#peerRequestIds.has(requestId)) {
      throw new MoqtProtocolError(`peer reused request id ${requestId}`, SESSION_ERROR.INVALID_REQUEST_ID);
    }

    this.#peerRequestIds.add(requestId);
  }

  subscribe(options: MoqtSubscribeOptions, callbacks: SubscriptionHandlers = {}): Subscription {
    const handlers = synchronousSubscriptionHandlers(callbacks);
    const requestId = this.#allocateRequestId();
    if (this.#destroyed) return { requestId, update: () => {}, cancel: () => {} };
    const record: SubscriptionRecord = { requestId, handlers, cancelled: false, settled: false, readers: new Set() };

    this.#subscriptions.set(requestId, record);

    const message = encodeSubscribe(
      {
        requestId,
        trackNamespace: options.trackNamespace,
        trackName: options.trackName,
        parameters: this.#outgoingParameters(options.parameters, true),
      },
      this.#protocol
    );

    void this.#openRequest(
      'subscribe',
      message,
      record,
      (msg) => this.#handleSubscriptionMessage(record, msg),
      (error) => {
        this.#removeSubscription(record);
        callHandler(handlers, 'onError', error);
      },
      () => {
        // §6.4.2.2: once the publisher's FIN after PUBLISH_DONE completes the request, the requester
        // SHOULD FIN too. A publisher closing waits for it before closing the transport.
        if (record.publisherDone) record.stream?.finWrite().catch(() => {});
      }
    );

    return {
      requestId,
      update: (parameters) => {
        // REQUEST_UPDATE consumes a Request ID of its own (§6.4.2.1); the stream
        // it travels on is what names the subscription. Reusing the
        // subscription's id would be a duplicate the peer MUST close on.
        record.stream
          ?.send(
            encodeRequestUpdate(this.#allocateRequestId(), this.#outgoingParameters(parameters, true), this.#protocol)
          )
          .catch(() => {});
      },
      cancel: (reason) => this.#cancelSubscription(record, reason),
    };
  }

  fetch(options: MoqtFetchOptions, handlers: FetchHandlers = {}): FetchHandle {
    const requestId = this.#allocateRequestId();
    if (this.#destroyed) return { requestId, cancel: () => {} };
    const record: FetchRecord = {
      requestId,
      handlers,
      groupOrder: options.parameters?.groupOrder ?? 'ascending',
      cancelled: false,
      settled: false,
    };

    this.#fetches.set(requestId, record);

    const request: FetchRequest = {
      requestId,
      ...options,
      parameters: this.#outgoingParameters(options.parameters, false),
    };

    void this.#openRequest(
      'fetch',
      encodeFetch(request, this.#protocol),
      record,
      (msg) => this.#handleFetchMessage(record, msg),
      (error) => {
        this.#fetches.delete(requestId);
        callHandler(handlers, 'onError', error);
      },
      () => {
        // §6.4.2.2: the requester SHOULD FIN once the peer's FIN completes the request. Left open, the stream would
        // outlive a fetch the session has already forgotten.
        record.stream?.finWrite().catch(() => {});
      }
    );

    return {
      requestId,
      cancel: (reason) => this.#cancelFetch(record, reason),
    };
  }

  trackStatus(options: MoqtSubscribeOptions, handlers: TrackStatusHandlers = {}): void {
    if (this.#destroyed) return;
    const requestId = this.#allocateRequestId();
    const record: TrackStatusRecord = { requestId, handlers, cancelled: false, settled: false };

    // Tracked so session teardown fails a still-pending TRACK_STATUS the
    // same way it fails pending subscriptions and fetches. Answered
    // requests leave the map — nothing else arrives on their stream.
    this.#trackStatuses.set(requestId, record);

    const message = encodeTrackStatus(
      {
        requestId,
        trackNamespace: options.trackNamespace,
        trackName: options.trackName,
        parameters: this.#outgoingParameters(options.parameters, false),
      },
      this.#protocol
    );

    void this.#openRequest(
      'track-status',
      message,
      record,
      (msg) => {
        if (msg.kind === 'request-ok') {
          this.#settleRequest(record);
          this.#trackStatuses.delete(requestId);
          callHandler(handlers, 'onOk', { parameters: msg.parameters, trackProperties: msg.trackProperties });
          record.stream?.finWrite().catch(() => {});
        } else if (msg.kind === 'request-error') {
          this.#settleRequest(record);
          this.#trackStatuses.delete(requestId);
          callHandler(handlers, 'onError', msg);
          record.stream?.finWrite().catch(() => {});
        }
      },
      (error) => {
        this.#trackStatuses.delete(requestId);
        callHandler(handlers, 'onError', error);
      }
    );
  }

  subscribeNamespace(
    options: MoqtSubscribeNamespaceOptions,
    handlers: NamespaceSubscriptionHandlers = {}
  ): NamespaceSubscription {
    const requestId = this.#allocateRequestId();
    if (this.#destroyed) return { requestId, cancel: () => {} };
    const record: NamespaceSubscriptionRecord = {
      requestId,
      handlers,
      cancelled: false,
      settled: false,
      active: new Map(),
      owed: 0,
    };
    const message = encodeSubscribeNamespace(
      {
        requestId,
        trackNamespacePrefix: options.trackNamespacePrefix,
        parameters: this.#outgoingParameters(options.parameters, false),
      },
      this.#protocol
    );

    this.#namespaceSubscriptions.set(requestId, record);

    // Once only, and never after REQUEST_ERROR answered the request: that removes the record first.
    const end = (error?: unknown) => {
      if (this.#count(record, error === undefined ? 'fin' : 'stream-failed') === undefined) return;
      if (!this.#namespaceSubscriptions.delete(requestId)) return;
      // A failed stream is dropped here: session teardown only reaches the records it still holds.
      if (error !== undefined) record.stream?.cancel(error);
      // §9.15: a FIN or reset on the response stream SHOULD read as NAMESPACE_DONE for each active namespace.
      const active = [...record.active.values()];
      record.active.clear();
      for (const suffix of active) {
        if (!this.#live(record)) return;
        callHandler(handlers, 'onNamespaceDone', suffix, { requestEnded: true });
      }
      if (this.#live(record)) callHandler(handlers, 'onEnd', error === undefined ? {} : { error });
    };

    void this.#openRequest(
      'subscribe-namespace',
      message,
      record,
      (msg) => this.#handleNamespaceMessage(record, msg),
      (error) => {
        // Removing the record puts the stream out of teardown's reach, so drop it now.
        record.stream?.cancel(error);
        this.#namespaceSubscriptions.delete(requestId);
        callHandler(handlers, 'onError', error);
      },
      () => {
        // §6.4.2.2: the requester SHOULD FIN once the peer's FIN completes the request.
        record.stream?.finWrite().catch(() => {});
        end();
      },
      end
    );

    return {
      requestId,
      cancel: (reason) => {
        if (record.cancelled) return;

        record.cancelled = true;
        record.pendingCancelReason = reason;
        this.#settleRequest(record);
        record.stream?.cancel(reason);
        this.#namespaceSubscriptions.delete(requestId);
      },
    };
  }

  /**
   * Open a request stream and bind its lifecycle to `record`.
   *
   * `onFailure` is the caller's "this request died without answering me" path — `request-stream` deliberately leaves
   * that judgement here, since only the session knows which messages a given request kind requires. It fires for a FIN
   * before any response, a non-protocol stream error (transport reset), and the response timeout; a protocol error
   * still kills the whole session. Once `record.settled` is set the same events are ordinary end-of-request signals and
   * are ignored, except that a FIN calls `onEnd` and a stream error calls `onSettledError` when given.
   */
  async #openRequest(
    kind: RequestKind,
    message: Uint8Array,
    record: RequestRecordBase,
    onMessage: (message: ControlMessage) => void,
    onFailure: (error: RequestError) => void,
    onEnd?: () => void,
    onSettledError?: (error: unknown) => void
  ): Promise<void> {
    const fail = (error: RequestError): void => {
      if (record.settled || record.cancelled || this.#destroyed) return;

      this.#settleRequest(record);
      // A request that died unanswered keeps no stream: its sending direction would otherwise stay open.
      record.stream?.cancel(error);
      onFailure(error);
    };

    let stream: BidirectionalStreamLike;

    try {
      stream = await this.#transport.createBidirectionalStream();
    } catch (error) {
      // Losing the ability to open streams is a session-level failure, but
      // this request also has to hear about it.
      fail(streamFailure(error instanceof Error ? error.message : 'failed to open request stream'));

      if (!this.#destroyed) this.#fatal(error);

      return;
    }

    // The session ended while the stream was opening: nothing is sent on it, and nothing it carries is reported.
    if (this.#destroyed) {
      void stream.readable.cancel().catch(() => {});
      void stream.writable.abort().catch(() => {});
      return;
    }

    const timeout = this.#config.requestTimeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS;

    if (timeout > 0 && !record.settled && !record.cancelled) {
      record.responseTimer = setTimeout(() => {
        const failure = streamFailure('no response before the request timeout', REQUEST_ERROR_CODE.TIMEOUT);

        // The stream dies with the request: left open, a late SUBSCRIBE_OK
        // would fire onOk after onError and re-register the alias route of
        // a subscription already reported dead.
        record.stream?.cancel(failure);
        fail(failure);
      }, timeout);
    }

    const requestStream = openRequestStream(
      stream,
      message,
      {
        onMessage: (msg) => {
          // Frames decoded in one read keep arriving after a frame among them, or its handler, ended the session.
          if (this.#destroyed) return;

          const violation =
            msg.kind === 'request-ok'
              ? activeCountViolation(kind, this.#activeCountNegotiated, msg.parameters)
              : undefined;

          if (violation === undefined) onMessage(msg);
          else this.#fatal(new MoqtProtocolError(violation));
        },
        onFin: () => {
          if (!record.settled) {
            fail(streamFailure('request stream closed before a response'));
          } else if (!record.cancelled && !this.#destroyed) {
            onEnd?.();
          }
        },
        onError: (error) => {
          if (isMoqtProtocolError(error)) {
            this.#fatal(error);
            return;
          }

          // The response direction failed, so the request is over: its sending direction goes with it.
          record.stream?.cancel(error);

          if (record.settled) {
            if (!record.cancelled && !this.#destroyed) onSettledError?.(error);
            return;
          }

          fail(streamFailure(error instanceof Error ? error.message : 'request stream failed'));
        },
        onClosed: () => this.#requestStreams.delete(tracked),
      },
      this.#protocol
    );
    const tracked = new WeakRef(requestStream);

    record.stream = requestStream;
    this.#requestStreams.add(tracked);

    // A cancel that raced the stream opening lands here.
    if (record.cancelled) record.stream.cancel(record.pendingCancelReason);
  }

  /** Whether `record`'s handlers may still be called: not after its cancel, and not after the session's `onClosed`. */
  #live(record: RequestRecordBase): boolean {
    return !record.cancelled && !this.#destroyed;
  }

  /** Mark a request answered (or dead) and disarm its response timeout. */
  #settleRequest(record: RequestRecordBase): void {
    record.settled = true;

    if (record.responseTimer !== undefined) {
      clearTimeout(record.responseTimer);
      record.responseTimer = undefined;
    }
  }

  #handleSubscriptionMessage(record: SubscriptionRecord, message: ControlMessage): void {
    if (record.cancelled) return;
    switch (message.kind) {
      case 'subscribe-ok': {
        if (record.trackAlias !== undefined && record.trackAlias !== message.trackAlias) {
          this.#fatal(new MoqtProtocolError('SUBSCRIBE_OK changed track alias'));
          return;
        }

        const existing = this.#aliasRoutes.get(message.trackAlias);

        if (existing && existing !== record) {
          this.#fatal(new MoqtProtocolError('duplicate track alias', SESSION_ERROR.DUPLICATE_TRACK_ALIAS));
          return;
        }

        this.#settleRequest(record);
        record.trackAlias = message.trackAlias;
        this.#aliasRoutes.set(message.trackAlias, record);
        const waiters = this.#aliasWaiters.get(message.trackAlias);

        if (waiters) {
          this.#aliasWaiters.delete(message.trackAlias);

          for (const waiter of waiters) {
            clearTimeout(waiter.timer);
            waiter.resolve(record);
          }
        }

        callHandler(record.handlers, 'onOk', {
          trackAlias: message.trackAlias,
          parameters: message.parameters,
          trackProperties: message.trackProperties,
        });
        break;
      }
      case 'request-ok':
        callHandler(record.handlers, 'onUpdateOk');
        break;
      case 'request-error':
        this.#settleRequest(record);
        this.#removeSubscription(record);
        callHandler(record.handlers, 'onError', message);
        break;
      case 'publish-done':
        // Data streams may still be inbound; the alias route stays until
        // the subscription is cancelled or the session ends, so late
        // subgroups still deliver (§9.9 leaves the timing policy to us).
        record.publisherDone = true;
        callHandler(record.handlers, 'onDone', message);
        break;
      case 'publish-state-notify':
        // Unilateral (§9.10): no REQUEST_OK back, and it does not count
        // against MAX_REQUEST_UPDATES.
        callHandler(record.handlers, 'onStateNotify', message.parameters);
        break;
      case 'goaway':
        callHandler(record.handlers, 'onGoaway', message);
        break;
      default:
        this.#fatal(new MoqtProtocolError(`unexpected ${message.kind} on a subscribe request stream`));
    }
  }

  #handleFetchMessage(record: FetchRecord, message: ControlMessage): void {
    switch (message.kind) {
      case 'fetch-ok':
        this.#settleFetch(record);
        callHandler(record.handlers, 'onOk', {
          endOfTrack: message.endOfTrack,
          endLocation: message.endLocation,
          parameters: message.parameters,
          trackProperties: message.trackProperties,
        });
        break;
      // Some deployed relays accept a FETCH with the generic REQUEST_OK
      // instead of the FETCH_OK §9.11 mandates. It
      // carries no End Location/End Of Track, so `onOk` can't fire — the
      // fetch's actual completion still surfaces via onEntry/onEnd on the
      // data stream, which this response has no bearing on. It is still
      // the response, so it has to settle the request: leaving the timer
      // armed would fail an answered fetch (and drop its data stream)
      // once the deadline passed.
      case 'request-ok':
        this.#settleFetch(record);
        break;
      case 'request-error':
        this.#settleRequest(record);
        this.#fetches.delete(record.requestId);
        callHandler(record.handlers, 'onError', message);
        record.stream?.finWrite().catch(() => {});
        break;
      case 'goaway':
        callHandler(record.handlers, 'onGoaway', message);
        break;
      default:
        this.#fatal(new MoqtProtocolError(`unexpected ${message.kind} on a fetch request stream`));
    }
  }

  #handleNamespaceMessage(record: NamespaceSubscriptionRecord, message: ControlMessage): void {
    if (record.cancelled) return;
    switch (message.kind) {
      case 'request-ok':
        if (record.settled) {
          this.#fatal(new MoqtProtocolError('second REQUEST_OK on a subscribe-namespace request stream'));
          return;
        }

        this.#settleRequest(record);
        record.accepted = true;
        record.owed = message.parameters.activeCount ?? 0;
        callHandler(
          record.handlers,
          'onOk',
          message.parameters.activeCount === undefined ? {} : { activeCount: message.parameters.activeCount }
        );
        if (message.parameters.activeCount === 0 && this.#live(record)) callHandler(record.handlers, 'onSynced');
        break;
      case 'request-error':
        // After REQUEST_OK the response is spent: an error then is outside the stream's grammar.
        if (record.settled) {
          this.#fatal(new MoqtProtocolError('REQUEST_ERROR after REQUEST_OK on a subscribe-namespace request stream'));
          return;
        }

        this.#settleRequest(record);
        this.#namespaceSubscriptions.delete(record.requestId);
        callHandler(record.handlers, 'onError', message);
        record.stream?.finWrite().catch(() => {});
        break;
      case 'namespace':
      case 'namespace-done': {
        // Entries follow REQUEST_OK (§9.15); one before it, or after REQUEST_ERROR, is outside the
        // stream's grammar.
        if (!record.accepted) {
          this.#fatal(
            new MoqtProtocolError(`${message.kind} before REQUEST_OK on a subscribe-namespace request stream`)
          );
          return;
        }

        const synced = this.#count(record, message.kind);
        if (synced === undefined) return;

        if (message.kind === 'namespace') {
          record.active.set(JSON.stringify(message.trackNamespaceSuffix), message.trackNamespaceSuffix);
          callHandler(record.handlers, 'onNamespace', message.trackNamespaceSuffix);
          if (synced && this.#live(record)) callHandler(record.handlers, 'onSynced');
        } else if (record.active.delete(JSON.stringify(message.trackNamespaceSuffix))) {
          callHandler(record.handlers, 'onNamespaceDone', message.trackNamespaceSuffix, { requestEnded: false });
        } else {
          // §9.15: NAMESPACE_DONE before the corresponding NAMESPACE MUST close the session.
          this.#fatal(
            new MoqtProtocolError('NAMESPACE_DONE before its NAMESPACE on a subscribe-namespace request stream')
          );
        }
        break;
      }
      case 'goaway':
        if (this.#count(record, 'goaway') === undefined) return;
        callHandler(record.handlers, 'onGoaway', message);
        break;
      default:
        this.#fatal(new MoqtProtocolError(`unexpected ${message.kind} on a subscribe-namespace request stream`));
    }
  }

  #count(record: NamespaceSubscriptionRecord, input: CountedInput): boolean | undefined {
    const step = countedStep(record.owed, input);

    if ('violation' in step) {
      this.#fatal(new MoqtProtocolError(step.violation));
      return undefined;
    }

    record.owed = step.owed;
    return step.synced;
  }

  #cancelSubscription(record: SubscriptionRecord, reason?: unknown): void {
    if (record.cancelled) return;

    record.cancelled = true;
    record.pendingCancelReason = reason;
    this.#settleRequest(record);
    record.stream?.cancel(reason);
    this.#removeSubscription(record);
  }

  #removeSubscription(record: SubscriptionRecord): void {
    record.cancelled = true;
    record.stream?.cancel(record.pendingCancelReason);
    for (const reader of record.readers) void reader.cancel(record.pendingCancelReason).catch(() => {});
    record.readers.clear();
    this.#subscriptions.delete(record.requestId);

    if (record.trackAlias !== undefined && this.#aliasRoutes.get(record.trackAlias) === record) {
      this.#aliasRoutes.delete(record.trackAlias);
    }
  }

  /** A fetch's response arrived: settle it, and forget it if its data stream has already ended (#419). */
  #settleFetch(record: FetchRecord): void {
    this.#settleRequest(record);
    if (record.dataEnded) this.#fetches.delete(record.requestId);
  }

  #cancelFetch(record: FetchRecord, reason?: unknown): void {
    if (record.cancelled) return;

    record.cancelled = true;
    record.pendingCancelReason = reason;
    this.#settleRequest(record);
    record.stream?.cancel(reason);
    void record.reader?.cancel(reason).catch(() => {});
    this.#fetches.delete(record.requestId);
  }

  // --------------------------------------------------------------------------
  // Incoming unidirectional streams (control, subgroup, fetch, padding)
  // --------------------------------------------------------------------------

  async #acceptUnidirectionalStreams(): Promise<void> {
    const reader = this.#transport.incomingUnidirectionalStreams.getReader();

    try {
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;

        void this.#handleUnidirectionalStream(value).catch((error) => {
          if (isMoqtProtocolError(error)) this.#fatal(error);
        });
      }
    } catch {
      // Transport went away; `closed` handles the surfacing.
    } finally {
      reader.releaseLock();
    }
  }

  async #handleUnidirectionalStream(stream: ReadableStream<Uint8Array>): Promise<void> {
    const reader = new StreamReader(stream);

    const streamType = await reader.readVarint();

    if (streamType === STREAM_TYPE.SETUP) {
      await this.#runControlStream(reader);
      return;
    }

    if (this.#destroyed) {
      await reader.cancel();
      return;
    }

    this.#dataReaders.add(reader);

    try {
      if (isSubgroupHeaderType(streamType)) {
        const header = await readSubgroupHeader(reader, streamType);

        await this.#runSubgroupStream(reader, header);
        return;
      }

      if (streamType === STREAM_TYPE.FETCH_HEADER) {
        const { requestId } = await readFetchHeader(reader);

        await this.#runFetchStream(reader, requestId);
        return;
      }

      if (streamType === STREAM_TYPE.PADDING) {
        await reader.cancel();
        return;
      }

      await reader.cancel();
      throw new MoqtProtocolError(`unknown unidirectional stream type 0x${streamType.toString(16)}`);
    } finally {
      this.#dataReaders.delete(reader);
    }
  }

  /** Read one control-message frame using the pull-based stream reader. */
  async #readControlFrame(reader: StreamReader, type: number): Promise<ControlMessage> {
    const high = await reader.readUint8();
    const low = await reader.readUint8();
    const body = await reader.readBytes(high * 256 + low);

    return decodeControlMessage({ type, body }, this.#protocol);
  }

  async #runControlStream(reader: StreamReader): Promise<void> {
    // The stream-type varint (0x2F00) doubles as the first message's type.
    const setup = await this.#readControlFrame(reader, MESSAGE_TYPE.SETUP);
    // A duplex session's transport outlives its subscriber, so the control stream can still deliver after `onClosed`.
    if (this.#destroyed) return;
    if (setup.kind !== 'setup') throw new MoqtProtocolError('control stream did not begin with SETUP');

    if (this.#receivedServerSetup) {
      throw new MoqtProtocolError('received a second control stream');
    }

    this.#receivedServerSetup = true;
    // The option's value is reserved and ignored on receipt: its presence is the declaration.
    this.#maxAgeSupported = declares(setup.options, SETUP_OPTION.MAX_AGE);
    this.#activeCountNegotiated =
      declares(this.#config.setupOptions ?? [], SETUP_OPTION.ACTIVE_COUNT) &&
      declares(setup.options, SETUP_OPTION.ACTIVE_COUNT);
    this.#resolveReady();
    callHandler(this.#callbacks, 'onReady', setup.options);

    // Subsequent control-stream messages: GOAWAY (at most once).
    while (!(await reader.atEnd())) {
      const type = await reader.readVarint();
      const message = await this.#readControlFrame(reader, type);
      if (this.#destroyed) return;
      if (message.kind !== 'goaway') throw new MoqtProtocolError(`unexpected ${message.kind} on the control stream`);

      if (this.#receivedControlGoaway) {
        throw new MoqtProtocolError('received more than one GOAWAY on the control stream');
      }

      this.#receivedControlGoaway = true;
      callHandler(this.#callbacks, 'onGoaway', message);
    }

    // A closed control stream ends the session (§6.3).
    if (!this.#destroyed) {
      this.#fatal(new MoqtProtocolError('peer closed its control stream'));
    }
  }

  /** Wait briefly for a subscription to claim `trackAlias` (§11.3.1 buffering). */
  #waitForAlias(trackAlias: number): Promise<SubscriptionRecord | undefined> {
    const known = this.#aliasRoutes.get(trackAlias);
    if (known || this.#destroyed) return Promise.resolve(known);

    return new Promise((resolve) => {
      const waiters = this.#aliasWaiters.get(trackAlias) ?? [];
      const timeout = this.#config.unknownAliasTimeoutMs ?? DEFAULT_UNKNOWN_ALIAS_TIMEOUT_MS;
      const waiter: AliasWaiter = {
        resolve,
        timer: setTimeout(() => {
          const remaining = this.#aliasWaiters.get(trackAlias)?.filter((w) => w !== waiter);

          if (remaining?.length) this.#aliasWaiters.set(trackAlias, remaining);
          else this.#aliasWaiters.delete(trackAlias);

          resolve(undefined);
        }, timeout),
      };

      waiters.push(waiter);
      this.#aliasWaiters.set(trackAlias, waiters);
    });
  }

  async #runSubgroupStream(reader: StreamReader, header: SubgroupHeader): Promise<void> {
    const record = await this.#waitForAlias(header.trackAlias);

    if (!record || record.cancelled) {
      await reader.cancel();
      return;
    }

    record.readers.add(reader);
    let lastSubgroupId = header.subgroupIdMode === 'explicit' ? header.subgroupId! : 0;

    try {
      for await (const object of readSubgroupObjects(reader, header)) {
        if (record.cancelled) {
          await reader.cancel();
          return;
        }

        lastSubgroupId = object.subgroupId;
        callHandler(record.handlers, 'onObject', object);
      }

      if (record.cancelled) return;
      callHandler(record.handlers, 'onSubgroupEnd', {
        groupId: header.groupId,
        subgroupId: lastSubgroupId,
        endOfGroup: header.endOfGroup,
      });
    } catch (error) {
      if (record.cancelled) return;
      if (isMoqtProtocolError(error)) throw error;

      // A reset stream is a delivery event (timeout, cancellation), not a
      // session error — surface it to the subscription.
      callHandler(record.handlers, 'onSubgroupReset', { groupId: header.groupId, error });
    } finally {
      record.readers.delete(reader);
    }
  }

  async #runFetchStream(reader: StreamReader, requestId: number): Promise<void> {
    const record = this.#fetches.get(requestId);

    // A FETCH_HEADER naming no fetch of ours is dropped, not fatal. That
    // includes a fill fetch stream (§3.4), keyed by a SUBSCRIBE's Request
    // ID — this subscriber never asks for one, so none is expected.
    if (!record || record.cancelled) {
      await reader.cancel();
      return;
    }

    record.reader = reader;

    try {
      for await (const entry of readFetchEntries(reader, record.groupOrder)) {
        if (record.cancelled || this.#destroyed) {
          await reader.cancel();
          return;
        }

        callHandler(record.handlers, 'onEntry', entry);
      }

      // Teardown's or the fetch's own cancel of this reader reads as a clean end.
      if (this.#destroyed || record.cancelled) return;
      callHandler(record.handlers, 'onEnd');
    } catch (error) {
      if (record.cancelled) return;
      if (isMoqtProtocolError(error)) throw error;

      // A reset mid-replay means entries may be missing — never report it
      // as the clean FIN `onEnd` promises.
      if (!this.#destroyed) callHandler(record.handlers, 'onReset', { error });
    } finally {
      // Nothing more arrives for the fetch once its data stream and its response have, so the session forgets it
      // then (#419): kept, the record's handlers held everything they had collected for the session's life. Data can
      // beat the response; until the response, or the request timeout, the record stays for teardown to fail.
      record.dataEnded = true;
      record.reader = undefined;
      if (record.settled) this.#fetches.delete(requestId);
    }
  }

  // --------------------------------------------------------------------------
  // Incoming bidirectional streams (server-initiated requests)
  // --------------------------------------------------------------------------

  async #acceptBidirectionalStreams(): Promise<void> {
    const reader = this.#transport.incomingBidirectionalStreams.getReader();

    try {
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;

        void this.#handleIncomingRequest(value).catch((error) => {
          if (isMoqtProtocolError(error)) this.#fatal(error);
        });
      }
    } catch {
      // Transport went away.
    } finally {
      reader.releaseLock();
    }
  }

  async #handleIncomingRequest(stream: BidirectionalStreamLike): Promise<void> {
    const reader = new StreamReader(stream.readable);
    const message = await readRequest(stream, reader, (type) => this.#readControlFrame(reader, type));
    // A request still arriving when the session ended is dropped: nothing reaches a callback after `onClosed`. (A duplex
    // session's transport outlives its subscriber, for the publisher's drain.)
    if (this.#destroyed) {
      await reader.cancel().catch(() => {});
      void stream.writable.abort().catch(() => {});
      return;
    }
    const initiatingRequestId =
      message.kind === 'fetch'
        ? message.request.requestId
        : message.kind === 'subscribe' ||
            message.kind === 'subscribe-namespace' ||
            message.kind === 'subscribe-tracks' ||
            message.kind === 'publish' ||
            message.kind === 'publish-namespace' ||
            message.kind === 'track-status'
          ? message.requestId
          : undefined;

    // Before answering: a request this client rejects still consumes its id.
    if (initiatingRequestId !== undefined) this.#claimPeerRequestId(initiatingRequestId);

    const writer = stream.writable.getWriter();
    let responded = false;
    // Until its response has been written, the request is teardown's to drop: nothing is answered after `onClosed`.
    const drop = (): void => {
      responded = true;
      void reader.cancel().catch(() => {});
      void writer.abort().catch(() => {});
    };
    const respond = async (bytes: Uint8Array) => {
      if (responded) return;

      responded = true;

      try {
        await writer.write(bytes);
        await writer.close();
      } catch {
        // Peer cancelled, or teardown dropped the request.
      }

      this.#incomingRequests.delete(drop);
      await reader.cancel().catch(() => {});
    };

    this.#incomingRequests.add(drop);

    if (message.kind === 'publish') {
      const callbacks = this.#callbacks;

      if (callbacks.onIncomingPublish) {
        callHandler(callbacks, 'onIncomingPublish', message, {
          accept: () => void respond(encodeRequestOk({}, this.#protocol)),
          reject: (errorCode = REQUEST_ERROR_CODE.UNINTERESTED, reason = '') =>
            void respond(encodeRequestError(errorCode, reason)),
        });
        return;
      }

      await respond(encodeRequestError(REQUEST_ERROR_CODE.UNINTERESTED, 'subscribe-only client'));
      return;
    }

    // Any other server-initiated request: this client doesn't serve them.
    await respond(encodeRequestError(REQUEST_ERROR_CODE.NOT_SUPPORTED, 'subscribe-only client'));
  }
}

/**
 * Create a MOQT session driver over an established transport.
 *
 * @example
 *   ```ts
 *   // TypeScript's DOM lib does not declare WebTransport's `protocol` yet.
 *   const transport = new WebTransport(url, { protocols: [MOQT_PROTOCOL_ID] }) as WebTransport & MoqtTransport;
 *   await transport.ready;
 *   if (transport.protocol !== MOQT_PROTOCOL_ID) throw new Error(`negotiated ${transport.protocol || 'none'}`);
 *   const session = createMoqtSession(transport, {
 *     callbacks: { onGoaway: (g) => migrate(g.newSessionUri) },
 *   });
 *   const subscription = session.subscribe(
 *     { trackNamespace: ['live', 'stream1'], trackName: 'catalog' },
 *     { onObject: (object) => handleCatalogObject(object) }
 *   );
 *   ```;
 */
export function createMoqtSession(transport: MoqtTransport, config: MoqtSessionConfig = {}): MoqtSession {
  return new MoqtSessionImpl(transport, config);
}
