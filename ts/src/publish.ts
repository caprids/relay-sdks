/// <reference lib="esnext.disposable" preserve="true" />
import {
  createMoqtPublishSession,
  createSubgroupWriter,
  MAX_NAMESPACE_FIELDS,
  type MoqtPublishSession,
  type MoqtPublishSessionCallbacks,
  type ObjectStatus,
  type RegisteredTrack,
  type StoredObjectRequest,
  type StoredObject as StoredWireObject,
  type StoredTrackDefinition as StoredWireTrackDefinition,
  type SubgroupWriter,
} from '@caprid/moq-core';
import {
  assertTimeoutMs,
  type ConnectRelayOptions,
  onSessionGoaway,
  openRelaySession,
  type RelaySessionHooks,
  type TransportFraming,
} from './connect-session.js';
import {
  type DeliveryTimeouts,
  NO_DELIVERY_TIMEOUTS,
  publisherTimeouts,
  subscriberTimeouts,
} from './delivery-timeouts.js';
import { asyncDisposable } from './disposal.js';
import { RelayError } from './errors.js';
import { trackSendOptions } from './send-order.js';
import { createSettlingGroups, type SettlingGroups } from './settling-groups.js';
import { type TypedTrack, type TypedTrackWriter, typedRegister } from './typed-track.js';
import { namespaceFields, objectPropertyPairs, payloadBytes, trackName, trackPropertyPairs } from './validation.js';
import { createWriteSlot, noPublishGrantError, type WriteSlot } from './write-slot.js';

/**
 * A subgroup writer that tells the core of every object the transport took, so the core answers the
 * relay's TRACK_STATUS with the track's largest object (draft-22 §9.20.17).
 */
function reportingObjects(subgroup: SubgroupWriter, track: RegisteredTrack): SubgroupWriter {
  return {
    groupId: subgroup.groupId,
    async writeObject(object, options) {
      await subgroup.writeObject(object, options);
      track.objectPublished({ group: subgroup.groupId, object: object.objectId });
    },
    fin: () => subgroup.fin(),
    handOverFin: () => subgroup.handOverFin(),
    abort: (reason) => subgroup.abort(reason),
  };
}

/**
 * Options for connectRelayPublisher: the shared connection options plus the namespace. There is no
 * request deadline; each track's writeTimeoutMs bounds waiting for demand and writing.
 */
export interface ConnectRelayPublisherOptions extends ConnectRelayOptions {
  /** One namespace per publisher connection. Register any number of tracks within it. */
  namespace: readonly string[];
}

/**
 * One MOQT property (a key-value pair) on a registered track or a written object, encoded as
 * supplied. Invalid properties are a TypeError naming the property index. A byte value over 65535
 * bytes is a RangeError, and so is a list past its bound: on a track, more than 65525 encoded bytes
 * (the room SUBSCRIBE_OK leaves), more than 64 pairs, or a 0x0E above 255 or 0x22 other than 1 or 2;
 * on an object, more than 64 KiB encoded (the relay's limit). Both are raised before a track is
 * registered or a write starts.
 */
export interface PublishProperty {
  /** Non-negative safe integer: even types encode an integer, odd types encode bytes. */
  type: number;
  /** A non-negative safe integer for an even type; an `ArrayBufferView`, copied as its raw bytes, for an odd type. */
  value: number | ArrayBufferView;
}

/**
 * What {@link RelayPublisher.registerTrack} needs. The namespace is the publisher connection's;
 * the generic core's type of the same name spells it out as a field one level down.
 */
export interface RegisterTrackOptions {
  /** Track name, unique within this publisher connection, including after its writer closes. */
  track: string;
  /**
   * Track metadata sent to the relay. The SDK adds no default timescale; the relay may
   * add, drop, or rewrite properties before delivery to subscribers. Every
   * SUBSCRIBE_OK carries the relay's track properties, not these, and a Timescale (`0x08`) here is
   * what keeps supplied object Timestamps unchanged. See "Relay property handling" in
   * spec/behavior.md. The list rides in every SUBSCRIBE_OK (and TRACK_STATUS_OK), so it must encode to at most 65525
   * bytes, hold at most 64 pairs (the relay's limit) and keep `0x0E` at most 255 and `0x22` at 1
   * or 2 (draft-22); otherwise the relay would refuse every subscriber, so `registerTrack` throws a
   * RangeError instead.
   *
   * An OBJECT_DELIVERY_TIMEOUT (`0x02`) or SUBGROUP_DELIVERY_TIMEOUT (`0x06`) here, in milliseconds,
   * is the publisher's delivery timeout (draft-22 §5.2), which the first object of a group can
   * override for that group. An object still short of the transport when the object timeout
   * expires fails its write with `DELIVERY_TIMEOUT`; a completed group the relay has not
   * acknowledged when the subgroup timeout expires is reset, and nothing is reported. 0 means no
   * timeout.
   */
  trackProperties?: readonly PublishProperty[];
  /** Deadline for relay demand and stream writes. Default 10 seconds, maximum 2147483647. */
  writeTimeoutMs?: number;
}

/** {@link RegisterTrackOptions} naming a {@link TypedTrack} instead of a track name, so the writer takes its values. */
export interface RegisterTypedTrackOptions<T> extends Omit<RegisterTrackOptions, 'track'> {
  /** The typed track, whose name is the track name, unique within this publisher connection. */
  track: TypedTrack<T>;
}

/**
 * One open group from {@link RelayTrackWriter.openGroup}: a single subgroup stream the application
 * writes objects to in order, then FINs with `close()` or resets with `abort()`. It holds the track's
 * write slot until then, so the track's `write()` and another `openGroup()` fail with `WRITE_PENDING` meanwhile.
 */
export interface RelayGroupWriter {
  /** The group's ID. Group IDs start at 0 on each track and increase by one per group the track opens. */
  readonly groupId: number;
  /**
   * The publisher's namespace that the group goes out on. A supervised publisher's group goes out on the generation it
   * was opened on, which a rotation does not change.
   */
  readonly namespace: readonly string[];
  /** How many objects this group has written; the next `write()` uses it as the object ID. */
  readonly objectCount: number;
  /** True once `close()` completed, or the group was aborted, failed, or lost its track or connection. */
  readonly closed: boolean;
  /**
   * Append one object, starting at ID 0. Each write has its own writeTimeoutMs deadline, and a
   * delivery timeout can end it sooner with `DELIVERY_TIMEOUT`, which resets the whole group.
   * Properties are encoded as supplied; the relay may transform them before delivery. A `0x02` or
   * `0x06` property on object 0 sets the group's delivery timeouts; on a later object it is ignored.
   * `status` is sent only with an empty payload, where it marks the end of the group or track. Such an
   * object cannot carry properties (draft-22 §11.1.2): the call throws a `RangeError` and writes nothing.
   */
  write(
    payload: ArrayBufferView,
    options?: { properties?: readonly PublishProperty[]; status?: ObjectStatus },
  ): Promise<void>;
  /**
   * FIN the group within writeTimeoutMs. Resolves once the FIN is handed to the transport, not once
   * the relay acknowledges it. Idempotent after successful completion.
   */
  close(): Promise<void>;
  /**
   * Reset this group and free the track for the next random-access point. After a clean `close()`
   * this has no effect: the FIN already ended the stream (draft-22 §11.3.2).
   */
  abort(reason?: unknown): void;
  /** Encode UTF-8 text and write one object with the same options and semantics as write(). */
  writeText(text: string, options?: { properties?: readonly PublishProperty[]; status?: ObjectStatus }): Promise<void>;
  /**
   * Serialize with JSON.stringify and write one object. NaN, an infinity, a Map or a Set anywhere in the value throws a
   * TypeError, unless a `toJSON` replaces it. Serialization errors leave the writer usable.
   */
  writeJSON(
    value: unknown,
    options?: { properties?: readonly PublishProperty[]; status?: ObjectStatus },
  ): Promise<void>;
}

/**
 * One registered track on a publisher connection, from {@link RelayPublisher.registerTrack}.
 * Registration sends nothing; `write()` and `openGroup()` send, after waiting for relay demand.
 * The behaviour behind this interface is the track's write slot (see CONTEXT.md and the
 * "Write phases and interruptions" table in spec/behavior.md).
 */
export interface RelayTrackWriter {
  /**
   * Whether the relay currently has an upstream subscription for this track, so a write would
   * proceed at once. Demand is the relay's own subscription, shared by every downstream viewer
   * and ended when the relay chooses: it is neither a viewer count nor a liveness signal. Always false once the track is closed.
   */
  readonly hasDemand: boolean;
  /** True once the application closed or aborted the track, or its publication or connection ended. */
  readonly closed: boolean;
  /**
   * The current demand state first, then one value per relay subscription change: `true` when the
   * relay subscribes or replaces its subscription (so `true` can repeat), `false` when its
   * subscription ends. Ends when the track ends. This is how a catalog re-sends its document on
   * every relay subscription. Values are per relay subscription, never per downstream viewer.
   */
  demandChanges(): AsyncIterableIterator<boolean>;
  /**
   * Open a group and hold the track's single write slot until it closes or aborts. Waits for relay
   * demand, for room under the connection's settling-group limit and for the stream, within
   * writeTimeoutMs.
   *
   * With `payload`, the group opens with it as object 0 and resolves once the transport takes it
   * (`objectCount` is 1). Its delivery timeout counts from this call, so every wait before the stream
   * opens counts (draft-22 §5.2), and a `0x02` or `0x06` property in `properties` sets the group's
   * delivery timeouts. If it expires the call fails with `DELIVERY_TIMEOUT` and the group is reset.
   * Without `payload` there is no object to time, so only writeTimeoutMs bounds the wait; `properties`
   * without `payload` is a TypeError.
   */
  openGroup(options?: {
    payload?: ArrayBufferView;
    properties?: readonly PublishProperty[];
    signal?: AbortSignal;
  }): Promise<RelayGroupWriter>;
  /**
   * Send one independent object/group. Waits for relay demand (see hasDemand). Resolves when the
   * transport accepts the complete group, not when a downstream viewer acknowledges it.
   * Only one write may be pending; await it before writing again. Any ArrayBufferView is
   * copied as its raw bytes; anything else is a TypeError that leaves the track usable.
   * Properties are encoded as supplied; the relay may transform them before delivery.
   * Failure resets this group and leaves the track usable while the connection is open.
   * Data may already have reached the relay; choose the next object explicitly (no automatic retry).
   */
  write(
    payload: ArrayBufferView,
    options?: { properties?: readonly PublishProperty[]; signal?: AbortSignal },
  ): Promise<void>;
  /**
   * End the track and cancel an outstanding write or open group. The relay's subscription ends with PUBLISH_DONE
   * `TRACK_ENDED`: the track is complete. The publisher connection stays open. Idempotent.
   */
  close(): void;
  /**
   * End the track as failed so subscribers can tell a partial track from a complete one.
   *
   * Like `close()`, except the subscription ends with PUBLISH_DONE `INTERNAL_ERROR` (status 0, `internal error`)
   * instead of `TRACK_ENDED`, and any in-flight write or open group fails with `reason` (or a `CLOSED` RelayError if
   * omitted) and is reset. The relay forwards only the failed status, not `reason`. Only the first call to `close()` or
   * `abort()` takes effect.
   */
  abort(reason?: unknown): void;
  /** Encode UTF-8 text and write one object with the same options and semantics as write(). */
  writeText(text: string, options?: { properties?: readonly PublishProperty[]; signal?: AbortSignal }): Promise<void>;
  /**
   * Serialize with JSON.stringify and write one object. NaN, an infinity, a Map or a Set anywhere in the value throws a
   * TypeError, unless a `toJSON` replaces it. Serialization errors leave the writer usable.
   */
  writeJSON(value: unknown, options?: { properties?: readonly PublishProperty[]; signal?: AbortSignal }): Promise<void>;
}

/**
 * One object of a stored track, as {@link RegisterStoredTrackOptions.readObjects} returns it. The payload and properties
 * are checked and copied as a written object's are, and sent as they are.
 */
export interface StoredObject {
  /** Object ID within its group: a non-negative safe integer. */
  objectId: number;
  /** The object's bytes; any `ArrayBufferView`, at most 16 MiB. */
  payload: ArrayBufferView;
  /** Object properties (LOC frame metadata, for one), as on a written object. */
  properties?: readonly PublishProperty[];
}

export type { StoredObjectRequest } from '@caprid/moq-core';

/**
 * What {@link RelayPublisher.registerStoredTrack} needs: a track whose objects the application already holds, such as
 * a recording on disk, and a way to read them back.
 */
export interface RegisterStoredTrackOptions {
  /** Track name, unique within the namespace's publication across stored and written tracks. */
  track: string;
  /** Track metadata sent to the relay, checked as `RegisterTrackOptions.trackProperties` is. */
  trackProperties?: readonly PublishProperty[];
  /**
   * The track's Largest Object: the Location of its last stored object. Every SUBSCRIBE_OK and TRACK_STATUS_OK carries
   * it as LARGEST_OBJECT, and it bounds every FETCH and fill: a range that starts past it is refused with INVALID_RANGE.
   */
  largestObject: {
    /** Group ID of the last stored object. */
    group: number;
    /** Its Object ID within that group. */
    object: number;
  };
  /**
   * Whether `largestObject` is the track's last object, as it is for a finished recording. Default true. FETCH_OK then
   * says End Of Track for a range that reaches it, and each relay subscription gets one End of Track object right after
   * it, which ends the group the relay's fill delivered and tells it where the track ends.
   */
  endOfTrack?: boolean;
  /**
   * Read the objects of one group, `request.group`, from `startObject` through `endObject` (inclusive; `undefined`
   * through the end of the group), in increasing Object ID order. An Object ID left out is an object that does not
   * exist, and an empty array means none in the range does. Resolve `undefined` when the group's status is unknown, such
   * as a group the recording missed: a range that is all unknown is marked with End of Unknown Range, and any other
   * range is cut there, its stream reset with `UNKNOWN_OBJECT_STATUS`. A rejection, or an object outside the request or
   * out of order, fails that FETCH or fill the same way, or refuses the FETCH if it has not been answered yet (as an
   * unknown end group does). `request.signal` aborts when the answer is no longer wanted.
   */
  readObjects(request: StoredObjectRequest): Promise<readonly StoredObject[] | undefined>;
}

/**
 * A track registered with {@link RelayPublisher.registerStoredTrack}. Nothing is written to it: the publisher answers
 * the relay's requests for it from `readObjects`.
 */
export interface RelayStoredTrack {
  /** The registered track name. */
  readonly track: string;
  /** True once the application closed the track, or its publication or connection ended. */
  readonly closed: boolean;
  /**
   * Stop serving the track: refuse future requests for it, end the relay's subscriptions with PUBLISH_DONE Track Ended,
   * and cancel the FETCHes and fills being served, which aborts their `readObjects` signals. The publisher connection
   * stays open. Idempotent.
   */
  close(): void;
}

/** The kind of relay request a served namespace resolves a track for. */
export type StoredTrackRequestKind = 'subscribe' | 'fetch' | 'track-status';

/** What {@link ServeNamespaceOptions.resolve} is asked: one track, named by a relay request beneath the served prefix. */
export interface StoredTrackRequest {
  /**
   * The request's namespace fields after the publisher's namespace and the served `prefix`, in order; empty for a track
   * directly under the prefix. The relay delivers them verbatim, so this is what the application put in the address.
   */
  path: readonly string[];
  /** The requested track name. */
  track: string;
  /**
   * The relay request that asked first. The relay SUBSCRIBEs before its first FETCH of a track, and answers a
   * viewer's TRACK_STATUS itself, so `subscribe` is what a first request usually is.
   */
  kind: StoredTrackRequestKind;
  /** Aborted once nobody can use the answer: the served namespace was closed, or the connection ended. */
  signal: AbortSignal;
}

/**
 * A stored track {@link ServeNamespaceOptions.resolve} found: what {@link RelayPublisher.registerStoredTrack} takes, less
 * the track name, which the request gave. It is checked as `registerStoredTrack` checks its options, and a definition
 * that fails the check fails its requests as a throwing `resolve` does.
 */
export type StoredTrackDefinition = Omit<RegisterStoredTrackOptions, 'track'>;

/** What {@link RelayPublisher.serveNamespace} needs. */
export interface ServeNamespaceOptions {
  /**
   * The namespace fields beneath the publisher's namespace to serve, matched field by field. Default `[]`: everything
   * beneath the publisher's namespace. The publisher namespace and the prefix together must stay within 32 fields.
   */
  prefix?: readonly string[];
  /**
   * Find the stored track a relay request names, or answer `null` (or `undefined`) for none, which the publisher refuses
   * with `DOES_NOT_EXIST` (the relay passes it on as request error 16 `not found`). It is called only for a track
   * no registered track answers. Requests for the same track (path and name) that arrive while it is pending share one
   * call, and a track it found is kept for the requests after it (`maxTracks`, `idleTimeoutMs`); nothing else is kept,
   * so a track it did not find is asked about again next time. A throw or rejection refuses the waiting requests with
   * `INTERNAL_ERROR` and never ends the connection.
   */
  resolve(
    request: StoredTrackRequest,
  ): Promise<StoredTrackDefinition | null | undefined> | StoredTrackDefinition | null | undefined;
  /** How many found tracks to keep at most. Tracks being served stay over the bound and leave once idle. Default 1024. */
  maxTracks?: number;
  /** How long a found track nobody is using stays kept, in milliseconds. Default 60000. */
  idleTimeoutMs?: number;
}

/** A namespace the publisher answers on demand, from {@link RelayPublisher.serveNamespace}. */
export interface RelayServedNamespace {
  /** The served prefix, beneath the publisher's namespace. */
  readonly prefix: readonly string[];
  /** True once the application closed it, or its publication or connection ended. */
  readonly closed: boolean;
  /**
   * Stop serving: refuse future requests beneath the prefix (registered tracks still answer theirs), abort the pending
   * `resolve` signals, and end the relay's subscriptions and FETCHes of every track it found, as
   * {@link RelayStoredTrack.close} does. The publisher connection stays open. Idempotent.
   */
  close(): void;
}

/**
 * A connection that can only publish, serving one namespace. Create one with
 * {@link connectRelayPublisher}. Subscribing uses a separate connection; see `connectRelaySubscriber`.
 */
export interface RelayPublisher {
  /**
   * Register a track this publisher will serve and return its writer. Nothing is sent: the relay
   * learns of the track when a subscriber asks for it, and bytes move when the writer's `write()`
   * or `openGroup()` runs, after waiting for that relay demand. No capture starts and no media
   * catalog is published. Track names are unique per publisher connection, including after their
   * writer closes.
   */
  registerTrack(options: RegisterTrackOptions): RelayTrackWriter;
  /** With a typed track (see `defineTrack`), the writer also takes its values: `writeValue`, on it and on its groups. */
  registerTrack<T>(options: RegisterTypedTrackOptions<T>): TypedTrackWriter<T>;
  /**
   * Register a stored track: one whose objects the application already holds and reads back on request, for video on
   * demand. Nothing is sent at registration. When the relay subscribes, the publisher answers with SUBSCRIBE_OK carrying
   * `largestObject`, serves the fill the relay asks for (its current group) from `readObjects`, and sends no other
   * object on the subscription but the End of Track one (`endOfTrack`). When the relay FETCHes a range, as it does for
   * each group a viewer asks for that its cache does not hold, the publisher answers FETCH_OK and one fetch stream read
   * from `readObjects`. See spec/behavior.md, "Stored tracks".
   */
  registerStoredTrack(options: RegisterStoredTrackOptions): RelayStoredTrack;
  /**
   * Answer the relay's requests beneath a namespace on demand, without registering each track: a mapper next to a store
   * of recordings announces one namespace and serves any of them by name. A SUBSCRIBE, FETCH or TRACK_STATUS that no
   * registered track answers, for a namespace that starts with the publisher's namespace and `prefix`, is passed to
   * `resolve`, and the stored track it finds is served exactly as `registerStoredTrack` would serve it. Nothing is sent
   * at the call, and nothing per track is ever announced: the relay routes a request for any namespace beneath
   * an announced one to its announcer. Like a first registered track, it lets the announce go out. Two served
   * prefixes may not overlap (either containing the other): a RangeError. See spec/behavior.md, "Served namespaces".
   */
  serveNamespace(options: ServeNamespaceOptions): RelayServedNamespace;
  /**
   * Settles once the namespace announce has reached the wire on a solicitation that covers it,
   * which is no earlier than the first registered track. It is the strongest fact the publisher
   * has: the relay acknowledges an announce with nothing and routes subscribes for the namespace
   * about a round trip later, so a subscribe that races it is rejected (request error 16
   * `unroutable`; see spec/behavior.md). It stays pending while no
   * solicitation covers the namespace. A write waiting for demand then reports
   * `NAMESPACE_NOT_SOLICITED` at its deadline if solicitations arrived and none covers it, or
   * `WRITE_TIMEOUT` if none arrived at all. One exception: when the token grants no publishing at
   * all (a JWT with a `get` claim and no `put` claim, read without verifying it), no solicitation
   * can ever arrive, so this rejects at once with `NAMESPACE_NOT_SOLICITED`, and a write that would
   * wait for demand fails with it at once. The connection and its tracks stay open. The
   * connection's closure terminates it if that comes first: the closure's error, or a `CLOSED`
   * RelayError after a clean shutdown. Pre-handled, so nobody has to await it.
   */
  readonly announced: Promise<void>;
  /** Ends when the connection shuts down. Errors are returned as data; this never rejects. */
  readonly closed: Promise<{
    /** The failure that ended the connection; absent after a clean shutdown. */
    error?: unknown;
  }>;
  /**
   * When the relay will end this connection for its credential's expiry: the `RelayCredential`'s `expiresAt`, or the
   * JWT's `exp` claim, read without verifying it. `undefined` when neither is known. The relay closes the session then
   * with `UNAUTHORIZED` in phase `connection`; open a replacement before it. Supervised connections do.
   */
  readonly expiresAt: Date | undefined;
  /**
   * Which transport this connection runs on: `'webtransport'`, `'native-quic'` or `'websocket'`, as the transport
   * factory named it once the transport was ready. A factory that names none is WebTransport, as the connection's
   * SETUP takes it. With `withWebSocketFallback` (`@caprid/relay-websocket`) it says which dial won. Fixed for the
   * connection's life.
   */
  readonly framing: TransportFraming;
  /**
   * End all tracks, retract the namespace, and wait for transport shutdown. First waits, for up to
   * the largest writeTimeoutMs among the tracks, for completed groups the relay has not yet
   * acknowledged; any still unacknowledged after that may be lost. Idempotent.
   */
  close(): Promise<void>;
  /**
   * Calls `close()` when an `await using` block exits, including when the block throws. Installed only where the
   * runtime defines `Symbol.asyncDispose`.
   */
  [Symbol.asyncDispose](): Promise<void>;
}

/**
 * One namespace a connection announces, with the tracks it serves: what `connectRelay` returns from `publish()`. A
 * dedicated publisher connection is one of these. Its tracks behave as on {@link RelayPublisher}.
 */
export interface RelayPublication {
  /** The announced namespace. */
  readonly namespace: readonly string[];
  /**
   * Settles once the namespace announce has reached the wire on a solicitation that covers it, no earlier than the
   * first registered track; see {@link RelayPublisher.announced}. Terminated by the publication or connection ending
   * first. Pre-handled, so nobody has to await it.
   */
  readonly announced: Promise<void>;
  /** Register a track in this namespace and return its writer, as {@link RelayPublisher.registerTrack} does. */
  registerTrack(options: RegisterTrackOptions): RelayTrackWriter;
  /** With a typed track (see `defineTrack`), the writer also takes its values: `writeValue`, on it and on its groups. */
  registerTrack<T>(options: RegisterTypedTrackOptions<T>): TypedTrackWriter<T>;
  /** Register a stored track in this namespace, as {@link RelayPublisher.registerStoredTrack} does. */
  registerStoredTrack(options: RegisterStoredTrackOptions): RelayStoredTrack;
  /**
   * Answer requests beneath this namespace on demand, as {@link RelayPublisher.serveNamespace} does; `prefix` is beneath
   * this publication's namespace.
   */
  serveNamespace(options: ServeNamespaceOptions): RelayServedNamespace;
  /**
   * Resolves once the publication has ended: after `close()`, when the relay withdrew its interest in the namespace
   * (`NAMESPACE_ENDED`; the connection stays open), or with the connection. Never rejects.
   */
  readonly closed: Promise<{
    /** What ended it; absent after `close()` or a clean connection shutdown. */
    error?: unknown;
  }>;
  /**
   * End this namespace's tracks, wait for their completed groups the relay has not acknowledged (as
   * {@link RelayPublisher.close} does), then withdraw the namespace. The connection stays open. Idempotent.
   */
  close(): Promise<void>;
}

/** What one connection's publications share, and how the connection tells them it has ended. */
interface PublishHost {
  /** The session callbacks that reach the publications; the session is created with them. */
  callbacks: Pick<
    MoqtPublishSessionCallbacks,
    'onAnnounced' | 'onAnnounceEnded' | 'onSubscribe' | 'onRequestUpdate' | 'onSubscribeEnd' | 'onTrackBinding'
  >;
  /** Bind the session once it is up. Before this, `publish()` throws. */
  bind(
    session: MoqtPublishSession,
    lifetime: { assertOpen(): void; closed: Promise<{ error?: unknown }>; noPublishGrant: boolean },
  ): void;
  /** Announce `namespace` and serve tracks in it. A namespace published once on a connection stays taken. */
  publish(namespace: string[]): RelayPublication;
  /** End every publication's tracks and wait for their groups to settle, for a connection about to close. */
  endAll(): Promise<void>;
  /** End one publication while the connection lives: its tracks fail with `error`, and the namespace is withdrawn. */
  disconnect(namespace: readonly string[], error: unknown): void;
}

/**
 * Create the publishing state of one connection. `onNamespaceEnded` is told when the relay withdraws its interest in
 * a namespace while the connection lives (no solicitation covers it anymore).
 */
function createPublishHost(onNamespaceEnded: (namespace: readonly string[], error: unknown) => void): PublishHost {
  type Publication = {
    api: RelayPublication;
    /** One write slot per registered track; the session's binding callback reaches them through here. */
    tracks: Map<string, WriteSlot>;
    announce(): void;
    /** The connection ended, or (`live`) the namespace was lost while it lives: its tracks end at the core too. */
    disconnect(error: unknown, live?: boolean): void;
    /** End the tracks and drain their groups for at least `drainMs`, or the tracks' own largest deadline. */
    end(drainMs?: number): Promise<void>;
    /** The largest write deadline among the tracks. */
    readonly drainMs: number;
  };
  const publications = new Map<string, Publication>();
  // Each relay subscription's delivery timeouts (§5.2), by its request ID, which the core also uses as its track alias:
  // SUBSCRIBE's parameters, as REQUEST_UPDATE changes them.
  const subscriptionTimeouts = new Map<number, DeliveryTimeouts>();
  // Groups whose FIN the transport took but the relay has not acknowledged, shared by every track on the connection.
  const settlingGroups = createSettlingGroups();
  /** Set once the connection starts closing: no publication may start after `endAll()` took its snapshot. */
  let shuttingDown = false;
  let bound:
    | {
        session: MoqtPublishSession;
        assertOpen(): void;
        closed: Promise<{ error?: unknown }>;
        noPublishGrant: boolean;
      }
    | undefined;
  let ended = false;
  const key = (namespace: readonly string[]) => JSON.stringify(namespace);

  const create = (
    namespace: string[],
    { session, assertOpen, closed: connectionClosed, noPublishGrant }: NonNullable<typeof bound>,
  ): Publication => {
    const tracks = new Map<string, WriteSlot>();
    // Stored tracks have no write slot; their names share the publication's track names with the written ones.
    const storedTracks = new Map<string, { close(): void }>();
    // Served namespaces beneath this one, so the publication's end closes them.
    const servedNamespaces = new Set<{ close(): void }>();
    // The connection's limit applies to every publication's groups, but closing one waits only for its own.
    const ownGroups = createSettlingGroups(Number.POSITIVE_INFINITY);
    const groups: SettlingGroups = {
      hasRoom: () => settlingGroups.hasRoom(),
      waitForRoom: (interrupted) => settlingGroups.waitForRoom(interrupted),
      add(settled) {
        settlingGroups.add(settled);
        ownGroups.add(settled);
      },
      drain: (timeoutMs, stop) => ownGroups.drain(timeoutMs, stop),
      get size() {
        return ownGroups.size;
      },
    };
    /** Set once the application's close() starts. */
    let closingByApplication = false;
    /** Set when the namespace was lost while the connection lives: every later operation fails with it. */
    let lost: { error: unknown } | undefined;
    const assertPublished = () => {
      assertOpen();
      if (lost) throw lost.error;
    };
    // What closing waits for: the largest write deadline among the tracks.
    let drainMs = 0;
    let closing = false;
    let shutdown: Promise<void> | undefined;
    let resolveClosed: (info: { error?: unknown }) => void = () => {};
    const closed = new Promise<{ error?: unknown }>((resolve) => {
      resolveClosed = resolve;
    });
    let announce: () => void = () => {};
    let abandonAnnounce: (reason: unknown) => void = () => {};
    const announced = new Promise<void>((resolve, reject) => {
      announce = resolve;
      abandonAnnounce = reject;
    });
    // Nobody may await readiness; a rejection must not surface as an unhandled rejection.
    void announced.catch(() => {});
    // A token that grants no publishing gets no solicitation, so the announce can never reach the wire. The connection
    // and the tracks stay open, as for any namespace no solicitation covers.
    if (noPublishGrant) abandonAnnounce(noPublishGrantError('connection'));

    const endTracks = async (atLeastMs = 0) => {
      closing = true;
      for (const slot of tracks.values()) slot.writer.close();
      for (const stored of storedTracks.values()) stored.close();
      for (const served of [...servedNamespaces]) served.close();
      // Chromium resets every stream still awaiting its acknowledgment when the session closes, so give the last
      // groups up to one write deadline to settle; after that they may be lost.
      await groups.drain(Math.max(drainMs, atLeastMs), connectionClosed);
    };

    session.announce(namespace);
    return {
      tracks,
      announce: () => announce(),
      disconnect(error, live = false) {
        closing = true;
        if (live) lost = { error };
        // Only a clean shutdown (no error at all) becomes CLOSED; a closure reason of `null` is preserved.
        abandonAnnounce(
          error === undefined
            ? new RelayError('CLOSED', 'Relay publisher closed before its namespace was announced', 'connection')
            : error,
        );
        // A namespace lost while the connection lives ends its tracks as `close()` would, failing what is in flight with
        // `error` before the core ends the track; the transport goes on, and so do the delivery timeouts it still needs.
        for (const slot of tracks.values()) {
          if (live) slot.end(error);
          else slot.disconnect(error);
        }
        for (const stored of storedTracks.values()) stored.close();
        for (const served of [...servedNamespaces]) served.close();
        // The relay withdrawing the namespace while the application's own close() drains it does not make that close a
        // withdrawal: `closed` reports the close the application asked for.
        resolveClosed(error === undefined || (live && closingByApplication) ? {} : { error });
      },
      end: endTracks,
      get drainMs() {
        return drainMs;
      },
      api: {
        namespace,
        announced,
        closed,
        registerTrack: typedRegister(({ track, trackProperties, writeTimeoutMs = 10_000 }) => {
          // Arguments first, then connection state, then the registry.
          const name = trackName(track);
          const properties = trackPropertyPairs(trackProperties);
          assertTimeoutMs('writeTimeoutMs', writeTimeoutMs);
          assertPublished();
          if (closing) throw new RelayError('CLOSED', 'Relay publisher is closed', 'connection');
          if (tracks.has(name) || storedTracks.has(name))
            throw new RangeError('Track name is already registered on this publisher connection');

          const registered = session.registerTrack({
            trackNamespace: namespace,
            trackName: name,
            trackProperties: properties,
          });
          const sendOptions = trackSendOptions(properties);
          const slot = createWriteSlot({
            // Frozen, since every group of the track hands it to the application.
            namespace: Object.freeze([...namespace]),
            openSubgroup: async (trackAlias, groupId) =>
              reportingObjects(
                createSubgroupWriter(await session.openUniStream(trackAlias, sendOptions), {
                  trackAlias,
                  groupId,
                  hasProperties: true,
                }),
                registered,
              ),
            settlingGroups: groups,
            namespaceSolicited: () => session.isSolicited(namespace),
            noPublishGrant,
            assertOpen: assertPublished,
            endTrack: (failed) => (failed ? registered.abort() : registered.end()),
            writeTimeoutMs,
            trackTimeouts: publisherTimeouts(properties),
            subscriberTimeouts: (trackAlias) => subscriptionTimeouts.get(trackAlias) ?? NO_DELIVERY_TIMEOUTS,
          });
          tracks.set(name, slot);
          drainMs = Math.max(drainMs, writeTimeoutMs);
          return slot.writer;
        }),
        registerStoredTrack({ track, ...definition }) {
          // Arguments first, then connection state, then the registry.
          const name = trackName(track);
          const { trackProperties: properties, largestObject: largest, storedObjects } = storedDefinition(definition);
          assertPublished();
          if (closing) throw new RelayError('CLOSED', 'Relay publisher is closed', 'connection');
          if (tracks.has(name) || storedTracks.has(name))
            throw new RangeError('Track name is already registered on this publisher connection');

          let storedClosed = false;
          const registered = session.registerTrack({
            trackNamespace: namespace,
            trackName: name,
            trackProperties: properties,
            getLargestObject: () => largest,
            storedObjects,
          });
          const stored = {
            get closed() {
              return storedClosed;
            },
            close() {
              if (storedClosed) return;
              storedClosed = true;
              registered.end();
            },
          };
          storedTracks.set(name, stored);
          return {
            track: name,
            get closed() {
              return stored.closed;
            },
            close: () => stored.close(),
          };
        },
        serveNamespace({ prefix = [], resolve, maxTracks, idleTimeoutMs }) {
          // Arguments first, then connection state.
          if (!Array.isArray(prefix)) throw new TypeError('prefix must be an array of non-empty string fields');
          const fields = prefix.length === 0 ? [] : namespaceFields(prefix);
          if (namespace.length + fields.length > MAX_NAMESPACE_FIELDS)
            throw new RangeError(`The namespace and the prefix must contain at most ${MAX_NAMESPACE_FIELDS} fields`);
          if (typeof resolve !== 'function') throw new TypeError('resolve must be a function');
          assertPublished();
          if (closing) throw new RelayError('CLOSED', 'Relay publisher is closed', 'connection');

          let servedClosed = false;
          const handle = session.serveNamespace({
            trackNamespacePrefix: [...namespace, ...fields],
            ...(maxTracks === undefined ? {} : { maxTracks }),
            ...(idleTimeoutMs === undefined ? {} : { idleTimeoutMs }),
            resolve: async ({
              path,
              trackName: track,
              kind,
              signal,
            }): Promise<StoredWireTrackDefinition | undefined> => {
              const found = await resolve({ path, track, kind, signal });
              if (found === null || found === undefined) return undefined;
              const { trackProperties, largestObject, storedObjects } = storedDefinition(found);
              return { trackProperties, largestObject, storedObjects };
            },
          });
          const served = {
            get closed() {
              return servedClosed;
            },
            close() {
              if (servedClosed) return;
              servedClosed = true;
              servedNamespaces.delete(served);
              handle.close();
            },
          };
          servedNamespaces.add(served);
          return {
            prefix: [...fields],
            get closed() {
              return served.closed;
            },
            close: () => served.close(),
          };
        },
        close() {
          shutdown ??= (async () => {
            if (ended) return;
            closingByApplication = true;
            await endTracks();
            abandonAnnounce(
              new RelayError('CLOSED', 'Relay publication closed before its namespace was announced', 'connection'),
            );
            session.withdraw(namespace);
            resolveClosed({});
          })();
          return shutdown;
        },
      },
    };
  };

  return {
    callbacks: {
      onAnnounced: ({ namespace }) => publications.get(key(namespace))?.announce(),
      onAnnounceEnded: ({ namespace, error }) => onNamespaceEnded(namespace, error),
      onSubscribe: ({ requestId, parameters }) => subscriptionTimeouts.set(requestId, subscriberTimeouts(parameters)),
      onRequestUpdate: ({ requestId, parameters }) => {
        const previous = subscriptionTimeouts.get(requestId);
        if (previous) subscriptionTimeouts.set(requestId, subscriberTimeouts(parameters, previous));
      },
      onSubscribeEnd: ({ requestId }) => subscriptionTimeouts.delete(requestId),
      onTrackBinding: ({ trackNamespace, trackName, trackAlias }) =>
        publications.get(key(trackNamespace))?.tracks.get(trackName)?.bind(trackAlias),
    },
    bind(session, lifetime) {
      bound = {
        session,
        assertOpen: lifetime.assertOpen,
        closed: lifetime.closed,
        noPublishGrant: lifetime.noPublishGrant,
      };
      void lifetime.closed.then(({ error }) => {
        ended = true;
        for (const publication of publications.values()) publication.disconnect(error);
      });
    },
    publish(namespace) {
      if (!bound) throw new Error('publish before the connection is up');
      bound.assertOpen();
      if (ended || shuttingDown) throw new RelayError('CLOSED', 'Relay connection is closed', 'connection');
      if (publications.has(key(namespace)))
        throw new RangeError(
          'Namespace is already published on this connection, including after its publication closed',
        );
      const publication = create(namespace, bound);
      publications.set(key(namespace), publication);
      return publication.api;
    },
    disconnect(namespace, error) {
      const publication = publications.get(key(namespace));
      if (!publication || ended) return;
      bound?.session.withdraw([...namespace]);
      publication.disconnect(error, true);
    },
    async endAll() {
      shuttingDown = true;
      // The connection's groups get the largest deadline among all its tracks, as a publisher connection's do.
      const all = [...publications.values()];
      const drainMs = Math.max(0, ...all.map((publication) => publication.drainMs));
      await Promise.all(all.map((publication) => publication.end(drainMs)));
    },
  };
}

/**
 * Open a dedicated Relay publisher connection. Subscribers use connectRelaySubscriber; `connectRelay` opens one
 * connection that does both. A relay must solicit the namespace and subscribe upstream before data can flow.
 */
export async function connectRelayPublisher(options: ConnectRelayPublisherOptions): Promise<RelayPublisher> {
  // Arguments before anything else: an invalid namespace never reaches the token provider or the
  // transport factory.
  const namespace = namespaceFields(options.namespace);

  let endConnection: (error: unknown) => void = () => {};
  const host = createPublishHost((_namespace, error) => endConnection(error));
  const lifetime = await openRelaySession(options, (transport, callbacks, setupOptions) => {
    endConnection = (error) =>
      callbacks.onClosed?.({
        error: new RelayError('NAMESPACE_ENDED', 'Relay withdrew the namespace', 'connection', { cause: error }),
      });
    return createMoqtPublishSession(transport, {
      implementationName: '@caprid/relay publisher',
      setupOptions,
      callbacks: { ...callbacks, ...host.callbacks },
      // A supervisor that keeps the connection serving after GOAWAY still hears the namespace's loss.
      servesAfterGoaway: (options as RelaySessionHooks)[onSessionGoaway] !== undefined,
    });
  });
  host.bind(lifetime.session, lifetime);
  const publication = host.publish(namespace);
  let shutdown: Promise<void> | undefined;

  const closed = lifetime.transportClosed.then(
    () => lifetime.closed,
    () => lifetime.closed,
  );

  return asyncDisposable<RelayPublisher>({
    announced: publication.announced,
    closed,
    expiresAt: lifetime.expiresAt === undefined ? undefined : new Date(lifetime.expiresAt.getTime()),
    framing: lifetime.framing,
    registerTrack: publication.registerTrack,
    registerStoredTrack: (options) => publication.registerStoredTrack(options),
    serveNamespace: (options) => publication.serveNamespace(options),
    close() {
      shutdown ??= (async () => {
        await host.endAll();
        lifetime.close();
        await closed;
      })();
      return shutdown;
    },
  });
}

/**
 * Check a stored track's definition, as `registerStoredTrack` takes it or a served namespace's `resolve` answers it, and
 * turn it into the core's: checked properties, a copied Largest Object, and a reader whose answers are checked too.
 */
function storedDefinition(definition: StoredTrackDefinition): {
  trackProperties: ReturnType<typeof trackPropertyPairs>;
  largestObject: { group: number; object: number };
  storedObjects: {
    endOfTrack: boolean;
    readObjects: (request: StoredObjectRequest) => Promise<StoredWireObject[] | undefined>;
  };
} {
  const {
    trackProperties,
    largestObject,
    endOfTrack = true,
    readObjects,
  } = (definition ?? {}) as StoredTrackDefinition;
  const properties = trackPropertyPairs(trackProperties);
  const largest = storedLocation(largestObject);
  if (typeof endOfTrack !== 'boolean') throw new TypeError('endOfTrack must be a boolean');
  if (typeof readObjects !== 'function') throw new TypeError('readObjects must be a function');
  return {
    trackProperties: properties,
    largestObject: largest,
    storedObjects: {
      endOfTrack,
      readObjects: async (request) => {
        const objects = await readObjects(request);
        return objects === undefined ? undefined : storedWireObjects(objects);
      },
    },
  };
}

/** Check a stored track's Largest Object and copy it, so later mutation cannot change what the publisher reports. */
function storedLocation(location: unknown): { group: number; object: number } {
  const { group, object } = (location ?? {}) as { group?: unknown; object?: unknown };
  if (!Number.isSafeInteger(group) || (group as number) < 0 || !Number.isSafeInteger(object) || (object as number) < 0)
    throw new TypeError('largestObject must be { group, object } with non-negative safe integers');
  return { group: group as number, object: object as number };
}

/**
 * Check and copy what `readObjects` answered. A failure here fails the request the read was for, as a rejection does;
 * the core checks the order and the range.
 */
function storedWireObjects(objects: unknown): StoredWireObject[] {
  if (!Array.isArray(objects)) throw new TypeError('readObjects must resolve an array of objects or undefined');
  return objects.map((object: StoredObject) => {
    if (!Number.isSafeInteger(object?.objectId) || object.objectId < 0)
      throw new TypeError('A stored object needs a non-negative safe integer objectId');
    const properties = objectPropertyPairs(object.properties);
    return {
      objectId: object.objectId,
      payload: payloadBytes(object.payload),
      ...(properties.length > 0 ? { properties } : {}),
    };
  });
}

export { createPublishHost, type PublishHost };
