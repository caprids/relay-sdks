/// <reference lib="esnext.disposable" preserve="true" />
import {
  createMoqtSession,
  type Goaway,
  type MessageParameters,
  type MoqTrackSource,
  type MoqtObject,
  type MoqtProtocolId,
  type MoqtSession,
  type MoqtSubscribeOptions,
  type PublishDone,
  type RequestError,
  SETUP_OPTION,
  type SubscribeOk,
  type SubscriptionHandlers,
} from '@caprid/moq-core';
import {
  assertTimeoutMs,
  type ConnectRelaySubscriberOptions,
  openRelaySession,
  type TransportFraming,
} from './connect-session.js';
import { disposable } from './disposal.js';
import { createNamespaceEvents, type NamespaceEventOptions, type NamespaceEvents } from './namespace-events.js';
import {
  createSubscription,
  type RelaySubscription,
  type SubscriptionConsumer,
  type SubscriptionEvent,
  synchronousCallback,
} from './subscription.js';
import {
  createSubscriptionEvents,
  type SubscriptionEventOptions,
  type SubscriptionEvents,
} from './subscription-events.js';
import {
  createSwitchable,
  type SwitchableHandlers,
  type SwitchableSubscription,
  snapshotSwitchableHandlers,
  type TypedSwitchableHandlers,
} from './switchable.js';
import { type TypedTrack, trackNameOf, valueHandlers } from './typed-track.js';
import { namespaceFields, prefixFields, trackName } from './validation.js';

export type {
  ConnectRelayOptions,
  ConnectRelaySubscriberOptions,
  RelayCredential,
  RelayKeepAliveOptions,
  RelayTransportFactory,
  TransportFallback,
  TransportFraming,
} from './connect-session.js';
export { webTransport } from './connect-session.js';

/** Which track to subscribe to, and how: what {@link RelaySubscriber.subscribe} and `subscribeEvents` take. */
export interface RelayTrackOptions {
  /** Namespace tuple; fields are preserved without splitting or joining on slashes. */
  namespace: readonly string[];
  /** Track name within the namespace. */
  track: string;
  /** Protocol subscription controls, including the location filter and priority. */
  parameters?: MessageParameters;
}

/** {@link RelayTrackOptions} naming a {@link TypedTrack} instead of a track name, so the handlers receive its values. */
export interface RelayTypedTrackOptions<T> extends Omit<RelayTrackOptions, 'track'> {
  /** The typed track, whose name is the track name within the namespace. */
  track: TypedTrack<T>;
}

/**
 * Callbacks for one subscription made through {@link RelaySubscriber.subscribe}. Each is optional
 * and runs synchronously as the protocol layer delivers the event; the SDK adds no queue. The
 * names say what happened between this connection and the relay. The borrowed
 * {@link RelaySubscriber.trackSource} keeps the core's protocol names (`onOk`, `onDone`) instead.
 */
export interface RelaySubscriptionHandlers {
  /**
   * The relay accepted the subscription (SUBSCRIBE_OK) and will forward objects. `info` carries
   * the track alias, the relay's parameters (LARGEST_OBJECT when the track already has content),
   * and the track properties as the relay sends them, which can differ from what the publisher
   * declared.
   */
  onSubscribed?(info: SubscribeOk): void;
  /**
   * The relay answered the request with REQUEST_ERROR: it rejected the subscription, or the request
   * failed before acceptance (request timeout, or the request stream failing). A REQUEST_ERROR can
   * also arrive after acceptance, for example when the relay refuses an `update()`, and it ends the
   * subscription then too (issue #94). Connection shutdown and GOAWAY never arrive here: a pending
   * subscription ends through `subscribed` and `ended`, and an accepted one surfaces them as
   * subgroup resets and connection closure.
   */
  onError?(error: RequestError): void;
  /** One object arrived. Payloads are uninterpreted bytes. Objects can arrive after onPublisherDone. */
  onObject?(object: MoqtObject): void;
  /**
   * One object a `fill()` of this subscription delivered, never also reported as `onObject`. It can repeat an object
   * `onObject` delivered. Each group's objects arrive in order, but groups fetched at the same time can interleave.
   * Fetched objects carry no timestamp on moq-relay 0.17.x, so place them by group ID.
   */
  onFillObject?(object: MoqtObject): void;
  /** A subgroup stream finished cleanly (FIN). */
  onSubgroupEnd?(info: { groupId: number; subgroupId: number; endOfGroup: boolean }): void;
  /**
   * A subgroup stream was reset; objects from it may be missing. Called for every reset the relay
   * forwards. The relay may drop a reset for a subgroup it had not begun forwarding, so an abandoned
   * group can arrive as nothing at all, only a gap in group IDs.
   */
  onSubgroupReset?(info: { groupId: number; error: unknown }): void;
  /**
   * The publisher finished with the track (PUBLISH_DONE). This is a control notification, not the
   * end of the subscription: objects still in transit can arrive after it, and the request stays
   * open until `cancel()` or connection shutdown. The SDK does not resubscribe, and resubscribing
   * cannot bring back a finished track: against moq-relay, a subscribe after the publisher has gone
   * is refused (request error 16 `unroutable`), and one while its namespace stays announced replays
   * the track's cached last group and another done one round trip later. Back off, and do not
   * resubscribe to a track the publisher ended. A done that follows this subscription's own
   * `update()` is different: moq-relay ends the subscription on any update, the track is still live,
   * and resubscribing is how to apply the change. After a publisher crash the done arrives only at
   * the relay's QUIC idle timeout, as status 0 about 11 s later (10.8-13.1 s through relay.mux.global,
   * moq-relay 0.17.9); a clean close arrives as status 2 within about 0.1 s. To follow a publisher
   * that restarts, use the supervised subscriber's `want()`. See spec/relay-interop.md, "Publisher
   * restarts".
   */
  onPublisherDone?(info: PublishDone): void;
  /**
   * The relay acknowledged an `update()` on this subscription (REQUEST_OK). moq-relay never does: it
   * ends the subscription with PUBLISH_DONE on any update (spec/behavior.md, relay interop
   * deviation 4).
   */
  onUpdateOk?(): void;
  /**
   * The publisher changed the subscription's state on its own (PUBLISH_STATE_NOTIFY); `parameters`
   * carries only what changed. Informational.
   */
  onStateNotify?(parameters: MessageParameters): void;
  /**
   * GOAWAY on this request stream: the relay wants this request re-issued, possibly elsewhere. A
   * GOAWAY on the connection itself ends the connection instead; observe `closed` for that.
   */
  onGoaway?(goaway: Goaway): void;
}

/**
 * The handlers of a subscription to a {@link TypedTrack}: every {@link RelaySubscriptionHandlers} callback, plus the
 * track's decoded values.
 */
export interface TypedSubscriptionHandlers<T> extends RelaySubscriptionHandlers {
  /**
   * One object's payload, decoded with the track's codec, after `onObject` saw the object. Status-only objects (an end
   * of group or track) carry no value and are never decoded.
   */
  onValue?: (value: T, object: MoqtObject) => void;
  /**
   * The codec refused an object's payload; the object is skipped and the subscription carries on. Without this
   * callback the refusal goes to `console.error`.
   */
  onDecodeError?: (error: unknown, object: MoqtObject) => void;
}

/**
 * A connection that can only subscribe. Create one with {@link connectRelaySubscriber}. Publishing
 * uses a separate connection and token; see `connectRelayPublisher`.
 */
export interface RelaySubscriber {
  /**
   * Ask the relay for a track's objects, in any payload format, without discovering or loading a
   * catalog. Returns at once with a cancellable handle whose `subscribed` settles when the relay
   * answers and whose `ended` settles once the subscription can no longer deliver;
   * `handlers.onSubscribed` and `handlers.onError` report the same answer as callbacks.
   */
  subscribe(
    options: RelayTrackOptions,
    handlers?: RelaySubscriptionHandlers & { onValue?: never; onDecodeError?: never },
  ): RelaySubscription;
  /** With a typed track (see `defineTrack`), the handlers also receive its decoded values: `onValue` and `onDecodeError`. */
  subscribe<T>(options: RelayTypedTrackOptions<T>, handlers?: TypedSubscriptionHandlers<T>): RelaySubscription;
  /**
   * Subscribe to a track through a handle that can move to another track in the same namespace
   * make-before-break: `switchTo` opens the new subscription while this one keeps delivering, and
   * cuts over once the new one's object passes `until`. Use it to change layers (simulcast, ABR), or
   * to change a subscription's filter or priority, which `update()` cannot do against moq-relay.
   * Handlers see only the active subscription, with its track name.
   */
  subscribeSwitchable(
    options: RelayTrackOptions,
    handlers?: SwitchableHandlers & { onValue?: never; onDecodeError?: never },
  ): SwitchableSubscription;
  /** With a typed track (see `defineTrack`), the handlers also receive its decoded values. `switchTo` keeps the codec, so switch between tracks of one codec. */
  subscribeSwitchable<T>(
    options: RelayTypedTrackOptions<T>,
    handlers?: TypedSwitchableHandlers<T>,
  ): SwitchableSubscription;
  /** Bounded async events. Owns its subscription; break/return cancels it. */
  subscribeEvents<T>(
    options: RelayTrackOptions | RelayTypedTrackOptions<T>,
    buffer?: SubscriptionEventOptions,
  ): SubscriptionEvents;
  /**
   * Discover which namespaces under a prefix are announced, as bounded async events with the same
   * ownership rules as `subscribeEvents`: the iterator owns one SUBSCRIBE_NAMESPACE request, and
   * break/return, `close()` or the signal cancels it. It first yields `announced` for each namespace
   * already announced, then `loaded` once, then one event per announce and withdrawal. A relay that
   * negotiated MoQ Active Count marks where its snapshot ends; against one that did not, `loaded` is
   * the SDK's estimate (see `SNAPSHOT_QUIET_MS` and `SNAPSHOT_LIMIT_MS`), so an announce that lands
   * meanwhile can come before it. Only changes after `loaded` take `capacity`: the snapshot, `loaded`
   * and a clean end's withdrawals can arrive in one read, faster than any reader, so they take none. A relay rejection ends it with `SubscriptionRequestError`, the
   * connection ending with `SubscriptionConnectionClosedError`, a full queue with
   * `SubscriptionOverflowError`; a relay that finishes the request ends it cleanly. See
   * spec/behavior.md, "Discovery", for the timing.
   */
  namespaceEvents(options: NamespaceEventOptions): NamespaceEvents;
  /**
   * This connection seen through the generic `MoqTrackSource` contract, for integrations such as
   * players: `subscribe`, `fetch`, and `trackStatus` in protocol terms, plus `closed`. It lists no
   * tracks and cannot close the connection; the application that opened the connection owns
   * shutdown.
   */
  readonly trackSource: MoqTrackSource;
  /** Resolves once for local shutdown, peer closure, or failure. It never rejects. */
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
   * Whether the relay's SETUP declared subscriber max age (the MoQ Timestamp extension's MAX_AGE option, `0x915C4`), so
   * a `parameters.maxAge` on `subscribe`, `subscribeSwitchable`, `subscribeEvents`, `update()` or `trackSource.subscribe`
   * reaches it. While false the SDK leaves `maxAge` off every request, as the extension requires. moq-dev main declares
   * it; moq-relay 0.17.x does not. Fixed for the connection's life.
   */
  readonly maxAgeSupported: boolean;
  /** Close this connection and all requests on it. Idempotent. */
  close(): void;
  /**
   * Calls `close()` when a `using` or `await using` block exits, including when the block throws. Installed only
   * where the runtime defines `Symbol.dispose`.
   */
  [Symbol.dispose](): void;
}

/**
 * The setup options a connection that subscribes adds to the endpoint's. A connection that also publishes sends only
 * SOLICIT: ACTIVE_COUNT would oblige its publishing side to count the NAMESPACE entries it answers the relay's
 * solicitations with, which the publish session does not do.
 */
export const SUBSCRIBER_SETUP_OPTIONS = [
  // Namespaces arrive only on a namespaceEvents request, never pushed unasked (spec/behavior.md, "Discovery").
  { type: SETUP_OPTION.SOLICIT, value: 1 },
  { type: SETUP_OPTION.ACTIVE_COUNT, value: 1 },
] as const;

/** The setup options of a connection that publishes and subscribes: see {@link SUBSCRIBER_SETUP_OPTIONS}. */
export const SESSION_SETUP_OPTIONS = [{ type: SETUP_OPTION.SOLICIT, value: 1 }] as const;

/** Open a Relay connection for subscribing to tracks. The caller owns connection shutdown. */
export async function connectRelaySubscriber(options: ConnectRelaySubscriberOptions): Promise<RelaySubscriber> {
  // The request deadline is subscriber-only, so the subscriber checks it; the shared opener checks
  // the rest before anything connects.
  assertTimeoutMs('requestTimeoutMs', options.requestTimeoutMs ?? 10_000);
  const lifetime = await openRelaySession(options, (transport, callbacks, setupOptions) =>
    createMoqtSession(transport, {
      implementationName: '@caprid/relay',
      setupOptions: [...setupOptions, ...SUBSCRIBER_SETUP_OPTIONS],
      requestTimeoutMs: options.requestTimeoutMs,
      callbacks,
    }),
  );
  return relaySubscriberOf({ ...lifetime, session: lifetime.session });
}

/** What {@link relaySubscriberOf} needs from an open connection. */
export interface SubscribingConnection {
  session: MoqtSession;
  closed: Promise<{ error?: unknown }>;
  observeClosed(observer: (error?: unknown) => void): () => void;
  assertOpen(): void;
  close(): void;
  protocol: MoqtProtocolId;
  expiresAt: Date | undefined;
  framing: TransportFraming;
}

/** The {@link RelaySubscriber} surface of a connection whose subscribe driver is `connection.session`. */
export function relaySubscriberOf(connection: SubscribingConnection): RelaySubscriber {
  const { session: connected, closed, observeClosed, assertOpen, close, protocol, expiresAt, framing } = connection;

  /** Prefixes with a namespace request open on this connection (namespace-events.ts, `claimPrefix`). */
  const prefixes = new Set<readonly string[]>();

  const trackSource: MoqTrackSource = Object.freeze({
    closed,
    subscribe: (options: MoqtSubscribeOptions, handlers: SubscriptionHandlers) => {
      // Arguments before connection state, as on the product entry points.
      const trackNamespace = namespaceFields(options.trackNamespace);
      const name = trackName(options.trackName);
      assertOpen();
      return connected.subscribe({ ...options, trackNamespace, trackName: name }, handlers);
    },
    fetch: (...args: Parameters<MoqtSession['fetch']>) => {
      assertOpen();
      return connected.fetch(...args);
    },
    trackStatus: (...args: Parameters<MoqtSession['trackStatus']>) => {
      assertOpen();
      return connected.trackStatus(...args);
    },
  });

  /**
   * Admit the arguments of one public call: checked and copied first, then the connection state.
   * Both entry points do this synchronously, before anything (an iterator, a subscription) exists.
   */
  const admit = <T>({
    namespace,
    track,
    parameters,
  }: RelayTrackOptions | RelayTypedTrackOptions<T>): MoqtSubscribeOptions => {
    const trackNamespace = namespaceFields(namespace);
    const name = trackNameOf(track);
    assertOpen();
    return { trackNamespace, trackName: name, parameters };
  };

  /** One product subscription per public call; both entry points bind the core the same way. */
  const subscription = (admitted: MoqtSubscribeOptions, consumers: SubscriptionConsumer[]) =>
    createSubscription(
      {
        subscribe: (handlers) => connected.subscribe(admitted, handlers),
        fetch: (parameters, handlers) => {
          assertOpen();
          return connected.fetch(
            { trackNamespace: admitted.trackNamespace, trackName: admitted.trackName, parameters },
            handlers,
          );
        },
        protocol,
        observeClosed,
      },
      consumers,
    );

  return disposable<RelaySubscriber>({
    closed,
    expiresAt: expiresAt === undefined ? undefined : new Date(expiresAt.getTime()),
    framing,
    // The relay's SETUP arrived before the connection was returned, so this never changes.
    maxAgeSupported: connected.maxAgeSupported,
    trackSource,
    subscribe: (
      options: RelayTrackOptions | RelayTypedTrackOptions<unknown>,
      handlers?: TypedSubscriptionHandlers<unknown>,
    ) => {
      // Every argument (the handlers' shape included) before connection state.
      const given = valueHandlers(trackOption(options), handlers);
      const consumers = given ? [handlersConsumer(given)] : [];
      return subscription(admit(options), consumers);
    },
    subscribeSwitchable: (
      options: RelayTrackOptions | RelayTypedTrackOptions<unknown>,
      handlers?: TypedSwitchableHandlers<unknown>,
    ) => {
      // Every argument (the handlers' shape included) before connection state.
      const snapshot = snapshotSwitchableHandlers(valueHandlers(trackOption(options), handlers));
      const { trackNamespace, trackName: track, parameters } = admit(options);
      return createSwitchable(
        {
          subscribe: (name, params, consumer) =>
            subscription(
              admit({
                namespace: trackNamespace,
                track: name,
                ...(params === undefined ? {} : { parameters: params }),
              }),
              [consumer],
            ),
        },
        track,
        parameters,
        snapshot,
      );
    },
    subscribeEvents: (options, buffer) => {
      // Admit before building the iterator: an already-aborted signal never runs its callback.
      const admitted = admit(options);
      return createSubscriptionEvents((consumer) => subscription(admitted, [consumer]), buffer);
    },
    namespaceEvents: (options) => {
      // Options are read once and checked before connection state, as on the other entry points.
      if (typeof options !== 'object' || options === null)
        throw new TypeError('namespaceEvents takes an options object');
      const { prefix: given, capacity, signal } = options;
      const prefix = prefixFields(given);
      assertOpen();
      return createNamespaceEvents(
        { subscribeNamespace: (...args) => connected.subscribeNamespace(...args), observeClosed, prefixes },
        prefix,
        { ...(capacity === undefined ? {} : { capacity }), ...(signal === undefined ? {} : { signal }) },
      );
    },
    close,
  });
}

/** Which product handler each product event reaches. */
const EVENT_HANDLERS = {
  subscribed: 'onSubscribed',
  object: 'onObject',
  publisherDone: 'onPublisherDone',
  subgroupEnd: 'onSubgroupEnd',
  subgroupReset: 'onSubgroupReset',
  stateNotify: 'onStateNotify',
  goaway: 'onGoaway',
  updateOk: 'onUpdateOk',
  fillObject: 'onFillObject',
} as const satisfies Record<SubscriptionEvent['type'], keyof RelaySubscriptionHandlers>;

/**
 * The callback form as one consumer: snapshot the product callbacks at subscribe time, hold them to
 * the synchronous callback policy, and dispatch each product event to the handler of the same
 * meaning. A REQUEST_ERROR ending reaches `onError`; other endings reach nothing until issue #68.
 */
function handlersConsumer(handlers: RelaySubscriptionHandlers): SubscriptionConsumer {
  const snapshot = new Map<keyof RelaySubscriptionHandlers, (...args: unknown[]) => void>();
  for (const name of [...Object.values(EVENT_HANDLERS), 'onError'] as const) {
    const callback = handlers[name];
    if (callback) snapshot.set(name, synchronousCallback(name, callback, handlers));
  }
  return {
    event(event) {
      const callback = snapshot.get(EVENT_HANDLERS[event.type]);
      if (!callback) return;
      if (event.type === 'updateOk') callback();
      else callback(event.value);
    },
    ended(end) {
      if (end.cause === 'request-error') snapshot.get('onError')?.(end.error);
    },
  };
}

/** The `track` option of an options object, read without throwing so the options check stays where it was. */
export function trackOption(options: unknown): unknown {
  return typeof options === 'object' && options !== null ? (options as { track?: unknown }).track : undefined;
}
