/// <reference lib="esnext.disposable" preserve="true" />
/**
 * The supervised subscriber: one subscriber connection at a time, replaced with backoff whenever it ends, and one
 * supervisor per wanted track that keeps a subscription to it open across connections, publisher restarts and
 * generations. Each want retries the announce race, resubscribes at once after a publisher's done on a fixed namespace
 * that had made progress, backs off after any other done or a rejection (cut short when its namespace is announced
 * again), resubscribes a subscription that went stale, and follows a supervised publisher's
 * newest generation through namespace discovery. Objects are never fetched to fill a gap on their own: a replacement
 * subscription starts live, and `onRestarted` tells the application to drop state that assumed continuity; the
 * application asks for a gap with `fill(key, range)`. A catch-up (`catchUp(key)`) opens its replacement before it
 * cancels the late subscription, so the relay keeps its own subscription upstream throughout. A move to a newer
 * generation, or to another track or parameters
 * on a re-want, is made before the break instead, as `switchTo` makes one (issue #282): the replacement opens while the
 * current subscription keeps delivering, and `onSwitched` marks the cutover. Before the connection's credential
 * expires, the supervisor rotates to a new connection the same way (issue #261): every want's subscription moves to it
 * make-before-break, and a want that keeps its target sees no break and no repeat. See spec/behavior.md, "Supervised
 * connections".
 */
import {
  type MessageParameters,
  type MoqtObject,
  PUBLISH_DONE_STATUS,
  type PublishDone,
  type SubscribeOk,
} from '@caprid/moq-core';
import type { Diagnostics } from './client-diagnostics.js';
import { type ConnectRelaySubscriberOptions, connectRelaySubscriber, type RelaySubscriber } from './connect.js';
import { assertTimeoutMs, type RelaySessionHooks, type TransportFraming } from './connect-session.js';
import { diagnosticsOption, wantDiagnostics } from './diagnostics-report.js';
import { DISCOVERY_LINGER_MS, type DiscoveryIndex, discoveryEnding, refusedForGood } from './discovery.js';
import { disposable } from './disposal.js';
import { RelayError } from './errors.js';
import { type FillOptions, type FillRange, fillRequest, type RelayFill } from './fill.js';
import {
  openPublishingRoots,
  type PublishingRoots,
  type PublishingRootsHandlers,
  type PublishingRootsOptions,
} from './publishing-roots.js';
import type { ProductSubscription, RelaySubscription, SubscriptionEnd } from './subscription.js';
import { SubscriptionRequestError, synchronousCallback } from './subscription.js';
import {
  backoffDelay,
  backoffOptions,
  goawayHostOption,
  isFreshNamespaceRejection,
  isPermanentRequestError,
  RECONNECT_BACKOFF,
  RESUBSCRIBE_BACKOFF,
  rotateBeforeOption,
  type SupervisedStatus,
  type SupervisionBackoff,
  sleep,
  whenAborted,
} from './supervision.js';
import { createSupervisor, type Supervisor } from './supervisor.js';
import {
  assertDrainMs,
  type HeldEvent,
  heldAfter,
  holdEvent,
  type SwitchOptions,
  untilPredicate,
} from './switchable.js';
import { type TypedTrack, trackNameOf, valueHandlers } from './typed-track.js';
import { namespaceFields, prefixFields } from './validation.js';

/** Options for `connectSupervisedSubscriber`: the subscriber connection options and the reconnection policy. */
export interface ConnectSupervisedSubscriberOptions extends ConnectRelaySubscriberOptions {
  /** Backoff between connection attempts. Default from 500 ms, doubling up to 10 s, with jitter. */
  reconnect?: SupervisionBackoff;
  /**
   * How long before the connection's credential expires (`RelaySubscriber.expiresAt`) a replacement connection is
   * opened, make-before-break. Default 60 seconds; never earlier than halfway through the time left.
   */
  rotateBeforeMs?: number;
  /**
   * Whether a GOAWAY's New Session URI may move the connection to another host. A supervisor rotates when the relay
   * sends GOAWAY, and dials the URI the relay names if it has the live connection's host; with this set, whatever its
   * host. An empty URI dials the same endpoint again. Default false.
   */
  allowGoawayHostChange?: boolean;
  /**
   * Called on every status change; `error` is what ended the previous connection or failed the last attempt. A throw
   * stops the supervisor with that error: a pending `connectSupervisedSubscriber` rejects with it and `closed` resolves
   * with it. A throw reporting `closed` is rethrown from the `close()` that caused it; `closed` resolves either way.
   */
  onStatus?(status: SupervisedStatus, error?: unknown): void;
  /**
   * A recorder, or a scope of one, from `@caprid/relay/diagnostics` (spec/behavior.md, "Client diagnostics"): the
   * supervisor reports under its scope `subscriber` a `link` event on each status change, a `want` event at each turn
   * of a want's life, and the `link` and `wants` sections. Give two subscribers their own scopes.
   */
  diagnostics?: Diagnostics;
}

/** What a want asks for. */
export interface WantOptions {
  /**
   * The track's namespace. With `generations`, a supervised publisher's root instead: the want follows the newest
   * generation announced under it.
   */
  namespace: readonly string[];
  /** Track name within the namespace. */
  track: string;
  /** Message parameters sent on every SUBSCRIBE, such as a location filter or a delivery timeout. */
  parameters?: MessageParameters;
  /**
   * Follow a supervised publisher: discover the namespaces one field below `namespace` and keep the subscription on
   * the newest generation announced there, moving when a newer one is announced or the current one is withdrawn.
   * After TRACK_ENDED the want waits for a strictly newer generation, without a retry timer, even across reconnects.
   * The subscriber's token must allow discovering the root.
   */
  generations?: boolean;
  /**
   * Resubscribe when no object arrived for this long, from acceptance or the last object. Only for tracks that are
   * never silent while live: a muted microphone or a camera that is off is silent on purpose. After a publisher
   * crash moq-relay can keep an accepted subscription on the dead publisher's cached object for about 11 s.
   */
  staleAfterMs?: number;
  /** Backoff between resubscriptions. Default from 250 ms, doubling up to 8 s, with jitter. */
  retry?: SupervisionBackoff;
  /**
   * When a move cuts over to its replacement subscription, as on `switchTo`: `'first-object'` (the default) or a
   * synchronous predicate on the replacement's objects. A move is a newer generation, or a re-want with another track
   * or parameters; the current subscription keeps delivering until then. Compare the object's own timeline with what
   * was delivered, never group IDs: each generation and track numbers its own groups.
   */
  until?: SwitchOptions['until'];
  /**
   * How long the old subscription keeps delivering its in-flight groups after a cutover, in milliseconds, as on
   * `switchTo`: 0 (the default) to 2147483647.
   */
  drainMs?: number;
}

/** {@link WantOptions} naming a {@link TypedTrack} instead of a track name, so the handlers receive its values. */
export interface TypedWantOptions<T> extends Omit<WantOptions, 'track'> {
  /** The typed track, whose name is the track name within the namespace. */
  track: TypedTrack<T>;
}

/** Why a want replaced its subscription. */
export type RestartReason =
  /** The relay sent PUBLISH_DONE: the publisher ended the track or went away. */
  | 'publisher-done'
  /** No object arrived for `staleAfterMs`. */
  | 'stale'
  /** A newer generation was announced, or the current one was withdrawn. */
  | 'generation'
  /** The subscriber connection ended and was replaced. */
  | 'connection'
  /** The relay ended the subscription with REQUEST_ERROR after accepting it. */
  | 'terminated'
  /** The application asked for it with `catchUp(key)`: the subscription was delivering too late to use. */
  | 'catch-up';

/** Where a want's subscription was made: the namespace (the generation's, when following one) and the track. */
export interface WantTarget {
  /** The namespace the subscription was made on: the generation's, when following one. */
  namespace: string[];
  /** The track name. */
  track: string;
}

/** What `onSwitched` receives at a want's cutover. */
export interface WantSwitchedInfo {
  /** The subscription the want delivered from before the cutover. */
  from: WantTarget;
  /** The subscription it delivers from now. */
  to: WantTarget;
  /** The new subscription's acceptance info. */
  subscribed: SubscribeOk;
}

/** The callbacks a want delivers to. Like `RelaySubscriptionHandlers`, they must be synchronous. */
export interface WantHandlers {
  /**
   * A subscription was accepted; `namespace` is the one it was made on, the generation's when following one, and
   * `track` its track. A move's replacement reports its acceptance in `onSwitched` instead.
   */
  onSubscribed?(info: SubscribeOk, context: WantTarget): void;
  /** One object, from whichever subscription is current. */
  onObject?(object: MoqtObject): void;
  /**
   * One object a `fill(key, range)` delivered, never also reported as `onObject`. It can repeat an object `onObject`
   * delivered. Each group's objects arrive in order, but groups fetched at the same time can interleave.
   */
  onFillObject?(object: MoqtObject): void;
  /** A subgroup stream ended cleanly. */
  onSubgroupEnd?(info: { groupId: number; subgroupId: number; endOfGroup: boolean }): void;
  /** A subgroup stream was reset. */
  onSubgroupReset?(info: { groupId: number; error: unknown }): void;
  /**
   * The relay sent PUBLISH_DONE on the current subscription. With `generations: true`, TRACK_ENDED waits for a
   * newer generation of this track. Trailing streams may still deliver objects for up to one second before
   * `onRestarted`. Other statuses retry after backoff or when a new generation appears.
   *
   * On a fixed namespace the want retries immediately after progress to pick up a replacement publisher, otherwise
   * after backoff or a fresh announcement. The relay may replay the cached last group and end-of-track. To identify
   * repeats, compare group and object IDs within the same publication. A new publisher can reuse those IDs.
   */
  onPublisherDone?(info: PublishDone): void;
  /**
   * An accepted subscription ended and the want will replace it: drop decoder state that assumed continuity. Called
   * before any object of the replacement; the gap is never filled.
   */
  onRestarted?(info: { reason: RestartReason; namespace: string[] }): void;
  /**
   * A move's cutover: the want now delivers from `to`, and `from` was cancelled or drains its in-flight groups. Runs
   * before the replacement's first object, the one that passed `until`. Decoders drop state that assumed continuity
   * here; no `onRestarted` or `onSubscribed` runs for a move.
   */
  onSwitched?(info: WantSwitchedInfo): void;
  /**
   * A failure the want does not retry, after which it stops and is removed: a REQUEST_ERROR no wait fixes
   * (credentials, an unsupported or malformed request), or discovery refusing the root.
   */
  onError?(error: unknown): void;
}

/** The handlers of a want of a {@link TypedTrack}: every {@link WantHandlers} callback, plus the decoded values. */
export interface TypedWantHandlers<T> extends WantHandlers {
  /**
   * One object's payload decoded with the track's codec, after `onObject`, from whichever subscription is current.
   * Status-only objects are never decoded. Fill objects are not decoded: read them with the track's `read()`.
   */
  onValue?: (value: T, object: MoqtObject) => void;
  /** The codec refused an object's payload; it is skipped. Without this callback the refusal goes to `console.error`. */
  onDecodeError?: (error: unknown, object: MoqtObject) => void;
}

/**
 * A subscriber that reconnects and keeps wanted tracks subscribed. Create one with
 * {@link connectSupervisedSubscriber}.
 */
export interface SupervisedSubscriber {
  /**
   * Keep a subscription to a track open until `unwant(key)`. Wanting a key again with the same namespace and
   * `generations` updates the want in place: the handlers, `retry`, `staleAfterMs`, `until` and `drainMs` are swapped,
   * and another track or parameters moves the subscription make-before-break. Another namespace or `generations`
   * replaces the want. Arguments are checked at once.
   */
  want(key: string, options: WantOptions, handlers?: WantHandlers & { onValue?: never; onDecodeError?: never }): void;
  /** With a typed track (see `defineTrack`), the handlers also receive its decoded values: `onValue` and `onDecodeError`. */
  want<T>(key: string, options: TypedWantOptions<T>, handlers?: TypedWantHandlers<T>): void;
  /** Cancel a want's subscription and forget it. Unknown keys are ignored. */
  unwant(key: string): void;
  /**
   * Replace a want's accepted subscription because it delivers too late to use, make-before-break: subscribe again with
   * the same options while the late subscription keeps delivering, so a want without a location filter starts at the
   * newest group, then cancel the late one at the replacement's first new object, which makes the relay drop what it
   * still held queued for it. Objects the late subscription already delivered are not delivered again (draft-22
   * §3.1), and the cutover waits past them. A replacement is cancelled instead, with no restart, once the late
   * subscription delivers from a later group than the replacement's first repeat: the late one caught up by itself.
   * `onRestarted` reports `'catch-up'` at that cutover, then `onSubscribed` the replacement's acceptance, before its
   * first object. Cancelling first instead left the relay with no subscriber, so it dropped its own subscription
   * upstream and the publisher reset the group in flight (voice benchmark finding A-17). A frame reader's `onCatchUp` is
   * the usual caller. The replacement opens without delay when the late subscription had moved past its first group,
   * and otherwise after the want's `retry` backoff, so a link too slow for the track cannot make it spin. A replacement
   * the relay refuses is dropped, and the late subscription carries on. Ignored for an unknown key, while no subscription
   * is accepted, and while a catch-up or a move is already under way.
   */
  catchUp(key: string): void;
  /**
   * Ask the relay again for groups the want's current subscription missed, as `RelaySubscription.fill` does: the objects
   * arrive as `onFillObject`, and the returned handle's `ended` says how the fill ended. For completeness (a
   * transcriber, a recording), not the live player: fetched objects arrive late. The fill
   * belongs to the subscription it was made on and ends with it: after `onRestarted` or `onSwitched`, fill again on
   * the new one. Returns `undefined` for an unknown key and while no subscription is accepted. Throws at once for
   * invalid arguments.
   */
  fill(key: string, range: FillRange, options?: FillOptions): RelayFill | undefined;
  /**
   * Which transport the live connection runs on, as its `RelaySubscriber.framing` says, or `undefined` while no
   * connection serves: before the first one, while reconnecting, and from `close()` on. It already holds the new
   * connection's value when `onStatus('live')` is called, and it is `undefined` again before `onStatus` reports
   * `reconnecting`. A rotation keeps the status `live` and changes this in the turn the replacement takes over, with
   * no callback, since a supervised subscriber has no generation: read it when it matters, not once per `live`.
   */
  readonly framing: TransportFraming | undefined;
  /** Where the supervisor stands; see {@link SupervisedStatus}. */
  readonly status: SupervisedStatus;
  /** Resolves once the supervisor stops: `close()`, the signal, or a failure it does not retry. Never rejects. */
  readonly closed: Promise<{
    /** The failure that stopped the supervisor, or the signal's reason; absent after `close()`. */
    error?: unknown;
  }>;
  /**
   * Replace the connection make-before-break, as happens on its own `rotateBeforeMs` before the credential expires: a
   * new connection opens, with a fresh token, and every want moves its subscription to it as a move would, keeping the
   * old one delivering until the cutover. A want whose target is unchanged cuts over on the replacement's first object,
   * with no callback, and an object the old one delivered is not delivered again: nothing is lost or repeated. The old
   * connection closes once every want has moved, after 10 seconds at most. A no-op while no connection is up.
   */
  rotate(): void;
  /**
   * Follow the roots that are publishing now under a prefix, across reconnects and rotations, with no roster server.
   * Publishing means announced, not necessarily sending objects. A root is the namespace one field below the prefix,
   * publishing while it or a namespace one field below it is announced, and removed once its last namespace has been
   * withdrawn for 100 ms (soon after a clean close, at the relay's idle timeout after a crash). The layout is a
   * contract: a namespace one field below a root, two below the prefix, is read as that root's generation, so a
   * supervised publisher's generations count as one root, and anything deeper is ignored.
   * Shares the connection's discovery with every want and view under the same prefix tree. Arguments are checked at
   * once; handlers run from the next turn on. Throws a `RelayError` with code `CLOSED` when the subscriber is already
   * closed.
   */
  publishingRoots(options: PublishingRootsOptions, handlers?: PublishingRootsHandlers): PublishingRoots;
  /** Stop reconnecting, cancel every want, close every publishing-roots view and close the connection. Idempotent. */
  close(): void;
  /**
   * Calls `close()` when a `using` or `await using` block exits, including when the block throws. Installed only
   * where the runtime defines `Symbol.dispose`.
   */
  [Symbol.dispose](): void;
}

/**
 * Open a subscriber that reconnects and keeps every wanted track subscribed across connections, publisher restarts
 * and generations. Resolves once the first connection is up; see spec/behavior.md, "Supervised connections". The
 * primitives (`connectRelaySubscriber`) never reconnect or resubscribe.
 */
export function connectSupervisedSubscriber(
  options: ConnectSupervisedSubscriberOptions,
): Promise<SupervisedSubscriber> {
  return superviseRelaySubscriber(connectRelaySubscriber, options);
}

/** How a supervisor opens one subscriber connection. */
export type ConnectSubscriber = (
  options: ConnectRelaySubscriberOptions & RelaySessionHooks,
) => Promise<RelaySubscriber>;

export interface Connection {
  subscriber: RelaySubscriber;
  /** Aborts when this connection ends. */
  signal: AbortSignal;
  /** Aborts when a rotation replaced this connection: its wants move to the new one. */
  retiring: AbortSignal;
  discovery: DiscoveryIndex;
  /** One watch per fixed namespace a want waits on to be announced again, shared by every want on it. */
  wakes: Map<string, NamespaceWake & { users: number; linger?: ReturnType<typeof setTimeout> | undefined }>;
  /**
   * Wants with a subscription and publishing-roots views with a discovery still on this connection; a rotation closes
   * it once none are left.
   */
  holds: number;
  /** Called whenever `holds` drops to zero. */
  onIdle?: (() => void) | undefined;
  /** When it is due to rotate, on the `performance.now()` clock; `undefined` for an unknown expiry. */
  rotateAt: number | undefined;
}

/** Count a use of `connection` until the returned release runs. */
function hold(connection: Connection): () => void {
  connection.holds += 1;
  let released = false;
  return () => {
    if (released) return;
    released = true;
    connection.holds -= 1;
    if (connection.holds === 0) connection.onIdle?.();
  };
}

/** One want as the supervisor holds it. */
interface Want {
  options: {
    namespace: string[];
    track: string;
    parameters: MessageParameters | undefined;
    generations: boolean;
    staleAfterMs: number | undefined;
  };
  /** The namespace and `generations`: wanting the key again with others replaces the want. */
  source: string;
  /** The track and parameters a subscription is made with, compared to tell a move from no change. */
  target: string;
  handlers: WantHandlers;
  retry: Required<SupervisionBackoff>;
  until: (object: MoqtObject) => boolean;
  drainMs: number;
  /** The target when the latest attempt settled: a later re-want supersedes that attempt's outcome. */
  settledTarget?: string | undefined;
  /** Told when a re-want changes the want in place, by whichever attempt or backoff is running. */
  changes: Set<() => void>;
  controller: AbortController;
  /** The namespace the latest subscription was made on: the generation's when following one. */
  namespace?: string[];
  /** The generation the latest subscription was made on, when following one. */
  generation?: string | undefined;
  /** Last finished generation per track, kept across re-wants and subscriber reconnects. */
  endedTracks: Map<string, string>;
  /** The connection the latest subscription was made on: a rotation moves it to the new one. */
  connection?: Connection | undefined;
  /** A discovery failure no wait fixes, seen while backing off, for the loop to surface. */
  deferred?: { error: unknown };
  /** Starts a make-before-break catch-up; set while an attempt runs. */
  catchUp?: (() => void) | undefined;
  /** The PUBLISH_DONE status that ended the running attempt's subscription, if one did. */
  doneStatus?: number | undefined;
  /** For diagnostics: the latest move's time from its replacement's SUBSCRIBE to the object that cut over, in ms. */
  switchMs?: number | undefined;
  /**
   * A fixed namespace's watch the want holds from its first wait until a subscription is accepted, so an announcement
   * between two attempts is heard (spec/behavior.md, "Supervised connections").
   */
  wake?: { connection: Connection; watch: NamespaceWake; release(): void } | undefined;
  /** The watch's count of changes when the latest attempt started: only an announcement after it wakes a wait. */
  wakeMark?: { watch: NamespaceWake; seen: number } | undefined;
  /** Fills on the current subscription; set while an attempt runs. */
  fill?: ((range: FillRange, options: FillOptions | undefined) => RelayFill | undefined) | undefined;
}

/**
 * Open a supervised subscriber with `connect`. Resolves once the first connection is up. A first attempt that fails
 * on its arguments or the relay refusing the credentials rejects with that failure; any other failure is retried with
 * backoff, bounded only by `signal`, whose abort rejects with its reason.
 */
export async function superviseRelaySubscriber(
  connect: ConnectSubscriber,
  options: ConnectSupervisedSubscriberOptions,
): Promise<SupervisedSubscriber> {
  if (typeof options !== 'object' || options === null) {
    throw new TypeError('connectSupervisedSubscriber takes an options object');
  }
  const {
    reconnect,
    rotateBeforeMs: rotateBefore,
    allowGoawayHostChange,
    onStatus,
    signal,
    diagnostics,
    ...connection
  } = options;
  const backoff = backoffOptions('reconnect', reconnect, RECONNECT_BACKOFF);
  const reporting = diagnosticsOption(diagnostics)?.scope('subscriber');
  const rotateBeforeMs = rotateBeforeOption(rotateBefore);
  goawayHostOption(allowGoawayHostChange);
  signal?.throwIfAborted();

  const supervisor = createSupervisor<ConnectRelaySubscriberOptions>(
    async (attempt) => {
      const subscriber = await connect(attempt);
      return {
        subscriber,
        closed: subscriber.closed,
        get expiresAt() {
          return subscriber.expiresAt;
        },
        framing: subscriber.framing,
        close: () => subscriber.close(),
      };
    },
    {
      what: 'Supervised subscriber',
      connection,
      signal,
      backoff,
      rotateBeforeMs,
      allowGoawayHostChange,
      onStatus,
      diagnostics: reporting,
    },
  );
  const wants = createWantSurface(supervisor, reporting);
  await supervisor.start();

  return disposable<SupervisedSubscriber>({
    get status() {
      return supervisor.status;
    },
    get framing() {
      return supervisor.framing;
    },
    closed: supervisor.closed,
    ...wants,
    rotate() {
      supervisor.rotate();
    },
    close() {
      void supervisor.stop({});
    },
  });
}

/** The wants, their catch-ups and fills, and the publishing-roots views a supervisor's connections carry. */
export type WantSurface = Pick<SupervisedSubscriber, 'want' | 'unwant' | 'catchUp' | 'fill' | 'publishingRoots'>;

/**
 * Keep wants and publishing-roots views on `supervisor`'s connections: each moves with a rotation and comes back on
 * the next connection. Everything is cancelled when the supervisor stops. Given `reporting`, a diagnostics scope, each
 * want's life is reported into it (`want` events and the `wants` section).
 */
export function createWantSurface(
  supervisor: Pick<Supervisor, 'liveConnection' | 'current' | 'stopped' | 'closedError' | 'onStop' | 'ownsNamespace'>,
  reporting?: Diagnostics,
): WantSurface {
  const wants = new Map<string, Want>();
  const views = new Set<PublishingRoots>();
  const wantReport = reporting && wantDiagnostics(reporting);
  const liveConnection = (scope: AbortSignal) => supervisor.liveConnection(scope);
  supervisor.onStop(() => {
    for (const want of wants.values()) want.controller.abort();
    wants.clear();
    wantReport?.forgetAll();
    for (const view of [...views]) view.close();
  });

  const forget = (key: string, want: Want) => {
    want.controller.abort();
    if (wants.get(key) !== want) return;
    wants.delete(key);
    wantReport?.forget(key);
  };
  const guard = <H extends object>(handlers: H, what: string): H => {
    if (typeof handlers !== 'object' || handlers === null) throw new TypeError(`${what} handlers must be an object`);
    const guarded: Record<string, (...args: unknown[]) => void> = {};
    for (const [name, callback] of Object.entries(handlers)) {
      if (callback === undefined) continue;
      if (typeof callback !== 'function') throw new TypeError(`${name} must be a function`);
      guarded[name] = synchronousCallback(name, callback, handlers);
    }
    return guarded as H;
  };

  return {
    want(key: string, wantOptions: WantOptions | TypedWantOptions<unknown>, handlers: TypedWantHandlers<unknown> = {}) {
      if (typeof key !== 'string') throw new TypeError('want key must be a string');
      if (typeof wantOptions !== 'object' || wantOptions === null) {
        throw new TypeError('want takes an options object');
      }
      const safeHandlers = guard(valueHandlers(wantOptions.track, handlers) ?? handlers, 'want');
      const { parameters, generations = false, staleAfterMs, retry, until, drainMs = 0 } = wantOptions;
      const namespace = namespaceFields(wantOptions.namespace);
      if (generations) namespaceFields([...namespace, 'x']);
      const track = trackNameOf(wantOptions.track);
      if (staleAfterMs !== undefined) assertTimeoutMs('staleAfterMs', staleAfterMs);
      const retryBackoff = backoffOptions('retry', retry, RESUBSCRIBE_BACKOFF);
      const predicate = untilPredicate(until);
      assertDrainMs(drainMs);
      if (supervisor.stopped) throw supervisor.closedError();

      const source = JSON.stringify([namespace, generations]);
      const target = targetKey([], track, parameters);
      const existing = wants.get(key);
      if (existing && existing.source === source) {
        existing.handlers = wantReport
          ? wantReport.observe(key, track, safeHandlers, () => existing.switchMs)
          : safeHandlers;
        existing.retry = retryBackoff;
        existing.until = predicate;
        existing.drainMs = drainMs;
        const moved = existing.target !== target;
        if (!moved && existing.options.staleAfterMs === staleAfterMs) return;
        existing.options = { ...existing.options, track, parameters, staleAfterMs };
        existing.target = target;
        for (const changed of [...existing.changes]) changed();
        return;
      }
      if (existing) forget(key, existing);
      const want: Want = {
        options: { namespace, track, parameters, generations, staleAfterMs },
        source,
        target,
        handlers: wantReport ? wantReport.observe(key, track, safeHandlers, () => want.switchMs) : safeHandlers,
        retry: retryBackoff,
        until: predicate,
        drainMs,
        changes: new Set(),
        endedTracks: new Map(),
        controller: new AbortController(),
      };
      wants.set(key, want);
      void runWant(want, liveConnection, supervisor.current, () => forget(key, want));
    },
    unwant(key) {
      const want = wants.get(key);
      if (want) forget(key, want);
    },
    catchUp(key) {
      if (typeof key !== 'string') throw new TypeError('want key must be a string');
      wants.get(key)?.catchUp?.();
    },
    fill(key, range, options) {
      if (typeof key !== 'string') throw new TypeError('want key must be a string');
      // Arguments before state, as everywhere: a bad range throws whether or not anything is subscribed.
      fillRequest(range, options);
      return wants.get(key)?.fill?.(range, options);
    },
    publishingRoots(rootsOptions, handlers = {}) {
      if (typeof rootsOptions !== 'object' || rootsOptions === null) {
        throw new TypeError('publishingRoots takes an options object');
      }
      const safeHandlers = guard(handlers, 'publishingRoots');
      const prefix = prefixFields(rootsOptions.prefix);
      namespaceFields([...prefix, 'x', 'x']);
      if (supervisor.stopped) throw supervisor.closedError();
      const view: PublishingRoots = openPublishingRoots(
        {
          liveConnection,
          current: supervisor.current,
          hold,
          onClosed: () => views.delete(view),
          // The connection a rotation replaces sees the next one's announces, and the other way round: hide both.
          hides: (namespace) => supervisor.ownsNamespace(namespace),
        },
        prefix,
        safeHandlers,
      );
      views.add(view);
      return view;
    },
  };
}

/** What ended one attempt, and what the want does next. */
type AttemptOutcome =
  /** The want or the supervisor was cancelled. */
  | { kind: 'cancelled' }
  /** The connection ended; move to the next one without delay. */
  | { kind: 'connection'; accepted: boolean }
  /**
   * The followed generation was withdrawn with none newer, or the want moved before its subscription was accepted;
   * resubscribe without delay.
   */
  | { kind: 'moved'; accepted: boolean }
  /** A failure no wait fixes; surface it and stop. */
  | { kind: 'fatal'; error: unknown; accepted?: boolean; reason?: RestartReason | undefined }
  /** Anything else; resubscribe after the backoff. */
  | { kind: 'retry'; accepted: boolean; progressed: boolean; reason?: RestartReason | undefined };

/** Supervise `want`; a failure its loop did not expect forgets it rather than leave it registered but dead. */
async function runWant(
  want: Want,
  liveConnection: (scope: AbortSignal) => Promise<Connection | undefined>,
  nextConnection: () => Connection | undefined,
  forget: () => void,
): Promise<void> {
  try {
    await superviseWant(want, liveConnection, nextConnection, forget);
  } catch (error) {
    forget();
    // biome-ignore lint/suspicious/noConsole: the want has no caller left to report its failure to
    console.error(new Error('A want stopped on an unexpected failure and was forgotten', { cause: error }));
  }
}

/** Keep `want` subscribed until it is cancelled or fails for good. */
async function superviseWant(
  want: Want,
  liveConnection: (scope: AbortSignal) => Promise<Connection | undefined>,
  nextConnection: () => Connection | undefined,
  forget: () => void,
): Promise<void> {
  const scope = want.controller.signal;
  let failures = 0;
  // A re-want asks for something new: its first failure waits the shortest delay again.
  const changed = () => {
    failures = 0;
  };
  want.changes.add(changed);
  try {
    await keepSubscribed();
  } finally {
    want.changes.delete(changed);
    releaseWake(want);
  }
  async function keepSubscribed() {
    while (!scope.aborted) {
      if (want.deferred) {
        // A discovery refusal seen while backing off is reported as one seen during an attempt would be.
        forget();
        want.handlers.onError?.(want.deferred.error);
        return;
      }
      const started = await liveConnection(scope);
      if (!started || scope.aborted) return;
      want.settledTarget = undefined;
      want.connection = started;
      want.doneStatus = undefined;
      // What the namespace's watch has seen by now, whether this want holds it or another want on the connection does:
      // only what comes later is news to this attempt. A watch opened later saw nothing before it.
      const existing =
        want.wake?.watch ??
        (want.options.generations ? undefined : started.wakes.get(JSON.stringify(want.options.namespace)));
      want.wakeMark = existing && !existing.failed() ? { watch: existing, seen: existing.seen() } : undefined;
      let outcome = await attempt(want, started, nextConnection);
      // A rotation may have moved the attempt to another connection: what follows waits on the one it ended on.
      const connection = want.connection ?? started;
      const asked = want.settledTarget ?? want.target;
      if (scope.aborted) return;
      if (outcome.kind === 'cancelled') return;
      // A re-want that came after the attempt settled asks for another track or parameters: the old target's failure
      // is not the new one's, so try the new one at once. A subscription the failed move cancelled was a restart.
      if (outcome.kind === 'fatal' && want.target !== asked)
        outcome = {
          kind: 'retry',
          accepted: outcome.accepted ?? false,
          progressed: false,
          reason: outcome.reason ?? 'terminated',
        };
      if (outcome.kind === 'fatal') {
        forget();
        want.handlers.onError?.(outcome.error);
        return;
      }
      const reason: RestartReason | undefined =
        outcome.kind === 'connection' ? 'connection' : outcome.kind === 'moved' ? 'generation' : outcome.reason;
      if (outcome.accepted && reason) {
        try {
          want.handlers.onRestarted?.({ reason, namespace: [...(want.namespace ?? [])] });
        } catch (error) {
          // A delivery callback's failure is the application's; the want keeps its track subscribed.
          // biome-ignore lint/suspicious/noConsole: the application's callback failed and has no caller to report to
          console.error(new Error('onRestarted threw; the want resubscribes regardless', { cause: error }));
        }
      }
      if (outcome.kind === 'connection') {
        // The request can see the end before the connection reports it; wait for that rather than spin on it.
        await Promise.race([whenAborted(connection.signal), sleep(1_000, scope).catch(() => {})]);
        continue;
      }
      if (outcome.kind !== 'retry' || want.target !== asked) continue;
      // Cached objects followed by a done are not progress: only a later group resets the backoff.
      if (outcome.progressed) failures = 0;
      // A publisher that ended a subscription which was making progress, on a fixed namespace, is most often one
      // replaced by another on the same namespace (a handover, or a relay retiring its route), which serves a new
      // subscription at once: resubscribe now. Once per progress: a replay of the cached last group and another done
      // is no progress, so it waits out the backoff, and so does a refusal (the namespace withdrawn), which the
      // namespace being announced again wakes early.
      if (outcome.reason === 'publisher-done' && outcome.progressed && !want.options.generations) continue;
      const trackEnded = outcome.reason === 'publisher-done' && want.doneStatus === PUBLISH_DONE_STATUS.TRACK_ENDED;
      if (trackEnded && want.options.generations) {
        // Discovery waits for a newer generation instead of polling the publisher's cached last group.
        failures = 0;
        continue;
      }
      // A fixed namespace can remain announced after TRACK_ENDED. Only a withdrawal and reannouncement wake
      // that wait early. A new publisher's announce race starts with the shortest delay.
      if (await backoff(want, connection, backoffDelay(failures++, want.retry), trackEnded)) failures = 0;
    }
  }
}

/**
 * Wait out a retry delay, cut short when a fresh attempt can do better at once: the connection ended, (following
 * generations) a generation other than the last one tried became the newest, or (on a fixed namespace) the namespace
 * was announced after the latest attempt started, which returns true. After TRACK_ENDED (`trackEnded`) only an
 * announcement this watch saw follow a withdrawal counts: one already announced may be the publisher that ended the
 * track.
 */
async function backoff(want: Want, connection: Connection, delayMs: number, trackEnded = false): Promise<boolean> {
  const wake = new AbortController();
  let announced = false;
  const watched = want.options.generations ? undefined : holdWake(want, connection);
  const mark = watched && want.wakeMark?.watch === watched ? want.wakeMark.seen : 0;
  const heard = () => {
    if (!watched || watched.failed()) return;
    if ((trackEnded ? watched.returnedAt() : watched.announcedAt()) <= mark) return;
    announced = true;
    wake.abort();
  };
  const unheard = watched?.onChange(heard);
  // A rotation replacing the connection wakes it too: the want's next attempt belongs on the new one.
  const scope = AbortSignal.any([want.controller.signal, connection.signal, connection.retiring, wake.signal]);
  let held: { watch: RootWatch; release(): void } | undefined;
  if (want.options.generations && !connection.signal.aborted) {
    try {
      held = rootWatch(connection, want.options.namespace);
    } catch {
      // The attempt itself reports a discovery it cannot open.
    }
  }
  if (held) want.controller.signal.addEventListener('abort', held.release, { once: true });
  // Only a newer generation wakes the wait. A discovery that fails again does not: the next attempt reports it after
  // the delay, so failing discovery is retried no faster than the backoff.
  const changed = () => {
    if (!held) return;
    const failure = held.watch.failure();
    if (failure) {
      // A failure no wait fixes is kept for the next turn of the loop, which surfaces it; any other waits out the delay.
      const outcome = discoveryFailed(
        failure.error,
        new AbortController().signal,
        () => ({ kind: 'cancelled' }),
        false,
      );
      if (outcome.kind === 'fatal') {
        want.deferred = { error: failure.error };
        wake.abort();
      }
      return;
    }
    // A fresh discovery starts empty; no generation yet is not a newer one.
    const newest = held.watch.current();
    if (newest !== undefined && newest !== want.generation && !finished(want, want.options.track, newest)) wake.abort();
  };
  const unwatch = held?.watch.onChange(changed);
  // A re-want asks for something the failed attempt did not: try it at once.
  const rewanted = () => wake.abort();
  want.changes.add(rewanted);
  try {
    changed();
    heard();
    await sleep(delayMs, scope).catch(() => {});
  } finally {
    want.changes.delete(rewanted);
    unwatch?.();
    unheard?.();
    if (held) want.controller.signal.removeEventListener('abort', held.release);
    held?.release();
  }
  return announced && !want.controller.signal.aborted;
}

/**
 * The want's watch of its fixed namespace on `connection`, held until a subscription is accepted or the want ends; one
 * held on an earlier connection is released. `undefined` when none can open: the backoff alone applies then.
 */
function holdWake(want: Want, connection: Connection): NamespaceWake | undefined {
  if (want.wake?.connection === connection && !want.wake.watch.failed()) return want.wake.watch;
  releaseWake(want);
  if (connection.signal.aborted || want.controller.signal.aborted) return undefined;
  try {
    const { watch, release } = namespaceWake(connection, want.options.namespace);
    want.wake = { connection, watch, release };
    return watch;
  } catch {
    // The connection is closing, or its discovery cannot open a request.
    return undefined;
  }
}

/** Release the want's watch of its fixed namespace, if it holds one. */
function releaseWake(want: Want): void {
  const held = want.wake;
  want.wake = undefined;
  held?.release();
}

/** One attempt for `want` on `connection`: its discovery, if it follows generations, and its subscriptions. */
async function attempt(
  want: Want,
  connection: Connection,
  nextConnection: () => Connection | undefined,
): Promise<AttemptOutcome> {
  const { options } = want;
  const scope = AbortSignal.any([want.controller.signal, connection.signal]);
  const cancelledOrConnection = (accepted: boolean): AttemptOutcome =>
    want.controller.signal.aborted ? { kind: 'cancelled' } : { kind: 'connection', accepted };

  let namespace = options.namespace;
  let watch: RootWatch | undefined;
  let release = () => {};
  if (options.generations) {
    try {
      ({ watch, release } = rootWatch(connection, options.namespace));
      scope.addEventListener('abort', release, { once: true });
    } catch (error) {
      // As for a subscribe: a connection ending under the call refuses the request with its own error.
      if (scope.aborted || !refusedForGood(error)) return cancelledOrConnection(false);
      return { kind: 'fatal', error };
    }
  }
  try {
    let generation: string | undefined;
    if (watch) {
      const found = await watch.newest(want, AbortSignal.any([scope, connection.retiring]));
      if (found.kind === 'failed') return discoveryFailed(found.error, scope, cancelledOrConnection, false);
      // Rotated away before a generation was found: start over on the new connection at once.
      if (found.kind !== 'found' && connection.retiring.aborted && !scope.aborted)
        return { kind: 'moved', accepted: false };
      if (found.kind !== 'found') return cancelledOrConnection(false);
      generation = found.generation;
      namespace = [...options.namespace, generation];
    }
    want.namespace = namespace;
    want.generation = generation;
    // The want's own signal, not the connection's: a rotation moves the attempt to the next connection.
    return await follow(
      want,
      connection,
      namespace,
      generation,
      want.controller.signal,
      watch,
      cancelledOrConnection,
      nextConnection,
    );
  } finally {
    release();
  }
}

/** One subscription an attempt holds: the active one, a move's pending replacement, or an old one draining. */
interface Slot {
  /** The namespace it was made on: the generation's when following one. */
  namespace: string[];
  generation: string | undefined;
  track: string;
  /** Its namespace, track and parameters, compared with what the want asks for now. */
  key: string;
  /** The connection it was made on: a rotation's replacement is on the next one. */
  connection: Connection;
  subscription: RelaySubscription;
  accepted?: SubscribeOk;
  firstGroup?: number;
  largestGroup?: number;
  /** The latest object it delivered, by location: a rotation's replacement skips what is at or before it. */
  latest?: Location;
  /**
   * After a rotation's silent cutover, the latest object its predecessors delivered: the replacement repeats the
   * latest group from its start, and an earlier object arriving late on another stream was delivered already. Both
   * are skipped.
   */
  skipThrough?: Location | undefined;
  /**
   * After a cutover on an object its predecessors had delivered, while it has delivered nothing new: when the cutover
   * was, and the latest of the repeats it skipped. Repeats that keep moving on past {@link RENUMBERED_AFTER_MS} are not
   * repeats but a publisher numbering lower than the one before it, restarted on the same namespace.
   */
  repeats?: { since: number; latest: Location } | undefined;
  /**
   * The subgroup ends it reported, as `group:subgroup`, newest last. A rotation's replacement takes the set over and
   * does not report them again.
   */
  ends: Set<string>;
  /** Completed streams on this subscription only, including resets and repeats hidden at cutover. */
  closedStreams: number;
  /** Whether it delivered an object from a later group than its first. */
  progressed: boolean;
  /** While draining after a cutover: the largest group it had delivered, through which its events still reach the handlers. */
  drainThrough?: number;
  /** Why the active subscription ended while a move was pending; the move carries on without it. */
  ended?: RestartReason;
  /** While pending: its events held until the cutover, as a switchable holds them. */
  held: HeldEvent[];
  /**
   * A catch-up's replacement: the same target on the same connection, cutting over at its first object the active
   * subscription had not delivered, with `onRestarted('catch-up')`.
   */
  catchUp?: boolean;
  /** A catch-up's replacement: the group its first object was in, a repeat of what the late subscription delivered. */
  catchUpFrom?: number;
  /** When its SUBSCRIBE was made, on `performance.now()`. */
  openedAt: number;
}

/**
 * Whether `object` shows the track moving on: an object with a payload in a group after `firstGroup`. A status object
 * is not, so the end-of-track marker a relay replays after the cached last group never resets the backoff.
 */
function isProgress(object: MoqtObject, firstGroup: number | undefined): boolean {
  return object.status === 'normal' && firstGroup !== undefined && object.groupId > firstGroup;
}

/** Whether `object` is at or before `latest`, by group and then object ID. */
function atOrBefore(object: MoqtObject, latest: Location | undefined): boolean {
  if (latest === undefined) return false;
  return object.groupId < latest.groupId || (object.groupId === latest.groupId && object.objectId <= latest.objectId);
}

type Location = { groupId: number; objectId: number };
/** How many subgroup ends a slot remembers reporting: far more than a replacement repeats from the latest group. */
const REMEMBERED_ENDS = 256;
/**
 * How long after a cutover a replacement's objects at or before what the old subscription delivered may still be
 * repeats. A replacement repeats the relay's latest group at once, and a relay further behind only by its lag on the
 * mesh: objects that still come in order below that line after this long are a publisher that numbers its groups lower
 * than the one before, restarted on the same namespace, and skipping them would stall the want until its Group IDs
 * caught up with the old ones.
 */
export const RENUMBERED_AFTER_MS = 1_000;

/** The later of two locations, either of which may be unknown. */
function later(a: Location | undefined, b: Location | undefined): Location | undefined {
  if (a === undefined) return b;
  if (b === undefined) return a;
  return a.groupId > b.groupId || (a.groupId === b.groupId && a.objectId >= b.objectId) ? a : b;
}

/** Record `object` as the latest `slot` delivered, if it is later than what it had. */
function delivered(slot: Slot, object: MoqtObject): void {
  if (!atOrBefore(object, slot.latest)) slot.latest = { groupId: object.groupId, objectId: object.objectId };
}

/** What a subscription is made with, as a comparable key. */
function targetKey(namespace: readonly string[], track: string, parameters: MessageParameters | undefined): string {
  return JSON.stringify([namespace, track, parameters ?? null], (_, value) =>
    typeof value === 'bigint' ? `${value}n` : value,
  );
}

/**
 * The want's subscriptions from the first SUBSCRIBE on `connection` to whatever ends the attempt. A move (a newer
 * generation, or a re-want with another track or parameters) is made before the break: the replacement opens pending
 * while the active subscription keeps delivering, and takes over once one of its objects passes `until`. A rotation is
 * a move to the next connection: with the target unchanged, the replacement takes over at its first object, or at its
 * acceptance when the active one has delivered nothing. It delivers only what the active one had not, and no callback
 * marks it.
 */
async function follow(
  want: Want,
  connection: Connection,
  namespace: string[],
  generation: string | undefined,
  scope: AbortSignal,
  initialWatch: RootWatch | undefined,
  cancelledOrConnection: (accepted: boolean) => AttemptOutcome,
  nextConnection: () => Connection | undefined,
): Promise<AttemptOutcome> {
  /** The followed root's discovery on the active subscription's connection. */
  let watch = initialWatch;
  const handlers = () => want.handlers;
  const settled = new AbortController();
  let outcome: AttemptOutcome | undefined;
  const settle = (next: AttemptOutcome) => {
    if (outcome) return;
    // A failure no wait fixes still ends an accepted subscription, which a superseding re-want reports as a restart.
    outcome = next.kind === 'fatal' ? { ...next, accepted: accepted(), reason: active.ended } : next;
    want.settledTarget = want.target;
    settled.abort();
  };
  // PUBLISH_DONE can overtake the last data streams. Only the active subscription's data callbacks
  // may run during this final drain, never a pending rotation, catch-up or stale retry.
  let finalDrain: { count: number | undefined; timer: ReturnType<typeof setTimeout> } | undefined;
  const over = (dataFrom?: Slot) =>
    outcome !== undefined || scope.aborted || (finalDrain !== undefined && dataFrom !== active);
  let active!: Slot;
  let pending: Slot | undefined;
  /** Old subscriptions draining after a cutover, each with the timer that cancels it. */
  const draining = new Map<Slot, ReturnType<typeof setTimeout>>();
  /** A move whose replacement failed, retried after the backoff unless the want asks for something else first. */
  let retryMove:
    | { key: string; connection: Connection; timer: ReturnType<typeof setTimeout>; unobserve(): void }
    | undefined;
  let moveFailures = 0;
  /** A catch-up waiting out its backoff before its replacement opens. */
  let catchUpTimer: ReturnType<typeof setTimeout> | undefined;
  /**
   * Catch-ups in a row whose late subscription never left its first group, whose replacement failed, or whose
   * replacement was not needed (the late one caught up by itself).
   */
  let catchUpFailures = 0;
  /**
   * The latest catch-up's replacement was not needed: what made the subscription late is downstream of the relay (the
   * link's own queue), which a replacement on the same link cannot skip. The next catch-up waits out the backoff, so a
   * reader that keeps asking does not keep doubling the traffic on that link.
   */
  let catchUpFutile = false;
  /** A rotation took a catch-up over and its replacement failed: the rotation's retry still owes the catch-up. */
  let catchUpOwed = false;
  /** The target of the latest move, whose failures `moveFailures` counts. */
  let moveTarget: string | undefined;
  let lastObjectAt = 0;
  const accepted = () => active.accepted !== undefined;
  /** A rotation under way: the connection the subscriptions move to, and its discovery of the root. */
  let rotationTo: { connection: Connection; watch: RootWatch | undefined; release(): void } | undefined;
  /** The discovery a rotation swapped in, released when the attempt ends; the first is the attempt's to release. */
  let releaseWatch = () => {};
  /** The connections a subscription of this attempt is on, each held so a rotation closes it only once none are. */
  const holds = new Map<Connection, () => void>();
  /** How to stop observing each connection the attempt observes; dropped with its hold. */
  const observed = new Map<Connection, () => void>();
  const observe = (on: Connection) => {
    if (observed.has(on)) return;
    // Runs inside the supervisor's abort of the retiring signal: an unexpected failure restarts this want alone.
    const onRetiring = () => {
      try {
        rotate(on);
      } catch (error) {
        // biome-ignore lint/suspicious/noConsole: the want's own failure, with no caller to report it to
        console.error(
          new Error('A want failed to start its rotation; it restarts on the new connection', { cause: error }),
        );
        settle(cancelledOrConnection(accepted()));
      }
    };
    on.retiring.addEventListener('abort', onRetiring, { once: true });
    observed.set(on, () => on.retiring.removeEventListener('abort', onRetiring));
    if (on.retiring.aborted) queueMicrotask(onRetiring);
  };

  const holdOn = (on: Connection) => {
    if (holds.has(on)) return;
    holds.set(on, hold(on));
    observe(on);
  };
  const releaseUnused = () => {
    for (const [on, release] of [...holds]) {
      const used =
        active.connection === on ||
        pending?.connection === on ||
        rotationTo?.connection === on ||
        [...draining.keys()].some((slot) => slot.connection === on);
      if (used) continue;
      holds.delete(on);
      release();
      observed.get(on)?.();
      observed.delete(on);
    }
  };
  /**
   * The targets a pending replacement heard PUBLISH_DONE on, until the next cutover: a restarted publisher numbers its
   * groups from 0, so a rotation's replacement for that target no longer skips what the active subscription delivered.
   * Another target's publisher ending says nothing about the active one's.
   */
  const endedTargets = new Set<string>();
  /** Whether `slot` replaces the active subscription on the next connection, with the same target. */
  const rotating = (slot: Slot) => slot.connection !== active.connection && slot.key === active.key;

  const clearRetry = () => {
    clearTimeout(retryMove?.timer);
    retryMove?.unobserve();
    retryMove = undefined;
  };
  const stopDrain = (slot: Slot) => {
    clearTimeout(draining.get(slot));
    draining.delete(slot);
    slot.subscription.cancel();
    releaseUnused();
  };
  /** Whether a subgroup event of `slot` reaches the handlers. */
  const reaches = (slot: Slot, groupId: number) =>
    (slot === active && !slot.ended) || (draining.has(slot) && groupId <= (slot.drainThrough as number));

  /** A pending move can carry on, unless it would replay the track that just ended. */
  const activeEnded = (reason: RestartReason) => {
    if (pending) {
      active.ended = reason;
      active.subscription.cancel();
      return;
    }
    settle({ kind: 'retry', accepted: accepted(), progressed: active.progressed, reason });
  };

  const finishDrain = () =>
    settle({ kind: 'retry', accepted: accepted(), progressed: active.progressed, reason: 'publisher-done' });

  /** A move's replacement ended before its cutover. */
  const pendingFailed = (slot: Slot, end: SubscriptionEnd | undefined) => {
    pending = undefined;
    slot.subscription.cancel();
    // The connection's end reaches the active subscription and the attempt's scope as well.
    if (end?.cause === 'connection-closed') {
      settle(cancelledOrConnection(accepted()));
      return;
    }
    const failed = end ? classify(end, false, false, cancelledOrConnection) : undefined;
    if (failed?.kind === 'fatal') {
      settle(failed);
      return;
    }
    if (active.ended) {
      // Report the old restart, but back off the replacement that actually failed. Its announcement is not new.
      if (slot.generation !== undefined) {
        want.generation = slot.generation;
        want.doneStatus = undefined;
      }
      settle({ kind: 'retry', accepted: true, progressed: active.progressed, reason: active.ended });
      return;
    }
    // A failed catch-up leaves the late subscription delivering; the next one waits out the backoff. A rotation's
    // replacement that took a catch-up over is still the rotation's, retried as any move is.
    if (slot.catchUp && slot.connection === active.connection) {
      catchUpFailures += 1;
      return;
    }
    if (slot.catchUp) catchUpOwed = true;
    // The active subscription keeps delivering; the move is retried after the backoff.
    const key = slot.key;
    const on = slot.connection;
    // The connection the move is to be retried on closing leaves nothing to retry on: restart now, not after the delay.
    const closed = () => {
      if (retryMove?.connection !== on || over()) return;
      clearRetry();
      settle(cancelledOrConnection(accepted()));
    };
    on.signal.addEventListener('abort', closed, { once: true });
    retryMove = {
      key,
      connection: on,
      timer: setTimeout(
        () => {
          if (retryMove?.key !== key) return;
          clearRetry();
          reconcile();
        },
        backoffDelay(moveFailures++, want.retry),
      ),
      unobserve: () => on.signal.removeEventListener('abort', closed),
    };
    if (on.signal.aborted) closed();
  };

  /**
   * `slot` takes over at `object`, which is delivered unless the old subscription delivered it (`repeated`). A
   * rotation's replacement for a track that has delivered nothing takes over at its acceptance, with no object.
   */
  const cutover = (slot: Slot, object?: MoqtObject, repeated = false) => {
    const from = active;
    const catchingUp = slot.catchUp === true;
    // A rotation that keeps the target continues the same stream: nothing to mark, and no drain to repeat objects. A
    // catch-up does too, but it skips the backlog, which the application hears of.
    const silent = rotating(slot) && !catchingUp;
    // Same stream, same numbering: what the old subscription delivered stays delivered, even arriving late here.
    if ((silent || catchingUp) && !endedTargets.has(slot.key) && from.ended !== 'publisher-done') {
      slot.skipThrough = later(from.latest, from.skipThrough);
      slot.ends = from.ends;
    }
    endedTargets.clear();
    pending = undefined;
    clearRetry();
    clearTimeout(catchUpTimer);
    catchUpTimer = undefined;
    catchUpOwed = false;
    catchUpFutile = false;
    moveFailures = 0;
    active = slot;
    want.namespace = slot.namespace;
    want.generation = slot.generation;
    want.connection = slot.connection;
    if (rotationTo && rotationTo.connection === slot.connection) {
      // The followed root's discovery moves to the new connection with the subscription.
      unwatch?.();
      unwatchNext?.();
      unwatchNext = undefined;
      watch = rotationTo.watch;
      releaseWatch = rotationTo.release;
      rotationTo = undefined;
      unwatch = watch?.onChange(reconcile);
    }
    // A catch-up drops the late subscription's backlog at once: draining it would deliver what was too late.
    if (!silent && !catchingUp && !from.ended && want.drainMs > 0 && from.largestGroup !== undefined) {
      from.drainThrough = from.largestGroup;
      draining.set(
        from,
        setTimeout(() => stopDrain(from), want.drainMs),
      );
    } else from.subscription.cancel();
    releaseUnused();
    if (object) {
      slot.firstGroup = object.groupId;
      // A replacement that starts behind the old subscription still drains through what that one delivered.
      slot.largestGroup = Math.max(object.groupId, slot.skipThrough?.groupId ?? object.groupId);
    }
    lastObjectAt = performance.now();
    // Cut over on a repeat: watch the repeats for a publisher that numbers lower than the old one.
    slot.repeats =
      object && repeated && slot.skipThrough
        ? { since: lastObjectAt, latest: { groupId: object.groupId, objectId: object.objectId } }
        : undefined;
    if (catchingUp) {
      // As a restart: the gap the catch-up skipped is never filled on its own. Each handler runs whatever the other did,
      // so a failing onRestarted cannot keep the replacement's acceptance from the application.
      try {
        handlers().onRestarted?.({ reason: from.ended ?? 'catch-up', namespace: [...slot.namespace] });
      } catch (error) {
        // A delivery callback's failure is the application's; the want keeps delivering.
        // biome-ignore lint/suspicious/noConsole: the application's callback failed and has no caller to report to
        console.error(new Error('onRestarted threw at a catch-up; the want delivers regardless', { cause: error }));
      }
      try {
        handlers().onSubscribed?.(slot.accepted as SubscribeOk, { namespace: [...slot.namespace], track: slot.track });
      } catch (error) {
        // biome-ignore lint/suspicious/noConsole: the application's callback failed and has no caller to report to
        console.error(new Error('onSubscribed threw at a catch-up; the want delivers regardless', { cause: error }));
      }
    } else if (!silent) {
      want.switchMs = Math.round(lastObjectAt - slot.openedAt);
      try {
        handlers().onSwitched?.({
          from: { namespace: [...from.namespace], track: from.track },
          to: { namespace: [...slot.namespace], track: slot.track },
          // A subscription that delivered an object was accepted.
          subscribed: slot.accepted as SubscribeOk,
        });
      } catch (error) {
        // A delivery callback's failure is the application's; the want keeps delivering.
        // biome-ignore lint/suspicious/noConsole: the application's callback failed and has no caller to report to
        console.error(new Error('onSwitched threw; the want delivers regardless', { cause: error }));
      }
    }
    // Later groups that reached the replacement early, out of order, follow the object that cut over. Each delivery
    // is isolated, so one throwing callback loses neither the rest nor the held events.
    const replay = object ? heldAfter(slot.held, object) : slot.held;
    slot.held = [];
    const deliver = (call: () => void) => {
      try {
        call();
      } catch (error) {
        // biome-ignore lint/suspicious/noConsole: the application's callback failed and has no caller to report to
        console.error(new Error('A want handler threw at a cutover; the want delivers regardless', { cause: error }));
      }
    };
    // A handler may have moved the want again or cancelled it; the object still belongs to this cutover.
    if (object && !repeated) {
      delivered(slot, object);
      if (!over() && active === slot) deliver(() => handlers().onObject?.(object));
    }
    for (const event of replay) {
      if (over() || active !== slot) break;
      if (event.type === 'object') {
        delivered(slot, event.value);
        if (isProgress(event.value, slot.firstGroup)) slot.progressed = true;
        if (event.value.groupId > (slot.largestGroup as number)) slot.largestGroup = event.value.groupId;
        deliver(() => handlers().onObject?.(event.value));
      } else if (event.type === 'subgroupEnd') deliver(() => onSubgroupEnd(slot, event.value));
      else deliver(() => handlers().onSubgroupReset?.(event.value));
    }
  };

  /** A subgroup end of the active subscription, or of one draining: once, across a rotation's cutover. */
  const onSubgroupEnd = (slot: Slot, info: { groupId: number; subgroupId: number; endOfGroup: boolean }) => {
    const key = `${info.groupId}:${info.subgroupId}`;
    if (slot.ends.has(key)) return;
    slot.ends.add(key);
    if (slot.ends.size > REMEMBERED_ENDS) slot.ends.delete(slot.ends.values().next().value as string);
    handlers().onSubgroupEnd?.(info);
  };

  const onSubgroupEvent = (slot: Slot | undefined, event: Exclude<HeldEvent, { type: 'object' }>) => {
    if (!slot || over(slot)) return;
    try {
      if (slot === pending) holdEvent(slot.held, event);
      else if (reaches(slot, event.value.groupId)) {
        if (event.type === 'subgroupReset') handlers().onSubgroupReset?.(event.value);
        else onSubgroupEnd(slot, event.value);
      }
    } finally {
      slot.closedStreams++;
      if (slot === active && finalDrain?.count !== undefined && slot.closedStreams >= finalDrain.count) finishDrain();
    }
  };

  const onObject = (slot: Slot | undefined, object: MoqtObject) => {
    if (!slot || over(slot)) return;
    if (slot === active) {
      if (slot.ended) return;
      if (atOrBefore(object, slot.skipThrough)) {
        if (!renumbered(slot, object)) return;
        restartNumbering(slot, object);
        if (over(slot) || active !== slot) return;
      }
      // Something new: what is skipped from here on is an earlier object arriving late.
      slot.repeats = undefined;
      lastObjectAt = performance.now();
      if (slot.firstGroup === undefined) slot.firstGroup = object.groupId;
      else if (isProgress(object, slot.firstGroup)) slot.progressed = true;
      if (slot.largestGroup === undefined || object.groupId > slot.largestGroup) slot.largestGroup = object.groupId;
      delivered(slot, object);
      // Past the group a catch-up's replacement started in, the late subscription has caught up by itself. Settled
      // before the application's handler runs, so a handler that throws cannot leave the replacement pending.
      if (pending?.catchUpFrom !== undefined && object.groupId > pending.catchUpFrom) caughtUpByItself(pending);
      handlers().onObject?.(object);
      return;
    }
    if (draining.has(slot)) {
      if (object.groupId <= (slot.drainThrough as number) && !atOrBefore(object, slot.skipThrough)) {
        handlers().onObject?.(object);
      }
      return;
    }
    if (slot !== pending) return;
    lastObjectAt = performance.now();
    // The active subscription's ending reaches `ended` a turn later; one already recorded counts now.
    const activeEnd = (active.subscription as Partial<ProductSubscription>).end;
    if (!active.ended && activeEnd) {
      onEnded(active, activeEnd);
      if (over() || pending !== slot) return;
    }
    // A rotation's replacement starts at the latest group, which the active subscription may have delivered. Its first
    // object shows the same stream flowing on the new connection, so it cuts over there, and a repeated object is not
    // delivered again. Waiting for a new object instead would hold the old connection for as long as it delivers each
    // one first. Not once the publisher ended or the subscription was ended by it: a restarted publisher numbers from
    // 0 again.
    const rotation = rotating(slot);
    // Only PUBLISH_DONE says the publisher may number from 0 again; a stale, terminated or disconnected subscription
    // does not.
    const continues = !endedTargets.has(slot.key) && active.ended !== 'publisher-done';
    const repeated = continues && atOrBefore(object, later(active.latest, active.skipThrough));
    // A catch-up's replacement on the same connection starts at the newest group, whose first objects the late
    // subscription may have delivered already: a repeat is dropped (§3.1), and the replacement cuts over at the first
    // object the late one had not delivered. Once the late one has delivered from a later group than the replacement
    // started in, or a repeat comes from an earlier group than the late one's latest, the late one has caught up by
    // itself: there is no backlog to drop, so the replacement is cancelled, with no restart. Once the late one has
    // ended (stale, terminated), nothing else delivers, so the replacement takes over at its first object instead, a
    // repeat not delivered again, as a rotation does.
    if (repeated && slot.catchUp && !rotation && !active.ended) {
      slot.catchUpFrom ??= object.groupId;
      if (active.latest && slot.catchUpFrom < active.latest.groupId) caughtUpByItself(slot);
      return;
    }
    if (repeated && (rotation || slot.catchUp)) {
      cutover(slot, object, true);
      return;
    }
    // With the active subscription gone there is nothing left to compare with: the next object cuts over. A rotation's
    // or a catch-up's replacement continues the same stream, so its first new object does too.
    let passed = true;
    if (!active.ended && !rotation && !slot.catchUp) {
      try {
        passed = want.until(object);
      } catch (error) {
        // biome-ignore lint/suspicious/noConsole: the application's predicate failed and has no caller to report to
        console.error(new Error('until threw; the want cuts over on this object', { cause: error }));
      }
    }
    // The predicate is application code: it may have moved the want again or cancelled it.
    if (!passed) holdEvent(slot.held, { type: 'object', value: object });
    else if (!over() && pending === slot) cutover(slot, object);
  };

  /**
   * Whether `object`, at or before what `slot`'s predecessors delivered, shows a publisher numbering lower than the
   * one before it: past {@link RENUMBERED_AFTER_MS} since the cutover, the repeats still move on, in order. An object
   * from before the latest repeat is one arriving late, as a repeat may.
   */
  const renumbered = (slot: Slot, object: MoqtObject): boolean => {
    const repeats = slot.repeats;
    if (!repeats || atOrBefore(object, repeats.latest)) return false;
    repeats.latest = { groupId: object.groupId, objectId: object.objectId };
    return performance.now() - repeats.since >= RENUMBERED_AFTER_MS;
  };

  /**
   * The active subscription's publisher numbers lower than the one before it: a publisher restarted on the same
   * namespace, with no PUBLISH_DONE seen. Nothing is skipped any more, and the want restarts there, as after any
   * restart: `onRestarted` with `publisher-done`, then `onSubscribed`, then `object` and what follows it.
   */
  const restartNumbering = (slot: Slot, object: MoqtObject) => {
    slot.skipThrough = undefined;
    slot.repeats = undefined;
    delete slot.latest;
    slot.ends = new Set();
    slot.firstGroup = object.groupId;
    slot.largestGroup = object.groupId;
    slot.progressed = false;
    // During the final drain, deliver the trailing object but let TRACK_ENDED report the only restart.
    if (finalDrain) return;
    try {
      handlers().onRestarted?.({ reason: 'publisher-done', namespace: [...slot.namespace] });
    } catch (error) {
      // biome-ignore lint/suspicious/noConsole: the application's callback failed and has no caller to report to
      console.error(new Error('onRestarted threw; the want delivers regardless', { cause: error }));
    }
    if (over() || active !== slot) return;
    try {
      handlers().onSubscribed?.(slot.accepted as SubscribeOk, { namespace: [...slot.namespace], track: slot.track });
    } catch (error) {
      // biome-ignore lint/suspicious/noConsole: the application's callback failed and has no caller to report to
      console.error(new Error('onSubscribed threw; the want delivers regardless', { cause: error }));
    }
  };

  /** A catch-up's replacement is not needed: the late subscription reached the live edge by itself. */
  const caughtUpByItself = (slot: Slot) => {
    if (pending !== slot) return;
    pending = undefined;
    slot.subscription.cancel();
    catchUpFutile = true;
  };

  /** One subscription's ending; safe to run again for the same slot. */
  const onEnded = (slot: Slot, end: SubscriptionEnd) => {
    if (finalDrain && slot === active) return finishDrain();
    if (over()) return;
    if (draining.has(slot)) stopDrain(slot);
    else if (slot === pending) pendingFailed(slot, end);
    else if (slot === active && !slot.ended) {
      // The retiring connection closed under the active subscription: the rotation's replacement carries on, or is
      // tried again on the next connection after its backoff.
      if (end.cause === 'connection-closed' && pending && pending.connection !== slot.connection) {
        activeEnded('connection');
        return;
      }
      const elsewhere =
        (retryMove && retryMove.connection !== slot.connection) ||
        (rotationTo && rotationTo.connection !== slot.connection);
      if (end.cause === 'connection-closed' && !pending && elsewhere) {
        slot.ended = 'connection';
        slot.subscription.cancel();
        return;
      }
      const next = classify(end, accepted(), slot.progressed, cancelledOrConnection);
      if (next.kind === 'retry' && next.reason) activeEnded(next.reason);
      else settle(next);
    }
  };

  const open = (target: string[], targetGeneration: string | undefined, on: Connection): Slot => {
    const { track, parameters } = want.options;
    let slot: Slot | undefined;
    const subscription = on.subscriber.subscribe(
      { namespace: target, track, ...(parameters ? { parameters } : {}) },
      {
        onSubscribed: (info) => {
          if (!slot || over()) return;
          slot.accepted = info;
          // A rotation's replacement for a track that has delivered nothing has no first object to wait for, and
          // waiting would hold the old connection for the whole overlap. It takes over once accepted: the relay
          // sends the track's first object on both subscriptions (measured on ord, #524).
          if (slot === pending && rotating(slot) && !active.latest && !active.skipThrough) {
            cutover(slot);
            return;
          }
          if (slot !== active) return;
          // Accepted: the watch that waited for the namespace to be announced again is done with.
          releaseWake(want);
          lastObjectAt = performance.now();
          handlers().onSubscribed?.(info, { namespace: [...slot.namespace], track });
        },
        onObject: (object) => onObject(slot, object),
        onFillObject: (object) => {
          // A fill was made on the active subscription; it ends with it, so only the active or a draining one has one.
          if (!slot || over(slot) || (slot !== active && !draining.has(slot))) return;
          handlers().onFillObject?.(object);
        },
        onSubgroupEnd: (value) => onSubgroupEvent(slot, { type: 'subgroupEnd', value }),
        onSubgroupReset: (value) => onSubgroupEvent(slot, { type: 'subgroupReset', value }),
        onPublisherDone: (info) => {
          if (!slot || over()) return;
          // Heard on the replacement: the publisher behind both ended. An old subscription a move left behind hearing
          // its own publisher end says nothing about the current one.
          if (slot === pending) endedTargets.add(slot.key);
          if (slot === pending) pendingFailed(slot, undefined);
          else if (slot === active && !slot.ended) {
            want.doneStatus = info.statusCode;
            if (info.statusCode === PUBLISH_DONE_STATUS.TRACK_ENDED && slot.generation !== undefined) {
              want.endedTracks.set(slot.track, slot.generation);
              if (pending && finished(want, pending.track, pending.generation)) {
                pending.subscription.cancel();
                pending = undefined;
              }
              if (!pending && (info.streamCount === undefined || slot.closedStreams < info.streamCount)) {
                finalDrain = { count: info.streamCount, timer: setTimeout(finishDrain, 1_000) };
              }
            }
            if (!finalDrain) activeEnded('publisher-done');
            handlers().onPublisherDone?.(info);
          }
        },
      },
    );
    const opened: Slot = {
      namespace: target,
      generation: targetGeneration,
      track,
      key: targetKey(target, track, parameters),
      connection: on,
      subscription,
      progressed: false,
      ends: new Set(),
      closedStreams: 0,
      held: [],
      openedAt: performance.now(),
    };
    slot = opened;
    holdOn(on);
    void subscription.subscribed.catch(() => {});
    void subscription.ended.then((end) => onEnded(opened, end));
    return opened;
  };

  const stillWanted = (slot: Slot) =>
    slot.key === targetKey(slot.namespace, want.options.track, want.options.parameters);

  /** Bring the subscriptions in line with what the want asks for now: its options and the newest generation. */
  const reconcile = () => {
    if (over()) return;
    // During a rotation the subscription belongs on the next connection, following that connection's discovery.
    const on = rotationTo?.connection ?? active.connection;
    const discovery = rotationTo ? rotationTo.watch : watch;
    let target = want.options.namespace;
    let targetGeneration: string | undefined;
    if (discovery) {
      const failure = discovery.failure();
      if (failure) {
        settle(discoveryFailed(failure.error, scope, cancelledOrConnection, accepted()));
        return;
      }
      targetGeneration = discovery.current();
      // An empty snapshot says nothing yet, even about a move already in progress.
      if (rotationTo && targetGeneration === undefined) return;
      if (targetGeneration === undefined || finished(want, want.options.track, targetGeneration)) {
        // Rotation can rediscover a finished generation before the live one. Keep delivering while the
        // snapshot catches up, but never let a re-want inherit an obsolete subscription.
        if (rotationTo && stillWanted(active) && (!pending || stillWanted(pending))) return;
        settle({ kind: 'moved', accepted: accepted() });
        return;
      }
      target = [...target, targetGeneration];
    }
    const key = targetKey(target, want.options.track, want.options.parameters);
    if (key === active.key && on === active.connection) {
      // Asked for what is active again: a pending move is no longer wanted. A catch-up's replacement still is.
      clearRetry();
      moveTarget = undefined;
      if (pending && !pending.catchUp) {
        pending.subscription.cancel();
        pending = undefined;
      }
      if (active.ended) settle({ kind: 'retry', accepted: true, progressed: active.progressed, reason: active.ended });
      return;
    }
    if ((pending?.key === key && pending.connection === on) || (retryMove?.key === key && retryMove.connection === on))
      return;
    clearRetry();
    // An unanswered subscription delivers nothing to overlap: replace it at once.
    if (!accepted()) {
      settle({ kind: 'moved', accepted: false });
      return;
    }
    // A rotation (the same target on another connection) takes over a catch-up under way: its replacement, one still
    // waiting out its backoff, or one a failed rotation's retry still owes.
    const catchingUp = key === active.key && (pending?.catchUp === true || catchUpTimer !== undefined || catchUpOwed);
    if (pending) {
      pending.subscription.cancel();
      pending = undefined;
    }
    // A new target starts its own backoff; a retry of the same one keeps counting.
    if (moveTarget !== key) moveFailures = 0;
    moveTarget = key;
    try {
      pending = open(target, targetGeneration, on);
      if (catchingUp) {
        pending.catchUp = true;
        clearTimeout(catchUpTimer);
        catchUpTimer = undefined;
      }
    } catch (error) {
      settle(scope.aborted || !refusedForGood(error) ? cancelledOrConnection(true) : { kind: 'fatal', error });
    }
  };

  try {
    active = open(namespace, generation, connection);
  } catch (error) {
    want.settledTarget = want.target;
    // An argument the relay can never take is the want's fault; anything else is the connection ending under the call.
    if (scope.aborted || !refusedForGood(error)) return cancelledOrConnection(false);
    return { kind: 'fatal', error };
  }

  /** A rotation replaced the active subscription's connection: move the subscription to the next one. */
  const rotate = (from: Connection) => {
    if (over()) return;
    // The active subscription's connection, or the one a rotation is already moving to, if that one retires in turn.
    if (rotationTo ? rotationTo.connection !== from : active.connection !== from) return;
    const next = nextConnection();
    if (!next || next === from || next.signal.aborted) return;
    // Nothing accepted yet to overlap: start over on the new connection at once.
    if (!accepted()) {
      settle({ kind: 'moved', accepted: false });
      return;
    }
    holdOn(next);
    let nextWatch: RootWatch | undefined;
    let release = () => {};
    if (watch) {
      try {
        ({ watch: nextWatch, release } = rootWatch(next, want.options.namespace));
      } catch {
        // Discovery the new connection refuses cannot follow there: restart on it as after a connection's end.
        releaseUnused();
        settle(cancelledOrConnection(accepted()));
        return;
      }
    }
    // Recorded at once, before the new connection's discovery has found the generation: reconcile waits for it, and
    // the rotation is in flight meanwhile, so the old connection closing or this one retiring in turn keeps continuity.
    // A rotation to a connection that retired in turn gives way to this one.
    unwatchNext?.();
    rotationTo?.release();
    rotationTo = { connection: next, watch: nextWatch, release };
    // A move waiting to be retried on a connection being rotated away is the rotation's to make now, on the next one:
    // left in place, its connection closing would restart the want.
    if (retryMove && retryMove.connection !== next) clearRetry();
    unwatchNext = nextWatch?.onChange(reconcile);
    reconcile();
    releaseUnused();
  };
  let unwatchNext: (() => void) | undefined;
  let stale: ReturnType<typeof setInterval> | undefined;
  const watchStale = () => {
    clearInterval(stale);
    const staleAfterMs = want.options.staleAfterMs;
    if (staleAfterMs === undefined) return;
    stale = setInterval(
      () => {
        if (over() || !accepted() || performance.now() - lastObjectAt < staleAfterMs) return;
        // During a move only the old subscription went stale: the replacement gets a window of its own.
        if (pending && !active.ended) {
          activeEnded('stale');
          lastObjectAt = performance.now();
        } else settle({ kind: 'retry', accepted: true, progressed: active.progressed, reason: 'stale' });
      },
      Math.max(10, Math.min(1_000, Math.floor(staleAfterMs / 4))),
    );
  };
  const changed = () => {
    if (finalDrain && !stillWanted(active)) finishDrain();
    watchStale();
    reconcile();
  };
  /** Open a catch-up's replacement beside the late subscription, unless something else replaces it already. */
  const openCatchUp = () => {
    catchUpTimer = undefined;
    if (over() || !accepted() || active.ended) return;
    // A rotation under way replaces the late subscription at the live edge already: its replacement, open or still to
    // be opened (the new connection's discovery has not found the generation yet, or its retry waits), owes the
    // catch-up, so its cutover reports it.
    if (rotationTo || (retryMove && retryMove.connection !== active.connection) || pending) {
      if (pending && pending.connection !== active.connection && pending.key === active.key) pending.catchUp = true;
      else if (!pending && rotationTo) catchUpOwed = true;
      else if (!pending && retryMove && retryMove.key === active.key) catchUpOwed = true;
      return;
    }
    if (retryMove) return;
    try {
      const replacement = open(active.namespace, active.generation, active.connection);
      replacement.catchUp = true;
      pending = replacement;
    } catch (error) {
      // As for a move: the connection ending under the call, or a request the wire can never carry.
      settle(scope.aborted || !refusedForGood(error) ? cancelledOrConnection(true) : { kind: 'fatal', error });
    }
  };
  const catchUp = () => {
    // A move, a rotation or another catch-up under way replaces the late subscription already, at the live edge.
    if (over() || !accepted() || active.ended || pending || retryMove || rotationTo || catchUpTimer !== undefined)
      return;
    if (active.progressed && !catchUpFutile) {
      catchUpFailures = 0;
      openCatchUp();
      return;
    }
    // A subscription still in its first group may be a catch-up's replacement that is late in turn: wait first.
    catchUpTimer = setTimeout(openCatchUp, backoffDelay(catchUpFailures++, want.retry));
  };
  want.catchUp = catchUp;
  const fill = (range: FillRange, options: FillOptions | undefined): RelayFill | undefined => {
    if (over() || !accepted()) return undefined;
    try {
      return active.subscription.fill(range, options);
    } catch (error) {
      // The subscription or its connection ending under the call: nothing to fill from, as before acceptance.
      if (error instanceof RelayError && error.code === 'CLOSED') return undefined;
      throw error;
    }
  };
  want.fill = fill;
  watchStale();
  want.changes.add(changed);
  let unwatch = watch?.onChange(reconcile);
  // A change that landed between choosing the subscription and attaching the listeners is not lost.
  reconcile();
  try {
    await whenAborted(AbortSignal.any([scope, settled.signal]));
    return outcome ?? cancelledOrConnection(accepted());
  } finally {
    // Settles the attempt, so nothing reaches the handlers from here on.
    settle({ kind: 'cancelled' });
    if (want.catchUp === catchUp) want.catchUp = undefined;
    if (want.fill === fill) want.fill = undefined;
    clearTimeout(finalDrain?.timer);
    clearTimeout(catchUpTimer);
    clearInterval(stale);
    clearRetry();
    unwatch?.();
    unwatchNext?.();
    for (const stop of observed.values()) stop();
    observed.clear();
    want.changes.delete(changed);
    for (const slot of [...draining.keys()]) stopDrain(slot);
    pending?.subscription.cancel();
    active.subscription.cancel();
    rotationTo?.release();
    rotationTo = undefined;
    releaseWatch();
    for (const release of holds.values()) release();
    holds.clear();
  }
}

/**
 * What a root's discovery ending means for the want: the connection's end moves it on, the relay ending the request
 * or a REQUEST_ERROR a wait may fix is retried with backoff on a fresh request, and anything else is surfaced.
 */
function discoveryFailed(
  error: unknown,
  scope: AbortSignal,
  cancelledOrConnection: (accepted: boolean) => AttemptOutcome,
  accepted: boolean,
): AttemptOutcome {
  if (scope.aborted) return cancelledOrConnection(accepted);
  switch (discoveryEnding(error)) {
    case 'connection':
      return cancelledOrConnection(accepted);
    case 'retry':
      return { kind: 'retry', accepted, progressed: false, reason: 'generation' };
    case 'fatal':
      return { kind: 'fatal', error };
  }
}

/** What a subscription's own ending means for the want. */
function classify(
  end: SubscriptionEnd,
  accepted: boolean,
  progressed: boolean,
  cancelledOrConnection: (accepted: boolean) => AttemptOutcome,
): AttemptOutcome {
  switch (end.cause) {
    case 'connection-closed':
    case 'cancelled':
      return cancelledOrConnection(accepted);
    case 'request-error':
      if (!end.accepted) {
        if (isFreshNamespaceRejection(end.error)) return { kind: 'retry', accepted: false, progressed: false };
        if (isPermanentRequestError(end.error)) {
          return { kind: 'fatal', error: new SubscriptionRequestError(end.error) };
        }
        return { kind: 'retry', accepted: false, progressed: false };
      }
      return { kind: 'retry', accepted, progressed, reason: 'terminated' };
  }
}

/** Neither a fresh discovery nor an in-flight replacement may take us back to a finished generation. */
function finished(want: Want, track: string, generation: string | undefined): boolean {
  const ended = want.endedTracks.get(track);
  return ended !== undefined && generation !== undefined && generation <= ended;
}

/** One root's discovery on a connection: the generations announced one field below it. */
interface RootWatch {
  /** The newest generation announced now, or `undefined`. */
  current(): string | undefined;
  /** Wait for an eligible generation or a change of track. */
  newest(
    want: Want,
    scope: AbortSignal,
  ): Promise<{ kind: 'found'; generation: string } | { kind: 'failed'; error: unknown } | { kind: 'aborted' }>;
  /** How discovery ended, once it has: `error` is undefined when the relay ended it cleanly. */
  failure(): { error: unknown } | undefined;
  /** Observe every change, discovery's end included; returns the removal. */
  onChange(listener: () => void): () => void;
}

function rootWatch(connection: Connection, root: string[]): { watch: RootWatch; release(): void } {
  const generations = new Set<string>();
  const listeners = new Set<() => void>();
  const notify = () => {
    for (const listener of [...listeners]) listener();
  };
  const generationOf = (namespace: string[]) =>
    namespace.length === root.length + 1 ? namespace[root.length] : undefined;
  const watch = connection.discovery.watch(root, {
    onAnnounced: (namespace) => {
      const generation = generationOf(namespace);
      if (generation === undefined) return;
      generations.add(generation);
      notify();
    },
    onUnannounced: (namespace) => {
      const generation = generationOf(namespace);
      if (generation === undefined) return;
      generations.delete(generation);
      notify();
    },
    onEnded: notify,
  });
  for (const namespace of watch.namespaces()) {
    const generation = generationOf(namespace);
    if (generation !== undefined) generations.add(generation);
  }
  const current = () => {
    let newest: string | undefined;
    for (const generation of generations) if (newest === undefined || generation > newest) newest = generation;
    return newest;
  };
  const failure = () => watch.ended;
  return {
    watch: {
      current,
      failure,
      async newest(want, scope) {
        for (;;) {
          const ended = failure();
          if (ended) return { kind: 'failed', error: ended.error };
          const found = current();
          if (found !== undefined && !finished(want, want.options.track, found))
            return { kind: 'found', generation: found };
          if (scope.aborted) return { kind: 'aborted' };
          await new Promise<void>((resolve) => {
            const remove = () => {
              listeners.delete(wake);
              want.changes.delete(wake);
              scope.removeEventListener('abort', wake);
            };
            const wake = () => {
              remove();
              resolve();
            };
            listeners.add(wake);
            want.changes.add(wake);
            scope.addEventListener('abort', wake, { once: true });
          });
        }
      },
      onChange(listener) {
        listeners.add(listener);
        return () => listeners.delete(listener);
      },
    },
    release: () => watch.release(),
  };
}

/**
 * One fixed namespace's announcement, watched with SUBSCRIBE_NAMESPACE on the namespace itself. Each change of the
 * namespace is counted, so a waiter compares what came after the moment it marked with {@link NamespaceWake.seen}.
 */
interface NamespaceWake {
  /** How many changes of the namespace the request has reported. */
  seen(): number;
  /** The count at the latest `announced`, while the namespace is announced; 0 when it is not. */
  announcedAt(): number;
  /** As {@link announcedAt}, but only for an `announced` that followed a withdrawal this request reported. */
  returnedAt(): number;
  /** Whether the watch ended: the relay refused or ended its request, or the connection closed. */
  failed(): boolean;
  /** Observe every change, the request's end included; returns the removal. */
  onChange(listener: () => void): () => void;
  close(): void;
}

/**
 * The connection's watch for the fixed `namespace`, opened on first use and closed a moment after its last user leaves.
 * It is served by the connection's discovery, so a root's discovery or a publishing-roots view over the namespace
 * serves it too.
 */
function namespaceWake(connection: Connection, namespace: string[]): { watch: NamespaceWake; release(): void } {
  const key = JSON.stringify(namespace);
  let entry = connection.wakes.get(key);
  if (!entry) {
    const forgetEnded = () => {
      if (connection.wakes.get(key) === entry) connection.wakes.delete(key);
    };
    // Throws when the connection's discovery is closed or cannot open a request.
    entry = Object.assign(openNamespaceWake(connection.discovery, namespace, forgetEnded), { users: 0 });
    connection.wakes.set(key, entry);
  }
  const watch = entry;
  // Used again: a keep-alive started by an earlier release no longer applies.
  clearTimeout(watch.linger);
  watch.linger = undefined;
  watch.users += 1;
  let released = false;
  return {
    watch,
    release() {
      if (released) return;
      released = true;
      watch.users -= 1;
      if (watch.users === 0) {
        // Kept a moment, as a root's discovery is, so the next done finds what it already saw.
        watch.linger = setTimeout(() => {
          watch.linger = undefined;
          if (watch.users === 0 && connection.wakes.get(key) === watch) {
            connection.wakes.delete(key);
            watch.close();
          }
        }, DISCOVERY_LINGER_MS);
      }
    },
  };
}

function openNamespaceWake(discovery: DiscoveryIndex, namespace: string[], onEnd: () => void): NamespaceWake {
  const listeners = new Set<() => void>();
  let seen = 0;
  let announcedAt = 0;
  let returnedAt = 0;
  let withdrawn = false;
  let ended = false;
  const notify = () => {
    for (const listener of [...listeners]) listener();
  };
  // Only the namespace itself; a deeper one is another publisher's.
  const isNamespace = (shown: string[]) => shown.length === namespace.length;
  const watch = discovery.watch(namespace, {
    onAnnounced(shown) {
      if (!isNamespace(shown)) return;
      seen += 1;
      announcedAt = seen;
      if (withdrawn) returnedAt = seen;
      notify();
    },
    onUnannounced(shown) {
      if (!isNamespace(shown)) return;
      seen += 1;
      announcedAt = 0;
      returnedAt = 0;
      withdrawn = true;
      notify();
    },
    onEnded() {
      // Refused or ended with the connection: the wants waiting on it back off.
      ended = true;
      onEnd();
      notify();
    },
  });
  // A request already open over the namespace shows it without an event: count that as a fresh request's first one.
  if (watch.namespaces().some(isNamespace)) {
    seen = 1;
    announcedAt = 1;
  }
  return {
    seen: () => seen,
    announcedAt: () => announcedAt,
    returnedAt: () => returnedAt,
    failed: () => ended,
    onChange(listener) {
      listeners.add(listener);
      return () => listeners.delete(listener);
    },
    close() {
      ended = true;
      watch.release();
    },
  };
}
