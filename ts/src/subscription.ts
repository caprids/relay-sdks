/**
 * The application's subscription (see CONTEXT.md): one SUBSCRIBE request from creation to its
 * terminal state, as distinct from demand, the relay's own subscription to a publisher.
 *
 * The module owns the core handle, the connection's closure observation and the terminal state, and
 * translates the core's callbacks into product events once. Its consumers are the callback form
 * (`RelaySubscriber.subscribe` with handlers) and the bounded events iterator; both attach through
 * {@link SubscriptionConsumer} and see the same events and the same ending. Its public face is
 * {@link RelaySubscription}: the core handle plus `subscribed` and `ended`, the readiness and
 * termination awaitables. The pre-acceptance `update()` queue lives here too, and so do the subscription's fills
 * (`fill()`), which end with it.
 */
import {
  encodeRequestUpdate,
  type FetchHandle,
  type FetchHandlers,
  type Goaway,
  isStreamFailure,
  type MessageParameters,
  type MoqtObject,
  type MoqtProtocolId,
  type PublishDone,
  REQUEST_ERROR_CODE,
  type RequestError,
  type SubscribeOk,
  type Subscription,
  type SubscriptionHandlers,
} from '@caprid/moq-core';
import { RelayError } from './errors.js';
import {
  type FillEnd,
  type FillOptions,
  type FillRange,
  type FillRun,
  fetchGroupByGroup,
  fillRequest,
  type RelayFill,
} from './fill.js';

/** Delivery order is callback arrival order, with no ordering guarantee across streams. */
export type SubscriptionEvent =
  | {
      /** The relay accepted the subscription (SUBSCRIBE_OK). */
      type: 'subscribed';
      /** The acceptance info `onSubscribed` receives. */
      value: SubscribeOk;
    }
  | {
      /** One object arrived, including an object that carries only a protocol status. */
      type: 'object';
      /** The object; its payload is uninterpreted bytes. */
      value: MoqtObject;
    }
  | {
      /** The publisher finished with the track (PUBLISH_DONE). Not an ending: trailing objects can follow. */
      type: 'publisherDone';
      /** The done's status, stream count and reason. */
      value: PublishDone;
    }
  | {
      /** A subgroup stream finished cleanly (FIN); only that subgroup ended. */
      type: 'subgroupEnd';
      /** Which subgroup ended. */
      value: {
        /** The group the subgroup belongs to. */
        groupId: number;
        /** The subgroup that ended. */
        subgroupId: number;
        /** Whether the subgroup's header marked it as holding the group's largest object. */
        endOfGroup: boolean;
      };
    }
  | {
      /** A subgroup stream was reset; objects from it may be missing. Delivery continues. */
      type: 'subgroupReset';
      /** Which group the reset stream carried, and why it failed. */
      value: {
        /** The group the reset subgroup belongs to. */
        groupId: number;
        /** The transport's stream error, as the runtime reported it. */
        error: unknown;
      };
    }
  | {
      /** The publisher changed subscription state on its own (PUBLISH_STATE_NOTIFY). */
      type: 'stateNotify';
      /** Only the parameters that changed. */
      value: MessageParameters;
    }
  | {
      /** The relay sent GOAWAY on this request. Informational; the SDK does not retry. */
      type: 'goaway';
      /** The relay's suggested new session URI (may be empty) and timeout. */
      value: Goaway;
    }
  | {
      /** The relay acknowledged an `update()` (REQUEST_OK). */
      type: 'updateOk';
      /** Always `undefined`; the acknowledgment carries nothing. */
      value: undefined;
    }
  | {
      /** One object a `fill()` delivered. */
      type: 'fillObject';
      /** The object; its payload is uninterpreted bytes. */
      value: MoqtObject;
    };

/**
 * The lifecycle name for how a subscription ended: `rejected` when the relay answered the request
 * with REQUEST_ERROR before accepting it (including the request timeout), `terminated` when an
 * accepted subscription can no longer deliver (the connection ended, or a REQUEST_ERROR arrived
 * after acceptance, which is how a refused `update()` is answered, issue #94) or when the connection
 * ended before any answer, and `cancelled` when the application cancelled it.
 */
export type SubscriptionEndKind = 'rejected' | 'terminated' | 'cancelled';

/**
 * How a subscription ended. `kind` is the lifecycle name; `cause` is what happened on the wire or
 * locally; `accepted` says whether SUBSCRIBE_OK had arrived; `error` is the REQUEST_ERROR, the
 * connection's failure (undefined after a clean shutdown), or the cancel reason.
 */
export type SubscriptionEnd =
  | {
      /** `rejected` before SUBSCRIBE_OK, `terminated` after it. */
      kind: 'rejected' | 'terminated';
      /** The relay answered with REQUEST_ERROR, or the request timed out or its stream failed. */
      cause: 'request-error';
      /** Whether SUBSCRIBE_OK had arrived. */
      accepted: boolean;
      /** The REQUEST_ERROR, with its numeric code and reason. */
      error: RequestError;
    }
  | {
      /** Always `terminated`, including when the connection ended before any answer. */
      kind: 'terminated';
      /** The connection ended, cleanly or not. */
      cause: 'connection-closed';
      /** Whether SUBSCRIBE_OK had arrived. */
      accepted: boolean;
      /** The connection's failure, or `undefined` after a clean shutdown. */
      error: unknown;
    }
  | {
      /** The subscription was cancelled locally. */
      kind: 'cancelled';
      /** `cancel()` ran, called directly or by an events iterator that closed, aborted or overflowed. */
      cause: 'cancelled';
      /** Whether SUBSCRIBE_OK had arrived. */
      accepted: boolean;
      /** The cancel reason, or `undefined` when none was given. */
      error: unknown;
    };

/** The handle `RelaySubscriber.subscribe()` returns: the core handle plus readiness, termination and fills. */
export interface RelaySubscription extends Subscription {
  /**
   * Settles when the relay answers. Resolves with the acceptance info `onSubscribed` receives.
   * Rejects with {@link SubscriptionRequestError} when the relay rejected the request or it timed
   * out, {@link SubscriptionConnectionClosedError} when the connection ended first, or the reason
   * given to `cancel()` (a `CLOSED` RelayError when none was given). Never rejects after acceptance.
   */
  readonly subscribed: Promise<SubscribeOk>;
  /**
   * Settles once, when the subscription can no longer deliver, with how it ended. Never rejects.
   * Publisher completion (`onPublisherDone`) is not an ending: trailing objects can still arrive,
   * and the request stays open until `cancel()` or the connection ends. Neither awaitable implies
   * exactly-once or gap-free delivery.
   */
  readonly ended: Promise<SubscriptionEnd>;
  /**
   * Ask the relay again for groups this subscription missed, while it keeps delivering: `range` names whole groups,
   * `startGroup` through `endGroup`. For completeness (a transcriber, a recording, an agent), not live playout: the
   * objects arrive late, as `onFillObject` (a `fillObject` event), never as `onObject`, and may repeat objects the
   * subscription delivered. The fill asks with standalone FETCHes beside the subscription (draft-22 §3.2), one per
   * group, at most `maxInFlight` at once, so whatever the relay answers the subscription is untouched; the returned
   * handle's `ended` says how the fill ended and lists every group that failed. Every open fill ends when the
   * subscription ends. Throws at once for invalid arguments, an ended subscription or a closed connection (`CLOSED`).
   */
  fill(range: FillRange, options?: FillOptions): RelayFill;
}

/** One consumer of a subscription: the handler object or an events iterator. */
export interface SubscriptionConsumer {
  /** One product event, delivered synchronously as the core delivers it. */
  event(event: SubscriptionEvent): void;
  /** The subscription ended; no event follows. Delivered once. */
  ended(end: SubscriptionEnd): void;
}

/** What the subscription borrows from the connection. */
export interface SubscriptionDependencies {
  /** The core session's subscribe, already bound to the track options. */
  subscribe(handlers: SubscriptionHandlers): Subscription;
  /** The core session's FETCH of the same track, with these parameters, for `fill()`. Throws `CLOSED` once the connection has closed. */
  fetch(parameters: MessageParameters, handlers: FetchHandlers): FetchHandle;
  /** The connection's negotiated MOQT version, which `update()` encodes for. */
  protocol: MoqtProtocolId;
  /**
   * Observe the connection's closure in the turn it happens, ahead of the request failures the
   * core synthesizes while tearing down. The returned function removes the observer.
   */
  observeClosed(observer: (error?: unknown) => void): () => void;
}

/**
 * How long a pre-acceptance stream failure waits for the transport to report closure before it is
 * recorded as a rejection. Chromium reports closure well under a millisecond after it fails the
 * stream (issue #102); this only bounds the wait on a connection that stays up.
 */
export const CLOSURE_GRACE_MS = 250;

/** The product subscription as its consumers see it: the public handle plus the attach point. */
export interface ProductSubscription extends RelaySubscription {
  /** Attach a consumer; one attached after the end is told the end at once. Returns the detach. */
  attach(consumer: SubscriptionConsumer): () => void;
  /** Whether SUBSCRIBE_OK has arrived. */
  readonly accepted: boolean;
  /** How the subscription ended, once it has. */
  readonly end: SubscriptionEnd | undefined;
}

/**
 * An events iterator's queue was full when another event arrived. Code `SUBSCRIPTION_OVERFLOW`, phase
 * `subscription`. The iterator discards its queue and cancels its subscription; it does not drop the
 * event and continue.
 */
export class SubscriptionOverflowError extends RelayError {
  /** `'SubscriptionOverflowError'`. */
  override readonly name = 'SubscriptionOverflowError';
  constructor() {
    super('SUBSCRIPTION_OVERFLOW', 'Subscription event buffer overflow', 'subscription');
  }
}

/**
 * The relay answered the subscription with REQUEST_ERROR, or the request timed out or failed before
 * acceptance. Code `SUBSCRIPTION_REQUEST_FAILED`, phase `subscription`; `message` is the REQUEST_ERROR's reason phrase.
 */
export class SubscriptionRequestError extends RelayError {
  /** `'SubscriptionRequestError'`. */
  override readonly name = 'SubscriptionRequestError';
  /** The MOQT REQUEST_ERROR as the callback form's `onError` receives it, with its numeric code. */
  readonly requestError: RequestError;

  /** @param requestError The REQUEST_ERROR to wrap. */
  constructor(requestError: RequestError) {
    super('SUBSCRIPTION_REQUEST_FAILED', requestError.reason, 'subscription');
    this.requestError = requestError;
  }
}

/**
 * The connection ended while the subscription was open, including a clean local close. Code `CLOSED`,
 * phase `connection`; `cause` is the connection's failure when there was one. Never a claim that
 * delivery drained.
 */
export class SubscriptionConnectionClosedError extends RelayError {
  /** `'SubscriptionConnectionClosedError'`. */
  override readonly name = 'SubscriptionConnectionClosedError';
  /** @param cause The connection's failure, if any. */
  constructor(cause?: unknown) {
    super('CLOSED', 'Connection closed; subscription delivery ended without a drain guarantee', 'connection', {
      cause,
    });
  }
}

/** The error `subscribed` rejects with for an ending that came before acceptance. */
export function endError(end: SubscriptionEnd): unknown {
  switch (end.cause) {
    case 'request-error':
      return new SubscriptionRequestError(end.error);
    case 'connection-closed':
      return new SubscriptionConnectionClosedError(end.error);
    case 'cancelled':
      // Any reason the caller gave stands, null included; only an omitted one gets the default.
      return end.error === undefined
        ? new RelayError('CLOSED', 'Subscription was cancelled before the relay answered', 'subscription')
        : end.error;
  }
}

/**
 * Snapshot one product callback and hold it to the synchronous callback policy: an async function
 * is refused before any request is sent, and a returned promise is observed and diagnosed once,
 * never awaited by delivery. Mirrors the core's own guard, which now only sees this module's lambdas.
 */
export function synchronousCallback(
  name: string,
  callback: (...args: never[]) => unknown,
  receiver: unknown,
): (...args: unknown[]) => void {
  if (Object.prototype.toString.call(callback) === '[object AsyncFunction]') {
    throw new TypeError(`${name} must be synchronous; use Relay subscribeEvents() for async consumption`);
  }
  let reported = false;
  return (...args) => {
    const returned: unknown = Reflect.apply(callback, receiver, args);
    if (
      returned &&
      (typeof returned === 'object' || typeof returned === 'function') &&
      'then' in returned &&
      typeof returned.then === 'function'
    ) {
      // JS promises cannot be cancelled. Observe failures without serializing delivery.
      void Promise.resolve(returned).catch(() => {});
      if (!reported) {
        reported = true;
        // biome-ignore lint/suspicious/noConsole: public diagnostic for unsupported async callbacks
        console.error(
          new TypeError(`${name} returned a promise; callbacks must be synchronous; use Relay subscribeEvents()`),
        );
      }
    }
  };
}

/**
 * How many `update()` calls may wait for SUBSCRIBE_OK. REQUEST_UPDATE is legal only on an accepted
 * subscription (draft-ietf-moq-transport-22 §3.1), so earlier updates queue here in order.
 */
export const UPDATE_QUEUE_BOUND = 8;

export function createSubscription(
  deps: SubscriptionDependencies,
  initial: readonly SubscriptionConsumer[] = [],
): ProductSubscription {
  const consumers = new Set(initial);
  let accepted = false;
  let end: SubscriptionEnd | undefined;
  let core: Subscription | undefined;
  let removeClosed: () => void = () => {};
  let cancelGrace: () => void = () => {};
  const queuedUpdates: MessageParameters[] = [];
  /** Fills still open, each settled once with how it ended. */
  const fills = new Map<FillRun, (end: FillEnd) => void>();

  let resolveSubscribed!: (info: SubscribeOk) => void;
  let rejectSubscribed!: (error: unknown) => void;
  let resolveEnded!: (end: SubscriptionEnd) => void;
  const subscribed = new Promise<SubscribeOk>((resolve, reject) => {
    resolveSubscribed = resolve;
    rejectSubscribed = reject;
  });
  // Nobody may await readiness; a rejection must not surface as an unhandled rejection.
  void subscribed.catch(() => {});
  const ended = new Promise<SubscriptionEnd>((resolve) => {
    resolveEnded = resolve;
  });

  const finish = (next: SubscriptionEnd) => {
    if (end) return;
    end = next;
    queuedUpdates.length = 0;
    removeClosed();
    cancelGrace();
    if (!accepted) rejectSubscribed(endError(next));
    // A fill belongs to its subscription: each one still open ends with it.
    for (const [run, settle] of [...fills]) {
      run.stop(next.error);
      settle({
        kind: 'failed',
        cause: 'subscription-ended',
        end: next,
        objects: run.objects,
        failedGroups: run.failedGroups,
      });
    }
    resolveEnded(next);
    // Every ending cancels the core handle: after a REQUEST_ERROR or closure the core has already
    // dropped the request, and cancelling then is harmless; after a local cancel it is the point.
    core?.cancel(next.error);
    const consumersToTell = [...consumers];
    consumers.clear();
    for (const consumer of consumersToTell) {
      try {
        consumer.ended(next);
      } catch (error) {
        // biome-ignore lint/suspicious/noConsole: the application's handler failed and has no caller to report to
        console.error(new Error('A consumer threw on ending; the subscription ends regardless', { cause: error }));
      }
    }
  };
  const failRequest = (error: RequestError) => {
    if (accepted) {
      finish({ kind: 'terminated', cause: 'request-error', accepted: true, error });
      return;
    }
    const reject = () => {
      if (ending()) return;
      try {
        finish({ kind: 'rejected', cause: 'request-error', accepted: false, error });
      } catch {
        // finish() contains a throwing consumer itself. This catches anything else it throws, which
        // would otherwise escape the microtask.
      }
    };
    // The core fails a pending request before it reports the closure that killed it, in the same
    // turn. Hold the failure until the turn ends, so a closure that follows is the ending this
    // subscription describes; a genuine rejection is recorded one microtask later.
    if (!isStreamFailure(error) || error.errorCode === REQUEST_ERROR_CODE.TIMEOUT) {
      queueMicrotask(reject);
      return;
    }
    // A stream that failed without a REQUEST_ERROR may be the first sign of a lost transport: a
    // browser can fail the stream tasks before `closed` settles. The session reports the closure
    // from its own reaction to `closed`, through the observer this subscription already holds, so
    // leave the ending to that unless the connection is still up once the grace has passed. Any
    // ending clears the timer, so nothing outlives the subscription.
    const grace = setTimeout(reject, CLOSURE_GRACE_MS);
    cancelGrace = () => clearTimeout(grace);
  };
  const connectionClosed = (error: unknown) =>
    finish({ kind: 'terminated', cause: 'connection-closed', accepted, error });
  const cancelWith = (error: unknown) => finish({ kind: 'cancelled', cause: 'cancelled', accepted, error });

  const deliver = (event: SubscriptionEvent) => {
    if (end) return;
    if (event.type === 'subscribed') {
      accepted = true;
      resolveSubscribed(event.value);
      // Now Established: the updates that waited go out in order, before consumers hear of it.
      try {
        for (const parameters of queuedUpdates.splice(0)) core?.update(parameters);
      } catch (error) {
        // Enqueue-time validation encoded each update with this request's id, so a throw here is
        // a core fault. Escaping into the core, it would only be logged and leave the update unsent;
        // end the subscription loudly instead. Readiness settled first, so a caller
        // awaiting it sees the acceptance and then this ending.
        cancelWith(error);
        return;
      }
    }
    for (const consumer of [...consumers]) {
      try {
        consumer.event(event);
      } catch (error) {
        // biome-ignore lint/suspicious/noConsole: the application's handler failed and has no caller to report to
        console.error(
          new Error('A consumer threw during delivery; the subscription delivers regardless', { cause: error }),
        );
      }
    }
  };
  /** Read through a call: the core's callbacks can end the subscription inside deps.subscribe(). */
  const ending = (): SubscriptionEnd | undefined => end;
  const handle = (): Subscription => {
    if (core) return core;
    const now = ending();
    throw now?.error instanceof Error
      ? now.error
      : new RelayError('CLOSED', 'Subscription ended before its request was sent', 'subscription');
  };

  /** Start one checked fill; its objects reach the consumers as `fillObject` events. */
  const startFill = (request: ReturnType<typeof fillRequest>): RelayFill => {
    let resolveFill!: (end: FillEnd) => void;
    const fillEnded = new Promise<FillEnd>((resolve) => {
      resolveFill = resolve;
    });
    let settled = false;
    const settle = (fillEnd: FillEnd) => {
      if (settled) return;
      settled = true;
      fills.delete(run);
      resolveFill(fillEnd);
    };
    const run: FillRun = fetchGroupByGroup(
      request,
      { fetch: deps.fetch, deliver: (value) => deliver({ type: 'fillObject', value }) },
      settle,
    );
    // Owned before it starts: a callback inside start() can end the subscription, which ends the fill.
    fills.set(run, settle);
    try {
      run.start();
    } catch (error) {
      // The first FETCH could not be sent (CLOSED on a closed connection): nothing was sent.
      fills.delete(run);
      throw error;
    }
    return {
      via: request.via,
      range: Object.freeze({ ...request.range }),
      ended: fillEnded,
      cancel(reason) {
        if (settled) return;
        run.stop(reason);
        settle({ kind: 'cancelled', error: reason, objects: run.objects, failedGroups: run.failedGroups });
      },
    };
  };

  removeClosed = deps.observeClosed(connectionClosed);
  if (!end) {
    try {
      core = deps.subscribe({
        onOk: (value) => deliver({ type: 'subscribed', value }),
        onObject: (value) => deliver({ type: 'object', value }),
        onDone: (value) => deliver({ type: 'publisherDone', value }),
        onSubgroupEnd: (value) => deliver({ type: 'subgroupEnd', value }),
        onSubgroupReset: (value) => deliver({ type: 'subgroupReset', value }),
        onStateNotify: (value) => deliver({ type: 'stateNotify', value }),
        onGoaway: (value) => deliver({ type: 'goaway', value }),
        onUpdateOk: () => deliver({ type: 'updateOk', value: undefined }),
        onError: failRequest,
      });
    } catch (error) {
      cancelWith(error);
      throw error;
    }
    // A source may end the subscription synchronously during subscribe(), through a closure
    // observer it invokes at once; the handle did not exist when the ending was recorded, so
    // cancel it now. A request failure delivered that early is held until the turn ends and
    // cancels the handle then.
    const endedDuringSubscribe = ending();
    if (endedDuringSubscribe) core.cancel(endedDuringSubscribe.error);
  }

  return {
    subscribed,
    ended,
    get requestId() {
      return handle().requestId;
    },
    update(parameters) {
      if (ending()) {
        throw new RelayError(
          'CLOSED',
          'Subscription has ended; open a new one to change what you receive',
          'subscription',
        );
      }
      if (accepted) {
        handle().update(parameters);
        return;
      }
      if (queuedUpdates.length >= UPDATE_QUEUE_BOUND) {
        throw new RelayError(
          'UPDATE_QUEUE_FULL',
          `More than ${UPDATE_QUEUE_BOUND} updates are waiting for the subscription to be accepted; await onSubscribed before updating again`,
          'subscription',
        );
      }
      // A malformed or oversize update must fail here, where the caller can see it, not during the
      // flush on SUBSCRIBE_OK, so it is encoded exactly as the flush will encode it. The queue
      // holds a snapshot, so later mutation of the caller's object cannot change what is sent, as
      // an immediate send would have serialized it at once.
      encodeRequestUpdate(handle().requestId, parameters, deps.protocol);
      queuedUpdates.push(structuredClone(parameters));
    },
    fill(range, options) {
      // Arguments before state, as on every entry point.
      const request = fillRequest(range, options);
      if (ending()) {
        throw new RelayError('CLOSED', 'Subscription has ended; open a new one and fill on it', 'subscription');
      }
      return startFill(request);
    },
    cancel(reason) {
      cancelWith(reason);
    },
    attach(consumer) {
      if (end) {
        consumer.ended(end);
        return () => {};
      }
      consumers.add(consumer);
      return () => {
        consumers.delete(consumer);
      };
    },
    get accepted() {
      return accepted;
    },
    get end() {
      return end;
    },
  };
}
