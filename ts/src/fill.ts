/**
 * A fill: groups a subscription missed, asked for again with standalone FETCHes while the subscription keeps
 * delivering (draft-ietf-moq-transport-22 §3.2). The public shapes, their argument checks, and how a fill asks the
 * relay: one FETCH per group, a few at a time. The subscription module owns the fill's lifetime, which ends with it.
 */
import type {
  FetchHandle,
  FetchHandlers,
  FetchStreamEntry,
  MessageParameters,
  MoqtObject,
  RequestError,
} from '@caprid/moq-core';
import type { SubscriptionEnd } from './subscription.js';

/** Which groups a fill asks for: `startGroup` through `endGroup`, both included, every object of each. */
export interface FillRange {
  /** The first group, a non-negative integer. */
  startGroup: number;
  /** The last group, at or after `startGroup`. */
  endGroup: number;
}

/** How a fill asks the relay for its groups: standalone FETCHes beside the subscription, the only way. */
export type FillVia = 'fetch';

/** SUBSCRIBER_PRIORITY a fill's FETCHes carry unless asked otherwise: the lowest, so live objects go first. */
export const FILL_DEFAULT_PRIORITY = 255;

/** How many of a fill's FETCHes are open at once unless asked otherwise. */
export const FILL_DEFAULT_MAX_IN_FLIGHT = 8;

/** Options for `RelaySubscription.fill` and `SupervisedSubscriber.fill`. */
export interface FillOptions {
  /** How the fill is asked for. `'fetch'`, the only value and the default: standalone FETCHes (draft-22 §3.2). */
  via?: FillVia;
  /**
   * SUBSCRIBER_PRIORITY for the fill's FETCHes, 0 (most urgent) to 255. Default 255, the lowest, so a relay that ranks
   * FETCH streams against live ones by subscriber priority sends the live objects first. moq-relay 0.17.11 does not
   * rank them that way yet (moq-dev/moq#5470 is unreleased), so there the priority has no effect.
   */
  priority?: number;
  /**
   * FILL_TIMEOUT (§9.20.5), in milliseconds: how long a relay waits for objects it does not hold before reporting them
   * missing. 0 asks only for what it holds now; omitted, the relay picks.
   */
  fillTimeoutMs?: number;
  /**
   * How many of the fill's FETCHes may be open at once, a positive integer. Default 8. The fill asks for one group per
   * FETCH, so a range longer than this waits for earlier groups to finish. Raising it fetches a long gap sooner, as a
   * burst the relay serves beside the live subscription, and every group the relay no longer caches costs it a fetch
   * from upstream.
   */
  maxInFlight?: number;
}

/** One group of a fill that failed, and why. */
export type FillGroupFailure =
  | {
      /** The group. */
      group: number;
      /** The relay refused its FETCH, or the request timed out or failed before an answer. */
      cause: 'request-error';
      /** The REQUEST_ERROR, with its numeric code and reason. */
      error: RequestError;
    }
  | {
      /** The group. */
      group: number;
      /** The relay reset its FETCH's stream, or the stream failed: the rest of the group is missing. */
      cause: 'reset';
      /** The transport's stream error. */
      error: unknown;
    }
  | {
      /** The group. */
      group: number;
      /** Its FETCH could not be sent: the connection was closing. */
      cause: 'not-sent';
      /** Why the send threw. */
      error: unknown;
    };

/**
 * How a fill ended. `objects` counts the objects it delivered (`onFillObject`). `failedGroups` lists every group whose
 * FETCH failed, in the order they failed: a failed group does not stop the others. `complete` says every group's FETCH
 * finished: every object the relay could serve was delivered, which can be fewer than the range holds (a relay skips
 * objects it no longer has). `failed` with cause `groups` says every group was asked for and at least one failed;
 * with cause `subscription-ended`, the subscription the fill belongs to ended first. `cancelled` follows the fill's
 * own `cancel()`. Groups not yet asked for when a fill stops are in no list.
 */
export type FillEnd =
  | {
      /** Every group's FETCH finished. */
      kind: 'complete';
      /** Objects delivered. */
      objects: number;
      /** Always empty. */
      failedGroups: readonly FillGroupFailure[];
    }
  | {
      /** Every group was asked for, and at least one failed. */
      kind: 'failed';
      /** Why it failed. */
      cause: 'groups';
      /** Objects delivered. */
      objects: number;
      /** The groups that failed, at least one. */
      failedGroups: readonly FillGroupFailure[];
    }
  | {
      /** The subscription the fill belongs to ended first. */
      kind: 'failed';
      /** Why it failed. */
      cause: 'subscription-ended';
      /** How the subscription ended. */
      end: SubscriptionEnd;
      /** Objects delivered before it ended. */
      objects: number;
      /** The groups that had failed by then. */
      failedGroups: readonly FillGroupFailure[];
    }
  | {
      /** `cancel()` ran. */
      kind: 'cancelled';
      /** The cancel reason, or `undefined`. */
      error: unknown;
      /** Objects delivered before the cancel. */
      objects: number;
      /** The groups that had failed by then. */
      failedGroups: readonly FillGroupFailure[];
    };

/** A fill in progress, returned by `RelaySubscription.fill` and `SupervisedSubscriber.fill`. */
export interface RelayFill {
  /** How it was asked for. */
  readonly via: FillVia;
  /** The groups it asked for. */
  readonly range: Readonly<FillRange>;
  /** Settles once, with how the fill ended. Never rejects. */
  readonly ended: Promise<FillEnd>;
  /** Stop the fill: no further objects, and `ended` resolves `cancelled`. The subscription carries on. Idempotent. */
  cancel(reason?: unknown): void;
}

/** A fill's checked arguments. */
export interface FillRequest {
  range: FillRange;
  via: FillVia;
  priority: number;
  fillTimeoutMs: number | undefined;
  maxInFlight: number;
}

function groupNumber(name: string, value: unknown): number {
  if (typeof value !== 'number') throw new TypeError(`${name} must be a number`);
  if (!Number.isSafeInteger(value) || value < 0) throw new RangeError(`${name} must be a non-negative integer`);
  return value;
}

/** Check a fill's range and options and copy them; nothing is read from the arguments afterwards. */
export function fillRequest(range: unknown, options: unknown = {}): FillRequest {
  if (typeof range !== 'object' || range === null) throw new TypeError('fill takes a range { startGroup, endGroup }');
  const { startGroup: start, endGroup: end } = range as Partial<FillRange>;
  const startGroup = groupNumber('startGroup', start);
  const endGroup = groupNumber('endGroup', end);
  if (endGroup < startGroup) throw new RangeError('endGroup must not be before startGroup');
  if (typeof options !== 'object' || options === null) throw new TypeError('fill options must be an object');
  const {
    via = 'fetch',
    priority = FILL_DEFAULT_PRIORITY,
    fillTimeoutMs,
    maxInFlight = FILL_DEFAULT_MAX_IN_FLIGHT,
  } = options as FillOptions;
  if (via !== 'fetch') throw new TypeError("via must be 'fetch'");
  if (typeof priority !== 'number') throw new TypeError('priority must be a number');
  if (!Number.isInteger(priority) || priority < 0 || priority > 255) {
    throw new RangeError('priority must be an integer from 0 to 255');
  }
  if (fillTimeoutMs !== undefined) {
    if (typeof fillTimeoutMs !== 'number') throw new TypeError('fillTimeoutMs must be a number of milliseconds');
    if (!Number.isSafeInteger(fillTimeoutMs) || fillTimeoutMs < 0) {
      throw new RangeError('fillTimeoutMs must be a non-negative integer number of milliseconds');
    }
  }
  if (typeof maxInFlight !== 'number') throw new TypeError('maxInFlight must be a number');
  if (!Number.isSafeInteger(maxInFlight) || maxInFlight < 1) {
    throw new RangeError('maxInFlight must be a positive integer');
  }
  return { range: { startGroup, endGroup }, via, priority, fillTimeoutMs, maxInFlight };
}

/** A fetch-stream object as the object the handlers receive. */
export function fillObject(entry: Extract<FetchStreamEntry, { kind: 'object' }>): MoqtObject {
  return {
    groupId: entry.groupId,
    objectId: entry.objectId,
    subgroupId: entry.subgroupId ?? 0,
    priority: entry.priority,
    status: 'normal',
    properties: entry.properties,
    payload: entry.payload,
  };
}

/** What a fill's strategy needs from its subscription. */
export interface FillIo {
  /** A FETCH of the subscription's track with these parameters. Throws `CLOSED` once the connection has closed. */
  fetch(parameters: MessageParameters, handlers: FetchHandlers): FetchHandle;
  /** Hand one fetched object to the subscription's consumers. */
  deliver(object: MoqtObject): void;
}

/** A fill's requests while they run. */
export interface FillRun {
  /**
   * Send the first FETCHes. Throws, having sent nothing, when the first one cannot be sent. Callbacks may run inside
   * it, `stop()` included, so the run's owner holds it before it starts.
   */
  start(): void;
  /** Objects delivered so far. */
  readonly objects: number;
  /** Groups failed so far. */
  readonly failedGroups: readonly FillGroupFailure[];
  /** Cancel every open FETCH and send no more; `onDone` is not called. Idempotent. */
  stop(reason?: unknown): void;
}

/**
 * Ask for a fill's range one FETCH per group, ascending, with at most `maxInFlight` open at once, from `start()`;
 * `onDone` hears how it ended once every group has finished or failed, and never after `stop()`.
 *
 * This is the fill's only strategy, because moq-relay through 0.17.11 serves one group per FETCH and refuses a
 * longer range on purpose. A relay that serves a range in one request (moq-dev main's multi-group FETCH,
 * moq-dev/moq#6724, or FILL_PARAMETERS on the subscription, #6815) could get one range request first, falling back to
 * this on its refusal: a second strategy behind the same `FillRun`, with no change to the public API.
 */
export function fetchGroupByGroup(request: FillRequest, io: FillIo, onDone: (end: FillEnd) => void): FillRun {
  const { range, priority, fillTimeoutMs, maxInFlight } = request;
  const open = new Set<FetchHandle>();
  const failedGroups: FillGroupFailure[] = [];
  let next = range.startGroup;
  let inFlight = 0;
  let objects = 0;
  let stopped = false;
  let stopReason: unknown;
  let launching = false;

  const parameters = (group: number): MessageParameters => ({
    locationFilter: { type: 'absolute', start: { group, object: 0 }, endGroupDelta: 0 },
    groupOrder: 'ascending',
    subscriberPriority: priority,
    ...(fillTimeoutMs === undefined ? {} : { fillTimeout: fillTimeoutMs }),
  });

  const startGroup = (group: number): void => {
    let settled = false;
    let handle: FetchHandle | undefined;
    const settle = (failure?: FillGroupFailure) => {
      if (settled) return;
      settled = true;
      inFlight -= 1;
      if (handle) open.delete(handle);
      if (stopped) return;
      if (failure) failedGroups.push(failure);
      advance();
    };
    inFlight += 1;
    handle = io.fetch(parameters(group), {
      onEntry: (entry) => {
        // End-of-range markers name what the relay could not send; only objects are delivered.
        if (stopped || settled || entry.kind !== 'object') return;
        objects += 1;
        io.deliver(fillObject(entry));
      },
      onEnd: () => settle(),
      onReset: ({ error }) => settle({ group, cause: 'reset', error }),
      onError: (error) => settle({ group, cause: 'request-error', error }),
    });
    if (settled) return;
    // Stopped by a callback that ran while this FETCH was being sent: `stop()` could not reach it.
    if (stopped) handle.cancel(stopReason);
    else open.add(handle);
  };

  /** Send what the window allows, then report the end once nothing is left to send or open. */
  const advance = (): void => {
    // A FETCH that settles inside its own send re-enters here; the outer loop sends the rest.
    if (launching) return;
    launching = true;
    try {
      while (!stopped && inFlight < maxInFlight && next <= range.endGroup) {
        const group = next;
        next += 1;
        try {
          startGroup(group);
        } catch (error) {
          inFlight -= 1;
          // The first FETCH failing to send fails the call itself, with nothing sent.
          if (group === range.startGroup) throw error;
          failedGroups.push({ group, cause: 'not-sent', error });
        }
      }
    } finally {
      launching = false;
    }
    if (stopped || inFlight > 0 || next <= range.endGroup) return;
    stopped = true;
    onDone(
      failedGroups.length === 0
        ? { kind: 'complete', objects, failedGroups: [] }
        : { kind: 'failed', cause: 'groups', objects, failedGroups: [...failedGroups] },
    );
  };

  return {
    start: advance,
    get objects() {
      return objects;
    },
    get failedGroups() {
      return [...failedGroups];
    },
    stop(reason) {
      if (stopped) return;
      stopped = true;
      stopReason = reason;
      for (const handle of [...open]) handle.cancel(reason);
      open.clear();
    },
  };
}
