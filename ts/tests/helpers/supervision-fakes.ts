/**
 * Scripted connections for the supervisor tests: each fake stands in for one `connectRelayPublisher` or
 * `connectRelaySubscriber` result, and the test drives what the relay would do to it.
 */
import type { MoqtObject, RequestError, SubscribeOk } from '../../packages/moq-core/src/index.js';
import type {
  RelaySubscriber,
  RelaySubscriptionHandlers,
  RelayTrackOptions,
  RelayTypedTrackOptions,
} from '../../src/connect.js';
import type { TransportFraming } from '../../src/connect-session.js';
import { RelayError } from '../../src/errors.js';
import type { NamespaceEvent } from '../../src/namespace-events.js';
import type { RegisterTrackOptions, RelayPublication, RelayPublisher, RelayTrackWriter } from '../../src/publish.js';
import {
  type RelaySubscription,
  SubscriptionConnectionClosedError,
  type SubscriptionEnd,
} from '../../src/subscription.js';
import { typedRegister } from '../../src/typed-track.js';
import { CALL_STARTED_AT, type CallStarted } from '../../src/write-slot.js';

export function deferred<T = void>() {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

/** Poll until `predicate` holds, failing after `timeoutMs` (a second by default). */
export async function until(predicate: () => boolean, label = 'condition', timeoutMs = 1_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error(`Timed out waiting for ${label}`);
    await new Promise((resolve) => setTimeout(resolve, 1));
  }
}

export interface FakeTrack {
  options: RegisterTrackOptions;
  writer: RelayTrackWriter;
  writes: Uint8Array[];
  /** The properties of each group's first object, in the order the groups opened. */
  groupProperties: unknown[];
  /** When each supervised write or openGroup said the application made its call, from its internal option. */
  started: (number | undefined)[];
  /** Make the next write fail with this error instead of succeeding. */
  failNext?: unknown;
  setDemand(value: boolean): void;
  closed: boolean;
  /** Set once the writer was aborted rather than closed: the reason it was given, or `null` without one. */
  aborted?: unknown;
  /** Close every open group the way the primitive does when the relay resets demand: no wrapper method runs. */
  resetGroups(): void;
}

export interface FakePublisher extends RelayPublisher {
  expiresAt: Date | undefined;
  /** Set before the connection is handed to the supervisor; `'webtransport'` by default. */
  framing: TransportFraming;
  namespace: string[];
  tracks: Map<string, FakeTrack>;
  /** The connection ends, with `error` or cleanly. */
  end(error?: unknown): void;
  closeCalls: number;
}

export function fakePublisher(
  namespace: string[],
  expiresAt?: Date,
  framing: TransportFraming = 'webtransport',
): FakePublisher {
  const ended = deferred<{ error?: unknown }>();
  let isEnded = false;
  const tracks = new Map<string, FakeTrack>();
  const publisher: FakePublisher = {
    namespace,
    expiresAt,
    framing,
    tracks,
    closeCalls: 0,
    registerStoredTrack() {
      throw new Error('the supervision fakes serve no stored tracks');
    },
    serveNamespace() {
      throw new Error('the supervision fakes serve no namespaces');
    },
    announced: Promise.resolve(),
    closed: ended.promise,
    end(error) {
      if (isEnded) return;
      isEnded = true;
      for (const track of tracks.values()) track.closed = true;
      ended.resolve(error === undefined ? {} : { error });
    },
    async close() {
      publisher.closeCalls += 1;
      publisher.end();
    },
    [Symbol.asyncDispose]: () => publisher.close(),
    registerTrack: typedRegister((options) => {
      if (isEnded) throw new RelayError('CLOSED', 'Relay publisher is closed', 'connection');
      if (tracks.has(options.track)) throw new RangeError('Track name is already registered');
      const listeners = new Set<(value: boolean | undefined) => void>();
      const resets = new Set<() => void>();
      let demand = false;
      const track: FakeTrack = {
        options,
        writes: [],
        groupProperties: [],
        started: [],
        closed: false,
        resetGroups() {
          for (const reset of resets) reset();
        },
        setDemand(value) {
          demand = value;
          for (const listener of listeners) listener(value);
        },
        writer: {
          get hasDemand() {
            return demand && !track.closed;
          },
          get closed() {
            return track.closed;
          },
          demandChanges() {
            const queue: boolean[] = [demand];
            let wake: (() => void) | undefined;
            let done = false;
            const listener = (value: boolean | undefined) => {
              if (value === undefined) done = true;
              else queue.push(value);
              wake?.();
            };
            listeners.add(listener);
            void ended.promise.then(() => listener(undefined));
            const iterator: AsyncIterableIterator<boolean> = {
              async next() {
                while (queue.length === 0 && !done) await new Promise<void>((resolve) => (wake = resolve));
                const value = queue.shift();
                if (value === undefined) return { done: true, value: undefined };
                return { done: false, value };
              },
              async return() {
                done = true;
                listeners.delete(listener);
                return { done: true, value: undefined };
              },
              [Symbol.asyncIterator]: () => iterator,
            };
            return iterator;
          },
          async write(payload, writeOptions) {
            track.started.push((writeOptions as CallStarted | undefined)?.[CALL_STARTED_AT]);
            if (track.closed) throw new RelayError('CLOSED', 'Published track is closed', 'waiting-for-demand');
            if (track.failNext !== undefined) {
              const error = track.failNext;
              track.failNext = undefined;
              throw error;
            }
            track.writes.push(new Uint8Array(payload.buffer, payload.byteOffset, payload.byteLength).slice());
          },
          async writeText(text) {
            await track.writer.write(new TextEncoder().encode(text));
          },
          async writeJSON(value) {
            await track.writer.writeText(JSON.stringify(value));
          },
          async openGroup(groupOptions?: { payload?: ArrayBufferView; properties?: unknown; signal?: AbortSignal }) {
            track.started.push((groupOptions as CallStarted | undefined)?.[CALL_STARTED_AT]);
            if (track.closed) throw new RelayError('CLOSED', 'Published track is closed', 'waiting-for-demand');
            track.groupProperties.push(groupOptions?.properties);
            // As the SDK does: a first object goes with the open.
            const first = groupOptions?.payload;
            if (first) track.writes.push(new Uint8Array(first.buffer, first.byteOffset, first.byteLength).slice());
            let closed = false;
            groupOptions?.signal?.addEventListener('abort', () => {
              closed = true;
            });
            resets.add(() => {
              closed = true;
            });
            const group = {
              groupId: track.writes.length,
              namespace,
              objectCount: 0,
              get closed() {
                return closed || track.closed;
              },
              async write(payload: Uint8Array) {
                if (group.closed) throw new RelayError('CLOSED', 'Group is closed', 'writing');
                track.writes.push(new Uint8Array(payload.buffer, payload.byteOffset, payload.byteLength).slice());
              },
              async writeText(text: string) {
                await group.write(new TextEncoder().encode(text));
              },
              async writeJSON(value: unknown) {
                await group.writeText(JSON.stringify(value));
              },
              async close() {
                if (track.closed) throw new RelayError('CLOSED', 'Published track is closed', 'closing');
                if (track.failNext !== undefined) {
                  const error = track.failNext;
                  track.failNext = undefined;
                  throw error;
                }
                closed = true;
              },
              abort() {
                closed = true;
              },
            };
            return group as never;
          },
          close() {
            track.closed = true;
            for (const listener of listeners) listener(undefined);
          },
          abort(reason?: unknown) {
            if (track.closed) return;
            track.aborted = reason ?? null;
            track.writer.close();
          },
        },
      };
      tracks.set(options.track, track);
      return track.writer;
    }),
  };
  return publisher;
}

export interface FakeSubscription {
  options: RelayTrackOptions;
  handlers: RelaySubscriptionHandlers;
  cancelled: boolean;
  accept(info?: Partial<SubscribeOk>): void;
  reject(error: RequestError): void;
  object(groupId: number, objectId?: number): void;
  done(): void;
  /** The relay ends the accepted subscription with REQUEST_ERROR. */
  terminate(error: RequestError): void;
  /** Each `fill()` made on it: the test delivers its objects and ends it. */
  fills: FakeFill[];
}

export interface FakeFill {
  range: { startGroup: number; endGroup: number };
  options: { via?: string; priority?: number; maxInFlight?: number } | undefined;
  cancelled: boolean;
  /** Deliver one filled object in `groupId`. */
  object(groupId: number): void;
  /** Settle the fill's `ended` with this value. */
  end(value: unknown): void;
}

export interface FakeSubscriber extends RelaySubscriber {
  expiresAt: Date | undefined;
  /** Set before the connection is handed to the supervisor; `'webtransport'` by default. */
  framing: TransportFraming;
  subscriptions: FakeSubscription[];
  discoveries: { prefix: string[]; push(event: NamespaceEvent): void; fail(error: unknown): void; closed: boolean }[];
  end(error?: unknown): void;
}

export function fakeSubscriber(expiresAt?: Date, framing: TransportFraming = 'webtransport'): FakeSubscriber {
  const ended = deferred<{ error?: unknown }>();
  let isEnded = false;
  const closers = new Set<(error?: unknown) => void>();
  const fake: FakeSubscriber = {
    subscriptions: [],
    discoveries: [],
    expiresAt,
    framing,
    maxAgeSupported: false,
    closed: ended.promise,
    trackSource: undefined as never,
    end(error) {
      if (isEnded) return;
      isEnded = true;
      for (const close of [...closers]) close(error);
      ended.resolve(error === undefined ? {} : { error });
    },
    close() {
      fake.end();
    },
    [Symbol.dispose]: () => fake.close(),
    // The supervisors subscribe by track name; a typed track's handlers are folded into plain ones before this.
    subscribe(options: RelayTrackOptions | RelayTypedTrackOptions<unknown>, handlers: RelaySubscriptionHandlers = {}) {
      if (isEnded) throw new RelayError('CLOSED', 'Relay connection is closed', 'connection');
      const subscribed = deferred<SubscribeOk>();
      const endedSub = deferred<SubscriptionEnd>();
      void subscribed.promise.catch(() => {});
      let accepted = false;
      let over = false;
      let recorded: SubscriptionEnd | undefined;
      const finish = (end: SubscriptionEnd) => {
        if (over) return;
        over = true;
        recorded = end;
        closers.delete(onClose);
        endedSub.resolve(end);
      };
      const onClose = (error?: unknown) => {
        if (!accepted) subscribed.reject(new RelayError('CLOSED', 'closed', 'connection'));
        finish({ kind: 'terminated', cause: 'connection-closed', accepted, error });
      };
      closers.add(onClose);
      const record: FakeSubscription = {
        options: options as RelayTrackOptions,
        handlers,
        cancelled: false,
        fills: [],
        accept(info = {}) {
          accepted = true;
          const ok = { trackAlias: 1, parameters: {}, trackProperties: [], ...info } as SubscribeOk;
          subscribed.resolve(ok);
          handlers.onSubscribed?.(ok);
        },
        reject(error) {
          handlers.onError?.(error);
          subscribed.reject(Object.assign(new Error(error.reason), { requestError: error }));
          finish({ kind: 'rejected', cause: 'request-error', accepted: false, error });
        },
        object(groupId, objectId = 0) {
          if (over) return;
          handlers.onObject?.({
            groupId,
            objectId,
            status: 'normal',
            payload: new Uint8Array([groupId]),
          } as MoqtObject);
        },
        done() {
          handlers.onPublisherDone?.({ statusCode: 2, streamCount: 0, reason: 'track ended' } as never);
        },
        terminate(error) {
          finish({ kind: 'terminated', cause: 'request-error', accepted: true, error });
        },
      };
      fake.subscriptions.push(record);
      const subscription = {
        subscribed: subscribed.promise,
        ended: endedSub.promise,
        // As on a product subscription, the ending is readable at once; `ended` settles a turn later.
        get end() {
          return recorded;
        },
        cancel(reason?: unknown) {
          record.cancelled = true;
          finish({ kind: 'cancelled', cause: 'cancelled', accepted, error: reason });
        },
        update() {},
        fill(range: { startGroup: number; endGroup: number }, fillOptions?: FakeFill['options']) {
          if (over) throw new RelayError('CLOSED', 'Subscription has ended', 'subscription');
          const fillEnded = deferred<unknown>();
          const fill = {
            range,
            options: fillOptions,
            cancelled: false,
            object(groupId: number) {
              handlers.onFillObject?.({
                groupId,
                objectId: 0,
                status: 'normal',
                payload: new Uint8Array([groupId]),
              } as MoqtObject);
            },
            end(value: unknown) {
              fillEnded.resolve(value);
            },
          };
          record.fills.push(fill);
          void endedSub.promise.then((end) =>
            fillEnded.resolve({ kind: 'failed', cause: 'subscription-ended', end, objects: 0, failedGroups: [] }),
          );
          return {
            via: fillOptions?.via ?? 'fetch',
            range,
            ended: fillEnded.promise,
            cancel() {
              fill.cancelled = true;
              fillEnded.resolve({ kind: 'cancelled', error: undefined, objects: 0, failedGroups: [] });
            },
          };
        },
      } as unknown as RelaySubscription;
      return subscription;
    },
    subscribeSwitchable() {
      throw new Error('not used by the supervisor');
    },
    subscribeEvents() {
      throw new Error('not used');
    },
    namespaceEvents({ prefix }) {
      if (isEnded) throw new RelayError('CLOSED', 'Relay connection is closed', 'connection');
      const queue: NamespaceEvent[] = [];
      let wake: (() => void) | undefined;
      let failure: { error: unknown } | undefined;
      let done = false;
      const discovery = {
        prefix: [...prefix],
        closed: false,
        push(event: NamespaceEvent) {
          queue.push(event);
          wake?.();
        },
        fail(error: unknown) {
          failure = { error };
          wake?.();
        },
      };
      const onClose = (error?: unknown) => discovery.fail(new SubscriptionConnectionClosedError(error));
      closers.add(onClose);
      fake.discoveries.push(discovery);
      const iterator = {
        async next(): Promise<IteratorResult<NamespaceEvent>> {
          while (queue.length === 0 && !failure && !done) await new Promise<void>((resolve) => (wake = resolve));
          if (done) return { done: true, value: undefined };
          const event = queue.shift();
          if (event) return { done: false, value: event };
          closers.delete(onClose);
          throw failure?.error;
        },
        async return(): Promise<IteratorResult<NamespaceEvent>> {
          done = true;
          discovery.closed = true;
          closers.delete(onClose);
          wake?.();
          return { done: true, value: undefined };
        },
        close() {
          void iterator.return();
        },
        [Symbol.asyncIterator]: () => iterator,
        [Symbol.dispose]: () => iterator.close(),
      };
      return iterator;
    },
  };
  return fake;
}

export interface FakeSession extends FakeSubscriber {
  /** Each publication made on this connection, by its namespace joined with `/`. */
  publications: Map<string, FakePublisher>;
  publish(namespace: readonly string[]): RelayPublication;
}

/** A connection that publishes and subscribes: a fake subscriber plus one fake publisher per published namespace. */
export function fakeSession(expiresAt?: Date, framing: TransportFraming = 'webtransport'): FakeSession {
  const subscriber = fakeSubscriber(expiresAt, framing);
  const publications = new Map<string, FakePublisher>();
  const session = subscriber as FakeSession;
  session.publications = publications;
  session.publish = (namespace) => {
    const key = namespace.join('/');
    if (publications.has(key)) throw new RangeError('Namespace is already published on this connection');
    const publisher = fakePublisher([...namespace], expiresAt, subscriber.framing);
    publications.set(key, publisher);
    // The connection's end ends its publications.
    void subscriber.closed.then(({ error }) => publisher.end(error));
    return {
      namespace: [...namespace],
      announced: Promise.resolve(),
      registerTrack: publisher.registerTrack,
      registerStoredTrack: (options) => publisher.registerStoredTrack(options),
      serveNamespace: (options) => publisher.serveNamespace(options),
      closed: publisher.closed,
      close: () => publisher.close(),
    };
  };
  const end = subscriber.end.bind(subscriber);
  session.close = (async () => {
    for (const publisher of publications.values()) publisher.end();
    end();
  }) as never;
  return session;
}
