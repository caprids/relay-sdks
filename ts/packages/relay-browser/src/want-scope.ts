import type { SupervisedSubscriber, WantHandlers, WantOptions } from '@caprid/relay';

/**
 * What a watcher borrows from a supervised subscriber. It never closes or rotates it, so `close` and `rotate` are left
 * out, and a player can pass this `Pick` of the subscriber its application holds. With `publishingRoots`, the
 * watcher also ends a broadcast whose root has been gone for 30 s. With `status`, which must read the subscriber's
 * current value, time without a connection of its own does not count towards those 30 s.
 */
export type BroadcastSubscriber = Pick<SupervisedSubscriber, 'want' | 'unwant' | 'catchUp' | 'closed'> &
  Partial<Pick<SupervisedSubscriber, 'publishingRoots' | 'status'>>;

/** One watcher's wants on a borrowed subscriber. Every key is prefixed, and only keys this scope holds are unwanted. */
export interface WantScope {
  /** Want a track, or move the key's want to another track make-before-break. */
  want(name: string, options: WantOptions, handlers: WantHandlers): void;
  /** Unwant one key, if this scope holds it. */
  unwant(name: string): void;
  /** Replace a key's late subscription, if this scope holds it. */
  catchUp(name: string): void;
  /** Whether this scope holds a key. */
  has(name: string): boolean;
  /** Unwant every key this scope holds. */
  clear(): void;
}

export function createWantScope(subscriber: BroadcastSubscriber, prefix: string): WantScope {
  const held = new Set<string>();
  return {
    want(name, options, handlers) {
      subscriber.want(`${prefix}${name}`, options, handlers);
      held.add(name);
    },
    unwant(name) {
      if (!held.delete(name)) return;
      subscriber.unwant(`${prefix}${name}`);
    },
    catchUp(name) {
      if (held.has(name)) subscriber.catchUp(`${prefix}${name}`);
    },
    has: (name) => held.has(name),
    clear() {
      for (const name of [...held]) {
        held.delete(name);
        subscriber.unwant(`${prefix}${name}`);
      }
    },
  };
}
