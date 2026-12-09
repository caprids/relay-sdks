/**
 * Scoped release (spec/behavior.md, "Scoped release"): `using` / `await using` on the connection, supervisor and
 * event-view types runs exactly `close()`, on a normal exit and on a throw, and is a no-op after `close()`.
 */
import { describe, expect, it } from 'vitest';
import { asyncDisposable, disposable } from '../src/disposal.js';
import { connectRelay, connectRelayPublisher, connectRelaySubscriber, type RelaySession } from '../src/index.js';
import { createBoundedEvents } from '../src/subscription-events.js';
import { superviseRelayPublisher } from '../src/supervised-publisher.js';
import { superviseRelay } from '../src/supervised-relay.js';
import { superviseRelaySubscriber } from '../src/supervised-subscriber.js';
import { createRelayHub } from './helpers/relay-hub.js';
import {
  type FakePublisher,
  type FakeSession,
  type FakeSubscriber,
  fakePublisher,
  fakeSession,
  fakeSubscriber,
} from './helpers/supervision-fakes.js';

const url = 'https://relay.example.com/moq';
const fast = { initialDelayMs: 0, maxDelayMs: 0 };
const settled = () => new Promise((resolve) => setTimeout(resolve, 10));
const boom = new Error('boom');

/** Run `body` and swallow the one error it is expected to throw. */
async function throwing(body: () => Promise<void>): Promise<void> {
  await expect(body()).rejects.toBe(boom);
}

describe('scoped release', () => {
  it('runs on this runtime, which defines both symbols', () => {
    expect(typeof Symbol.dispose).toBe('symbol');
    expect(typeof Symbol.asyncDispose).toBe('symbol');
  });

  describe('primitive connections', () => {
    it('closes a subscriber and a publisher at the end of the block', async () => {
      const hub = createRelayHub();
      let subscriberClosed: Promise<unknown> | undefined;
      let publisherClosed: Promise<unknown> | undefined;
      {
        using subscriber = await connectRelaySubscriber({ url, createTransport: hub.connectSubscriber });
        await using publisher = await connectRelayPublisher({
          url,
          namespace: ['room'],
          createTransport: hub.connectPublisher,
        });
        subscriberClosed = subscriber.closed;
        publisherClosed = publisher.closed;
      }
      // The publisher's disposer awaited its close(), which waits for the transport to close.
      await expect(publisherClosed).resolves.toEqual({});
      await expect(subscriberClosed).resolves.toEqual({});
      hub.destroy();
    });

    it('closes them when the block throws', async () => {
      const hub = createRelayHub();
      let subscriberClosed: Promise<unknown> | undefined;
      let publisherClosed: Promise<unknown> | undefined;
      await throwing(async () => {
        using subscriber = await connectRelaySubscriber({ url, createTransport: hub.connectSubscriber });
        await using publisher = await connectRelayPublisher({
          url,
          namespace: ['room'],
          createTransport: hub.connectPublisher,
        });
        subscriberClosed = subscriber.closed;
        publisherClosed = publisher.closed;
        throw boom;
      });
      await expect(publisherClosed).resolves.toEqual({});
      await expect(subscriberClosed).resolves.toEqual({});
      hub.destroy();
    });

    it('is a no-op after close(), and when disposed twice', async () => {
      const hub = createRelayHub();
      const subscriber = await connectRelaySubscriber({ url, createTransport: hub.connectSubscriber });
      const publisher = await connectRelayPublisher({
        url,
        namespace: ['room'],
        createTransport: hub.connectPublisher,
      });
      subscriber.close();
      await publisher.close();
      expect(() => subscriber[Symbol.dispose]()).not.toThrow();
      subscriber[Symbol.dispose]();
      await expect(publisher[Symbol.asyncDispose]()).resolves.toBeUndefined();
      await expect(publisher[Symbol.asyncDispose]()).resolves.toBeUndefined();
      await expect(subscriber.closed).resolves.toEqual({});
      hub.destroy();
    });

    it("gives a session its own close(), which the subscriber's disposer does not replace", async () => {
      const hub = createRelayHub();
      const session: RelaySession = await connectRelay({ url, createTransport: hub.connectSubscriber });
      // Spreading the subscriber into the session copied no disposer: both are the session's own.
      let closes = 0;
      const close = session.close;
      session.close = () => {
        closes += 1;
        return close();
      };
      await session[Symbol.asyncDispose]();
      expect(closes).toBe(1);
      await expect(session.closed).resolves.toEqual({});
      // The sync disposer, which `await using` does not pick, starts the same idempotent close().
      session[Symbol.dispose]();
      expect(closes).toBe(2);
      hub.destroy();
    });

    it('closes a session at the end of an await using block, also on a throw', async () => {
      const hub = createRelayHub();
      let closed: Promise<unknown> | undefined;
      await throwing(async () => {
        await using session = await connectRelay({ url, createTransport: hub.connectSubscriber });
        closed = session.closed;
        throw boom;
      });
      await expect(closed).resolves.toEqual({});
      hub.destroy();
    });
  });

  describe('supervised connections', () => {
    it('stops a supervised publisher, which then does not reconnect', async () => {
      const connections: FakePublisher[] = [];
      {
        await using publisher = await superviseRelayPublisher(
          async (options) => {
            const fake = fakePublisher([...options.namespace]);
            connections.push(fake);
            return fake;
          },
          { url, namespace: ['room'], reconnect: fast },
        );
        expect(publisher.status).toBe('live');
      }
      expect(connections).toHaveLength(1);
      expect(connections[0]!.closeCalls).toBe(1);
      connections[0]!.end(new Error('gone'));
      await settled();
      expect(connections).toHaveLength(1);
    });

    it('stops a supervised subscriber on a throw, which then does not reconnect', async () => {
      const connections: FakeSubscriber[] = [];
      let closed: Promise<unknown> | undefined;
      await throwing(async () => {
        using subscriber = await superviseRelaySubscriber(
          async () => {
            const fake = fakeSubscriber();
            connections.push(fake);
            return fake;
          },
          { url, reconnect: fast },
        );
        closed = subscriber.closed;
        throw boom;
      });
      await expect(closed).resolves.toEqual({});
      connections[0]!.end(new Error('gone'));
      await settled();
      expect(connections).toHaveLength(1);
    });

    it('stops a supervised relay, and disposing it again is a no-op', async () => {
      const connections: FakeSession[] = [];
      const relay = await superviseRelay(
        async () => {
          const session = fakeSession();
          connections.push(session);
          return session as unknown as RelaySession;
        },
        { url, reconnect: fast },
      );
      {
        await using scoped = relay;
        expect(scoped.status).toBe('live');
      }
      expect(relay.status).toBe('closed');
      await relay.close();
      await relay[Symbol.asyncDispose]();
      connections[0]!.end(new Error('gone'));
      await settled();
      expect(connections).toHaveLength(1);
    });
  });

  describe('event views', () => {
    function events() {
      const cancels: unknown[] = [];
      const view = createBoundedEvents<number>(() => ({ cancel: (reason) => cancels.push(reason) }));
      return { view, cancels };
    }

    it('cancels the owned request at the end of the block and on a throw', async () => {
      const normal = events();
      {
        using view = normal.view;
        void view;
      }
      expect(normal.cancels).toHaveLength(1);
      await expect(normal.view.next()).resolves.toEqual({ done: true, value: undefined });

      const thrown = events();
      await throwing(async () => {
        await using view = thrown.view;
        void view;
        throw boom;
      });
      expect(thrown.cancels).toHaveLength(1);
    });

    it('is a no-op after close()', () => {
      const { view, cancels } = events();
      view.close();
      view[Symbol.dispose]();
      view[Symbol.dispose]();
      expect(cancels).toHaveLength(1);
    });

    it('gives subscribeEvents and namespaceEvents a disposer', async () => {
      const hub = createRelayHub();
      const subscriber = await connectRelaySubscriber({ url, createTransport: hub.connectSubscriber });
      {
        using subscription = subscriber.subscribeEvents({ namespace: ['room'], track: 'chat' });
        using namespaces = subscriber.namespaceEvents({ prefix: ['room'] });
        expect(typeof subscription[Symbol.dispose]).toBe('function');
        expect(typeof namespaces[Symbol.dispose]).toBe('function');
      }
      subscriber.close();
      hub.destroy();
    });
  });

  describe('a runtime without the symbols', () => {
    // Node defines both symbols, and they cannot be deleted, so the guard is tested through the symbols it is given.
    it('installs no disposer, and the object works unchanged', async () => {
      let closes = 0;
      const sync = disposable<{ close(): void } & Disposable>(
        {
          close: () => {
            closes += 1;
          },
        },
        {},
      );
      const async = asyncDisposable<{ close(): Promise<void> } & AsyncDisposable>(
        {
          close: async () => {
            closes += 1;
          },
        },
        {},
      );
      expect(Object.getOwnPropertySymbols(sync)).toEqual([]);
      expect(Object.getOwnPropertySymbols(async)).toEqual([]);
      sync.close();
      await async.close();
      expect(closes).toBe(2);
    });

    it('installs a non-enumerable disposer where the symbols exist, so spreading does not copy it', () => {
      const target = disposable<{ close(): void } & Disposable>({ close: () => {} });
      expect(Object.getOwnPropertySymbols(target)).toEqual([Symbol.dispose]);
      expect(Object.getOwnPropertySymbols({ ...target })).toEqual([]);
    });
  });
});
