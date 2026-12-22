import { afterEach, describe, expect, it, vi } from 'vitest';
import { RelayError } from '../src/errors.js';
import { createFrameWriter } from '../src/frame-writer.js';
import {
  connectRelaySubscriber,
  connectSupervisedPublisher,
  type MoqtTransport,
  type RelayTransportFactory,
} from '../src/index.js';
import type { ConnectRelayPublisherOptions } from '../src/publish.js';
import { SubscriptionConnectionClosedError } from '../src/subscription.js';
import { type SupervisedPublisher, superviseRelayPublisher } from '../src/supervised-publisher.js';
import {
  RENUMBERED_AFTER_MS,
  type SupervisedSubscriber,
  superviseRelaySubscriber,
  type WantHandlers,
  type WantOptions,
  type WantSwitchedInfo,
} from '../src/supervised-subscriber.js';
import { backoffDelay, newGeneration } from '../src/supervision.js';
import { createRelayHub } from './helpers/relay-hub.js';
import {
  deferred,
  type FakePublisher,
  type FakeSubscriber,
  type FakeSubscription,
  fakePublisher,
  fakeSubscriber,
  until,
} from './helpers/supervision-fakes.js';

const fast = { initialDelayMs: 0, maxDelayMs: 0 };
const cleanup: (() => unknown)[] = [];
afterEach(async () => {
  for (const close of cleanup.splice(0)) await close();
});

const UNROUTABLE = { errorCode: 0x10, retryInterval: 0, reason: 'unroutable' };

describe('supervision helpers', () => {
  it('names generations so they sort by start time', () => {
    const older = newGeneration(1_000);
    const newer = newGeneration(1_001);
    expect(older).toHaveLength(13);
    expect(newer > older).toBe(true);
    expect(newGeneration(Date.parse('2026-10-06')) > newGeneration(Date.parse('2026-10-05'))).toBe(true);
  });

  it('doubles the delay up to the cap, drawn from its upper half', () => {
    const backoff = { initialDelayMs: 100, maxDelayMs: 400 };
    for (const [attempt, ceiling] of [
      [0, 100],
      [1, 200],
      [2, 400],
      [5, 400],
    ] as const) {
      for (let i = 0; i < 20; i++) {
        const delay = backoffDelay(attempt, backoff);
        expect(delay).toBeGreaterThanOrEqual(ceiling / 2);
        expect(delay).toBeLessThanOrEqual(ceiling);
      }
    }
  });
});

describe('connectSupervisedPublisher', () => {
  async function start(options: { connect?: (options: ConnectRelayPublisherOptions) => Promise<FakePublisher> } = {}) {
    const connections: FakePublisher[] = [];
    const statuses: [string, unknown][] = [];
    const generations: string[][] = [];
    const connect =
      options.connect ??
      (async (connection: ConnectRelayPublisherOptions) => {
        const publisher = fakePublisher([...connection.namespace]);
        connections.push(publisher);
        return publisher;
      });
    const publisher = await superviseRelayPublisher(connect, {
      url: 'https://relay.example.com/moq',
      namespace: ['room', 'alice'],
      reconnect: fast,
      onStatus: (status, error) => statuses.push([status, error]),
      onGeneration: ({ namespace }) => generations.push(namespace),
    });
    cleanup.push(() => publisher.close());
    return { publisher, connections, statuses, generations };
  }

  it('serves the root plus a generation field and reports it', async () => {
    const { publisher, connections, generations } = await start();
    expect(connections).toHaveLength(1);
    const [root0, root1, generation] = connections[0]!.namespace;
    expect([root0, root1]).toEqual(['room', 'alice']);
    expect(publisher.generation).toEqual({ generation, namespace: ['room', 'alice', generation] });
    expect(generations).toEqual([['room', 'alice', generation]]);
    expect(publisher.status).toBe('live');
  });

  it('reconnects as a newer generation and rebinds the same writer to it', async () => {
    const { publisher, connections, statuses, generations } = await start();
    const writer = publisher.registerTrack({ track: 'video' });
    await writer.write(new Uint8Array([1]));
    expect(connections[0]!.tracks.get('video')!.writes).toEqual([new Uint8Array([1])]);

    const lost = new RelayError('TRANSPORT_ERROR', 'gone', 'connection');
    connections[0]!.end(lost);
    await until(() => connections.length === 2 && publisher.status === 'live', 'second generation');
    expect(statuses).toContainEqual(['reconnecting', lost]);
    expect(generations).toHaveLength(2);
    expect(generations[1]![2]! > generations[0]![2]!).toBe(true);
    await writer.write(new Uint8Array([2]));
    expect(connections[1]!.tracks.get('video')!.writes).toEqual([new Uint8Array([2])]);
    expect(writer.closed).toBe(false);
  });

  it('times an object from the supervised call, so checking its arguments counts toward its clock', async () => {
    const connections: FakePublisher[] = [];
    const { publisher } = await start({
      connect: async (options) => {
        const fake = fakePublisher([...options.namespace]);
        connections.push(fake);
        return fake;
      },
    });
    const writer = publisher.registerTrack({ track: 'video' });
    await until(() => publisher.status === 'live', 'live');
    // Checking the arguments takes 50 ms on a stepped clock, and reading the property rewrites the payload: the
    // object's clock must start before the check, and what is sent is what was checked, read once.
    let clock = 1_000;
    vi.spyOn(performance, 'now').mockImplementation(() => clock);
    const payload = new Uint8Array([1]);
    let reads = 0;
    const property = {
      type: 0x10,
      get value() {
        reads++;
        clock += 50;
        payload[0] = 2;
        return 7;
      },
    };
    await writer.write(payload, { properties: [property] });
    payload[0] = 1;
    await writer.openGroup({ payload, properties: [property] });
    vi.mocked(performance.now).mockRestore();
    const track = connections[0]!.tracks.get('video')!;
    expect(track.started).toEqual([1_000, 1_050]);
    expect(reads).toBe(2);
    expect(track.writes).toEqual([new Uint8Array([1]), new Uint8Array([1])]);
  });

  it('fails a write between generations at once with RECONNECTING and replays nothing', async () => {
    const gate = deferred();
    let calls = 0;
    const connections: FakePublisher[] = [];
    const { publisher } = await start({
      connect: async (options) => {
        calls += 1;
        if (calls === 2) await gate.promise;
        const fake = fakePublisher([...options.namespace]);
        connections.push(fake);
        return fake;
      },
    });
    const writer = publisher.registerTrack({ track: 'audio' });
    connections[0]!.end(new Error('lost'));
    await until(() => publisher.status === 'reconnecting', 'reconnecting');
    await expect(writer.write(new Uint8Array([9]))).rejects.toMatchObject({
      code: 'RECONNECTING',
      phase: 'connection',
    });
    expect(writer.hasDemand).toBe(false);
    // Arguments come before connection state: a bad one is a TypeError even between generations.
    await expect(writer.write('not bytes' as never)).rejects.toBeInstanceOf(TypeError);
    await expect(writer.openGroup({ properties: [{ type: 0x02, value: 50 }] })).rejects.toBeInstanceOf(TypeError);
    await expect(writer.openGroup({ payload: 'not bytes' as never })).rejects.toBeInstanceOf(TypeError);
    // A view over a transferred buffer is still an ArrayBufferView, but it cannot be read: an argument error too.
    const detached = new Uint8Array([1]);
    structuredClone(detached.buffer, { transfer: [detached.buffer] });
    await expect(writer.write(detached)).rejects.toBeInstanceOf(TypeError);
    await expect(writer.openGroup({ payload: detached })).rejects.toBeInstanceOf(TypeError);
    gate.resolve();
    await until(() => publisher.status === 'live', 'live again');
    expect(connections[1]!.tracks.get('audio')!.writes).toEqual([]);
  });

  it('reports an operation the connection end interrupted as RECONNECTING, not CLOSED', async () => {
    const { publisher, connections } = await start();
    const writer = publisher.registerTrack({ track: 'video' });
    connections[0]!.tracks.get('video')!.failNext = new RelayError('WRITE_TIMEOUT', 'slow', 'waiting-for-demand');
    await expect(writer.write(new Uint8Array([1]))).rejects.toMatchObject({ code: 'WRITE_TIMEOUT' });
    // The write fails a moment before the connection reports its end, as it does on a real transport loss.
    connections[0]!.tracks.get('video')!.failNext = new RelayError('CLOSED', 'Published track is closed', 'writing');
    const failing = writer.write(new Uint8Array([1]));
    setTimeout(() => connections[0]!.end(new Error('lost')), 20);
    await expect(failing).rejects.toMatchObject({ code: 'RECONNECTING' });
  });

  it('reports demand across generations: false when one is lost, then the next one', async () => {
    const { publisher, connections } = await start();
    const writer = publisher.registerTrack({ track: 'video' });
    const changes = writer.demandChanges();
    expect((await changes.next()).value).toBe(false);
    connections[0]!.tracks.get('video')!.setDemand(true);
    expect((await changes.next()).value).toBe(true);
    connections[0]!.end(new Error('lost'));
    expect((await changes.next()).value).toBe(false);
    await until(() => connections.length === 2 && publisher.status === 'live', 'second generation');
    connections[1]!.tracks.get('video')!.setDemand(true);
    expect((await changes.next()).value).toBe(true);
    writer.close();
    expect((await changes.next()).done).toBe(true);
  });

  it('keeps track names unique, never registers a closed track again, and checks options at once', async () => {
    const { publisher, connections } = await start();
    const writer = publisher.registerTrack({ track: 'a' });
    expect(() => publisher.registerTrack({ track: 'a' })).toThrow(RangeError);
    expect(() => publisher.registerTrack({ track: '' })).toThrow();
    writer.close();
    expect(() => publisher.registerTrack({ track: 'a' })).toThrow(RangeError);
    await expect(writer.write(new Uint8Array([1]))).rejects.toMatchObject({ code: 'CLOSED' });
    connections[0]!.end(new Error('lost'));
    await until(() => connections.length === 2 && publisher.status === 'live', 'second generation');
    expect(connections[1]!.tracks.has('a')).toBe(false);
  });

  it('registers a track added between generations on the next one', async () => {
    const gate = deferred();
    let calls = 0;
    const connections: FakePublisher[] = [];
    const { publisher } = await start({
      connect: async (options) => {
        calls += 1;
        if (calls === 2) await gate.promise;
        const fake = fakePublisher([...options.namespace]);
        connections.push(fake);
        return fake;
      },
    });
    connections[0]!.end(new Error('lost'));
    await until(() => publisher.status === 'reconnecting', 'reconnecting');
    publisher.registerTrack({ track: 'late' });
    gate.resolve();
    await until(() => publisher.status === 'live', 'live again');
    expect(connections[1]!.tracks.has('late')).toBe(true);
  });

  it('rejects when the first attempt is refused for its credentials, and retries other failures', async () => {
    const refused = new RelayError('UNAUTHORIZED', 'no', 'connecting');
    await expect(
      superviseRelayPublisher(
        async () => {
          throw refused;
        },
        { url: 'https://relay.example.com/moq', namespace: ['room'], reconnect: fast },
      ),
    ).rejects.toBe(refused);

    let calls = 0;
    const publisher = await superviseRelayPublisher(
      async (options) => {
        calls += 1;
        if (calls < 3) throw new RelayError('TRANSPORT_ERROR', 'down', 'connecting');
        return fakePublisher([...options.namespace]);
      },
      { url: 'https://relay.example.com/moq', namespace: ['room'], reconnect: fast },
    );
    cleanup.push(() => publisher.close());
    expect(calls).toBe(3);
  });

  it('stops on close: closes the live generation, ends the writers, resolves closed', async () => {
    const { publisher, connections, statuses } = await start();
    const writer = publisher.registerTrack({ track: 'video' });
    await publisher.close();
    expect(connections[0]!.closeCalls).toBe(1);
    expect(writer.closed).toBe(true);
    expect(publisher.status).toBe('closed');
    expect(publisher.generation).toBeUndefined();
    await expect(publisher.closed).resolves.toEqual({});
    expect(statuses.at(-1)).toEqual(['closed', undefined]);
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(connections).toHaveLength(1);
    expect(() => publisher.registerTrack({ track: 'more' })).toThrow(RelayError);
  });

  it('stops when its signal aborts, before or after the first generation', async () => {
    const owner = new AbortController();
    const reason = new Error('owner done');
    const connections: FakePublisher[] = [];
    const publisher: SupervisedPublisher = await superviseRelayPublisher(
      async (options) => {
        const fake = fakePublisher([...options.namespace]);
        connections.push(fake);
        return fake;
      },
      { url: 'https://relay.example.com/moq', namespace: ['room'], reconnect: fast, signal: owner.signal },
    );
    owner.abort(reason);
    await expect(publisher.closed).resolves.toEqual({ error: reason });
    expect(connections[0]!.closeCalls).toBe(1);

    const never = new AbortController();
    const pending = superviseRelayPublisher(() => new Promise(() => {}), {
      url: 'https://relay.example.com/moq',
      namespace: ['room'],
      signal: never.signal,
    });
    never.abort(reason);
    await expect(pending).rejects.toBe(reason);
  });
});

describe('connectSupervisedSubscriber', () => {
  async function start() {
    const connections: FakeSubscriber[] = [];
    const statuses: string[] = [];
    const subscriber = await superviseRelaySubscriber(
      async () => {
        const fake = fakeSubscriber();
        connections.push(fake);
        return fake;
      },
      { url: 'https://relay.example.com/moq', reconnect: fast, onStatus: (status) => statuses.push(status) },
    );
    cleanup.push(() => subscriber.close());
    return { subscriber, connections, statuses };
  }

  function recorder() {
    const seen: string[] = [];
    const handlers: WantHandlers = {
      onSubscribed: (_, { namespace }) => seen.push(`subscribed ${namespace.join('/')}`),
      onObject: (object) => seen.push(`object ${object.groupId}`),
      onPublisherDone: () => seen.push('done'),
      onRestarted: ({ reason }) => seen.push(`restarted ${reason}`),
      onError: (error) => seen.push(`error ${(error as RelayError).code}`),
    };
    return { seen, handlers };
  }

  const latest = (connection: FakeSubscriber) => connection.subscriptions.at(-1)!;

  it('retries the announce race without reporting it, then delivers', async () => {
    const { subscriber, connections } = await start();
    const { seen, handlers } = recorder();
    subscriber.want('video', { namespace: ['room'], track: 'video', retry: fast }, handlers);
    await until(() => connections[0]!.subscriptions.length === 1, 'first subscribe');
    latest(connections[0]!).reject(UNROUTABLE);
    await until(() => connections[0]!.subscriptions.length === 2, 'retry');
    latest(connections[0]!).accept();
    latest(connections[0]!).object(0);
    expect(seen).toEqual(['subscribed room', 'object 0']);
  });

  it('resubscribes after a publisher done and tells the application to restart', async () => {
    const { subscriber, connections } = await start();
    const { seen, handlers } = recorder();
    subscriber.want('video', { namespace: ['room'], track: 'video', retry: fast }, handlers);
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    const first = latest(connections[0]!);
    first.accept();
    first.object(3);
    first.done();
    await until(() => connections[0]!.subscriptions.length === 2, 'resubscribe');
    expect(first.cancelled).toBe(true);
    latest(connections[0]!).accept();
    latest(connections[0]!).object(4);
    expect(seen).toEqual([
      'subscribed room',
      'object 3',
      'done',
      'restarted publisher-done',
      'subscribed room',
      'object 4',
    ]);
  });

  it('resubscribes a subscription that went stale', async () => {
    const { subscriber, connections } = await start();
    const { seen, handlers } = recorder();
    subscriber.want('video', { namespace: ['room'], track: 'video', staleAfterMs: 30, retry: fast }, handlers);
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    latest(connections[0]!).accept();
    latest(connections[0]!).object(7); // the dead publisher's cached object, then silence
    await until(() => connections[0]!.subscriptions.length === 2, 'stale resubscribe');
    expect(seen).toContain('restarted stale');
  });

  it('moves every want to the replacement connection', async () => {
    const { subscriber, connections, statuses } = await start();
    const { seen, handlers } = recorder();
    subscriber.want('video', { namespace: ['room'], track: 'video', retry: fast }, handlers);
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    latest(connections[0]!).accept();
    connections[0]!.end(new RelayError('TRANSPORT_ERROR', 'idle', 'connection'));
    await until(() => connections[1]?.subscriptions.length === 1, 'resubscribe on the new connection');
    latest(connections[1]!).accept();
    expect(seen).toEqual(['subscribed room', 'restarted connection', 'subscribed room']);
    expect(statuses).toEqual(['live', 'reconnecting', 'live']);
  });

  it('surfaces a rejection no wait fixes and forgets the want', async () => {
    const { subscriber, connections } = await start();
    const { seen, handlers } = recorder();
    subscriber.want('video', { namespace: ['room'], track: 'video', retry: fast }, handlers);
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    latest(connections[0]!).reject({ errorCode: 0x1, retryInterval: 0, reason: 'unauthorized' });
    await until(() => seen.length === 1, 'error');
    expect(seen).toEqual(['error SUBSCRIPTION_REQUEST_FAILED']);
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(connections[0]!.subscriptions).toHaveLength(1);
  });

  it('retries other rejections with backoff instead', async () => {
    const { subscriber, connections } = await start();
    const { seen, handlers } = recorder();
    subscriber.want('video', { namespace: ['room'], track: 'video', retry: fast }, handlers);
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    latest(connections[0]!).reject({ errorCode: 0x10, retryInterval: 0, reason: 'not found' });
    await until(() => connections[0]!.subscriptions.length === 2, 'retry');
    expect(seen).toEqual([]);
  });

  it('follows the newest generation under a root and moves to a newer one', async () => {
    const { subscriber, connections } = await start();
    const { seen, handlers } = recorder();
    subscriber.want(
      'video',
      { namespace: ['room', 'alice'], track: 'video', generations: true, retry: fast },
      handlers,
    );
    await until(() => connections[0]!.discoveries.length === 1, 'discovery');
    const discovery = connections[0]!.discoveries[0]!;
    expect(discovery.prefix).toEqual(['room', 'alice']);
    const old = newGeneration(1_000);
    const replacement = newGeneration(2_000);
    // A deeper namespace under the root is not a generation.
    discovery.push({ type: 'announced', namespace: ['room', 'alice', 'x', 'y'] });
    discovery.push({ type: 'announced', namespace: ['room', 'alice', old] });
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe to the old generation');
    expect(latest(connections[0]!).options.namespace).toEqual(['room', 'alice', old]);
    latest(connections[0]!).accept();
    latest(connections[0]!).object(1);

    // The crashed generation is still announced when the replacement arrives: the newer one wins at once, made
    // before the break.
    discovery.push({ type: 'announced', namespace: ['room', 'alice', replacement] });
    await until(() => connections[0]!.subscriptions.length === 2, 'subscribe to the replacement');
    expect(latest(connections[0]!).options.namespace).toEqual(['room', 'alice', replacement]);
    latest(connections[0]!).accept();
    latest(connections[0]!).object(0);
    expect(connections[0]!.subscriptions[0]!.cancelled).toBe(true);
    expect(seen).toEqual([`subscribed room/alice/${old}`, 'object 1', 'object 0']);

    // Its withdrawal does not move the want back: the old one is gone too.
    discovery.push({ type: 'unannounced', namespace: ['room', 'alice', old] });
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(connections[0]!.subscriptions).toHaveLength(2);
  });

  it('waits for a generation when none is announced', async () => {
    const { subscriber, connections } = await start();
    subscriber.want('video', { namespace: ['room'], track: 'video', generations: true, retry: fast });
    await until(() => connections[0]!.discoveries.length === 1, 'discovery');
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(connections[0]!.subscriptions).toHaveLength(0);
    connections[0]!.discoveries[0]!.push({ type: 'announced', namespace: ['room', newGeneration()] });
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
  });

  it('shares one discovery among the wants on a root', async () => {
    const { subscriber, connections } = await start();
    subscriber.want('video', { namespace: ['room'], track: 'video', generations: true });
    subscriber.want('audio', { namespace: ['room'], track: 'audio', generations: true });
    await until(() => connections[0]!.discoveries.length === 1, 'discovery');
    connections[0]!.discoveries[0]!.push({ type: 'announced', namespace: ['room', newGeneration()] });
    await until(() => connections[0]!.subscriptions.length === 2, 'both subscribed');
    expect(connections[0]!.discoveries).toHaveLength(1);
  });

  it('swaps handlers for the same want and replaces a different one', async () => {
    const { subscriber, connections } = await start();
    const first = recorder();
    const second = recorder();
    subscriber.want('video', { namespace: ['room'], track: 'video' }, first.handlers);
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    latest(connections[0]!).accept();
    subscriber.want('video', { namespace: ['room'], track: 'video' }, second.handlers);
    latest(connections[0]!).object(1);
    expect(first.seen).toEqual(['subscribed room']);
    expect(second.seen).toEqual(['object 1']);
    expect(connections[0]!.subscriptions).toHaveLength(1);

    subscriber.want('video', { namespace: ['lobby'], track: 'video' }, second.handlers);
    await until(() => connections[0]!.subscriptions.length === 2, 'replacement want');
    expect(connections[0]!.subscriptions[0]!.cancelled).toBe(true);
    expect(latest(connections[0]!).options.namespace).toEqual(['lobby']);
  });

  it('unwant cancels; close cancels everything and stops reconnecting', async () => {
    const { subscriber, connections } = await start();
    subscriber.want('a', { namespace: ['room'], track: 'a' });
    subscriber.want('b', { namespace: ['room'], track: 'b' });
    await until(() => connections[0]!.subscriptions.length === 2, 'subscribe');
    subscriber.unwant('a');
    await until(() => connections[0]!.subscriptions[0]!.cancelled, 'a cancelled');
    subscriber.unwant('missing');
    subscriber.close();
    await expect(subscriber.closed).resolves.toEqual({});
    expect(subscriber.status).toBe('closed');
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(connections).toHaveLength(1);
    expect(() => subscriber.want('c', { namespace: ['room'], track: 'c' })).toThrow(RelayError);
  });

  it('checks a want at once', async () => {
    const { subscriber } = await start();
    const s: SupervisedSubscriber = subscriber;
    expect(() => s.want('k', { namespace: [], track: 'v' })).toThrow();
    expect(() => s.want('k', { namespace: ['room'], track: '' })).toThrow();
    expect(() => s.want('k', { namespace: ['room'], track: 'v', staleAfterMs: -1 })).toThrow(RangeError);
    expect(() => s.want('k', { namespace: ['room'], track: 'v' }, { onObject: async () => {} })).toThrow(TypeError);
  });
});

describe('connectSupervisedSubscriber at a connection end', () => {
  it('waits for the connection to report its end instead of treating the refusal as fatal', async () => {
    const connections: FakeSubscriber[] = [];
    const subscriber = await superviseRelaySubscriber(
      async () => {
        const fake = fakeSubscriber();
        connections.push(fake);
        return fake;
      },
      { url: 'https://relay.example.com/moq', reconnect: fast },
    );
    cleanup.push(() => subscriber.close());
    const errors: unknown[] = [];
    subscriber.want('v', { namespace: ['room'], track: 'v', generations: true }, { onError: (e) => errors.push(e) });
    await until(() => connections[0]!.discoveries.length === 1, 'discovery');
    // The discovery fails with the closure, and further requests are refused, a turn before `closed` resolves.
    const first = connections[0]!;
    const namespaceEvents = first.namespaceEvents.bind(first);
    first.namespaceEvents = () => {
      throw new RelayError('CLOSED', 'Relay connection is closed', 'connection');
    };
    first.discoveries[0]!.fail(new SubscriptionConnectionClosedError());
    await new Promise((resolve) => setTimeout(resolve, 20));
    first.namespaceEvents = namespaceEvents;
    first.end(new Error('lost'));
    await until(() => connections[1]?.discoveries.length === 1, 'discovery on the replacement connection');
    expect(errors).toEqual([]);
  });
});

describe('connectSupervisedSubscriber following generations (review fixes)', () => {
  async function start() {
    const connections: FakeSubscriber[] = [];
    const subscriber = await superviseRelaySubscriber(
      async () => {
        const fake = fakeSubscriber();
        connections.push(fake);
        return fake;
      },
      { url: 'https://relay.example.com/moq', reconnect: fast },
    );
    cleanup.push(() => subscriber.close());
    return { subscriber, connections };
  }

  it('moves to a newer generation announced together with the older one', async () => {
    const { subscriber, connections } = await start();
    subscriber.want('v', { namespace: ['room'], track: 'v', generations: true, retry: fast });
    await until(() => connections[0]!.discoveries.length === 1, 'discovery');
    const older = newGeneration(1_000);
    const newer = newGeneration(2_000);
    const discovery = connections[0]!.discoveries[0]!;
    discovery.push({ type: 'announced', namespace: ['room', older] });
    discovery.push({ type: 'announced', namespace: ['room', newer] });
    await until(
      () => connections[0]!.subscriptions.at(-1)?.options.namespace[1] === newer,
      'subscription on the newer generation',
    );
  });

  it('surfaces a discovery that fails for good while subscribed', async () => {
    const { subscriber, connections } = await start();
    const errors: unknown[] = [];
    subscriber.want('v', { namespace: ['room'], track: 'v', generations: true }, { onError: (e) => errors.push(e) });
    await until(() => connections[0]!.discoveries.length === 1, 'discovery');
    connections[0]!.discoveries[0]!.push({ type: 'announced', namespace: ['room', newGeneration()] });
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    connections[0]!.subscriptions[0]!.accept();
    const { SubscriptionRequestError } = await import('../src/subscription.js');
    connections[0]!.discoveries[0]!.fail(
      new SubscriptionRequestError({ errorCode: 0x1, retryInterval: 0, reason: 'unauthorized' }),
    );
    await until(() => errors.length === 1, 'onError');
    expect(connections[0]!.subscriptions[0]!.cancelled).toBe(true);
  });

  it('serves a want on a narrower root from the request its last want left behind', async () => {
    const { subscriber, connections } = await start();
    const errors: unknown[] = [];
    subscriber.want('a', { namespace: ['room'], track: 'v', generations: true }, { onError: (e) => errors.push(e) });
    await until(() => connections[0]!.discoveries.length === 1, 'first discovery');
    subscriber.want(
      'a',
      { namespace: ['room', 'alice'], track: 'v', generations: true },
      { onError: (e) => errors.push(e) },
    );
    const generation = newGeneration();
    connections[0]!.discoveries[0]!.push({ type: 'announced', namespace: ['room', 'alice', generation] });
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe under the new root');
    expect(connections[0]!.subscriptions[0]!.options.namespace).toEqual(['room', 'alice', generation]);
    expect(connections[0]!.discoveries).toHaveLength(1);
    expect(connections[0]!.discoveries[0]!.closed).toBe(false);
    expect(errors).toEqual([]);
  });

  it('cuts a retry delay short when a newer generation is announced', async () => {
    const { subscriber, connections } = await start();
    subscriber.want('v', {
      namespace: ['room'],
      track: 'v',
      generations: true,
      retry: { initialDelayMs: 60_000, maxDelayMs: 60_000 },
    });
    await until(() => connections[0]!.discoveries.length === 1, 'discovery');
    const discovery = connections[0]!.discoveries[0]!;
    discovery.push({ type: 'announced', namespace: ['room', newGeneration(1_000)] });
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    connections[0]!.subscriptions[0]!.reject({ errorCode: 0x10, retryInterval: 0, reason: 'not found' });
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(connections[0]!.subscriptions).toHaveLength(1); // waiting out a minute-long delay
    discovery.push({ type: 'announced', namespace: ['room', newGeneration(2_000)] });
    await until(() => connections[0]!.subscriptions.length === 2, 'resubscribe at once');
  });
});

describe('connectSupervisedSubscriber (second review fixes)', () => {
  async function start() {
    const connections: FakeSubscriber[] = [];
    const subscriber = await superviseRelaySubscriber(
      async () => {
        const fake = fakeSubscriber();
        connections.push(fake);
        return fake;
      },
      { url: 'https://relay.example.com/moq', reconnect: fast },
    );
    cleanup.push(() => subscriber.close());
    return { subscriber, connections };
  }

  it('keeps a want whose subscribe the closing connection refused with its own error', async () => {
    const { subscriber, connections } = await start();
    const errors: unknown[] = [];
    const first = await (async () => {
      await until(() => connections.length === 1, 'connection');
      return connections[0]!;
    })();
    first.subscribe = () => {
      throw new RelayError('TRANSPORT_ERROR', 'lost', 'connection');
    };
    subscriber.want('v', { namespace: ['room'], track: 'v' }, { onError: (e) => errors.push(e) });
    await new Promise((resolve) => setTimeout(resolve, 20));
    first.end(new Error('lost'));
    await until(() => connections[1]?.subscriptions.length === 1, 'resubscribe on the replacement');
    expect(errors).toEqual([]);
  });

  it('retries a discovery that keeps failing no faster than the backoff', async () => {
    const { subscriber, connections } = await start();
    const { SubscriptionRequestError } = await import('../src/subscription.js');
    subscriber.want('v', {
      namespace: ['room'],
      track: 'v',
      generations: true,
      retry: { initialDelayMs: 200, maxDelayMs: 200 },
    });
    const failing = () => new SubscriptionRequestError({ errorCode: 0x0, retryInterval: 0, reason: 'internal error' });
    const started = Date.now();
    while (Date.now() - started < 300) {
      for (const discovery of connections[0]!.discoveries) if (!discovery.closed) discovery.fail(failing());
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    // One request at the start, one per 100-200 ms delay, and one opened in each delay: far from one per response.
    expect(connections[0]!.discoveries.length).toBeLessThanOrEqual(8);
  });
});

describe('PR review fixes: Bugbot and Codex pass 3', () => {
  it('keeps CLOSED while the generation is live, e.g. an abort without a reason', async () => {
    const connections: FakePublisher[] = [];
    const publisher = await superviseRelayPublisher(
      async (options) => {
        const fake = fakePublisher([...options.namespace]);
        connections.push(fake);
        return fake;
      },
      { url: 'https://relay.example.com/moq', namespace: ['room'], reconnect: fast },
    );
    cleanup.push(() => publisher.close());
    const writer = publisher.registerTrack({ track: 'v' });
    connections[0]!.tracks.get('v')!.failNext = new RelayError('CLOSED', 'Publish operation aborted', 'writing');
    await expect(writer.write(new Uint8Array([1]))).rejects.toMatchObject({ code: 'CLOSED' });
    expect(publisher.status).toBe('live');
  });

  async function subscriberWith() {
    const connections: FakeSubscriber[] = [];
    const subscriber = await superviseRelaySubscriber(
      async () => {
        const fake = fakeSubscriber();
        connections.push(fake);
        return fake;
      },
      { url: 'https://relay.example.com/moq', reconnect: fast },
    );
    cleanup.push(() => subscriber.close());
    return { subscriber, connections };
  }

  it('applies a new staleAfterMs in place, without resubscribing first', async () => {
    const { subscriber, connections } = await subscriberWith();
    subscriber.want('v', { namespace: ['room'], track: 'v' });
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    connections[0]!.subscriptions[0]!.accept();
    subscriber.want('v', { namespace: ['room'], track: 'v', staleAfterMs: 20, retry: fast });
    expect(connections[0]!.subscriptions[0]!.cancelled).toBe(false);
    await until(() => connections[0]!.subscriptions.length === 2, 'stale resubscribe under the new threshold');
    expect(connections[0]!.subscriptions[0]!.cancelled).toBe(true);
  });

  it('does not cut a backoff short for a fresh, still empty discovery', async () => {
    const { subscriber, connections } = await subscriberWith();
    const { SubscriptionRequestError } = await import('../src/subscription.js');
    subscriber.want('v', {
      namespace: ['room'],
      track: 'v',
      generations: true,
      retry: { initialDelayMs: 60_000, maxDelayMs: 60_000 },
    });
    await until(() => connections[0]!.discoveries.length === 1, 'discovery');
    const generation = newGeneration();
    connections[0]!.discoveries[0]!.push({ type: 'announced', namespace: ['room', generation] });
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    connections[0]!.subscriptions[0]!.accept();
    connections[0]!.discoveries[0]!.fail(
      new SubscriptionRequestError({ errorCode: 0x0, retryInterval: 0, reason: 'internal error' }),
    );
    await until(() => connections[0]!.discoveries.length === 2, 'discovery reopened during the backoff');
    connections[0]!.discoveries[1]!.push({ type: 'announced', namespace: ['room', generation] });
    await new Promise((resolve) => setTimeout(resolve, 30));
    expect(connections[0]!.subscriptions).toHaveLength(1);
  });

  it('surfaces a request the core cannot encode instead of retrying it', async () => {
    const { subscriber, connections } = await subscriberWith();
    const { MoqtProtocolError } = await import('../packages/moq-core/src/index.js');
    connections[0]!.subscribe = () => {
      throw new MoqtProtocolError('field too long to encode');
    };
    const errors: unknown[] = [];
    subscriber.want('v', { namespace: ['room'], track: 'v' }, { onError: (e) => errors.push(e) });
    await until(() => errors.length === 1, 'onError');
    expect(errors[0]).toBeInstanceOf(MoqtProtocolError);
  });
});

describe('PR review fixes: Codex pass 4', () => {
  async function subscriberWith() {
    const connections: FakeSubscriber[] = [];
    const subscriber = await superviseRelaySubscriber(
      async () => {
        const fake = fakeSubscriber();
        connections.push(fake);
        return fake;
      },
      { url: 'https://relay.example.com/moq', reconnect: fast },
    );
    cleanup.push(() => subscriber.close());
    return { subscriber, connections };
  }

  it('lets a synchronous replacement with an overlapping root win', async () => {
    const { subscriber, connections } = await subscriberWith();
    const errors: unknown[] = [];
    subscriber.want('a', { namespace: ['room'], track: 'v', generations: true }, { onError: (e) => errors.push(e) });
    subscriber.want(
      'a',
      { namespace: ['room', 'alice'], track: 'v', generations: true },
      { onError: (e) => errors.push(e) },
    );
    await until(() => connections[0]!.discoveries.length > 0, 'discovery');
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(connections[0]!.discoveries.map((d) => d.prefix)).toEqual([['room', 'alice']]);
    expect(errors).toEqual([]);
  });

  it('observes a promise a handler returns instead of leaving it unhandled', async () => {
    const { subscriber, connections } = await subscriberWith();
    const logged: unknown[] = [];
    const original = console.error;
    console.error = (error: unknown) => logged.push(error);
    try {
      subscriber.want('v', { namespace: ['room'], track: 'v' }, { onObject: () => Promise.reject(new Error('boom')) });
      await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
      connections[0]!.subscriptions[0]!.accept();
      connections[0]!.subscriptions[0]!.object(0);
      await new Promise((resolve) => setTimeout(resolve, 10));
    } finally {
      console.error = original;
    }
    expect(String(logged[0])).toContain('onObject returned a promise');
  });

  it('surfaces a permanent discovery failure seen while backing off', async () => {
    const { subscriber, connections } = await subscriberWith();
    const { SubscriptionRequestError } = await import('../src/subscription.js');
    const errors: unknown[] = [];
    subscriber.want(
      'v',
      { namespace: ['room'], track: 'v', generations: true, retry: { initialDelayMs: 60_000, maxDelayMs: 60_000 } },
      { onError: (e) => errors.push(e) },
    );
    await until(() => connections[0]!.discoveries.length === 1, 'discovery');
    connections[0]!.discoveries[0]!.push({ type: 'announced', namespace: ['room', newGeneration()] });
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    connections[0]!.subscriptions[0]!.reject({ errorCode: 0x10, retryInterval: 0, reason: 'not found' });
    // The backoff holds the discovery; the relay now refuses it for good.
    await new Promise((resolve) => setTimeout(resolve, 10));
    connections[0]!.discoveries[0]!.fail(
      new SubscriptionRequestError({ errorCode: 0x1, retryInterval: 0, reason: 'unauthorized' }),
    );
    await until(() => errors.length === 1, 'onError');
  });
});

describe('callback failures and progress (#272)', () => {
  const url = 'https://relay.example.com/moq';
  const boom = new Error('callback failed');

  function publishers() {
    const connections: FakePublisher[] = [];
    const connect = async (options: ConnectRelayPublisherOptions) => {
      const fake = fakePublisher([...options.namespace]);
      connections.push(fake);
      return fake;
    };
    return { connections, connect };
  }

  function subscribers() {
    const connections: FakeSubscriber[] = [];
    const connect = async () => {
      const fake = fakeSubscriber();
      connections.push(fake);
      return fake;
    };
    return { connections, connect };
  }

  const throwOn =
    (when: string) =>
    (status: string): void => {
      if (status === when) throw boom;
    };

  it('rejects connectSupervisedPublisher and closes the connection when a callback throws on the first', async () => {
    const live = publishers();
    await expect(
      superviseRelayPublisher(live.connect, { url, namespace: ['room'], onStatus: throwOn('live') }),
    ).rejects.toBe(boom);
    await until(() => live.connections[0]!.closeCalls === 1, 'first connection closed');

    const generation = publishers();
    await expect(
      superviseRelayPublisher(generation.connect, {
        url,
        namespace: ['room'],
        onGeneration: () => {
          throw boom;
        },
      }),
    ).rejects.toBe(boom);
    await until(() => generation.connections[0]!.closeCalls === 1, 'first connection closed');
  });

  it('stops the publisher with the error when a callback throws on a later generation', async () => {
    let generations = 0;
    const secondGeneration = () => {
      generations += 1;
      if (generations === 2) throw boom;
    };
    for (const callbacks of [{ onStatus: throwOn('reconnecting') }, { onGeneration: secondGeneration }]) {
      const { connections, connect } = publishers();
      const publisher = await superviseRelayPublisher(connect, {
        url,
        namespace: ['room'],
        reconnect: fast,
        ...callbacks,
      });
      connections[0]!.end(new Error('lost'));
      await expect(publisher.closed).resolves.toEqual({ error: boom });
      expect(publisher.status).toBe('closed');
      expect(publisher.generation).toBeUndefined();
      await new Promise((resolve) => setTimeout(resolve, 10));
      // Nothing reconnects after the stop, a generation the callback threw on is closed, and so is the one that ended
      // (closing it waits for whatever it still drains).
      expect(connections.map((connection) => connection.closeCalls)).toEqual(connections.map(() => 1));
    }
  });

  it('settles the publisher closed when onStatus throws reporting it', async () => {
    const { connect } = publishers();
    const publisher = await superviseRelayPublisher(connect, { url, namespace: ['room'], onStatus: throwOn('closed') });
    await expect(publisher.close()).rejects.toBe(boom);
    await expect(publisher.closed).resolves.toEqual({});
    expect(publisher.status).toBe('closed');

    const owner = new AbortController();
    const reason = new Error('owner done');
    const aborted = await superviseRelayPublisher(publishers().connect, {
      url,
      namespace: ['room'],
      onStatus: throwOn('closed'),
      signal: owner.signal,
    });
    owner.abort(reason);
    await expect(aborted.closed).resolves.toEqual({ error: reason });
  });

  it('rejects connectSupervisedSubscriber and closes the connection when onStatus throws on the first', async () => {
    const { connections, connect } = subscribers();
    await expect(superviseRelaySubscriber(connect, { url, onStatus: throwOn('live') })).rejects.toBe(boom);
    await expect(connections[0]!.closed).resolves.toEqual({});
  });

  it('stops the subscriber with the error when onStatus throws after the first connection', async () => {
    const { connections, connect } = subscribers();
    const subscriber = await superviseRelaySubscriber(connect, {
      url,
      reconnect: fast,
      onStatus: throwOn('reconnecting'),
    });
    connections[0]!.end(new Error('lost'));
    await expect(subscriber.closed).resolves.toEqual({ error: boom });
    expect(subscriber.status).toBe('closed');
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(connections).toHaveLength(1);
  });

  it('settles the subscriber closed when onStatus throws reporting it', async () => {
    const subscriber = await superviseRelaySubscriber(subscribers().connect, { url, onStatus: throwOn('closed') });
    expect(() => subscriber.close()).toThrow(boom);
    await expect(subscriber.closed).resolves.toEqual({});
    expect(subscriber.status).toBe('closed');

    const owner = new AbortController();
    const reason = new Error('owner done');
    const aborted = await superviseRelaySubscriber(subscribers().connect, {
      url,
      onStatus: throwOn('closed'),
      signal: owner.signal,
    });
    owner.abort(reason);
    await expect(aborted.closed).resolves.toEqual({ error: reason });
  });

  async function silenced(body: (logged: unknown[]) => Promise<void>): Promise<unknown[]> {
    const logged: unknown[] = [];
    const original = console.error;
    console.error = (error: unknown) => logged.push(error);
    try {
      await body(logged);
    } finally {
      console.error = original;
    }
    return logged;
  }

  it('keeps a want subscribed when onRestarted throws, and logs the failure', async () => {
    const { connections, connect } = subscribers();
    const subscriber = await superviseRelaySubscriber(connect, { url });
    cleanup.push(() => subscriber.close());
    const objects: number[] = [];
    const logged = await silenced(async () => {
      subscriber.want(
        'v',
        { namespace: ['room'], track: 'v', retry: fast },
        {
          onObject: (object) => objects.push(object.groupId),
          onRestarted: () => {
            throw boom;
          },
        },
      );
      await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
      connections[0]!.subscriptions[0]!.accept();
      connections[0]!.subscriptions[0]!.done();
      await until(() => connections[0]!.subscriptions.length === 2, 'resubscribed despite the throwing callback');
    });
    connections[0]!.subscriptions[1]!.accept();
    connections[0]!.subscriptions[1]!.object(7);
    expect(objects).toEqual([7]);
    expect(logged).toHaveLength(1);
    expect((logged[0] as Error).cause).toBe(boom);
  });

  it('forgets a want whose loop fails unexpectedly, here a throwing onError, and logs it', async () => {
    const { connections, connect } = subscribers();
    const subscriber = await superviseRelaySubscriber(connect, { url });
    cleanup.push(() => subscriber.close());
    const logged = await silenced(async (logged) => {
      subscriber.want(
        'v',
        { namespace: ['room'], track: 'v' },
        {
          onError: () => {
            throw boom;
          },
        },
      );
      await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
      connections[0]!.subscriptions[0]!.reject({ errorCode: 0x1, retryInterval: 0, reason: 'unauthorized' });
      await until(() => logged.length === 1, 'logged');
    });
    expect((logged[0] as Error).cause).toBe(boom);
    // Forgotten: wanting the same key again subscribes afresh instead of swapping handlers on a dead entry.
    subscriber.want('v', { namespace: ['room'], track: 'v' });
    await until(() => connections[0]!.subscriptions.length === 2, 'subscribed again');
  });

  it('counts only a later group as progress: cached groups replayed newest first do not reset the backoff', async () => {
    const { connections, connect } = subscribers();
    const subscriber = await superviseRelaySubscriber(connect, { url });
    cleanup.push(() => subscriber.close());
    subscriber.want('v', { namespace: ['room'], track: 'v', retry: { initialDelayMs: 40, maxDelayMs: 1_000 } });
    const started: number[] = [];
    for (let count = 1; count <= 4; count++) {
      await until(() => connections[0]!.subscriptions.length === count, `subscription ${count}`);
      started.push(performance.now());
      // A finished track still announced: its cached groups, newest first, then a done.
      const subscription = connections[0]!.subscriptions.at(-1)!;
      subscription.accept();
      subscription.object(10);
      subscription.object(9);
      subscription.done();
    }
    // The delays keep doubling (20-40, 40-80, 80-160 ms): nothing reset the backoff.
    expect(started[3]! - started[2]!).toBeGreaterThanOrEqual(80);
  });

  it('counts no status object as progress: the end-of-track marker after a replayed group does not reset the backoff', async () => {
    const { connections, connect } = subscribers();
    const subscriber = await superviseRelaySubscriber(connect, { url });
    cleanup.push(() => subscriber.close());
    subscriber.want('v', { namespace: ['room'], track: 'v', retry: { initialDelayMs: 40, maxDelayMs: 1_000 } });
    const started: number[] = [];
    for (let count = 1; count <= 4; count++) {
      await until(() => connections[0]!.subscriptions.length === count, `subscription ${count}`, 2_000);
      started.push(performance.now());
      // A finished track while its publisher stays connected: the cached last group, the end-of-track status object
      // one group later, then TRACK_ENDED.
      const subscription = connections[0]!.subscriptions.at(-1)!;
      subscription.accept();
      subscription.object(10);
      subscription.handlers.onObject?.({
        groupId: 11,
        objectId: 0,
        status: 'end-of-track',
        properties: [],
        payload: new Uint8Array(),
      } as never);
      subscription.done();
    }
    expect(started[3]! - started[2]!).toBeGreaterThanOrEqual(80);
  });
});

function done(subscription: FakeSubscriber['subscriptions'][number], statusCode: number) {
  subscription.handlers.onPublisherDone?.({ statusCode, streamCount: 0, reason: 'done' });
}

describe('waking on the namespace announced again', () => {
  const slow = { initialDelayMs: 10_000, maxDelayMs: 10_000 };

  async function start() {
    const connections: FakeSubscriber[] = [];
    const subscriber = await superviseRelaySubscriber(
      async () => {
        const fake = fakeSubscriber();
        connections.push(fake);
        return fake;
      },
      { url: 'https://relay.example.com/moq', reconnect: fast },
    );
    cleanup.push(() => subscriber.close());
    return { subscriber, connections };
  }

  it('resubscribes at once when the namespace is announced after a done, not after the backoff', async () => {
    const { subscriber, connections } = await start();
    const restarted: string[] = [];
    subscriber.want(
      'v',
      { namespace: ['room', 'alice'], track: 'v', retry: slow },
      { onRestarted: (info) => restarted.push(info.reason) },
    );
    const fake = () => connections[0]!;
    await until(() => fake().subscriptions.length === 1, 'subscribed');
    fake().subscriptions[0]!.accept();
    done(fake().subscriptions[0]!, 0);
    await until(() => fake().discoveries.length === 1, 'watching the namespace');
    expect(fake().discoveries[0]!.prefix).toEqual(['room', 'alice']);
    expect(fake().subscriptions).toHaveLength(1);
    // Already announced as the watch starts, after INTERNAL_ERROR: the new publisher.
    fake().discoveries[0]!.push({ type: 'announced', namespace: ['room', 'alice'] });
    await until(() => fake().subscriptions.length === 2, 'resubscribed on the announcement');
    expect(restarted).toEqual(['publisher-done']);
  });

  it('ignores a deeper namespace under the watched one', async () => {
    const { subscriber, connections } = await start();
    subscriber.want('v', { namespace: ['room'], track: 'v', retry: slow });
    const fake = () => connections[0]!;
    await until(() => fake().subscriptions.length === 1, 'subscribed');
    fake().subscriptions[0]!.accept();
    done(fake().subscriptions[0]!, 0);
    await until(() => fake().discoveries.length === 1, 'watching the namespace');
    fake().discoveries[0]!.push({ type: 'announced', namespace: ['room', 'bob'] });
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(fake().subscriptions).toHaveLength(1);
  });

  it('after TRACK_ENDED waits for the namespace to be withdrawn and announced again, not its announcement as the watch starts', async () => {
    const { subscriber, connections } = await start();
    subscriber.want('v', { namespace: ['room'], track: 'v', retry: slow });
    const fake = () => connections[0]!;
    await until(() => fake().subscriptions.length === 1, 'subscribed');
    fake().subscriptions[0]!.accept();
    fake().subscriptions[0]!.done(); // TRACK_ENDED
    await until(() => fake().discoveries.length === 1, 'watching the namespace');
    const discovery = fake().discoveries[0]!;
    // Still announced for the publisher that ended the track.
    discovery.push({ type: 'announced', namespace: ['room'] });
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(fake().subscriptions).toHaveLength(1);
    discovery.push({ type: 'unannounced', namespace: ['room'] });
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(fake().subscriptions).toHaveLength(1);
    discovery.push({ type: 'announced', namespace: ['room'] });
    await until(() => fake().subscriptions.length === 2, 'resubscribed on the return');
  });

  it('after TRACK_ENDED still resubscribes after the backoff, its slow fallback', async () => {
    const { subscriber, connections } = await start();
    subscriber.want('v', { namespace: ['room'], track: 'v', retry: { initialDelayMs: 60, maxDelayMs: 60 } });
    const fake = () => connections[0]!;
    await until(() => fake().subscriptions.length === 1, 'subscribed');
    fake().subscriptions[0]!.accept();
    fake().subscriptions[0]!.done();
    await until(() => fake().discoveries.length === 1, 'watching the namespace');
    fake().discoveries[0]!.push({ type: 'announced', namespace: ['room'] });
    await until(() => fake().subscriptions.length === 2, 'resubscribed after the backoff');
  });

  it('a catch-up never passes through the retry loop: it opens at once, and a later TRACK_ENDED still waits for the return', async () => {
    const { subscriber, connections } = await start();
    const restarted: string[] = [];
    subscriber.want(
      'v',
      { namespace: ['room'], track: 'v', retry: slow },
      {
        onRestarted: ({ reason }) => restarted.push(reason),
      },
    );
    const fake = () => connections[0]!;
    await until(() => fake().subscriptions.length === 1, 'subscribed');
    const late = fake().subscriptions[0]!;
    late.accept();
    late.object(1);
    late.object(2);
    // The late subscription progressed, so the replacement opens now, not after the 10 s backoff.
    subscriber.catchUp('v');
    await until(() => fake().subscriptions.length === 2, 'replacement at once');
    const replacement = fake().subscriptions[1]!;
    // Made before the break: the late subscription stays until the replacement delivers.
    expect(late.cancelled).toBe(false);
    replacement.accept();
    replacement.object(9);
    expect(late.cancelled).toBe(true);
    expect(restarted).toEqual(['catch-up']);
    replacement.done(); // TRACK_ENDED
    await until(() => fake().discoveries.length === 1, 'watching the namespace');
    const discovery = fake().discoveries[0]!;
    discovery.push({ type: 'announced', namespace: ['room'] });
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(fake().subscriptions).toHaveLength(2);
    discovery.push({ type: 'unannounced', namespace: ['room'] });
    discovery.push({ type: 'announced', namespace: ['room'] });
    await until(() => fake().subscriptions.length === 3, 'resubscribed on the return');
    expect(restarted).toEqual(['catch-up', 'publisher-done']);
  });

  it('holds one watch across refused attempts and wakes only on an announcement after the latest attempt', async () => {
    const { subscriber, connections } = await start();
    subscriber.want('v', { namespace: ['room'], track: 'v', retry: slow });
    const fake = () => connections[0]!;
    await until(() => fake().subscriptions.length === 1, 'subscribed');
    fake().subscriptions[0]!.accept();
    done(fake().subscriptions[0]!, 0);
    await until(() => fake().discoveries.length === 1, 'watching the namespace');
    const discovery = fake().discoveries[0]!;
    discovery.push({ type: 'announced', namespace: ['room'] });
    await until(() => fake().subscriptions.length === 2, 'woken');
    // The announce race: refused, while the namespace stays announced.
    fake().subscriptions[1]!.reject(UNROUTABLE);
    await new Promise((resolve) => setTimeout(resolve, 50));
    // The same announcement does not wake the next wait, and no second request was opened.
    expect(fake().subscriptions).toHaveLength(2);
    expect(fake().discoveries).toHaveLength(1);
    expect(discovery.closed).toBe(false);
    discovery.push({ type: 'unannounced', namespace: ['room'] });
    discovery.push({ type: 'announced', namespace: ['room'] });
    await until(() => fake().subscriptions.length === 3, 'woken again');
    fake().subscriptions[2]!.accept();
    fake().subscriptions[2]!.object(1);
  });

  it("does not wake on what another want's shared watch saw before this want's latest attempt", async () => {
    const { subscriber, connections } = await start();
    const fake = () => connections[0]!;
    const of = (track: string) => fake().subscriptions.filter((s) => s.options.track === track);
    subscriber.want('a', { namespace: ['room'], track: 'a', retry: slow });
    await until(() => of('a').length === 1, 'a subscribed');
    of('a')[0]!.accept();
    done(of('a')[0]!, 0);
    await until(() => fake().discoveries.length === 1, 'a watches the namespace');
    const discovery = fake().discoveries[0]!;
    // Withdrawn and announced again while want a waits: a return the watch saw.
    discovery.push({ type: 'unannounced', namespace: ['room'] });
    discovery.push({ type: 'announced', namespace: ['room'] });
    await until(() => of('a').length === 2, 'a woken');
    // Left unanswered, so want a keeps holding the watch.
    // Want b's first attempt starts after that return; its TRACK_ENDED must wait for a later one.
    subscriber.want('b', { namespace: ['room'], track: 'b', retry: slow });
    await until(() => of('b').length === 1, 'b subscribed');
    of('b')[0]!.accept();
    of('b')[0]!.done();
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(of('b')).toHaveLength(1);
    expect(fake().discoveries).toHaveLength(1);
    discovery.push({ type: 'unannounced', namespace: ['room'] });
    discovery.push({ type: 'announced', namespace: ['room'] });
    await until(() => of('b').length === 2, 'b woken by a later return');
  });

  it('waits on the watch kept for reuse when it covers the namespace, rather than go without one', async () => {
    const { subscriber, connections } = await start();
    const fake = () => connections[0]!;
    const of = (track: string) => fake().subscriptions.filter((s) => s.options.track === track);
    subscriber.want('x', { namespace: ['room'], track: 'x', retry: slow });
    await until(() => of('x').length === 1, 'x subscribed');
    of('x')[0]!.accept();
    done(of('x')[0]!, 0);
    await until(() => fake().discoveries.length === 1, 'x watches its namespace');
    fake().discoveries[0]!.push({ type: 'announced', namespace: ['room'] });
    await until(() => of('x').length === 2, 'x woken');
    // Accepted: want x lets go of the watch, which is kept a moment for reuse.
    of('x')[1]!.accept();
    expect(fake().discoveries[0]!.closed).toBe(false);
    subscriber.want('y', { namespace: ['room', 'alice'], track: 'y', retry: slow });
    await until(() => of('y').length === 1, 'y subscribed');
    of('y')[0]!.accept();
    done(of('y')[0]!, 0);
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(fake().discoveries).toHaveLength(1);
    expect(fake().discoveries[0]!.closed).toBe(false);
    fake().discoveries[0]!.push({ type: 'announced', namespace: ['room', 'alice'] });
    await until(() => of('y').length === 2, 'y woken by the shared watch');
  });

  it('falls back to the backoff when the watch fails', async () => {
    const { subscriber, connections } = await start();
    subscriber.want('v', { namespace: ['room'], track: 'v', retry: { initialDelayMs: 60, maxDelayMs: 60 } });
    const fake = () => connections[0]!;
    await until(() => fake().subscriptions.length === 1, 'subscribed');
    fake().subscriptions[0]!.accept();
    done(fake().subscriptions[0]!, 0);
    await until(() => fake().discoveries.length === 1, 'watching the namespace');
    fake().discoveries[0]!.fail(new RelayError('PREFIX_OVERLAP', 'overlap', 'subscription'));
    await until(() => fake().subscriptions.length === 2, 'resubscribed after the backoff');
  });

  it("moves under a followed root's discovery: the overlapping watch is replaced and that want still wakes", async () => {
    const { subscriber, connections } = await start();
    const errors: unknown[] = [];
    subscriber.want('v', { namespace: ['room', 'alice'], track: 'v', retry: slow });
    const fake = () => connections[0]!;
    await until(() => fake().subscriptions.length === 1, 'subscribed');
    fake().subscriptions[0]!.accept();
    done(fake().subscriptions[0]!, 0);
    await until(() => fake().discoveries.length === 1, 'watching the namespace');
    subscriber.want(
      'g',
      { namespace: ['room'], track: 'g', generations: true, retry: fast },
      { onError: (error) => errors.push(error) },
    );
    await until(() => fake().discoveries.length === 2, 'the root discovered');
    expect(fake().discoveries[0]!.closed).toBe(true);
    expect(fake().discoveries[1]!.prefix).toEqual(['room']);
    expect(errors).toEqual([]);
    const v = () => fake().subscriptions.filter((s) => s.options.track === 'v');
    fake().discoveries[1]!.push({ type: 'announced', namespace: ['room', 'alice'] });
    await until(() => v().length === 2, 'v woken through the root discovery');
  });

  it("shares one request with a publishing-roots view over the namespace: the view and the want's wake both work", async () => {
    const { subscriber, connections } = await start();
    const fake = () => connections[0]!;
    const changes: { added: string[]; removed: string[] }[] = [];
    const errors: unknown[] = [];
    subscriber.publishingRoots(
      { prefix: ['room'] },
      {
        onChanged: (change) =>
          changes.push({ added: change.added.map((m) => m.id), removed: change.removed.map((m) => m.id) }),
        onError: (error) => errors.push(error),
      },
    );
    await until(() => fake().discoveries.length === 1, 'the view discovers the root');
    fake().discoveries[0]!.push({ type: 'announced', namespace: ['room', 'alice'] });
    fake().discoveries[0]!.push({ type: 'loaded' });
    await until(() => changes.length === 1, 'the view loads');
    subscriber.want('v', { namespace: ['room', 'alice'], track: 'v', retry: slow });
    const v = () => fake().subscriptions.filter((s) => s.options.track === 'v');
    await until(() => v().length === 1, 'subscribed');
    v()[0]!.accept();
    v()[0]!.done(); // TRACK_ENDED
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(fake().discoveries).toHaveLength(1);
    expect(v()).toHaveLength(1);
    fake().discoveries[0]!.push({ type: 'unannounced', namespace: ['room', 'alice'] });
    await until(() => changes.length === 2, 'alice leaves');
    expect(v()).toHaveLength(1);
    fake().discoveries[0]!.push({ type: 'announced', namespace: ['room', 'alice'] });
    await until(() => v().length === 2, 'v woken by the return');
    await until(() => changes.length === 3, 'alice returns');
    expect(changes).toEqual([
      { added: ['alice'], removed: [] },
      { added: [], removed: ['alice'] },
      { added: ['alice'], removed: [] },
    ]);
    expect(errors).toEqual([]);
    expect(fake().discoveries[0]!.closed).toBe(false);
  });
});

describe('make-before-break moves (#282)', () => {
  async function start() {
    const connections: FakeSubscriber[] = [];
    const subscriber = await superviseRelaySubscriber(
      async () => {
        const fake = fakeSubscriber();
        connections.push(fake);
        return fake;
      },
      { url: 'https://relay.example.com/moq', reconnect: fast },
    );
    cleanup.push(() => subscriber.close());
    return { subscriber, connections };
  }

  function recorder() {
    const seen: string[] = [];
    const switched: WantSwitchedInfo[] = [];
    const handlers: WantHandlers = {
      onSubscribed: (_, { namespace }) => seen.push(`subscribed ${namespace.join('/')}`),
      onFillObject: (object) => seen.push(`filled ${object.groupId}`),
      onObject: (object) => seen.push(`object ${object.groupId}`),
      onSubgroupEnd: ({ groupId }) => seen.push(`end ${groupId}`),
      onPublisherDone: () => seen.push('done'),
      onRestarted: ({ reason }) => seen.push(`restarted ${reason}`),
      onSwitched: (info) => {
        switched.push(info);
        seen.push(
          `switched ${info.from.namespace.join('/')}:${info.from.track} > ${info.to.namespace.join('/')}:${info.to.track}`,
        );
      },
      onError: (error) => seen.push(`error ${(error as RelayError).code}`),
    };
    return { seen, switched, handlers };
  }

  const subs = (connection: FakeSubscriber) => connection.subscriptions;

  /** A want following generations under `room`, subscribed and delivering on the older one. */
  async function onOldGeneration(options: Partial<WantOptions> = {}) {
    const { subscriber, connections } = await start();
    const { seen, switched, handlers } = recorder();
    subscriber.want('v', { namespace: ['room'], track: 'v', generations: true, retry: fast, ...options }, handlers);
    await until(() => connections[0]!.discoveries.length === 1, 'discovery');
    const discovery = connections[0]!.discoveries[0]!;
    const old = newGeneration(1_000);
    const replacement = newGeneration(2_000);
    discovery.push({ type: 'announced', namespace: ['room', old] });
    await until(() => subs(connections[0]!).length === 1, 'subscribe to the old generation');
    const first = subs(connections[0]!)[0]!;
    first.accept();
    first.object(10);
    return { subscriber, connections, seen, switched, discovery, old, replacement, first };
  }

  it('keeps the old generation delivering until the new one delivers, then reports a switch, not a restart', async () => {
    const { connections, seen, switched, discovery, old, replacement, first } = await onOldGeneration();
    discovery.push({ type: 'announced', namespace: ['room', replacement] });
    await until(() => subs(connections[0]!).length === 2, 'replacement opened');
    const second = subs(connections[0]!)[1]!;
    expect(second.options.namespace).toEqual(['room', replacement]);
    first.object(11);
    second.accept();
    first.object(12);
    expect(first.cancelled).toBe(false);
    second.object(0);
    expect(first.cancelled).toBe(true);
    first.object(13);
    second.object(1);
    expect(seen).toEqual([
      `subscribed room/${old}`,
      'object 10',
      'object 11',
      'object 12',
      `switched room/${old}:v > room/${replacement}:v`,
      'object 0',
      'object 1',
    ]);
    expect(switched[0]!.subscribed.trackAlias).toBe(1);
  });

  it('cuts over on the first object until accepts, discarding the ones it refuses', async () => {
    const { connections, seen, discovery, replacement, first } = await onOldGeneration({
      until: (object) => object.groupId >= 5,
    });
    discovery.push({ type: 'announced', namespace: ['room', replacement] });
    await until(() => subs(connections[0]!).length === 2, 'replacement opened');
    const second = subs(connections[0]!)[1]!;
    second.accept();
    second.object(3);
    first.object(11);
    second.object(5);
    expect(seen.slice(1)).toEqual(['object 10', 'object 11', expect.stringMatching(/^switched/), 'object 5']);
  });

  it('follows the cutover object with the later groups that reached the replacement early', async () => {
    const { connections, seen, discovery, replacement } = await onOldGeneration({
      until: (object) => object.groupId === 5,
    });
    discovery.push({ type: 'announced', namespace: ['room', replacement] });
    await until(() => subs(connections[0]!).length === 2, 'replacement opened');
    const second = subs(connections[0]!)[1]!;
    second.accept();
    second.object(6); // ahead: refused, held
    second.handlers.onSubgroupEnd?.({ groupId: 6, subgroupId: 0, endOfGroup: true });
    second.object(3); // earlier than the cutover: the old subscription's to deliver
    second.object(5);
    expect(seen.slice(1)).toEqual(['object 10', expect.stringMatching(/^switched/), 'object 5', 'object 6', 'end 6']);
  });

  it('drains the old subscription: its groups up to the largest delivered still arrive, for drainMs', async () => {
    const { connections, seen, discovery, replacement, first } = await onOldGeneration({ drainMs: 30 });
    discovery.push({ type: 'announced', namespace: ['room', replacement] });
    await until(() => subs(connections[0]!).length === 2, 'replacement opened');
    const second = subs(connections[0]!)[1]!;
    first.object(12);
    second.accept();
    second.object(0);
    expect(first.cancelled).toBe(false);
    first.object(11); // in flight, older than the largest it delivered
    first.handlers.onSubgroupEnd?.({ groupId: 11, subgroupId: 0, endOfGroup: true });
    first.object(13); // later than the cutover: discarded
    await until(() => first.cancelled, 'drain over');
    expect(seen.slice(1)).toEqual([
      'object 10',
      'object 12',
      expect.stringMatching(/^switched/),
      'object 0',
      'object 11',
      'end 11',
    ]);
  });

  it('moves a re-want with another track make-before-break, delivering to the new handlers', async () => {
    const { subscriber, connections } = await start();
    const before = recorder();
    const after = recorder();
    subscriber.want('v', { namespace: ['room'], track: 'video-lo' }, before.handlers);
    await until(() => subs(connections[0]!).length === 1, 'subscribe');
    const lo = subs(connections[0]!)[0]!;
    lo.accept();
    lo.object(1);
    subscriber.want('v', { namespace: ['room'], track: 'video-hi' }, after.handlers);
    await until(() => subs(connections[0]!).length === 2, 'pending move');
    const hi = subs(connections[0]!)[1]!;
    expect(hi.options.track).toBe('video-hi');
    lo.object(2);
    hi.accept();
    hi.object(7);
    expect(lo.cancelled).toBe(true);
    expect(before.seen).toEqual(['subscribed room', 'object 1']);
    expect(after.seen).toEqual(['object 2', 'switched room:video-lo > room:video-hi', 'object 7']);
    expect(after.switched[0]).toMatchObject({ from: { track: 'video-lo' }, to: { track: 'video-hi' } });
  });

  it('moves on new parameters alone', async () => {
    const { subscriber, connections } = await start();
    const { seen, handlers } = recorder();
    subscriber.want('v', { namespace: ['room'], track: 'v' }, handlers);
    await until(() => subs(connections[0]!).length === 1, 'subscribe');
    subs(connections[0]!)[0]!.accept();
    subscriber.want('v', { namespace: ['room'], track: 'v', parameters: { subscriberPriority: 1 } }, handlers);
    await until(() => subs(connections[0]!).length === 2, 'pending move');
    expect(subs(connections[0]!)[1]!.options.parameters).toEqual({ subscriberPriority: 1 });
    subs(connections[0]!)[1]!.accept();
    subs(connections[0]!)[1]!.object(0);
    expect(seen).toEqual(['subscribed room', 'switched room:v > room:v', 'object 0']);
  });

  it('replaces an unanswered subscription at once, with nothing to report', async () => {
    const { subscriber, connections } = await start();
    const { seen, handlers } = recorder();
    subscriber.want('v', { namespace: ['room'], track: 'a' }, handlers);
    await until(() => subs(connections[0]!).length === 1, 'subscribe');
    subscriber.want('v', { namespace: ['room'], track: 'b' }, handlers);
    await until(() => subs(connections[0]!).length === 2, 'replacement');
    expect(subs(connections[0]!)[0]!.cancelled).toBe(true);
    subs(connections[0]!)[1]!.accept();
    expect(seen).toEqual(['subscribed room']);
  });

  it('cancels a pending move when the want asks for the active track again, and supersedes one with another', async () => {
    const { subscriber, connections } = await start();
    const { seen, handlers } = recorder();
    subscriber.want('v', { namespace: ['room'], track: 'a' }, handlers);
    await until(() => subs(connections[0]!).length === 1, 'subscribe');
    const a = subs(connections[0]!)[0]!;
    a.accept();
    subscriber.want('v', { namespace: ['room'], track: 'b' }, handlers);
    await until(() => subs(connections[0]!).length === 2, 'pending b');
    subscriber.want('v', { namespace: ['room'], track: 'c' }, handlers);
    await until(() => subs(connections[0]!).length === 3, 'pending c');
    expect(subs(connections[0]!)[1]!.cancelled).toBe(true);
    subscriber.want('v', { namespace: ['room'], track: 'a' }, handlers);
    expect(subs(connections[0]!)[2]!.cancelled).toBe(true);
    a.object(4);
    expect(a.cancelled).toBe(false);
    expect(seen).toEqual(['subscribed room', 'object 4']);
  });

  it('keeps the old subscription delivering when the replacement is refused, and retries the move', async () => {
    const { connections, seen, discovery, replacement, first } = await onOldGeneration();
    discovery.push({ type: 'announced', namespace: ['room', replacement] });
    await until(() => subs(connections[0]!).length === 2, 'replacement opened');
    subs(connections[0]!)[1]!.reject(UNROUTABLE);
    await until(() => subs(connections[0]!).length === 3, 'move retried');
    expect(first.cancelled).toBe(false);
    first.object(11);
    subs(connections[0]!)[2]!.accept();
    subs(connections[0]!)[2]!.object(0);
    expect(seen.slice(1)).toEqual(['object 10', 'object 11', expect.stringMatching(/^switched/), 'object 0']);
  });

  it('surfaces a replacement refused for good and stops the want', async () => {
    const { connections, seen, discovery, replacement, first } = await onOldGeneration();
    discovery.push({ type: 'announced', namespace: ['room', replacement] });
    await until(() => subs(connections[0]!).length === 2, 'replacement opened');
    subs(connections[0]!)[1]!.reject({ errorCode: 0x1, retryInterval: 0, reason: 'unauthorized' });
    await until(() => seen.includes('error SUBSCRIPTION_REQUEST_FAILED'), 'error');
    expect(first.cancelled).toBe(true);
    expect(seen).not.toContain('restarted generation');
  });

  it('waits for a newer generation after TRACK_ENDED instead of replaying the cached group', async () => {
    const { connections, seen, discovery, replacement, first } = await onOldGeneration();
    first.done();
    await until(() => seen.includes('restarted publisher-done'), 'restart');
    await new Promise((resolve) => setTimeout(resolve, 20)); // beyond the zero retry delay
    expect(subs(connections[0]!)).toHaveLength(1);
    discovery.push({ type: 'announced', namespace: ['room', replacement] });
    await until(() => subs(connections[0]!).length === 2, 'replacement opened');
    const second = subs(connections[0]!)[1]!;
    expect(second.options.namespace).toEqual(['room', replacement]);
    second.accept();
    second.object(0);
    expect(seen.at(-1)).toBe('object 0');
  });

  it('skips the ended generation and older ones when rediscovering after a reconnect', async () => {
    const { connections, seen, old, replacement, first } = await onOldGeneration();
    first.done();
    await until(() => seen.includes('restarted publisher-done'), 'restart');
    connections[0]!.end(new Error('lost'));
    await until(() => connections[1]?.discoveries.length === 1, 'rediscovered');
    const next = connections[1]!;
    const discovery = next.discoveries[0]!;
    for (const generation of [newGeneration(500), old]) {
      discovery.push({ type: 'announced', namespace: ['room', generation] });
      await new Promise((resolve) => setTimeout(resolve, 10));
      expect(subs(next)).toHaveLength(0);
    }
    discovery.push({ type: 'announced', namespace: ['room', replacement] });
    await until(() => subs(next).length > 0, 'subscribed');
    expect(subs(next)[0]!.options.namespace).toEqual(['room', replacement]);
  });

  it('drains the final stream after TRACK_ENDED without replaying it', async () => {
    const { first, seen } = await onOldGeneration();
    first.handlers.onSubgroupEnd?.({ groupId: 10, subgroupId: 0, endOfGroup: true });
    first.handlers.onPublisherDone?.({ statusCode: 2, streamCount: 2, reason: 'track ended' });
    await new Promise((resolve) => setTimeout(resolve, 10));
    first.object(11);
    first.handlers.onSubgroupEnd?.({ groupId: 11, subgroupId: 0, endOfGroup: true });
    await until(() => first.cancelled, 'stream count reached', 500);
    await until(() => seen.includes('restarted publisher-done'), 'restart');
    expect(seen.slice(-4)).toEqual(['done', 'object 11', 'end 11', 'restarted publisher-done']);
  });

  it('delivers what a fill fetches during the final drain after TRACK_ENDED', async () => {
    const { subscriber, first, seen } = await onOldGeneration();
    const fill = subscriber.fill('v', { startGroup: 4, endGroup: 5 });
    first.fills[0]!.object(4);
    first.handlers.onPublisherDone?.({ statusCode: 2, streamCount: 1, reason: 'track ended' });
    first.fills[0]!.object(5);
    first.fills[0]!.end({ kind: 'complete', objects: 2, failedGroups: [] });
    await expect(fill!.ended).resolves.toMatchObject({ kind: 'complete', objects: 2 });
    expect(seen.slice(-3)).toEqual(['filled 4', 'done', 'filled 5']);
  });

  it('bounds the final drain when TRACK_ENDED has no stream count', async () => {
    const { first } = await onOldGeneration();
    first.handlers.onPublisherDone?.({ statusCode: 2, streamCount: undefined, reason: 'track ended' });
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(first.cancelled).toBe(false);
    await until(() => first.cancelled, 'drain timed out', 2_000);
  });

  it('remembers both finished tracks when re-wanting on the same generation', async () => {
    const { subscriber, connections, seen, old, first } = await onOldGeneration();
    first.done();
    await until(() => seen.includes('restarted publisher-done'), 'restart');
    subscriber.want('v', { namespace: ['room'], track: 'audio', generations: true });
    await until(() => subs(connections[0]!).length === 2, 'audio opened');
    const audio = subs(connections[0]!)[1]!;
    expect(audio.options).toMatchObject({ namespace: ['room', old], track: 'audio' });
    audio.accept();
    audio.done();
    await until(() => audio.cancelled, 'audio ended');
    subscriber.want('v', { namespace: ['room'], track: 'v', generations: true });
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(subs(connections[0]!)).toHaveLength(2);
  });

  it('cuts over on the next object, whatever until says, once the old subscription has ended', async () => {
    const { connections, seen, discovery, replacement, first } = await onOldGeneration({ until: () => false });
    discovery.push({ type: 'announced', namespace: ['room', replacement] });
    await until(() => subs(connections[0]!).length === 2, 'replacement opened');
    const second = subs(connections[0]!)[1]!;
    second.accept();
    second.object(0); // refused while the old one still delivers
    first.done(); // the old publisher finished: a supervised publisher's rotation
    expect(first.cancelled).toBe(true);
    second.object(1);
    expect(seen.slice(1)).toEqual(['object 10', 'done', expect.stringMatching(/^switched/), 'object 1']);
  });

  it('backs off a rejected replacement after TRACK_ENDED and reports the old restart', async () => {
    const { connections, seen, discovery, replacement, first } = await onOldGeneration({
      retry: { initialDelayMs: 200, maxDelayMs: 200 },
    });
    discovery.push({ type: 'announced', namespace: ['room', replacement] });
    await until(() => subs(connections[0]!).length === 2, 'replacement opened');
    first.done();
    subs(connections[0]!)[1]!.reject(UNROUTABLE);
    await until(() => seen.includes('restarted publisher-done'), 'restart');
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(subs(connections[0]!)).toHaveLength(2);
    await until(() => subs(connections[0]!).length === 3, 'resubscribe');
    expect(subs(connections[0]!)[2]!.options.namespace).toEqual(['room', replacement]);
  });

  it('cuts over on the object a throwing until was offered, and logs the throw', async () => {
    const logged: unknown[] = [];
    const original = console.error;
    console.error = (error: unknown) => logged.push(error);
    cleanup.push(() => {
      console.error = original;
    });
    const { connections, seen, discovery, replacement } = await onOldGeneration({
      until: () => {
        throw new Error('bad predicate');
      },
    });
    discovery.push({ type: 'announced', namespace: ['room', replacement] });
    await until(() => subs(connections[0]!).length === 2, 'replacement opened');
    subs(connections[0]!)[1]!.accept();
    subs(connections[0]!)[1]!.object(0);
    expect(seen.slice(-2)).toEqual([expect.stringMatching(/^switched/), 'object 0']);
    expect(String((logged[0] as Error).message)).toMatch(/until threw/);
  });

  it('keeps a pending move when the old subscription goes stale, restarting only if the replacement stays silent', async () => {
    const { connections, seen, discovery, replacement, first } = await onOldGeneration({
      staleAfterMs: 40,
      until: () => false,
    });
    discovery.push({ type: 'announced', namespace: ['room', replacement] });
    await until(() => subs(connections[0]!).length === 2, 'replacement opened');
    const second = subs(connections[0]!)[1]!;
    second.accept();
    await until(() => first.cancelled, 'old subscription stale');
    expect(second.cancelled).toBe(false);
    second.object(0); // the old one is gone: cuts over whatever until says
    expect(seen.slice(1)).toEqual(['object 10', expect.stringMatching(/^switched/), 'object 0']);
    await until(() => seen.includes('restarted stale'), 'the replacement went stale too');
  });

  it('replays the held later groups even when a handler throws at the cutover', async () => {
    const logged: unknown[] = [];
    const original = console.error;
    console.error = (error: unknown) => logged.push(error);
    cleanup.push(() => {
      console.error = original;
    });
    const { subscriber, connections } = await start();
    const objects: number[] = [];
    subscriber.want(
      'v',
      { namespace: ['room'], track: 'a', until: (object) => object.groupId === 5 },
      {
        onObject: (object) => {
          objects.push(object.groupId);
          if (object.groupId === 5) throw new Error('decoder failed');
        },
      },
    );
    await until(() => subs(connections[0]!).length === 1, 'subscribe');
    subs(connections[0]!)[0]!.accept();
    subscriber.want(
      'v',
      { namespace: ['room'], track: 'b', until: (object) => object.groupId === 5 },
      {
        onObject: (object) => {
          objects.push(object.groupId);
          if (object.groupId === 5) throw new Error('decoder failed');
        },
      },
    );
    await until(() => subs(connections[0]!).length === 2, 'pending move');
    const b = subs(connections[0]!)[1]!;
    b.accept();
    b.object(6);
    b.object(7);
    b.object(5);
    expect(objects).toEqual([5, 6, 7]);
    expect(logged).toHaveLength(1);
  });

  it("starts a new move target on its own backoff, not the superseded one's", async () => {
    const { subscriber, connections } = await start();
    const retry = { initialDelayMs: 60, maxDelayMs: 60_000 };
    subscriber.want('v', { namespace: ['room'], track: 'a', retry });
    await until(() => subs(connections[0]!).length === 1, 'subscribe');
    subs(connections[0]!)[0]!.accept();
    subscriber.want('v', { namespace: ['room'], track: 'b', retry });
    for (let n = 2; n <= 4; n++) {
      await until(() => subs(connections[0]!).length === n, `move to b, attempt ${n - 1}`);
      subs(connections[0]!)[n - 1]!.reject(UNROUTABLE);
    }
    // b has failed three times: its next retry would wait 240 to 480 ms.
    subscriber.want('v', { namespace: ['room'], track: 'c', retry });
    await until(() => subs(connections[0]!).at(-1)!.options.track === 'c', 'move to c');
    const rejectedAt = Date.now();
    subs(connections[0]!).at(-1)!.reject(UNROUTABLE);
    const count = subs(connections[0]!).length;
    await until(() => subs(connections[0]!).length === count + 1, 'c retried');
    expect(Date.now() - rejectedAt).toBeLessThan(200);
  });

  it('keeps a re-want made after the old target failed for good, and subscribes to the new one', async () => {
    const { subscriber, connections } = await start();
    const { seen, handlers } = recorder();
    subscriber.want('v', { namespace: ['room'], track: 'a' }, handlers);
    await until(() => subs(connections[0]!).length === 1, 'subscribe');
    subs(connections[0]!)[0]!.reject({ errorCode: 0x1, retryInterval: 0, reason: 'unauthorized' });
    await Promise.resolve();
    subscriber.want('v', { namespace: ['room'], track: 'b' }, handlers);
    await until(() => subs(connections[0]!).length === 2, 'subscribe to b');
    expect(subs(connections[0]!)[1]!.options.track).toBe('b');
    expect(seen).toEqual([]);
  });

  it('surfaces a replacement refused for good after a re-want', async () => {
    const { subscriber, connections } = await start();
    const { seen, handlers } = recorder();
    subscriber.want('v', { namespace: ['room'], track: 'a' }, handlers);
    await until(() => subs(connections[0]!).length === 1, 'subscribe');
    subs(connections[0]!)[0]!.accept();
    subscriber.want('v', { namespace: ['room'], track: 'b' }, handlers);
    await until(() => subs(connections[0]!).length === 2, 'pending b');
    subs(connections[0]!)[1]!.reject({ errorCode: 0x1, retryInterval: 0, reason: 'unauthorized' });
    await until(() => seen.includes('error SUBSCRIPTION_REQUEST_FAILED'), 'error');
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(subs(connections[0]!)).toHaveLength(2);
  });

  it('tries a target wanted from onRestarted at once, not after the old backoff', async () => {
    const { subscriber, connections } = await start();
    const retry = { initialDelayMs: 60_000, maxDelayMs: 60_000 };
    let rewanted = false;
    const handlers: WantHandlers = {
      onRestarted: () => {
        if (rewanted) return;
        rewanted = true;
        subscriber.want('v', { namespace: ['room'], track: 'b', retry }, handlers);
      },
    };
    subscriber.want('v', { namespace: ['room'], track: 'a', retry }, handlers);
    await until(() => subs(connections[0]!).length === 1, 'subscribe');
    subs(connections[0]!)[0]!.accept();
    subs(connections[0]!)[0]!.done();
    await until(() => subs(connections[0]!).length === 2, 'b subscribed at once');
    expect(subs(connections[0]!)[1]!.options.track).toBe('b');
  });

  it('cuts over on a replacement object queued in the turn the old subscription ended', async () => {
    const { connections, seen, discovery, replacement, first } = await onOldGeneration({ until: () => false });
    discovery.push({ type: 'announced', namespace: ['room', replacement] });
    await until(() => subs(connections[0]!).length === 2, 'replacement opened');
    const second = subs(connections[0]!)[1]!;
    second.accept();
    // The relay ends the old subscription, and the replacement's object arrives before `ended` settles.
    first.terminate({ errorCode: 0x0, retryInterval: 0, reason: 'internal' });
    second.object(0);
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(seen.slice(1)).toEqual(['object 10', expect.stringMatching(/^switched/), 'object 0']);
  });

  it('reports a restart when a re-want supersedes a move that failed for good', async () => {
    const { subscriber, connections } = await start();
    const { seen, handlers } = recorder();
    subscriber.want('v', { namespace: ['room'], track: 'a' }, handlers);
    await until(() => subs(connections[0]!).length === 1, 'subscribe');
    subs(connections[0]!)[0]!.accept();
    subscriber.want('v', { namespace: ['room'], track: 'b' }, handlers);
    await until(() => subs(connections[0]!).length === 2, 'pending b');
    subs(connections[0]!)[1]!.reject({ errorCode: 0x1, retryInterval: 0, reason: 'unauthorized' });
    await Promise.resolve();
    subscriber.want('v', { namespace: ['room'], track: 'c' }, handlers);
    await until(() => subs(connections[0]!).length === 3, 'subscribe to c');
    subs(connections[0]!)[2]!.accept();
    expect(seen).toEqual(['subscribed room', 'restarted terminated', 'subscribed room']);
  });

  it("keeps the old subscription's reason when a re-want supersedes a move that failed for good", async () => {
    const { subscriber, connections } = await start();
    const { seen, handlers } = recorder();
    subscriber.want('v', { namespace: ['room'], track: 'a' }, handlers);
    await until(() => subs(connections[0]!).length === 1, 'subscribe');
    subs(connections[0]!)[0]!.accept();
    subscriber.want('v', { namespace: ['room'], track: 'b' }, handlers);
    await until(() => subs(connections[0]!).length === 2, 'pending b');
    subs(connections[0]!)[0]!.done();
    subs(connections[0]!)[1]!.reject({ errorCode: 0x1, retryInterval: 0, reason: 'unauthorized' });
    await Promise.resolve();
    subscriber.want('v', { namespace: ['room'], track: 'c' }, handlers);
    await until(() => seen.includes('restarted publisher-done'), 'restart');
    expect(seen).not.toContain('restarted terminated');
  });

  it('still restarts when the generation is withdrawn with none newer', async () => {
    const { connections, seen, discovery, old } = await onOldGeneration();
    discovery.push({ type: 'unannounced', namespace: ['room', old] });
    await until(() => seen.includes('restarted generation'), 'restart');
    expect(subs(connections[0]!)[0]!.cancelled).toBe(true);
  });

  it('swaps until and drainMs in place, and checks them at once', async () => {
    const { subscriber, connections } = await start();
    subscriber.want('v', { namespace: ['room'], track: 'v' });
    await until(() => subs(connections[0]!).length === 1, 'subscribe');
    subscriber.want('v', { namespace: ['room'], track: 'v', until: () => true, drainMs: 100 });
    expect(subs(connections[0]!)).toHaveLength(1);
    expect(subs(connections[0]!)[0]!.cancelled).toBe(false);
    expect(() => subscriber.want('v', { namespace: ['room'], track: 'v', until: 'first' as 'first-object' })).toThrow(
      TypeError,
    );
    expect(() => subscriber.want('v', { namespace: ['room'], track: 'v', until: (async () => true) as never })).toThrow(
      TypeError,
    );
    expect(() => subscriber.want('v', { namespace: ['room'], track: 'v', drainMs: -1 })).toThrow(RangeError);
    expect(() => subscriber.want('v', { namespace: ['room'], track: 'v', drainMs: 2 ** 31 })).toThrow(RangeError);
  });

  it('moves to the replacement connection when the connection ends during a pending move', async () => {
    const { connections, seen, discovery, replacement } = await onOldGeneration();
    discovery.push({ type: 'announced', namespace: ['room', replacement] });
    await until(() => subs(connections[0]!).length === 2, 'replacement opened');
    connections[0]!.end(new RelayError('TRANSPORT_ERROR', 'idle', 'connection'));
    await until(() => seen.includes('restarted connection'), 'restart');
    expect(seen.filter((entry) => entry.startsWith('switched'))).toEqual([]);
  });
});

describe('rotation before the credential expires (#261)', () => {
  async function publishers(expiries: (Date | undefined)[], options: { rotateBeforeMs?: number } = {}) {
    const connections: FakePublisher[] = [];
    const generations: string[] = [];
    const publisher = await superviseRelayPublisher(
      async (connection) => {
        const fake = fakePublisher([...connection.namespace], expiries[connections.length]);
        connections.push(fake);
        return fake;
      },
      {
        url: 'https://relay.example.com/moq',
        namespace: ['room'],
        reconnect: fast,
        ...options,
        onGeneration: ({ generation }) => generations.push(generation),
      },
    );
    cleanup.push(() => publisher.close());
    return { publisher, connections, generations };
  }

  it('moves a track to the next generation once it has demand there, then closes the old one', async () => {
    const { publisher, connections, generations } = await publishers([]);
    const writer = publisher.registerTrack({ track: 'video' });
    const old = connections[0]!;
    old.tracks.get('video')!.setDemand(true);
    await until(() => writer.hasDemand, 'demand on the first generation');
    // Let the supervisor hear the change before the iterator snapshots the current state.
    await new Promise((resolve) => setTimeout(resolve, 5));
    const changes = writer.demandChanges();
    expect((await changes.next()).value).toBe(true);

    publisher.rotate();
    await until(() => connections[1]?.tracks.has('video') === true, 'track registered on the next generation');
    expect(generations).toHaveLength(2);
    expect(publisher.generation?.generation).toBe(generations[1]);
    expect(publisher.status).toBe('live');
    // The viewers are still on the old generation: writes stay there.
    await writer.write(new Uint8Array([1]));
    expect(old.tracks.get('video')!.writes).toEqual([new Uint8Array([1])]);
    expect(old.closeCalls).toBe(0);

    connections[1]!.tracks.get('video')!.setDemand(true);
    await writer.write(new Uint8Array([2]));
    expect(connections[1]!.tracks.get('video')!.writes).toEqual([new Uint8Array([2])]);
    await until(() => old.closeCalls === 1, 'old generation closed once the track moved');
    expect(writer.hasDemand).toBe(true);
    expect(writer.closed).toBe(false);
    // Demand carried over: the move repeats `true` (so demand-driven state is written to the new generation), and no
    // `false` comes in between.
    expect((await changes.next()).value).toBe(true);
    connections[1]!.tracks.get('video')!.setDemand(false);
    expect((await changes.next()).value).toBe(false);
    await changes.return?.();
  });

  it('asks a frame writer for a keyframe when its track moves, and finishes the open group on the old generation', async () => {
    const { publisher, connections } = await publishers([]);
    const track = publisher.registerTrack({ track: 'video' });
    const old = connections[0]!;
    old.tracks.get('video')!.setDemand(true);
    await until(() => track.hasDemand, 'demand on the first generation');
    const onKeyframeNeeded = vi.fn();
    const writer = createFrameWriter(track, { onKeyframeNeeded });
    const frame = (byte: number, key = false) => ({ payload: Uint8Array.of(byte), key });
    expect((await writer.write(frame(1, true))).kind).toBe('sent');

    publisher.rotate();
    await until(() => connections[1]?.tracks.has('video') === true, 'track registered on the next generation');
    const next = connections[1]!.tracks.get('video')!;
    next.setDemand(true);
    await until(() => onKeyframeNeeded.mock.calls.length === 1, 'a keyframe asked for on the move');
    expect(writer.keyframeNeeded).toBe(true);
    // The old generation's viewers keep their GOP until the keyframe comes.
    expect((await writer.write(frame(2))).kind).toBe('sent');
    expect((await writer.write(frame(3, true))).kind).toBe('sent');
    expect(old.tracks.get('video')!.writes).toEqual([Uint8Array.of(1), Uint8Array.of(2)]);
    expect(next.writes).toEqual([Uint8Array.of(3)]);
    expect(writer.keyframeNeeded).toBe(false);
    await until(() => old.closeCalls === 1, 'old generation closed once its group finished');
    expect(onKeyframeNeeded).toHaveBeenCalledTimes(1);
    await writer.close();
  });

  it('opens a group on the new generation with the next audio frame under the default grouping', async () => {
    const { publisher, connections } = await publishers([]);
    const track = publisher.registerTrack({ track: 'audio' });
    const old = connections[0]!.tracks.get('audio')!;
    old.setDemand(true);
    await until(() => track.hasDemand, 'demand on the first generation');
    const writer = createFrameWriter(track);
    const frame = (byte: number) => ({ payload: Uint8Array.of(byte), key: true, timestampUs: byte * 20_000 });
    const groups = [(await writer.write(frame(1))).groupId, (await writer.write(frame(2))).groupId];
    expect(groups[1]).toBe(groups[0]);

    publisher.rotate();
    await until(() => connections[1]?.tracks.has('audio') === true, 'track registered on the next generation');
    const next = connections[1]!.tracks.get('audio')!;
    next.setDemand(true);
    await until(() => writer.keyframeNeeded, 'the move seen');
    expect((await writer.write(frame(3))).kind).toBe('sent');
    expect(old.writes).toEqual([Uint8Array.of(1), Uint8Array.of(2)]);
    expect(next.writes).toEqual([Uint8Array.of(3)]);
    await writer.close();
  });

  it('asks a frame writer for a keyframe when its track moves while a keyframe opens a group on the old generation', async () => {
    const { publisher, connections } = await publishers([]);
    const track = publisher.registerTrack({ track: 'video' });
    const old = connections[0]!.tracks.get('video')!;
    old.setDemand(true);
    await until(() => track.hasDemand, 'demand on the first generation');
    const onKeyframeNeeded = vi.fn();
    const writer = createFrameWriter(track, { onKeyframeNeeded });
    publisher.rotate();
    await until(() => connections[1]?.tracks.has('video') === true, 'track registered on the next generation');
    const opening = old.writer.openGroup.bind(old.writer);
    old.writer.openGroup = async (options) => {
      // The viewer reaches the next generation while the keyframe's group is opening here.
      connections[1]!.tracks.get('video')!.setDemand(true);
      await new Promise((resolve) => setTimeout(resolve, 5));
      return opening(options);
    };
    expect((await writer.write({ payload: Uint8Array.of(1), key: true })).kind).toBe('sent');
    expect(old.writes).toEqual([Uint8Array.of(1)]);
    expect(onKeyframeNeeded).toHaveBeenCalledTimes(1);
    expect(writer.keyframeNeeded).toBe(true);
    await writer.close();
  });

  it('asks for no keyframe when one waits behind a keyframe that opened its group on the old generation', async () => {
    const { publisher, connections } = await publishers([]);
    const track = publisher.registerTrack({ track: 'video' });
    const old = connections[0]!.tracks.get('video')!;
    old.setDemand(true);
    await until(() => track.hasDemand, 'demand on the first generation');
    const onKeyframeNeeded = vi.fn();
    const writer = createFrameWriter(track, { onKeyframeNeeded });
    publisher.rotate();
    await until(() => connections[1]?.tracks.has('video') === true, 'track registered on the next generation');
    const opening = old.writer.openGroup.bind(old.writer);
    old.writer.openGroup = async (options) => {
      connections[1]!.tracks.get('video')!.setDemand(true);
      await new Promise((resolve) => setTimeout(resolve, 5));
      return opening(options);
    };
    const first = writer.write({ payload: Uint8Array.of(1), key: true });
    const second = writer.write({ payload: Uint8Array.of(2), key: true });
    expect([(await first).kind, (await second).kind]).toEqual(['sent', 'sent']);
    expect(connections[1]!.tracks.get('video')!.writes).toEqual([Uint8Array.of(2)]);
    expect(onKeyframeNeeded).not.toHaveBeenCalled();
    expect(writer.keyframeNeeded).toBe(false);
    await writer.close();
  });

  it('reports a keyframe dropped when its keyframe request overflows the backlog and resets its group', async () => {
    const { publisher, connections } = await publishers([]);
    const track = publisher.registerTrack({ track: 'video' });
    const old = connections[0]!.tracks.get('video')!;
    old.setDemand(true);
    await until(() => track.hasDemand, 'demand on the first generation');
    let writer: ReturnType<typeof createFrameWriter> | undefined;
    const forced: Promise<unknown>[] = [];
    // An encoder that answers the request with a keyframe at once, from inside the callback.
    writer = createFrameWriter(track, {
      maxBacklog: 1,
      onKeyframeNeeded: () => forced.push(writer!.write({ payload: Uint8Array.of(3), key: true })),
    });
    publisher.rotate();
    await until(() => connections[1]?.tracks.has('video') === true, 'track registered on the next generation');
    const opening = old.writer.openGroup.bind(old.writer);
    old.writer.openGroup = async (options) => {
      connections[1]!.tracks.get('video')!.setDemand(true);
      await new Promise((resolve) => setTimeout(resolve, 5));
      return opening(options);
    };
    const first = writer.write({ payload: Uint8Array.of(1), key: true });
    const queued = writer.write({ payload: Uint8Array.of(2), key: false });
    expect([(await first).kind, (await queued).kind]).toEqual(['dropped', 'dropped']);
    expect(forced).toHaveLength(1);
    expect(await forced[0]).toMatchObject({ kind: 'sent' });
    expect(connections[1]!.tracks.get('video')!.writes).toEqual([Uint8Array.of(3)]);
    await writer.close();
  });

  it('moves a track with no demand on the old generation at once', async () => {
    const { publisher, connections } = await publishers([]);
    const writer = publisher.registerTrack({ track: 'audio' });
    publisher.rotate();
    await until(() => connections[0]!.closeCalls === 1, 'old generation closed');
    await writer.write(new Uint8Array([9]));
    expect(connections[1]!.tracks.get('audio')!.writes).toEqual([new Uint8Array([9])]);
    expect(connections[0]!.tracks.get('audio')!.writes).toEqual([]);
  });

  it('rotates on its own before the credential expires', async () => {
    const soon = new Date(Date.now() + 200);
    const later = new Date(Date.now() + 3_600_000);
    const { connections, generations } = await publishers([soon, later], { rotateBeforeMs: 150 });
    expect(connections).toHaveLength(1);
    await until(() => connections[0]!.closeCalls === 1, 'rotated before the expiry');
    expect(connections).toHaveLength(2);
    expect(generations).toHaveLength(2);
  });

  it('keeps the live generation when the next credential expires no later', async () => {
    const soon = new Date(Date.now() + 100);
    const { publisher, connections } = await publishers([soon, soon], { rotateBeforeMs: 60_000 });
    await until(() => connections.length === 2, 'replacement attempted');
    await until(() => connections[1]!.closeCalls === 1, 'replacement discarded');
    expect(connections[0]!.closeCalls).toBe(0);
    expect(publisher.generation?.namespace).toEqual(connections[0]!.namespace);
  });

  it('checks rotateBeforeMs at once', async () => {
    for (const [value, type] of [
      ['60', TypeError],
      [-1, RangeError],
      [1.5, RangeError],
    ] as const) {
      await expect(
        superviseRelayPublisher(async () => fakePublisher(['room', 'x']), {
          url: 'https://relay.example.com/moq',
          namespace: ['room'],
          rotateBeforeMs: value as never,
        }),
      ).rejects.toThrow(type);
    }
  });

  async function subscribers(expiries: (Date | undefined)[] = []) {
    const connections: FakeSubscriber[] = [];
    const statuses: string[] = [];
    const subscriber = await superviseRelaySubscriber(
      async () => {
        const fake = fakeSubscriber(expiries[connections.length]);
        connections.push(fake);
        return fake;
      },
      {
        url: 'https://relay.example.com/moq',
        reconnect: fast,
        rotateBeforeMs: 150,
        onStatus: (status) => statuses.push(status),
      },
    );
    cleanup.push(() => subscriber.close());
    return { subscriber, connections, statuses };
  }

  it('moves a want to the new connection make-before-break, with no callback and nothing repeated', async () => {
    const { subscriber, connections, statuses } = await subscribers();
    const seen: string[] = [];
    subscriber.want(
      'video',
      { namespace: ['room'], track: 'video', retry: fast },
      {
        onSubscribed: () => seen.push('subscribed'),
        onObject: (object) => seen.push(`object ${object.groupId}`),
        onRestarted: ({ reason }) => seen.push(`restarted ${reason}`),
        onSwitched: () => seen.push('switched'),
      },
    );
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    const old = connections[0]!.subscriptions[0]!;
    old.accept();
    old.object(1);

    subscriber.rotate();
    await until(() => connections[1]?.subscriptions.length === 1, 'resubscribe on the new connection');
    const replacement = connections[1]!.subscriptions[0]!;
    replacement.accept();
    old.object(2);
    expect(old.cancelled).toBe(false);
    expect(connections[0]!.subscriptions).toHaveLength(1);
    // The replacement starts at the latest group, which the old subscription already delivered: it takes over there,
    // and the group is not repeated.
    replacement.object(2);
    expect(old.cancelled).toBe(true);
    replacement.object(3);
    old.object(4);
    expect(seen).toEqual(['subscribed', 'object 1', 'object 2', 'object 3']);
    expect(statuses).toEqual(['live']);
    // The old connection closes once every want moved; nothing reconnects after it.
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(connections).toHaveLength(2);
    expect(subscriber.status).toBe('live');
  });

  describe('a rotation of a want whose track has delivered nothing (#524)', () => {
    async function silentWant() {
      const { subscriber, connections, statuses } = await subscribers();
      const seen: string[] = [];
      subscriber.want(
        'silent',
        { namespace: ['room'], track: 'silent', retry: fast },
        {
          onSubscribed: () => seen.push('subscribed'),
          onObject: (object) => seen.push(`object ${object.groupId}`),
          onRestarted: ({ reason }) => seen.push(`restarted ${reason}`),
          onSwitched: () => seen.push('switched'),
        },
      );
      await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
      const old = connections[0]!.subscriptions[0]!;
      old.accept();
      let oldClosed = false;
      void connections[0]!.closed.then(() => {
        oldClosed = true;
      });
      subscriber.rotate();
      await until(() => connections[1]?.subscriptions.length === 1, 'resubscribe on the new connection');
      const replacement = connections[1]!.subscriptions[0]!;
      return { connections, statuses, seen, old, replacement, oldClosed: () => oldClosed };
    }

    it("closes the old connection at the replacement's acceptance, and delivers the first object once", async () => {
      const { connections, statuses, seen, old, replacement, oldClosed } = await silentWant();
      expect(old.cancelled).toBe(false);
      replacement.accept();
      expect(old.cancelled).toBe(true);
      await until(oldClosed, 'old connection closed well within the 10 s overlap', 1_000);
      // The relay sends the track's first object on both subscriptions.
      old.object(0);
      replacement.object(0);
      replacement.object(1);
      expect(seen).toEqual(['subscribed', 'object 0', 'object 1']);
      expect(statuses).toEqual(['live']);
      expect(connections).toHaveLength(2);
    });

    it('waits for the first object when the old subscription delivered one before the acceptance', async () => {
      const { seen, old, replacement } = await silentWant();
      old.object(0);
      replacement.accept();
      expect(old.cancelled).toBe(false);
      old.object(1);
      replacement.object(1);
      expect(old.cancelled).toBe(true);
      replacement.object(2);
      expect(seen).toEqual(['subscribed', 'object 0', 'object 1', 'object 2']);
    });
  });

  it('carries on to the replacement when the old connection ends before it delivered', async () => {
    const { subscriber, connections } = await subscribers();
    const seen: string[] = [];
    subscriber.want(
      'video',
      { namespace: ['room'], track: 'video', retry: fast },
      {
        onSubscribed: () => seen.push('subscribed'),
        onObject: (object) => seen.push(`object ${object.groupId}`),
        onRestarted: ({ reason }) => seen.push(`restarted ${reason}`),
      },
    );
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    connections[0]!.subscriptions[0]!.accept();
    connections[0]!.subscriptions[0]!.object(4);
    subscriber.rotate();
    await until(() => connections[1]?.subscriptions.length === 1, 'resubscribe');
    connections[1]!.subscriptions[0]!.accept();
    connections[0]!.end();
    await new Promise((resolve) => setTimeout(resolve, 10));
    connections[1]!.subscriptions[0]!.object(4); // already delivered
    connections[1]!.subscriptions[0]!.object(5);
    expect(seen).toEqual(['subscribed', 'object 4', 'object 5']);
  });

  describe('a rotation whose old connection delivers every group first (#430)', () => {
    const sendEnd = (subscription: FakeSubscription, groupId: number) =>
      subscription.handlers.onSubgroupEnd?.({ groupId, subgroupId: 0, endOfGroup: true });
    const sendGroup = (subscription: FakeSubscription, groupId: number) => {
      subscription.object(groupId);
      sendEnd(subscription, groupId);
    };

    async function rotated() {
      const { subscriber, connections, statuses } = await subscribers();
      const seen: string[] = [];
      const handlers: WantHandlers = {
        onSubscribed: () => seen.push('subscribed'),
        onObject: (object) => seen.push(`object ${object.groupId}.${object.objectId}`),
        onSubgroupEnd: (info) => seen.push(`end ${info.groupId}`),
        onRestarted: ({ reason }) => seen.push(`restarted ${reason}`),
        onSwitched: () => seen.push('switched'),
      };
      subscriber.want('video', { namespace: ['room'], track: 'video', retry: fast }, handlers);
      /** Move the want to another track, draining the old one, and cut over at the new track's first object. */
      const moveToAnotherTrack = async () => {
        subscriber.want('video', { namespace: ['room'], track: 'other', retry: fast, drainMs: 200 }, handlers);
        await until(() => connections[1]?.subscriptions.length === 2, 'subscribe to the other track');
        connections[1]!.subscriptions[1]!.accept();
        connections[1]!.subscriptions[1]!.object(0);
      };
      await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
      const old = connections[0]!.subscriptions[0]!;
      old.accept();
      sendGroup(old, 1);
      let oldClosed = false;
      void connections[0]!.closed.then(() => {
        oldClosed = true;
      });
      subscriber.rotate();
      await until(() => connections[1]?.subscriptions.length === 1, 'resubscribe on the new connection');
      const replacement = connections[1]!.subscriptions[0]!;
      replacement.accept();
      return { connections, statuses, seen, old, replacement, oldClosed: () => oldClosed, moveToAnotherTrack };
    }

    it('closes the old connection well before the overlap, with nothing repeated or missing', async () => {
      const { connections, statuses, seen, old, replacement, oldClosed } = await rotated();
      for (const groupId of [2, 3, 4]) {
        sendGroup(old, groupId);
        sendGroup(replacement, groupId);
      }
      await until(oldClosed, 'old connection closed well within the 10 s overlap', 1_000);
      sendGroup(replacement, 5);
      expect(seen).toEqual([
        'subscribed',
        ...[1, 2, 3, 4, 5].flatMap((groupId) => [`object ${groupId}.0`, `end ${groupId}`]),
      ]);
      expect(statuses).toEqual(['live']);
      expect(connections).toHaveLength(2);
    });

    it('closes the old connection at the cached group of a track that sends nothing new', async () => {
      const { seen, replacement, oldClosed } = await rotated();
      sendGroup(replacement, 1);
      await until(oldClosed, 'old connection closed at the cached group', 1_000);
      sendGroup(replacement, 2);
      expect(seen).toEqual(['subscribed', 'object 1.0', 'end 1', 'object 2.0', 'end 2']);
    });

    it('reports a subgroup end the old connection had not, of a group before its latest', async () => {
      const { seen, old, replacement } = await rotated();
      old.object(2);
      sendGroup(old, 3);
      replacement.object(3);
      sendEnd(replacement, 2);
      sendEnd(replacement, 3);
      expect(seen).toEqual(['subscribed', 'object 1.0', 'end 1', 'object 2.0', 'object 3.0', 'end 3', 'end 2']);
    });

    it('repeats nothing while the replacement drains after a move to another track', async () => {
      const { seen, old, replacement, moveToAnotherTrack } = await rotated();
      old.object(4);
      old.object(4, 1);
      replacement.object(4);
      await moveToAnotherTrack();
      replacement.object(4, 1);
      expect(seen).toEqual(['subscribed', 'object 1.0', 'end 1', 'object 4.0', 'object 4.1', 'switched', 'object 0.0']);
    });

    it('drains a replacement that started behind through what the old connection delivered', async () => {
      const { seen, old, replacement, moveToAnotherTrack } = await rotated();
      old.object(4);
      replacement.object(2);
      await moveToAnotherTrack();
      replacement.object(4, 1);
      sendEnd(replacement, 4);
      expect(seen).toEqual([
        'subscribed',
        'object 1.0',
        'end 1',
        'object 4.0',
        'switched',
        'object 0.0',
        'object 4.1',
        'end 4',
      ]);
    });

    it('skips what the old connection delivered when the replacement is groups behind it', async () => {
      const { seen, old, replacement, oldClosed } = await rotated();
      sendGroup(old, 2);
      sendGroup(old, 3);
      old.object(4);
      sendGroup(replacement, 2);
      await until(oldClosed, 'old connection closed at the first object', 1_000);
      sendGroup(replacement, 3);
      replacement.object(4);
      replacement.object(4, 1);
      sendEnd(replacement, 4);
      expect(seen).toEqual([
        'subscribed',
        'object 1.0',
        'end 1',
        'object 2.0',
        'end 2',
        'object 3.0',
        'end 3',
        'object 4.0',
        'object 4.1',
        'end 4',
      ]);
    });
  });

  it('rotates the subscriber on its own before the credential expires', async () => {
    const { connections, statuses } = await subscribers([new Date(Date.now() + 200), new Date(Date.now() + 3_600_000)]);
    const closed = connections[0]!.closed;
    let ended = false;
    void closed.then(() => {
      ended = true;
    });
    // No wants: the old connection closes as soon as the new one is up.
    await until(() => connections.length === 2 && ended, 'rotated');
    expect(statuses).toEqual(['live']);
  });

  describe('Codex pass 1 fixes', () => {
    it('keeps the old generation open until a group opened on it is closed', async () => {
      const { publisher, connections } = await publishers([]);
      const writer = publisher.registerTrack({ track: 'video' });
      connections[0]!.tracks.get('video')!.setDemand(true);
      await until(() => writer.hasDemand, 'demand');
      const group = await writer.openGroup();
      publisher.rotate();
      await until(() => connections[1]?.tracks.has('video') === true, 'next generation');
      connections[1]!.tracks.get('video')!.setDemand(true);
      await writer.write(new Uint8Array([7])); // moves the track
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(connections[0]!.closeCalls).toBe(0);
      await group.write(new Uint8Array([1]));
      await group.close();
      await until(() => connections[0]!.closeCalls === 1, 'old generation closed after the group');
      expect(connections[0]!.tracks.get('video')!.writes).toEqual([new Uint8Array([1])]);
    });

    it('still rotates on rotate() after an automatic rotation was discarded', async () => {
      const soon = new Date(Date.now() + 100);
      const { publisher, connections } = await publishers([soon, soon, new Date(Date.now() + 3_600_000)]);
      await until(() => connections[1]?.closeCalls === 1, 'automatic replacement discarded');
      publisher.rotate();
      await until(() => connections[0]!.closeCalls === 1, 'manual rotation replaced the generation');
      expect(publisher.generation?.namespace).toEqual(connections[2]!.namespace);
    });

    it('keeps cutting repeats after the old subscription ended before the replacement delivered', async () => {
      const { subscriber, connections } = await subscribers();
      const seen: number[] = [];
      subscriber.want('v', { namespace: ['room'], track: 'v', retry: fast }, { onObject: (o) => seen.push(o.groupId) });
      await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
      const old = connections[0]!.subscriptions[0]!;
      old.accept();
      old.object(2);
      subscriber.rotate();
      await until(() => connections[1]?.subscriptions.length === 1, 'resubscribe');
      const replacement = connections[1]!.subscriptions[0]!;
      replacement.accept();
      connections[0]!.end();
      await until(() => old.cancelled || connections[0]!.subscriptions.length === 1, 'old ended');
      await new Promise((resolve) => setTimeout(resolve, 5));
      replacement.object(2);
      replacement.object(1);
      replacement.object(3);
      expect(seen).toEqual([2, 3]);
    });

    it('reconnects when the old connection ends while replacements keep failing', async () => {
      const connections: FakeSubscriber[] = [];
      const statuses: [string, unknown][] = [];
      let failing = false;
      const subscriber = await superviseRelaySubscriber(
        async () => {
          if (failing) throw new RelayError('TRANSPORT_ERROR', 'down', 'connecting');
          const fake = fakeSubscriber();
          connections.push(fake);
          return fake;
        },
        {
          url: 'https://relay.example.com/moq',
          reconnect: { initialDelayMs: 20, maxDelayMs: 20 },
          onStatus: (status, error) => statuses.push([status, error]),
        },
      );
      cleanup.push(() => subscriber.close());
      failing = true;
      subscriber.rotate();
      await new Promise((resolve) => setTimeout(resolve, 30));
      const lost = new RelayError('UNAUTHORIZED', 'expired', 'connection');
      connections[0]!.end(lost);
      await until(() => statuses.some(([status]) => status === 'reconnecting'), 'reconnecting reported');
      expect(statuses).toContainEqual(['reconnecting', lost]);
      failing = false;
      await until(() => subscriber.status === 'live' && connections.length === 2, 'reconnected');
    });

    it('reports nothing for a pending handoff after close()', async () => {
      const { subscriber, connections } = await subscribers();
      const seen: string[] = [];
      subscriber.want(
        'v',
        { namespace: ['room'], track: 'v', retry: fast },
        { onSubscribed: () => seen.push('subscribed'), onRestarted: () => seen.push('restarted') },
      );
      await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
      connections[0]!.subscriptions[0]!.accept();
      subscriber.rotate();
      await until(() => connections[1]?.subscriptions.length === 1, 'resubscribe');
      connections[1]!.subscriptions[0]!.accept();
      subscriber.close();
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(seen).toEqual(['subscribed']);
    });
  });
  describe('Codex pass 2 fixes', () => {
    it('reconnects at once when the replacement connection ends during the overlap', async () => {
      const { subscriber, connections, statuses } = await subscribers();
      subscriber.want('a', { namespace: ['room'], track: 'a', retry: fast });
      subscriber.want('b', { namespace: ['room'], track: 'b', retry: fast });
      await until(() => connections[0]!.subscriptions.length === 2, 'subscribe both');
      for (const sub of connections[0]!.subscriptions) sub.accept();
      subscriber.rotate();
      await until(() => connections[1]?.subscriptions.length === 2, 'resubscribe both');
      connections[1]!.subscriptions[0]!.accept();
      connections[1]!.subscriptions[0]!.object(1); // 'a' moved, 'b' still on the old connection
      connections[1]!.end(new RelayError('TRANSPORT_ERROR', 'lost', 'connection'));
      await until(() => connections.length === 3, 'a third connection well within the overlap', 500);
      expect(statuses).toContain('reconnecting');
    });

    it('closes a group still open on the old generation when the track closes', async () => {
      const { publisher, connections } = await publishers([]);
      const writer = publisher.registerTrack({ track: 'video' });
      connections[0]!.tracks.get('video')!.setDemand(true);
      await until(() => writer.hasDemand, 'demand');
      const group = await writer.openGroup();
      publisher.rotate();
      await until(() => connections[1]?.tracks.has('video') === true, 'next generation');
      connections[1]!.tracks.get('video')!.setDemand(true);
      await writer.write(new Uint8Array([7]));
      writer.close();
      expect(connections[0]!.tracks.get('video')!.closed).toBe(true);
      await expect(group.write(new Uint8Array([1]))).rejects.toMatchObject({ code: 'CLOSED' });
    });

    it('aborts every generation the track is on when the track aborts, and closes nothing cleanly', async () => {
      const { publisher, connections } = await publishers([]);
      const writer = publisher.registerTrack({ track: 'video' });
      connections[0]!.tracks.get('video')!.setDemand(true);
      await until(() => writer.hasDemand, 'demand');
      const group = await writer.openGroup();
      publisher.rotate();
      await until(() => connections[1]?.tracks.has('video') === true, 'next generation');
      connections[1]!.tracks.get('video')!.setDemand(true);
      await writer.write(new Uint8Array([7]));
      const failure = new Error('source failed');
      writer.abort(failure);
      writer.close();
      expect(writer.closed).toBe(true);
      expect(connections[0]!.tracks.get('video')!.aborted).toBe(failure);
      expect(connections[1]!.tracks.get('video')!.aborted).toBe(failure);
      await expect(group.write(new Uint8Array([1]))).rejects.toMatchObject({ code: 'CLOSED' });
      await expect(writer.write(new Uint8Array([2]))).rejects.toMatchObject({ code: 'CLOSED' });
    });

    it('keeps the cutoff when a replacement ends before taking over', async () => {
      const { subscriber, connections } = await subscribers();
      const seen: number[] = [];
      subscriber.want('v', { namespace: ['room'], track: 'v', retry: fast }, { onObject: (o) => seen.push(o.groupId) });
      await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
      const old = connections[0]!.subscriptions[0]!;
      old.accept();
      old.object(2);
      subscriber.rotate();
      await until(() => connections[1]?.subscriptions.length === 1, 'resubscribe');
      connections[1]!.subscriptions[0]!.accept();
      connections[1]!.subscriptions[0]!.terminate({ errorCode: 0x0, retryInterval: 0, reason: 'internal error' });
      old.object(3);
      await until(() => connections[1]!.subscriptions.length === 2, 'retry on the new connection');
      const retry = connections[1]!.subscriptions[1]!;
      retry.accept();
      retry.object(3);
      retry.object(4);
      expect(seen).toEqual([2, 3, 4]);
    });
  });
  describe('Codex pass 3 fixes', () => {
    it('passes a repeated true through, as demand-driven state needs', async () => {
      const { publisher, connections } = await publishers([]);
      const writer = publisher.registerTrack({ track: 'catalog' });
      const changes = writer.demandChanges();
      expect((await changes.next()).value).toBe(false);
      connections[0]!.tracks.get('catalog')!.setDemand(true);
      expect((await changes.next()).value).toBe(true);
      connections[0]!.tracks.get('catalog')!.setDemand(true); // the relay replaced its upstream subscription
      expect((await changes.next()).value).toBe(true);
      await changes.return?.();
    });

    it('keeps cutting what was delivered across two rotations with nothing new in between', async () => {
      const { subscriber, connections } = await subscribers();
      const seen: number[] = [];
      subscriber.want('v', { namespace: ['room'], track: 'v', retry: fast }, { onObject: (o) => seen.push(o.groupId) });
      await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
      connections[0]!.subscriptions[0]!.accept();
      connections[0]!.subscriptions[0]!.object(2);
      subscriber.rotate();
      await until(() => connections[1]?.subscriptions.length === 1, 'first rotation');
      connections[1]!.subscriptions[0]!.accept();
      connections[1]!.subscriptions[0]!.object(2); // cached: cut
      connections[0]!.end();
      await until(() => connections[0]!.subscriptions[0]!.cancelled || true, 'old ended');
      await new Promise((resolve) => setTimeout(resolve, 10));
      subscriber.rotate();
      await until(() => connections[2]?.subscriptions.length === 1, 'second rotation');
      connections[2]!.subscriptions[0]!.accept();
      connections[2]!.subscriptions[0]!.object(2);
      connections[2]!.subscriptions[0]!.object(3);
      expect(seen).toEqual([2, 3]);
    });

    it('reports reconnecting when the connection ends while its replacement is still connecting', async () => {
      const gate = deferred();
      const connections: FakeSubscriber[] = [];
      const statuses: [string, unknown][] = [];
      const subscriber = await superviseRelaySubscriber(
        async () => {
          if (connections.length === 1) await gate.promise;
          const fake = fakeSubscriber();
          connections.push(fake);
          return fake;
        },
        { url: 'https://relay.example.com/moq', reconnect: fast, onStatus: (s, e) => statuses.push([s, e]) },
      );
      cleanup.push(() => subscriber.close());
      subscriber.rotate();
      await new Promise((resolve) => setTimeout(resolve, 10));
      const lost = new RelayError('TRANSPORT_ERROR', 'lost', 'connection');
      connections[0]!.end(lost);
      await until(() => subscriber.status === 'reconnecting', 'reconnecting while the replacement connects');
      expect(statuses).toContainEqual(['reconnecting', lost]);
      gate.resolve();
      await until(() => subscriber.status === 'live', 'live on the replacement');
      expect(connections).toHaveLength(2);
    });

    it('unbinds a track left on the old generation when the next one ends before it moved', async () => {
      const { publisher, connections } = await publishers([]);
      const writer = publisher.registerTrack({ track: 'video' });
      connections[0]!.tracks.get('video')!.setDemand(true);
      await until(() => writer.hasDemand, 'demand');
      await new Promise((resolve) => setTimeout(resolve, 5));
      const changes = writer.demandChanges();
      expect((await changes.next()).value).toBe(true);
      publisher.rotate();
      await until(() => connections[1]?.tracks.has('video') === true, 'next generation');
      connections[1]!.end(new Error('lost'));
      await until(() => connections[0]!.closeCalls === 1, 'old generation closed');
      expect(writer.hasDemand).toBe(false);
      expect((await changes.next()).value).toBe(false);
      await changes.return?.();
    });
  });
  describe('Codex pass 4 fixes', () => {
    it('closes the old generation at once when a track with a group open on it closes', async () => {
      const { publisher, connections } = await publishers([]);
      const writer = publisher.registerTrack({ track: 'video' });
      connections[0]!.tracks.get('video')!.setDemand(true);
      await until(() => writer.hasDemand, 'demand');
      await writer.openGroup();
      publisher.rotate();
      await until(() => connections[1]?.tracks.has('video') === true, 'next generation');
      connections[1]!.tracks.get('video')!.setDemand(true);
      await writer.write(new Uint8Array([7]));
      writer.close();
      await until(() => connections[0]!.closeCalls === 1, 'old generation closed well before the overlap ends', 500);
    });
  });
  describe('Codex pass 5 fixes', () => {
    it('rotates a short-lived replacement during the overlap instead of letting it expire', async () => {
      const { subscriber, connections } = await subscribers([
        undefined,
        new Date(Date.now() + 300),
        new Date(Date.now() + 3_600_000),
      ]);
      subscriber.want('silent', { namespace: ['room'], track: 'silent', retry: fast });
      await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
      connections[0]!.subscriptions[0]!.accept(); // silent: no object will take the handoff over
      subscriber.rotate();
      await until(() => connections[1]?.subscriptions.length === 1, 'resubscribe');
      connections[1]!.subscriptions[0]!.accept();
      await until(() => connections.length === 3, 'the replacement rotated well within the 10 s overlap', 2_000);
    });
  });
  describe('Codex pass 6 fixes', () => {
    it("keeps a replacement's rotation deadline from when it connected, overlap or not", async () => {
      const connections: FakeSubscriber[] = [];
      const connectedAt: number[] = [];
      const expiries = [undefined, 600, 3_600_000];
      const subscriber = await superviseRelaySubscriber(
        async () => {
          const lifetime = expiries[connections.length];
          const fake = fakeSubscriber(lifetime === undefined ? undefined : new Date(Date.now() + lifetime));
          connections.push(fake);
          connectedAt.push(performance.now());
          return fake;
        },
        { url: 'https://relay.example.com/moq', reconnect: fast },
      );
      cleanup.push(() => subscriber.close());
      subscriber.want('silent', { namespace: ['room'], track: 'silent', retry: fast });
      await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
      connections[0]!.subscriptions[0]!.accept(); // silent: the overlap lasts until the replacement's own rotation
      subscriber.rotate();
      await until(() => connections[1]?.subscriptions.length === 1, 'resubscribe');
      connections[1]!.subscriptions[0]!.accept();
      await until(() => connections.length === 3, 'second rotation', 2_000);
      // Half of the 600 ms credential: 300 ms after the replacement connected, not 300 ms plus half what was left.
      expect(connectedAt[2]! - connectedAt[1]!).toBeLessThan(400);
    });
  });
  describe('Codex pass 7 fixes', () => {
    it('serves the next generation while the old one drains, and close() waits for the drain', async () => {
      const drained = deferred();
      const connections: FakePublisher[] = [];
      const publisher = await superviseRelayPublisher(
        async (options) => {
          const fake = fakePublisher([...options.namespace]);
          if (connections.length === 0) {
            const close = fake.close.bind(fake);
            fake.close = async () => {
              fake.closeCalls += 1;
              await drained.promise;
              await close();
            };
          }
          connections.push(fake);
          return fake;
        },
        { url: 'https://relay.example.com/moq', namespace: ['room'], reconnect: fast },
      );
      cleanup.push(() => {
        drained.resolve();
        return publisher.close();
      });
      publisher.rotate();
      await until(() => connections[0]!.closeCalls === 1, 'old generation draining');
      publisher.rotate(); // the next generation is served while the old one drains
      await until(() => connections.length === 3, 'a rotation during the drain');
      let closed = false;
      const closing = publisher.close().then(() => {
        closed = true;
      });
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(closed).toBe(false);
      drained.resolve();
      await closing;
    });

    it('takes up a rotate() made during the overlap once the overlap ends', async () => {
      const { subscriber, connections } = await subscribers();
      subscriber.want('silent', { namespace: ['room'], track: 'silent', retry: fast });
      await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
      connections[0]!.subscriptions[0]!.accept();
      subscriber.rotate();
      await until(() => connections[1]?.subscriptions.length === 1, 'resubscribe');
      subscriber.rotate(); // during the overlap: the unaccepted replacement still holds it open
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(connections).toHaveLength(2);
      connections[0]!.end();
      await until(() => connections.length === 3, 'the rotation asked for during the overlap');
    });
  });
  describe('Codex pass 8 fixes', () => {
    it('takes the replacement when rotate() is called while an automatic rotation connects it', async () => {
      const gate = deferred();
      const soon = new Date(Date.now() + 200);
      const connections: FakePublisher[] = [];
      const publisher = await superviseRelayPublisher(
        async (options) => {
          if (connections.length === 1) await gate.promise;
          const fake = fakePublisher([...options.namespace], soon); // no fresher credential
          connections.push(fake);
          return fake;
        },
        { url: 'https://relay.example.com/moq', namespace: ['room'], reconnect: fast, rotateBeforeMs: 150 },
      );
      cleanup.push(() => publisher.close());
      await new Promise((resolve) => setTimeout(resolve, 150)); // the automatic rotation is connecting
      publisher.rotate();
      gate.resolve();
      await until(() => connections.length === 2 && connections[0]!.closeCalls === 1, 'replacement taken');
      expect(connections[1]!.closeCalls).toBe(0);
      expect(publisher.generation?.namespace).toEqual(connections[1]!.namespace);
    });
  });
  describe('Codex pass 9 fixes', () => {
    it('closes a replacement subscriber that close() could not see yet', async () => {
      const connections: FakeSubscriber[] = [];
      const statuses: string[] = [];
      let supervised: SupervisedSubscriber | undefined;
      const subscriber = await superviseRelaySubscriber(
        async () => {
          const fake = fakeSubscriber();
          if (connections.length === 1) {
            // Read once the helper has checked for shutdown and is handing the connection back.
            Object.defineProperty(fake, 'expiresAt', {
              get: () => {
                supervised?.close();
                return undefined;
              },
            });
          }
          connections.push(fake);
          return fake;
        },
        { url: 'https://relay.example.com/moq', reconnect: fast, onStatus: (status) => statuses.push(status) },
      );
      supervised = subscriber;
      subscriber.rotate();
      await until(() => statuses.includes('closed'), 'closed');
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(statuses).toEqual(['live', 'closed']);
      let replacementEnded = false;
      void connections[1]!.closed.then(() => {
        replacementEnded = true;
      });
      await until(() => replacementEnded, 'replacement closed');
    });

    it('closes a replacement generation that close() could not see yet', async () => {
      const connections: FakePublisher[] = [];
      let supervised: SupervisedPublisher | undefined;
      const publisher = await superviseRelayPublisher(
        async (options) => {
          const fake = fakePublisher([...options.namespace]);
          if (connections.length === 1) {
            Object.defineProperty(fake, 'expiresAt', {
              get: () => {
                void supervised?.close();
                return undefined;
              },
            });
          }
          connections.push(fake);
          return fake;
        },
        { url: 'https://relay.example.com/moq', namespace: ['room'], reconnect: fast },
      );
      supervised = publisher;
      publisher.rotate();
      await until(() => connections.length === 2 && connections[1]!.closeCalls === 1, 'replacement closed');
      expect(publisher.status).toBe('closed');
    });
  });
  describe('Codex pass 10 fixes', () => {
    it('keeps the old generation open when closing a group there is refused', async () => {
      const { publisher, connections } = await publishers([]);
      const writer = publisher.registerTrack({ track: 'video' });
      connections[0]!.tracks.get('video')!.setDemand(true);
      await until(() => writer.hasDemand, 'demand');
      const group = await writer.openGroup();
      publisher.rotate();
      await until(() => connections[1]?.tracks.has('video') === true, 'next generation');
      connections[1]!.tracks.get('video')!.setDemand(true);
      await writer.write(new Uint8Array([7]));
      connections[0]!.tracks.get('video')!.failNext = new RelayError('WRITE_PENDING', 'busy', 'closing');
      await expect(group.close()).rejects.toMatchObject({ code: 'WRITE_PENDING' });
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(connections[0]!.closeCalls).toBe(0);
      await group.close();
      await until(() => connections[0]!.closeCalls === 1, 'old generation closed once the group did');
    });

    it('answers a rotate() made while a discarded replacement closes', async () => {
      const soon = new Date(Date.now() + 200);
      const gate = deferred();
      const connections: FakePublisher[] = [];
      const publisher = await superviseRelayPublisher(
        async (options) => {
          const fake = fakePublisher([...options.namespace], soon);
          if (connections.length === 1) {
            const close = fake.close.bind(fake);
            fake.close = async () => {
              await gate.promise;
              await close();
            };
          }
          connections.push(fake);
          return fake;
        },
        { url: 'https://relay.example.com/moq', namespace: ['room'], reconnect: fast, rotateBeforeMs: 150 },
      );
      cleanup.push(() => {
        gate.resolve();
        return publisher.close();
      });
      await until(() => connections.length === 2, 'automatic replacement connected');
      await new Promise((resolve) => setTimeout(resolve, 10)); // being discarded: its close is held
      publisher.rotate();
      gate.resolve();
      await until(() => connections.length === 3, 'the manual rotation');
      await until(() => connections[0]!.closeCalls === 1, 'the replacement taken');
      expect(publisher.generation?.namespace).toEqual(connections[2]!.namespace);
    });

    it('answers a rotate() called from onGeneration after a reconnect', async () => {
      const connections: FakePublisher[] = [];
      let rotateFromCallback = false;
      let supervised: SupervisedPublisher | undefined;
      const publisher = await superviseRelayPublisher(
        async (options) => {
          const fake = fakePublisher([...options.namespace]);
          connections.push(fake);
          return fake;
        },
        {
          url: 'https://relay.example.com/moq',
          namespace: ['room'],
          reconnect: fast,
          onGeneration: () => {
            if (rotateFromCallback) {
              rotateFromCallback = false;
              supervised?.rotate();
            }
          },
        },
      );
      supervised = publisher;
      cleanup.push(() => publisher.close());
      rotateFromCallback = true;
      connections[0]!.end(new Error('lost'));
      await until(() => connections.length === 3, 'the rotation asked for from onGeneration');
    });
  });
  describe('Codex pass 11 fixes', () => {
    it('releases the old generation when a group there is aborted through its signal', async () => {
      const { publisher, connections } = await publishers([]);
      const writer = publisher.registerTrack({ track: 'video' });
      connections[0]!.tracks.get('video')!.setDemand(true);
      await until(() => writer.hasDemand, 'demand');
      const abort = new AbortController();
      await writer.openGroup({ signal: abort.signal });
      publisher.rotate();
      await until(() => connections[1]?.tracks.has('video') === true, 'next generation');
      connections[1]!.tracks.get('video')!.setDemand(true);
      await writer.write(new Uint8Array([7]));
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(connections[0]!.closeCalls).toBe(0);
      abort.abort();
      await until(() => connections[0]!.closeCalls === 1, 'old generation closed after the abort', 500);
    });

    it('drops the cutoff when the outgoing publisher ends, so a restarted one is delivered from group 0', async () => {
      const { subscriber, connections } = await subscribers();
      const seen: number[] = [];
      subscriber.want('v', { namespace: ['room'], track: 'v', retry: fast }, { onObject: (o) => seen.push(o.groupId) });
      await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
      const old = connections[0]!.subscriptions[0]!;
      old.accept();
      old.object(9);
      subscriber.rotate();
      await until(() => connections[1]?.subscriptions.length === 1, 'resubscribe');
      connections[1]!.subscriptions[0]!.reject(UNROUTABLE); // the replacement is not up yet
      old.done(); // the publisher ended
      await until(() => connections[1]!.subscriptions.length === 2, 'retry');
      const restarted = connections[1]!.subscriptions[1]!;
      restarted.accept();
      restarted.object(0);
      restarted.object(1);
      expect(seen).toEqual([9, 0, 1]);
    });
  });
  describe('Codex pass 12 fixes', () => {
    it('drops the cutoff when the replacement hears the publisher end before taking over', async () => {
      const { subscriber, connections } = await subscribers();
      const seen: number[] = [];
      subscriber.want('v', { namespace: ['room'], track: 'v', retry: fast }, { onObject: (o) => seen.push(o.groupId) });
      await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
      connections[0]!.subscriptions[0]!.accept();
      connections[0]!.subscriptions[0]!.object(10);
      subscriber.rotate();
      await until(() => connections[1]?.subscriptions.length === 1, 'resubscribe');
      connections[1]!.subscriptions[0]!.accept();
      connections[1]!.subscriptions[0]!.done(); // the publisher ended, heard on the replacement
      await until(() => connections[1]!.subscriptions.length === 2, 'retry');
      const restarted = connections[1]!.subscriptions[1]!;
      restarted.accept();
      restarted.object(0); // the restarted publisher, while the old subscription is still open
      connections[0]!.end(); // the old connection closes without a done
      restarted.object(1);
      expect(seen).toEqual([10, 0, 1]);
    });

    it('answers a queued rotate() with the replacement even when the old connection ended first', async () => {
      const gate = deferred();
      const connections: FakeSubscriber[] = [];
      const subscriber = await superviseRelaySubscriber(
        async () => {
          if (connections.length === 1) await gate.promise;
          const fake = fakeSubscriber(connections.length === 0 ? new Date(Date.now() + 200) : undefined);
          connections.push(fake);
          return fake;
        },
        { url: 'https://relay.example.com/moq', reconnect: fast, rotateBeforeMs: 150 },
      );
      cleanup.push(() => subscriber.close());
      await new Promise((resolve) => setTimeout(resolve, 150)); // the automatic rotation is connecting
      subscriber.rotate();
      connections[0]!.end(new Error('lost'));
      gate.resolve();
      await until(() => connections.length === 2 && subscriber.status === 'live', 'replacement adopted');
      await new Promise((resolve) => setTimeout(resolve, 50));
      expect(connections).toHaveLength(2);
    });
  });
  describe('Codex pass 13 fixes', () => {
    it('does not promote a replacement that ended in the turn the old connection did', async () => {
      const { subscriber, connections } = await subscribers();
      const seen: number[] = [];
      subscriber.want('v', { namespace: ['room'], track: 'v', retry: fast }, { onObject: (o) => seen.push(o.groupId) });
      await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
      connections[0]!.subscriptions[0]!.accept();
      connections[0]!.subscriptions[0]!.object(7);
      subscriber.rotate();
      await until(() => connections[1]?.subscriptions.length === 1, 'resubscribe');
      connections[1]!.subscriptions[0]!.accept();
      connections[1]!.subscriptions[0]!.terminate({ errorCode: 0x0, retryInterval: 0, reason: 'internal error' });
      connections[0]!.end(); // the same turn
      await until(() => connections[1]!.subscriptions.length === 2, 'retry');
      const retry = connections[1]!.subscriptions[1]!;
      retry.accept();
      retry.object(7);
      retry.object(8);
      expect(seen).toEqual([7, 8]);
    });

    it('releases the old generation when the relay resets demand under an open group there', async () => {
      const { publisher, connections } = await publishers([]);
      const writer = publisher.registerTrack({ track: 'video' });
      connections[0]!.tracks.get('video')!.setDemand(true);
      await until(() => writer.hasDemand, 'demand');
      await writer.openGroup();
      publisher.rotate();
      await until(() => connections[1]?.tracks.has('video') === true, 'next generation');
      connections[1]!.tracks.get('video')!.setDemand(true);
      await writer.write(new Uint8Array([7]));
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(connections[0]!.closeCalls).toBe(0);
      connections[0]!.tracks.get('video')!.resetGroups();
      await until(() => connections[0]!.closeCalls === 1, 'old generation closed once the group was reset', 500);
    });
  });
  describe('rotation with generations (merged with #282)', () => {
    async function following() {
      const { subscriber, connections } = await subscribers();
      const seen: string[] = [];
      subscriber.want(
        'v',
        { namespace: ['room'], track: 'v', generations: true, retry: fast },
        {
          onObject: (object) => seen.push(`object ${object.groupId}`),
          onRestarted: ({ reason }) => seen.push(`restarted ${reason}`),
          onSwitched: ({ from, to }) => seen.push(`switched ${from.namespace[1]} -> ${to.namespace[1]}`),
        },
      );
      await until(() => connections[0]!.discoveries.length === 1, 'discovery');
      return { subscriber, connections, seen };
    }

    it('keeps a catch-up whose backoff ends while the rotation waits for the new connection to find the generation', async () => {
      const { subscriber, connections } = await subscribers();
      const seen: string[] = [];
      subscriber.want(
        'v',
        { namespace: ['room'], track: 'v', generations: true, retry: { initialDelayMs: 100, maxDelayMs: 100 } },
        {
          onObject: (object) => seen.push(`object ${object.groupId}`),
          onRestarted: ({ reason }) => seen.push(`restarted ${reason}`),
        },
      );
      await until(() => connections[0]!.discoveries.length === 1, 'discovery');
      const generation = newGeneration(1_000);
      connections[0]!.discoveries[0]!.push({ type: 'announced', namespace: ['room', generation] });
      await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
      const first = connections[0]!.subscriptions[0]!;
      first.accept();
      first.object(3);
      // Still in its first group: the catch-up waits out the backoff (50-100 ms).
      subscriber.catchUp('v');
      subscriber.rotate();
      await until(() => connections[1]?.discoveries.length === 1, 'discovery on the new connection');
      // The backoff ends while the new connection has found no generation yet.
      await new Promise((resolve) => setTimeout(resolve, 200));
      expect(connections[0]!.subscriptions).toHaveLength(1);
      connections[1]!.discoveries[0]!.push({ type: 'announced', namespace: ['room', generation] });
      await until(() => connections[1]!.subscriptions.length === 1, 'replacement');
      const replacement = connections[1]!.subscriptions[0]!;
      replacement.accept();
      replacement.object(9);
      expect(seen).toEqual(['object 3', 'restarted catch-up', 'object 9']);
    });

    async function rotatingGeneration() {
      const { subscriber, connections, seen } = await following();
      const generation = newGeneration(1_000);
      connections[0]!.discoveries[0]!.push({ type: 'announced', namespace: ['room', generation] });
      await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
      connections[0]!.subscriptions[0]!.accept();
      connections[0]!.subscriptions[0]!.object(3);
      subscriber.rotate();
      await until(() => connections[1]?.discoveries.length === 1, 'discovery on the new connection');
      connections[1]!.discoveries[0]!.push({ type: 'announced', namespace: ['room', generation] });
      await until(() => connections[1]!.subscriptions.length === 1, 'replacement');
      const replacement = connections[1]!.subscriptions[0]!;
      expect(replacement.options.namespace).toEqual(['room', generation]);
      replacement.accept();
      return { connections, seen, replacement };
    }

    it('delivers a renumbered object during the final drain and restarts only after it', async () => {
      const { seen, replacement } = await rotatingGeneration();
      replacement.object(0); // cut over below the previous subscription's group 3
      replacement.handlers.onPublisherDone?.({ statusCode: 2, streamCount: 2, reason: 'track ended' });
      const now = vi.spyOn(performance, 'now').mockReturnValue(performance.now() + RENUMBERED_AFTER_MS);
      try {
        replacement.object(0); // still a repeat
        replacement.object(1); // moving forward past the renumbering window
      } finally {
        now.mockRestore();
      }
      expect(seen).toEqual(['object 3', 'object 1']);
      for (const groupId of [0, 1]) replacement.handlers.onSubgroupEnd?.({ groupId, subgroupId: 0, endOfGroup: true });
      await until(() => replacement.cancelled, 'final drain finished', 500);
      expect(seen).toEqual(['object 3', 'object 1', 'restarted publisher-done']);
    });

    it('keeps the live subscription when rotation rediscovers a finished generation first', async () => {
      const { subscriber, connections, seen } = await following();
      const ended = newGeneration(1_000);
      const live = newGeneration(2_000);
      const old = connections[0]!;
      old.discoveries[0]!.push({ type: 'announced', namespace: ['room', ended] });
      await until(() => old.subscriptions.length === 1, 'first generation');
      old.subscriptions[0]!.accept();
      old.subscriptions[0]!.done();
      await until(() => seen.includes('restarted publisher-done'), 'restart');
      old.discoveries[0]!.push({ type: 'announced', namespace: ['room', live] });
      await until(() => old.subscriptions.length === 2, 'live generation');
      const active = old.subscriptions[1]!;
      active.accept();
      active.object(1);
      subscriber.rotate();
      await until(() => connections[1]?.discoveries.length === 1, 'rotation');
      const next = connections[1]!;
      next.discoveries[0]!.push({ type: 'announced', namespace: ['room', ended] });
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(active.cancelled).toBe(false);
      expect(next.subscriptions).toHaveLength(0);
      active.object(2);
      next.discoveries[0]!.push({ type: 'announced', namespace: ['room', live] });
      await until(() => next.subscriptions.length === 1, 'live replacement');
      next.subscriptions[0]!.accept();
      next.subscriptions[0]!.object(2);
      next.subscriptions[0]!.object(3);
      expect(seen).toEqual(['restarted publisher-done', 'object 1', 'object 2', 'object 3']);
    });

    it('stops a pending rotation when re-wanting a finished track', async () => {
      const { subscriber, connections, seen } = await following();
      const generation = newGeneration(1_000);
      const old = connections[0]!;
      old.discoveries[0]!.push({ type: 'announced', namespace: ['room', generation] });
      await until(() => old.subscriptions.length === 1, 'video');
      old.subscriptions[0]!.accept();
      old.subscriptions[0]!.done();
      await until(() => seen.includes('restarted publisher-done'), 'restart');
      subscriber.want('v', { namespace: ['room'], track: 'audio', generations: true });
      await until(() => old.subscriptions.length === 2, 'audio');
      old.subscriptions[1]!.accept();
      old.subscriptions[1]!.object(1);
      subscriber.rotate();
      await until(() => connections[1]?.discoveries.length === 1, 'rotation');
      const next = connections[1]!;
      next.discoveries[0]!.push({ type: 'announced', namespace: ['room', generation] });
      await until(() => next.subscriptions.length === 1, 'pending audio');
      const audio = next.subscriptions[0]!;
      audio.accept();
      const objects: number[] = [];
      subscriber.want(
        'v',
        { namespace: ['room'], track: 'v', generations: true },
        {
          onObject: (obj) => objects.push(obj.groupId),
        },
      );
      audio.object(2);
      expect(objects).toEqual([]);
      await until(() => audio.cancelled, 'pending audio cancelled');
    });

    it('stops a pending rotation on the same generation at TRACK_ENDED', async () => {
      const { connections, seen, replacement } = await rotatingGeneration();
      connections[0]!.subscriptions[0]!.done();
      replacement.object(3);
      expect(seen.filter((event) => event === 'object 3')).toHaveLength(1);
      await until(() => replacement.cancelled, 'rotation cancelled');
      const next = connections[1]!;
      next.discoveries[0]!.push({ type: 'announced', namespace: ['room', newGeneration(2_000)] });
      await until(() => next.subscriptions.length === 2, 'new generation');
      next.subscriptions[1]!.accept();
      next.subscriptions[1]!.object(0);
      expect(seen).toEqual(['object 3', 'restarted publisher-done', 'object 0']);
    });

    it('moves a followed generation to the new connection silently', async () => {
      const { connections, seen, replacement } = await rotatingGeneration();
      replacement.object(3);
      replacement.object(4);
      expect(seen).toEqual(['object 3', 'object 4']);
      await until(() => connections[0]!.subscriptions[0]!.cancelled, 'old subscription cancelled');
    });

    it('keeps skipping repeats on a rotation after the generation a move left behind ended', async () => {
      const { subscriber, connections, seen } = await following();
      const older = newGeneration(1_000);
      const newer = newGeneration(2_000);
      const discovery = connections[0]!.discoveries[0]!;
      discovery.push({ type: 'announced', namespace: ['room', older] });
      await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
      const first = connections[0]!.subscriptions[0]!;
      first.accept();
      first.object(5);
      discovery.push({ type: 'announced', namespace: ['room', newer] });
      await until(() => connections[0]!.subscriptions.length === 2, 'move');
      const moved = connections[0]!.subscriptions[1]!;
      moved.accept();
      moved.object(0);
      first.done(); // the old generation's publisher closed after the move: not the current publisher
      moved.object(1);
      subscriber.rotate();
      await until(() => connections[1]?.discoveries.length === 1, 'discovery on the new connection');
      connections[1]!.discoveries[0]!.push({ type: 'announced', namespace: ['room', newer] });
      await until(() => connections[1]!.subscriptions.length === 1, 'replacement');
      const replacement = connections[1]!.subscriptions[0]!;
      replacement.accept();
      replacement.object(1); // already delivered
      replacement.object(2);
      expect(seen).toEqual(['object 5', `switched ${older} -> ${newer}`, 'object 0', 'object 1', 'object 2']);
    });

    it('reports a newer generation found on the new connection as a move', async () => {
      const { subscriber, connections, seen } = await following();
      const older = newGeneration(1_000);
      const newer = newGeneration(2_000);
      connections[0]!.discoveries[0]!.push({ type: 'announced', namespace: ['room', older] });
      await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
      connections[0]!.subscriptions[0]!.accept();
      connections[0]!.subscriptions[0]!.object(3);
      subscriber.rotate();
      await until(() => connections[1]?.discoveries.length === 1, 'discovery on the new connection');
      connections[1]!.discoveries[0]!.push({ type: 'announced', namespace: ['room', older] });
      connections[1]!.discoveries[0]!.push({ type: 'announced', namespace: ['room', newer] });
      await until(
        () => connections[1]!.subscriptions.at(-1)?.options.namespace[1] === newer,
        'replacement on the newer generation',
      );
      const replacement = connections[1]!.subscriptions.at(-1)!;
      replacement.accept();
      replacement.object(0);
      expect(seen).toEqual(['object 3', `switched ${older} -> ${newer}`, 'object 0']);
    });
  });
  describe('Codex review of the merge', () => {
    it('skips an object the old subscription delivered that reaches the replacement late, after the cutover', async () => {
      const { subscriber, connections } = await subscribers();
      const seen: number[] = [];
      subscriber.want('v', { namespace: ['room'], track: 'v', retry: fast }, { onObject: (o) => seen.push(o.groupId) });
      await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
      connections[0]!.subscriptions[0]!.accept();
      connections[0]!.subscriptions[0]!.object(4);
      subscriber.rotate();
      await until(() => connections[1]?.subscriptions.length === 1, 'resubscribe');
      const replacement = connections[1]!.subscriptions[0]!;
      replacement.accept();
      replacement.object(5); // cuts over
      replacement.object(4); // group 4's stream arrives late
      replacement.object(6);
      expect(seen).toEqual([4, 5, 6]);
    });

    it("keeps skipping repeats when only another target's publisher ended", async () => {
      const { subscriber, connections } = await subscribers();
      const seen: string[] = [];
      const handlers = { onObject: (o: { groupId: number }) => seen.push(`${o.groupId}`) } as never;
      subscriber.want('v', { namespace: ['room'], track: 'a', retry: fast }, handlers);
      await until(() => connections[0]!.subscriptions.length === 1, 'subscribe a');
      connections[0]!.subscriptions[0]!.accept();
      connections[0]!.subscriptions[0]!.object(4);
      subscriber.want('v', { namespace: ['room'], track: 'b', retry: fast }, handlers);
      await until(() => connections[0]!.subscriptions.length === 2, 'pending b');
      connections[0]!.subscriptions[1]!.done(); // b's publisher ended
      subscriber.want('v', { namespace: ['room'], track: 'a', retry: fast }, handlers); // back to a
      await new Promise((resolve) => setTimeout(resolve, 10));
      subscriber.rotate();
      await until(() => connections[1]?.subscriptions.length === 1, 'replacement for a');
      const replacement = connections[1]!.subscriptions[0]!;
      expect(replacement.options.track).toBe('a');
      replacement.accept();
      replacement.object(4); // a's cached group, already delivered
      replacement.object(5);
      expect(seen).toEqual(['4', '5']);
    });
  });
  describe('Codex review of the merge, pass 2', () => {
    it('keeps skipping repeats when the old subscription went stale during a rotation', async () => {
      const { subscriber, connections } = await subscribers();
      const seen: number[] = [];
      subscriber.want(
        'v',
        { namespace: ['room'], track: 'v', staleAfterMs: 40, retry: fast },
        { onObject: (o) => seen.push(o.groupId) },
      );
      await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
      connections[0]!.subscriptions[0]!.accept();
      connections[0]!.subscriptions[0]!.object(10);
      subscriber.rotate();
      await until(() => connections[1]?.subscriptions.length === 1, 'resubscribe');
      const replacement = connections[1]!.subscriptions[0]!;
      replacement.accept();
      await until(() => connections[0]!.subscriptions[0]!.cancelled, 'old subscription went stale');
      replacement.object(10); // already delivered
      replacement.object(9); // late, already behind what was delivered
      replacement.object(11);
      expect(seen).toEqual([10, 11]);
    });
  });
  describe('Codex review of the merge, pass 3', () => {
    it('reports no false when the old generation loses demand as the next one gains it', async () => {
      const { publisher, connections } = await publishers([]);
      const writer = publisher.registerTrack({ track: 'video' });
      connections[0]!.tracks.get('video')!.setDemand(true);
      await until(() => writer.hasDemand, 'demand');
      await new Promise((resolve) => setTimeout(resolve, 5));
      const changes = writer.demandChanges();
      expect((await changes.next()).value).toBe(true);
      publisher.rotate();
      await until(() => connections[1]?.tracks.has('video') === true, 'next generation');
      // In one turn: the viewer leaves the old generation and arrives on the next one.
      connections[0]!.tracks.get('video')!.setDemand(false);
      connections[1]!.tracks.get('video')!.setDemand(true);
      await until(() => connections[0]!.closeCalls === 1, 'moved and closed');
      // Everything the track reported through the handoff, before any real loss of demand.
      const values: boolean[] = [];
      for (;;) {
        const next = await Promise.race([
          changes.next(),
          new Promise<undefined>((resolve) => setTimeout(() => resolve(undefined), 20)),
        ]);
        if (next === undefined) break;
        values.push(next.value as boolean);
      }
      expect(values).not.toContain(false);
      await changes.return?.();
    });
  });
  describe('Codex review of the merge, pass 4', () => {
    it('reports the loss of demand when the old generation loses it as the track moves', async () => {
      const gate = deferred();
      const connections: FakePublisher[] = [];
      const publisher = await superviseRelayPublisher(
        async (options) => {
          if (connections.length === 1) await gate.promise;
          const fake = fakePublisher([...options.namespace]);
          connections.push(fake);
          return fake;
        },
        { url: 'https://relay.example.com/moq', namespace: ['room'], reconnect: fast },
      );
      cleanup.push(() => publisher.close());
      const writer = publisher.registerTrack({ track: 'video' });
      connections[0]!.tracks.get('video')!.setDemand(true);
      await until(() => writer.hasDemand, 'demand');
      await new Promise((resolve) => setTimeout(resolve, 5));
      const changes = writer.demandChanges();
      expect((await changes.next()).value).toBe(true);
      publisher.rotate();
      await new Promise((resolve) => setTimeout(resolve, 5));
      // The viewer leaves in the turn the next generation connects: the track moves before any iterator runs.
      gate.resolve();
      await Promise.resolve();
      connections[0]!.tracks.get('video')!.setDemand(false);
      await until(() => connections[0]!.closeCalls === 1, 'moved and closed');
      expect(writer.hasDemand).toBe(false);
      const next = await Promise.race([
        changes.next(),
        new Promise<undefined>((resolve) => setTimeout(() => resolve(undefined), 50)),
      ]);
      expect(next?.value).toBe(false);
      await changes.return?.();
    });
  });
  describe('Codex review of the merge, pass 5', () => {
    it('reports demand that came back after a false the writer no longer had', async () => {
      const { publisher, connections } = await publishers([]);
      const writer = publisher.registerTrack({ track: 'catalog' });
      const track = connections[0]!.tracks.get('catalog')!;
      track.setDemand(true);
      await until(() => writer.hasDemand, 'demand');
      await new Promise((resolve) => setTimeout(resolve, 5));
      const changes = writer.demandChanges();
      expect((await changes.next()).value).toBe(true);
      // The relay replaced its upstream subscription: false then true, both queued before the supervisor runs.
      track.setDemand(false);
      track.setDemand(true);
      const next = await Promise.race([
        changes.next(),
        new Promise<undefined>((resolve) => setTimeout(() => resolve(undefined), 50)),
      ]);
      expect(next?.value).toBe(true);
      await changes.return?.();
    });

    it('restarts at once when the connection a failed rotation would retry on closes', async () => {
      const connections: FakeSubscriber[] = [];
      const subscriber = await superviseRelaySubscriber(
        async () => {
          const fake = fakeSubscriber();
          connections.push(fake);
          return fake;
        },
        { url: 'https://relay.example.com/moq', reconnect: fast },
      );
      cleanup.push(() => subscriber.close());
      subscriber.want('v', {
        namespace: ['room'],
        track: 'v',
        retry: { initialDelayMs: 60_000, maxDelayMs: 60_000 },
      });
      await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
      connections[0]!.subscriptions[0]!.accept();
      subscriber.rotate();
      await until(() => connections[1]?.subscriptions.length === 1, 'replacement');
      connections[1]!.subscriptions[0]!.reject(UNROUTABLE); // retried on the new connection after a minute
      connections[0]!.end(); // the old connection goes
      await new Promise((resolve) => setTimeout(resolve, 10));
      connections[1]!.end(new Error('lost')); // and so does the one the retry was for
      await until(() => connections[2]?.subscriptions.length === 1, 'subscribed on the next connection at once');
    });
  });
  describe('Codex review of the merge, pass 6', () => {
    it('reports the relay renewing demand after a move its own demand triggered', async () => {
      const { publisher, connections } = await publishers([]);
      const writer = publisher.registerTrack({ track: 'catalog' });
      connections[0]!.tracks.get('catalog')!.setDemand(true);
      await until(() => writer.hasDemand, 'demand');
      await new Promise((resolve) => setTimeout(resolve, 5));
      const changes = writer.demandChanges();
      expect((await changes.next()).value).toBe(true);
      publisher.rotate();
      await until(() => connections[1]?.tracks.has('catalog') === true, 'next generation');
      await new Promise((resolve) => setTimeout(resolve, 5));
      const next = connections[1]!.tracks.get('catalog')!;
      next.setDemand(true); // its iterator yields this and moves the track
      expect((await changes.next()).value).toBe(true); // the move
      await until(() => connections[0]!.closeCalls === 1, 'old generation closed');
      next.setDemand(true); // the relay replaced its upstream subscription
      const renewed = await Promise.race([
        changes.next(),
        new Promise<undefined>((resolve) => setTimeout(() => resolve(undefined), 50)),
      ]);
      expect(renewed?.value).toBe(true);
      await changes.return?.();
    });
  });
  describe('Codex review of the merge, pass 7', () => {
    it('keeps a followed rotation silent when the next connection rotates before its discovery answers', async () => {
      // The second connection's credential is short: it is rotated away before its discovery answers.
      const { subscriber, connections } = await subscribers([
        undefined,
        new Date(Date.now() + 300),
        new Date(Date.now() + 3_600_000),
      ]);
      const seen: string[] = [];
      subscriber.want(
        'v',
        { namespace: ['room'], track: 'v', generations: true, retry: fast },
        {
          onObject: (object) => seen.push(`object ${object.groupId}`),
          onRestarted: ({ reason }) => seen.push(`restarted ${reason}`),
          onSwitched: () => seen.push('switched'),
        },
      );
      await until(() => connections[0]!.discoveries.length === 1, 'discovery');
      const generation = newGeneration(1_000);
      connections[0]!.discoveries[0]!.push({ type: 'announced', namespace: ['room', generation] });
      await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
      connections[0]!.subscriptions[0]!.accept();
      connections[0]!.subscriptions[0]!.object(5);
      subscriber.rotate();
      await until(() => connections[1]?.discoveries.length === 1, 'discovery on the second connection');
      // Before it answers, the second connection is rotated away too, and the first one closes.
      await until(() => connections[2]?.discoveries.length === 1, 'discovery on the third connection');
      connections[0]!.end();
      await new Promise((resolve) => setTimeout(resolve, 10));
      connections[2]!.discoveries[0]!.push({ type: 'announced', namespace: ['room', generation] });
      await until(() => connections[2]!.subscriptions.length === 1, 'replacement on the third connection');
      const replacement = connections[2]!.subscriptions[0]!;
      replacement.accept();
      replacement.object(5); // already delivered
      replacement.object(6);
      expect(seen).toEqual(['object 5', 'object 6']);
    });
  });
  describe('Bugbot on 910723d', () => {
    it('does not restart a followed rotation when a move was waiting to be retried on the old connection', async () => {
      const { subscriber, connections } = await subscribers();
      const seen: string[] = [];
      const handlers: WantHandlers = {
        onObject: (object) => seen.push(`object ${object.groupId}`),
        onRestarted: ({ reason }) => seen.push(`restarted ${reason}`),
        onSwitched: ({ to }) => seen.push(`switched to ${to.track}`),
      };
      const options = { namespace: ['room'], generations: true, retry: { initialDelayMs: 60_000, maxDelayMs: 60_000 } };
      subscriber.want('v', { ...options, track: 'a' }, handlers);
      await until(() => connections[0]!.discoveries.length === 1, 'discovery');
      const generation = newGeneration(1_000);
      connections[0]!.discoveries[0]!.push({ type: 'announced', namespace: ['room', generation] });
      await until(() => connections[0]!.subscriptions.length === 1, 'subscribe a');
      connections[0]!.subscriptions[0]!.accept();
      connections[0]!.subscriptions[0]!.object(5);
      subscriber.want('v', { ...options, track: 'b' }, handlers);
      await until(() => connections[0]!.subscriptions.length === 2, 'move to b');
      connections[0]!.subscriptions[1]!.reject(UNROUTABLE); // the move waits a minute to be retried
      subscriber.rotate();
      await until(() => connections[1]?.discoveries.length === 1, 'discovery on the new connection');
      connections[0]!.end(); // the old connection closes before the new discovery answers
      await new Promise((resolve) => setTimeout(resolve, 10));
      connections[1]!.discoveries[0]!.push({ type: 'announced', namespace: ['room', generation] });
      await until(() => connections[1]!.subscriptions.length === 1, 'b on the new connection');
      const replacement = connections[1]!.subscriptions[0]!;
      expect(replacement.options.track).toBe('b');
      replacement.accept();
      replacement.object(0);
      expect(seen).toEqual(['object 5', 'switched to b', 'object 0']);
    });
  });
});

describe('a supervised track writer demandChanges() iterator under concurrent reads', () => {
  async function start() {
    const connections: FakePublisher[] = [];
    const publisher = await superviseRelayPublisher(
      async (options) => {
        const fake = fakePublisher([...options.namespace]);
        connections.push(fake);
        return fake;
      },
      { url: 'https://relay.example.com/moq', namespace: ['room'], reconnect: fast },
    );
    cleanup.push(() => publisher.close());
    return { publisher, connections };
  }

  async function withTrack(track = 'catalog') {
    const { publisher, connections } = await start();
    const writer = publisher.registerTrack({ track });
    await until(() => publisher.status === 'live', 'live');
    const fake = () => connections[0]!.tracks.get(track)!;
    return { writer, fake };
  }

  it('serves every pending next() on one iterator, one value each, in arrival order', async () => {
    const { writer, fake } = await withTrack();
    const changes = writer.demandChanges();
    expect((await changes.next()).value).toBe(false);
    // Two pending next() calls on the same iterator: the second must not overwrite the first caller's resolver.
    const first = changes.next();
    const second = changes.next();
    fake().setDemand(true);
    expect(await first).toEqual({ done: false, value: true });
    fake().setDemand(false);
    expect(await second).toEqual({ done: false, value: false });
    // A change with no pending reader queues, and a later next() takes it.
    fake().setDemand(true);
    expect((await changes.next()).value).toBe(true);
    await changes.return?.();
  });

  it('resolves every pending next() at once with done when the track closes', async () => {
    const { writer, fake } = await withTrack();
    const changes = writer.demandChanges();
    expect((await changes.next()).value).toBe(false);
    fake().setDemand(true);
    expect((await changes.next()).value).toBe(true);
    const first = changes.next();
    const second = changes.next();
    writer.close();
    expect(await first).toEqual({ done: true, value: undefined });
    expect(await second).toEqual({ done: true, value: undefined });
    // A further read returns done without resolving the listener.
    expect(await changes.next()).toEqual({ done: true, value: undefined });
  });

  it('resolves every pending next() at once with done when return() is called', async () => {
    const { writer, fake } = await withTrack();
    const changes = writer.demandChanges();
    expect((await changes.next()).value).toBe(false);
    fake().setDemand(true);
    expect((await changes.next()).value).toBe(true);
    const first = changes.next();
    const second = changes.next();
    await changes.return?.();
    expect(await first).toEqual({ done: true, value: undefined });
    expect(await second).toEqual({ done: true, value: undefined });
  });
});

describe('SupervisedSubscriber.catchUp', () => {
  async function start() {
    const connections: FakeSubscriber[] = [];
    const subscriber = await superviseRelaySubscriber(
      async () => {
        const fake = fakeSubscriber();
        connections.push(fake);
        return fake;
      },
      { url: 'https://relay.example.com/moq', reconnect: fast },
    );
    cleanup.push(() => subscriber.close());
    const seen: string[] = [];
    const handlers: WantHandlers = {
      onSubscribed: () => seen.push('subscribed'),
      onObject: (object) => seen.push(`object ${object.groupId}`),
      onRestarted: ({ reason }) => seen.push(`restarted ${reason}`),
      onSwitched: () => seen.push('switched'),
      onError: (error) => seen.push(`error ${(error as RelayError).code}`),
    };
    return { subscriber, connections, seen, handlers };
  }

  const slow = { initialDelayMs: 60_000, maxDelayMs: 60_000 };
  const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

  it('opens the replacement while the late subscription keeps delivering, and cancels it at the cutover', async () => {
    const { subscriber, connections, seen, handlers } = await start();
    subscriber.want('video', { namespace: ['room'], track: 'video', retry: slow }, handlers);
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    const first = connections[0]!.subscriptions[0]!;
    first.accept();
    first.object(3);
    first.object(4);
    first.object(5);
    subscriber.catchUp('video');
    await until(() => connections[0]!.subscriptions.length === 2, 'replacement without delay');
    // Make before break: the relay still has a subscriber, so it keeps its own subscription upstream.
    expect(first.cancelled).toBe(false);
    const second = connections[0]!.subscriptions[1]!;
    expect(second.options).toMatchObject({ namespace: ['room'], track: 'video' });
    first.object(6);
    second.accept();
    expect(first.cancelled).toBe(false);
    second.object(9);
    expect(first.cancelled).toBe(true);
    first.object(7); // the late one's backlog, after the cutover
    second.object(10);
    expect(seen).toEqual([
      'subscribed',
      'object 3',
      'object 4',
      'object 5',
      'object 6',
      'restarted catch-up',
      'subscribed',
      'object 9',
      'object 10',
    ]);
  });

  it("cuts over at the replacement's first object, even a repeat, once the late subscription has ended", async () => {
    const { subscriber, connections, seen, handlers } = await start();
    subscriber.want('video', { namespace: ['room'], track: 'video', retry: slow }, handlers);
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    const first = connections[0]!.subscriptions[0]!;
    first.accept();
    first.object(3);
    first.object(4);
    first.object(5);
    subscriber.catchUp('video');
    await until(() => connections[0]!.subscriptions.length === 2, 'replacement');
    const second = connections[0]!.subscriptions[1]!;
    // The late subscription ends before the replacement delivers anything new.
    first.terminate({ errorCode: 0x0, retryInterval: 0, reason: 'internal' });
    await pause(10);
    second.accept();
    // A repeat of what the late one delivered: nothing else delivers now, so the replacement takes over here.
    second.object(5);
    // Cut over already, without waiting for an object the late one had not delivered.
    expect(seen.slice(-2)).toEqual(['restarted terminated', 'subscribed']);
    second.object(6);
    expect(seen).toEqual([
      'subscribed',
      'object 3',
      'object 4',
      'object 5',
      'restarted terminated',
      'subscribed',
      'object 6',
    ]);
    // Still the same attempt: no restart through the retry loop.
    expect(connections[0]!.subscriptions).toHaveLength(2);
  });

  it('still reports the replacement acceptance at a catch-up cutover when onRestarted throws', async () => {
    const { subscriber, connections, seen, handlers } = await start();
    const logged: unknown[] = [];
    const original = console.error;
    console.error = (error: unknown) => logged.push(error);
    try {
      subscriber.want(
        'video',
        { namespace: ['room'], track: 'video', retry: slow },
        {
          ...handlers,
          onRestarted: (info) => {
            handlers.onRestarted?.(info);
            throw new Error('the application failed');
          },
        },
      );
      await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
      const first = connections[0]!.subscriptions[0]!;
      first.accept();
      first.object(3);
      first.object(4);
      subscriber.catchUp('video');
      await until(() => connections[0]!.subscriptions.length === 2, 'replacement');
      const second = connections[0]!.subscriptions[1]!;
      second.accept();
      second.object(9);
      expect(seen).toEqual(['subscribed', 'object 3', 'object 4', 'restarted catch-up', 'subscribed', 'object 9']);
      expect(logged).toHaveLength(1);
    } finally {
      console.error = original;
    }
  });

  it('skips an object the late subscription delivered when it arrives late after the cutover (§3.1)', async () => {
    const { subscriber, connections, seen, handlers } = await start();
    subscriber.want('video', { namespace: ['room'], track: 'video', retry: slow }, handlers);
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    const first = connections[0]!.subscriptions[0]!;
    first.accept();
    first.object(4);
    first.object(5);
    subscriber.catchUp('video');
    await until(() => connections[0]!.subscriptions.length === 2, 'replacement');
    const second = connections[0]!.subscriptions[1]!;
    second.accept();
    second.object(6);
    expect(first.cancelled).toBe(true);
    second.object(5, 0); // late on another stream
    expect(seen).toEqual(['subscribed', 'object 4', 'object 5', 'restarted catch-up', 'subscribed', 'object 6']);
  });

  it("cuts over past the newest group's repeated prefix, at the first object the late subscription had not delivered", async () => {
    const { subscriber, connections, seen, handlers } = await start();
    subscriber.want('video', { namespace: ['room'], track: 'video', retry: slow }, handlers);
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    const first = connections[0]!.subscriptions[0]!;
    first.accept();
    first.object(5);
    first.object(6, 0);
    first.object(6, 1);
    subscriber.catchUp('video');
    await until(() => connections[0]!.subscriptions.length === 2, 'replacement');
    const second = connections[0]!.subscriptions[1]!;
    second.accept();
    // The newest group from its start: the first two the late one delivered already.
    second.object(6, 0);
    second.object(6, 1);
    expect(second.cancelled).toBe(false);
    expect(first.cancelled).toBe(false);
    second.object(6, 2);
    expect(first.cancelled).toBe(true);
    expect(seen).toEqual([
      'subscribed',
      'object 5',
      'object 6',
      'object 6',
      'restarted catch-up',
      'subscribed',
      'object 6',
    ]);
  });

  it('cancels the replacement at once when its first repeat is from a group the late subscription already left', async () => {
    const { subscriber, connections, seen, handlers } = await start();
    subscriber.want('video', { namespace: ['room'], track: 'video', retry: slow }, handlers);
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    const first = connections[0]!.subscriptions[0]!;
    first.accept();
    first.object(3);
    first.object(4);
    subscriber.catchUp('video');
    await until(() => connections[0]!.subscriptions.length === 2, 'replacement');
    const second = connections[0]!.subscriptions[1]!;
    first.object(5);
    first.object(6);
    second.accept();
    second.object(5);
    expect(second.cancelled).toBe(true);
    expect(first.cancelled).toBe(false);
    expect(seen).toEqual(['subscribed', 'object 3', 'object 4', 'object 5', 'object 6']);
  });

  it('cancels a replacement no longer needed even when onObject throws at the object that shows it', async () => {
    const { subscriber, connections, seen, handlers } = await start();
    subscriber.want(
      'video',
      { namespace: ['room'], track: 'video', retry: slow },
      {
        ...handlers,
        onObject: (object) => {
          handlers.onObject?.(object);
          if (object.groupId === 7) throw new Error('the application failed');
        },
      },
    );
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    const first = connections[0]!.subscriptions[0]!;
    first.accept();
    first.object(3);
    first.object(4);
    subscriber.catchUp('video');
    await until(() => connections[0]!.subscriptions.length === 2, 'replacement');
    const second = connections[0]!.subscriptions[1]!;
    first.object(5);
    first.object(6);
    second.accept();
    second.object(6);
    expect(() => first.object(7)).toThrow('the application failed');
    expect(second.cancelled).toBe(true);
    expect(first.cancelled).toBe(false);
    expect(seen).toEqual(['subscribed', 'object 3', 'object 4', 'object 5', 'object 6', 'object 7']);
  });

  it('cancels the replacement, with no restart, when the late subscription has caught up by itself', async () => {
    const { subscriber, connections, seen, handlers } = await start();
    subscriber.want(
      'video',
      { namespace: ['room'], track: 'video', retry: { initialDelayMs: 300, maxDelayMs: 300 } },
      handlers,
    );
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    const first = connections[0]!.subscriptions[0]!;
    first.accept();
    first.object(3);
    first.object(4);
    subscriber.catchUp('video');
    await until(() => connections[0]!.subscriptions.length === 2, 'replacement');
    const second = connections[0]!.subscriptions[1]!;
    // The late subscription reaches the live edge before the replacement delivers.
    first.object(5);
    first.object(6);
    second.accept();
    // The replacement starts with an object the late one delivered: a repeat, dropped while it may still catch up.
    second.object(6);
    expect(second.cancelled).toBe(false);
    // The late one moves past the group the replacement started in: no backlog is left to drop.
    first.object(7);
    expect(second.cancelled).toBe(true);
    expect(first.cancelled).toBe(false);
    expect(seen).toEqual(['subscribed', 'object 3', 'object 4', 'object 5', 'object 6', 'object 7']);
    // What made it late is downstream of the relay, where a replacement cannot skip it: the next catch-up waits out
    // the backoff rather than doubling the traffic on that link again at once.
    subscriber.catchUp('video');
    await pause(100);
    expect(connections[0]!.subscriptions).toHaveLength(2);
    await until(() => connections[0]!.subscriptions.length === 3, 'another replacement after the backoff', 2_000);
  });

  it('keeps catching up at once while each subscription progresses, so the backoff never builds', async () => {
    const { subscriber, connections, seen, handlers } = await start();
    subscriber.want('video', { namespace: ['room'], track: 'video', retry: slow }, handlers);
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    connections[0]!.subscriptions[0]!.accept();
    for (let round = 0; round < 3; round++) {
      const current = connections[0]!.subscriptions[round]!;
      current.object(round * 10 + 1);
      current.object(round * 10 + 2);
      subscriber.catchUp('video');
      await until(() => connections[0]!.subscriptions.length === round + 2, `replacement ${round}`);
      const next = connections[0]!.subscriptions[round + 1]!;
      next.accept();
      next.object(round * 10 + 10);
      expect(current.cancelled).toBe(true);
    }
    expect(seen.filter((entry) => entry === 'restarted catch-up')).toHaveLength(3);
  });

  it('waits out the retry backoff when the subscription never left its first group, still delivering it', async () => {
    const { subscriber, connections, seen, handlers } = await start();
    subscriber.want(
      'video',
      { namespace: ['room'], track: 'video', retry: { initialDelayMs: 300, maxDelayMs: 300 } },
      handlers,
    );
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    const first = connections[0]!.subscriptions[0]!;
    first.accept();
    first.object(3);
    first.object(3, 1);
    subscriber.catchUp('video');
    // The backoff draws from its upper half: at least 150 ms.
    await pause(100);
    expect(first.cancelled).toBe(false);
    expect(connections[0]!.subscriptions).toHaveLength(1);
    first.object(3, 2);
    await until(() => connections[0]!.subscriptions.length === 2, 'replacement after the backoff', 2_000);
    connections[0]!.subscriptions[1]!.accept();
    connections[0]!.subscriptions[1]!.object(8);
    expect(first.cancelled).toBe(true);
    expect(seen).toEqual([
      'subscribed',
      'object 3',
      'object 3',
      'object 3',
      'restarted catch-up',
      'subscribed',
      'object 8',
    ]);
  });

  it('drops a replacement the relay refuses, and the late subscription carries on', async () => {
    const { subscriber, connections, seen, handlers } = await start();
    subscriber.want('video', { namespace: ['room'], track: 'video', retry: slow }, handlers);
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    const first = connections[0]!.subscriptions[0]!;
    first.accept();
    first.object(1);
    first.object(2);
    subscriber.catchUp('video');
    await until(() => connections[0]!.subscriptions.length === 2, 'replacement');
    connections[0]!.subscriptions[1]!.reject(UNROUTABLE);
    await pause(10);
    first.object(3);
    expect(first.cancelled).toBe(false);
    // The late subscription moved on, so the next catch-up opens at once.
    subscriber.catchUp('video');
    await until(() => connections[0]!.subscriptions.length === 3, 'second replacement');
    connections[0]!.subscriptions[2]!.accept();
    connections[0]!.subscriptions[2]!.object(9);
    expect(seen).toEqual([
      'subscribed',
      'object 1',
      'object 2',
      'object 3',
      'restarted catch-up',
      'subscribed',
      'object 9',
    ]);
  });

  it('hands a pending replacement to a rotation, which retries it as any rotation when the relay refuses it', async () => {
    const { subscriber, connections, seen, handlers } = await start();
    subscriber.want('video', { namespace: ['room'], track: 'video', retry: fast }, handlers);
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    const first = connections[0]!.subscriptions[0]!;
    first.accept();
    first.object(1);
    first.object(2);
    subscriber.catchUp('video');
    await until(() => connections[0]!.subscriptions.length === 2, 'catch-up replacement');
    subscriber.rotate();
    await until(() => connections[1]?.subscriptions.length === 1, 'the rotation takes the catch-up over');
    expect(connections[0]!.subscriptions[1]!.cancelled).toBe(true);
    connections[1]!.subscriptions[0]!.reject(UNROUTABLE);
    // Not stranded: the rotation's replacement is tried again on the new connection.
    await until(() => connections[1]!.subscriptions.length === 2, 'the rotation retried');
    expect(first.cancelled).toBe(false);
    const retried = connections[1]!.subscriptions[1]!;
    retried.accept();
    retried.object(5);
    expect(first.cancelled).toBe(true);
    // The retry still owes the catch-up: the skipped backlog is reported.
    expect(seen).toEqual(['subscribed', 'object 1', 'object 2', 'restarted catch-up', 'subscribed', 'object 5']);
  });

  it('hands a catch-up still waiting out its backoff to a rotation, whose cutover reports it', async () => {
    const { subscriber, connections, seen, handlers } = await start();
    subscriber.want('video', { namespace: ['room'], track: 'video', retry: slow }, handlers);
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    const first = connections[0]!.subscriptions[0]!;
    first.accept();
    first.object(3);
    // Still in its first group: the catch-up waits out the 60 s backoff.
    subscriber.catchUp('video');
    await pause(20);
    expect(connections[0]!.subscriptions).toHaveLength(1);
    subscriber.rotate();
    await until(() => connections[1]?.subscriptions.length === 1, 'the rotation takes the waiting catch-up over');
    const rotated = connections[1]!.subscriptions[0]!;
    rotated.accept();
    rotated.object(9);
    expect(first.cancelled).toBe(true);
    expect(seen).toEqual(['subscribed', 'object 3', 'restarted catch-up', 'subscribed', 'object 9']);
    // The waiting catch-up was taken over, not left to open a second replacement later.
    expect(connections[0]!.subscriptions).toHaveLength(1);
    expect(connections[1]!.subscriptions).toHaveLength(1);
  });

  it('keeps a pending replacement when the key is wanted again with the same options', async () => {
    const { subscriber, connections, seen, handlers } = await start();
    const options = { namespace: ['room'], track: 'video', retry: slow };
    subscriber.want('video', options, handlers);
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    const first = connections[0]!.subscriptions[0]!;
    first.accept();
    first.object(1);
    first.object(2);
    subscriber.catchUp('video');
    await until(() => connections[0]!.subscriptions.length === 2, 'replacement');
    subscriber.want('video', options, handlers);
    await pause(10);
    const second = connections[0]!.subscriptions[1]!;
    expect(second.cancelled).toBe(false);
    second.accept();
    second.object(7);
    expect(seen).toEqual(['subscribed', 'object 1', 'object 2', 'restarted catch-up', 'subscribed', 'object 7']);
  });

  it('is ignored for a key that is not wanted, or was forgotten', async () => {
    const { subscriber, connections, seen, handlers } = await start();
    subscriber.want('video', { namespace: ['room'], track: 'video', retry: fast }, handlers);
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    const first = connections[0]!.subscriptions[0]!;
    first.accept();
    first.object(1);
    first.object(2);
    expect(() => subscriber.catchUp('audio')).not.toThrow();
    await pause(30);
    expect(first.cancelled).toBe(false);
    expect(connections[0]!.subscriptions).toHaveLength(1);
    subscriber.unwant('video');
    expect(() => subscriber.catchUp('video')).not.toThrow();
    await pause(30);
    expect(connections[0]!.subscriptions).toHaveLength(1);
    expect(seen).toEqual(['subscribed', 'object 1', 'object 2']);
  });

  it('throws a TypeError for a key that is not a string', async () => {
    const { subscriber } = await start();
    expect(() => subscriber.catchUp(undefined as unknown as string)).toThrow(TypeError);
    expect(() => subscriber.catchUp(7 as unknown as string)).toThrow(TypeError);
    expect(() => subscriber.catchUp(null as unknown as string)).toThrow(TypeError);
  });

  it('does nothing before the subscription is accepted', async () => {
    const { subscriber, connections, seen, handlers } = await start();
    subscriber.want('video', { namespace: ['room'], track: 'video', retry: fast }, handlers);
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    const first = connections[0]!.subscriptions[0]!;
    subscriber.catchUp('video');
    await pause(30);
    expect(first.cancelled).toBe(false);
    expect(connections[0]!.subscriptions).toHaveLength(1);
    first.accept();
    first.object(1);
    expect(seen).toEqual(['subscribed', 'object 1']);
  });

  it('ignores further calls while a catch-up is under way, waiting or pending', async () => {
    const { subscriber, connections, seen, handlers } = await start();
    subscriber.want(
      'video',
      { namespace: ['room'], track: 'video', retry: { initialDelayMs: 300, maxDelayMs: 300 } },
      handlers,
    );
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    const first = connections[0]!.subscriptions[0]!;
    first.accept();
    first.object(1);
    subscriber.catchUp('video');
    subscriber.catchUp('video');
    await until(() => connections[0]!.subscriptions.length === 2, 'replacement after the backoff', 2_000);
    // The replacement is not accepted yet: a call now opens nothing more.
    subscriber.catchUp('video');
    await pause(30);
    expect(connections[0]!.subscriptions).toHaveLength(2);
    expect(connections[0]!.subscriptions[1]!.cancelled).toBe(false);
    connections[0]!.subscriptions[1]!.accept();
    connections[0]!.subscriptions[1]!.object(4);
    expect(seen.filter((entry) => entry === 'restarted catch-up')).toHaveLength(1);
  });

  it('leaves the other wants alone', async () => {
    const { subscriber, connections, handlers } = await start();
    const audioSeen: string[] = [];
    subscriber.want('video', { namespace: ['room'], track: 'video', retry: fast }, handlers);
    subscriber.want(
      'audio',
      { namespace: ['room'], track: 'audio', retry: fast },
      { onRestarted: ({ reason }) => audioSeen.push(reason) },
    );
    await until(() => connections[0]!.subscriptions.length === 2, 'both subscribe');
    const [video, audio] = connections[0]!.subscriptions as [
      (typeof connections)[0]['subscriptions'][0],
      (typeof connections)[0]['subscriptions'][0],
    ];
    video.accept();
    audio.accept();
    video.object(1);
    video.object(2);
    subscriber.catchUp('video');
    await until(() => connections[0]!.subscriptions.length === 3, 'video replacement');
    connections[0]!.subscriptions[2]!.accept();
    connections[0]!.subscriptions[2]!.object(5);
    expect(video.cancelled).toBe(true);
    expect(audio.cancelled).toBe(false);
    expect(audioSeen).toEqual([]);
  });
});

describe('SupervisedSubscriber.fill', () => {
  async function start() {
    const connections: FakeSubscriber[] = [];
    const subscriber = await superviseRelaySubscriber(
      async () => {
        const fake = fakeSubscriber();
        connections.push(fake);
        return fake;
      },
      { url: 'https://relay.example.com/moq', reconnect: fast },
    );
    cleanup.push(() => subscriber.close());
    const seen: string[] = [];
    const handlers: WantHandlers = {
      onObject: (object) => seen.push(`object ${object.groupId}`),
      onFillObject: (object) => seen.push(`filled ${object.groupId}`),
      onRestarted: ({ reason }) => seen.push(`restarted ${reason}`),
    };
    return { subscriber, connections, seen, handlers };
  }

  it('fills on the current subscription, and its objects reach onFillObject, not onObject', async () => {
    const { subscriber, connections, seen, handlers } = await start();
    subscriber.want('audio', { namespace: ['room'], track: 'audio', retry: fast }, handlers);
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    const live = connections[0]!.subscriptions[0]!;
    live.accept();
    live.object(9);
    const fill = subscriber.fill('audio', { startGroup: 4, endGroup: 5 }, { priority: 0, maxInFlight: 2 });
    expect(fill).toBeDefined();
    expect(live.fills).toHaveLength(1);
    expect(live.fills[0]).toMatchObject({
      range: { startGroup: 4, endGroup: 5 },
      options: { priority: 0, maxInFlight: 2 },
    });
    live.fills[0]!.object(4);
    live.object(10);
    live.fills[0]!.object(5);
    live.fills[0]!.end({ kind: 'complete', objects: 2, failedGroups: [] });
    await expect(fill!.ended).resolves.toEqual({ kind: 'complete', objects: 2, failedGroups: [] });
    expect(seen).toEqual(['object 9', 'filled 4', 'object 10', 'filled 5']);
  });

  it('returns undefined for an unknown key and before acceptance, and checks its arguments regardless', async () => {
    const { subscriber, connections, handlers } = await start();
    expect(subscriber.fill('audio', { startGroup: 1, endGroup: 2 })).toBeUndefined();
    subscriber.want('audio', { namespace: ['room'], track: 'audio', retry: fast }, handlers);
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    expect(subscriber.fill('audio', { startGroup: 1, endGroup: 2 })).toBeUndefined();
    expect(connections[0]!.subscriptions[0]!.fills).toHaveLength(0);
    expect(() => subscriber.fill(7 as unknown as string, { startGroup: 1, endGroup: 2 })).toThrow(TypeError);
    expect(() => subscriber.fill('video', { startGroup: 3, endGroup: 2 })).toThrow(RangeError);
    expect(() => subscriber.fill('video', { startGroup: 1, endGroup: 2 }, { via: 'subscription' as never })).toThrow(
      TypeError,
    );
  });

  it('ends with the subscription it was made on: a catch-up cutover stops its objects', async () => {
    const { subscriber, connections, seen, handlers } = await start();
    subscriber.want('audio', { namespace: ['room'], track: 'audio', retry: fast }, handlers);
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    const first = connections[0]!.subscriptions[0]!;
    first.accept();
    first.object(1);
    first.object(2);
    const fill = subscriber.fill('audio', { startGroup: 0, endGroup: 0 });
    subscriber.catchUp('audio');
    await until(() => connections[0]!.subscriptions.length === 2, 'replacement');
    const second = connections[0]!.subscriptions[1]!;
    second.accept();
    second.object(8);
    first.fills[0]!.object(0); // after the cutover: not delivered
    await expect(fill!.ended).resolves.toMatchObject({ kind: 'failed', cause: 'subscription-ended' });
    // The gap the catch-up skipped can be filled on the new subscription.
    subscriber.fill('audio', { startGroup: 3, endGroup: 7 });
    expect(second.fills).toHaveLength(1);
    second.fills[0]!.object(3);
    expect(seen).toEqual(['object 1', 'object 2', 'restarted catch-up', 'object 8', 'filled 3']);
  });
});

describe('a supervised publisher that keeps its root across connections (generations: false)', () => {
  async function start() {
    const connections: FakePublisher[] = [];
    const generations: string[][] = [];
    const publisher = await superviseRelayPublisher(
      async (connection) => {
        const fake = fakePublisher([...connection.namespace]);
        connections.push(fake);
        return fake;
      },
      {
        url: 'https://relay.example.com/moq',
        namespace: ['room', 'alice'],
        generations: false,
        reconnect: fast,
        onGeneration: ({ namespace }) => generations.push(namespace),
      },
    );
    cleanup.push(() => publisher.close());
    return { publisher, connections, generations };
  }

  it('serves the root itself on every connection, a reconnect included, and reports it', async () => {
    const { publisher, connections, generations } = await start();
    expect(connections[0]!.namespace).toEqual(['room', 'alice']);
    expect(publisher.generation?.namespace).toEqual(['room', 'alice']);
    const writer = publisher.registerTrack({ track: 'video' });
    await writer.write(new Uint8Array([1]));

    connections[0]!.end(new RelayError('TRANSPORT_ERROR', 'gone', 'connection'));
    await until(() => connections.length === 2 && publisher.status === 'live', 'second connection');
    expect(connections[1]!.namespace).toEqual(['room', 'alice']);
    expect(generations).toEqual([
      ['room', 'alice'],
      ['room', 'alice'],
    ]);
    await writer.write(new Uint8Array([2]));
    expect(connections[1]!.tracks.get('video')!.writes).toEqual([new Uint8Array([2])]);
  });

  it('announces the root on the replacement beside the connection it replaces, and closes the old one once moved', async () => {
    const { publisher, connections } = await start();
    const writer = publisher.registerTrack({ track: 'video' });
    connections[0]!.tracks.get('video')!.setDemand(true);
    await until(() => writer.hasDemand, 'demand');

    publisher.rotate();
    await until(() => connections[1]?.tracks.has('video') === true, 'replacement registered the track');
    expect(connections[1]!.namespace).toEqual(['room', 'alice']);
    // Both serve: the old connection keeps its viewers until the track has demand on the replacement.
    await writer.write(new Uint8Array([1]));
    expect(connections[0]!.tracks.get('video')!.writes).toEqual([new Uint8Array([1])]);
    expect(connections[0]!.closeCalls).toBe(0);
    connections[1]!.tracks.get('video')!.setDemand(true);
    await writer.write(new Uint8Array([2]));
    expect(connections[1]!.tracks.get('video')!.writes).toEqual([new Uint8Array([2])]);
    await until(() => connections[0]!.closeCalls === 1, 'old connection closed');
  });

  it('checks generations at once', async () => {
    await expect(
      superviseRelayPublisher(async () => fakePublisher(['room']), {
        url: 'https://relay.example.com/moq',
        namespace: ['room'],
        generations: 'no' as never,
      }),
    ).rejects.toThrow(TypeError);
  });
});

describe('a fixed-namespace want after PUBLISH_DONE', () => {
  const slow = { initialDelayMs: 10_000, maxDelayMs: 10_000 };

  async function start() {
    const connections: FakeSubscriber[] = [];
    const subscriber = await superviseRelaySubscriber(
      async () => {
        const fake = fakeSubscriber();
        connections.push(fake);
        return fake;
      },
      { url: 'https://relay.example.com/moq', reconnect: fast },
    );
    cleanup.push(() => subscriber.close());
    const seen: string[] = [];
    const handlers: WantHandlers = {
      onSubscribed: () => seen.push('subscribed'),
      onObject: (object) => seen.push(`object ${object.groupId}`),
      onPublisherDone: () => seen.push('done'),
      onRestarted: ({ reason }) => seen.push(`restarted ${reason}`),
    };
    return { subscriber, connections, seen, handlers, fake: () => connections[0]! };
  }

  it('resubscribes at once, with no backoff, when the subscription had made progress', async () => {
    // The trap: a handover's old publisher ending its subscriptions with TRACK_ENDED, while the namespace stays
    // announced by the new one, used to wait out the retry backoff before the new one was asked.
    const { subscriber, seen, handlers, fake } = await start();
    subscriber.want('v', { namespace: ['room'], track: 'v', retry: slow }, handlers);
    await until(() => fake().subscriptions.length === 1, 'subscribed');
    const first = fake().subscriptions[0]!;
    first.accept();
    first.object(7);
    first.object(8);
    first.done(); // TRACK_ENDED, as a publisher's clean close sends it
    await until(() => fake().subscriptions.length === 2, 'resubscribed at once', 200);
    fake().subscriptions[1]!.accept();
    fake().subscriptions[1]!.object(9);
    expect(seen).toEqual([
      'subscribed',
      'object 7',
      'object 8',
      'done',
      'restarted publisher-done',
      'subscribed',
      'object 9',
    ]);
  });

  it('backs off after a resubscribe that only replays the cached group and another done: no spin', async () => {
    const { subscriber, fake } = await start();
    subscriber.want('v', { namespace: ['room'], track: 'v', retry: slow });
    await until(() => fake().subscriptions.length === 1, 'subscribed');
    fake().subscriptions[0]!.accept();
    fake().subscriptions[0]!.object(1);
    fake().subscriptions[0]!.object(2);
    fake().subscriptions[0]!.done();
    await until(() => fake().subscriptions.length === 2, 'resubscribed at once', 200);
    // A finished track still announced: the relay replays its last group, then another done.
    fake().subscriptions[1]!.accept();
    fake().subscriptions[1]!.object(2);
    fake().subscriptions[1]!.done();
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(fake().subscriptions).toHaveLength(2);
  });

  it('backs off after a done on a subscription that made no progress', async () => {
    const { subscriber, fake } = await start();
    subscriber.want('v', { namespace: ['room'], track: 'v', retry: slow });
    await until(() => fake().subscriptions.length === 1, 'subscribed');
    fake().subscriptions[0]!.accept();
    fake().subscriptions[0]!.object(4);
    fake().subscriptions[0]!.done();
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(fake().subscriptions).toHaveLength(1);
  });

  it('resubscribes at once when the namespace is withdrawn and announced again after the immediate attempt is refused', async () => {
    const { subscriber, fake } = await start();
    subscriber.want('v', { namespace: ['room'], track: 'v', retry: slow });
    await until(() => fake().subscriptions.length === 1, 'subscribed');
    fake().subscriptions[0]!.accept();
    fake().subscriptions[0]!.object(1);
    fake().subscriptions[0]!.object(2);
    fake().subscriptions[0]!.done();
    await until(() => fake().subscriptions.length === 2, 'resubscribed at once', 200);
    // The route is being retired: withdrawn for a moment.
    fake().subscriptions[1]!.reject(UNROUTABLE);
    await until(() => fake().discoveries.length === 1, 'watching the namespace');
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(fake().subscriptions).toHaveLength(2);
    fake().discoveries[0]!.push({ type: 'announced', namespace: ['room'] });
    await until(() => fake().subscriptions.length === 3, 'resubscribed on the announcement', 200);
  });

  it('keeps the backoff for other PUBLISH_DONE statuses when following generations', async () => {
    const { subscriber, fake } = await start();
    subscriber.want('v', { namespace: ['room'], track: 'v', generations: true, retry: slow });
    await until(() => fake().discoveries.length === 1, 'discovering');
    fake().discoveries[0]!.push({ type: 'announced', namespace: ['room', 'g1'] });
    await until(() => fake().subscriptions.length === 1, 'subscribed');
    fake().subscriptions[0]!.accept();
    fake().subscriptions[0]!.object(1);
    fake().subscriptions[0]!.object(2);
    done(fake().subscriptions[0]!, 0);
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(fake().subscriptions).toHaveLength(1);
  });
});

describe('a rotation whose replacement numbers lower than the old subscription', () => {
  async function subscribers() {
    const connections: FakeSubscriber[] = [];
    const subscriber = await superviseRelaySubscriber(
      async () => {
        const fake = fakeSubscriber();
        connections.push(fake);
        return fake;
      },
      { url: 'https://relay.example.com/moq', reconnect: fast },
    );
    cleanup.push(() => subscriber.close());
    const seen: string[] = [];
    subscriber.want(
      'video',
      { namespace: ['room'], track: 'video', retry: fast },
      {
        onSubscribed: () => seen.push('subscribed'),
        onObject: (object) => seen.push(`object ${object.groupId}:${object.objectId}`),
        onRestarted: ({ reason }) => seen.push(`restarted ${reason}`),
        onSwitched: () => seen.push('switched'),
      },
    );
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    const old = connections[0]!.subscriptions[0]!;
    old.accept();
    old.object(100);
    old.object(101);
    subscriber.rotate();
    await until(() => connections[1]?.subscriptions.length === 1, 'resubscribe on the new connection');
    const replacement = connections[1]!.subscriptions[0]!;
    replacement.accept();
    return { seen, old, replacement };
  }

  const realNow = performance.now.bind(performance);
  afterEach(() => {
    vi.restoreAllMocks();
  });

  /** Move `performance.now()` on by `ms`, as that much time passing would. */
  function skew(ms: number) {
    vi.spyOn(performance, 'now').mockImplementation(() => realNow() + ms);
  }

  it('restarts on the replacement once its lower groups keep moving on past the window, instead of stalling', async () => {
    // The trap: the replacement's objects are all at or before what the old subscription delivered, so they were
    // skipped as repeats until its Group IDs passed 101: an hour-old stream stalled for an hour.
    const { seen, old, replacement } = await subscribers();
    replacement.object(0);
    expect(old.cancelled).toBe(true);
    replacement.object(1);
    expect(seen).toEqual(['subscribed', 'object 100:0', 'object 101:0']);
    skew(RENUMBERED_AFTER_MS);
    replacement.object(2);
    replacement.object(2, 1);
    replacement.object(3);
    expect(seen).toEqual([
      'subscribed',
      'object 100:0',
      'object 101:0',
      'restarted publisher-done',
      'subscribed',
      'object 2:0',
      'object 2:1',
      'object 3:0',
    ]);
  });

  it('skips a late earlier object past the window: it is not the publisher moving on', async () => {
    const { seen, replacement } = await subscribers();
    replacement.object(101);
    skew(RENUMBERED_AFTER_MS);
    replacement.object(100);
    replacement.object(102);
    expect(seen).toEqual(['subscribed', 'object 100:0', 'object 101:0', 'object 102:0']);
  });

  it('keeps skipping repeats from a relay a group behind, within the window, and goes on with no restart', async () => {
    const { seen, replacement } = await subscribers();
    replacement.object(100);
    replacement.object(101);
    replacement.object(102);
    skew(RENUMBERED_AFTER_MS);
    // Past the window, but something new was delivered already: an earlier object now is a late one.
    replacement.object(100, 1);
    replacement.object(103);
    expect(seen).toEqual(['subscribed', 'object 100:0', 'object 101:0', 'object 102:0', 'object 103:0']);
  });
});

describe('group numbering of a publisher that keeps its root, through the in-memory relay', () => {
  it('numbers on across a reconnect, so a viewer subscribed to the root sees Group IDs keep increasing', async () => {
    const relay = createRelayHub();
    cleanup.push(() => relay.destroy());
    const open = new Set<MoqtTransport>();
    const createTransport: RelayTransportFactory = (url, protocols) => {
      const connection = relay.connectPublisher(url, protocols);
      open.add(connection.transport);
      return connection;
    };
    const publisher = await connectSupervisedPublisher({
      url: 'https://relay.example.com/moq',
      namespace: ['room', 'alice'],
      generations: false,
      createTransport,
      reconnect: fast,
    });
    cleanup.push(() => publisher.close());
    const events = publisher.registerTrack({ track: 'events' });

    const viewer = await connectRelaySubscriber({
      url: 'https://relay.example.com/moq',
      createTransport: relay.connectSubscriber as never,
    });
    cleanup.push(() => viewer.close());
    const groups: number[] = [];
    const subscription = viewer.subscribe(
      { namespace: ['room', 'alice'], track: 'events' },
      { onObject: (object) => groups.push(object.groupId) },
    );
    await subscription.subscribed;
    await vi.waitFor(() => expect(events.hasDemand).toBe(true));
    await events.write(new Uint8Array([1]));
    await events.write(new Uint8Array([2]));
    await vi.waitFor(() => expect(groups).toEqual([0, 1]));

    for (const transport of open) transport.close({ closeCode: 0, reason: 'dropped' });
    await vi.waitFor(() => expect(relay.publisherConnections()).toBe(2));
    await vi.waitFor(() => expect(events.hasDemand).toBe(true));
    await events.write(new Uint8Array([3]));
    await vi.waitFor(() => expect(groups).toEqual([0, 1, 2]));
  });
});
