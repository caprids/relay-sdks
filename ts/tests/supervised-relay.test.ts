import { afterEach, describe, expect, it } from 'vitest';
import { RelayError } from '../src/errors.js';
import type { RelaySession } from '../src/relay-session.js';
import { superviseRelayPublisher } from '../src/supervised-publisher.js';
import { superviseRelay } from '../src/supervised-relay.js';
import { deferred, type FakeSession, fakePublisher, fakeSession, until } from './helpers/supervision-fakes.js';

const fast = { initialDelayMs: 0, maxDelayMs: 0 };
const cleanup: (() => unknown)[] = [];
afterEach(async () => {
  for (const close of cleanup.splice(0)) await close();
});

async function start(options: { expiresAt?: () => Date | undefined } = {}) {
  const connections: FakeSession[] = [];
  const statuses: [string, unknown][] = [];
  const generations: string[] = [];
  const relay = await superviseRelay(
    async () => {
      const session = fakeSession(options.expiresAt?.());
      connections.push(session);
      return session as unknown as RelaySession;
    },
    {
      url: 'https://relay.example.com/moq',
      reconnect: fast,
      onStatus: (status, error) => statuses.push([status, error]),
      onGeneration: ({ generation }) => generations.push(generation),
    },
  );
  cleanup.push(() => relay.close());
  return { relay, connections, statuses, generations };
}

const namespaces = (session: FakeSession) => [...session.publications.keys()].sort();

describe('connectSupervisedRelay', () => {
  it('serves every root under the connection generation, and subscribes on the same connection', async () => {
    const { relay, connections, generations } = await start();
    const generation = relay.generation!;
    expect(generations).toEqual([generation]);
    const me = relay.publish(['p', 'alice']);
    const host = relay.publish(['host']);
    expect(me.namespace).toEqual(['p', 'alice', generation]);
    expect(host.namespace).toEqual(['host', generation]);
    expect(namespaces(connections[0]!)).toEqual([`host/${generation}`, `p/alice/${generation}`]);

    const video = me.registerTrack({ track: 'video' });
    connections[0]!.publications.get(`p/alice/${generation}`)!.tracks.get('video')!.setDemand(true);
    await video.write(new Uint8Array([1]));
    expect(connections[0]!.publications.get(`p/alice/${generation}`)!.tracks.get('video')!.writes).toEqual([
      new Uint8Array([1]),
    ]);

    relay.want('bob', { namespace: ['p', 'bob', 'g1'], track: 'video', retry: fast });
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe on the one connection');
    expect(connections).toHaveLength(1);
  });

  it('brings every root, track and want back together as the next generation after a reconnect', async () => {
    const { relay, connections, statuses, generations } = await start();
    const me = relay.publish(['p', 'alice']);
    relay.publish(['host']);
    const writer = me.registerTrack({ track: 'video' });
    relay.want('bob', { namespace: ['p', 'bob', 'g1'], track: 'video', retry: fast });
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    connections[0]!.subscriptions[0]!.accept();

    const lost = new RelayError('TRANSPORT_ERROR', 'gone', 'connection');
    connections[0]!.end(lost);
    await until(() => connections.length === 2 && relay.status === 'live', 'second connection');
    expect(statuses).toContainEqual(['reconnecting', lost]);
    const [first, second] = generations;
    expect(second! > first!).toBe(true);
    expect(namespaces(connections[1]!)).toEqual([`host/${second}`, `p/alice/${second}`]);
    await until(() => connections[1]!.subscriptions.length === 1, 'want resubscribed on the new connection');

    connections[1]!.publications.get(`p/alice/${second}`)!.tracks.get('video')!.setDemand(true);
    await writer.write(new Uint8Array([2]));
    expect(connections[1]!.publications.get(`p/alice/${second}`)!.tracks.get('video')!.writes).toEqual([
      new Uint8Array([2]),
    ]);
  });

  it('fails a write between connections with RECONNECTING', async () => {
    const gate = deferred();
    let calls = 0;
    const connections: FakeSession[] = [];
    const relay = await superviseRelay(
      async () => {
        calls += 1;
        if (calls > 1) await gate.promise;
        const session = fakeSession();
        connections.push(session);
        return session as unknown as RelaySession;
      },
      { url: 'https://relay.example.com/moq', reconnect: fast },
    );
    cleanup.push(() => relay.close());
    const writer = relay.publish(['p', 'alice']).registerTrack({ track: 'video' });
    connections[0]!.end(new RelayError('TRANSPORT_ERROR', 'gone', 'connection'));
    await until(() => relay.status === 'reconnecting', 'reconnecting');
    await expect(writer.write(new Uint8Array([1]))).rejects.toMatchObject({ code: 'RECONNECTING' });
    gate.resolve();
    await until(() => relay.status === 'live', 'live again');
  });

  it('replaces the whole connection when the relay stops soliciting one root', async () => {
    const { relay, connections, statuses, generations } = await start();
    relay.publish(['p', 'alice']);
    relay.publish(['host']);
    const first = generations[0]!;
    const withdrawn = new RelayError('NAMESPACE_ENDED', 'Relay withdrew the namespace', 'connection');
    connections[0]!.publications.get(`host/${first}`)!.end(withdrawn);
    await until(() => connections.length === 2 && relay.status === 'live', 'replacement connection');
    expect(statuses).toContainEqual(['reconnecting', withdrawn]);
    // The old connection is closed, not left serving the other root.
    let oldClosed = false;
    void connections[0]!.closed.then(() => {
      oldClosed = true;
    });
    await until(() => oldClosed, 'old connection closed');
    const second = generations[1]!;
    expect(namespaces(connections[1]!)).toEqual([`host/${second}`, `p/alice/${second}`]);
  });

  it('rotates make-before-break: the tracks and the wants move, then the old connection closes', async () => {
    const { relay, connections, generations } = await start();
    const me = relay.publish(['p', 'alice']);
    const writer = me.registerTrack({ track: 'video' });
    const objects: number[] = [];
    relay.want(
      'bob',
      { namespace: ['p', 'bob', 'g1'], track: 'video', retry: fast },
      { onObject: (object) => objects.push(object.groupId) },
    );
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    connections[0]!.subscriptions[0]!.accept();
    connections[0]!.subscriptions[0]!.object(1);
    const firstTrack = connections[0]!.publications.get(`p/alice/${generations[0]}`)!.tracks.get('video')!;
    firstTrack.setDemand(true);

    relay.rotate();
    await until(() => connections.length === 2 && generations.length === 2, 'replacement up');
    const second = generations[1]!;
    expect(relay.generation).toBe(second);
    expect(me.namespace).toEqual(['p', 'alice', second]);
    // The old connection keeps serving until the track has demand on the new one.
    await until(() => connections[1]!.subscriptions.length === 1, 'want moved');
    connections[1]!.subscriptions[0]!.accept();
    connections[1]!.subscriptions[0]!.object(2);
    const nextTrack = connections[1]!.publications.get(`p/alice/${second}`)!.tracks.get('video')!;
    nextTrack.setDemand(true);
    await writer.write(new Uint8Array([9]));
    expect(nextTrack.writes).toEqual([new Uint8Array([9])]);
    await until(() => firstTrack.closed, 'old connection closed');
    expect(objects).toEqual([1, 2]);
    expect(relay.status).toBe('live');
  });

  it('publishes a root added while live, keeps roots unique, and closes one publication alone', async () => {
    const { relay, connections } = await start();
    const generation = relay.generation!;
    const me = relay.publish(['p', 'alice']);
    expect(() => relay.publish(['p', 'alice'])).toThrow(RangeError);
    const host = relay.publish(['host']);
    host.registerTrack({ track: 'chat' });
    await host.close();
    expect(connections[0]!.publications.get(`host/${generation}`)!.closeCalls).toBe(1);
    expect(() => host.registerTrack({ track: 'other' })).toThrow(RelayError);
    expect(() => relay.publish(['host'])).toThrow(RangeError);
    // The connection and the other publication carry on.
    expect(relay.status).toBe('live');
    expect(me.namespace).toEqual(['p', 'alice', generation]);
    expect(connections[0]!.publications.get(`p/alice/${generation}`)!.closeCalls).toBe(0);
  });

  it('checks a root at once, and refuses calls after close', async () => {
    const { relay, statuses } = await start();
    expect(() => relay.publish([])).toThrow(TypeError);
    expect(() => relay.publish(Array.from({ length: 32 }, (_, i) => `f${i}`))).toThrow(RangeError);
    await relay.close();
    expect(statuses.at(-1)).toEqual(['closed', undefined]);
    expect(await relay.closed).toEqual({});
    expect(() => relay.publish(['p'])).toThrow(RelayError);
    expect(() => relay.want('k', { namespace: ['p'], track: 't' })).toThrow(RelayError);
  });

  it('ends the writers and closes the connection on close', async () => {
    const { relay, connections } = await start();
    const writer = relay.publish(['p', 'alice']).registerTrack({ track: 'video' });
    await relay.close();
    expect(writer.closed).toBe(true);
    expect(connections[0]!.publications.size).toBe(1);
    expect([...connections[0]!.publications.values()][0]!.tracks.get('video')!.closed).toBe(true);
    expect(relay.generation).toBeUndefined();
  });
});

describe('connectSupervisedRelay publishing roots', () => {
  it('never reports its own roots, also from the connection a rotation is replacing', async () => {
    const { relay, connections } = await start();
    relay.publish(['room', 'p', 'alice']);
    const changes: string[][] = [];
    relay.publishingRoots(
      { prefix: ['room', 'p'] },
      { onChanged: ({ present }) => changes.push([...present.keys()].sort()) },
    );
    await until(() => connections[0]!.discoveries.length === 1, 'discovery');
    const discovery = connections[0]!.discoveries[0]!;
    // What the old connection would see during a rotation: its own next generation, announced by another session.
    discovery.push({ type: 'announced', namespace: ['room', 'p', 'alice', 'g2'] });
    discovery.push({ type: 'announced', namespace: ['room', 'p', 'bob', 'g1'] });
    discovery.push({ type: 'loaded' });
    await until(() => changes.length > 0 && changes.at(-1)!.includes('bob'), 'bob listed');
    expect(changes.flat()).not.toContain('alice');
  });
});

describe('connectSupervisedRelay publishing a root that keeps its namespace (generations: false)', () => {
  it('serves that root as itself on every connection, beside roots that change generation', async () => {
    const { relay, connections } = await start();
    const fixed = relay.publish(['room', 'alice'], { generations: false });
    const host = relay.publish(['host']);
    const first = relay.generation!;
    expect(fixed.namespace).toEqual(['room', 'alice']);
    expect(host.namespace).toEqual(['host', first]);
    expect(namespaces(connections[0]!)).toEqual([`host/${first}`, 'room/alice']);

    connections[0]!.end(new RelayError('TRANSPORT_ERROR', 'gone', 'connection'));
    await until(() => connections.length === 2 && relay.status === 'live', 'second connection');
    const second = relay.generation!;
    expect(namespaces(connections[1]!)).toEqual([`host/${second}`, 'room/alice']);
    expect(fixed.namespace).toEqual(['room', 'alice']);
  });

  it('never reports the root itself as another publisher', async () => {
    const { relay, connections } = await start();
    relay.publish(['room', 'p', 'alice'], { generations: false });
    const changes: string[][] = [];
    relay.publishingRoots(
      { prefix: ['room', 'p'] },
      { onChanged: ({ present }) => changes.push([...present.keys()].sort()) },
    );
    await until(() => connections[0]!.discoveries.length === 1, 'discovery');
    const discovery = connections[0]!.discoveries[0]!;
    // What the old connection sees during a rotation: the replacement announcing the same namespace.
    discovery.push({ type: 'announced', namespace: ['room', 'p', 'alice'] });
    discovery.push({ type: 'announced', namespace: ['room', 'p', 'bob'] });
    discovery.push({ type: 'loaded' });
    await until(() => changes.length > 0 && changes.at(-1)!.includes('bob'), 'bob listed');
    expect(changes.flat()).not.toContain('alice');
  });

  it('checks its options at once', async () => {
    const { relay } = await start();
    expect(() => relay.publish(['a'], { generations: 1 as never })).toThrow(TypeError);
    expect(() => relay.publish(['c'], { generations: null as never })).toThrow(TypeError);
    expect(() => relay.publish(['b'], 'x' as never)).toThrow(TypeError);
  });
});

describe('Codex pass 1 on #529', () => {
  const options = { url: 'https://relay.example.com/moq', reconnect: fast };

  it('close closes a session faulted while its replacement is connecting', async () => {
    const old = fakeSession();
    let attempts = 0;
    let closes = 0;
    const close = old.close.bind(old);
    old.close = async () => {
      closes++;
      await close();
    };
    const relay = await superviseRelay(async ({ signal }) => {
      if (++attempts === 1) return old as unknown as RelaySession;
      await new Promise((_, reject) => signal!.addEventListener('abort', () => reject(signal!.reason), { once: true }));
      throw new Error('unreachable');
    }, options);
    relay.publish(['alice']);
    relay.publish(['host']);
    relay.rotate();
    await until(() => attempts === 2);
    old.publications
      .values()
      .next()
      .value!.end(new RelayError('NAMESPACE_ENDED', 'withdrawn', 'connection'));
    await until(() => relay.status === 'reconnecting');
    await relay.close();
    try {
      expect(closes).toBe(1);
    } finally {
      await close();
    }
  });

  it('close waits for a connection that ended at GOAWAY to finish draining', async () => {
    const old = fakeSession();
    const drain = deferred();
    let drained = false;
    let attempts = 0;
    const close = old.close.bind(old);
    // As a duplex session after GOAWAY: `closed` settles at once, and closing still drains its publisher.
    old.close = async () => {
      await drain.promise;
      drained = true;
      await close();
    };
    const relay = await superviseRelay(
      async ({ signal }) => {
        if (++attempts === 1) return old as unknown as RelaySession;
        throw signal!.reason ?? new RelayError('TRANSPORT_ERROR', 'unreachable', 'connection');
      },
      { ...options, reconnect: { initialDelayMs: 10_000, maxDelayMs: 10_000 } },
    );
    relay.publish(['alice']);
    old.end(new RelayError('GOAWAY', 'going away', 'connection'));
    await until(() => relay.status === 'reconnecting');
    let stopped = false;
    const stopping = relay.close().then(() => {
      stopped = true;
    });
    await new Promise((resolve) => setTimeout(resolve, 20));
    try {
      expect(drained).toBe(false);
      expect(stopped).toBe(false);
    } finally {
      drain.resolve();
      await stopping;
    }
    expect(drained).toBe(true);
  });

  it('close waits for a replacement discarded for an expiry no later than the live one', async () => {
    const soon = new Date(Date.now() + 100);
    const drain = deferred();
    const connections: FakeSession[] = [];
    const relay = await superviseRelay(
      async () => {
        const session = fakeSession(soon);
        if (connections.length > 0) {
          const close = session.close.bind(session);
          session.close = async () => {
            await drain.promise;
            await close();
          };
        }
        connections.push(session);
        return session as unknown as RelaySession;
      },
      { ...options, rotateBeforeMs: 60 },
    );
    await until(() => connections.length === 2, 'replacement attempted');
    let stopped = false;
    const stopping = relay.close().then(() => {
      stopped = true;
    });
    await new Promise((resolve) => setTimeout(resolve, 20));
    try {
      expect(stopped).toBe(false);
    } finally {
      drain.resolve();
      await stopping;
    }
  });

  it('close waits for a replacement whose connection was on its way back as close ran', async () => {
    // Closed at each turn of the hand-back: the attempt settling, connectOnce returning, the rotation taking it.
    for (let turns = 0; turns < 8; turns++) {
      const old = fakeSession();
      const next = fakeSession();
      const replacement = deferred<RelaySession>();
      const drain = deferred();
      const close = next.close.bind(next);
      next.close = async () => {
        await drain.promise;
        await close();
      };
      let attempts = 0;
      const relay = await superviseRelay(
        async () => (++attempts === 1 ? (old as unknown as RelaySession) : replacement.promise),
        options,
      );
      relay.rotate();
      await until(() => attempts === 2, 'replacement attempted');
      replacement.resolve(next as unknown as RelaySession);
      for (let turn = 0; turn < turns; turn++) await Promise.resolve();
      let stopped = false;
      const stopping = relay.close().then(() => {
        stopped = true;
      });
      await new Promise((resolve) => setTimeout(resolve, 10));
      try {
        expect(stopped, `close after ${turns} turns`).toBe(false);
      } finally {
        drain.resolve();
        await stopping;
      }
    }
  });

  it('Codex pass 1 on #536: close from inside the connector closes the replacement it returns', async () => {
    const old = fakeSession();
    const next = fakeSession();
    let closes = 0;
    const close = next.close.bind(next);
    next.close = async () => {
      closes++;
      await close();
    };
    let attempts = 0;
    let stopping: Promise<void> | undefined;
    const relay = await superviseRelay(async () => {
      if (++attempts === 1) return old as unknown as RelaySession;
      stopping = relay.close();
      return next as unknown as RelaySession;
    }, options);
    relay.rotate();
    await until(() => stopping !== undefined, 'closed from the connector');
    await stopping;
    expect(closes).toBe(1);
    expect(relay.status).toBe('closed');
  });

  it('Codex pass 1 on #536: a replacement whose close throws at once still lets close settle', async () => {
    const old = fakeSession();
    const next = fakeSession();
    next.close = (() => {
      throw new Error('close failed');
    }) as never;
    const replacement = deferred<RelaySession>();
    let attempts = 0;
    const relay = await superviseRelay(
      async () => (++attempts === 1 ? (old as unknown as RelaySession) : replacement.promise),
      options,
    );
    relay.rotate();
    await until(() => attempts === 2, 'replacement attempted');
    const stopping = relay.close();
    replacement.resolve(next as unknown as RelaySession);
    await stopping;
    await expect(relay.closed).resolves.toEqual({});
    expect(relay.status).toBe('closed');
  });

  it('Codex pass 2 on #536: close waits for a discarded replacement whose close stops the relay', async () => {
    const soon = new Date(Date.now() + 100);
    const drain = deferred();
    const connections: FakeSession[] = [];
    let stopping: Promise<void> | undefined;
    const relay = await superviseRelay(
      async () => {
        const session = fakeSession(soon);
        if (connections.length > 0) {
          const close = session.close.bind(session);
          session.close = (() => {
            stopping = relay.close();
            return drain.promise.then(close);
          }) as never;
        }
        connections.push(session);
        return session as unknown as RelaySession;
      },
      { ...options, rotateBeforeMs: 60 },
    );
    await until(() => stopping !== undefined, 'replacement discarded');
    let stopped = false;
    void stopping!.then(() => {
      stopped = true;
    });
    await new Promise((resolve) => setTimeout(resolve, 20));
    try {
      expect(stopped).toBe(false);
    } finally {
      drain.resolve();
      await stopping;
    }
  });

  it('Codex pass 2 on #536: a connection that ended is closed once, also when its close stops the relay', async () => {
    const old = fakeSession();
    let closes = 0;
    const end = old.end.bind(old);
    let stopping: Promise<void> | undefined;
    old.close = (() => {
      closes++;
      stopping ??= relay.close();
      end();
    }) as never;
    const relay = await superviseRelay(async () => old as unknown as RelaySession, {
      ...options,
      reconnect: { initialDelayMs: 10_000, maxDelayMs: 10_000 },
    });
    old.end(new RelayError('GOAWAY', 'going away', 'connection'));
    await until(() => stopping !== undefined, 'closed');
    await stopping;
    expect(closes).toBe(1);
  });

  it('Codex pass 3 on #536: a close made inside a session close is the same stop', async () => {
    const old = fakeSession();
    const next = fakeSession();
    const drain = deferred();
    let inner: Promise<void> | undefined;
    const closeOld = old.close.bind(old);
    old.close = (() => {
      inner ??= relay.close();
      return drain.promise.then(closeOld);
    }) as never;
    let nextCloses = 0;
    const closeNext = next.close.bind(next);
    next.close = async () => {
      nextCloses++;
      await closeNext();
    };
    const replacement = deferred<RelaySession>();
    let attempts = 0;
    const relay = await superviseRelay(
      async () => (++attempts === 1 ? (old as unknown as RelaySession) : replacement.promise),
      options,
    );
    relay.rotate();
    await until(() => attempts === 2, 'replacement attempted');
    const outer = relay.close();
    replacement.resolve(next as unknown as RelaySession);
    let innerDone = false;
    void inner!.then(() => {
      innerDone = true;
    });
    await new Promise((resolve) => setTimeout(resolve, 20));
    try {
      expect(innerDone).toBe(false);
    } finally {
      drain.resolve();
      await Promise.all([outer, inner]);
    }
    expect(nextCloses).toBe(1);
  });

  it('publication.close waits for its groups on an already draining generation', async () => {
    const old = fakeSession();
    const next = fakeSession();
    const drain = deferred();
    let draining = false;
    let drained = false;
    let attempts = 0;
    const close = old.close.bind(old);
    old.close = async () => {
      draining = true;
      for (const publication of old.publications.values()) {
        for (const track of publication.tracks.values()) track.writer.close();
      }
      await drain.promise;
      drained = true;
      await close();
    };
    const relay = await superviseRelay(async () => (++attempts === 1 ? old : next) as unknown as RelaySession, options);
    const publication = relay.publish(['alice']);
    const writer = publication.registerTrack({ track: 'video' });
    const group = await writer.openGroup({ payload: new Uint8Array([1]) });
    await group.close();
    relay.rotate();
    await until(() => draining);
    let publicationClosed = false;
    const closing = publication.close().then(() => {
      publicationClosed = true;
    });
    await new Promise((resolve) => setTimeout(resolve, 20));
    try {
      expect(drained).toBe(false);
      expect(publicationClosed).toBe(false);
    } finally {
      drain.resolve();
      await closing;
      await relay.close();
    }
  });

  it('removes a previously discovered root when it becomes an own root', async () => {
    const session = fakeSession();
    const relay = await superviseRelay(async () => session as unknown as RelaySession, options);
    const view = relay.publishingRoots({ prefix: ['room'] });
    await until(() => session.discoveries.length === 1);
    const discovery = session.discoveries[0]!;
    discovery.push({ type: 'announced', namespace: ['room', 'alice', 'old-generation'] });
    discovery.push({ type: 'loaded' });
    await until(() => view.loaded && view.present.has('alice'));
    relay.publish(['room', 'alice']);
    discovery.push({ type: 'unannounced', namespace: ['room', 'alice', 'old-generation'] });
    await new Promise((resolve) => setTimeout(resolve, 150));
    try {
      expect(view.present.has('alice')).toBe(false);
    } finally {
      await relay.close();
    }
  });

  it('publisher close rejects instead of throwing when its closed callback fails during reconnect', async () => {
    const old = fakePublisher(['alice', 'generation']);
    const failure = new Error('status callback failed');
    const publisher = await superviseRelayPublisher(async () => old, {
      url: options.url,
      namespace: ['alice'],
      reconnect: { initialDelayMs: 10_000, maxDelayMs: 10_000 },
      onStatus(status) {
        if (status === 'closed') throw failure;
      },
    });
    old.end(new RelayError('TRANSPORT_ERROR', 'lost', 'connection'));
    await until(() => publisher.status === 'reconnecting');
    let closing: Promise<void> | undefined;
    expect(() => {
      closing = publisher.close();
    }).not.toThrow();
    await expect(closing).rejects.toBe(failure);
  });

  it('Codex pass 2: a publication closed after the relay waits for the drain stop() started', async () => {
    const session = fakeSession();
    const drain = deferred();
    let drained = false;
    const close = session.close.bind(session);
    session.close = async () => {
      await drain.promise;
      drained = true;
      await close();
    };
    const relay = await superviseRelay(async () => session as unknown as RelaySession, options);
    const publication = relay.publish(['alice']);
    const stopping = relay.close();
    let publicationClosed = false;
    const closing = publication.close().then(() => {
      publicationClosed = true;
    });
    await new Promise((resolve) => setTimeout(resolve, 20));
    try {
      expect(drained).toBe(false);
      expect(publicationClosed).toBe(false);
    } finally {
      drain.resolve();
      await closing;
      await stopping;
    }
  });

  it('Codex pass 3: wants leave a connection given up for a lost root without waiting for its drain', async () => {
    const old = fakeSession();
    const drain = deferred();
    const close = old.close.bind(old);
    old.close = async () => {
      await drain.promise;
      await close();
    };
    const connections: FakeSession[] = [];
    const relay = await superviseRelay(async () => {
      if (connections.length === 0) {
        connections.push(old);
        return old as unknown as RelaySession;
      }
      const next = fakeSession();
      connections.push(next);
      return next as unknown as RelaySession;
    }, options);
    relay.publish(['alice']);
    relay.want('bob', { namespace: ['bob'], track: 'video', retry: fast });
    await until(() => old.subscriptions.length === 1, 'subscribe');
    old.subscriptions[0]!.accept();
    [...old.publications.values()][0]!.end(new RelayError('NAMESPACE_ENDED', 'withdrawn', 'connection'));
    try {
      await until(() => connections[1]?.subscriptions.length === 1, 'want moved before the drain ends');
    } finally {
      drain.resolve();
    }
  });

  it('Codex pass 3: every close() rejects after onStatus threw reporting closed', async () => {
    const old = fakePublisher(['alice', 'generation']);
    const failure = new Error('status callback failed');
    const publisher = await superviseRelayPublisher(async () => old, {
      url: options.url,
      namespace: ['alice'],
      reconnect: { initialDelayMs: 10_000, maxDelayMs: 10_000 },
      onStatus(status) {
        if (status === 'closed') throw failure;
      },
    });
    old.end(new RelayError('TRANSPORT_ERROR', 'lost', 'connection'));
    await until(() => publisher.status === 'reconnecting');
    await expect(publisher.close()).rejects.toBe(failure);
    await expect(publisher.close()).rejects.toBe(failure);
  });

  it('Codex pass 4: a close() from onStatus reporting closed keeps the abort reason', async () => {
    const { superviseRelaySubscriber } = await import('../src/supervised-subscriber.js');
    const { fakeSubscriber } = await import('./helpers/supervision-fakes.js');
    const controller = new AbortController();
    const reason = new Error('cancelled');
    let subscriber: Awaited<ReturnType<typeof superviseRelaySubscriber>> | undefined;
    subscriber = await superviseRelaySubscriber(async () => fakeSubscriber(), {
      url: options.url,
      signal: controller.signal,
      onStatus(status) {
        if (status === 'closed') subscriber?.close();
      },
    });
    controller.abort(reason);
    expect(await subscriber.closed).toEqual({ error: reason });
  });
});
