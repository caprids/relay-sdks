/**
 * A relay's GOAWAY on a supervised connection: the connection keeps serving, and the supervisor replaces it
 * make-before-break through its rotation (spec/behavior.md, "Rotation"). Scripted connections stand in for the relay.
 */
import type { Goaway } from '@caprid/moq-core';
import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  onSessionGoaway,
  type RelayCredential,
  type RelaySessionHooks,
  reportEndpoint,
} from '../src/connect-session.js';
import type { ConnectRelaySubscriberOptions, SupervisedPublisher, TransportFraming } from '../src/index.js';
import type { ConnectRelayPublisherOptions } from '../src/publish.js';
import { superviseRelayPublisher } from '../src/supervised-publisher.js';
import { superviseRelaySubscriber } from '../src/supervised-subscriber.js';
import { GOAWAY_SPREAD_MS, goawayPacer, goawaySpreadDelay } from '../src/supervision.js';
import { sessionUri } from '../src/supervisor.js';
import {
  deferred,
  type FakePublisher,
  type FakeSubscriber,
  fakePublisher,
  fakeSubscriber,
  until,
} from './helpers/supervision-fakes.js';

const fast = { initialDelayMs: 0, maxDelayMs: 0 };
const URL_ = 'https://relay.example.com/moq';
const cleanup: (() => unknown)[] = [];
afterEach(async () => {
  for (const close of cleanup.splice(0)) await close();
  vi.restoreAllMocks();
});

/** A GOAWAY whose timeout keeps the spread before the replacement dial under a millisecond. */
const goaway = (newSessionUri = '', timeout = 10): Goaway => ({ newSessionUri, timeout });
const later = (ms: number) => new Date(Date.now() + ms);
const tick = (ms = 20) => new Promise((resolve) => setTimeout(resolve, ms));

type Hooks = RelaySessionHooks & { url?: string; getToken?: ConnectRelayPublisherOptions['getToken'] };

/** What one scripted attempt was given, and the hook its connection reports a GOAWAY through. */
interface Attempt {
  url: string | undefined;
  token: string | RelayCredential | undefined;
  goaway(message?: Goaway): void;
}

/**
 * Open a connection as the primitives do: call the token provider, report the endpoint, and take the credential's
 * expiry as the connection's.
 */
async function dial(options: Hooks, attempts: Attempt[], expiry?: (attempt: number) => Date | undefined) {
  const token = await options.getToken?.();
  const expiresAt =
    expiry?.(attempts.length) ?? (typeof token === 'object' && token !== null ? token.expiresAt : undefined);
  const hook = options[onSessionGoaway];
  attempts.push({ url: options.url, token, goaway: (message = goaway()) => hook?.(message) });
  if (options.url !== undefined) options[reportEndpoint]?.(new URL(options.url).href, 'native-quic');
  return expiresAt;
}

async function publishers(
  options: {
    getToken?: ConnectRelayPublisherOptions['getToken'];
    expiry?: (attempt: number) => Date | undefined;
    reconnect?: { initialDelayMs: number; maxDelayMs: number };
    allowGoawayHostChange?: boolean;
    url?: string;
    /** Run before each attempt connects; a throw fails it. */
    before?: (attempt: number) => Promise<void> | void;
    /** Each connection's framing, by attempt; WebTransport past the end. */
    framings?: TransportFraming[];
    /** `generations` as the supervised publisher takes it. */
    generations?: boolean;
  } = {},
) {
  const connections: FakePublisher[] = [];
  const attempts: Attempt[] = [];
  const statuses: string[] = [];
  const generations: string[] = [];
  const namespaces: string[][] = [];
  const framings: (TransportFraming | undefined)[] = [];
  // Assigned once the connect call returns: the first generation is reported before that.
  let handle: SupervisedPublisher | undefined;
  const publisher = await superviseRelayPublisher(
    async (connection) => {
      await options.before?.(attempts.length);
      const framing = options.framings?.[attempts.length];
      const expiresAt = await dial(connection, attempts, options.expiry);
      const fake = fakePublisher([...connection.namespace], expiresAt, framing);
      connections.push(fake);
      return fake;
    },
    {
      url: options.url ?? URL_,
      namespace: ['room'],
      reconnect: options.reconnect ?? fast,
      ...(options.getToken ? { getToken: options.getToken } : {}),
      ...(options.allowGoawayHostChange === undefined ? {} : { allowGoawayHostChange: options.allowGoawayHostChange }),
      ...(options.generations === undefined ? {} : { generations: options.generations }),
      onStatus: (status) => statuses.push(status),
      onGeneration: ({ generation, namespace }) => {
        generations.push(generation);
        namespaces.push(namespace);
        framings.push(handle?.framing);
      },
    },
  );
  handle = publisher;
  cleanup.push(() => publisher.close());
  return { publisher, connections, attempts, statuses, generations, namespaces, framings };
}

describe('a supervised publisher that keeps its root (generations: false) on GOAWAY', () => {
  it('announces the same namespace on the replacement while the old connection serves, then closes the old one', async () => {
    const { publisher, connections, attempts, statuses, namespaces } = await publishers({ generations: false });
    const writer = publisher.registerTrack({ track: 'video' });
    const old = connections[0]!;
    expect(old.namespace).toEqual(['room']);
    old.tracks.get('video')!.setDemand(true);
    await until(() => writer.hasDemand, 'demand on the first connection');

    attempts[0]!.goaway();
    await until(() => connections[1]?.tracks.has('video') === true, 'replacement registered the track');
    // draft-22 §7.6.1: the replacement announces the same namespace; both serve during the overlap.
    expect(connections[1]!.namespace).toEqual(['room']);
    expect(namespaces).toEqual([['room'], ['room']]);
    expect(publisher.generation?.namespace).toEqual(['room']);
    await writer.write(Uint8Array.of(1));
    expect(old.tracks.get('video')!.writes).toEqual([Uint8Array.of(1)]);
    expect(old.closeCalls).toBe(0);

    // The relay sends new subscriptions to the newest publisher: demand there moves the track, and the old one closes.
    connections[1]!.tracks.get('video')!.setDemand(true);
    await writer.write(Uint8Array.of(2));
    expect(connections[1]!.tracks.get('video')!.writes).toEqual([Uint8Array.of(2)]);
    await until(() => old.closeCalls === 1, 'old connection closed once the track moved');
    expect(statuses).toEqual(['live']);
  });
});

describe('a supervised publisher on GOAWAY', () => {
  it('rotates make-before-break: the next generation comes up while the old one serves, with no reconnecting', async () => {
    const { publisher, connections, attempts, statuses, generations } = await publishers();
    const writer = publisher.registerTrack({ track: 'video' });
    const old = connections[0]!;
    old.tracks.get('video')!.setDemand(true);
    await until(() => writer.hasDemand, 'demand on the first generation');

    attempts[0]!.goaway();
    await until(() => connections[1]?.tracks.has('video') === true, 'next generation registered the track');
    expect(generations).toHaveLength(2);
    // The old generation still has the viewers: writes stay on it until the track has demand on the new one.
    await writer.write(Uint8Array.of(1));
    expect(old.tracks.get('video')!.writes).toEqual([Uint8Array.of(1)]);
    expect(old.closeCalls).toBe(0);

    connections[1]!.tracks.get('video')!.setDemand(true);
    await writer.write(Uint8Array.of(2));
    expect(connections[1]!.tracks.get('video')!.writes).toEqual([Uint8Array.of(2)]);
    await until(() => old.closeCalls === 1, 'old generation closed once the track moved');
    expect(statuses).toEqual(['live']);
    expect(publisher.status).toBe('live');
    expect(connections).toHaveLength(2);
  });

  it('takes the replacement even when its credential expires no later than the live one', async () => {
    // The trap: an automatic rotation discards such a replacement; a draining connection must be replaced anyway.
    const expiresAt = later(3_600_000);
    const { publisher, connections, attempts, generations } = await publishers({ expiry: () => expiresAt });
    attempts[0]!.goaway();
    await until(() => connections[0]!.closeCalls === 1, 'old generation closed');
    expect(connections[1]!.closeCalls).toBe(0);
    expect(publisher.generation?.generation).toBe(generations[1]);
    expect(publisher.generation?.namespace).toEqual(connections[1]!.namespace);
  });

  it('changes framing to the replacement’s with its generation, before onGeneration runs for it', async () => {
    const { publisher, connections, attempts, statuses, framings } = await publishers({
      framings: ['native-quic', 'websocket'],
    });
    expect(publisher.framing).toBe('native-quic');
    attempts[0]!.goaway();
    await until(() => connections[0]!.closeCalls === 1, 'old generation closed');
    expect(publisher.framing).toBe('websocket');
    // The first generation is reported before the connect call returns the handle.
    expect(framings).toEqual([undefined, 'websocket']);
    expect(statuses).toEqual(['live']);
  });

  it('rotates once for a GOAWAY told twice, as a duplex connection tells it', async () => {
    const { connections, attempts } = await publishers();
    attempts[0]!.goaway();
    attempts[0]!.goaway();
    await until(() => connections[0]!.closeCalls === 1, 'rotated');
    await tick();
    expect(connections).toHaveLength(2);
  });

  it('rotates a replacement that heard GOAWAY before it was current once it is', async () => {
    const replacementUp = deferred();
    const { publisher, connections, attempts } = await publishers({
      before: async (attempt) => {
        if (attempt === 1) await replacementUp.promise;
      },
    });
    publisher.rotate();
    await tick(5);
    replacementUp.resolve();
    // The replacement's GOAWAY lands while the old connection's tracks are still moving to it.
    await until(() => attempts.length === 2, 'replacement dialed');
    attempts[1]!.goaway();
    await until(() => connections.length === 3, 'the replacement rotated in turn');
    await until(() => connections[1]!.closeCalls === 1, 'the replacement closed');
    expect(connections[2]!.closeCalls).toBe(0);
    expect(publisher.generation?.namespace).toEqual(connections[2]!.namespace);
  });

  it('rotates a replacement that heard GOAWAY during the overlap once the overlap is over', async () => {
    const { publisher, connections, attempts } = await publishers();
    const writer = publisher.registerTrack({ track: 'video' });
    connections[0]!.tracks.get('video')!.setDemand(true);
    await until(() => writer.hasDemand, 'demand on the first generation');
    publisher.rotate();
    await until(() => connections[1]?.tracks.has('video') === true, 'next generation registered the track');
    // The old generation's viewers hold the overlap open while the replacement, now current, hears GOAWAY.
    attempts[1]!.goaway();
    await tick();
    expect(connections).toHaveLength(2);
    connections[1]!.tracks.get('video')!.setDemand(true);
    await writer.write(Uint8Array.of(1));
    await until(() => connections[2]?.tracks.has('video') === true, 'the replacement rotated in turn');
    connections[2]!.tracks.get('video')!.setDemand(true);
    await writer.write(Uint8Array.of(2));
    await until(() => connections[1]!.closeCalls === 1, 'the replacement closed');
    expect(connections[2]!.tracks.get('video')!.writes).toEqual([Uint8Array.of(2)]);
    expect(publisher.generation?.namespace).toEqual(connections[2]!.namespace);
  });

  it('rotates a GOAWAY that arrives before the connection is held', async () => {
    let early = true;
    const connections: FakePublisher[] = [];
    const publisher = await superviseRelayPublisher(
      async (connection) => {
        const fake = fakePublisher([...connection.namespace]);
        connections.push(fake);
        // The relay's GOAWAY comes in the turn the connection is up, before the supervisor holds it.
        if (early) {
          early = false;
          connection[onSessionGoaway]?.(goaway());
        }
        return fake;
      },
      { url: URL_, namespace: ['room'], reconnect: fast },
    );
    cleanup.push(() => publisher.close());
    await until(() => connections[0]!.closeCalls === 1, 'rotated');
    expect(connections).toHaveLength(2);
    expect(publisher.status).toBe('live');
  });

  it('ignores a GOAWAY once closed', async () => {
    const { publisher, connections, attempts } = await publishers();
    await publisher.close();
    attempts[0]!.goaway();
    await tick();
    expect(connections).toHaveLength(1);
  });

  it('reconnects as after any ending when the old connection ends before its replacement is up', async () => {
    const blocked = deferred();
    const { connections, attempts, statuses } = await publishers({
      before: async (attempt) => {
        if (attempt === 1) await blocked.promise;
      },
    });
    attempts[0]!.goaway();
    await tick(5);
    connections[0]!.end();
    await until(() => statuses.includes('reconnecting'), 'reconnecting');
    blocked.resolve();
    await until(() => statuses.at(-1) === 'live' && connections.length >= 2, 'back');
  });
});

describe('pacing repeated GOAWAYs', () => {
  it('rotates the first two of a streak at once and waits out the backoff from the third', async () => {
    const backoff = { initialDelayMs: 60, maxDelayMs: 200 };
    const pace = goawayPacer(backoff);
    const signal = new AbortController().signal;
    const rotated: number[] = [];
    // A connection up for longer than the longest delay starts a streak; replacements up for less continue it.
    pace(performance.now() - 1_000, () => rotated.push(1), signal);
    pace(performance.now(), () => rotated.push(2), signal);
    expect(rotated).toEqual([1, 2]);
    const third = performance.now();
    let at = 0;
    pace(
      performance.now(),
      () => {
        at = performance.now();
        rotated.push(3);
      },
      signal,
    );
    expect(rotated).toEqual([1, 2]);
    await until(() => rotated.length === 3, 'third rotated after the backoff');
    expect(at - third).toBeGreaterThanOrEqual(25);
    // A GOAWAY on a connection that stayed up starts over.
    pace(performance.now() - 1_000, () => rotated.push(4), signal);
    expect(rotated).toEqual([1, 2, 3, 4]);
  });

  it('never rotates a paced GOAWAY after the supervisor stopped', async () => {
    const pace = goawayPacer({ initialDelayMs: 50, maxDelayMs: 200 });
    const stop = new AbortController();
    const rotated = vi.fn();
    for (let i = 0; i < 3; i++) pace(performance.now(), rotated, stop.signal);
    expect(rotated).toHaveBeenCalledTimes(2);
    stop.abort();
    await tick(80);
    expect(rotated).toHaveBeenCalledTimes(2);
  });

  it('does not redial a draining relay in a loop while the connection still serves', async () => {
    const { connections, attempts } = await publishers({ reconnect: { initialDelayMs: 150, maxDelayMs: 300 } });
    attempts[0]!.goaway();
    await until(() => attempts.length === 2, 'first replacement');
    attempts[1]!.goaway();
    await until(() => attempts.length === 3, 'second replacement, at once');
    const third = performance.now();
    attempts[2]!.goaway();
    await tick(40);
    // The third in the streak waits out the backoff, from 75 ms: the connection it has serves meanwhile.
    expect(attempts).toHaveLength(3);
    await until(() => attempts.length === 4, 'third replacement after the backoff');
    expect(performance.now() - third).toBeGreaterThanOrEqual(70);
    expect(connections[3]!.closeCalls).toBe(0);
  });

  it('leaves the streak alone for a GOAWAY on a connection a rotation already replaced', async () => {
    const { publisher, connections, attempts } = await publishers({
      reconnect: { initialDelayMs: 150, maxDelayMs: 300 },
    });
    const writer = publisher.registerTrack({ track: 'video' });
    connections[0]!.tracks.get('video')!.setDemand(true);
    await until(() => writer.hasDemand, 'demand on the first generation');
    publisher.rotate();
    await until(() => connections[1]?.tracks.has('video') === true, 'next generation');
    // The replaced connection, still draining its viewers, hears GOAWAY: it counts toward nothing.
    attempts[0]!.goaway();
    connections[1]!.tracks.get('video')!.setDemand(true);
    await writer.write(Uint8Array.of(1));
    await until(() => connections[0]!.closeCalls === 1, 'old generation closed');
    attempts[1]!.goaway();
    await until(() => connections[2]?.tracks.has('video') === true, 'first in the streak, at once');
    connections[2]!.tracks.get('video')!.setDemand(true);
    await writer.write(Uint8Array.of(2));
    await until(() => connections[1]!.closeCalls === 1, 'second generation closed');
    // The second in the streak still rotates at once: had the replaced connection's GOAWAY counted, it would wait.
    const second = performance.now();
    attempts[2]!.goaway();
    await until(() => attempts.length === 4, 'second in the streak');
    expect(performance.now() - second).toBeLessThan(60);
  });
});

describe('the token on a GOAWAY rotation', () => {
  it('reuses the live token while more than the overlap is left of it', async () => {
    const credential = { token: 'first', expiresAt: later(3_600_000) };
    const getToken = vi.fn(() => credential);
    const { connections, attempts } = await publishers({ getToken });
    expect(getToken).toHaveBeenCalledTimes(1);
    attempts[0]!.goaway();
    await until(() => connections[0]!.closeCalls === 1, 'rotated');
    expect(getToken).toHaveBeenCalledTimes(1);
    expect(attempts[1]!.token).toBe(credential);
    // Reused again on the next GOAWAY, and still not discarded for its expiry.
    attempts[1]!.goaway();
    await until(() => connections[1]!.closeCalls === 1, 'rotated again');
    expect(getToken).toHaveBeenCalledTimes(1);
  });

  it('reuses a token whose expiry is unknown', async () => {
    const getToken = vi.fn(() => 'opaque');
    const { connections, attempts } = await publishers({ getToken });
    attempts[0]!.goaway();
    await until(() => connections[0]!.closeCalls === 1, 'rotated');
    expect(getToken).toHaveBeenCalledTimes(1);
    expect(attempts[1]!.token).toBe('opaque');
  });

  it('calls the provider when the live token is close to its expiry', async () => {
    let issued = 0;
    const getToken = vi.fn(() => ({ token: `t${issued++}`, expiresAt: later(issued === 1 ? 5_000 : 3_600_000) }));
    const { connections, attempts } = await publishers({ getToken });
    attempts[0]!.goaway();
    await until(() => connections[0]!.closeCalls === 1, 'rotated');
    expect(getToken).toHaveBeenCalledTimes(2);
    expect(attempts[1]!.token).toMatchObject({ token: 't1' });
  });

  it('calls the provider again after the reused token failed to connect', async () => {
    const getToken = vi.fn(() => ({ token: 'tok', expiresAt: later(3_600_000) }));
    let failed = false;
    const { connections, attempts } = await publishers({
      getToken,
      before: (attempt) => {
        if (attempt === 1 && !failed) {
          failed = true;
          throw new Error('refused');
        }
      },
    });
    attempts[0]!.goaway();
    await until(() => connections[0]!.closeCalls === 1, 'rotated');
    expect(getToken).toHaveBeenCalledTimes(2);
  });

  it('rotates again with a fresh token for a rotate() made while a reused token was dialing', async () => {
    const getToken = vi.fn(() => ({ token: 'tok', expiresAt: later(3_600_000) }));
    const dialing = deferred();
    const { publisher, connections, attempts } = await publishers({
      getToken,
      before: async (attempt) => {
        if (attempt === 1) await dialing.promise;
      },
    });
    attempts[0]!.goaway();
    await until(() => getToken.mock.calls.length === 1 && attempts.length === 1, 'replacement dialing');
    await tick(5);
    // The application revokes its token while the replacement dials with it.
    publisher.rotate();
    dialing.resolve();
    await until(() => connections.length === 3, 'rotated again for the rotate()');
    expect(getToken).toHaveBeenCalledTimes(2);
    expect(attempts[1]!.token).toMatchObject({ token: 'tok' });
    await until(() => connections[1]!.closeCalls === 1, 'the reused-token connection closed');
    expect(publisher.generation?.namespace).toEqual(connections[2]!.namespace);
  });

  it('calls the provider for rotate(), which asks for a fresh token', async () => {
    const getToken = vi.fn(() => ({ token: 'tok', expiresAt: later(3_600_000) }));
    const { publisher, connections } = await publishers({ getToken });
    publisher.rotate();
    await until(() => connections[0]!.closeCalls === 1, 'rotated');
    expect(getToken).toHaveBeenCalledTimes(2);
  });
});

describe('spreading the moves', () => {
  it('waits at most a second, or a tenth of the timeout, before the replacement dial', () => {
    for (let i = 0; i < 200; i++) {
      expect(goawaySpreadDelay(0)).toBeLessThan(GOAWAY_SPREAD_MS);
      expect(goawaySpreadDelay(2_000)).toBeLessThan(200);
      expect(goawaySpreadDelay(60_000)).toBeLessThan(GOAWAY_SPREAD_MS);
      expect(goawaySpreadDelay(0)).toBeGreaterThanOrEqual(0);
    }
  });

  it('dials the replacement after the spread while the old connection serves', async () => {
    const { connections, attempts } = await publishers();
    vi.spyOn(Math, 'random').mockReturnValue(0.5);
    const at = performance.now();
    // A tenth of 1.6 s is 160 ms; half of it is 80 ms.
    attempts[0]!.goaway(goaway('', 1_600));
    await tick(40);
    expect(attempts).toHaveLength(1);
    await until(() => attempts.length === 2, 'replacement dialed');
    expect(performance.now() - at).toBeGreaterThanOrEqual(75);
    await until(() => connections[0]!.closeCalls === 1, 'rotated');
  });
});

describe('the New Session URI', () => {
  it('dials a URI on the same host and ignores one on another host', async () => {
    const same = await publishers();
    same.attempts[0]!.goaway(goaway('https://relay.example.com/moq2'));
    await until(() => same.connections[0]!.closeCalls === 1, 'rotated');
    expect(same.attempts[1]!.url).toBe('https://relay.example.com/moq2');

    const other = await publishers();
    other.attempts[0]!.goaway(goaway('https://elsewhere.example.net/moq'));
    await until(() => other.connections[0]!.closeCalls === 1, 'rotated');
    expect(other.attempts[1]!.url).toBe(URL_);
  });

  it('dials the configured endpoint after the New Session URI failed', async () => {
    let failed = false;
    const { connections, attempts } = await publishers({
      before: (attempt) => {
        if (attempt === 1 && !failed) {
          failed = true;
          throw new Error('the URI does not answer');
        }
      },
    });
    // The failed attempt throws before it is recorded: the next recorded attempt is the retry.
    attempts[0]!.goaway(goaway('https://relay.example.com/gone'));
    await until(() => connections[0]!.closeCalls === 1, 'rotated');
    expect(attempts[1]!.url).toBe(URL_);
  });

  it('dials a URI on another host with allowGoawayHostChange', async () => {
    const { connections, attempts } = await publishers({ allowGoawayHostChange: true });
    attempts[0]!.goaway(goaway('https://elsewhere.example.net/moq'));
    await until(() => connections[0]!.closeCalls === 1, 'rotated');
    expect(attempts[1]!.url).toBe('https://elsewhere.example.net/moq');
    // Only the replacement dials it: a reconnect after its end goes back to the configured endpoint.
    connections[1]!.end();
    await until(() => attempts.length === 3, 'reconnected');
    expect(attempts[2]!.url).toBe(URL_);
  });

  it('calls the provider for a URI on another host instead of reusing the live token', async () => {
    const getToken = vi.fn(() => ({ token: 'tok', expiresAt: later(3_600_000) }));
    const { connections, attempts } = await publishers({ getToken, allowGoawayHostChange: true });
    attempts[0]!.goaway(goaway('https://elsewhere.example.net/moq'));
    await until(() => connections[0]!.closeCalls === 1, 'rotated');
    expect(attempts[1]!.url).toBe('https://elsewhere.example.net/moq');
    expect(getToken).toHaveBeenCalledTimes(2);
  });

  it('calls the provider when an empty URI sends a connection on another host back to the endpoint', async () => {
    const getToken = vi.fn(() => ({ token: `tok-${getToken.mock.calls.length}`, expiresAt: later(3_600_000) }));
    const { connections, attempts } = await publishers({ getToken, allowGoawayHostChange: true });
    attempts[0]!.goaway(goaway('https://elsewhere.example.net/moq'));
    await until(() => connections[0]!.closeCalls === 1, 'moved to the other host');
    // The other host drains in turn: its empty URI dials the configured endpoint, which its token was not issued for.
    attempts[1]!.goaway();
    await until(() => connections[1]!.closeCalls === 1, 'moved back');
    expect(attempts[2]!.url).toBe(URL_);
    expect(getToken).toHaveBeenCalledTimes(3);
    expect(attempts[2]!.token).not.toEqual(attempts[1]!.token);
  });

  it('reuses the live token for a URI on the same host', async () => {
    const getToken = vi.fn(() => ({ token: 'tok', expiresAt: later(3_600_000) }));
    const { connections, attempts } = await publishers({ getToken, allowGoawayHostChange: true });
    attempts[0]!.goaway(goaway('https://relay.example.com/moq2'));
    await until(() => connections[0]!.closeCalls === 1, 'rotated');
    expect(attempts[1]!.url).toBe('https://relay.example.com/moq2');
    expect(getToken).toHaveBeenCalledTimes(1);
  });

  it('checks allowGoawayHostChange at once', async () => {
    await expect(
      superviseRelayPublisher(async () => fakePublisher(['room', 'x']), {
        url: URL_,
        namespace: ['room'],
        allowGoawayHostChange: 'yes' as never,
      }),
    ).rejects.toThrow(TypeError);
  });

  it('picks the URI to dial', () => {
    const from = 'https://relay.example.com:4443/moq';
    expect(sessionUri('', from, false)).toBeUndefined();
    expect(sessionUri('https://relay.example.com:4443/other', from, false)).toBe(
      'https://relay.example.com:4443/other',
    );
    expect(sessionUri('https://RELAY.example.com:4443/other', from, false)).toBe(
      'https://relay.example.com:4443/other',
    );
    // Another port is another host.
    expect(sessionUri('https://relay.example.com/other', from, false)).toBeUndefined();
    expect(sessionUri('https://relay.example.com/other', from, true)).toBe('https://relay.example.com/other');
    // Not a relay endpoint: ignored, whatever the option.
    for (const bad of [
      'not a url',
      'http://relay.example.com:4443/x',
      'https://relay.example.com:4443/x#f',
      '/relative',
    ]) {
      expect(sessionUri(bad, from, true)).toBeUndefined();
    }
    // The endpoint's own jwt goes with it to the same host and path, unless the URI carries one.
    expect(sessionUri('https://relay.example.com/a?x=1', 'https://relay.example.com/a?jwt=abc', false)).toBe(
      'https://relay.example.com/a?x=1&jwt=abc',
    );
    // Never to another path, which the token may not grant, nor to another host.
    expect(sessionUri('https://relay.example.com/b', 'https://relay.example.com/a?jwt=abc', false)).toBe(
      'https://relay.example.com/b',
    );
    expect(sessionUri('https://elsewhere.example.net/a', 'https://relay.example.com/a?jwt=abc', true)).toBe(
      'https://elsewhere.example.net/a',
    );
    expect(sessionUri('https://relay.example.com/b?jwt=new', 'https://relay.example.com/a?jwt=abc', false)).toBe(
      'https://relay.example.com/b?jwt=new',
    );
  });
});

describe('a supervised subscriber on GOAWAY', () => {
  it('moves its wants to a new connection make-before-break, with no reconnecting', async () => {
    const connections: FakeSubscriber[] = [];
    const attempts: Attempt[] = [];
    const statuses: string[] = [];
    const subscriber = await superviseRelaySubscriber(
      async (connection: ConnectRelaySubscriberOptions & RelaySessionHooks) => {
        const expiresAt = await dial(connection, attempts);
        const fake = fakeSubscriber(expiresAt);
        connections.push(fake);
        return fake;
      },
      { url: URL_, reconnect: fast, onStatus: (status) => statuses.push(status) },
    );
    cleanup.push(() => subscriber.close());
    const seen: string[] = [];
    subscriber.want(
      'video',
      { namespace: ['room'], track: 'video', retry: fast },
      {
        onObject: (object) => seen.push(`object ${object.groupId}`),
        onRestarted: ({ reason }) => seen.push(`restarted ${reason}`),
      },
    );
    await until(() => connections[0]!.subscriptions.length === 1, 'subscribe');
    const old = connections[0]!.subscriptions[0]!;
    old.accept();
    old.object(1);

    attempts[0]!.goaway();
    await until(() => connections[1]?.subscriptions.length === 1, 'resubscribed on the new connection');
    const replacement = connections[1]!.subscriptions[0]!;
    replacement.accept();
    old.object(2);
    replacement.object(2);
    replacement.object(3);
    expect(old.cancelled).toBe(true);
    expect(seen).toEqual(['object 1', 'object 2', 'object 3']);
    expect(statuses).toEqual(['live']);
  });
});
