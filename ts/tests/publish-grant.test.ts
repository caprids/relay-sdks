import { createMoqtSession, type MoqtSession } from '@caprid/moq-core';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { solicitNamespace } from '../packages/moq-core/src/tests/helpers/raw-peer.js';
import { createTransportPair } from '../packages/moq-core/src/tests/helpers/transport-pair.js';
import {
  connectRelay,
  connectRelayPublisher,
  connectSupervisedPublisher,
  RelayError,
  type RelayTransportFactory,
} from '../src/index.js';

// A publisher whose token grants no publishing fails `announced` and demand waits at once (#489).

const url = 'https://relay.example.com/room';
const namespace = ['live', 'example'];
const cleanup: (() => unknown)[] = [];

afterEach(async () => {
  for (const dispose of cleanup.splice(0).reverse()) await dispose();
});

const base64url = (text: string) => Buffer.from(text, 'utf8').toString('base64url');
const jwt = (claims: Record<string, unknown>) =>
  `${base64url('{"alg":"HS256","typ":"JWT"}')}.${base64url(JSON.stringify(claims))}.sig`;

/** A transport factory that pairs each dial with a relay-side session, which answers SETUP. */
function relay() {
  const servers: ReturnType<typeof createTransportPair>['server'][] = [];
  const sessions: MoqtSession[] = [];
  const createTransport: RelayTransportFactory = () => {
    const pair = createTransportPair();
    servers.push(pair.server);
    const session = createMoqtSession(pair.server, { perspective: 'server' });
    sessions.push(session);
    cleanup.push(() => session.destroy());
    return { transport: pair.client, ready: Promise.resolve() };
  };
  return { servers, sessions, createTransport };
}

/** Whether `promise` settles within `waitMs`. */
async function settlesNow(promise: Promise<unknown>, waitMs = 20): Promise<boolean> {
  let settled = false;
  void promise.then(
    () => {
      settled = true;
    },
    () => {
      settled = true;
    },
  );
  await new Promise((resolve) => setTimeout(resolve, waitMs));
  return settled;
}

async function publisher(token: string | undefined, writeTimeoutMs = 100) {
  const { servers, sessions, createTransport } = relay();
  const connected = await connectRelayPublisher({
    url,
    namespace,
    createTransport,
    ...(token === undefined ? {} : { getToken: () => token }),
  });
  cleanup.push(() => connected.close());
  const track = connected.registerTrack({ track: 'events', writeTimeoutMs });
  return { publisher: connected, track, server: servers[0]!, subscriber: sessions[0]! };
}

const GET_ONLY = jwt({ root: 'room', get: [''], exp: 4_102_444_800 });

describe('a token that grants no publishing', () => {
  it('rejects announced at once and fails a write waiting for demand at once, leaving the connection open', async () => {
    // A write deadline far beyond the test's: a failure can only come from the token check.
    const { publisher: connected, track } = await publisher(GET_ONLY, 60_000);
    const startedAt = performance.now();

    await expect(connected.announced).rejects.toMatchObject({
      code: 'NAMESPACE_NOT_SOLICITED',
      phase: 'connection',
      message: expect.stringContaining('grants no publishing'),
    });
    await expect(track.write(new Uint8Array([1]))).rejects.toMatchObject({
      code: 'NAMESPACE_NOT_SOLICITED',
      phase: 'waiting-for-demand',
    });
    await expect(track.openGroup()).rejects.toMatchObject({
      code: 'NAMESPACE_NOT_SOLICITED',
      phase: 'waiting-for-demand',
    });
    expect(performance.now() - startedAt).toBeLessThan(1_000);

    // The connection and the track stay open, as for any namespace no solicitation covers.
    expect(track.closed).toBe(false);
    expect(await settlesNow(connected.closed)).toBe(false);
    connected.registerTrack({ track: 'another' });
  });

  it('reads the token from the URL when there is no provider', async () => {
    const { createTransport } = relay();
    const connected = await connectRelayPublisher({
      url: `${url}?jwt=${GET_ONLY}`,
      namespace,
      createTransport,
    });
    cleanup.push(() => connected.close());
    await expect(connected.announced).rejects.toMatchObject({ code: 'NAMESPACE_NOT_SOLICITED' });
  });

  it('does not surface the rejected announced as an unhandled rejection when nobody awaits it', async () => {
    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown) => unhandled.push(reason);
    process.on('unhandledRejection', onUnhandled);
    try {
      await publisher(GET_ONLY);
      await new Promise((resolve) => setTimeout(resolve, 20));
    } finally {
      process.off('unhandledRejection', onUnhandled);
    }
    expect(unhandled).toEqual([]);
  });

  it('serves a write that demand already reached', async () => {
    // Nothing stops a relay from subscribing anyway: the check only refuses to wait for demand that cannot come.
    const { publisher: connected, track, server, subscriber } = await publisher(GET_ONLY);
    await expect(connected.announced).rejects.toBeInstanceOf(RelayError);
    const solicitation = await solicitNamespace(server, ['live'], 101);
    await vi.waitFor(() =>
      expect(solicitation.received.map((message) => message.kind)).toEqual(['request-ok', 'namespace']),
    );
    const objects: unknown[] = [];
    subscriber.subscribe({ trackNamespace: namespace, trackName: 'events' }, { onObject: (o) => objects.push(o) });
    await vi.waitFor(() => expect(track.hasDemand).toBe(true));
    await track.write(new Uint8Array([1]));
    await vi.waitFor(() => expect(objects).toHaveLength(1));
  });

  it('rejects a connectRelay publication at once and leaves its subscribing side alone', async () => {
    const { createTransport } = relay();
    const session = await connectRelay({ url, createTransport, getToken: () => GET_ONLY });
    cleanup.push(() => session.close());
    const publication = session.publish(namespace);
    const track = publication.registerTrack({ track: 'events', writeTimeoutMs: 60_000 });
    await expect(publication.announced).rejects.toMatchObject({ code: 'NAMESPACE_NOT_SOLICITED' });
    await expect(track.write(new Uint8Array([1]))).rejects.toMatchObject({ code: 'NAMESPACE_NOT_SOLICITED' });
    expect(await settlesNow(publication.closed)).toBe(false);
  });
});

describe('tokens the check skips', () => {
  it.each([
    ['put as an array', jwt({ root: 'room', put: ['live'], get: [''] })],
    ['put as a string', jwt({ root: 'room', put: 'live', get: '' })],
    ['put as the empty prefix, which is everything under the root', jwt({ put: '', get: [''] })],
    ['put naming some other namespace', jwt({ put: ['elsewhere'], get: [''] })],
    ['neither claim', jwt({ root: 'room', exp: 4_102_444_800 })],
    ['put only', jwt({ put: [''] })],
    ['an empty get', jwt({ get: [] })],
    ['a get of the wrong type', jwt({ get: 7 })],
    ['a put of the wrong type', jwt({ put: 7, get: [''] })],
    ['a put of null', jwt({ put: null, get: [''] })],
    ['a put array holding a non-string', jwt({ put: [7], get: [''] })],
    ["moq-auth's pattern claims", jwt({ subscribe: ['**'], get: [''] })],
    ['a token that is not a JWT', 'opaque-token'],
    ['no token', ''],
    ['no provider', undefined],
  ])('leaves %s waiting for demand as before', async (_name, token) => {
    const { publisher: connected, track } = await publisher(token);
    await expect(track.write(new Uint8Array([1]))).rejects.toMatchObject({
      code: 'WRITE_TIMEOUT',
      phase: 'waiting-for-demand',
    });
    expect(await settlesNow(connected.announced)).toBe(false);
  });

  it('treats an empty put array as no publishing grant', async () => {
    const { publisher: connected } = await publisher(jwt({ put: [], get: ['viewers'] }));
    await expect(connected.announced).rejects.toMatchObject({ code: 'NAMESPACE_NOT_SOLICITED' });
  });

  it('settles announced for a token with put once a solicitation covers the namespace', async () => {
    const { publisher: connected, server } = await publisher(jwt({ put: ['live'], get: [''] }));
    await solicitNamespace(server, ['live']);
    await connected.announced;
  });
});

describe('a supervised publisher', () => {
  it("checks each generation's own token and does not reconnect for one that cannot publish", async () => {
    const tokens = [GET_ONLY, jwt({ put: [''], get: [''] })];
    const issued: string[] = [];
    const { servers, createTransport } = relay();
    const statuses: string[] = [];
    const supervised = await connectSupervisedPublisher({
      url,
      namespace: ['live'],
      createTransport,
      getToken: () => {
        const token = tokens.shift() ?? GET_ONLY;
        issued.push(token);
        return token;
      },
      reconnect: { initialDelayMs: 0, maxDelayMs: 0 },
      onStatus: (status) => statuses.push(status),
    });
    cleanup.push(() => supervised.close());
    const writer = supervised.registerTrack({ track: 'events', writeTimeoutMs: 60_000 });

    await expect(writer.write(new Uint8Array([1]))).rejects.toMatchObject({ code: 'NAMESPACE_NOT_SOLICITED' });
    // The generation stays up: no reconnect loop on a token that cannot publish.
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(servers).toHaveLength(1);
    expect(supervised.status).toBe('live');

    // A rotation asks for a new token, and the generation it brings up is checked with that one.
    const first = supervised.generation?.generation;
    supervised.rotate();
    await vi.waitFor(() => expect(servers).toHaveLength(2));
    await vi.waitFor(() => expect(supervised.generation?.generation).not.toBe(first));
    // Longer than the closure grace a failed write on a generation waits through: the new one waits for demand.
    const write = writer.write(new Uint8Array([2]));
    expect(await settlesNow(write, 400)).toBe(false);
    expect(issued).toHaveLength(2);
    await supervised.close();
    await write.catch(() => {});
  });
});
