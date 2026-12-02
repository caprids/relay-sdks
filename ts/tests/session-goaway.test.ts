/**
 * The supervisors' internal GOAWAY hook on a connection (connect-session.ts, `onSessionGoaway`): a GOAWAY on a
 * connection that is up goes to the hook and the connection keeps serving. Without the hook, and during setup, a
 * GOAWAY still ends the connection, as the primitives document.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { encodeGoaway, encodeSetup, SETUP_OPTION } from '../packages/moq-core/src/protocol/control-messages.js';
import type { MoqtSessionCallbacks, MoqtTransport } from '../packages/moq-core/src/protocol/session.js';
import { solicitNamespace } from '../packages/moq-core/src/tests/helpers/raw-peer.js';
import { createTransportPair } from '../packages/moq-core/src/tests/helpers/transport-pair.js';
import { onSessionGoaway, openRelaySession, type RelaySessionHooks } from '../src/connect-session.js';
import {
  type ConnectRelayPublisherOptions,
  type ConnectRelaySessionOptions,
  type ConnectRelaySubscriberOptions,
  connectRelay,
  connectRelayPublisher,
  connectRelaySubscriber,
  RelayError,
} from '../src/index.js';
import { createFakeTransport } from './helpers/relay.js';

const url = 'https://relay.example.com/moq';
const cleanup: (() => unknown)[] = [];
afterEach(async () => {
  for (const close of cleanup.splice(0)) await close();
});

const settled = async (promise: Promise<unknown>) => {
  let done = false;
  void promise.then(
    () => {
      done = true;
    },
    () => {
      done = true;
    },
  );
  await new Promise((resolve) => setTimeout(resolve, 20));
  return done;
};

/** A relay end on a transport pair: its control stream, written by the test. */
async function relayControl(server: MoqtTransport, options = [{ type: SETUP_OPTION.SOLICIT, value: 1 }]) {
  const control = (await server.createUnidirectionalStream()).getWriter();
  await control.write(encodeSetup(options));
  return control;
}

describe('a GOAWAY with the supervisor hook', () => {
  it('keeps a subscriber connection serving and hands the hook the URI and timeout', async () => {
    const fake = createFakeTransport();
    const control = fake.openControlledDataStream();
    const hook = vi.fn();
    const options: ConnectRelaySubscriberOptions & RelaySessionHooks = {
      url,
      createTransport: () => ({ transport: fake.transport, ready: Promise.resolve() }),
      [onSessionGoaway]: hook,
    };
    const connecting = connectRelaySubscriber(options);
    await control.write(encodeSetup([]));
    const connection = await connecting;
    cleanup.push(() => connection.close());

    await control.write(encodeGoaway(5_000, 'https://relay.example.com/next'));
    await vi.waitFor(() => expect(hook).toHaveBeenCalledTimes(1));
    expect(hook.mock.calls[0]?.[0]).toMatchObject({ newSessionUri: 'https://relay.example.com/next', timeout: 5_000 });
    expect(await settled(connection.closed)).toBe(false);
    // Still serving: a subscription can be made on it.
    const subscription = connection.subscribe({ namespace: ['live'], track: 'video' }, {});
    await (await fake.nextRequestStream()).firstMessage;
    subscription.cancel();
  });

  it('keeps a duplex connection serving', async () => {
    const pair = createTransportPair();
    const controlling = relayControl(pair.server);
    const hook = vi.fn();
    const options: ConnectRelaySessionOptions & RelaySessionHooks = {
      url,
      createTransport: () => ({ transport: pair.client, ready: Promise.resolve() }),
      [onSessionGoaway]: hook,
    };
    const session = await connectRelay(options);
    cleanup.push(() => session.close());
    const control = await controlling;

    await control.write(encodeGoaway(10_000));
    await vi.waitFor(() => expect(hook).toHaveBeenCalled());
    expect(hook.mock.calls[0]?.[0]).toMatchObject({ newSessionUri: '', timeout: 10_000 });
    expect(await settled(session.closed)).toBe(false);
    expect(() => session.publish(['room', 'alice'])).not.toThrow();
  });

  it('keeps a publisher connection serving', async () => {
    const pair = createTransportPair();
    const controlling = relayControl(pair.server, []);
    const hook = vi.fn();
    const options: ConnectRelayPublisherOptions & RelaySessionHooks = {
      url,
      namespace: ['room', 'alice'],
      createTransport: () => ({ transport: pair.client, ready: Promise.resolve() }),
      [onSessionGoaway]: hook,
    };
    const publisher = await connectRelayPublisher(options);
    cleanup.push(() => publisher.close());
    const control = await controlling;

    await control.write(encodeGoaway(0));
    await vi.waitFor(() => expect(hook).toHaveBeenCalledTimes(1));
    expect(await settled(publisher.closed)).toBe(false);
    expect(() => publisher.registerTrack({ track: 'video' })).not.toThrow();
  });

  it('still ends a publisher connection whose namespace the relay stops soliciting after the GOAWAY', async () => {
    const pair = createTransportPair();
    const controlling = relayControl(pair.server, []);
    const hook = vi.fn();
    const options: ConnectRelayPublisherOptions & RelaySessionHooks = {
      url,
      namespace: ['room', 'alice'],
      createTransport: () => ({ transport: pair.client, ready: Promise.resolve() }),
      [onSessionGoaway]: hook,
    };
    const publisher = await connectRelayPublisher(options);
    cleanup.push(() => publisher.close());
    publisher.registerTrack({ track: 'video' });
    await controlling;
    const solicitation = await solicitNamespace(pair.server, [], 1);
    await publisher.announced;

    await solicitation.send(encodeGoaway(10_000));
    await vi.waitFor(() => expect(hook).toHaveBeenCalled());
    // Serving on after the GOAWAY, the namespace is lost when its solicitation ends: the supervisor must hear it.
    void solicitation.reset();
    const { error } = await publisher.closed;
    expect(error).toMatchObject({ code: 'NAMESPACE_ENDED' });
  });

  it('still ends a duplex publication whose namespace the relay stops soliciting after the GOAWAY', async () => {
    const pair = createTransportPair();
    const controlling = relayControl(pair.server);
    const hook = vi.fn();
    const options: ConnectRelaySessionOptions & RelaySessionHooks = {
      url,
      createTransport: () => ({ transport: pair.client, ready: Promise.resolve() }),
      [onSessionGoaway]: hook,
    };
    const session = await connectRelay(options);
    cleanup.push(() => session.close());
    const control = await controlling;
    const publication = session.publish(['room', 'alice']);
    publication.registerTrack({ track: 'video' });
    const solicitation = await solicitNamespace(pair.server, [], 1);
    await publication.announced;

    await control.write(encodeGoaway(10_000));
    await vi.waitFor(() => expect(hook).toHaveBeenCalled());
    void solicitation.reset();
    const { error } = await publication.closed;
    expect(error).toMatchObject({ code: 'NAMESPACE_ENDED' });
    expect(await settled(session.closed)).toBe(false);
  });

  it('still fails the attempt on a GOAWAY during setup', async () => {
    const fake = createFakeTransport();
    const hook = vi.fn();
    let callbacks: Pick<MoqtSessionCallbacks, 'onGoaway'> | undefined;
    // A session whose SETUP never completes: the GOAWAY comes while the connection is still being set up.
    const opening = openRelaySession(
      {
        url,
        createTransport: () => ({ transport: fake.transport, ready: Promise.resolve() }),
        [onSessionGoaway]: hook,
      },
      (_transport, given) => {
        callbacks = given;
        return { ready: new Promise<void>(() => {}), destroy: () => {} };
      },
    );
    await vi.waitFor(() => expect(callbacks).toBeDefined());
    callbacks?.onGoaway?.({ newSessionUri: '', timeout: 0 });
    await expect(opening).rejects.toMatchObject({ code: 'GOAWAY', phase: 'connecting' });
    expect(hook).not.toHaveBeenCalled();
  });
});

describe('a GOAWAY read with the SETUP', () => {
  it('goes to the hook, and the attempt succeeds', async () => {
    const fake = createFakeTransport();
    const hook = vi.fn();
    let callbacks: Pick<MoqtSessionCallbacks, 'onReady' | 'onGoaway'> | undefined;
    let ready!: () => void;
    // The relay's SETUP and a GOAWAY right behind it: the session reports both before `ready` settles.
    const opening = openRelaySession(
      {
        url,
        createTransport: () => ({ transport: fake.transport, ready: Promise.resolve() }),
        [onSessionGoaway]: hook,
      },
      (_transport, given) => {
        callbacks = given;
        return {
          ready: new Promise<void>((resolve) => {
            ready = resolve;
          }),
          destroy: () => {},
        };
      },
    );
    await vi.waitFor(() => expect(callbacks).toBeDefined());
    callbacks?.onReady?.([]);
    callbacks?.onGoaway?.({ newSessionUri: '', timeout: 10_000 });
    ready();
    const lifetime = await opening;
    cleanup.push(() => lifetime.close());
    expect(hook).toHaveBeenCalledWith({ newSessionUri: '', timeout: 10_000 });
    expect(await settled(lifetime.closed)).toBe(false);
  });
});

describe('a GOAWAY without the hook', () => {
  it('still ends a publisher connection with GOAWAY', async () => {
    const pair = createTransportPair();
    const controlling = relayControl(pair.server, []);
    const publisher = await connectRelayPublisher({
      url,
      namespace: ['room', 'alice'],
      createTransport: () => ({ transport: pair.client, ready: Promise.resolve() }),
    });
    cleanup.push(() => publisher.close());
    await (await controlling).write(encodeGoaway(0));
    const { error } = await publisher.closed;
    expect(error).toBeInstanceOf(RelayError);
    expect(error).toMatchObject({ code: 'GOAWAY', phase: 'connection' });
  });
});
