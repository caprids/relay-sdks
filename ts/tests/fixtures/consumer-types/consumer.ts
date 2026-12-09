/**
 * A consumer program, compiled against the built `@caprid/relay` declarations with `skipLibCheck: false`, once with a
 * `lib` that lacks `esnext.disposable` and once with it (see the two tsconfigs beside this file). It is type-checked,
 * never run: `pnpm check:consumer-types`.
 */
import {
  connectRelay,
  connectRelayPublisher,
  connectRelaySubscriber,
  connectSupervisedPublisher,
  connectSupervisedRelay,
  connectSupervisedSubscriber,
  type NamespaceEvents,
  type RelayPublisher,
  type RelaySession,
  type RelaySubscriber,
  type SubscriptionEvents,
  type SupervisedPublisher,
  type SupervisedRelay,
  type SupervisedSubscriber,
} from '@caprid/relay';
import '@caprid/relay/diagnostics';
import '@caprid/relay/media';
import '@caprid/relay/node';

declare const getToken: () => Promise<string>;

// The form every consumer can write, whatever its lib.
export async function explicit(): Promise<void> {
  const relay = await connectSupervisedRelay({ getToken });
  try {
    relay.want('video', { namespace: ['room'], track: 'video' });
  } finally {
    await relay.close();
  }
}

// Scoped release on each type that offers it. The SDK's declarations bring `esnext.disposable` with them, so this
// compiles even where the consumer's own lib lacks it; running it needs a runtime with the symbols.
export async function scoped(): Promise<void> {
  await using relay = await connectSupervisedRelay({ getToken });
  await using publisher = await connectSupervisedPublisher({ getToken, namespace: ['room'] });
  using subscriber = await connectSupervisedSubscriber({ getToken });
  await using session = await connectRelay({ getToken });
  await using primitivePublisher = await connectRelayPublisher({ getToken, namespace: ['room'] });
  using primitiveSubscriber = await connectRelaySubscriber({ getToken });
  using events = primitiveSubscriber.subscribeEvents({ namespace: ['room'], track: 'chat' });
  using namespaces = session.namespaceEvents({ prefix: ['room'] });
  void [relay, publisher, subscriber, primitivePublisher, events, namespaces];
}

// The disposers are part of each interface, with `close()`'s return type.
export const asyncDisposers: [
  RelaySession[typeof Symbol.asyncDispose],
  RelayPublisher[typeof Symbol.asyncDispose],
  SupervisedPublisher[typeof Symbol.asyncDispose],
  SupervisedRelay[typeof Symbol.asyncDispose],
][] = [];
export const syncDisposers: [
  RelaySubscriber[typeof Symbol.dispose],
  SupervisedSubscriber[typeof Symbol.dispose],
  SubscriptionEvents[typeof Symbol.dispose],
  NamespaceEvents[typeof Symbol.dispose],
][] = [];
export const awaited: Promise<void> = (null as unknown as SupervisedRelay)[Symbol.asyncDispose]();
