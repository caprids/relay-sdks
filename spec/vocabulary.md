# SDK vocabulary

Every Relay SDK spells the same concepts with the same words, in that language's casing. This
document is the record of those words: what each public name means, what it must not be read to
mean, and why it was chosen over the alternatives. `behavior.md` says what must be true; the
language READMEs show the API; this file fixes the nouns and verbs both use.

Rename a concept here first, then in every SDK in the same change. A name that exists in one SDK
without a row here is a bug.

## The names

| Concept | TypeScript (`@caprid/relay`) | Python (`caprid_relay`) |
| --- | --- | --- |
| Open a connection that can only subscribe | `connectRelaySubscriber(options)` returns `RelaySubscriber` | `connect_relay_subscriber(url, ...)` returns `RelaySubscriber` |
| Open a connection that can only publish one namespace | `connectRelayPublisher(options)` returns `RelayPublisher` | `connect_relay_publisher(url, namespace=...)` returns `RelayPublisher` |
| Open one connection that publishes and subscribes | `connectRelay(options)` (`ConnectRelaySessionOptions`) returns `RelaySession`, a `RelaySubscriber` with `publish()` | `connect_relay(url, ...)` returns `RelaySession`, with every `RelaySubscriber` method, `publish()`, and an awaitable `close()` |
| A namespace, root or prefix an application passes in: its fields in order | `readonly string[]` (a `string` is not assignable) | `Namespace`, `tuple[str, ...] \| list[str]`; not `Sequence[str]`, which a `str` satisfies |
| Announce a namespace on that connection and serve its tracks | `session.publish(namespace)` returns `RelayPublication` (`namespace`, `registerTrack()`, `announced`, `closed`, `close()`) | `session.publish(namespace)` returns `RelayPublication` (`namespace`, `register_track()`, `announced`, `closed`, `close()`) |
| Ask the relay for a track's objects | `subscriber.subscribe(options, handlers)` returns `RelaySubscription` | `subscriber.subscribe(namespace, track, handlers, parameters=...)` returns `RelaySubscription` |
| Await the relay's answer to a subscription | `subscription.subscribed` resolves `SubscribeOk` | `await subscription.subscribed` returns `SubscribeOk` |
| Learn that a subscription ended, and how | `subscription.ended` resolves `SubscriptionEnd` | `await subscription.ended` returns `SubscriptionEnd` |
| The type of `subscribed`, `ended`, `announced` and a connection's `closed` | `Promise<T>` | `RelayAwaitable[T]`: awaitable by any number of isolated waiters, with `done()`, `result()`, `exception()` and `add_done_callback()`; not a cancellable `Future` |
| Events on one subscription | `RelaySubscriptionHandlers` | `RelaySubscriptionHandlers` |
| The relay accepted the subscription | `onSubscribed(info)` | `on_subscribed(info)` |
| The relay rejected it, or the request itself failed before acceptance | `onError(error)` | `on_error(error)` |
| An object arrived | `onObject(object)` | `on_object(object)` |
| A subgroup stream ended cleanly or was reset | `onSubgroupEnd(info)`, `onSubgroupReset(info)` | `on_subgroup_end(info)`, `on_subgroup_reset(info)` |
| The publisher said it is finished with the track | `onPublisherDone(info)` | `on_publisher_done(info)` |
| Protocol notifications on the request stream | `onUpdateOk()`, `onStateNotify(parameters)`, `onGoaway(goaway)` | `on_update_ok()`, `on_state_notify(parameters)`, `on_goaway(goaway)` |
| Ask again for whole groups a subscription missed, while it keeps delivering, one FETCH per group | `subscription.fill(range, options)` with `FillRange` (`startGroup`, `endGroup`) and `FillOptions` (`via`, `priority`, `fillTimeoutMs`, `maxInFlight`) returns `RelayFill` | not yet (TypeScript only) |
| How a fill asks: standalone FETCHes, the only way | `FillVia`: `'fetch'` | not yet (TypeScript only) |
| A fill in progress, and how it ended | `RelayFill` (`via`, `range`, `ended` resolving `FillEnd`, `cancel()`); `FillEnd` (`kind` `complete` \| `failed` \| `cancelled`, `cause` `groups` \| `subscription-ended` on `failed`, `end` or `error`, `objects`, `failedGroups`) | not yet (TypeScript only) |
| A group of a fill that failed | `FillGroupFailure` (`group`, `cause` `request-error` \| `reset` \| `not-sent`, `error`), listed in `FillEnd.failedGroups` | not yet (TypeScript only) |
| An object a fill delivered | `onFillObject(object)`; the `fillObject` event | not yet (TypeScript only) |
| A track name with the codec its payloads use, shared by writer and reader | `defineTrack(name, codec)` returns `TypedTrack<T>` (`name`, `codec`, `read(object)`); `PayloadCodec<T>` (`encode`, `decode`); `jsonCodec(parse?)` | `define_track(name, codec)` returns `TypedTrack[T]` (`name`, `codec`, `read(obj)`); `PayloadCodec[T]` (`encode`, `decode`); `json_codec(parse=None)` |
| Write one value of a typed track | `registerTrack({ track: Chat })` returns `TypedTrackWriter<T>`; `writer.writeValue(value)`; groups are `TypedGroupWriter<T>` | `register_track(Chat)` returns `TypedTrackWriter[T]`; `await writer.write_value(value)`; groups are `TypedGroupWriter[T]` |
| Receive a typed track's values | `subscribe({ namespace, track: Chat }, TypedSubscriptionHandlers)` (`onValue(value, object)`, `onDecodeError(error, object)`); `TypedSwitchableHandlers`, `TypedWantHandlers` | `subscribe(namespace, Chat, TypedSubscriptionHandlers(...))` (`on_value(value, obj)`, `on_decode_error(error, obj)`); `TypedSwitchableHandlers`, `TypedWantHandlers` |
| Subscribe through a handle that can move to another track make-before-break | `subscriber.subscribeSwitchable(options, SwitchableHandlers)` returns `SwitchableSubscription` | `subscriber.subscribe_switchable(namespace, track, SwitchableHandlers, parameters=...)` returns `SwitchableSubscription` |
| Move it, and learn of the cutover | `switchable.switchTo(track, SwitchOptions)` (`parameters`, `until`, `drainMs`, `signal`) resolves `SwitchedInfo` (`from`, `to`, `subscribed`); `onSwitched(info)`; `switchable.track`, `switchable.pending` | `switchable.switch_to(track, parameters=..., until=..., drain=..., cancellation=...)` returns `RelayAwaitable[SwitchedInfo]` (`from_track`, `to_track`, `subscribed`); `on_switched(info)`; `switchable.track`, `switchable.pending` |
| Learn which namespaces under a prefix are announced | `subscriber.namespaceEvents({ prefix })` (`NamespaceEventOptions`) returns `NamespaceEvents`, yielding `NamespaceEvent` | `subscriber.namespace_events(prefix)` returns `NamespaceEvents`, yielding `NamespaceEvent` |
| A namespace was announced, or its announce withdrawn | `{ type: 'announced' \| 'unannounced', namespace }` | `NamespaceEvent(type='announced' \| 'unannounced', namespace=...)` |
| The relay's initial snapshot of a namespace request is complete | `{ type: 'loaded' }`; `SNAPSHOT_QUIET_MS`, `SNAPSHOT_LIMIT_MS` | `NamespaceEvent(type='loaded')` (`namespace=None`); `SNAPSHOT_QUIET`, `SNAPSHOT_LIMIT` (seconds) |
| Register a track this publisher will serve | `publisher.registerTrack(options)` (`RegisterTrackOptions`, each track property a `PublishProperty`) returns `RelayTrackWriter` | `publisher.register_track(track, ...)` returns `RelayTrackWriter` |
| Register a track whose objects the application holds and reads back on request (video on demand) | `publisher.registerStoredTrack(options)` (`RegisterStoredTrackOptions`: `track`, `trackProperties`, `largestObject`, `endOfTrack`, `readObjects`) returns `RelayStoredTrack` (`track`, `closed`, `close()`) | not yet (TypeScript only, #395) |
| Read one group's stored objects for a request | `readObjects(StoredObjectRequest)` (`group`, `startObject`, `endObject`, `signal`) resolves `StoredObject[]` (`objectId`, `payload`, `properties`), or `undefined` for a group of unknown status | not yet (TypeScript only, #395) |
| Answer requests beneath a namespace on demand, without registering each track (a mapper over a store of recordings) | `publisher.serveNamespace(options)` (`ServeNamespaceOptions`: `prefix`, `resolve`, `maxTracks`, `idleTimeoutMs`) returns `RelayServedNamespace` (`prefix`, `closed`, `close()`) | not yet (TypeScript only, #406) |
| Find the stored track a request names | `resolve(StoredTrackRequest)` (`path`, `track`, `kind`, `signal`) answers a `StoredTrackDefinition` (`registerStoredTrack`'s options less `track`), or `null` for none | not yet (TypeScript only, #406) |
| Await the namespace announce reaching the wire | `publisher.announced` resolves `void` | `await publisher.announced` returns `None` |
| Send one object as its own group | `writer.write(bytes, options)` | `await writer.write(payload, properties=...)` |
| Send one UTF-8 text object | `writer.writeText(text, options)` | `await writer.write_text(text, properties=...)` |
| Send one JSON object | `writer.writeJSON(value, options)` | `await writer.write_json(value, properties=...)` |
| Read an object as UTF-8 text or JSON | `readText(object)`, `readJSON(object)` | `read_text(obj)`, `read_json(obj)` |
| Build a property in the form its type requires (even: integer, odd: bytes) | `prop.int(type, value)`, `prop.bytes(type, value)` return a `KeyValuePair` | `prop_int(type, value)`, `prop_bytes(type, value)` return a `KeyValuePair` |
| Read the first integer or byte value of a property type | `intProperty(properties, type)`, `bytesProperty(properties, type)` (from the core, re-exported) | `int_property(properties, type)`, `bytes_property(properties, type)` (from the core, re-exported) |
| A track's Default Publisher Priority (0x0E) | `publisherPriorityOf(properties)` | `publisher_priority_of(properties)` |
| Property types the SDK uses by name | `DEFAULT_PUBLISHER_PRIORITY`, `OBJECT_DELIVERY_TIMEOUT`, `SUBGROUP_DELIVERY_TIMEOUT` | the same names |
| SDK failure with a stable code and operation phase | `RelayError`, `RelayErrorCode`, `RelayErrorPhase` | `RelayError`, `RelayErrorCode`, `RelayErrorPhase` |
| Send several objects in one group | `writer.openGroup()` returns `RelayGroupWriter`; `openGroup({ payload, properties })` opens it with object 0 | `await writer.open_group()` returns `RelayGroupWriter`; `open_group(payload, properties=...)` opens it with object 0 |
| The namespace a group goes out on: the publisher's, or a supervised publisher's generation the group was opened on | `group.namespace` (`readonly string[]`) | `group.namespace` (`tuple[str, ...]`) |
| Does the relay currently want this track | `writer.hasDemand` | `writer.has_demand` |
| Follow every change in relay demand | `writer.demandChanges()` | `writer.demand_changes()` |
| End a track that is complete (PUBLISH_DONE `TRACK_ENDED`) | `writer.close()` | `writer.close()` |
| End a track because publishing it failed (PUBLISH_DONE `INTERNAL_ERROR`) | `writer.abort(reason?)` | `writer.abort(reason=None)` |
| The track ended and cannot be written again | `writer.closed` | `writer.closed` |
| Borrowed protocol-level track access for integrations | `subscriber.trackSource` (a `MoqTrackSource`) | `subscriber.track_source` (a `MoqTrackSource`) |
| The connection ended, and why | `connection.closed` resolves `{ error? }` | `await connection.closed` returns `Closed(error=...)` |
| Cancel a connection's whole lifetime from outside | `AbortSignal` (platform), given as `signal` | `CancellationToken`, given as `cancellation=`; `Cancelled` is the reason it raises when `cancel()` was given none |
| Options every connection takes: endpoint, token provider, lifetime cancellation, connection deadline, transport, keep-alive | `ConnectRelayOptions` (`url`, `getToken`, `signal`, `connectTimeoutMs`, `createTransport`, `keepAlive`) | the shared keyword arguments of both entry points (`url`, `get_token`, `cancellation`, `connect_timeout`, `create_transport`); no `keepAlive`: the Python SDK dials no WebTransport |
| Keep a WebTransport session's path alive while it carries nothing: a MoQT PADDING stream after an interval with nothing sent or received, on by default | `keepAlive` on the connection options: `false`, or `RelayKeepAliveOptions` (`intervalMs`, default 1000); only on a `'webtransport'` framing | not applicable: the Python SDK dials no WebTransport; its native QUIC transport sends a QUIC PING after 1 s with nothing sent |
| A token with the time the relay stops honoring it, which a token provider may return | `RelayCredential` (`token`, `expiresAt`: a `Date`) | `RelayCredential` (`token`, `expires_at`: an aware `datetime`) |
| When the relay will end a connection for its credential's expiry | `connection.expiresAt` (`Date \| undefined`) | `connection.expires_at` (`datetime \| None`) |
| Which transport a connection runs on (TA-1): one word, `framing`, for the factory's field, the connection's member and client diagnostics | `connection.framing` on `RelayPublisher`, `RelaySubscriber` and `RelaySession` (`TransportFraming`: `'webtransport' \| 'native-quic' \| 'websocket'`, fixed for the connection); on `SupervisedPublisher`, `SupervisedSubscriber` and `SupervisedRelay` the serving connection's (`TransportFraming \| undefined`) | `connection.framing` on the same six (`Framing`, the same strings; `Framing \| None` on the supervised ones), exported from `caprid_relay` |
| A subscriber's max age on its SUBSCRIBE (the MoQ Timestamp extension's MAX_AGE, `0x915C6`, in milliseconds), and whether the relay declared it so the SDK sends it | `parameters.maxAge` (`MessageParameters`); `subscriber.maxAgeSupported` (`boolean`) | `parameters.max_age` (`MessageParameters`); `subscriber.max_age_supported` (`bool`) |
| Options only a subscriber connection takes | `ConnectRelaySubscriberOptions`: the shared options plus `requestTimeoutMs` | `connect_relay_subscriber`'s shared keyword arguments plus `request_timeout` |
| Options only a publisher connection takes | `ConnectRelayPublisherOptions`: the shared options plus `namespace`; no request deadline | `connect_relay_publisher`'s shared keyword arguments plus `namespace`; no request deadline |
| Connect from Node over native QUIC, and the trust options that takes | `@caprid/relay/node`: the same exports, its connect functions taking `RelayNodeOptions<T>`: `RelayNodeTrustOptions` (`ca`, `serverCertificateHashes`, each hash a `RelayCertificateHash`) or `createTransport`, not both | not applicable: the Python SDK has its own QUIC stack |
| Supply the transport | `createTransport(url, protocols)` returns `{ transport, ready, framing?, fallback? }` (`RelayTransportFactory`; `framing` a `TransportFraming`, `fallback` a `TransportFallback { from, to, reason, error?, toError? }` for client diagnostics); browser WebTransport by default | `create_transport(url, protocols)` returns `ConnectingTransport(transport, ready, framing="webtransport")` (`RelayTransportFactory`); `caprid_relay.quic.connect_quic`, the aioquic native QUIC factory, by default |
| The default transport factory, to wrap: the runtime's WebTransport, `framing: 'webtransport'`, `TRANSPORT_UNAVAILABLE` where there is none or it cannot negotiate protocols | `webTransport()` returns `RelayTransportFactory` | `caprid_relay.quic.connect_quic` is the default and is already public; the Python SDK dials no WebTransport |
| A transport factory that speaks native QUIC: MOQT on QUIC, ALPN `moqt-22` then `moqt-20`, PATH and AUTHORITY in SETUP | `nativeQuicTransport(options)` from `@caprid/relay-quic` (`NativeQuicTransportOptions`: `ca`, `serverCertificateHashes`, each hash a `CertificateHash`) returns `NativeQuicTransportFactory`; each call returns `NativeQuicConnection` (`transport`, a `NativeQuicMoqtTransport` with the selected `protocol`; `ready`; `framing: 'native-quic'`) | `caprid_relay.quic.connect_quic(url, protocols, configuration=...)`, the default `create_transport` |
| How many unidirectional streams the relay may keep open to a native QUIC connection at once (the MAX_STREAMS credit granted) | `nativeQuicTransport({ anticipatedConcurrentIncomingUnidirectionalStreams })` from `@caprid/relay-quic`: 1000 by default, an integer from 1 to 65535 | no option: `caprid_relay.quic` grants 1000, in place of aioquic's 128 |
| Write a qlog trace per native QUIC connection | `nativeQuicTransport({ qlogDir })` from `@caprid/relay-quic`, or `RELAY_QUIC_QLOG_DIR` | not yet (TypeScript only) |
| Raise the bidirectional stream credit during a session (transport seam, TA-29) | optional `MoqtTransport.raiseIncomingBidirectionalStreamLimit(count)`, which `@caprid/relay-quic` has | not applicable |
| A transport factory that speaks QMux over WebSocket: subprotocols `qmux-01.moqt-22` then `qmux-01.moqt-20`, path and token in the upgrade URL, `framing: 'websocket'` | `createWebSocketTransport()` from `@caprid/relay-websocket` returns `WebSocketTransportFactory`; each call returns `WebSocketConnection` (`transport`, a `WebSocketMoqtTransport` with the selected `protocol`; `ready`; `framing: 'websocket'`) | not applicable: the Python SDK ships no WebSocket adapter (#321) |
| WebTransport first, racing WebSocket after a head start, and its options | `withWebSocketFallback(options)` from `@caprid/relay-websocket`: `WebSocketFallbackOptions` (`webSocketDelayMs`, default 250; `onFallback`, called with the `WebSocketFallbackReport`); returns `FallbackTransportFactory`, each call returning `FallbackConnection` (`transport`, a `FallbackTransport`; `ready`; `framing`, `'webtransport' \| 'websocket'`, `TransportFraming` narrowed to the two it dials: the dial carrying the session once `ready` resolves, changing once to `'websocket'` if the relay's SETUP did not arrive over WebTransport in time, `'webtransport'` before then; the transport's own `framing` is `undefined` until `ready`; `fallback`, a `WebSocketFallbackReport` once the WebSocket dial started) | not applicable |
| Consume one subscription as an async iterator | `subscriber.subscribeEvents(options, buffer?)` (`buffer`: `SubscriptionEventOptions`) returns `SubscriptionEvents` | `subscriber.subscribe_events(namespace, track, ...)` returns `SubscriptionEvents` |
| One event from the events iterator | `SubscriptionEvent`, discriminated by `type` | `SubscriptionEvent`, the union of `SubscribedEvent`, `ObjectEvent`, `PublisherDoneEvent`, `SubgroupEndEvent`, `SubgroupResetEvent`, `StateNotifyEvent`, `GoawayEvent` and `UpdateOkEvent`, each also carrying `type` |
| Protocol types borrowed from the core | `Goaway`, `KeyValuePair`, `LocationFilter`, `MessageParameters`, `MoqTrackSource`, `MoqtObject`, `MoqtTransport`, `PublishDone`, `RequestError`, `SubscribeOk`, `Subscription`, `SubscriptionHandlers`, re-exported as types | the same names re-exported from `moq_core`, plus `Closed`; every other core name is imported from `moq_core` |
| Open a publisher that reconnects, one generation per connection | `connectSupervisedPublisher(options)` (`ConnectSupervisedPublisherOptions`) returns `SupervisedPublisher` | `connect_supervised_publisher(url, namespace=...)` returns `SupervisedPublisher` |
| Open a subscriber that reconnects and keeps tracks subscribed | `connectSupervisedSubscriber(options)` (`ConnectSupervisedSubscriberOptions`) returns `SupervisedSubscriber` | `connect_supervised_subscriber(url, ...)` returns `SupervisedSubscriber` |
| Open one connection that publishes, subscribes and reconnects, one generation per connection | `connectSupervisedRelay(options)` (`ConnectSupervisedRelayOptions`) returns `SupervisedRelay`: the supervised subscriber's wants and views, `publish()`, `generation`, `onGeneration({ generation })` | `connect_supervised_relay(url, ...)` returns `SupervisedRelay`, with the supervised subscriber's wants and views, `publish()`, `generation` and an awaitable `close()`. `on_generation(generation)` receives the field itself |
| Publish a root on every connection of a supervised relay | `relay.publish(root, SupervisedPublishOptions?)` returns `SupervisedPublication` (`root`, `namespace`, `registerTrack()`, `close()`) | `relay.publish(root, generations=...)` returns `SupervisedPublication` (`root`, `namespace`, `register_track()`, `close()`) |
| Keep a supervised publication's root across connections instead of a generation per connection | `generations: false` on `ConnectSupervisedPublisherOptions` and `SupervisedPublishOptions` | `generations=False` on `connect_supervised_publisher` and `relay.publish` |
| One supervised publisher connection and the namespace it serves | `publisher.generation` is a `PublisherGeneration` (`generation`, `namespace`); `onGeneration(info)` | `publisher.generation` is a `PublisherGeneration` (`generation`, `namespace`); `on_generation(info)` |
| Where a supervisor stands | `SupervisedStatus`: `'connecting' \| 'live' \| 'reconnecting' \| 'closed'`, reported to `onStatus(status, error)` | `SupervisedStatus`, the same strings, to `on_status(status, error)` |
| Keep a track subscribed until told otherwise | `subscriber.want(key, WantOptions, WantHandlers)`, `subscriber.unwant(key)` | `subscriber.want(key, namespace, track, WantHandlers, ...)`, `subscriber.unwant(key)` |
| Follow a supervised publisher's newest generation | `generations: true` on `WantOptions` | `generations=True` |
| Follow the roots publishing under a prefix, across reconnects and rotations | `subscriber.publishingRoots(PublishingRootsOptions, PublishingRootsHandlers)` (`prefix`) returns `PublishingRoots` (`loaded`, `present`, `close()`) | `subscriber.publishing_roots(prefix, PublishingRootsHandlers)` returns `PublishingRoots` (`loaded`, `present` as a tuple, `close()`) |
| One root publishing under a prefix | `PublishingRoot` (`id`, `namespace`) | `PublishingRoot` (`id`, `namespace`) |
| A publishing-roots view loaded, or roots were added or removed | `onChanged(change)` with `PublishingRootsChange` (`added`, `removed`, `present`, `initial`); `onError(error)` | `on_changed(change)` with `PublishingRootsChange` (`added`, `removed`, `present`, `initial`); `on_error(error)` |
| Resubscribe a track that went silent | `staleAfterMs` | `stale_after` (seconds) |
| Replace a want's subscription at the live edge because it delivers too late | `subscriber.catchUp(key)`; `onRestarted` reason `'catch-up'` | `subscriber.catch_up(key)`; `on_restarted` reason `"catch-up"` |
| Ask again for groups a want's current subscription missed | `subscriber.fill(key, FillRange, FillOptions)` returns `RelayFill \| undefined`; `onFillObject(object)` on `WantHandlers` | not yet (TypeScript only) |
| A want replaced its subscription; drop state that assumed continuity | `onRestarted({ reason, namespace })`, `RestartReason`; `onSubscribed(info, { namespace, track })` (a `WantTarget`) | `on_restarted(reason, namespace)`, `RestartReason`; `on_subscribed(info, namespace)`, or `on_subscribed(info, namespace, track)` for a callback that takes a third argument |
| A want moved make-before-break (a newer generation, or another track or parameters) | `until` and `drainMs` on `WantOptions`; `onSwitched(info)` with `WantSwitchedInfo` (`from`, `to`, each a `WantTarget` of `namespace` and `track`; `subscribed`) | `until=` and `drain=` (seconds) on `want`; `on_switched(info)` with `WantSwitchedInfo` (`from_namespace`, `from_track`, `to_namespace`, `to_track`, `subscribed`) |
| Replace a supervisor's connection make-before-break before its credential expires | `rotateBeforeMs` (default 60 000); `publisher.rotate()`, `subscriber.rotate()` | `rotate_before` (seconds, default 60); `publisher.rotate()`, `subscriber.rotate()` |
| Backoff bounds between attempts | `SupervisionBackoff` (`initialDelayMs`, `maxDelayMs`), given as `reconnect` or `retry` | `SupervisionBackoff` (`initial_delay`, `max_delay`, seconds), as `reconnect=` or `retry=` |
| Build a room-rooted endpoint: the endpoint with a room's fields appended to its path | `roomEndpoint(room)` or `roomEndpoint(endpoint, room)` returns a URL string | `room_endpoint(room)` or `room_endpoint(endpoint, room)` returns a URL `str` |
| The hosted Relay endpoint pinned in `spec/protocol.json`, which `roomEndpoint` roots without an endpoint | `DEFAULT_ENDPOINT` | `DEFAULT_ENDPOINT` |

Casing is the only difference between languages: camelCase in TypeScript, snake_case in Python.
Boolean state is a property (`hasDemand`, `closed`); observing change over time is a method that
returns an async iterator (`demandChanges()`); everything that sends a request or bytes is a verb. A
standing request reports through synchronous handlers instead, as `subscribe`, `want` and
`publishingRoots` do.

## Connections: `connectRelay`, `connectRelaySubscriber`, `connectRelayPublisher`

A Relay connection does one of three things, and its entry point says which. A subscriber
connection can subscribe, fetch, query track status and discover namespaces; it cannot publish. A
publisher connection announces one namespace and serves tracks in it; it cannot subscribe. A
connection from `connectRelay` does both: it is a `RelaySubscriber` with `publish()`, which
announces any number of namespaces. The application owns every connection's shutdown.

`connectRelay` names the connection that does both because it is the general way in: one
connection, one token, everything MOQT lets a session do. The name had a different meaning before
2026-11. It was the subscriber entry point, and next to `connectRelayPublisher` it read as the
general or bidirectional way in, which that connection was not, while its result type
`RelayConnection` said nothing about what the connection could do. It was renamed
`connectRelaySubscriber`. In 2026-11 the SDK gained a connection that publishes and subscribes
(MOQT gives a session no role, and moq-relay serves both directions on one session; see
behavior.md, "One connection that publishes and subscribes"), and the bare name now means what it
always seemed to. The role-named entry points stay: `connectRelaySubscriber` and
`connectRelayPublisher` say which token a connection needs and which operations it has.

`RelaySession` is the result type: one MOQT session, both directions. It extends `RelaySubscriber`,
so anything that takes a subscriber (a supervised subscriber's connection, a player's track source)
takes it unchanged. In Python the two share every subscriber method and property, but neither
subclasses the other. A session's `close()` is a coroutine, because it waits for its publications'
groups as `RelayPublisher.close()` does. `RelaySubscriber.close()` returns at once, and a type
checker refuses a coroutine that overrides a plain method. `RelayPublication` is one namespace the
connection announces, with the tracks it serves. It is not a "publisher", which in this vocabulary
is a connection, nor an "announcement", because it also serves the tracks and owns their writers. Its options type is
`ConnectRelaySessionOptions`, because `ConnectRelayOptions` already names what every connection
takes.

Not adopted: `connectRelaySession` (longer, for no gain once the bare name was free of its old
meaning); `RelayConnection` again as the result type (the objection to it stands);
`connectRelayPeer` / `RelayPeer` ("peer" says nothing about publishing or subscribing).

The connection options follow the same split. `ConnectRelayOptions` is what both
roles take: endpoint, token provider, lifetime signal, connection deadline, and transport. Each
role's type extends it with what only that role uses. `ConnectRelaySubscriberOptions` adds
`requestTimeoutMs`, the deadline for a subscription's initial response.
`ConnectRelayPublisherOptions` adds `namespace` and no request deadline, because a publisher sends
no request that deadline would bound; each track's `writeTimeoutMs` bounds waiting for demand and
writing. A `requestTimeoutMs` given to a publisher is a compile-time error and is ignored at
runtime, as is any other key the call does not take.

Not adopted: renaming the shared type `RelayConnectionOptions` (that is the shared-base name the
role decision above set aside, and the two roles share a lifetime, not an API); keeping
`requestTimeoutMs` on the shared type (a publisher would advertise, and validate, a deadline that
changes nothing); rejecting a stray `requestTimeoutMs` on a publisher at runtime (the SDK checks
the options a call uses, not the absence of others).

## Track registration is not sending: `registerTrack`, `write`

Publishing follows the relay's announce-and-serve flow. `registerTrack` adds a track to the set
this publisher connection will serve and returns its writer. Nothing is sent: the relay learns
about the track only when a subscriber asks for it, and the first bytes leave when the application
calls `write()` or opens a group, which first waits for that relay demand and then sends.

The method used to be `publish()`. `const events = publisher.publish({ track: 'events' })` reads
as an act of publishing, so a reader expects bytes to move and is surprised that the real sending
verb is `events.write()`. The original review comment on this repository made exactly that point.
`registerTrack` is the verb `behavior.md` already uses ("Registering a track announces it"), it is
the verb the generic core uses for the same step, and it cannot be misread as transmission.

Not adopted: `publishTrack` (still the verb that suggests sending); `createTrack` (implies a
resource is created on the relay, but the relay holds no track until a subscriber requests it);
`openTrack` (nothing opens on the wire until a write, and `openGroup` does open a stream, so the two
would suggest the same thing and mean different things).

The TypeScript options type follows the method: `RegisterTrackOptions` (track name, track
properties, write deadline). The generic core has a type of the same name for the same step one
level down, where the namespace is an explicit field; the product type omits it because the
publisher connection already fixes the namespace.

## Typed properties: `prop.int`, `prop.bytes`, `intProperty`, `publisherPriorityOf`

A property's form follows its type's parity, so the constructor is named after the form, not the id:
`prop.int` and `prop.bytes`. In TypeScript `prop` is a frozen object so the pair reads as one family at the call
site. Python has no such namespace convention, so the same names are `prop_int` and `prop_bytes`. The readers say what
they return, `intProperty` and `bytesProperty`. They sit in the core beside `KeyValuePair`, because the media
package reads properties too and depends only on the core. A reader for one well-known id is named after the
property with `Of` (`publisherPriorityOf`), or after the LOC field in the media package (`locTimescale`,
`locVideoConfig`), as `locTimestampUs` already was. The constants keep the draft's names (`DEFAULT_PUBLISHER_PRIORITY`,
`OBJECT_DELIVERY_TIMEOUT`, `SUBGROUP_DELIVERY_TIMEOUT`).

Not adopted: `timescaleOf` (the first sketch; it drops the `loc` prefix every other LOC helper carries);
`property.int` (shadows a common variable name); and a union type keyed on known ids, because the raw pair has to
stay open to any id and a union would not narrow a received list.

## Stored tracks: `registerStoredTrack`, `readObjects`, `largestObject`, `endOfTrack`

A stored track is one whose objects the application already holds, such as a recording on disk; the
publisher reads them back when the relay FETCHes a range or asks for a fill
([behavior.md](behavior.md#stored-tracks), [ADR 0008](../docs/adr/0008-stored-tracks-serve-fetch-from-an-application-reader.md)).
"Stored" says where the objects are, and is the opposite of the live track a writer produces as it
goes. `registerStoredTrack` keeps the registration verb, since registering still sends nothing, and
its result is a `RelayStoredTrack`, not a writer, because nothing is written to it.

`readObjects` is a verb for what the callback does: read a group's objects from wherever they are
kept. Its argument is a `StoredObjectRequest` and its answer `StoredObject`s, the stored counterpart
of a written object. `largestObject` and `endOfTrack` are the draft's own terms (Largest Object,
Section 3.1.4; End Of Track in FETCH_OK and the End of Track object status), so a reader of the draft
finds them under the same names. The generic core has the same concept one level down:
`RegisterTrackOptions.storedObjects`, a `StoredObjectSource` with `endOfTrack` and `readObjects`,
and its own `StoredObject` and `StoredObjectRequest` types with wire-level payloads and properties,
following the precedent of `RegisterTrackOptions`.

Not adopted: an option on `registerTrack` (a stored track has no write slot, demand or writer, so the
two would share a name and little else); `serveTrack` or `publishRecording` (the first reads as
sending, the second names one use); `getGroup` or `fetchObjects` for the reader (`fetch` is the
subscriber's verb, and the reader is asked for part of a group, not always all of it); `VodTrack`
(names an application, not what the SDK does).

## Served namespaces: `serveNamespace`, `resolve`, `StoredTrackDefinition`

A served namespace is one the publisher answers on demand: a request beneath it that no registered
track answers is passed to `resolve`, and the stored track it finds is served as a registered one
would be ([behavior.md](behavior.md#served-namespaces), [ADR 0009](../docs/adr/0009-served-namespaces-resolve-stored-tracks-on-demand.md)).
`serveNamespace` says what the publisher does with the namespace, the same verb a server uses for a
directory, and leaves `register` to calls that name each track. Its result is a
`RelayServedNamespace`, which can be closed like a `RelayStoredTrack`.

`prefix` is the namespace fields beneath the publisher's namespace, the same word and the same
field-by-field match as `namespaceEvents({ prefix })`. `resolve` is the callback's verb: turn a name
into a track, or into nothing. Its argument is a `StoredTrackRequest`, whose `path` is the request's
namespace fields after the prefix (a path, because a mapper reads them as one) and whose `kind` is the
request (`subscribe`, `fetch`, `track-status`). Its answer is a `StoredTrackDefinition`, which is
`RegisterStoredTrackOptions` less `track`, since the request named the track. `maxTracks` and
`idleTimeoutMs` bound what is kept of the tracks it found. The generic core has the same concept as
`MoqtPublishSession.serveNamespace` with `trackNamespacePrefix`, the full prefix, following
`RegisterTrackOptions.trackNamespace`.

Not adopted: `registerNamespace` or `registerResolver` (nothing per track is registered, and
registering sends nothing while this changes what requests get); `onRequest` or `handleRequest` for
`resolve` (the application does not answer the request, it names the track the SDK answers from);
`announce` in the name (the connection announces once, whatever it serves); `lookup` (says nothing about
a miss being answered); `mount` (names a file system, not a relay namespace).

## Relay demand: `hasDemand`, `demandChanges`

Demand is the relay's upstream subscription for one track. Demand is present when the relay has
subscribed to the track on this publisher connection and is forwarding; while it is present a write
proceeds at once, and while it is absent a write waits for it (up to the write deadline). Demand is
what the relay asks for on its own behalf; it is not a count of viewers and not a liveness signal:

- The relay fans one upstream subscription out to every downstream viewer. A second viewer joining
  produces no new `true`; later viewers are served from the relay's cache of the last objects.
- The relay decides when its upstream subscription ends. moq-relay 0.15 and later cancel it about one
  round trip after the last viewer leaves; relays before 0.15 held it for about 30 seconds (see
  [relay demand](relay-interop.md#relay-demand)). `true` does not prove anyone is watching, and
  `false` says only that the relay stopped forwarding.
- A replacement subscription, such as the relay re-subscribing after its own reconnect, is a new
  relay subscription: `demandChanges()` yields `true` again even though `hasDemand` never became
  `false`. A write in flight when that happens fails, because its bytes were addressed to the old
  subscription; the track stays open.

`hasDemand` answers "would a write proceed right now". `demandChanges()` yields the current state
first and then one value per relay subscription change: `true` when the relay subscribes or
replaces its subscription, `false` when its subscription ends. It finishes when the track ends,
however it ended. This is how a state-shaped track such as a catalog re-sends its document on
every relay subscription, and the repeated `true` is deliberate: skipping it would lose the
replacement subscription that needs the document again.

The properties used to be `bound` and `bindings()`. Those are the core's words for the alias
binding between a track and the relay's request, which is an implementation detail; at the product
level "bound" invited the reading "a viewer is bound to this track", which is exactly what the
value does not mean.

Not adopted: any name containing "subscriber" or "viewer" (`subscribers()`, `hasViewers`), because
the value is per relay subscription, not per viewer; `demand()` for the iterator (too close to the
property, and a noun does not say that it yields over time).

## Publisher completion is not termination: `onPublisherDone`

`PUBLISH_DONE` is a control message from the publisher's side saying that it has finished with the
track. It is delivered on the control path, so objects still in transit on data streams can arrive
after it. It does not end the subscription: the request stays open until the application cancels it
or the connection ends, and the SDK does not resubscribe on the application's behalf.

The handler used to be `onDone`. That reads as "this subscription is done, nothing more will come",
which is wrong in both halves: trailing objects can still come, and the subscription is not over.
`onPublisherDone` names the party that is done. The terminal signal for the subscription itself,
settling once when it can no longer deliver, is `ended`
([below](#subscription-readiness-and-termination-relaysubscription-subscribed-ended)). It is not
named "drained" or "complete" because the protocol cannot establish that property.

## Subscription acceptance: `onSubscribed`

`SUBSCRIBE_OK` means the relay accepted the request and will forward objects, and its payload
carries the track alias, the relay's parameters, and the track properties as the relay sends them.
The handler used to be `onOk`, the core's name for the OK response on any request (subscribe,
fetch, track status). At the product level it did not say what became ready. `onSubscribed` does.
`subscription.subscribed`, the awaitable readiness result, settles on the same event, so the two
names agree.

`onError` keeps its name: the relay answered the request with REQUEST_ERROR, because it rejected the
subscription or the request itself failed before acceptance (request timeout, or the request stream
failing). A REQUEST_ERROR can also arrive after acceptance, when a relay refuses an `update()`, and
it ends the subscription then too.
moq-relay sends neither REQUEST_OK nor REQUEST_ERROR for an update: it ends the subscription with
PUBLISH_DONE instead, so against it `onUpdateOk` / `on_update_ok` never fires and an update reaches
`onPublisherDone` / `on_publisher_done`, not `onError`
([relay interop deviation 4](behavior.md#relay-interop-deviations)).
Connection shutdown and GOAWAY never reach `onError`: a pending subscription ends through
`subscribed` and `ended` as terminated by the closure, so a lost connection is never mistaken for
a rejection, and after acceptance closure surfaces as subgroup resets and connection closure.

## Borrowed protocol access: `trackSource`

`subscriber.trackSource` is the same connection seen through the generic `MoqTrackSource`
contract: `subscribe`, `fetch`, and `trackStatus` in protocol terms (namespace tuple, track name,
message parameters, and the core's `SubscriptionHandlers` with `onOk` and `onDone`), plus the
`closed` promise. It exists so an integration such as a player can be handed track access without
being handed the connection: the object has no `close`, and the application that opened the
connection keeps shutdown. It lists nothing and discovers nothing. It is not a collection of tracks.

The accessor used to be `tracks`, which reads as an enumerable collection or a discovery API.
`trackSource` names the contract the object implements.

The core's names inside that contract are unchanged on purpose. `MoqTrackSource` and
`SubscriptionHandlers` are the upstream-facing generic interface that the Video.js protocol modules
and this repository share; renaming them to product vocabulary would fork the generic contract to
fix a product naming problem. The product handler type `RelaySubscriptionHandlers` maps onto the
core's handlers one to one, and `subscriber.subscribe()` performs the mapping.

## Renames without aliases

The old names were removed rather than kept as deprecated aliases. When these renames were made,
no package had been released and nothing outside this repository imported them, and a deprecated
alias would have kept the misleading name in autocomplete next to the one that replaced it.
Consumers inside the repository (examples, live smoke tests, the Video.js streaming example) moved
in the same change. The packages have been published since 0.1.0. Before 1.0, a minor version can
break the API, and the changelogs ([TypeScript](../ts/CHANGELOG.md), [Python](../python/CHANGELOG.md))
say what each rename changed and what to do about it. `connectRelay` is the one name that came back, with a new
meaning; [Connections](#connections-connectrelay-connectrelaysubscriber-connectrelaypublisher) says why.

## One error identity: `RelayError`, `code`, `phase`

Both SDKs raise one `RelayError` whose `code` says what happened and whose `phase` says where, the
identity `spec/behavior.md` tells callers to branch on. The three subscription errors
(`SubscriptionRequestError`, `SubscriptionOverflowError`, `SubscriptionConnectionClosedError`)
subclass it in both SDKs because they carry payload the code cannot: the relay's `RequestError`, or
the connection's failure as the cause.

Not adopted: Python-only exception subclasses per code (`RelayClosedError`, `RelayTimeoutError`,
`RelayNamespaceError`, `RelayGoawayError`, `RelayWritePendingError`, and the never-raised alias
`RelayTrackEndedError`). They duplicated the `code` discriminant under names TypeScript did not have,
so a caller switching languages met two identities for one failure, and `except RelayError as
error: if error.code == "WRITE_TIMEOUT"` is one line longer than a subclass catch. Also not adopted:
a `RELAY_ERROR` fallback code for a `RelayError` built without one (`code` is required in both SDKs),
and a transport error that is itself a Relay error (the transport layer's own exception, a browser's
`WebTransportError` or Python's `QuicTransportError`, is wrapped as `TRANSPORT_ERROR` at the Relay
boundary). Removed without aliases under the
policy above; reversible before the first release, so no ADR.

`UNAUTHORIZED` names a connection whose credentials the relay refused, after the MOQT session
termination code the relay closes with (0x2). Both SDKs list it, as both list `TRANSPORT_UNAVAILABLE`,
which only TypeScript raises. Both raise `UNAUTHORIZED`; TypeScript in a browser only against moq-relay
0.17.0 or later, since older relays' close never reached the page (#14). Not adopted:
`AUTHENTICATION_FAILED` or `FORBIDDEN`. The relay closes with the same code for a missing, invalid,
expired or out-of-scope token, so one name covers them, and it is the protocol's. A subscription
refused for its grant stays a MOQT `RequestError` on `onError` / `on_error`.

`DELIVERY_TIMEOUT` names a write whose object outlived the draft's delivery timeout (draft-22 §5.2)
before it reached the transport, after the stream reset code the publisher sends with it (0x2). The
term is in `CONTEXT.md`. Not adopted: reusing `WRITE_TIMEOUT`, because the write deadline is the
SDK's own bound on one operation and calls for a different response (data that missed a write
deadline may still be worth sending; data past its delivery timeout is stale and is not retried as
it is), nor `OBJECT_EXPIRED` or `STALE_OBJECT`, which name no protocol term. A settling group reset
by its subgroup timeout reports nothing, so the code only ever comes from the object timeout.
Both SDKs raise it.

## Async subscription consumption

`subscriber.subscribeEvents()` / `subscriber.subscribe_events()` creates a bounded iterator of
object and lifecycle events. The `subscribed` and `publisherDone` / `publisher_done` events use the
same vocabulary as the product callbacks. It owns its subscription, never the connection. See the
[async consumption contract](behavior.md#async-subscription-consumption) for capacity, cancellation,
and termination semantics. Product and core callback objects are validated and snapshotted when
subscribing; callbacks remain synchronous, and async consumers use this iterator.

## Namespace discovery: `namespaceEvents`, `announced`, `unannounced`

`subscriber.namespaceEvents({ prefix })` / `subscriber.namespace_events(prefix)` is the subscriber's
discovery entry point ([behavior.md](behavior.md#discovery)). It is named after `subscribeEvents`,
because it is the same bounded iterator over one owned request, and after what it yields. The
events reuse the publisher's word: `announced` means a namespace's announce reached the relay's
routing table, as `publisher.announced` means it left the publisher. `unannounced` is its
withdrawal, by a clean close or by the relay noticing a crash.

The iterator ends with the subscription error classes (`SubscriptionRequestError`,
`SubscriptionConnectionClosedError`, `SubscriptionOverflowError`): SUBSCRIBE_NAMESPACE is a
subscription in the draft's terms, and a second set of classes with the same meanings would only
add names. The prefix is a namespace prefix, matched field by field, never a string prefix.

`loaded` marks the end of the relay's initial snapshot: the namespaces announced when the request was
accepted have all been yielded, so an empty set means nobody is there, not that nothing has arrived.
It is an event in the stream, not a promise, so it is ordered with the entries it ends. Not adopted:
`synced` (MoQ Active Count's word, which promises an exact count that the quiet-window estimate
cannot); `ready` (the connection's word for its SETUP); `snapshot` (it names what came before the
marker, not the marker).

Not adopted: `announcements()` (CONTEXT.md keeps "announcement" out because it names the act and
the relay's state interchangeably); `watchNamespaces()` (a verb, where every other iterator is named
for what it yields); `subscribeNamespace()` (the core's protocol name, which `trackSource` already
keeps on the protocol side); `published` / `unpublished` (the draft's PUBLISH is a different
message).

## Publishing roots: `publishingRoots`, `PublishingRoot`, `onChanged`

`subscriber.publishingRoots({ prefix }, { onChanged })` reports the roots that are publishing now
under a prefix ([behavior.md](behavior.md#publishing-roots)). A root is the namespace one field
below the prefix that a publisher announces at or one field under, as CONTEXT.md defines it, and
publishing means announced, not necessarily sending objects. The name says what the relay knows, a root with
something announced, and claims nothing about who is behind it. The option is `prefix`, as on
`namespaceEvents`. The call is a noun for what it keeps, as `want` is, because it is a standing
request on the supervisor, not a single request: it outlives connections and reports through
synchronous handlers, as a want does. `onChanged` takes one `PublishingRootsChange` (`added`,
`removed`, `present`, `initial`), so the load and every later change go through one handler: a
caller that acts on "this root is publishing" has one place to do it, and cannot forget the roots
already there. `added` and `removed` describe a set changing, and leave `joined` and `left` to the
presence helper, whose roster is people. `present` and `loaded` on the returned `PublishingRoots`
are state, read as properties.

Names considered for the call and not adopted: `members` (room-coupled, and `PresenceMember` in the
presence helper is a different member, one with a document); `peers` (rejected by the operator);
`publishers` (reads as the `RelayPublisher` and `SupervisedPublisher` handles); `publisherRoots`
(asserts one publisher per entry, where a root is whatever announced under it); `children` and
`nodes` (too generic); `feeds` (rejected); `announcers` (the runner-up: accurate, but it names the
actor where the entries are namespaces).

Also not adopted: an iterator returning coalesced changes (it suits a consumer that awaits per root,
but it reads the set one async hop behind the want handlers it would drive, and the supervised
layer reports through handlers); separate `onLoaded`, `onAdded` and `onRemoved` (two entry points
for one fact, and forgetting `onLoaded` silently drops every root already there); `presence` (the
per-participant document a later helper adds on top); `roster` (the application's list, which may
hold more than the relay knows); `watch…()` and `follow…()` (CONTEXT.md lists "watch" and "follow"
among the words to avoid for a standing request); a `depth` option (no caller needs a root deeper
than one field, and it can be added without breaking this shape).

## Room-rooted endpoints: `roomEndpoint`

`roomEndpoint(endpoint, room)` returns the endpoint with the room's fields appended to its path, and
`roomEndpoint(room)` does the same for `DEFAULT_ENDPOINT`, the hosted Relay that most applications
use. A connection to that URL names namespaces relative to the room
([Subscribing](behavior.md#subscribing)).
It is a pure function: it builds a string and connects nothing. "Room" is the word the docs already
use for the path a token grants, and the result is an endpoint, the same noun as `url` on every
connect call, so the name says what it returns, as `mediaTrackProperties` does. `room` is a
namespace prefix, so it follows the namespace argument rules, including the 32-field limit.

It encodes nothing. moq-relay reads each path segment as a namespace field without percent-decoding
it, so `a%20b` is the field `a%20b`, not `a b`
([endpoint paths](relay-interop.md#endpoint-paths)). An encoded URL would therefore root the
connection somewhere else, with no error. For that reason the helper refuses any field that a URL
cannot carry unchanged, and that room is reached from the bare host instead.

Not adopted: `rootedEndpoint` (it names the mechanism, while the docs and the token name the
room); `endpointFor` or `withPrefix` (they do not say the prefix becomes the path); a `room` option on
`connectRelay*` (it would change how every connect call reads its namespace, and it would hide the
URL that both the relay and the logs see); percent-encoding as #348 proposed (it is wrong on every
relay measured; it can be added if the relay starts decoding, without breaking an accepted room);
keeping the helper in the examples (its value is the validation, which applications need as much as
the examples do); a trailing optional endpoint, `roomEndpoint(room, endpoint?)` (it would break every
existing call, and an endpoint read before its path matches the URL it builds); an options object,
`roomEndpoint(room, { endpoint })` (one optional value does not need a bag).

A connect call given no `url` dials `DEFAULT_ENDPOINT` rooted at the token's `root` claim, the URL
`roomEndpoint` builds from that root ([token-rooted endpoint](behavior.md#token-rooted-endpoint)). It adds no name: `url` becomes
optional. Like the rejected `room` option, it takes the URL out of application code. It was taken
anyway because it removes the step quickstart users get wrong, copying their token's root into
`roomEndpoint`, and the shortest call stays the recommended room-rooted form, with relative
namespaces unchanged. A token that names no usable root fails before dialing with a message that
says to pass `url`, and the relay still verifies the token. Not adopted: defaulting `url` to the bare
`DEFAULT_ENDPOINT` (the shortest call would be the less recommended endpoint, and room-relative
namespaces there fail far from the cause); the `room` option (the user would
still copy the root in by hand).

## Switching tracks: `subscribeSwitchable`, `switchTo`, `onSwitched`

A switchable subscription is the primitive for changing what a viewer receives
([behavior.md](behavior.md#switching-tracks)). The entry point is a verb, `subscribeSwitchable`,
because it sends a SUBSCRIBE like `subscribe`; the handle is named for what it can do. `switchTo`
names the act the application asks for; `onSwitched` names the cutover once it has happened. Not
adopted: `switchable()` (an adjective for a call that sends a request), `rendition` (a media word
for what is, to the SDK, any track), `update` (REQUEST_UPDATE, which cannot change the track and
which moq-relay answers by ending the subscription).

Handlers take the active track's name as their last argument rather than a context record, so one
handler set serves every track. Python spells `SwitchedInfo`'s fields `from_track` and `to_track`
because `from` is a keyword, and gives the drain in seconds (`drain=`) as it does every duration.

## Supervised connections: `connectSupervised*`, generation, `want`, `onRestarted`

The supervisors are opt-in policy over the primitives ([behavior.md](behavior.md#supervised-connections)).
Their entry points keep the `connect` verb, because each resolves once a connection is up, and add
`Supervised` instead of an option on `connectRelay*`: they return different types (a `generation`
and `want`, which the primitives lack), and one function with two return shapes would hide that.
They live in `@caprid/relay` and `caprid_relay` themselves, not in a separate package.

**Generation** names one supervised publisher connection and the namespace field it serves. Each
reconnect is a new publisher to the relay, and the word says so: it is not a session, an epoch, or a
reconnect count. On a supervised relay a generation is still one connection, and every root it
publishes carries the same field. A publication that keeps its root has no generation field, and
the option that asks for it is `generations: false`, the publisher's side of a want's
`generations: true`: one names the mechanism the other follows. Not adopted: `handover` (both
mechanisms hand over), `fixedNamespace` and `sameNamespace` (they say what is kept, not what is
given up, and read as the want's fixed namespace), `mode` (a string where a flag does).

`connectSupervisedRelay` is `connectRelay` supervised, as the other two are their primitives
supervised; its result is a `SupervisedRelay`, not a `SupervisedSession`, because "session" is the
core's word for the MOQT session underneath. Each root it serves is a `SupervisedPublication`, the
supervised counterpart of `RelayPublication`.

`want(key, ...)` is declarative: it states which track the application wants, keyed by a name the
application chooses, and the supervisor owns how that stays true. `unwant` undoes it. Not adopted:
`subscribe` (the primitive's verb, which returns one subscription that ends); `follow` and `watch`
(they suggest observing without receiving data); `ensureSubscribed` (a verb phrase for a standing
wish).

Python's `want` takes the namespace and track as arguments, as `subscribe` does, and its handlers
receive the namespace as a second argument (`on_subscribed(info, namespace)`,
`on_restarted(reason, namespace)`), as `on_status(status, error)` does, rather than through a record
type of their own. `on_subscribed` also gets the track, as TypeScript's `WantTarget` carries it, but
only when the callback takes a third positional argument: adding a required argument would break
every two-argument callback, and a record type would break every one.

**Rotation** names replacing a supervisor's connection before its credential expires, with the old
one serving until the new one has taken over. It is not a reconnect (nothing was lost) and not a
refresh (the relay cannot take a new token on a live session, so the connection itself is
replaced). `RelayCredential` is the token with its expiry, not a second kind of token; `expiresAt`
says when the relay ends the session, which is the fact an application plans around. Not adopted:
`refreshToken` and `onTokenExpiring` (no token is refreshed in place), `renew`, `cycle`,
`tokenExpiry` (the session's end is what matters, and the grant can end it before `exp`).

`onRestarted` tells a decoder that the next object starts a new subscription. It is named for that
fact rather than for the cause, which `reason` carries.

A want's make-before-break move reuses the switchable's words: `until`, `drainMs` / `drain` and
`onSwitched` mean what they mean on `switchTo`, so the two cutovers read the same. A move is not a
restart, because nothing was lost in between, so it gets `onSwitched` and not an `onRestarted`
flag. A want's record is `WantSwitchedInfo` rather than `SwitchedInfo`, because a generation move
changes the namespace as well as the track. Not adopted: a `want(key).switchTo(...)` verb. `want`
is declarative, and wanting the key again with another track already states the change.
`RECONNECTING` names the publisher's state when a write fails between generations, and keeps it
apart from `CLOSED`, which retires a frame writer.

## Subscription readiness and termination: `RelaySubscription`, `subscribed`, `ended`

`subscribe()` returns a `RelaySubscription`: the core handle (`requestId`, `update()`, `cancel()`)
plus two awaitables. `subscribed` settles when the relay answers the request: it resolves with the
acceptance info `onSubscribed` receives, and rejects with the same error classes the events
iterator raises (`SubscriptionRequestError` for REQUEST_ERROR before acceptance, including the
request timeout; `SubscriptionConnectionClosedError` when the connection ended first) or with the
reason given to `cancel()`. `ended` settles once, when the subscription can no longer deliver, and
never rejects: its `SubscriptionEnd` value carries `kind` (`rejected`, `terminated`, `cancelled`;
the type is `SubscriptionEndKind`), the protocol `cause`, whether the subscription had been
`accepted`, and the `error`. That mirrors the connection's `closed`, which resolves with the error
as data. A connection that ends before the relay answers is a `terminated` ending with the
connection error, never a `rejected` one, although the core fails the pending request first.

In Python the two are `RelayAwaitable[T]` rather than bare futures, as are the publisher's
`announced` and both connections' `closed`: a task cancelled while awaiting a future cancels the
future itself, and `asyncio.wait_for` does the same on timeout, so a shared future would let one
impatient waiter destroy the signal for every later one. The awaitable isolates each waiter and
reads status without allocating. `Future` was rejected for that reason; `Signal` and `Promise` for
naming a mechanism rather than the fact the caller awaits. The type was `SubscriptionAwaitable`
until `announced` and `closed` joined it; a name that said "subscription" would have been wrong for
three of its four uses.

Publisher completion settles neither. `onPublisherDone` is a control notification; trailing objects
can still arrive and the request stays open, so a `subscribed` or `ended` that moved on it would
promise what the protocol cannot establish.

Not adopted: `ready` or `accepted` for readiness (the callback is `onSubscribed`, and the two must
agree); `closed`, `done`, `drained` or `complete` for termination (`closed` collides with the
connection's word for a different scope, `done` with publisher completion, and the last two claim a
delivery property the protocol does not give); an `ended` that rejects (an ending is data about the
subscription, not a failure of the caller's await, and the connection's `closed` set the precedent).

## Fills: `fill`, `RelayFill`, `FillEnd`, `onFillObject`

A **fill** asks the relay again for groups a subscription missed while the subscription keeps delivering. The word is
the draft's: draft-22 replaced the joining FETCH with "fill fetch streams" (§3.4), and FILL_PARAMETERS and FILL_TIMEOUT
name the same act. The SDK uses it because the application wants the groups, and a FETCH is how they are asked for. It
hangs off the subscription, not the connection, because its group numbers are that track's and it ends with the
subscription. Not adopted: `fetch` (the mechanism, and the core's verb), `backfill` (the benchmark's word for the
agent's whole policy, not one request), `refetch`, `recover`, `join` (the draft's word for starting a subscription at
a past group).

Its objects go to `onFillObject`, not `onObject`: they come late, with groups possibly interleaved, and may repeat what
`onObject` delivered, and a decoder fed both on one callback could not tell. `RelayFill` carries `ended` and
`cancel()` with the meanings they have on a subscription: `ended` settles once and never rejects, its `FillEnd` is
data. `complete` says every group's FETCH finished, not that every object arrived, which a relay that skips objects it
no longer holds cannot promise. `failedGroups` lists every group that failed, not one, because a fill keeps going past
a failed group and each group is its own request.

## Announce readiness: `announced`

`connectRelayPublisher` announces the namespace once the first track is registered, and the relay
acknowledges an announce with nothing: the strongest fact the publisher can have is that the
NAMESPACE entry was handed to the transport on a solicitation that covers the namespace.
`announced` settles on that fact, once, with no value. The relay routes subscribes to the namespace
about a round trip later, so a subscribe that races the announce is rejected (16 `unroutable` from
moq-relay 0.15.8, 404 before) and the application retries it (see `behavior.md`); a process that
owns both sides awaits `announced` before subscribing, which removes most of that race. It stays
pending while no solicitation covers the namespace. The diagnostic is then what a write reports at
its deadline: `NAMESPACE_NOT_SOLICITED` when solicitations arrived and none covers the namespace,
`WRITE_TIMEOUT` when none arrived at all. A token that grants no publishing (a `get` claim and no
`put` claim) can never be solicited, so for it `announced` rejects at once with
`NAMESPACE_NOT_SOLICITED` (#489). The connection's closure terminates it if that comes first, as it
does `subscribed`.

It is a property awaitable like `closed` and `subscribed`; in Python a `RelayAwaitable[None]`.
Not adopted: `announce()` as an awaitable verb (announcing is part of connecting and registering,
not a step the application takes); `ready` (the connection is ready long before the announce, and
the namespace is never "ready" for a viewer the relay has not routed yet); `solicited` (the fact the
publisher observes is its own announce leaving, not the relay's request for it); resolving with the
namespace (the publisher's own, `publisher.namespace` in Python and the caller's option in
TypeScript).

## Transport errors by shape: `source`, `QuicTransportError`

A transport's stream or session failure is classified by its fields, not its class
(`spec/transport-adapter.md` TA-22): `source` is `stream` or `session`, a stream error carries the
peer's code as `streamErrorCode` / `stream_error_code` (`null` / `None` when unknown, never 0), and a
session error that reports the peer's close carries `closeCode` and `reason` / `close_code` and
`reason` (TA-24). TypeScript reads them with `isStreamError` from `@caprid/moq-core`; Python with
`is_stream_error` and `is_session_error` from `moq_core.transport`. A peer STOP_SENDING is a stream
error raised on a send stream; where it surfaces makes it a stop.

`QuicTransportError` is the exception `caprid_relay.quic` raises with that shape, the counterpart of
`@caprid/relay-quic`'s internal `NativeQuicSessionError` and the core's `MoqtStreamError` in one class:
the Python core hands its own reset reasons over (`StreamReset`, with `stream_error_code`), so it
needs no stream error class. It is private
(`caprid_relay.quic._errors`, not in `caprid_relay.quic.__all__`), as `NativeQuicSessionError` and
`@caprid/relay-websocket`'s `WebSocketSessionError` are: the shape is the contract, and a caller who
catches the class instead would be classifying by name. `QuicTransportError` replaced
`WebTransportError` and its `StreamStopped` subclass without aliases, under the policy above: the package no longer dials WebTransport (#232), so the old name was a misnomer, and the
subclass made a stop a type rather than a place. Not adopted: `TransportError`, which reads as the
`TRANSPORT_ERROR` code it is wrapped in, and a `StreamStopped` subclass kept beside the shape.

`@caprid/relay-websocket` used to export `WebSocketSessionError` and its `CloseInfo`, the one
transport that did. It dropped both without aliases, under the same policy: a caller checks `source`
and the fields, or `isStreamError`.

## The default transport factory: `webTransport()`

`webTransport()` returns the factory the TypeScript connect functions use when `createTransport` is
left out, so a caller can wrap it (#445). It is named after what it dials and returns a factory,
as `nativeQuicTransport()` and `createWebSocketTransport()` do, which leaves room for options. Its
return type is `RelayTransportFactory`, not the DOM `WebTransport`, so the package's declarations
still compile for a Node project without the DOM lib. Not adopted: `createBrowserTransport`, the
internal name it had (it dials whatever `WebTransport` the runtime has, not only a browser's);
`createWebTransportTransport` (stutters); a `browserTransport` constant (unlike the other
factories, it could not take options later). Python needs no counterpart:
`caprid_relay.quic.connect_quic` is the default `create_transport` and is already public.

## Which transport: `framing`

`framing` is the one word for which transport a connection runs on: the transport adapter
contract's word (TA-1), a factory result's field, the member every connection has, and the field
in client diagnostics (#382, #381). `@caprid/relay-websocket` used `carrier` for the same thing, as
the type `FallbackCarrier` and the getter `FallbackTransport.carrier`, and 0.6.0's client
diagnostics wrote `carrier` on the `link` and `dial` events. Two words for one value meant an
application learned both and which to read when, so `carrier` was removed with no alias. The
WebSocket package spells its two values out rather than importing `TransportFraming`, because the
SDK builds it first and depends on nothing but the core; a type test in the SDK pins the two
together. moq-core's "announce carrier", the stream a namespace solicitation keeps open, is a
different and internal term and stays.

The supervised connections expose it as a getter that reads the serving connection, not as an
observable or a status-callback argument: an application reads it inside `onStatus('live')`, as it
reads `generation`. Not adopted: `transport` (the connection's `MoqtTransport` object, which the SDK
does not expose), `carrier`, and a `RelayFraming` alias beside `TransportFraming` (a second name for
the same type).

## Typed tracks: `defineTrack`, `TypedTrack`, `PayloadCodec`, `writeValue`, `onValue`

A typed track is a track name with the codec its payloads use, defined once and shared by the publisher and its
subscribers, so the value type follows the track from the writer to the handlers:
`defineTrack(name, codec)` / `define_track(name, codec)` returns a `TypedTrack<T>` / `TypedTrack[T]`. It names a
track, not a namespace: wherever a track name goes on a live track (`registerTrack` / `register_track`, `subscribe`,
`subscribeSwitchable` / `subscribe_switchable`, `want`), a typed track goes instead, and the namespace is given beside
it as before. The track name and bytes forms are unchanged.

- `PayloadCodec<T>` / `PayloadCodec[T]` is the pair `encode(value) -> bytes` and `decode(bytes) -> value`.
  `jsonCodec(parse?)` / `json_codec(parse=None)` is the codec for UTF-8 JSON, encoded and parsed as the
  [text and JSON helpers](behavior.md#text-and-json-helpers) are, with each parsed value passed through `parse`, which
  is where a schema validator goes.
- A typed track's writer is a `TypedTrackWriter`, the track writer plus `writeValue` / `write_value`; its open groups
  are `TypedGroupWriter`s with the same method.
- The handlers of a typed subscription, switchable subscription or want are `TypedSubscriptionHandlers`,
  `TypedSwitchableHandlers` and `TypedWantHandlers`: the plain handlers plus `onValue` / `on_value` and
  `onDecodeError` / `on_decode_error`. `TypedTrack.read(object)` is the typed read everywhere else
  (`subscribeEvents` events, fill objects).
- `createDocumentService` given a `TypedTrackWriter` returns a `TypedDocumentService` (Python:
  `TypedDocumentService(writer, value)`), whose `update` takes values. `createLatestValueReader` /
  `LatestValueReader` take a `codec`. The presence helpers take a typed track as `track`.

"Typed track", not "track definition": `StoredTrackDefinition` already names a stored track's options, and a typed
track adds a type to a name rather than defining anything on the relay. "Payload codec", not "track codec": in this
SDK a codec is otherwise the media codec string a catalog carries (`avc1.…`, `opus`). `writeValue` is a method of
its own, not an overload of `write`, because a codec whose values are bytes would make `write(bytes | value)`
ambiguous. `onValue` runs after `onObject`, which keeps seeing every object.

Not adopted: `TrackDef` / `TrackCodec` (the abbreviation, and the clash above); typing the plain handlers with a
default type parameter (a value callback on a track name would compile and never run); new `subscribeEvents` event
kinds (`read()` covers them); a codec on stored tracks and served namespaces, whose objects are bytes the application
already holds.

## Names considered and left alone

- `RelayTrackOptions`, the subscribe request shape (`namespace`, `track`, `parameters`), and
  `ConnectRelayOptions`, the connection options shared by both roles: issue #72 kept the name for
  the shared shape and added the role types beside it.
- `SubscriptionEnd`'s field names `kind`, `cause`, `accepted`, `error`: plain words for a value most
  callers only log or branch on once.
- `RelayTrackWriter`, `RelayGroupWriter`, `write`, `openGroup`, `close`, `abort`: these say what
  they do.
- Everything in `@caprid/moq-core` (its `/wire` entry included) and `moq_core`: protocol vocabulary (`onOk`, `onDone`,
  `registerTrack`, `TrackBinding`) stays as the drafts and the upstream modules spell it. The
  product packages re-export the same short list of core names (the "Protocol types borrowed from
  the core" row; Python adds `Closed`, which TypeScript spells inline) and nothing else;
  `python/packages/caprid-relay/tests/test_exports.py` checks that list against `ts/src/index.ts`.

## Media format helpers

Stage 1 media format names. Python exports these from `moq_media`. TypeScript exports them from
`@caprid/moq-media`. The source-URL composer and the catalog-generation timestamp keep the
language-specific names of the original examples, and the table maps them.

| Concept | TypeScript | Python |
| --- | --- | --- |
| Video description | `VideoTrackInfo` | `VideoTrackInfo` |
| Audio description | `AudioTrackInfo`: `OpusAudioTrackInfo` (every field defaults) or `OtherAudioTrackInfo` (`codec`, `samplerate` and `channelConfig` required) | `AudioTrackInfo` (raises unless Opus or given `samplerate` and `channel_config`) |
| Data description | `DataTrackInfo` | `DataTrackInfo` |
| Video or audio entry of the catalog's media list | `MediaTrackInfo` (`{ role: 'video' \| 'audio', ... }`), `MsfCatalogInput.media` | `VideoTrackInfo \| AudioTrackInfo`, `build_msf_catalog(media=...)` |
| Render group / alternate group of a media track (msf-01 §5.2.11, §5.2.12) | `renderGroup`, `altGroup` | `render_group`, `alt_group` |
| How a video track is displayed: clockwise quarter turns, then a horizontal mirror (custom catalog fields, [media-layer.md](media-layer.md#video-orientation)) | `VideoTrackInfo.rotation`, `.flip`; `MsfVideoCatalogTrack.rotation`, `.flip` | — (not yet) |
| Catalog input | `MsfCatalogInput` | `build_msf_catalog` keyword arguments |
| Build independent catalog bytes | `buildMsfCatalog` | `build_msf_catalog` |
| Build the end-of-broadcast catalog (msf-01 §11.3) | `buildMsfEndCatalog` / `MsfEndCatalogInput` | `build_msf_end_catalog` keyword arguments |
| Read an independent catalog object's payload | `parseMsfCatalog(payload, { catalogNamespace })` | `parse_msf_catalog(payload, catalog_namespace=...)` |
| Catalog as read | `MsfCatalog` | `MsfCatalog` |
| Track description as read: one of three kinds, narrowed on `kind` | `MsfCatalogTrack` | `MsfCatalogTrack` |
| A track description as read with role `video` and a codec (`kind: 'video'`) | `MsfVideoCatalogTrack` | `MsfVideoCatalogTrack` |
| A track description as read with role `audio` and a codec (`kind: 'audio'`) | `MsfAudioCatalogTrack` | `MsfAudioCatalogTrack` |
| Any other track description as read, including a media track without a codec (`kind: 'other'`) | `MsfOtherCatalogTrack` | `MsfOtherCatalogTrack` |
| Sets of tracks a viewer picks one of | `groupMsfTracks` / `MsfTrackGroup` | `group_msf_tracks` / `MsfTrackGroup` |
| The track a newer catalog lists in place of one playing (a track replacement): a higher revision of its name first, then for a track without an `altGroup` the same role and render group | `findReplacementTrack(current, tracks)` → `MsfCatalogTrack \| undefined` | `find_replacement_track(current, tracks)` → `MsfCatalogTrack \| None` |
| Reader options | `ParseMsfCatalogOptions` | `parse_msf_catalog` keyword arguments |
| LOC track properties | `locTrackProperties` | `loc_track_properties` |
| LOC object properties from microseconds | `locProperties` / `LocPropertiesOptions` | `loc_properties` keyword arguments |
| An object's LOC Timestamp in microseconds | `locTimestampUs(properties, { trackProperties? })` (`LocTimestampOptions`) | `loc_timestamp_us(properties, *, track_properties=())` |
| The first usable LOC Timescale in a property list | `locTimescale(properties)` | `loc_timescale(properties)` |
| An object's LOC Video Config bytes | `locVideoConfig(properties)` | `loc_video_config(properties)` |
| Compose source URL | `composeMoqSource` / `ComposeMoqSourceOptions` | `compose_player_url` keyword arguments |
| Escape UTF-8 component | `encodeNameComponent` | `encode_name_component` |
| Encode namespace plus track name | `encodeNamespaceName` | `encode_namespace_name` |
| H.264 configuration record | — (Python only) | `H264Config` |
| Configuration from Annex B | — (Python only) | `H264Config.from_annexb` |
| Configuration bytes / codec string | — (Python only) | `H264Config.avcc` / `.codec` |
| Configuration's access-unit conversion | — (Python only) | `H264Config.to_avcc` |
| Split Annex B NALs | — (Python only) | `iter_annexb_nal_units` |
| NAL type | — (Python only) | `nal_unit_type` |
| Extract SPS/PPS | — (Python only) | `extract_parameter_sets` |
| Build avcC | — (Python only) | `build_avcc` |
| Codec string from avcC header | `avcCodecString` | `avc_codec_string` |
| Replace an undefined H.264 level | `correctAvcLevel(avcc, { width, height, framerate? })` | `correct_avc_level(avcc, *, width, height, framerate=None)` |
| Codec string from hvcC header | `hevcCodecString(hvcc, sampleEntry?)` | — (TypeScript only) |
| Codec string from AudioSpecificConfig | `aacCodecString` | — (TypeScript only) |
| Convert Annex B access unit | — (Python only) | `annexb_to_avcc` |

Constants use the same spelling in both languages: `LOC_DOCUMENT`, `MSF_DOCUMENT`,
`MSF_CATALOG_VERSION`, `MICROSECONDS_PER_SECOND`, `CATALOG_TRACK`, `VIDEO_TRACK`, `AUDIO_TRACK`,
`LOC_TIMESTAMP`, `LOC_TIMESCALE`, `LOC_VIDEO_CONFIG`, and `LOC_AUDIO_CONFIG`.
Python also retains the example's `TRACK_TIMESCALE_PROPERTIES` as a tuple; new code should call
`loc_track_properties()` for fresh properties.

Track fields use camelCase in TypeScript and snake_case in Python (`initData` / `init_data`,
`channelConfig` / `channel_config`, `isLive` / `is_live`, the read-only `renderGroup` / `render_group`). Catalog generation time is `generatedAt` /
`generated_at_ms`; completeness is `isComplete` / `is_complete`.

The catalog reader mirrors the builder: `parse` because it reads a document the SDK did not
produce, `Msf` because it reads msf-01's catalog, not a Relay concept. Its results are reader-side
types rather than the builder's `VideoTrackInfo` / `AudioTrackInfo` / `DataTrackInfo`, because a
read track may be any role and any packaging (moq-rs `cmaf`, `legacy`) and carries the namespace,
packaging, and live status the builder fixes. The TypeScript parser was internal as
`parseIndependentCatalog` (with `MoqCatalog` / `MoqCatalogTrack` from Video.js); those names are gone,
with no alias. The one-call media publishing handle was never built, so it has no name.

A video track's `rotation` and `flip` keep WebCodecs' names (`VideoDecoderConfig.rotation`, `.flip`)
and meaning, so a player copies them into its decoder config unchanged. This `rotation` is how a
frame is turned for display; it has nothing to do with the glossary's **Rotation**, which replaces a
supervisor's connection. Not adopted: `orientation` (EXIF's 1-8 codes, which nobody decodes into a
config), `displayMatrix` (the container's 3×3 matrix, which can say things a player cannot show),
and `mirror` (WebCodecs says `flip`).

The TypeScript-only WebCodecs helpers in `@caprid/moq-media` are `videoTrackFromDecoderConfig`
(with `VideoTrackFromDecoderConfigOptions`: `sampleEntry`),
`audioTrackFromDecoderConfig`, `chunkToLocFrame`, `LocFrame`, and `ChunkToLocFrameOptions`.
They consume standard decoder configs and native encoded video/audio chunks. The optional `@caprid/moq-mediabunny` file-input integration exports
`packetToLocFrame`, `PacketToLocFrameOptions`, `videoTrackFromInputTrack` and `audioTrackFromInputTrack`; it retains compatibility
re-exports of the config mappers and `LocFrame`.
Python keeps its PyAV Annex B conversion helpers.

## Shared timeline and playout clock

The broadcast and playout clocks of [media-layer.md](media-layer.md#shared-timeline-and-playout-clock), exported from `@caprid/moq-media` and
`moq_media`. TypeScript uses factories that return interfaces, like the rest of that package; Python
uses classes, like `CatalogService` and `FrameWriter`.

| Concept | TypeScript | Python |
| --- | --- | --- |
| The publisher's one clock for every track | `createBroadcastClock(options?)` → `BroadcastClock` (`BroadcastClockOptions`) | `BroadcastClock(now_us=None, origin_us=None, origin_epoch_us=None)` |
| The origin on the source clock | `clock.originUs` | `clock.origin_us` |
| The origin as Unix-epoch microseconds | `clock.originEpochUs` | `clock.origin_epoch_us` |
| The timeline now: Unix-epoch microseconds | `clock.now()` | `clock.now_us()` |
| Map a time on the clock's own source onto the timeline | `clock.fromSourceUs(t)` | `clock.from_source_us(t)` |
| Map a clock with another origin and rate | `clock.sourceTimeline({ toleranceUs, captureLatencyUs })` → `SourceTimeline` (`SourceTimelineOptions`) | `clock.source_timeline(tolerance_us=5_000, capture_latency_us=0)` → `SourceTimeline` |
| A device's input delay, subtracted from each timestamp | `timeline.captureLatencyUs` (settable) | `timeline.capture_latency_us` (settable) |
| A measured (source time, clock time) pair | `timeline.calibrate(s, atUs?)` → re-anchored | `timeline.calibrate(s, at_us=None)` → re-anchored |
| Source time to timestamp; current anchor | `timeline.timestampUs(s)`; `timeline.anchorSourceUs` | `timeline.timestamp_us(s)`; `timeline.anchor_source_us` |
| Anchor a sample counter | `clock.sampleTimeline(rate, { firstSampleUs })` → `SampleTimeline` (`SampleTimelineOptions`) | `clock.sample_timeline(rate, first_sample_us=None)` → `SampleTimeline` |
| Sample index to timestamp | `timeline.timestampUs(n)` | `timeline.timestamp_us(n)` |
| The player's clock | `createPlayoutClock(options?)` → `PlayoutClock` (`PlayoutClockOptions`) | `PlayoutClock(now_us=None, late_drop_us=40_000, max_video_delay_us=1_000_000, audio_timeout_us=500_000, target_latency_us=None)` |
| Audio with this timestamp is audible | `reportAudio(timestampUs, atUs?)` | `report_audio(timestamp_us, at_us=None)` |
| Audio muted or ended | `stopAudio()` | `stop_audio()` |
| When to show a video frame | `due(timestampUs)` → `PlayoutDecision` (`PlayoutWait` / `PlayoutShow` / `PlayoutDrop`) | `due(timestamp_us)` → `PlayoutDecision(action, offset_us, wait_us)` |
| Decision kinds | `action: 'wait' \| 'show' \| 'drop'` | `PlayoutAction`: `"wait"`, `"show"`, `"drop"` |
| What paces the clock | `mode`: `PlayoutMode` (`'idle'`, `'audio'`, `'wall'`) | `mode`: `PlayoutMode` |
| Position now / forget anchors | `position()`, `reset()` | `position_us()`, `reset()` |
| The broadcast's latency budget: the option, or twice the longest of the last four keyframe intervals | `targetLatencyUs` (option and property) | `target_latency_us` (option and property) |
| Report the interval between consecutive keyframes | `reportKeyframeInterval(intervalUs)` | `report_keyframe_interval(interval_us)` |
| The late-drop threshold, read back | `lateDropUs` | `late_drop_us` |
| How many times the clock was reset, so a frame reader sees the timeline change | `resets` | `resets` |
| The clock's local time source now, which a frame reader measures its waits in | `localNow()` | `local_now_us()` |
| Injected time source | `now: MicrosecondClock` | `now_us: Callable[[], int]` |

"Playout", not "playback": the clock decides when to present, and does not play anything. Python's
`now_us()` and `position_us()` carry the unit because there is no type to say it; TypeScript's
`now()` and `position()` follow `performance.now()`. The issue's `timeline: "shared"` catalog field
was not added. msf-01 defines no such field, so the builder uses msf-01's own `renderGroup`
instead.

## Media Timeline track

msf-01 §7's Media Timeline track, which maps a broadcast's media time to wall-clock time
([media-layer.md](media-layer.md#media-timeline-track)). Exported from `@caprid/moq-media` and
`moq_media`.

| Concept | TypeScript | Python |
| --- | --- | --- |
| One record: media time, location, wall-clock time | `MediaTimelineEntry { mediaTimeMs, group, object, wallclockMs }` | `MediaTimelineEntry(media_time_ms, group, object, wallclock_ms)` |
| The record for a timeline timestamp | `mediaTimelineEntry({ timestampUs, group, object?, wallclockUs? })` (`MediaTimelineEntryInput`) | `media_timeline_entry(timestamp_us, group, *, object=0, wallclock_us=None)` |
| Build a timeline object's bytes | `buildMediaTimeline(entries)` | `build_media_timeline(entries)` |
| Read a timeline object's payload | `parseMediaTimeline(payload)` | `parse_media_timeline(payload)` |
| Announce the track in the catalog | `MediaTimelineTrackInfo { name?, depends? }`, `MsfCatalogInput.mediaTimeline` | `MediaTimelineTrackInfo(name=, depends=)`, `build_msf_catalog(media_timeline=)` |
| Catalog fields as read | `MsfCatalogTrack.depends`, `.mimetype` | `MsfCatalogTrack.depends`, `.mimetype` |
| Default track name | `MEDIA_TIMELINE_TRACK` (`timeline`) | `MEDIA_TIMELINE_TRACK` |
| One broadcast's retained entries | `createMediaTimeline({ maxEntries? })` (`MediaTimelineOptions`) → `MediaTimeline` | `MediaTimeline(max_entries=512)` |
| Record a sent group's first object; the new document | `timeline.add({ timestampUs, group, object?, wallclockUs? })` → bytes | `timeline.add(timestamp_us, group, object=0, wallclock_us=None)` → bytes |
| Retained entries; their document | `timeline.entries`; `timeline.document` | `timeline.entries`; `timeline.document` |

"Wallclock" is msf-01's spelling for Unix-epoch time and appears only in the entry field that
carries it. The clock's property says `Epoch`, because `CONTEXT.md` keeps "wall clock" for the local
monotonic source. `depends` keeps msf-01's JSON name rather than Video.js's `dependencies`, like
the reader's other fields. `MediaTimeline` is the [glossary](../CONTEXT.md)'s media timeline:
"timeline" alone also names the clock's source and sample timelines. Its `add` takes what
`mediaTimelineEntry` takes, and it has no `clear()`: a supervised publisher's
next generation is a new broadcast with a new timeline. Not added: helpers for the §7.4
template, incremental documents, and a reader for MSF_COMPRESSION payloads.

## Media subscribing: `FrameSequencer`, `FrameReader`

Reading a track as frames in decode order within the playout clock's target latency; its contract is the "Media
subscribing" section of [behavior.md](behavior.md#media-subscribing). The sequencer is format-aware
and lives in `@caprid/moq-media` and `moq_media`; the reader is transport glue and lives in
`@caprid/relay/media` and `caprid_relay.media`, which do not depend on the format packages, so it takes the
sequencer as an argument.

| Concept | TypeScript | Python |
| --- | --- | --- |
| One track's ordering and deadlines | `createFrameSequencer({ clock, grouping?, trackProperties? })` → `FrameSequencer` (`FrameSequencerOptions`: `KeyframeGroupingSequencerOptions`, the default, or `FrameGroupingSequencerOptions` with `grouping: 'frame'`; both extend `FrameSequencerBaseOptions`) | `FrameSequencer(clock, grouping="keyframe", track_properties=())` |
| Feed it a subscription's events | `object(o)`, `groupEnded(id)`, `groupReset(id)`, `restart()`, `trackProperties` | `object(o)`, `group_ended(id)`, `group_reset(id)`, `restart()`, `track_properties` |
| Take the ready frames and the next wait | `poll(maxFrames?)` → `SequencerPoll { frames, waitUs }` | `poll(max_frames=None)` → `SequencerPoll(frames, wait_us)` |
| One frame in decode order | `SequencedFrame { groupId, objectId, timestampUs, key, payload, properties, discontinuity?, missingGroups? }` | `SequencedFrame(group_id, object_id, timestamp_us, key, payload, properties, discontinuity)` |
| Groups of which nothing was delivered before this frame | `missingGroups`: `MissingGroups { firstGroupId, lastGroupId }`, inclusive | not yet (TypeScript only) |
| One track's delivery policy | `catchUpAfterUs` on either grouping's options, a number or `(targetLatencyUs) => number` read while judging a late streak; `lateDropUs` and `reorderWindowUs` on `FrameGroupingSequencerOptions` only | not yet (TypeScript only) |
| Hold early frames and release each at its timestamp, off unless used | `timestampPlayout: true` or `TimestampPlayoutOptions { horizonUs?, leadUs? }` on `FrameGroupingSequencerOptions` (frame grouping only; `leadUs` a number or a function read at every poll) | — |
| The sequencer asks for its subscription to be replaced | `SequencerPoll.catchUp`; the reader's `onCatchUp()` on `FrameReaderOptions` | not yet (TypeScript only) |
| Why this frame does not follow the last one decoded (video decodes again from a keyframe; the audio player keeps its decoder through a gap of up to 1 s) | `FrameDiscontinuity`: `'gap'`, `'resync'`, `'restart'` | `FrameDiscontinuity`: `"gap"`, `"resync"`, `"restart"` |
| Counters | `stats`: `FrameSequencerStats { delivered, late, behind, skippedGroups, resyncs, untimed, early }` | `stats`: `FrameSequencerStats(delivered, late, behind, skipped_groups, resyncs, untimed)` |
| A media track's subscriber priority, as subscription parameters | `mediaSubscribeParameters(kind, overrides?)` → `MessageParameters` (`MediaKind`) | `media_subscribe_parameters(kind, overrides=None)` → `MessageParameters` (`MediaKind`) |
| A subscription's or a want's handlers that read frames | `createFrameReader(sequencer, { onFrame })` → `FrameReader` (`FrameReaderOptions`); spread into `subscribe` or `want` handlers | `FrameReader(sequencer)`; `subscription_handlers(on_error=, on_publisher_done=)`, `want_handlers(...)`; `async for frame in reader` |
| What a reader drives | `FrameReaderSequencer<F>` | `FrameReaderSequencer`, `FrameReaderPoll` (protocols) |
| Stop reading | `reader.close()` | `reader.close()`, `reader.closed` |

"Sequencer", not "reorderer" or "jitter buffer": it puts frames in decode order and decides what is
too late, but holds nothing for smoothing, which the audio player's jitter buffer does. "Reader"
pairs with the frame writer. "Target latency" follows msf-01's catalog field in name only: msf-01
§5.2.8 measures end-to-end wall-clock latency, while this budget is how far behind the playout
position a frame may still be delivered, so the catalog field is not read. Not adopted: `targetLatencyMs` (every clock option
is in microseconds); the reader taking the clock and grouping itself (the product package cannot
import the format package).

"Catch-up", not "skip", "flush" or "resync": a resync re-anchors the clock on late frames and keeps
the delay, while a catch-up replaces the subscription so the delay goes away. It is a want's restart
(CONTEXT.md) the application asks for, so it reports through `onRestarted`. "Reorder window", not
"jitter buffer" (the audio path's smoothing) or "deadline" (one frame's): it is how long newer frames
wait for an earlier group. `lateDropUs` on the sequencer keeps the clock option's name because it is
the same limit, for one track. `missingGroups` names groups, not frames, because a group ID is what
a relay can be asked about.

`mediaSubscribeParameters` says what it returns, like `mediaTrackProperties`: the `parameters` that
`subscribe`, `want` and `switchTo` take, so it pairs with the publisher's helper and lives beside it
in `@caprid/relay/media` and `caprid_relay.media`. It takes the whole parameters as
overrides rather than a `subscriberPriority` option, so a viewer adds a location filter without
spreading two objects. Not adopted: reading the publisher's `0x0E` from SUBSCRIBE_OK (the priority
is chosen before SUBSCRIBE, and changing it later ends the subscription on moq-relay); a default
inside `subscribe` (the product package knows nothing about media kinds); documentation alone
(nothing in the media tier would point a viewer at the one priority the relay acts on).

## Audio playout: `createAudioPlayer`, `AudioPlayerInput`

A headless player for decoded audio: WebCodecs decoding, an adaptive jitter buffer in an
`AudioWorklet`, a mix, and reports to the playout clock; its design is in
[media-layer.md](media-layer.md#audio-player). TypeScript only, in `@caprid/moq-media`: a Python bot has
no output device. It takes frames, not a subscription, so a frame reader's `onFrame` feeds it and
the format package still does not depend on the product package.

| Concept | TypeScript | Python |
| --- | --- | --- |
| One player per `AudioContext` | `await createAudioPlayer({ context })` → `AudioPlayer` (`AudioPlayerOptions`) | — |
| Load what a player waits for ahead of it, both at once | `await warmAudioPlayer(context, { lossConcealment? })` (`WarmAudioPlayerOptions`) | — |
| When a join's steps happened | `input.joinPhases`: `AudioInputJoinPhases { addedUs, firstPushUs, firstDecodedUs, firstPlayUs, firstAudibleUs }`; `player.joinPhases`: `AudioPlayerJoinPhases { workletLoadedUs, opusLoadedUs }` | — |
| Frames kept for a consumer not ready yet, passed on in order | `createFrameHold()` → `FrameHold { push(frame), release(consumer), clear(), isReleased, stats }` (`FrameHoldStats { held, maxHeld, released }`) | — |
| The mix, which the application routes | `player.output` (the context's own gain node type) | — |
| Delay after the output that the context does not report | `player.outputDelayUs` (settable) | — |
| One track's playback, usually one speaker | `player.addInput({ clock, decoderConfig, gain, playbackRate, jitterTargetUs, minJitterTargetUs, maxJitterTargetUs, trimLatency, onError, onCutHeard })` → `AudioPlayerInput` (`AudioInputOptions`); `player.inputs` | — |
| What an input calls on its clock; a `PlayoutClock` qualifies | `AudioInputClock { targetLatencyUs, localNow(), reportAudio(timestampUs, atUs, stats), stopAudio() }` | — |
| Hand it a frame in decode order | `input.push(frame)` (`AudioPlayerFrame`: `timestampUs`, `payload`, `discontinuity?`; a `SequencedFrame` qualifies) | — |
| Drop received audio in a timeline range | `input.cut({ fromUs?, untilUs? })` (`AudioCutRange`, which a parsed `Interrupt` is); `cut()` drops everything held | — |
| How far ahead of the clock an input wants frames: a timestamp-playout sequencer's lead | `input.playoutLeadUs` (output delay plus jitter target) | — |
| When the latest cut is heard at the speaker | `input.stats.cutHeardAtUs`; `onCutHeard(atUs)` on `AudioInputOptions` | — |
| Per-input gain; stop | `input.gain`; `input.remove()`, `input.removed`; `player.close()` | — |
| Held audio played per output frame, 0.5 to 2 | `input.playbackRate` (settable) | — |
| Counters and buffer state | `input.stats`: `AudioInputStats { decoded, late, decoderResets, errors, underruns, playing, playStarts, heldUntilUs, dryAtUs, bufferedUs, jitterTargetUs, trimmedUs, concealedUs, synthesizedUs, recoveredUs, cutUs, cutHeardAtUs, reports }` | — |
| What the player needs of Web Audio | `AudioPlayerContext`, `AudioPlayerNode`, `AudioPlayerGainNode` | — |
| A catalog audio track's decoder config | `audioDecoderConfigFromTrack(track)` | — |
| Whether the jitter buffer drops held audio to shed latency, or holds it (default by codec) | `trimLatency` on `AudioInputOptions` | — |
| A codec's playout defaults: the jitter buffer's, and the frame sequencer's reorder window | `audioPlayoutDefaults(codec)` → `AudioPlayoutDefaults { jitterTargetUs, minJitterTargetUs, maxJitterTargetUs, trimLatency, reorderWindowUs }` | — |
| An Opus packet's duration from its TOC byte | `opusPacketDurationUs(packet)` | `opus_packet_duration_us(packet)` (`moq_media`; see below) |
| The target latency for a broadcast with no video | `AUDIO_ONLY_TARGET_LATENCY_US` (500,000) | `AUDIO_ONLY_TARGET_LATENCY_US` (500,000; `moq_media`), passed as `PlayoutClock(target_latency_us=...)` |
| Play a node where Chromium's echo canceller hears it | `await createEchoCancellationLoopback(context, node, { sinkId, timeoutMs })` → `EchoCancellationLoopback { setSinkId, close }` (`EchoCancellationContext`, `EchoCancellationLoopbackOptions`) | — |
| When a context renders, on `performance.now()`'s clock | `createRenderClock({ windowUs })` → `RenderClock { observe, best, renderedAtUs }` (`RenderClockOptions`, `RenderObservation`) | — |

"Input", not the issue's "source": `composeMoqSource`, `MoqTrackSource` and the clock's source
timeline already use "source", and a mixer's inputs are what this is. "Jitter buffer" is the
[glossary](../CONTEXT.md)'s name for what the audio path holds for smoothing, which the frame
reader does not; its options and counters say `jitterTarget` so they do not read as the clock's
target latency. "Cut", not "flush" or "interrupt": it names a timeline range dropped
(an interruption is one use), and
`flush` reads as WebCodecs' "finish pending work". "Loopback" is the word
[media-layer.md](media-layer.md#playout-clock-player) already uses for the WebRTC path. The render
clock moved here from the WebCodecs example, which still re-exports it. Not adopted from
issue #314: `addSource(frameReader, …)` (the format package cannot take a frame reader), a player
method for the loopback (it is a function over any node, so the v10 renderer can use it too), and a
`createPlayoutClock({ audioOnly: true })` preset or an automatic audio-only default (the clock is
pinned by shared vectors in both SDKs; the constant changes nothing for Python). `watchBroadcast`
applies the constant itself, from the catalog.

`playbackRate` is Web Audio's and `HTMLMediaElement`'s name for the same ratio; the Video.js renderer applied its
latency nudges to `AudioBufferSourceNode.playbackRate` before it used the player. `AudioInputClock`
names the members the input calls, rather than `Pick<PlayoutClock, …>`, because its `reportAudio`
takes a third argument that `PlayoutClock` does not: the input's stats, refreshed with the report.
Issue #329 asked for `{ playStarts }` there; the whole stats object also gives a clock `dryAtUs` and
`heldUntilUs` as of that report without a reference to the input, which a clock created before
`addInput` does not have. `PlayoutClock` stays as it is, pinned by the shared vectors, and still
qualifies, since a function that ignores an argument is assignable. `playStarts`, not `reports`
bumped per start: `reports` counts reports, and two meanings in one counter would make both harder
to read. `dryAtUs` and `heldUntilUs` are timeline timestamps, so they end in `Us` like `fromUs` and
`untilUs`.

## Audio processing: `createAudioProcessor`, `AudioProcessingEngine`

Microphone audio run through a pluggable engine (neural noise suppression, echo cancellation) in an
`AudioWorklet` before it is encoded; its design is in
[media-layer.md](media-layer.md#audio-processing). TypeScript only, in `@caprid/moq-media`. The
engines' WebAssembly is the application's to install and serve: the format package depends on the
core only. The sonora echo canceller's WebAssembly is embedded, behind a dynamic import.

| Concept | TypeScript | Python |
| --- | --- | --- |
| One processor per microphone path | `await createAudioProcessor<Node>(context, { engines, mode, onstats, reportIntervalMs })` → `AudioProcessor { node, mode, modes, setMode(mode), stats, latencyUs, close() }` (`AudioProcessorOptions`, `AudioProcessingContext`) | — |
| The mode that runs no engine | `AUDIO_PROCESSING_OFF` (`'off'`) | — |
| The node's input for the far-end audio an echo canceller removes | `AUDIO_PROCESSOR_REFERENCE_INPUT` (1): `player.output.connect(processor.node, 0, AUDIO_PROCESSOR_REFERENCE_INPUT)` | — |
| Where it stands | `processor.stats`: `AudioProcessorStats { mode, state, latencyUs, renderedUs, processedUs, blocks, referenceUs, processingMsP95, processingMsMax, load, timing, overruns, error, reports }`; `AudioProcessorState` (`off`, `loading`, `active`, `failed`) | — |
| An algorithm it can run | `AudioProcessingEngine { id, kind, usesReference, kernelSource, load() }` → `AudioEngineAssets { wasm?, options? }` | — |
| What runs in the worklet | `AudioKernelFactory(init: AudioKernelInit { sampleRate, module, options })` → `AudioKernel { frameSize, latencyFrames, process(input, reference, output), destroy?() }` | — |
| An engine by what it does, running today's recommended algorithm | `noiseSuppressionEngine({ wasm, id? })` (mode `noise-suppression`, `NoiseSuppressionEngineOptions`); `echoCancellationEngine({ id? })` (mode `echo-cancellation`, `EchoCancellationEngineOptions`) | — |
| AEC3 echo cancellation (sonora) | `sonoraEngine({ id?, noiseSuppression?, gainControl? })` (`SonoraEngineOptions`) | — |
| GTCRN noise suppression | `gtcrnEngine({ wasm, id? })` (`GtcrnEngineOptions`, `GtcrnWasmSource`); `GTCRN_WASM_VERSION` (`'0.0.3'`, the `@sapphi-red/gtcrn-wasm` release it adapts) | — |

"Processor", not "filter" or "effect": it is the `AudioWorkletProcessor` that runs the engine, and it
is not always a filter (an echo canceller reads a second input). "Engine" is the algorithm, "kernel"
one instance of it in the worklet, as a WebAssembly module and its instance. "Mode", not "engine",
for what `setMode` takes, because `off` is a mode and no engine. `latencyUs` is the delay the
processor adds, which the application adds to the source timeline's `captureLatencyUs`. `load` is
a share of a core (0.02 is 2 %), not milliseconds. "Reference" is AEC3's and the WebRTC audio
processing module's word for the far-end signal. `noiseSuppressionEngine` and `echoCancellationEngine`
name the job, for an application that does not know GTCRN or AEC3; `gtcrnEngine` and `sonoraEngine` name
the algorithm, for one that needs that algorithm, and the job-named ones can move to a better algorithm
without a rename.

## Video playout: `createVideoPlayer`

A headless player for one video track. It decodes with WebCodecs and hands each decoded frame to a
render callback when the playout clock says it is due. Its design is in
[media-layer.md](media-layer.md#video-player). TypeScript only, in `@caprid/moq-media`, as the audio
player is, since a Python process has no display. It takes frames, not a subscription, so a frame
reader's `onFrame` feeds it.

| Concept | TypeScript | Python |
| --- | --- | --- |
| Play one video track on the playout clock | `createVideoPlayer({ clock, decoderConfig, render, onError })` → `VideoPlayer` (`VideoPlayerOptions`) | — |
| What the player calls on its clock; a `PlayoutClock` qualifies | `VideoPlayerClock` (the clock's `due` and `localNow`) | — |
| Hand it a frame in decode order | `player.push(frame)` (`VideoPlayerFrame`: `timestampUs`, `payload`, `key`, `discontinuity?`; a `SequencedFrame` qualifies) | — |
| Show a decoded frame, borrowed until the callback returns | `render(frame)` on `VideoPlayerOptions` | — |
| Decode with another config from the next keyframe | `player.configure(decoderConfig)` | — |
| Replace the timeline now, as a `restart` frame would | `player.reset()` | — |
| Counters | `player.stats`: `VideoPlayerStats { decoded, shown, dropped, skipped, decoderResets, errors, queued, lastOffsetUs }` | — |
| When a join's steps happened | `player.joinPhases`: `VideoPlayerJoinPhases { createdUs, firstPushUs, firstDecodedUs, firstShownUs }` | — |
| Stop | `player.close()`, `player.closed` | — |
| Draw frames onto a canvas | `canvasRenderer(canvas)` (`VideoCanvas`, which an `HTMLCanvasElement` or an `OffscreenCanvas` is) | — |
| A catalog video track's decoder config | `videoDecoderConfigFromTrack(track)` | — |

It is a "player", as for audio, because it decodes and presents. A video track has one decoder, so
there are no inputs. The callback is `render`, not `sink` or `onFrame`. `onFrame` is the frame reader's callback for
encoded frames, and `render` names what the callback does with a decoded one. `shown` and `dropped`
follow the clock's `show` and `drop` decisions, and `lastOffsetUs` is the `offsetUs` of the last
`show`. `skipped` is its own counter because it needs a different fix from `dropped`. `configure`
is WebCodecs' word for the same change on a decoder. `VideoCanvas` names the two members
`canvasRenderer` uses, as `AudioPlayerContext` does for Web Audio, so the package builds against the
WebWorker library with no DOM types. `VideoPlayerClock` is `Pick<PlayoutClock, …>` rather than its
own interface, unlike `AudioInputClock`, because the player calls the clock exactly as a
`PlayoutClock` takes it. Not adopted: a canvas in the options instead of `render` (a sink that is not
a canvas would still need the callback, and `canvasRenderer` gives the canvas case one line); and a
worker message bridge (the player runs in a worker as it is, and what crosses to the worker is the
application's choice).

## Interrupts: `INTERRUPT_TRACK`, `buildInterrupt`, `parseInterrupt`

The talker's side of a cut: one
message on a data track that tells listeners to drop audio they already hold. Its design is in
[media-layer.md](media-layer.md#interrupt-track). Both format packages.

| Concept | TypeScript | Python |
| --- | --- | --- |
| The interrupt track's default name | `INTERRUPT_TRACK` (`'interrupt'`) | `INTERRUPT_TRACK` (`"interrupt"`) |
| One interrupt | `Interrupt { track, fromUs?, untilUs }`, an `AudioCutRange` as it is | `Interrupt(track=, until_us=, from_us=None)` |
| Build an interrupt object's payload | `buildInterrupt({ track?, fromUs?, untilUs })` (`InterruptInput`) | `build_interrupt(*, until_us, from_us=None, track=AUDIO_TRACK)` |
| Read one | `parseInterrupt(payload)` | `parse_interrupt(payload)` |
| Hear about an applied interrupt in the example's listener | `listenAudio(..., { onInterrupt })` (example code) | — |
| Publish a microphone with no video, as a voice participant | `publishBroadcast(publisher, { audio })` (`@caprid/relay-browser`) | — |
| Talk to a bot: publish the microphone, play the bot, cut on its interrupts | `talkToBot(publisher, subscriber, { botNamespace, context, microphone, onInterrupt })` (example code) | — |
| A bot that answers after a pause and interrupts itself when talked over | — | `run_bot(publisher, subscriber, user_namespace=, bot_namespace=, respond=, gate=)`, with `Respond`, `Utterance` and `EnergyGate` (example code) |

"Interrupt" is the talker's act, as the [glossary](../CONTEXT.md)'s entry for a cut already said;
the listener's response stays `cut`. It is not the frame writer's "interruption" (a failure that
resets a group) or its `'interrupted'` outcome, which concern a publisher's own writes. Not adopted:
"flush" (issue #320's word, which reads as WebCodecs' "finish pending work" and as the player's
drop-everything), "barge-in" (one cause, the user talking over a bot, not the message), and a
`seq` field (an interrupt only drops audio before its `untilUs`, so order does not matter; see
media-layer.md). The JSON fields are `fromUs` and `untilUs` in both languages, the names
`AudioCutRange` already uses, so a TypeScript listener passes a parsed interrupt to `cut` unchanged.
No player method takes interrupts: an input does not know its track's name, and the one line that
matches them belongs to the listener.

## Transcripts: `TRANSCRIPT_TRACK`, `buildTranscriptSegment`, `Transcript`

The text of a talker's audio, placed on its timeline. Its design is in
[media-layer.md](media-layer.md#transcript-track). Both format packages.

| Concept | TypeScript | Python |
| --- | --- | --- |
| The transcript track's default name | `TRANSCRIPT_TRACK` (`'transcript'`) | `TRANSCRIPT_TRACK` (`"transcript"`) |
| One version of a segment | `TranscriptSegment { seq, track, fromUs, untilUs?, text, final }` | `TranscriptSegment(seq=, track=, from_us=, until_us=None, text=, final=False)` |
| Build a segment object's payload | `buildTranscriptSegment({ seq, track?, fromUs, untilUs?, text, final? })` (`TranscriptSegmentInput`: `InterimTranscriptSegmentInput`, or `EndedTranscriptSegmentInput` with `untilUs`, which a final segment needs; both extend `TranscriptSegmentInputBase`) | `build_transcript_segment(*, seq, from_us, text, until_us=None, final=False, track=AUDIO_TRACK)` (overloaded: `until_us` required when `final` may be `True`) |
| Read one | `parseTranscriptSegment(payload)` | `parse_transcript_segment(payload)` |
| A listener's transcript of one audio track | `createTranscript()` → `Transcript` | `Transcript()` |
| Keep a segment's version | `transcript.apply(segment)` → `boolean` | `transcript.apply(segment)` → `bool` |
| Retract what an interrupt cut, at the playout position | `transcript.cut(interrupt, clock.position())` (`TranscriptCutRange`) | `transcript.cut(until_us=, from_us=None, position_us=clock.position_us)` |
| What has been said by a position; everything held | `transcript.linesAt(positionUs)`; `transcript.lines` → `TranscriptLine[]` | `transcript.lines_at(position_us)`; `transcript.lines` → `list[TranscriptLine]` |
| A segment as held, and whether an interrupt cut it | `TranscriptLine` (a `TranscriptSegment` with `cut`) | `TranscriptLine(..., cut=)` |
| Keep the bot's transcript in the example's listener | `listenAudio(..., { onTranscript })`, `listener.transcript` (example code) | — |
| Give a reply's text to the example bot | — | `Respond` yields `str` before the audio it is the text of (example code) |

"Segment", as captioning and STT services name a timed piece of text, and "final", the issue's word
and theirs, for the last version. "Line" is a segment as a listener holds and shows it. "Cut", the
audio player's word, for what an interrupt does to it. `seq` names a segment, so its versions find
each other; it is not an order across segments, which the timeline gives. Not adopted: "caption"
(a rendering, and WebVTT's word), "utterance" (the example bot's word for what the user said),
`isFinal` (the wire's other fields have no `is`), a separate retraction message (the interrupt
already says what was cut), and a player method (the transcript is text, not audio).

## Opus encoding: `OpusEncoder`, `OpusDecoder`

PCM to Opus and back for a server-side talker such as a voice bot. Python only, in `moq_media.opus`,
on PyAV's libopus and installed with the `opus` extra (`caprid-moq-media[opus]`, [ADR 0006](../docs/adr/0006-opus-codec-behind-an-extra.md)).
A browser has WebCodecs' `AudioEncoder` and `AudioDecoder`, which the TypeScript helpers already
take.

| Concept | TypeScript | Python |
| --- | --- | --- |
| Encode s16 PCM, or a PyAV frame, into 20 ms packets on the broadcast timeline | — (WebCodecs `AudioEncoder`) | `OpusEncoder(input_rate=48_000, input_channels=1, channels=1, bitrate=32_000, application="voip")`; `encoder.encode(pcm, timestamp_us=...)` → `list[OpusPacket]` |
| libopus tuning | — | `OpusApplication` (`"voip"`, `"audio"`, `"lowdelay"`) |
| End a run of audio, such as an utterance | — | `encoder.flush()` → `list[OpusPacket]` |
| Where the next sample lands, or nothing between runs | — | `encoder.next_timestamp_us` |
| One encoded packet, which a frame writer takes as a frame | — (WebCodecs `EncodedAudioChunk`) | `OpusPacket(timestamp_us, payload, duration_us)`, with `key`, `discontinuity` and LOC `properties` |
| Decode packets into s16 PCM at a chosen rate | — (WebCodecs `AudioDecoder`) | `OpusDecoder(rate=48_000, channels=1)`; `decoder.decode(payload)` → `bytes`; `decoder.reset()` |
| An Opus packet's duration from its TOC byte | `opusPacketDurationUs(packet)` | `opus_packet_duration_us(packet)` (`moq_media`, no PyAV) |
| Opus's decode rate; the encoder's frame length | — | `OPUS_SAMPLE_RATE` (48,000), `OPUS_FRAME_US` (20,000) (`moq_media`) |

"Run", not "utterance" or "segment": the encoder knows only contiguous audio, and a bot's utterance
is one use. A run's first `encode` takes the timeline timestamp and later calls continue by sample
count, because a timestamp per call from a clock that drifts against the sample rate would gap or
overlap packets. `flush` follows PyAV's and libavcodec's drain, which is what it does to the
encoder; it is not the audio player's `cut`, which drops what a listener holds. "Packet" is RFC
6716's word for what one Opus encode produces, and keeps clear of the frame writer's `Frame`.
The decoder returns bytes and no timestamps: the caller has each frame's timestamp, and
a resampler's output length varies from packet to packet.

## Media publishing: `FrameWriter`, `CatalogService`, `mediaTrackProperties`

The media publishing policy the Video.js example proved, lifted into each product package
(for Python as `caprid_relay.media`,
for TypeScript as the
`@caprid/relay/media` subpath); its contract is the "Media publishing" section of
[behavior.md](behavior.md#media-publishing). Neither root package exports these names; the
`media` exports are pinned by `python/packages/caprid-relay/tests/test_exports.py` and by the
TypeScript package's export test. TypeScript uses factories that return interfaces, like
`@caprid/moq-media`; Python uses classes.

| Concept | TypeScript | Python |
| --- | --- | --- |
| Serve a state-shaped track: send its document on every relay subscription | `createCatalogService(track, document, { retryDelayMs })` → `CatalogService` (`CatalogServiceOptions`; default 1000) | `CatalogService(track, document, retry_delay=1.0)` |
| Build each relay subscription's document from the namespace its group goes out on, given as a service's `document` or to `update` | `DocumentBuilder`: `(namespace: readonly string[]) => ArrayBufferView` | `DocumentBuilder`: `Callable[[tuple[str, ...]], bytes]` |
| Run the service until cancelled or the track ends | `await service.serve({ signal })` (`ServeOptions`) | `await service.serve()` |
| Documents accepted, and failures that were retried | `service.sends`, `service.failures` | `service.sends`, `service.failures` |
| Serve a state-shaped track whose document the application replaces | `createDocumentService(track, document?, { retryDelayMs })` → `DocumentService` (`DocumentServiceOptions`); `serve`, `sends`, `failures` as above | `DocumentService(track, document=None, retry_delay=1.0)`; `serve()`, `sends`, `failures` as above |
| Replace the document and send it while the relay is subscribed; the latest | `service.update(document)`; `service.document` | `service.update(document)`; `service.document` |
| A track the publisher replaces mid-stream, listed in the catalog in the old one's place | `createReplaceableTrack(publisher, { track, catalog: { service, build }, name?, trackProperties?, writeTimeoutMs?, writer?, demandWaitMs? })` → `ReplaceableTrack { track, replacements, closed, write(frame), replace(), close() }` (`ReplaceableTrackOptions`, `ReplaceableTrackCatalog`); `replace()` → `TrackReplacement { from, to, replacements }` | `ReplaceableTrack(publisher, *, track, catalog_service, build_catalog, name=None, track_properties=None, write_timeout=None, writer_options=None, demand_wait=2.0)`: `track`, `replacements`, `closed`, `await write(frame)`, `await replace()` → `TrackReplacement(from_track, to_track, replacements)`, `await close()` |
| Map encoded frames onto a track's groups | `createFrameWriter(track, { grouping, groupDurationUs, stale, maxBacklog, onKeyframeNeeded })` → `FrameWriter` (`FrameWriterOptions`); `grouping` defaults to `'auto'`, for video and audio; `'keyframe'`; `'duration'`, best for audio; `'frame'` for one group per frame, for low-rate values and never media (`FrameGrouping`) | `FrameWriter(track, grouping="auto", group_duration_us=None, stale=None, max_backlog=None, on_keyframe_needed=None)`; `grouping` also `"keyframe"`; `"duration"`, best for audio; `"frame"` for one group per frame, for low-rate values and never media |
| The code of the warning a writer gives for one group per frame at a media rate | `CAPRID_RELAY_FRAME_GROUPING_RATE`, on `process.emitWarning` or `console.warn` | `RuntimeWarning` whose message starts with `CAPRID_RELAY_FRAME_GROUPING_RATE` |
| A duration group's default length, in microseconds (100 ms) | `DEFAULT_GROUP_DURATION_US` | `DEFAULT_GROUP_DURATION_US` |
| Send one frame if the relay wants it | `writer.write(frame)` → `Promise<FrameOutcome>`, callable without awaiting | `await writer.write(frame)` returns a `FrameOutcome`; concurrent calls are served in order |
| What became of a frame | `FrameOutcome { kind, error?, groupId?, namespace? }`, `kind` a `FrameOutcomeKind`: `'sent'`, `'skipped'`, `'stale'`, `'dropped'`, `'interrupted'`, `'ended'`; `namespace` set when the frame opened its group | `FrameOutcome` with `kind` (a `FrameOutcomeKind`: `sent`, `skipped`, `stale`, `dropped`, `interrupted`, `ended`), `error`, `group_id`, `namespace` (`None` unless the frame opened its group) |
| One encoded frame as the writer sees it | `Frame { payload, key, properties?, discontinuity?, timestampUs? }`; `@caprid/moq-media`'s `LocFrame` qualifies. Only diagnostics read `timestampUs`, falling back to the LOC Timestamp in `properties` | `Frame`, a protocol: `payload`, `key`, `properties`, `discontinuity`; diagnostics also read a `timestamp_us` attribute when the frame has one, else the LOC Timestamp in `properties` |
| Frames waiting behind the one being written; their bound | `writer.backlog`; `maxBacklog` (default 8 under keyframe grouping, and auto grouping once given a delta; none otherwise) | `writer.backlog`; `max_backlog` (same defaults) |
| The next frame sent must be a keyframe; told on each entry | `writer.keyframeNeeded`; `onKeyframeNeeded()` | `writer.keyframe_needed`; `on_keyframe_needed()` |
| FIN the open group and refuse further frames | `await writer.close()` | `await writer.close()` |
| A subscription's or a want's handlers that deliver only the newest value of a latest-wins track | `createLatestValueReader({ onValue, late?, onCatchUp? })` → `LatestValueReader` (`LatestValueReaderOptions`); spread into `subscribe` or `want` handlers | `LatestValueReader(on_value, *, late=None, on_catch_up=None)`; `subscription_handlers(on_error=, on_publisher_done=)`, `want_handlers(...)` |
| What a latest-value reader dropped and delivered | `reader.stats`: `LatestValueStats { delivered, superseded, late, catchUps }` | `reader.stats`: `LatestValueStats(delivered, superseded, late, catch_ups)` |
| A media track's default delivery timeout and publisher priority, as track properties | `mediaTrackProperties('video', { keyframeIntervalUs, targetLatencyUs?, subgroupTimeoutUs?, publisherPriority? })` (`VideoTrackPropertiesOptions`), `mediaTrackProperties('audio', { subgroupTimeoutUs?, publisherPriority? })` (`AudioTrackPropertiesOptions`); `MediaKind`: `'audio'`, `'video'`; `MediaTrackPropertiesOptions`, either options type, both extending `MediaTrackPropertiesBaseOptions` | `media_track_properties("video", *, keyframe_interval_us, target_latency_us=None, subgroup_timeout_us=None, publisher_priority=None)`, `media_track_properties("audio", *, subgroup_timeout_us=None, publisher_priority=None)` (overloads; `MediaKind`) |
| The writer ended, and how | `writer.closed`, `writer.ended` | `writer.closed`, `writer.ended` |
| Groups opened and objects accepted | `writer.groups`, `writer.objects` | `writer.groups`, `writer.objects` |

`FrameWriter.write` keeps the SDK's one verb for sending bytes, one tier above
`RelayTrackWriter.write`: it sends when the relay wants the frame, and its return value is what
says this write can decline (skip, drop, report) instead of waiting for demand or raising. The
failures it reports are data because an encoder loop keeps producing after any of them; catching an
exception per frame would be the caller's whole loop.

We chose `DocumentBuilder` over `DocumentFactory` or a `perSubscription` option because the
function builds bytes, as `buildMsfCatalog` does, and the services distinguish it from bytes by
type, so neither service grows a second argument or option. It takes the namespace alone, which is
the only fact a subscription's document depends on. We chose `namespace` over `generation` on a
group and on a frame outcome because a plain publisher has no generation and under
`generations: false` every generation serves the root, while the namespace is what a catalog names
in every case.

`Frame` is a protocol, not a class. The application's own encoded-sample type qualifies once it
carries the frame's object properties, so nothing is converted between the encoder and the writer.

`dropped` is not `stale`: a drop says the transport fell behind, while staleness is the application's
own clock. "Backlog", not "queue": the writer queues nothing it would rather send late, and its
bound is what it drops at. "Keyframe needed", not "keyframe request": NEW_GROUP_REQUEST is the
relay's request, which the SDKs do not send.

Not adopted: `createMediaSink`
and `push()` (the frame writer already is that concept, and `write` is the SDK's one verb for
sending); `sink.hasDemand` (the track has it, and its `demandChanges()`); `sink.attach(writer)` (a
supervised publisher's writers outlive its generations, and a move to a new one is a demand change);
`maxQueue` (the bound is the backlog's).

`mediaTrackProperties` says what it returns, like `locTrackProperties`, and what it is for: the
media tier's part of a media track's properties. "Target latency" is the reader's name for the same
budget, so one setting reads the same on
both sides. Not adopted: a `timescale` option returning the LOC Timescale too (the product package
does not depend on `@caprid/moq-media`, so the caller adds `locTrackProperties()`); an option on
`registerTrack` (it knows nothing about media); an option on the frame writer (it receives a track
already registered, and an object-level `0x06` reaches viewers as a Timestamp); `deliveryTimeoutMs`
(media durations are microseconds, and the budget is what the application knows); an object
timeout (see behavior.md).

`publisherPriority` is draft-22's name for what `0x0E` carries (Default Publisher Priority), so it
reads as the protocol value it sets, not as a scheduling promise: on moq-relay 0.17 only the
viewer's subscriber priority orders delivery, which
`mediaSubscribeParameters` sets.

Not adopted: `FramePublisher.publish()` ("publisher" is the connection role, and `publish()` was
already rejected as the name of a step that does not send); `MediaTrackWriter.write_frame()`
(redundant on a type named for frames); an events iterator for the catalog service (two counters
answer what the example's `finished` line asks); exceptions for interrupted and ended frames (see
above); `update()` on `CatalogService` (its document is fixed, and the media timeline, which
changes, gets `DocumentService` instead of a mode).

"Latest-value reader" pairs with the frame reader and with the document service it reads. The
publisher sends the latest value, and the reader delivers it. "Superseded", not "stale" or "old",
because a newer value was already judged, whatever its age. The predicate is `late`, as in the
sequencer's late drop, because the value arrived too late to act on. Not adopted: `maxAge` (the MoQ Timestamp
extension's subscription parameter, which a relay acts on); `stale` (a want's `staleAfterMs` is
silence, not lateness); the reader calling `catchUp` itself (it would need the subscriber and the
key, and a plain subscription has no catch-up, so `onCatchUp` stays the application's, as on a frame
reader).

## Presence: `publishPresence`, `createPresenceView`, `PRESENCE_TRACK`

The [presence track](media-layer.md#presence-track) convention and its TypeScript helpers in
`@caprid/relay/media` ([issue #422](https://github.com/muxinc/relay-sdks/issues/422)). Presence is
the per-participant document that the publishing-roots section above leaves to a later helper. Here a
member is a publishing root with a presence document, so the helper keeps `PresenceMember` and the
roster words `joined` and `left`. The publisher side is a verb, because the call starts serving at
once and has no `serve()` to run. The listener side is a factory that returns a view, as the other
media helpers do, and it reports through one synchronous `onChanged`, as `publishingRoots` does.

| Concept | TypeScript | Python |
| --- | --- | --- |
| The presence track's default name | `PRESENCE_TRACK` (`'presence'`) | not yet (TypeScript only) |
| The default heartbeat | `PRESENCE_HEARTBEAT_MS` (2000) | not yet (TypeScript only) |
| Serve this member's presence document on its supervised publisher | `publishPresence(publisher, document, { track, heartbeatMs })` → `PresencePublisher` (`document`, `update(document)`; `PublishPresenceOptions`) | not yet (TypeScript only) |
| Follow who is present under a prefix and what each member says | `createPresenceView(subscriber, { prefix, track, heartbeatMs, parse }, { onChanged, onError })` → `PresenceView` (`loaded`, `present`, `close()`; `PresenceViewOptions`, `PresenceViewHandlers`) | not yet (TypeScript only) |
| One member on the roster | `PresenceMember` (`id`, `namespace`, `document`, `since`, `stale`) | not yet (TypeScript only) |
| The roster loaded or changed | `onChanged(change)` with `PresenceChange` (`joined`, `left`, `updated`, `stale`, `resumed`, `present`, `initial`) | not yet (TypeScript only) |

Not adopted: `createPresenceService` (a service in this package is something whose `serve()` the
caller runs); `memberPresence()` and `presence()` (they name the data, not the view the call
returns); `roster` (the application's list, which may hold more than the relay knows); a
`PresenceFormat` codec (presence is JSON, and `parse` is the typed boundary); an envelope with a
sequence number, a sender time or the heartbeat interval (the transport orders a member's
documents already, and the fields would be wire rules every port must keep); `generation` on
`PresenceMember` (it changes on every rotation, which reports nothing).


## Browser media: `publishBroadcast`, `watchBroadcast`, feed

The browser tier in `@caprid/relay-browser` ([media-layer.md](media-layer.md#browser-broadcasts),
[ADR 0010](../docs/adr/0010-browser-capture-and-playback-package.md), issues
[#656](https://github.com/muxinc/relay-sdks/issues/656) and
[#597](https://github.com/muxinc/relay-sdks/issues/597)). TypeScript only.

A **broadcast** keeps its meaning from the shared timeline: the media tracks one MSF catalog lists.
A **feed** is one MSF render group of a broadcast (msf-01 §5.2.11), at most one video and one audio
track designed to be rendered together, such as a camera and its microphone. The publish side is a
verb, as `publishPresence` is, because the call starts serving at once. The watch side pairs with it.

| Concept | TypeScript | Python |
| --- | --- | --- |
| Capture, encode and publish tracks as one broadcast | `publishBroadcast(publisher, { feeds, presence, ... })` → `BroadcastPublisher` (`addFeed`, `removeFeed`, `feed(name)`, `stats`, `closed`, `close()`); `{ video, audio }` as shorthand for the `main` feed | — (Python owns its encoders, see `OpusEncoder`) |
| One render group of a broadcast, by name | feed; `broadcast.feed(name)`, `watcher.feed(name)` | — |
| The feed a single-feed broadcast uses, whose tracks keep the default names | `main` | the `video` and `audio` track names |
| Add a feed to a running broadcast, and take one away | `broadcast.addFeed(name, feed)` → `PublishedFeed`, `broadcast.removeFeed(name)`; `feed` is a `FeedInput`, as in `feeds` | — |
| The feed's name on the wire | each track's `label` in the catalog (`MediaTrackInfo.label`, `MsfCatalogTrack.label`) | `label` on `VideoTrackInfo`, `AudioTrackInfo` and `MsfCatalogTrack` |
| What a published broadcast reports | `onEvent(event: PublishEvent)`: `revision`, `rebuild`, `feed-failed` (a feed the broadcast dropped because it failed) | — |
| Swap or mute one kind of a published feed | `feed.replace(kind, track \| null)` | — |
| Play a broadcast back | `watchBroadcast(subscriber, namespace, { generations, keyPrefix, catchUp, render, audio, onEvent })` → `BroadcastWatcher` (`state`, `feeds`, `feed(name)`, `stats`, `close()`); `subscriber` is a `BroadcastSubscriber`, a `Pick` of a `SupervisedSubscriber` | — |
| What a watcher reports | `onEvent(event: BroadcastEvent)`: `state`, `feeds` (`feeds`, `added`, `removed`), `feed-state`, `renditions`, `active`, `first-frame`, `frame-size`, `waiting-for-gesture`, `restart` (`media`, `reason: RestartReason`), `error` (`kind: BroadcastErrorKind`, `fatal`) | — |
| Start and stop one feed, and switch its rendition | `feed.play({ render, audio, rendition })`, `feed.pause()`, `feed.renditions` (`Rendition`), `feed.active`, `feed.select(name)`, `feed.state` (`FeedState`), `feed.waitingForGesture`, `feed.positionUs`, `feed.gain`, `feed.stats` | — |
| Microphone constraints the package recommends | `voiceConstraints` | — |
| The voice Opus encoder configuration the package uses | `voiceEncoderConfig` | the `OpusEncoder` defaults |
| Microphone capture through an `AudioWorklet`, stamped on a broadcast clock | `captureMicrophone` → `MicrophoneCapture` | — |
| What a published feed reports, and each kind's state in presence | `PublishedFeed`, `FeedMediaState` (`on`, `muted`) | — |

Not adopted:
- **`publishCamera`.** A screen share, a canvas and a microphone alone take the same path.
- **`watchParticipant`.** A participant is a broadcast plus a presence entry, and has no watcher of its
  own.
- **`createRelayPlayback`** (#597's working name). It read as player-only, while the same object
  serves call tiles. It also broke the publish/watch pairing.
- **`source`** for a feed. It already names the clock source (`sourceTimeline`), the MoQ source URL
  (`composeMoqSource`) and `trackSource`.
- **`renderGroup`** in the API. It is exact on the wire, where the catalog field keeps the name. But
  "group" already means a MoQ group (`openGroup`, Group IDs, `onGroupEnded`), and this API also
  reports group events.
- **`capture`.** It is wrong for canvas and file input.
- **A `MediaStream` argument.** Tracks keep device choice and per-kind mute with the application, and
  let one call carry several feeds.

## Client diagnostics: `createDiagnostics`, `publishDiagnostics`, `followDiagnostics`

What a client saw, recorded and published on a diag path of its own for a collector or an operator
([issue #435](https://github.com/muxinc/relay-sdks/issues/435)); the contract is spec/behavior.md,
"Client diagnostics". In the `@caprid/relay/diagnostics` subpath and the `caprid_relay.diagnostics`
module, which neither root exports. Python takes seconds where TypeScript takes milliseconds, as
everywhere; the wire is milliseconds in both.

| Concept | TypeScript | Python |
| --- | --- | --- |
| The recorder | `createDiagnostics({ keepMs?, keepEvents?, app? })` → `Diagnostics { instance, event, events, listen, section, snapshot, scope }`; `app: DiagnosticsApp { name, build? }` goes in its `start` event | `create_diagnostics(keep=seconds, keep_events=..., app=DiagnosticsApp(name, build))` → `Diagnostics` (`instance`, `event(kind, fields)`, `events(seq)`, `listen`, `section`, `snapshot`, `scope`) |
| The same recorder under a name, for one link, reader or writer | `diagnostics.scope('roster')`: events carry `source`, sections are named `roster.<name>` | `diagnostics.scope("roster")`, the same |
| One recorded event | `DiagnosticEvent { t, seq, kind, source?, ...fields }` | `DiagnosticEvent`, a `dict` with the same keys |
| The track names | `DIAGNOSTICS_TRACKS` (`{ events: 'diag.events', stats: 'diag.stats', cmcd: 'diag.cmcd' }`) | `DIAGNOSTICS_TRACKS` (`.events`, `.stats`, `.cmcd`) |
| Publish a recorder | `publishDiagnostics(diagnostics, publisher, { statsIntervalMs?, eventsPriority?, statsPriority? })` → `DiagnosticsPublication { close }` | `publish_diagnostics(diagnostics, publisher, stats_interval=seconds, events_priority=..., stats_priority=...)` → `DiagnosticsPublication` (`await close()`); `publisher` is a `DiagnosticsPublisher` |
| What the tracks carry | `DiagnosticsEventsObject { instance, backlog?, events }`, `DiagnosticsStatsObject { instance, t, stats }` | `DiagnosticsEventsObject`, `DiagnosticsStatsObject` (`TypedDict`s of the same keys) |
| Publish CMCD v2 records derived from a recorder | `publishCmcd(diagnostics, publisher, { events?, intervalMs?, enabledKeys?, sid?, batchCount?, batchIntervalMs?, priority?, keys? })` → `DiagnosticsPublication`; `CmcdEventType` (`t`, `ps`, `e`, `b`) | `publish_cmcd(diagnostics, publisher, events=..., interval=seconds, enabled_keys=..., sid=..., batch_count=..., batch_interval=seconds, priority=..., keys=...)` → `DiagnosticsPublication`; `CmcdEventType` |
| What `diag.cmcd` carries | an array of `CmcdRecord { T, data }`, `data` a record of `CmcdValue`s; `keys` sees each remote track as a `CmcdTrack { cid, namespace, track, type, scope, event }` | a list of `CmcdRecord` (a `TypedDict` of `T` and `data`), `data` a `dict` of `CmcdValue`s; `keys` gets a frozen `CmcdTrack` with the same fields and returns a mapping, `None` to leave a key out |
| Read a client's diagnostics | `followDiagnostics(subscriber, { namespace, generations?, key?, eventsParameters? }, { onEvents, onStats, onCmcd, onError })` | `follow_diagnostics(subscriber, namespace, FollowDiagnosticsHandlers(on_events=..., on_stats=..., on_cmcd=..., on_error=...), generations=..., key=..., events_parameters=...)`; `on_events(events, instance, backlog)` |
| Have the SDK report into it | `diagnostics` on `connectSupervisedPublisher` (scope `publisher`), `connectSupervisedSubscriber` (`subscriber`), `connectSupervisedRelay` (`relay`), `createFrameWriter` and `createFrameReader` | `diagnostics=` on `connect_supervised_publisher` (scope `publisher`), `connect_supervised_subscriber` (`subscriber`), `connect_supervised_relay` (`relay`), `FrameWriter` and `FrameReader`; the aioquic transport's `get_stats()` feeds the `transport` section |
| Watch an audio player input | `watchAudioInput(diagnostics, input)` (`WatchedAudioInput`), returning the function that stops | — (`moq_media` has no audio player input) |
| Watch the page, in a browser | `watchPage(diagnostics)`, returning the function that stops | — (no browser) |

"Diagnostics" over "telemetry" (which suggests a vendor pipeline and sampling) and "debug" (which
suggests logging). `instance`, not `session`, since a session is a connection here and one recorder
outlives several. `section`, not `metric`: a section is an object of counters read at snapshot time,
not one number. `dial`, not `connect`: one attempt, which `link` events summarize across. Field names
carry their unit (`rttMs`, `sentBytes`, `sendRateKbps`); qlog's names (`smoothed_rtt`) were not
taken, since the events are not qlog. CMCD's own names (`br`, `bsd`, `cid`) are kept on `diag.cmcd`, since that track is CMCD, and its
options follow the draft's `cmcdConfig` (`events`, `enabledKeys`, `sid`, `batchCount`) with the unit
added where a name has none (`intervalMs`, `batchIntervalMs` for `interval`, `batchInterval`).
Python keeps the draft's own `interval` and `batch_interval`, in seconds as every Python duration is.
`publishCmcd`, not a `cmcd` option of `publishDiagnostics`: its configuration is a target's, which a
catalog's `publishTracks` will hand over one track at a time, and a client can publish it without the
other two.
