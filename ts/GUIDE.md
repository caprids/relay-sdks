# Relay JavaScript SDK

> **Note:** The published task-oriented Relay and media guides now live in [`../docs/guides/`](../docs/guides/connecting.md) and at [caprid.com/docs](https://www.caprid.com/docs/). This file is retained for local reference and repo-checkout walkthroughs.

Publish and subscribe to arbitrary track objects through Relay from a browser page or Node, or to
live video and audio with WebCodecs and the headless players in `@caprid/moq-media`. A track of data
needs no Video.js, media catalog, or player. For media, go to [publishing media](#publishing-media)
and [subscribing to media](#subscribing-to-media), which covers [playing audio](#playing-audio) and
[playing video](#playing-video).

`@caprid/relay` runs in a browser page, and its default transport is **browser
WebTransport in a secure context** (HTTPS or localhost). In Node 24 or later, import from
`@caprid/relay/node`, which connects over native QUIC through the optional `@caprid/relay-quic`
package (see the [README's Node section](README.md#node)). Other runtimes must supply a compatible
`createTransport` factory.

This is the TypeScript SDK in the Relay SDKs repository. The shared protocol pins, behavior
contract, and test vectors live in [spec](../spec/README.md), and the [root README](../README.md)
describes the suite. The packages are on npm as `@caprid/*` ([install](README.md#install)).
For what the SDKs do about loss, delay, and low bandwidth, see
[unreliable networks](../docs/networks.md).

## First round trip

The first round trip publishes one object and receives it back through Relay, from a new Node
project that installs the packages from npm. You need Node 24 or later. The connections run over
[`@caprid/relay-quic`](packages/relay-quic/README.md)'s native QUIC transport, so your network must
allow QUIC traffic over UDP.

### Endpoint and credentials

For the hosted Relay, you need one thing: a short-lived Relay JWT authorized to **publish and
subscribe** under its root, the namespace prefix the token grants. Ask your application's backend
owner for it. For another Relay deployment, also ask its operator for an HTTPS WebTransport
endpoint.

The SDK consumes tokens. It does not issue them. Switchboard does, and calls them Client tokens.
Sign up at `app.caprid.com`, then mint a Client token through Switchboard's API, or sign one in your
backend with a signing key. [Credentials](https://www.caprid.com/docs/guides/credentials/) says
which credential goes where. Only the Client token belongs in a client, and a relay never accepts an
API key.

A connect call with no `url` dials the hosted Relay, `https://relay.mux.global`, with the token's
root as the path. A token rooted at `acme/rooms/42` connects to
`https://relay.mux.global/acme/rooms/42`. The SDK reads the root from the token without verifying
it, and the relay verifies the token. Name namespaces relative to the root: `['p', 'a']`, not
`['acme', 'rooms', '42', 'p', 'a']`. The connection cannot reach outside that root. A token that is
not a JWT, or has no `root` claim, throws before anything connects and tells you to pass `url`
([token-rooted endpoint](../spec/behavior.md#token-rooted-endpoint)).

The Caprid relays carry announcements between regions, so a publisher and a subscriber can each use
their nearest relay ([a viewer on another relay](../spec/relay-interop.md#a-viewer-on-another-relay)).
Pass `url` to choose the endpoint yourself: a nearby region, a room below the token's root, or
another deployment. A path the token does not grant fails at connect with `UNAUTHORIZED`. A client
that spans several rooms under one grant can use the bare host, where namespace fields include the
token's root ([namespaces](../spec/behavior.md#subscribing)).

`roomEndpoint` builds a room-rooted endpoint, so you do not assemble the URL by hand. Given only the
room, it uses `DEFAULT_ENDPOINT`, `https://relay.mux.global`. Pass an endpoint first for another
relay:

```ts
import { roomEndpoint } from '@caprid/relay';

const url = roomEndpoint(['acme', 'rooms', '42']);
// 'https://relay.mux.global/acme/rooms/42'
const nearby = roomEndpoint('https://ord.relay.mux.global', ['acme', 'rooms', '42']);
// 'https://ord.relay.mux.global/acme/rooms/42'
```

It appends each field to the endpoint's path and keeps the endpoint's query. It encodes nothing,
because the relay reads the path without decoding it. A field may hold only letters, digits, and
`-._~!$&'()+,;=:@`, and may not be `.` or `..`. Any other field throws a `RangeError`. Reach a room
with such a field from the bare host
([room-rooted endpoints](../spec/behavior.md#room-rooted-endpoints)).

The round trip below reads the token from `RELAY_TOKEN`. Set it with the hidden prompt shown there
for manual runs. Automation can inject it through its secret manager. Do not put tokens in commands,
source files, URLs, or committed `.env` files.

### Browser token exposure

Relay authenticates with `?jwt=<token>` on the WebTransport URL. On a failed handshake, the browser
can log that full URL, token included, to its own console. The SDK cannot suppress those
browser-generated messages. They can expose a live token to console collectors and error reporting
services, even when the error that `connectRelaySubscriber` returns contains no token.

Before you forward browser diagnostics, remove `jwt` query values and token strings from console
breadcrumbs, network URLs, traces, and error reports, or turn off collection of those fields. Use
short-lived tokens scoped to the namespaces and operations the application needs. The repository's
CLI tools redact the supplied token from their own output, but that does not clean the browser's
console or third-party collectors. Moving authentication off the URL needs a relay protocol change,
and this SDK does not support it.

### Content Security Policy

A page with a Content Security Policy must allow what the SDK loads and dials. Otherwise the browser
blocks it, and some of those blocks fail silently:

- **`connect-src`: each relay's `https:` origin, and its `wss:` origin too.** WebTransport dials the
  `https:` endpoint. [`@caprid/relay-websocket`](#networks-without-udp-qmux-over-websocket) dials
  `wss://` on the same host and port, so a policy without the `wss:` origin leaves the fallback
  blocked.
- **`script-src`: `blob:`.** `@caprid/moq-media`'s audio player loads its `AudioWorklet` module from a
  `blob:` URL, and the browser checks a worklet's module against `script-src`. Without it,
  `createAudioPlayer` and `warmAudioPlayer` reject.
- **`script-src`: `'wasm-unsafe-eval'`.** The audio player compiles libopus from WebAssembly for its
  loss concealment ([playing audio](#playing-audio)). Without it, the load fails with no error and
  the player decodes with WebCodecs instead, so lost frames are no longer filled. Only
  `player.joinPhases.opusLoadedUs === null` shows it.
- **`worker-src`: `blob:`.** The Huddle demo's policy, which plays audio through the player, lists
  it beside `script-src`.

A policy for a page that connects to `https://relay.mux.global` and plays audio:

```text
connect-src 'self' https://relay.mux.global wss://relay.mux.global;
script-src 'self' blob: 'wasm-unsafe-eval';
worker-src 'self' blob:
```

List every regional endpoint the page dials, such as `https://ord.relay.mux.global`, the same way.

### Install and run

Create a project and install the SDK with its Node transport:

```sh
mkdir relay-hello && cd relay-hello
npm init -y
npm install @caprid/relay @caprid/relay-quic
```

`@caprid/relay-quic` brings a prebuilt native binary for your platform, so the install needs no
compiler ([Node](README.md#node)). Save this as `hello.mjs`:

```js
import { connectRelayPublisher, connectSupervisedSubscriber, readText } from '@caprid/relay/node';

const getToken = () => process.env.RELAY_TOKEN;
const namespace = ['hello', crypto.randomUUID().slice(0, 8)]; // fresh for each run, relative to the token's root

// Subscribe first: the publisher's write() waits until someone wants the track.
const subscriber = await connectSupervisedSubscriber({ getToken });
const received = new Promise((resolve, reject) => {
  subscriber.want('greeting', { namespace, track: 'greetings' }, {
    onObject: (object) => resolve(readText(object)),
    onError: reject,
  });
});

const publisher = await connectRelayPublisher({ namespace, getToken });
const track = publisher.registerTrack({ track: 'greetings' });
await track.writeText('hello, relay');

console.log('received:', await received);
subscriber.close();
await publisher.close();
```

Enter the token at the hidden prompt, then run the script:

```sh
printf 'Relay token: ' && read -rs RELAY_TOKEN && echo && export RELAY_TOKEN
node hello.mjs
```

It prints `received: hello, relay`. That line is what proves the round trip. A completed
`writeText()` only means the transport accepted the object.

In Node and current Chromium and Firefox, `await using` closes the connections in reverse order when the enclosing
block exits, including when it throws. In this script, the enclosing block is the module:

```js
await using subscriber = await connectSupervisedSubscriber({ getToken });
// ... want, as above ...
await using publisher = await connectRelayPublisher({ namespace, getToken });
```

Each disposer is `close()`, so you can remove the two `close()` calls at the end. Connections, supervisors, and
the `subscribeEvents` and `namespaceEvents` iterators all support `await using`; writers do not. Not every
Safari version defines `Symbol.asyncDispose`, and the SDK installs no disposer where the symbol is absent, so
pages targeting those Safari versions should keep `try { ... } finally { await x.close() }`.

With no `url`, both connections dial the hosted Relay with the token's root as the path, so the
namespace is relative to the root. To use another endpoint, pass `url` to both calls. The
publisher announces that namespace, and its `writeText()` waits for relay demand before it sends
anything. The subscriber's `want` creates that demand. A fresh namespace can briefly reject a
subscription with request error 16 `unroutable` while its announcement propagates, for about a round
trip, and the want retries it until the subscription succeeds. A rejection that no wait fixes, such
as an unauthorized track, reaches `onError`. Both connections keep Node running until they close.

This script has no run deadline and no cleanup on failure, and a write that times out waiting for
demand fails the run. [The full demo](#run-the-full-demo-from-a-checkout) adds those, and can run
the publisher and subscriber in separate processes.

## Run the full demo from a checkout

The repository's mux-global demo is the same round trip, built to show what a longer-lived program
handles. It has a run deadline, retries only writes that provably sent nothing, prompts for the
token and redacts it from its output, and can run either side alone. You need Git and
[mise](https://mise.jdx.dev/getting-started.html) on your PATH. Run the commands below in Bash from
the repository root.

```sh
git clone https://github.com/caprids/relay-sdks.git
cd relay-sdks
mise install
mise run ts:install
```

The example task builds `@caprid/relay-quic`'s native addon from source, which needs Rust. The mise
task brings the pinned toolchain. See [the example's setup notes](examples/mux-global/README.md#run-it).

The combined demo starts both sides and logs the publisher's `announced`. Its subscriber is the same
supervised `want`, which retries request error 16 `unroutable` with capped backoff, resubscribes
after a publisher restart, and reconnects. Each
write is retried only while it times out waiting for demand (`WRITE_TIMEOUT` in phase
`waiting-for-demand`), which proves it sent nothing. A failure after sending starts stops the run,
so the demo never replays bytes that may already have been delivered.

When prompted below, enter the endpoint, ending in your token's root, and a **fresh namespace below
it**. The CLI splits `quickstart/unique-run` into `['quickstart', 'unique-run']`. The SDK itself sends
fields verbatim. Both connections use those same fields and the track `ticker`. If your token
authorizes only one exact namespace, enter the bare host as the endpoint and that whole namespace (a
namespace needs at least one field). In that case, avoid overlapping publishers and stale cached
objects.

```sh
read -r -p "Relay HTTPS endpoint with your token's root as its path: " RELAY_URL
read -r -p 'Namespace below that root (slash-separated): ' RELAY_NAMESPACE
mise run ts:example:mux-global -- --url "$RELAY_URL" --namespace "$RELAY_NAMESPACE" --track ticker --count 1 --timeout 30
# Enter the Relay token at the hidden prompt.
```

The task builds the local packages and the native addon, then runs the demo in Node. The complete SDK
example, including imports and cleanup, is [demo.js](examples/mux-global/demo.js).
[run.mjs](examples/mux-global/run.mjs) supplies the explicit configuration and token. Edit the demo
to adapt the payload for your application.

The output includes these lines. Byte counts, timings, and ordering can vary.

```text
starting             mode=both namespace=... track=ticker count=1
publisher connected  ...
subscriber connected ...
subscribed           ...
published            seq=1 bytes=...
received             group=0 bytes=... seq=1 ageMs=...
finished             published=1 received=1
```

`finished published=1 received=1` means success. The 30-second run deadline bounds connection
setup, the wait for demand, retries, and reception. An error prints a redacted `failed` line and
exits nonzero. A `finally` block closes the connections on success or failure. A completed write
only means the transport accepted it. The `received` line is what proves this demo's round trip.

### Subscribe and publish separately

Use two terminals in the same checkout. In **each** terminal, set `RELAY_URL` and `RELAY_NAMESPACE`
with the prompts above, to exactly the same values. Each process prompts for its own token. The
subscriber needs subscribe permission and the publisher needs publish permission. Start them within
60 seconds of each other, in either order. A subscriber started first retries fresh-namespace
rejections. A publisher started alone waits for demand and then fails at the overall deadline.

Subscribe to one object:

```sh
mise run ts:example:mux-global -- --mode subscribe --url "$RELAY_URL" --namespace "$RELAY_NAMESPACE" --track ticker --count 1 --timeout 60
```

Publish one object from the other terminal:

```sh
mise run ts:example:mux-global -- --mode publish --url "$RELAY_URL" --namespace "$RELAY_NAMESPACE" --track ticker --count 1 --timeout 60
```

Success is `finished published=0 received=1` in the subscriber and `finished published=1 received=0`
in the publisher. Both modes handle errors and clean up as the combined run does. See
[demo options](examples/mux-global/README.md) for multiple objects and intervals.

### Use the local packages in your application

To try unreleased changes from a checkout in an existing browser app, serve `ts/dist/` and
`ts/packages/moq-core/dist/` as JavaScript modules and map **both** bare imports:

```html
<script type="importmap">
{"imports":{"@caprid/relay":"/sdk/index.js","@caprid/moq-core":"/core/index.js"}}
</script>
```

Here `/sdk/` maps to `ts/dist/` and `/core/` to `ts/packages/moq-core/dist/`. Keep each directory's
module layout. Import `@caprid/relay` from a module script in your secure browser page. Rebuild with
`mise run ts:build` after you edit sources. If you copy only the Relay build, or install its
directory on its own, its `workspace:*` dependency on the core does not resolve.

## If the run fails

- For a connection or handshake failure, check the endpoint, the Relay JWT's expiry and permissions,
  TLS trust, and whether QUIC over UDP can reach the relay. The CLI redacts tokens. Keep them out of
  diagnostic reports.
- For repeated request error 16 `unroutable` (or `404 Broadcast not found` on older relays), check
  that the publisher is still running and that both sides use exactly the same authorized namespace.
  Error 16 `not found` means the namespace is announced but the track is not, so check the track
  name. The demo's backoff stops at the run deadline.
- For `waiting ... no relay demand yet` until the deadline, start the matching subscriber. Then check
  the token's namespace prefix and its publish and subscribe permissions.
- After a write failure that follows demand, delivery may be partial. The demo stops without
  resending. Before you try again, decide whether to send fresh data or apply an explicit
  application replay policy.

## Subscription lifecycle

A subscriber connection can only subscribe. Publishing uses a separate publisher connection.
[SDK vocabulary](../spec/vocabulary.md) records the names both SDKs use for each concept, and why.

`subscribe` returns a `RelaySubscription` at once. Await `subscription.subscribed` for the relay's
answer. It resolves with the acceptance info, which `onSubscribed` also receives. It rejects with:

- `SubscriptionRequestError` on a rejection or a request timeout.
- `SubscriptionConnectionClosedError` if the connection ends first.
- your own reason if you cancelled.

Await `subscription.ended` to learn that the subscription can no longer deliver, and why. It resolves
once and never rejects. Its value holds `kind` (`rejected`, `terminated`, or `cancelled`), the
protocol `cause`, whether the relay had accepted the subscription, and the error.

```ts
const subscription = subscriber.subscribe({ namespace, track }, { onObject: handle });
await subscription.subscribed; // throws on rejection, closure, or cancel
subscription.ended.then((end) => console.log(`subscription ${end.kind}`, end.error));
```

Cancelling a subscription stops that consumer, including trailing objects after `onPublisherDone`.
Closing the connection stops all of its subscriptions. `onPublisherDone` settles neither awaitable.
It is the publisher's control notification, trailing objects can still arrive, and the request stays
open until you cancel it or the connection ends. The demo waits for its object count or the
deadline. The [behavior contract](../spec/behavior.md#subscription-lifecycle) has the full state
table.

The SDK sends namespace fields verbatim. You can subscribe to a known track directly. The SDK does
not interpret the payload, and does not assume that a track holds audio, video, or timestamps. An
accepted data subscription has no application inactivity deadline. The request timeout bounds only
its initial response. An idle connection is kept open by peer traffic and by the connection's
[keep-alive](#keep-alive): a PADDING stream on WebTransport, the QUIC stack's own keep-alive on native
QUIC. You cancel each subscription on its own, and the application owns connection shutdown.

A subscription without a location filter (no `parameters.locationFilter`, or `{ type: 'none' }`)
starts at the beginning of the relay's cached latest group, on every track. A subscriber that joins an
ongoing track receives that group, which can be stale, and everything published after. It can therefore
get data it already has, for example from a snapshot or from before a reconnect, so make messages that
append to state safe to apply twice, and put a timestamp in short-lived ones such as cursors and
reactions, so readers can drop old messages. To reach further back, pass
`parameters: { locationFilter: { type: 'relative-group', groupsBeforeNext: N } }`. A value of `1`
starts at the current group, and `N` starts N-1 groups before it. Or pass `{ type: 'absolute', start }`
with an explicit start. The relay serves either from its cache, as far back as it still holds. See
[late subscribers](../spec/relay-interop.md#late-subscribers-and-location-filters).

Object callbacks run synchronously as streams deliver objects. The SDK adds no application queue,
ordering across streams, automatic JSON decoding, clock synchronization, or media scheduling. Handle
subgroup resets and connection closure explicitly. This API promises neither exactly-once nor
gap-free delivery. The SDK reports every reset it receives, but the relay may drop a reset for a
subgroup it had not begun forwarding. An aborted group can then leave no trace except a gap in group
IDs ([subgroup resets](../spec/relay-interop.md#subgroup-resets)). `onPublisherDone` may arrive before
trailing objects still in transit, and it does not end the subscription. Cancel the subscription when
you are finished with it.

The SDK sends every subscription parameter you set, but moq-relay acts on only some of them. It
honors `subscriberPriority` (for media, see [`mediaSubscribeParameters`](#subscribing-to-media)) and
`locationFilter` on the subscribe. It ignores `groupOrder` (the relay always serves Descending),
`newGroupRequest`, both delivery timeouts, and a per-request `authorizationTokens`. Because it ignores
`newGroupRequest`, there is no protocol key-frame request through the relay. An application that
needs one sends it to the publisher on a track of its own. See
[subscription parameters](../spec/relay-interop.md#subscription-parameters).

`subscription.update(parameters)` sends REQUEST_UPDATE, the protocol's way to change what an
accepted subscription delivers. **moq-relay does not implement it.** The relay never acknowledges an
update. Any update, including `{ forward: 0 }` or an empty one, ends the subscription within one
round trip with `onPublisherDone` (status 2 `track ended`) and stops delivery, and `onUpdateOk`
never fires. To pause, cancel the subscription and subscribe again later. To change the track, the
priority, or the filter, use a [switchable subscription](#switching-tracks), which opens the new
subscription before it cancels the old one
([relay interop deviation 4](../spec/behavior.md#relay-interop-deviations)). Subscribing with
`parameters: { forward: 0 }` does not work either. moq-relay refuses it with request error 3
`FORWARD=0 not supported` through `onError`, and the connection stays open.

The protocol allows updates only after acceptance. The SDK queues an update issued before
`onSubscribed`, in order, and sends it as soon as the relay accepts. At most eight can wait, and a
further one throws a `RelayError` with code `UPDATE_QUEUE_FULL`. Updating an ended subscription
throws `CLOSED`. A relay that refuses an update with REQUEST_ERROR reaches `onError`, which ends the
subscription.

Re-subscribing after `onPublisherDone` creates a new request, and it cannot bring back a finished
track. Once the publisher has gone, the relay answers request error 16 `unroutable`. While its
namespace stays announced, the relay replays the finished track's cached last group followed by
another done, one round trip later each time. Don't re-subscribe to a track the publisher ended
until the application knows new content exists. A status-2 done alone does not show that, because
moq-relay also sends one after this subscription's own `update()`, and then re-subscribing is the
way to apply the change. Apply retry backoff to done callbacks as well as to retryable request
errors, and define any continuity policy in the application. See
[publisher restarts and resubscription](../spec/relay-interop.md#publisher-restarts-and-resubscription)
for guidance on retries, trailing objects, and publisher generations.

`connectRelaySubscriber` has a deadline that covers token resolution and both handshakes. Its
optional abort signal controls the connection's entire lifetime. An explicit `jwt` query parameter
takes precedence over `getToken`, which matches the current Relay connection authentication
convention. An empty one (`?jwt=`) throws a `RangeError` before anything connects. Put a token in
it, or drop it and use `getToken`. An endpoint with another scheme, a fragment, or userinfo also
throws a `RangeError`. An endpoint that is not a string holding an absolute URL throws a
`TypeError`. With no `url`, a missing `getToken`, or a token that names no root, throws a
`TypeError`, and a root that cannot be a URL path throws a `RangeError`, all before the transport is
used. Every deadline (`connectTimeoutMs`, `requestTimeoutMs`, and `writeTimeoutMs`) must be
greater than 0 and at most 2147483647 milliseconds, the largest delay a JavaScript timer holds. A
larger value throws a `RangeError` rather than becoming a deadline that fires at once. A value that
is not a number throws a `TypeError`.

### Token expiry

The relay ends a session when its token expires, and a live session cannot take a new token. Every
connection exposes `expiresAt`, the time that will happen. It comes from the JWT's `exp` claim, or
from a `RelayCredential` that your token provider returns when the token is not a JWT or your server
knows better.

```js
const subscriber = await connectRelaySubscriber({
  url,
  getToken: async () => {
    const { token, expiresAt } = await fetchRelayToken(); // your server
    return { token, expiresAt: new Date(expiresAt) };
  },
});
console.log('ends at', subscriber.expiresAt);
```

At that time the connection closes with `UNAUTHORIZED` in phase `connection`. The plain connections
do not prevent it, so open a replacement before then. The
[supervised connections](#stay-connected-supervised-connections) do it for you, make-before-break,
a minute before expiry by default (`rotateBeforeMs`).

If you already have a token (for example, server-rendered into the page), hand it back on the first
dial and fetch a fresh one on subsequent dials (a `GOAWAY` rotation reuses the live token when it is
not near expiry and stays on the same host). Omitting
`url` takes the room endpoint from the token's `root` claim automatically, so you do not need to
pre-fetch a token just to build a URL:

```ts
let initialToken: string | undefined = serverRenderedToken;
const getToken = async () => {
  const token = initialToken;
  initialToken = undefined;
  return token ?? fetchRelayToken();
};
```

Both roles take the same connection options, `ConnectRelayOptions`: `url` (optional), `getToken`,
`signal`, `connectTimeoutMs`, and `createTransport`. `ConnectRelaySubscriberOptions` adds `requestTimeoutMs`,
the deadline for a subscription's initial response. `ConnectRelayPublisherOptions` adds `namespace`
and has no request deadline. Instead, each track's `writeTimeoutMs` bounds its wait for demand and
its writes. Passing `requestTimeoutMs` to `connectRelayPublisher` is a type error. Untyped JavaScript
that passes it anyway has it ignored, like any other option the call does not take.

### Switching tracks

REQUEST_UPDATE names no track, so moving a viewer between layers (`video-hi`, `video-mid`,
`video-lo`) takes a new subscription. `subscribeSwitchable` keeps one set of handlers on whichever
subscription is active, and moves them make-before-break. `switchTo` subscribes to the new track
while the old one keeps delivering, and cuts over once a new object passes `until`.

```ts
const switchable = subscriber.subscribeSwitchable(
  { namespace, track: 'video-mid' },
  {
    onSwitched: ({ from, to }) => decoder.reset(), // the next object starts the new layer
    onObject: (object, track) => decoder.decode(object, track),
  },
);
await switchable.subscribed;

// Cut over on a new-layer object no later than the next frame and no more than a few frames behind
// the media already delivered (your own timestamps, not group IDs). Keep the old layer open for a
// second to deliver groups still in flight on it.
await switchable.switchTo('video-hi', {
  until: (object) => {
    const t = timestampOf(object);
    return t <= lastDelivered + frameDuration && t >= lastDelivered - 5 * frameDuration;
  },
  drainMs: 1_000,
  signal: AbortSignal.timeout(5_000),
});
```

- Handlers see only the active subscription, and get its track name as their last argument.
  `onSwitched` runs before the first object of the new track. A switchable has no `update()`. To
  change a filter or priority, switch to the same track with new `parameters`. The new subscription
  does not inherit parameters.
- `until` defaults to `'first-object'`. That works where delivery is in order, but it can skip media.
  The relay starts a subscription at its cached latest group, which can be stale, and a subscriber on
  another relay can lose the first object.
  Compare your own timeline, not group IDs, because each track numbers its own groups.
- If the new subscription fails, a newer `switchTo` supersedes it, or the signal aborts, `switchTo`
  rejects and the old track keeps playing. `ended` settles when the active subscription ends.
  `cancel()` cancels everything. See [switching tracks](../spec/behavior.md#switching-tracks) for the
  full contract and measured cutover times.

### Browser transport limits

The browser's QUIC stack owns the connection, not the SDK, and a page cannot configure it. The
browser can end a connection before any SDK deadline acts. The SDK reports what the browser reports,
and cannot tell these cases apart from other losses. Plan for:

- **A connect that fails early.** A handshake that hears nothing for about 4 s fails with
  `TRANSPORT_ERROR` "Opening handshake failed." in phase `connecting`, even when `connectTimeoutMs`
  is longer. A connect to a port where nothing listens fails within milliseconds. In a retry policy,
  treat `TRANSPORT_ERROR` in phase `connecting` like `CONNECTION_TIMEOUT`.
- **A connection lost after about 5 s of silence.** The browser closes a connection with data
  outstanding that hears nothing for about 5 s, even if the network has since come back. The app sees
  `TRANSPORT_ERROR` "Connection lost." in phase `connection`, with a `WebTransportError` cause.
- **Networks that carry only small packets.** Some tunnels and VPNs with a small MTU never let the
  handshake through, and the connect fails as above.
- **Safari's incoming stream limit.** A WebTransport subscriber in Safari stops receiving after a
  fixed number of incoming streams, with no error or close. The SDK does not avoid this for you:
  configure `createWebSocketTransport()` for Safari yourself ([Safari](#safari)).

The first three figures come from Chromium 147 (2026-09), and the incoming stream limit from Mac
Safari 27.2 (2026-12-09); other browsers and Safari versions are untested and may differ.
[Browser QUIC limits](../spec/relay-interop.md#browser-quic-limits) records the QUIC-level causes.

On a network that blocks UDP, none of this applies because nothing connects. See
[networks without UDP](#networks-without-udp-qmux-over-websocket) for the WebSocket transport.

A browser publisher that must survive outages longer than about 5 s, or heavy burst loss, has to
open a new connection and register its tracks again
([publisher recovery](../spec/publisher-recovery.md)). The new connection does not take over
subscriptions from the old one. A plain
connection does not reconnect for you, but the
[supervised connections](#stay-connected-supervised-connections) do.

A namespace is an array of 1 to 32 non-empty string fields, sent verbatim without splitting on `/`.
A single string throws a `TypeError`. It is not a one-field namespace. [protocol.json](../spec/protocol.json)
pins the 32-field protocol limit, and exceeding it throws a `RangeError`. Track names must be
non-empty strings. Both rules apply to publishing and subscribing alike. The SDK checks them before
it consults the token provider, the transport factory, or any connection state. See the Arguments
table in [behavior.md](../spec/behavior.md#arguments).

### Keep-alive

A browser page that only listens sends nothing. Chrome's own keep-alive does not fire before its 9 s idle
timeout, so after a network or address change the relay never learns the client's new address. The
session dies at 9 s, and a supervised subscriber reconnects about 0.4 s later. A client that has
something to send migrates in tens of milliseconds.

The SDK closes that gap on a WebTransport session. Once the session has neither sent nor received any MoQT
data for `intervalMs`, it opens one MoQT PADDING unidirectional stream (type `0x132B3E28`, draft-22
Section 11.5.1: the receiver discards it), and another every `intervalMs` while the session stays silent. A
session that sends or receives media sends none. It starts after SETUP and stops when the connection ends. It
never sends PADDING datagrams, because the relay ends the session on a datagram that is not an OBJECT. See
[Keep-alive](../spec/behavior.md#keep-alive) for the contract.

It is on by default, every 1000 ms, on every connect function, including through `withWebSocketFallback()`
when WebTransport wins. Native QUIC (`@caprid/relay-quic`, which has quinn's 4 s keep-alive) and WebSocket
send none.

```ts
await connectSupervisedSubscriber({ url, getToken, keepAlive: { intervalMs: 2000 } }); // 0 < intervalMs <= 2147483647
await connectSupervisedSubscriber({ url, getToken, keepAlive: false }); // no keep-alive
```

A bad `intervalMs` throws a `TypeError` or `RangeError` before the SDK dials. Turn it off for a test that
counts the streams a connection opens.

A PADDING stream is data outstanding until the relay acknowledges it, so on a path that hears nothing at all
the browser's blackhole detection ends the session about 5 s after the first unanswered one, sooner than the
9 s idle timeout would ([browser transport limits](#browser-transport-limits)).

The keep-alive keeps the path alive. It does not detect a dead path. A browser can run timers less often in a
hidden tab, and the keep-alive runs with them.

## Networks without UDP: QMux over WebSocket

WebTransport and native QUIC both need UDP. The relay is still reachable over TCP 443 on a network
that blocks UDP, and from a browser without a WebTransport that can negotiate protocols (Firefox
before 155, older Safari). Caprid's relays serve MOQT on QMux over a WebSocket there. The optional
[`@caprid/relay-websocket`](packages/relay-websocket/README.md) package is that transport. Nothing
changes unless you pass it as `createTransport`: the SDK never chooses WebSocket on its own, in any
browser, and that includes Safari, where you should configure it ([Safari](#safari)):

```ts
import { connectRelayPublisher, connectRelaySubscriber } from '@caprid/relay';
import { createWebSocketTransport, withWebSocketFallback } from '@caprid/relay-websocket';

// WebTransport first; WebSocket races it once WebTransport has had 250 ms.
const subscriber = await connectRelaySubscriber({ url, getToken, createTransport: withWebSocketFallback() });

// Or always WebSocket, in a browser or in Node.
const publisher = await connectRelayPublisher({ url, getToken, namespace, createTransport: createWebSocketTransport() });
```

The endpoint URL stays the `https://` one. The adapter dials `wss://` to the same host and port, with
the path and token in the upgrade request. `withWebSocketFallback({ webSocketDelayMs, onFallback })`
sets WebTransport's head start, and tells you when a connection ended up on WebSocket. The head
start ends when the relay's SETUP arrives over WebTransport, not when the handshake completes: if
that SETUP has not arrived within `webSocketDelayMs` of the dial starting (default 250 ms, as Happy
Eyeballs), the WebSocket dial starts alongside it. WebTransport keeps the connection if its SETUP
arrives before the WebSocket is ready. Otherwise the WebSocket carries it and WebTransport is
closed, and a session already running on WebTransport moves without noticing. A WebTransport handshake
that fails sooner starts the WebSocket at once. While the WebSocket dial is in progress, a failed
WebTransport handshake is dialed again after 1 second, then 2, 4 and so on, racing it, so a short
network blip that stalls the WebSocket's TCP connect too costs about a second rather than the
connection deadline. Where the runtime has no usable WebTransport the
fallback dials WebSocket straight away. `onFallback(report)` gets a `WebSocketFallbackReport`, the
same one the connection's `fallback` holds. Its `reason` is `'unavailable'`, `'slow'` (the WebSocket
was ready first) or `'failed'` (the WebTransport handshake failed, or the connection moved because
the WebSocket was ready before the relay's SETUP arrived), and `error` holds what went wrong on
WebTransport. The connection's
`fallback` (and client diagnostics) also covers dials that stayed on WebTransport, which
`onFallback` does not hear about: there `'slow'` with an `error` means the SETUP was late but came
before the WebSocket was ready. When the WebSocket dial itself failed, `toError` holds why, and a
connection that then times out carries it as its cause.

The fallback decides again for every connection, including a supervisor's reconnects. On a network
that silently drops UDP, every connect costs the head start plus the WebSocket connect. Where the
network refuses UDP, it costs a few milliseconds. Safari behind iCloud Private Relay costs the same
as dropped UDP: its WebTransport session comes up but cannot carry the relay's SETUP (#543), so the
connection lands on WebSocket. Where WebTransport usually needs longer than the head start to bring
the relay's SETUP, as on a long round trip, raise `webSocketDelayMs` so connections are not handed
to the WebSocket needlessly.

These things change over WebSocket:

- **Head-of-line blocking.** Every stream shares one TCP connection, so a lost packet holds up every
  track behind it until TCP retransmits it. Groups on separate streams no longer escape each other's
  loss.
- **No datagrams.** No transport implements datagram reception yet, and WebSocket has none to add.
- **A refused token is a `TRANSPORT_ERROR`.** The relay checks the token before it accepts the
  WebSocket, and answers a refusal with HTTP 401, which no WebSocket API exposes. A bad token and an
  unreachable relay both fail with `TRANSPORT_ERROR` in phase `connecting`. A token that expires on a
  live connection is still `UNAUTHORIZED`.
- **Crash detection.** The relay notices a publisher whose process dies at once, because the TCP
  connection closes. It notices one that hangs without closing only through its keep-alive, after
  about 30 s. Over QUIC the relay notices either after its idle timeout.
- **Settling groups.** A group's close resolves once its FIN is handed to the socket, not once the
  relay has it, so `publisher.close()` cannot prove the last groups arrived.

[QMux over WebSocket](../spec/relay-interop.md#qmux-over-websocket) has the measurements and the
relay's side. [Transport adapter](../spec/transport-adapter.md#known-deviations) lists the adapter's
own deviations from the transport contract.

### Safari

The SDK uses WebTransport in Safari unless you configure otherwise, and it does not detect the
browser. For Safari, configure the WebSocket transport yourself: pass `createWebSocketTransport()`
as `createTransport`. Safari's WebTransport stops raising its incoming stream limit early in a
connection, and the relay sends each group on a stream
of its own, so a subscriber stops receiving once that limit is used up: after about 5 to 12 minutes
with 100 ms audio groups, or a minute or two with one audio group per frame. The connection stays `ready`, with no error and no close.

`withWebSocketFallback()` does not catch this. It moves to WebSocket only when WebTransport fails or
is slow to connect, and here WebTransport connects and works before it stalls. Longer groups
postpone the stall and do not remove it. Measured on Mac Safari 27.2 only:
[Browser QUIC limits](../spec/relay-interop.md#browser-quic-limits) has the figures.

Which browsers get WebSocket is your application's decision and its own browser check. For
example, `createWebSocketTransport()` in Safari and `withWebSocketFallback()` elsewhere:

```ts
import { connectSupervisedSubscriber } from '@caprid/relay';
import { createWebSocketTransport, withWebSocketFallback } from '@caprid/relay-websocket';

// isSafari() is your application's own function. The SDK has no browser check and never picks a transport by browser.
const createTransport = isSafari() ? createWebSocketTransport() : withWebSocketFallback();

const subscriber = await connectSupervisedSubscriber({ getToken, createTransport });
```

Using WebSocket in Safari carries the trade-offs listed above: head-of-line blocking across every
track on one TCP connection, and no datagrams.

### Which transport a connection is on

Every connection has a read-only `framing`: `'webtransport'`, `'native-quic'` or `'websocket'`, typed
`TransportFraming`. On `RelayPublisher`, `RelaySubscriber` and `RelaySession` it is fixed for the
connection's life. Behind `withWebSocketFallback()` it names the dial that won. A transport factory
that names no `framing` reads as `'webtransport'`.

On the supervised connections, `framing` is the current connection's, and `undefined` while none is
up. It changes with each reconnect and rotation, and holds the new value by the time `onStatus('live')`
runs. The first `onStatus('live')` runs before the connect call returns its handle, so read the first
value from the handle, and later ones from `onStatus`:

```ts
let subscriber: SupervisedSubscriber | undefined;
subscriber = await connectSupervisedSubscriber({
  getToken,
  createTransport: withWebSocketFallback(),
  // undefined while reconnecting; the new connection's framing once live again
  onStatus: () => showTransport(subscriber?.framing),
});
showTransport(subscriber.framing); // the first connection
```

A rotation keeps the status `live`, so `onStatus` does not run for it. A supervised publisher or relay
calls `onGeneration` once the replacement serves, and `framing` already names its transport then. A
supervised subscriber has no such callback, so read `framing` where you render it.

## Consume asynchronously

`subscribeEvents` creates a subscription that a single async iterator owns. Await work directly in
the loop. The `subscribe` API stays available for synchronous callbacks.

```ts
const events = subscriber.subscribeEvents(
  { namespace: ['sensors', 'lab'], track: 'readings' },
  { capacity: 32, signal: consumerLifetime.signal }, // a separate AbortController for this consumer
);
try {
  for await (const event of events) {
    if (event.type === 'object') await processReading(event.value.payload);
    if (event.type === 'subgroupReset') console.warn('Objects may be missing', event.value);
    if (event.type === 'publisherDone') console.log('Publisher finished; trailing objects may arrive', event.value);
    // break is safe: for-await cancels this subscription. Consumer exceptions propagate too.
  }
} finally {
  events.close(); // also safe before iteration or while the loop body is awaiting other work
}
```

Where the runtime defines `Symbol.dispose`, `using events = subscriber.subscribeEvents(...)` replaces the
`try`/`finally` block.

The default capacity is **64 events**, lifecycle events included. It is a count limit, not a byte
budget, and an object may be up to 16 MiB plus properties. Overflow discards the queued events,
cancels the subscription, and throws `SubscriptionOverflowError`. A request failure throws
`SubscriptionRequestError`. Connection closure throws `SubscriptionConnectionClosedError`, before or
after acceptance, even for a clean connection close, because closure does not prove all objects
arrived. Errors propagate out of the loop for the caller to handle. `publisherDone` is an event,
never the end of iteration.

The iterator preserves arrival order. It does not order objects across streams, and it applies no
transport-wide backpressure. An early exit releases the owned subscription and its observers without
closing `subscriber` or other consumers. Only one pending `next()` is supported, and a concurrent one
rejects with a plain `Error`. `Promise.race` with a timeout leaves the losing `next()` pending. To end
consumption, use the iterator's abort signal, or keep that same read and await it before you start
another. See the [complete event and ownership contract](../spec/behavior.md#async-subscription-consumption).

Passing an `async` subscription callback throws a `TypeError` before anything is sent. If a
synchronous callback returns a promise, the SDK reports it once per handler per subscription through
`console.error`. The SDK observes every rejection, but cannot cancel the work, and never awaits a
callback. Use `subscribeEvents` for async consumers. The SDK copies the handlers when you create the
subscription, so later assignments do not change that subscription.

## Discover namespaces

`namespaceEvents` tells a subscriber which namespaces under a prefix are announced. It is the raw
discovery stream, and the same bounded iterator as `subscribeEvents`, with the same capacity,
signal, overflow, and error classes. The snapshot takes no capacity, so a large room does not
overflow the queue, however fast it arrives; a reader that falls more than `capacity` changes behind
after `loaded` does. Without MoQ Active Count `loaded` is an estimate, and any part of the snapshot
that lands after it counts. It owns one request, never the connection. To keep a list of live
publishers, such as a call roster or a set of cameras, use
[`publishingRoots()`](#discover-who-is-publishing-with-no-server) on a supervised subscriber
instead. It reads these events for you and stays correct across reconnects and rotations.

```ts
const roster = new Map<string, readonly string[]>();
let loaded = false;
for await (const event of subscriber.namespaceEvents({ prefix: ['rooms', 'lobby'], signal })) {
  if (event.type === 'loaded') {
    loaded = true; // an empty roster now means nobody is there
    continue;
  }
  const key = JSON.stringify(event.namespace); // e.g. ['rooms', 'lobby', 'alice']
  if (event.type === 'announced') roster.set(key, event.namespace);
  else roster.delete(key);
}
```

Namespaces already announced arrive first, about one round trip after the call. Then
`{ type: 'loaded' }` arrives once, before any later change, and has no `namespace`, so check
`event.type` before reading it. Until `loaded`, an empty roster only means nothing has arrived yet.
The relays deployed today do not mark the end of what was already announced, so `loaded` is an
estimate there: it comes once no namespace has arrived for 50 ms (`SNAPSHOT_QUIET_MS`), and at most
1 s (`SNAPSHOT_LIMIT_MS`) after the relay accepts the request. A publisher's clean `close()` shows
up as `unannounced` within a few hundred milliseconds. A crashed publisher shows up only at the relay's QUIC idle timeout: about 12 s
later for a publisher in a browser, about 3 s for one in Node or Python, whose transports offer a 3 s idle timeout. An announce on another relay of the cluster looks the same as a local one.

A prefix matches whole fields: `['room', 'a']` does not cover `['room', 'ab']`. A namespace equal
to the prefix is reported as the prefix itself, so `['program']` discovers a publisher on
`['program']`. The empty prefix `[]` discovers the connection's whole scope. On a
[room-rooted endpoint](#endpoint-and-credentials) that is every namespace in the room, and nothing
from other rooms. On a connection to the token's root it is every room the token can discover. If
the room also holds namespaces that are not participants, such as a shared `program` feed, publish
the participants under a subspace like `['p', id]` and discover `['p']` instead. A prefix the token
does not cover stays silent rather than being rejected. One connection discovers each prefix tree
once. A prefix that equals, contains, or falls under one already being discovered throws
`PREFIX_OVERLAP` until that iterator ends, and `[]` overlaps every other prefix. If the relay
ends the request, the iterator first reports every remaining namespace `unannounced`, then finishes.
`announced` means the relay routes the namespace, not that its tracks have content.

Subscribing on the same connection once `announced` arrives avoids the announce race, so it needs no
timed retry. Subscribing as soon as the publisher's `announced` settles can still race route
propagation and fail with `unroutable`, especially across relays
([measurements](../spec/relay-interop.md#announce-propagation)). A later `unroutable` means the
namespace has gone since. Wait for its next `announced` rather than retrying on a timer. See the
[discovery contract](../spec/behavior.md#discovery).

## Stay connected: supervised connections

`connectRelayPublisher` and `connectRelaySubscriber` never reconnect or resubscribe. A live
application that has to survive network loss can use the supervisors instead. A browser's QUIC
connection ends after about 5 s without connectivity ([browser transport limits](#browser-transport-limits)).
The supervisors take the same connection options and resolve once their first connection is up.
With no `url`, every later connection dials the endpoint the first one rooted at its token's root,
so a later token that does not grant that path fails with `UNAUTHORIZED` rather than moving the
connection.

```js
import { connectSupervisedPublisher, connectSupervisedSubscriber } from '@caprid/relay';

const publisher = await connectSupervisedPublisher({
  url,
  namespace: ['room', participantId], // the root: each connection serves root + one generation field
  getToken,
  onStatus: (status, error) => console.log('publisher', status, error),
});
const video = publisher.registerTrack({ track: 'video' }); // the same writer across reconnects

const subscriber = await connectSupervisedSubscriber({ url, getToken });
subscriber.want(
  'alice/video',
  { namespace: ['room', 'alice'], track: 'video', generations: true, staleAfterMs: 3000 },
  {
    onObject: (object) => decoder.push(object),
    onRestarted: () => decoder.reset(), // the next object starts a new subscription; the gap is not filled
    onSwitched: () => decoder.reset(), // a newer generation took over with no gap; see below
    onError: (error) => console.error('gave up on alice/video', error),
  },
);
```

The supervised publisher reconnects with backoff, from 500 ms up to 10 s, whenever its connection
ends. Each connection is a new **generation** with its own namespace: the root plus a field that
sorts by start time. Each one gets a fresh namespace because the relay never hands existing
subscriptions to a reconnected publisher, and can keep serving a dead one's cached objects
([publisher recovery](../spec/publisher-recovery.md)). Only the SDKs' wants follow generations,
though. For viewers that subscribe to one namespace directly, such as a Rust or `@moq/watch` player,
pass `generations: false`. Every connection then announces the root itself, and each track's group
IDs continue across connections instead of restarting at 0. On a rotation, the replacement announces
the root while the old connection still serves; once tracks move, the old connection closes, viewers
get `PUBLISH_DONE`, and they resubscribe (a `want` without `generations: true` does that at once).
If you self-host your relay, it must prefer the newest announcer when two publishers share a
namespace ([duplicate announce](../spec/relay-interop.md#duplicate-announce)). The trade-off is that viewers
no longer get a make-before-break cutover (expect a brief gap and `onRestarted` instead of
`onSwitched`), and SDK wants must leave `generations` off (the default). The publisher registers
every track again on each generation. It never replays writes. While no generation is up, a write
fails at once with `RECONNECTING`. An operation that the connection's end interrupted fails the same
way. Write the next object, or the next keyframe, when the publisher is live again.

`want(key, ...)` keeps one track subscribed until `unwant(key)`. It retries the announce race.
With `generations: true`, `TRACK_ENDED` means the want waits for a strictly newer generation of
that track, even across reconnects. `onPublisherDone` runs immediately. Streams already on their
way can still deliver objects for up to a second before `onRestarted`.

On a fixed namespace the want resubscribes at once when `PUBLISH_DONE` ends a subscription that
was making progress, which is what a publisher replaced on the same namespace looks like. This can
replay the cached last group and end-of-track. Compare group and object IDs within a publication
only: a replacement publisher can reuse them.

In other cases the want retries `PUBLISH_DONE` or a rejection that waiting may fix, with
backoff from 250 ms up to 8 s, or as soon as its namespace is announced again (after `TRACK_ENDED`,
announced again after a withdrawal), so a restarted publisher is picked up within about a round trip
of its announcement. It moves to the replacement connection. With `staleAfterMs`, it also resubscribes
a track that went silent. Set that only for tracks that are never silent while live. With
`generations: true`, it discovers the publisher's root and stays on the newest generation, moving as
soon as a newer one is announced, with no application channel. A rejection that no wait fixes, such
as bad credentials or a malformed request, reaches `onError`, and the want stops. See the
[supervised contract](../spec/behavior.md#supervised-connections).

A move to a newer generation is make-before-break, as with `switchTo`. The old subscription keeps
delivering until the new generation delivers, and `onSwitched` runs at the cutover instead of
`onRestarted`. Wanting the key again with another track or other parameters moves the same way, so a
supervised viewer changes layers without a gap:

```js
// Cut over once the new layer reaches what was already shown, and let the old one finish in-flight groups.
const caughtUp = (object) => timestampOf(object) >= lastShownTimestamp;
subscriber.want('alice/video', { namespace, track: 'video-hi', generations: true, until: caughtUp, drainMs: 1000 }, handlers);
```

`until` and `drainMs` mean what they mean on [`switchTo`](#switching-tracks), and apply to every move
of the want. Compare your own timeline, never group IDs, because each generation and track numbers
its own groups. If you want the key again and change only `until`, `drainMs`, `staleAfterMs`,
`retry`, or the handlers, the want swaps them without resubscribing. Another namespace, or turning
`generations` on or off, replaces the want.

The supervisors **rotate** before the token expires ([token expiry](#token-expiry)), so a long
session never hits the relay's deadline. At `rotateBeforeMs` (default 60 s) before `expiresAt`, they
call `getToken` again and open the replacement while the old connection still serves. The
publisher announces its next generation, moves each track to it once viewers subscribe there, and
closes the old generation. Each want moves its subscription to the new connection the same way it
moves between generations. When its target is unchanged, the cutover is invisible: no callback runs,
and nothing is lost or repeated. Call `rotate()` to rotate now, for example after you revoke a token.
In a local test with 12 s tokens, 989 objects written every 40 ms over 9 rotations all arrived, with
no gap longer than 42 ms. See [rotation](../spec/behavior.md#rotation).

They rotate the same way when the relay sends **GOAWAY**, as a relay does when it drains: the
connection keeps serving until the replacement has taken over, and the status stays `live`. The
replacement reuses the live token while more than 10 s of it is left, so a drain doesn't send every
client to your token endpoint at once, and it dials after a random wait of up to a second, so they
don't all redial in the same instant. If the relay names a new URI on the same host, the replacement
dials it; set `allowGoawayHostChange: true` to follow a URI on another host. In a local test where
new connections went to a second relay half a second before the first was stopped with a 10 s
drain, a supervised publisher and subscriber lost no object, with no gap longer than 44 ms.

For video, viewers keep the old generation's picture until the new generation's first keyframe. A
frame writer asks for that keyframe through `onKeyframeNeeded` as soon as viewers subscribe to the
new generation, so honor it. In a test on ORD with 30 fps video and `rotate()` every 5 s, no viewer
went more than one frame interval without a picture, and video switched 46 to 206 ms after
`rotate()`. An encoder that ignores the request switches at its next scheduled keyframe, up to one
keyframe interval later. An encoder that makes keyframes only on request and ignores it switches
only when the 10 s overlap runs out. The move also reports `true` from `demandChanges()` while
demand carries over. Force a keyframe on it, but don't restart the encoder. moq-relay can't give a
live connection a new token today, so every rotation opens a new connection and generation.

### Test recovery by dropping the transport

To check how your application handles a lost connection, close the transport under it on purpose.
`webTransport()` returns the factory the connect functions use when `createTransport` is left out.
Wrap it, keep each transport it opens, and close them when you want a drop:

```ts
import {
  connectSupervisedPublisher,
  connectSupervisedSubscriber,
  type MoqtTransport,
  type RelayTransportFactory,
  webTransport,
} from '@caprid/relay';

const dial = webTransport();
const open = new Set<MoqtTransport>();
const createTransport: RelayTransportFactory = (url, protocols) => {
  const connection = dial(url, protocols);
  open.add(connection.transport);
  const forget = () => open.delete(connection.transport);
  connection.transport.closed.then(forget, forget);
  return connection;
};

/** Drop every open connection, as a network loss would. */
function dropConnections() {
  for (const transport of open) transport.close({ closeCode: 0, reason: 'chaos: dropped' });
}

const publisher = await connectSupervisedPublisher({ url, namespace, getToken, createTransport });
const subscriber = await connectSupervisedSubscriber({ url, getToken, createTransport });
```

After `dropConnections()`, each supervisor reports `reconnecting` and then `live` through
`onStatus`. The publisher comes back as a new generation, and each want resubscribes on the new
connection. The wrapper keeps the default's checks: a runtime with no `WebTransport`, or one that
cannot negotiate protocols, still fails with `TRANSPORT_UNAVAILABLE`. It needs no casts. To drop
other transports, wrap `nativeQuicTransport()` from `@caprid/relay-quic` (on Node) or
`withWebSocketFallback()` from `@caprid/relay-websocket` the same way. The Python SDK does the same
by wrapping `caprid_relay.quic.connect_quic`.

The media helpers take supervised connections too. `publishBroadcast`, `createFrameWriter`, `createCatalogService` and
`createDocumentService` accept a supervised publisher and its track writers with no adapter. Encoders keep running
through a reconnect, and a frame writer asks for a keyframe on the new connection. See
[publishing media](#publishing-media).

## Discover who is publishing, with no server

A call needs the list of people in it, and a dashboard needs the list of cameras that are up. The
relay already knows which namespaces its publishers have announced, so an application can read that
list from the relay and run no roster server of its own. `subscriber.publishingRoots()` reads the
list and keeps it correct across reconnects and token rotations. The presence helpers add a small
document and a heartbeat for each publisher. The example below is a room roster, but the API has no
notion of a room. It follows whatever prefix you give it.

### The namespace layout

A publishing-roots view reads one layout and treats it as a contract: a prefix, then a root, then a
generation.

```text
room/standup                     the prefix, which you choose
room/standup/ada                 a root: one live party, named by its last field
room/standup/ada/0mwmoh58v0da3   a generation: one connection of ada's supervised publisher
```

- The **prefix** is any namespace the subscriber's token allows it to discover, or `[]` for the
  connection's whole scope. On a [room-rooted endpoint](#endpoint-and-credentials), `[]` makes each
  participant a root directly under the room. Use a subspace such as `['p']` instead when the room
  also holds namespaces that are not participants.
- Each namespace one field below the prefix is a **root**. A root is one entry in the list, and its
  last field is its `id`.
- A [supervised publisher](#stay-connected-supervised-connections) on `[...prefix, id]` announces
  each of its connections one field below its root, as a **generation**. The view counts a root
  once, however many generations it has had.
- An unsupervised publisher (`connectRelayPublisher`) on `[...prefix, id]` announces the root itself.
  It counts too.
- The view ignores anything deeper than a generation, and the prefix itself.

Publishing here means announced. A publisher announces its namespace when it registers its first
track, before it writes anything. A publisher with no track announces nothing, so it is never a
root.

### Follow the roots

Each party publishes under the prefix at its own id. Any party that wants the list opens a view on
the prefix.

```ts
import { connectSupervisedPublisher, connectSupervisedSubscriber } from '@caprid/relay';

const prefix = ['room', roomId];

// Every party publishes under the prefix, at its own id.
const publisher = await connectSupervisedPublisher({ url, namespace: [...prefix, myId], getToken });
const camera = publisher.registerTrack({ track: 'video' });

// Any party that wants the list follows the prefix.
const subscriber = await connectSupervisedSubscriber({ url, getToken });
const roots = subscriber.publishingRoots(
  { prefix },
  {
    onChanged({ added, removed, present, initial }) {
      for (const root of added) {
        if (root.id === myId) continue; // the view reports your own publisher too
        subscriber.want(
          `video/${root.id}`,
          { namespace: root.namespace, track: 'video', generations: true },
          { onObject: (object) => showFrame(root.id, object) },
        );
      }
      for (const root of removed) subscriber.unwant(`video/${root.id}`);
      console.log(initial ? 'loaded' : 'changed', [...present.keys()]);
    },
    onError: (error) => console.error('discovery failed for good', error),
  },
);
```

With ada already in the room, bob joining and then closing the publisher, ada's console shows:

```text
loaded [ 'ada' ]
changed [ 'ada', 'bob' ]
changed [ 'ada' ]
```

`onChanged` receives one change:

- `added` lists the roots that started publishing. On the first call it lists every root that was
  already publishing, which can be none.
- `removed` lists the roots that stopped. It is empty on the first call.
- `present` is a `Map` of every root after the change, by `id`, in the order the view first saw
  them.
- `initial` is true on the first call only. That call is the load, and it always comes, even for an
  empty prefix. A UI that announces arrivals skips it. Every later call names at least one root in
  `added` or `removed`.

The view itself has the same state. `roots.loaded` is false until the first `onChanged`, so you can
tell an empty room from one that has not loaded yet. `roots.present` is the same map `onChanged` last
received, and stays the same object until the roots change. `roots.close()` stops the view. It is
idempotent, and the view delivers nothing after it. `subscriber.close()` closes every view too, without
calling its handlers.

Each `root.namespace` is the prefix followed by the root's `id`. Hand it to `want()` with
`generations: true`, as above, to follow that root's media across its publisher's reconnects and
rotations. Unwant the key when the view removes the root.

What the view reports, and when:

- The load comes about one round trip and 50 ms after the call.
- A publisher's clean `close()` removes its root about 105 ms later on the same relay, and about 210
  ms later from another relay of the cluster. The view waits 100 ms after the relay withdraws a
  root's last namespace before it removes the root.
- A crashed or frozen publisher stays announced until the relay's idle timeout. The view removes its
  root 10 to 13 s after the crash for a publisher in a browser, about 3 s after it for one in Node or Python.
- A publisher's token rotation reports nothing. Neither does the subscriber's own rotation.
- While the subscriber reconnects, the view keeps its last state. Once the new connection has
  loaded, one `onChanged` reports what changed meanwhile, with additions and removals together. A
  root whose removal was already pending when the connection dropped can be removed in a later call.

`onError` runs only for a failure that no retry fixes, such as a relay without namespace discovery.
The view has closed by then. See the [publishing-roots contract](../spec/behavior.md#publishing-roots).

### Presence: a document and a heartbeat for each root

A root tells you that something is announced. It does not tell you who it is, and a frozen publisher
stays announced for about 10 s. The presence helpers in `@caprid/relay/media` cover both. Each party
publishes a small JSON document that describes it and resends it as a heartbeat. Everyone else reads
those documents and learns within 6 s when a party stops sending.

```ts
import { createPresenceView, publishPresence } from '@caprid/relay/media';

interface Profile {
  name: string;
  handRaised: boolean;
}

// Every party: describe yourself on your own supervised publisher.
const me = publishPresence<Profile>(publisher, { name: 'Ada', handRaised: false });

// Check what other parties sent. A throw skips that document.
function parseProfile(value: unknown): Profile {
  const { name, handRaised } = value as Partial<Profile>;
  if (typeof name !== 'string' || typeof handRaised !== 'boolean') throw new TypeError('not a profile');
  return { name, handRaised };
}

const room = createPresenceView(
  subscriber,
  { prefix, parse: parseProfile },
  {
    onChanged({ joined, left, updated, stale, resumed, present, initial }) {
      for (const member of joined) console.log(initial ? 'here' : 'joined', member.id, member.document.name);
      for (const member of left) console.log('left', member.id);
      for (const member of updated) console.log('updated', member.id, member.document);
      for (const member of stale) console.log('stale', member.id);
      for (const member of resumed) console.log('resumed', member.id);
      render([...present.values()].filter((member) => !member.stale));
    },
  },
);

// Later: change the document. The helper sends it only if its JSON changed.
me.update({ ...me.document, handRaised: true });
```

`publishPresence(publisher, document)` registers a `presence` track on the supervised publisher and
serves the document on it. The document goes out when a viewer subscribes, on every `update()` that
changes its JSON, and again every 2 s (`PRESENCE_HEARTBEAT_MS`) as a heartbeat. `me.document` is the
latest document you gave. Presence lasts as long as the publisher. To leave, close the publisher:

```ts
await publisher.close(); // viewers report you as left once the relay withdraws your namespace
```

`createPresenceView(subscriber, { prefix, parse }, { onChanged })` follows the publishing roots
under the prefix and reads each root's document. A root with a document is a **member**. A member
has the root's `id` and `namespace`, its newest `document`, `since` (when the view first read it, as
`Date.now()`), and `stale`. A change carries five lists:

- `joined`: members whose first document arrived. On the first call, everyone who had one at the
  load.
- `left`: members whose root stopped publishing.
- `updated`: members whose document changed.
- `stale`: members that sent nothing new for three heartbeats (6 s). A stale member is still
  announced, so it stays in `present` with `stale: true`. Most UIs hide it, as `render` does above.
- `resumed`: stale members that sent a document again.

`present`, `initial`, `room.loaded`, `room.present` and `room.close()` mean what they mean on a
publishing-roots view. The first call waits until every root present at the load has a document, for
at most 1 s. A root that never publishes a presence document is never a member. Use
`publishingRoots()` to see it.

Without `parse`, documents are the parsed JSON, typed `unknown`. Treat a document as untrusted input.
Any party whose token can publish under the prefix can send any JSON. The view reports a document
that `parse` rejects nowhere, so log inside `parse` if you want to see those.

To check the document type at both ends, define a [typed track](#typed-tracks) and pass it as `track`
to both helpers in place of `parse`. Its codec encodes and checks each document, and a publisher whose
document does not match the view's type no longer compiles:

```ts
const Presence = defineTrack(PRESENCE_TRACK, jsonCodec(parseProfile));
const me = publishPresence(publisher, { name: 'Ada', handRaised: false }, { track: Presence });
const room = createPresenceView(subscriber, { prefix, track: Presence }, { onChanged });
```

`createPresenceView` throws a `RelayError` with code `CLOSED` if its subscriber is already closed,
and so does `publishingRoots()`.

How fast a view learns that a member has gone:

| What happened | What the view reports | When |
| --- | --- | --- |
| The member closed its publisher | `left` | About 105 ms later on the same relay |
| The member crashed or froze | `stale` | 6 s after its last heartbeat, with the default 2 s heartbeat |
| The member crashed or froze | `left` | At the relay's idle timeout: 10 to 13 s later in a browser; about 3 s after a crash in Node, before `stale` |

To change the track name or the heartbeat, pass the same `track` and `heartbeatMs` to both
`publishPresence` and `createPresenceView`. The track format is plain JSON with no added fields, so
any MoQ client can read it. See the [presence track](../spec/media-layer.md#presence-track).

### Select one kind of party with a label

To list one kind of party, put a label in the namespace before the id, and view the prefix that ends
with the label:

```ts
const ada = await connectSupervisedPublisher({ url, namespace: ['room', id, 'participant', 'ada'], getToken });
const scribe = await connectSupervisedPublisher({ url, namespace: ['room', id, 'bot', 'scribe'], getToken });
ada.registerTrack({ track: 'video' });
scribe.registerTrack({ track: 'notes' });

const participants = subscriber.publishingRoots(
  { prefix: ['room', id, 'participant'] },
  { onChanged: ({ present }) => console.log('participants', [...present.keys()]) },
);
const bots = subscriber.publishingRoots(
  { prefix: ['room', id, 'bot'] },
  { onChanged: ({ present }) => console.log('bots', [...present.keys()]) },
);
```

This prints `participants [ 'ada' ]` and `bots [ 'scribe' ]`. The relay filters by prefix, so it
sends the participants view nothing about bots. A label after the id, or inside a presence document,
would make every viewer discover everything and filter it locally.

The view's prefix must end one field above the ids. With this layout a view on `['room', id]` loads
empty, because every generation is three fields below it.

### Things to check

- **An empty list with no error can mean a token problem.** If the subscriber's token does not grant
  the prefix, the relay accepts the request and sends nothing. The view loads empty, and `onError`
  never runs.
- **A publisher needs a track to be listed.** A publisher announces its namespace when it registers
  its first track. `publishPresence` registers one.
- **Handlers must be synchronous.** Passing an `async` `onChanged` or `onError` throws a `TypeError`
  from `publishingRoots()` or `createPresenceView()`. The SDK logs a handler that throws, and the
  view carries on.
- **The view includes you.** Your own publisher is a root under the prefix like any other. Skip your
  own `id` where it matters.
- **Views and wants can overlap.** One connection can hold a view on a prefix, more views on
  prefixes under it, and wants on the roots, all at once. They share one discovery request. Only
  [`namespaceEvents`](#discover-namespaces), on an unsupervised subscriber, refuses an overlapping
  prefix with `PREFIX_OVERLAP`.
- **A publisher's own reconnect can look like a leave.** A rotation opens the new connection before
  it closes the old one, so it reports nothing. A reconnect after a lost connection has no old
  connection to overlap with. If the relay sees the old connection close before the new one
  announces, the view removes the root and then adds it again, and a presence view reports `left`
  then `joined`. Want the root again when the view adds it, as the sample above does. If the old
  connection only went silent, a presence view can report `stale` then `resumed` instead.

## Publishing lifecycle

A dedicated publisher connection serves one namespace with multiple tracks. It uses a separate
transport from subscriber connections. It needs no camera, microphone, catalog, or timestamps. To
publish and subscribe on one connection, use [`connectRelay`](#publish-and-subscribe-on-one-connection):
its publications behave as described here.

Publishing follows Relay's announce-and-serve ingest flow. `registerTrack()` registers the track and
sends nothing. `write()` waits for the relay to subscribe upstream (demand) before it sends bytes.
Start a subscriber to create that demand. The default 10-second write deadline covers both the wait
for demand and the transport writes. A failed or cancelled write resets its stream, and leaves the
track open while the publisher connection stays open. The next explicit write uses a new group ID.
After a timeout or a change in the relay's subscription, choose fresh data or the next random-access
point, because you cannot withdraw bytes already delivered. If demand disappeared, the next write
waits for a new relay subscription.

The publisher announces the namespace once you register the first track. `publisher.announced`
settles when that announce has reached the wire. The relay acknowledges nothing more, and it routes
subscribes to the namespace about a round trip later. It rejects a subscribe that arrives before then
with request error 16 (`DOES_NOT_EXIST`), reason `unroutable`. A subscriber on another relay of the cluster waits
longer still, until its relay learns the route.

`subscribe()` does not retry. A subscriber has three ways to handle the race:

- wait for [discovery](#discover-namespaces) to report the namespace `announced`, which avoids the race.
- retry that rejection within its own budget, as the demo and the live smoke test do.
- use a supervised subscriber's `want`, which retries it for you.

A page that owns both sides awaits `announced` before it subscribes, which narrows the race but does
not close it. `announced` stays pending while no solicitation covers the namespace, and the
connection's closure rejects it if that comes first. The SDK handles its rejection in advance, so
you do not have to await it.

A token that grants no publishing at all never gets a solicitation, so the SDK fails it early. When
the connection's token is a JWT with a `get` claim and no `put` claim, `announced` rejects at once
with `NAMESPACE_NOT_SOLICITED`, and a write that would wait for demand fails with it at once instead
of timing out. This usually means the page connected with a viewer's token. The connection and the
tracks stay open, but nothing will publish until you connect with a token whose `put` claim covers
the namespace. The SDK reads the claims without verifying them and checks nothing else: a token
whose `put` grants some other namespace still reports `NAMESPACE_NOT_SOLICITED` at the write
deadline.

Each write copies its bytes and sends one independent group containing one object. The payload is a
`Uint8Array`. The SDK accepts any other `ArrayBufferView` and copies the raw bytes it spans. A
string, an `ArrayBuffer`, or an array throws a `TypeError` before the write starts, so the track stays
usable. Await each write, because a concurrent call rejects rather than growing a queue. Completion
means the transport accepted the complete group, not that a viewer acknowledged it. The publisher
neither replays nor retains an object after it is sent. Late-subscriber behavior also depends on
relay caching and subscription filters. A failed write may have delivered partial data, and nothing
retries it.

Optional `trackProperties` on `registerTrack()` and `properties` on `write()` carry explicit protocol
metadata. Property types, and the values of even types, must be non-negative integers up to
`Number.MAX_SAFE_INTEGER`, the largest value the core's varint carries. Values of odd types must be
`ArrayBufferView`s, and the SDK copies their raw bytes. An invalid property throws a `TypeError`
naming the property index before the track registers or the write starts. A `RangeError` at the same
point covers:

- a byte value longer than 65535 bytes.
- `trackProperties` that encode to more than 65525 bytes (what `SUBSCRIBE_OK` has room for).
- `trackProperties` with more than 64 pairs (the relay's limit).
- `trackProperties` with a `0x0E` above 255, or a `0x22` other than 1 or 2 (values draft 22 rules out).
- object `properties` on `write()` that encode to more than 64 KiB, which the relay drops silently.

The three `trackProperties` cases would leave the track unsubscribable. The SDK measures the encoding
with the core's own encoder, so an oversized property never opens a stream. The SDK adds no default
timescale, timestamp, or LOC media packaging. An object's payload is limited to 16 MiB.

`prop.int` and `prop.bytes` build a property in the form its type requires, and check it when it is made
rather than at the write. `prop.int` throws a `TypeError` for an odd type, and `prop.bytes` for an even
one. On the way back, `intProperty`, `bytesProperty` and `publisherPriorityOf` return the value already
narrowed, or `undefined` when there is none. `@caprid/moq-media` adds `locTimescale` and `locVideoConfig`:

```ts
import { intProperty, OBJECT_DELIVERY_TIMEOUT, prop } from '@caprid/relay';

const trackProperties = [prop.int(OBJECT_DELIVERY_TIMEOUT, 500)];
const timeoutMs = intProperty(trackProperties, OBJECT_DELIVERY_TIMEOUT); // number | undefined
```

The SDK encodes properties as supplied, but subscribers see the relay's output. The relay strips
most object properties: only the object Timestamp (`0x10`, or the older `0x06`) survives, rescaled
to microseconds by the declared Timescale (`0x08`). The relay drops
every other object property, Video Config included. Tracks without a declared Timescale, and objects
without a Timestamp, get relay-clock timestamps. Declaring
`trackProperties: [{ type: 0x08, value: 1_000_000 }]` keeps supplied Timestamp values unchanged.

Every `SUBSCRIBE_OK` carries the relay's track properties, not the publisher's: `0x08` = 1,000,000,
`0x0E` = 128 unless the publisher set it, and `0x22` = 2. The relay would refuse every subscriber to a
track whose `0x0E` or `0x22` is out of range, or that has more than 64 track properties. That is why
`registerTrack()` refuses those. A
subscription with `parameters: { includeProperties: 0 }` gets no track properties, and objects with
no properties at all, not even a Timestamp. Keep application metadata that must arrive intact in
payloads, and read the received track timescale when you interpret timestamps. See
[Relay property handling](../spec/behavior.md#relay-property-handling) for the observations and media
guidance.

`track.close()` cancels an outstanding write and ends that track, and other tracks keep running.
`publisher.close()` ends all tracks, retracts the namespace, and waits for the transport to shut
down. You cannot reuse a track name within a publisher connection, even after its writer closes.

### Publish and subscribe on one connection

`connectRelay` opens one connection that subscribes as `connectRelaySubscriber` does and publishes any
number of namespaces. A participant in a room needs one connection and one token for both directions:

```ts
import { connectRelay } from '@caprid/relay';

const session = await connectRelay({ getToken });
const me = session.publish(['room', 'p', myId]);
const video = me.registerTrack({ track: 'video' });

session.subscribe({ namespace: ['room', 'p', theirId], track: 'video' }, { onObject: render });
for await (const event of session.namespaceEvents({ prefix: ['room', 'p'] })) {
  // Everyone else under the prefix: the relay never reports this connection's own namespaces.
}
```

`publish()` returns a `RelayPublication`. Its tracks work as on a publisher connection, and
`announced` settles the same way. Publish another namespace with another `publish()` call. The token
must grant every namespace the connection publishes and every one it subscribes to.

- `publication.close()` ends that namespace's tracks, waits for their last groups, and withdraws the
  namespace. The connection stays open. The namespace stays taken on this connection.
- If the relay stops soliciting a namespace, only its publication ends: `publication.closed` resolves
  with a `NAMESPACE_ENDED` error, and its writes fail with it. A publisher connection would end
  instead.
- The relay does not route the connection's own announcements back to it. Its discovery leaves them
  out, and subscribing to one of its own tracks is refused with request error 16.
- `session.close()` closes every publication, then the connection.

`connectSupervisedRelay` does the same and reconnects. Each connection is one generation, and by
default every root you publish is served as the root followed by that generation's field, so all of
a client's namespaces move to a new connection together (pass `{ generations: false }` to
`relay.publish` to keep a root's namespace across connections instead):

```ts
import { connectSupervisedRelay } from '@caprid/relay';

const relay = await connectSupervisedRelay({ getToken, onStatus: (status) => showStatus(status) });
const me = relay.publish(['room', 'p', myId]); // served as room/p/<myId>/<generation>
const video = me.registerTrack({ track: 'video' }); // the writer outlives the connections

relay.publishingRoots(
  { prefix: ['room', 'p'] },
  {
    onChanged({ added, removed }) {
      // Your own root is not reported: the relay never routes a connection's own announcements back to it.
      for (const root of added) {
        relay.want(`video/${root.id}`, { namespace: root.namespace, track: 'video', generations: true }, { onObject: render });
      }
      for (const root of removed) relay.unwant(`video/${root.id}`);
    },
  },
);
```

It has every `want()` and `publishingRoots()` feature of the supervised subscriber, and the track
writers of the supervised publisher. If the relay stops soliciting one of your roots, the whole
connection is replaced, so every root moves to the next generation together.

### Text and JSON

Track and group writers provide `writeText(text, options?)` and `writeJSON(value, options?)`.
They encode one complete object as UTF-8, and accept the same options as `write()`, including
properties and the track write's abort signal. The group helpers also accept an object status.
Await each call. The usual demand, deadline, cancellation, and encoded byte-size limits apply. An
encoding or serialization error leaves the writer usable.

Call the exported readers explicitly in an object callback:

```ts
import { type MoqtObject, readJSON, readText } from '@caprid/relay';

// For a text track:
const onTextObject = (object: MoqtObject) => console.log(readText(object));
// For a JSON track:
const onJSONObject = (object: MoqtObject) => console.log(readJSON(object));
```

`readText(object)` returns a string, keeps a leading U+FEFF, and throws on malformed UTF-8.
`readJSON(object)` returns `unknown`, and throws on invalid UTF-8 or JSON, so validate its shape in
application code. To skip malformed objects, catch decoding errors in the callback. Empty text is
valid, and an empty JSON payload is not. Neither reader changes the object or its metadata.

`writeJSON` uses `JSON.stringify`, with its usual omission rules. A top-level value that produces no
JSON (`undefined`, a function, or a symbol) throws a `TypeError`, as do unsupported values such as
cyclic objects or a bigint. So do `NaN`, `Infinity`, a `Map` or a `Set` anywhere in the value, which
`JSON.stringify` alone would write as `null` or without their entries; the error says where the value
is. Convert a `Map` with string keys with `Object.fromEntries(map)`, any other `Map` with `[...map]`,
and a `Set` with `[...set]`. A `toJSON` method still replaces its value, and what it returns is
checked the same way. `readJSON` uses `JSON.parse`. Neither adds
schema validation or content-type properties. `writeText` uses `TextEncoder`, which turns unpaired
UTF-16 surrogates into replacement characters. Raw byte `write()` and subscriptions stay available.

### Typed tracks

`readJSON` returns `unknown`, and nothing ties the track a subscriber names to the one a publisher
registered. A typed track fixes both: define the track's name and how its payloads are encoded once,
share the definition between the two ends, and the payload type follows the track from the writer to
the handlers.

```ts
import { defineTrack, jsonCodec } from '@caprid/relay';
import { z } from 'zod';

const ChatMessage = z.object({ from: z.string(), text: z.string() });
export const Chat = defineTrack('chat', jsonCodec(ChatMessage.parse));

// Publisher: the writer also takes values.
const chat = publisher.registerTrack({ track: Chat });
await chat.writeValue({ from: 'ada', text: 'hi' });

// Subscriber: onValue gets the decoded, checked value.
subscriber.subscribe(
  { namespace, track: Chat },
  {
    onValue: (message) => show(message.from, message.text),
    onDecodeError: (error, object) => console.warn('skipped object', object.groupId, error),
  },
);
```

- `jsonCodec(parse)` encodes as `writeJSON` does and passes each parsed payload through `parse`. Any
  function that returns the value or throws works, so a schema library is optional. Without `parse`
  the values are `unknown`. To trust the publisher without checking, say so:
  `jsonCodec((value) => value as ChatMessage)`.
- For another encoding, pass your own codec: an object with `encode(value): Uint8Array` and
  `decode(payload): T`.
- `onObject` still sees every object, first. An object that only marks the end of a group or track
  has no value and never reaches `onValue`. A payload the codec refuses goes to `onDecodeError`, or
  to `console.error` without one, and the subscription carries on.
- A typed track works everywhere a live track name does: `registerTrack` on every publisher kind,
  `subscribe`, `subscribeSwitchable` and a supervised subscriber's `want`. Elsewhere, such as
  `subscribeEvents` or fill objects, decode with `Chat.read(object)`.
- The definition is only a name and a codec. It is not sent, and it does not include the namespace,
  which you pass beside it as before. A subscriber that names the track as a string still reads it.

### Multi-object groups and relay demand

For media, use `openGroup()` to put multiple objects on one stream. Each object gets the next ID,
starting at 0, and `group.close()` sends the group's FIN. A group, such as a video GOP, then pays for
one stream instead of waiting for a FIN on every frame. Pass the first object to
`openGroup({ payload, properties })` to send it as object 0. Its delivery timeout then counts the
wait for the stream, which a bare `openGroup()` has no object to charge.

```ts
import { RelayError, type RelayGroupWriter } from '@caprid/relay';

const video = publisher.registerTrack({ track: 'video', writeTimeoutMs: 10_000 });
const lifetime = new AbortController();
let group: RelayGroupWriter | undefined;
try {
  group = await video.openGroup({ signal: lifetime.signal });
  for (const frame of encodedGop) {
    await group.write(frame.bytes, { properties: frame.properties });
  }
  await group.close();
} catch (error) {
  group?.abort(error);
  // The relay replaced or ended its subscription while the group opened or was written, as when the first viewer is
  // on another relay (below): the group is gone, and the track carries on. Start the next group at the next keyframe.
  if (!(error instanceof RelayError && error.code === 'SUBSCRIPTION_CHANGED')) throw error;
}
```

Only one write or open group may occupy a track, and you must await a group's writes and close one
at a time. The deadline applies separately to opening the group (including demand), to each object
write, and to closing it. Idle time between group operations has no limit. These reset the group and
free the track for another group: `group.abort(reason)`, the group's optional `AbortSignal`, a relay
re-subscription, and an operation failure. Start the next group at a random-access point. A local
payload or property validation error leaves the group usable. `group.closed`, `group.groupId`, and
`group.objectCount` report its state, and the count includes only objects the transport accepted.
Empty payloads may carry `status: 'end-of-group'` or `'end-of-track'`. At this level, application
queues and frame dropping are up to the application. For encoded media, the frame writer below
handles both.

`track.hasDemand` reports whether the relay has an upstream subscription for the track now, so that
a write would proceed at once. `track.closed` tells a retired track apart from a track that waits for
demand. `track.demandChanges()` yields the current demand state first, then one value per change in
the relay's subscription. It yields `true` when the relay subscribes or replaces its subscription
(so `true` can repeat), and `false` when that subscription ends. It ends when the track ends. For
example, a catalog can be sent again on each relay subscription:

```ts
for await (const demanded of catalog.demandChanges()) {
  if (demanded) await catalog.write(catalogBytes);
}
```

Breaking the loop releases its observer. A consumer that drives the iterator by hand can call
`return()` to release the observer, including a pending `next()`.

Demand is the relay's own subscription. It is not a viewer count, and it is not a liveness signal.
The relay fans one upstream subscription out to every downstream viewer, so a second viewer produces
no new `true`, and the relay serves it from its cache. The relay cancels the
subscription about one round trip after the last viewer leaves. The next viewer then brings a new
`true` and a re-send. A viewer that resubscribes on the same connection within about 30 seconds can
receive the relay's cached copy before the re-sent one. `true` does not prove anyone is watching.
Write only state that is safe to serve from cache and to receive more than once.

Pausing an encoder while there is no demand is safe, because a frame written then reaches no viewer.
Resume at a keyframe, which a frame writer asks for through `keyframeNeeded`. When the first viewer
is on another relay, or is a moq-lite viewer (such as `@moq/watch`) on any relay, the publisher's
relay subscribes once to look up the track's info, cancels about 50 ms later, and subscribes again.
Demand goes `true`, `false`, `true`. Objects written during that first subscription reach no viewer,
so do not rely on the first objects after demand begins. See
[relay demand](../spec/relay-interop.md#relay-demand) and
[a viewer on another relay](../spec/relay-interop.md#a-viewer-on-another-relay).

`@caprid/relay/media` has both loops ready-made. They are the building blocks of
`publishBroadcast` and of the [bring-your-own-encoder example](examples/own-encoder/README.md):

- `createCatalogService(track, document)` sends a document again on every relay subscription, and
  retries a failed send while demand remains. It has no `update`: for a catalog that changes, such as
  when the resolution changes, use `createDocumentService`.
- `createDocumentService(track)` does the same for a document you replace with `update(document)`,
  such as a media timeline. It also sends the latest document on each update while the relay is
  subscribed. The document goes out whole, as one object of at most 16 MiB, and `update` throws a
  `RangeError` for more bytes than that. Split large state across several tracks, each with its own document
  service, rather than chunking one document.
- `createFrameWriter(track)` maps encoded frames onto groups. By default a keyframe opens a group
  and deltas append to it, and audio, whose every frame is a keyframe, goes out in 100 ms groups
  (`groupDurationUs` to change it), so the relay handles 10 groups a second rather than 50. For
  audio, `grouping: 'duration'` is better still: it ends each group with its last frame instead of
  when the next one comes, and refuses a frame that has neither `timestampUs` nor a LOC Timestamp.
  `grouping: 'frame'` gives one group per frame, for low-rate standalone values such as events.
  Never use it for audio or video: one group per media frame puts unnecessary load on the relay
  network. So does audio under `grouping: 'keyframe'`, or under the default when its frames have no
  timestamps. A writer that keeps up more than 20 single-frame groups a second warns once
  (`CAPRID_RELAY_FRAME_GROUPING_RATE`). The writer skips frames the relay has no subscription for
  instead of waiting on the deadline, and resumes at the next keyframe after any failure.
- `createReplaceableTrack(publisher, { track, catalog: { service, build } })` publishes frames on a
  track that `replace()` swaps for a new one (`audio-2`, `audio-3`, ...), listed in the catalog in the
  old one's place, as a voice agent does when it is talked over. What the old track has not sent is
  dropped. A listener finds the new track with `@caprid/moq-media`'s `findReplacementTrack`
  ([track replacement](../spec/media-layer.md#track-replacement)).

A frame writer's `write(frame)` resolves to what became of the frame (`'sent'`, `'skipped'`,
`'stale'`, `'dropped'`, `'interrupted'`, or `'ended'`) rather than rejecting. It rejects only for a
caller error, such as a malformed or oversized frame or an exception from your `stale` predicate,
and with `CLOSED` after your own `close()`. You may call it from a
WebCodecs output callback without awaiting it. The writer serves frames in call order. When more
than `maxBacklog` frames wait behind the one being written, it drops frames rather than queueing
them. `maxBacklog` defaults to 8 for video with deltas; for audio at the default grouping, and under
`'duration'` and `'frame'`, there is no default bound, so no frame is dropped for the backlog, and memory is unbounded while delivery is blocked.
For self-paced (synthetic or file-backed) publishers—live capture is already wall-clock paced
upstream—a pacing loop that stalls (for example during a GC pause) and bursts more than `maxBacklog`
frames to catch up will drop the backlog and open GOP; skip missed ticks instead of bursting, raise
`maxBacklog` for multi-channel server publishers, and monitor event-loop lag. `writer.keyframeNeeded` and
`onKeyframeNeeded` say when the next frame must be a keyframe, so an encoder can force one. That happens after a demand change, a failure, a stale frame, or a drop.
The writer needs it until a keyframe is written, so ask once and wait while the encoder still holds that frame.
Keyframes a frame apart give players a target latency too short for the audio.
`@caprid/moq-media`'s `LocFrame` is a frame in the shape the writer takes.

```ts
import { createFrameWriter } from '@caprid/relay/media';

let forceKeyframe = false;
const writer = createFrameWriter(video, { onKeyframeNeeded: () => (forceKeyframe = true) });
// VideoEncoder output callback:
void writer.write(chunkToLocFrame(chunk, { videoConfig })).then((outcome) => {
  if (outcome.kind === 'ended') stop(outcome.error);
});
```

A custom transport whose sink writes or closes asynchronously must honor the writable controller's
abort signal, to interrupt them and reset the underlying stream, as browser WebTransport does. A
generic `WritableStream` sink that ignores the signal can finish its in-flight close after an abort.

## Publishing media

In a browser, [`@caprid/relay-browser`](packages/relay-browser/README.md) captures, encodes and publishes
for you. Start there. If you have your own encoder, use the [building blocks](#bring-your-own-encoder)
underneath. For existing media files, the optional
[Mediabunny adapter](packages/moq-mediabunny/README.md) maps demuxed packets, as the
[file publishing example](examples/mediabunny/README.md) shows.

### Publish a camera and a microphone

```sh
npm install @caprid/relay @caprid/relay-browser
```

```ts
import { connectSupervisedPublisher } from '@caprid/relay';
import { publishBroadcast, voiceConstraints } from '@caprid/relay-browser';

const media = await navigator.mediaDevices.getUserMedia({ video: true, audio: voiceConstraints });
const publisher = await connectSupervisedPublisher({ getToken, namespace: ['room', roomId, myId] });
const broadcast = publishBroadcast(publisher, {
  video: media.getVideoTracks()[0],
  audio: media.getAudioTracks()[0],
  audioContext, // created or resumed in the user's click
  presence: { name: 'Ada' },
});

const main = broadcast.feed('main');
await main?.replace('audio', null); // mute
await main?.replace('audio', media.getAudioTracks()[0]); // unmute
await main?.replace('video', otherCamera); // switch devices

await broadcast.close(); // viewers get `ended`
await publisher.close(); // and you leave the room
```

The encoders keep running through a dropped connection, and viewers resume at the next keyframe. With
`presence`, the broadcast publishes your document and adds a `media` key with the state of each track. A
[presence view](#presence-a-document-and-a-heartbeat-for-each-root) on the room then shows who is muted.
Close the broadcast before the publisher. Aborting the `signal` you gave `connectSupervisedPublisher` closes
the publisher at once, and viewers get no end catalog.

### Share a screen beside the camera

A broadcast can have several feeds. Each is a picture and its sound, such as a camera and its microphone. Add the
screen share to the broadcast you already have, rather than publishing a second one:

```ts
const display = await navigator.mediaDevices.getDisplayMedia({ video: true, audio: true });
const [screen] = display.getVideoTracks();
broadcast.addFeed('screen', { video: screen, audio: display.getAudioTracks()[0], audioProfile: 'music' });
screen.onended = () => broadcast.removeFeed('screen'); // the browser's own "stop sharing" button
```

Viewers of the same broadcast get the new feed in a catalog update and play it on the clock the camera already plays on, so
the two stay in sync. See [picture-in-picture](#picture-in-picture) for their side. If the browser cannot encode the
screen, `onEvent` gets `feed-failed`, and the camera goes on.

### An example, and two limits

The [WebCodecs example](examples/webcodecs/README.md) is a small room built this way. It has a roster, mute
buttons, and a log line when somebody leaves.

Two limits to plan for:

- Browsers throttle timers in a background tab, and video capture runs on a timer. The video a hidden tab
  publishes can slow to about a frame a second. The microphone goes on.
- In Safari, pass `createWebSocketTransport()` as `createTransport` on both connections. See [Safari](#safari).

### Publishing voice

A voice participant is a broadcast with no video:

```ts
const media = await navigator.mediaDevices.getUserMedia({ audio: voiceConstraints });
const broadcast = publishBroadcast(publisher, { audio: media.getAudioTracks()[0], audioContext });
```

**Constraints.** `voiceConstraints` is `{ echoCancellation: true, noiseSuppression: true, autoGainControl: true,
channelCount: 1 }`. Pass it to `getUserMedia`, because the browser applies its voice processing at capture and
no later step can turn it on. For music or tab audio, turn all three off and set `audioProfile: 'music'`.

**Encoder.** `voiceEncoderConfig` is the default, so you pass nothing to use it. It is Opus in `voip` mode at
32 kbps mono, in 20 ms frames, with DTX on. A browser that refuses the full configuration gets a minimal
one with the same bitrate. To change a setting, pass a whole configuration as `audioEncoder`:

```ts
import { publishBroadcast, voiceEncoderConfig } from '@caprid/relay-browser';

publishBroadcast(publisher, {
  audio: microphone,
  audioContext,
  audioEncoder: { ...voiceEncoderConfig, opus: { ...voiceEncoderConfig.opus, usedtx: false } },
});
```

- **DTX** sends almost no packets during a silence. Turn it off, as above, when the listener is a program that
  measures silence by counting frames, such as a voice bot that waits for the end of a sentence. The
  package turns it off by itself in browsers whose encoder would lose the silence from the timeline, Chromium
  among them.
- **In-band FEC** is off. A WebCodecs `AudioDecoder` cannot use it. The SDK's audio player decodes Opus with libopus
  and can, so if all your listeners play with it, `useinbandfec: true` with `packetlossperc: 10` recovers single
  lost frames.

**Echo cancellation and the player.** The browser's echo canceller removes what it hears the page play. In Chromium
it hears only audio that WebRTC plays, so Web Audio output comes back through the microphone. The fix is on the
listening side of the same page. Pass `echoCancellation: true` with the watcher's `audio`:

```ts
watchBroadcast(subscriber, ['room', roomId, theirId], { audio: { context, echoCancellation: true } });
```

The watcher then plays through a local WebRTC loopback in Chromium. Firefox and Safari cancel echo from all page
output and ignore the option. You need both halves, `echoCancellation` in the microphone's constraints and in the
watcher's options. If you build your own player, call [`createEchoCancellationLoopback`](#playing-audio) yourself. To replace
the browser's processing with your own, pass an audio processor as `audioProcessing`. It must be made on the
`audioContext` you pass.

The [voice bot page](examples/voice-bot/README.md) uses all of this against a bot in Python.

### Bring your own encoder

The optional [@caprid/moq-media format package](packages/moq-media/README.md) provides LOC
properties, independent MSF catalogs, source URLs, and mapping for native WebCodecs chunks and
configs. It depends only on `@caprid/moq-core`. With the frame writer and the catalog service from
`@caprid/relay/media`, it turns encoded chunks into a broadcast that `watchBroadcast` plays. The
[bring-your-own-encoder example](examples/own-encoder/README.md) does it in one file, from `VideoEncoder` to
catalog.

Serve the catalog before you gate encoding on demand. Viewers read the catalog first, and only then
subscribe to the video track, which is what gives it demand. If the catalog waits for the encoder's
first output, and the encoder waits for `track.hasDemand`, neither ever starts, and no viewer gets
video. Either build the catalog from the encoder configuration you already know, or encode
regardless of demand until the first decoder configuration arrives, as the example does:

```ts
// Encode until the catalog exists (`video` holds its decoder config), then only while the track has demand.
if (!video || track.hasDemand) encoder.encode(frame, { keyFrame });
```

Some encoders write an H.264 level that does not exist, and decoders refuse it. `buildMsfCatalog` corrects the level it
lists. Run the avcC through `correctAvcLevel` before you pass it to `chunkToLocFrame`, so each keyframe carries the
corrected one too.

For audio, pass `grouping: 'duration'` to the frame writer.

## Subscribing to media

### Watching a broadcast

In a browser, `watchBroadcast` from [`@caprid/relay-browser`](packages/relay-browser/README.md) reads the catalog and
plays the video and the audio in sync:

```ts
import { canvasRenderer } from '@caprid/moq-media';
import { connectSupervisedSubscriber } from '@caprid/relay';
import { watchBroadcast } from '@caprid/relay-browser';

const subscriber = await connectSupervisedSubscriber({ getToken });
const watcher = watchBroadcast(subscriber, ['room', roomId, theirId], {
  render: canvasRenderer(canvas),
  audio: { context }, // audio waits until the context runs: resume it in a click
  onEvent(event) {
    if (event.type === 'state' && event.state === 'ended') showEnded();
    if (event.type === 'feed-state' && event.state === 'stalled') showSpinner();
  },
});
```

`ended` means that the publisher closed its broadcast, or has been gone for 30 s. `stalled` means that no frame was
shown for about a second. The publisher may have a bad network, or may have switched its video off, which its
[presence](#publish-a-camera-and-a-microphone) says.

When a publisher loses its connection, its feeds are `stalled`, and they play on by themselves once it reconnects.
You don't need to watch the broadcast again. The watcher can't tell a lost connection from a crash, so after a crash
the tile stays `stalled` for up to 30 s after the relay notices. If you want it gone sooner, remove the tile and close
its watcher when the [presence roster](#presence-a-document-and-a-heartbeat-for-each-root) reports that the member left.
A member whose connection drops also leaves the roster, and joins again when it is back.

A viewer can fall behind, for example when its network stalls and the relay then delivers everything it held. The
`catchUp` option decides what the viewer gets next:

- **If you're building a call or a live chat, leave `catchUp` on.** It is the default. Once frames have kept arriving
  late for about a second (less with short keyframe intervals, and a quarter of a second while the broadcast has no
  video), the viewer skips what it missed and goes back to live.
  The picture freezes until the next keyframe after that, and the package publishes one every 2 s by default. The words
  said in between are lost, but people can go on talking to each other without a delay.
- **If you're building one-to-many viewing, such as a live stream player, pass `catchUp: false`.** The viewer does not
  skip to live because it fell behind. Frames that arrive too late are dropped, so the picture can freeze. Once the
  delay has held steady for the clock's target latency, 2 s to start with or 500 ms with no video, playback goes on from the late frames. The
  viewer then stays that far behind live for as long as frames keep arriving that late. If the backlog clears and
  frames arrive more than the target latency ahead of playback, the viewer does jump forward.

```ts
watchBroadcast(subscriber, namespace, { render, audio, catchUp: false });
```

#### Picture-in-picture

When a participant also shares a screen, the broadcast has two feeds, `main` and `screen`. Leave out `render` and `audio`, and
play each feed where you want it:

```ts
const watcher = watchBroadcast(subscriber, namespace, {
  onEvent(event) {
    if (event.type !== 'feeds') return;
    for (const feed of event.added) {
      const canvas = feed.name === 'screen' ? largeCanvas : insetCanvas;
      feed.play({ render: canvasRenderer(canvas), audio: { context } });
    }
    largeCanvas.hidden = !watcher.feed('screen'); // the share stopped
  },
});
```

Where the canvases go is up to your layout. `feed.pause()` stops a feed you don't show, and stops its download too.

The rest of this section covers the building blocks, for a player of your own.

### Read the tracks yourself

A player reads the same tracks back. Read the catalog first. `parseMsfCatalog` from
[@caprid/moq-media](packages/moq-media/README.md) lists the tracks and their decoder configurations.
The catalog track can also deliver an empty object that only marks the end of a group or of the track.
`parseMsfCatalog` throws on it, so skip objects whose `status` is not `'normal'`.
Pick a track by its `kind`: `tracks.find((track) => track.kind === 'video')` is a video track with a
codec, which `videoDecoderConfigFromTrack` takes. A track with role `video` but no codec has kind
`'other'`, so the find skips it instead of handing the decoder a track it cannot decode.
After a stall, a track's objects can arrive out of order across group streams, and a raw
subscription delivers them as they arrive.

`createFrameSequencer({ clock })` from `@caprid/moq-media` turns one track's objects into frames in
decode order, and drops what is too late against the broadcast's playout clock. Pass
`grouping: 'frame'` for audio, where every frame decodes on its own, however many a group holds.
This is unrelated to the frame writer's `grouping: 'frame'`, which audio should not use.
`createFrameReader(sequencer, { onFrame })` from `@caprid/relay/media` returns subscription handlers
that drive the sequencer. It feeds the sequencer each event, calls `onFrame` synchronously with each
ready frame in decode order, and polls again when a wait the sequencer reports ends. Spread it into
`subscribe`, or into a supervised `want`, beside your own `onError`. It handles a want's
`onRestarted` and `onSwitched` too, so keep the want's `drainMs` at 0, the default. `reader.close()`
stops delivery. Cancel the subscription as well.

```ts
import { createFrameSequencer, createPlayoutClock } from '@caprid/moq-media';
import { createFrameReader, mediaSubscribeParameters } from '@caprid/relay/media';

const clock = createPlayoutClock(); // one per broadcast, shared by its tracks
const video = createFrameReader(createFrameSequencer({ clock }), {
  onFrame(frame) {
    if (frame.discontinuity) resetVideoDecoder(); // 'gap', 'resync' or 'restart'
    videoDecoder.decode(
      new EncodedVideoChunk({ type: frame.key ? 'key' : 'delta', timestamp: frame.timestampUs, data: frame.payload }),
    );
  },
});
const audio = createFrameReader(createFrameSequencer({ clock, grouping: 'frame' }), { onFrame: decodeAudio });
subscriber.subscribe({ namespace, track: 'video', parameters: mediaSubscribeParameters('video') }, { ...video, onError });
subscriber.subscribe({ namespace, track: 'audio', parameters: mediaSubscribeParameters('audio') }, { ...audio, onError });
```

`mediaSubscribeParameters(kind)` gives each subscription a subscriber priority that puts audio ahead
of video when your downlink is congested: 16 for audio and 96 for video, the values
`mediaTrackProperties` gives the publisher. moq-relay orders what it sends you by your subscriber
priority alone and ignores the publisher's, so without it audio waits behind video's backlog. Choose
the priority when you subscribe, because an `update()` ends the subscription. Pass other parameters
as the second argument, such as `{ locationFilter }`. A `subscriberPriority` there replaces the
default.

A frame's `timestampUs` is its LOC timestamp on the broadcast timeline, scaled by whichever
Timescale the object or the track declares. The clock's target latency is the lateness budget for
every track. By default it is twice the longest of the last four keyframe intervals the sequencer
reports, or 2 s before there are any. Under keyframe grouping, the sequencer drops a frame more than
that behind the clock's position along with its group, and resumes delivery at a later keyframe.
Under frame grouping, it drops a frame later than the clock's `lateDropUs` (40 ms by default). The
first frame after a skip, a resync, or a restart carries `discontinuity`, so reset the decoder there.
`sequencer.stats` counts delivered, late, and untimed frames, skipped groups, and resyncs.

The reader paces decoding, not display. Audio is the master. Report what is audible with
`clock.reportAudio(timestampUs, atUs)`. The [video player](#playing-video) asks
`clock.due(frame.timestamp)` before it shows each decoded video frame, whether to `wait` (for `waitUs`), `show`, or
`drop` it. A player of your own asks the same. Until audio is
reported or `due` is first asked, the clock is idle and nothing is late. With no audio, it paces by
the wall clock. The [@caprid/moq-media README](packages/moq-media/README.md) shows how to compute the
audible timestamp. See [media subscribing](../spec/behavior.md#media-subscribing) for the
sequencer's contract.

A broadcast with no video never reports a keyframe interval, so its clock would keep the 2 s
default. A lasting delay increase would then cost 2 s of silence before the reader resyncs. Create
an audio-only clock with `createPlayoutClock({ targetLatencyUs: AUDIO_ONLY_TARGET_LATENCY_US })`
(500 ms). `watchBroadcast` does this for you, and follows video that is added or dropped later.

### Playing audio

`createAudioPlayer({ context })` from `@caprid/moq-media` plays decoded audio, with no UI. Each
`player.addInput({ clock, decoderConfig })`, usually one per speaker, decodes the frames you push to
it. It holds them in an adaptive jitter buffer in an `AudioWorklet`, and reports what is audible to
`clock` about every 20 ms, so the clock follows the device and stays the master for any video. Pass
`input.push` as a frame reader's `onFrame`. Every input goes through its own `gain` into
`player.output`, one node for the whole mix, which you connect:

```ts
import {
  AUDIO_ONLY_TARGET_LATENCY_US,
  audioDecoderConfigFromTrack,
  createAudioPlayer,
  createFrameSequencer,
  createPlayoutClock,
} from '@caprid/moq-media';
import { createFrameReader } from '@caprid/relay/media';

const context = new AudioContext({ sampleRate: 48_000, latencyHint: 'interactive' }); // in a user gesture
const player = await createAudioPlayer({ context }); // one per context, shared by every speaker
player.output.connect(context.destination);

const clock = createPlayoutClock({ targetLatencyUs: AUDIO_ONLY_TARGET_LATENCY_US }); // one per broadcast
const input = player.addInput({ clock, decoderConfig: audioDecoderConfigFromTrack(audioTrack) });
const reader = createFrameReader(createFrameSequencer({ clock, grouping: 'frame' }), { onFrame: input.push });
subscriber.subscribe({ namespace, track: 'audio' }, { ...reader, onError });
// Later: reader.close(), cancel the subscription, input.remove(); player.close() when the call ends.
```

For Opus, the buffer starts at 60 ms. It grows by 40 ms after each underrun, and shrinks by 10 ms after each
2 s of smooth playback, never below 20 ms. It trims audio it held but never needed. Other codecs have
other defaults ([playing music or AAC](#playing-music-or-aac)). Decoded audio
reaches the worklet from the main thread, so a page whose main thread stalls for tens of
milliseconds can underrun at that floor. Such a page can pass `minJitterTargetUs: 40_000` to
`addInput`, the floor in earlier releases. The buffer stays under 400 ms, and under the clock's target latency less the
output delay and 40 ms. `input.stats` holds the underruns, the buffer depth and target, the frames
dropped as late, and the audio that was trimmed, concealed with silence, or cut.

A floor below the path's delay spread makes the buffer saw: it gives back down to the floor between
delay spikes, underruns on the next one, grows, and later trims what it no longer needs. A call
whose `stats.underruns` keeps climbing while `stats.jitterTargetUs` keeps coming back to the floor
wants a higher floor, if it can spend the delay. Setting `minJitterTargetUs: 80_000` (with no
reorder window) substantially reduces underruns on lossy or variable paths for about 50 ms of extra
latency ([measurements](../spec/relay-interop.md#voice-playout-tuning-on-0179)).

The player fills a lost Opus frame rather than playing silence. It decodes Opus with libopus
compiled to WebAssembly, which rebuilds the frame from the next frame's in-band FEC when the
publisher's encoder sent one, and otherwise conceals it (`stats.recoveredUs`, `stats.synthesizedUs`).
To get rebuilt frames, publish with in-band FEC on and an expected loss above 0.
`createAudioPlayer({ context, lossConcealment: false })` decodes with WebCodecs instead, as every other
codec does. A frame lost or dropped then plays as silence, and the decoder is kept through the gap. It
is replaced only at a gap over 1 s or after an error. A `resync` or `restart` flushes the buffer.

To join quickly, which is how the voice bot example's `listenAudio` starts, build the audio side while the
connection and the catalog are on their way, and subscribe to the audio track before the player exists. Create the
`AudioContext` inside the user's click and call `warmAudioPlayer(context)` there, before the connect: an
`AudioContext` created outside a gesture stays suspended, and the warm loads the worklet module and libopus while the
handshake runs, so `createAudioPlayer` later loads neither again. Subscribe to the audio track at once with the
catalog, by its conventional name `audio`, with the frame reader delivering into a frame hold, which keeps what arrives
until the input exists and then passes it on, in order, with nothing dropped:

```ts
import { createFrameHold, type SequencedFrame, warmAudioPlayer } from '@caprid/moq-media';

// In the click handler:
const context = new AudioContext({ sampleRate: 48_000, latencyHint: 'interactive' });
const warm = warmAudioPlayer(context); // worklet module and libopus at once; the handshake runs meanwhile
warm.catch(() => {}); // createAudioPlayer reports a failed load below
const subscriber = await connectRelaySubscriber({ url, getToken });

const clock = createPlayoutClock({ targetLatencyUs: AUDIO_ONLY_TARGET_LATENCY_US });
const hold = createFrameHold<SequencedFrame>();
const reader = createFrameReader(createFrameSequencer({ clock, grouping: 'frame' }), { onFrame: hold.push });
subscriber.subscribe({ namespace, track: 'audio' }, { ...reader, onError }); // before the catalog arrives
const audioTrack = await readCatalogAudioTrack(subscriber); // yours: subscribe to the catalog, take its audio entry

await warm;
const player = await createAudioPlayer({ context }); // loads nothing again
player.output.connect(context.destination);
const input = player.addInput({ clock, decoderConfig: audioDecoderConfigFromTrack(audioTrack) });
hold.release(input.push); // what arrived meanwhile, in order, then every frame as it comes
```

`input.joinPhases` records when the input was added, got its first frame, decoded it, first played and was first
audible, and `player.joinPhases` when the worklet module and libopus were ready.

`input.cut({ fromUs, untilUs })` drops received audio in a timeline range, whether held or arriving
later, as when a talker is interrupted. A talker that can stop mid-utterance, such as a voice bot,
lists an `interrupt` data track in its catalog, and writes an interrupt there when it stops. Apply
each one to the input that plays its track:

```ts
import { INTERRUPT_TRACK, parseInterrupt } from '@caprid/moq-media';

subscriber.subscribe(
  { namespace, track: INTERRUPT_TRACK },
  {
    onObject(object) {
      const interrupt = parseInterrupt(object.payload); // throws on a malformed payload
      if (interrupt.track === 'audio') input.cut(interrupt);
    },
  },
);
```

A talker can also list a `transcript` track with the text of what it says. Keep it in a
`Transcript`, cut it with the same interrupt, and show what playback has reached:

```ts
import { createTranscript, parseTranscriptSegment, TRANSCRIPT_TRACK } from '@caprid/moq-media';

const transcript = createTranscript();
subscriber.subscribe(
  { namespace, track: TRANSCRIPT_TRACK },
  { onObject: (object) => transcript.apply(parseTranscriptSegment(object.payload)) },
);
// With each interrupt: transcript.cut(interrupt, clock.position()).
const said = transcript.linesAt(clock.position()).map((line) => line.text);
```

See [spec/media-layer.md](../spec/media-layer.md#audio-player) for the rules and the reasons behind
them, and its [Interrupt track](../spec/media-layer.md#interrupt-track) and
[Transcript track](../spec/media-layer.md#transcript-track) sections for the conventions.

**Echo cancellation.** In a call the page also captures a microphone. Chromium's echo canceller
removes only audio that WebRTC played, so audio played straight from an `AudioContext` reaches the
other side again through the speakers. In Chromium, route the mix through a local WebRTC loopback
instead of connecting it to the destination:

```ts
import { createEchoCancellationLoopback } from '@caprid/moq-media';

const loopback = await createEchoCancellationLoopback(context, player.output); // rejects if it cannot connect
// loopback.setSinkId(deviceId) picks the output device; loopback.close() stops it.
```

Firefox and Safari cancel echo from all page output, so play directly there. The loopback adds the
WebRTC receiver's buffering, which no API reports. Set `player.outputDelayUs` if video must stay in
sync with the audio. The [voice bot page](examples/voice-bot/README.md) plays a
Python bot through the loopback while it publishes the microphone.

**Cleaning up the microphone.** `createAudioProcessor` from `@caprid/moq-media` runs the microphone
through a pluggable engine in an `AudioWorklet` before you encode it. That can be neural noise
suppression (`noiseSuppressionEngine`, today GTCRN on the `@sapphi-red/gtcrn-wasm` WebAssembly you
install), or echo cancellation (`echoCancellationEngine`, today WebRTC's AEC3 in WebAssembly) that reads
`player.output` as its reference, so the Chromium loopback is no longer needed.
Turn the browser's own processing of the same kind off in `getUserMedia`, and add
`processor.latencyUs` to the capture latency. See the
[package README](packages/moq-media/README.md#audio-processing-before-the-encoder).

### Playing music or AAC

AAC and every other codec but Opus have no loss concealment. Every frame dropped and every bit of audio
trimmed to shed latency is heard, as a click in music. `addInput` takes its defaults from the codec in
`decoderConfig`. A non-Opus input holds 250 ms before it plays, and its floor is where it started, so
it never shrinks below that. It holds latency instead of trimming it (`trimLatency: false`), and drops
audio only past its ceiling: 400 ms, or the clock's target latency less the output delay and 40 ms.
The default floor gives way to a lower ceiling; one you set does not.
Opus keeps the voice defaults above. Options you pass win. `audioPlayoutDefaults(codec)` gives the
numbers, with a reorder window for the track's frame sequencer. The sequencer does not know the
codec, so pass it the window yourself. It keeps frames of one-frame groups that arrive swapped
instead of dropping them as behind, and the deeper buffer absorbs the wait:

```ts
import {
  AUDIO_ONLY_TARGET_LATENCY_US,
  audioDecoderConfigFromTrack,
  audioPlayoutDefaults,
  createFrameSequencer,
  createPlayoutClock,
} from '@caprid/moq-media';

const decoderConfig = audioDecoderConfigFromTrack(audioTrack); // 'mp4a.40.2' for AAC-LC
const clock = createPlayoutClock({ targetLatencyUs: AUDIO_ONLY_TARGET_LATENCY_US });
const input = player.addInput({ clock, decoderConfig }); // 250 ms that holds
const { reorderWindowUs } = audioPlayoutDefaults(decoderConfig.codec); // 150 ms
const sequencer = createFrameSequencer({ clock, grouping: 'frame', reorderWindowUs });
const reader = createFrameReader(sequencer, { onFrame: input.push });
```

A customer's AAC test (measured: AAC-LC stereo, 48 kHz, 512 kbps, one frame per group, through
Caprid on 0.9.0) found the voice defaults unusable for music. Chrome on Wi-Fi dropped 15% of the
frames as behind and underran 17 times. Every latency shift of the 60-to-20 ms buffer was a click.
Playback was clean with a 150 to 300 ms reorder window and a fixed buffer (`jitterTargetUs`,
`minJitterTargetUs` and `maxJitterTargetUs` all the same) of 250 ms on desktop and 400 ms on an iPhone
over Wi-Fi. Safari over WebSocket at 150 and 250 ms had no pops. The defaults above are the desktop
row:

| Listener | `reorderWindowUs` | `jitterTargetUs` and `minJitterTargetUs` | `maxJitterTargetUs` |
| --- | --- | --- | --- |
| Desktop (the non-Opus defaults) | 150,000 | 250,000 | 400,000 |
| iPhone over Wi-Fi | 150,000 to 300,000 | 400,000 | 400,000 |

A held buffer keeps the delay that underruns and bursts add, up to its ceiling. Past the ceiling the
excess is trimmed, which clicks. A listener whose `stats.trimmedUs` grows, or whose
`stats.jitterTargetUs` keeps reaching `maxJitterTargetUs`, wants a deeper buffer. The ceiling stays
under the clock's target latency less the output delay and 40 ms. With a 400 ms buffer and a slow
output, such as Bluetooth, raise the clock's `targetLatencyUs` to fit.

### Playing video

`createVideoPlayer({ clock, decoderConfig, render })` from `@caprid/moq-media` plays one video track, with no UI. It
decodes the frames you push to it with WebCodecs and calls `render(frame)` when `clock` says each is due. Share the
broadcast's clock with the audio input, so audio drives the video. Without audio it follows the wall clock. Pass
`player.push` as a frame reader's `onFrame`:

```ts
import {
  canvasRenderer,
  createFrameSequencer,
  createPlayoutClock,
  createVideoPlayer,
  videoDecoderConfigFromTrack,
} from '@caprid/moq-media';
import { createFrameReader, mediaSubscribeParameters } from '@caprid/relay/media';

const clock = createPlayoutClock(); // one per broadcast, shared with the audio input
const player = createVideoPlayer({
  clock,
  decoderConfig: videoDecoderConfigFromTrack(videoTrack),
  render: canvasRenderer(canvas), // an HTMLCanvasElement or an OffscreenCanvas
});
const reader = createFrameReader(createFrameSequencer({ clock }), { onFrame: player.push });
subscriber.subscribe({ namespace, track: 'video', parameters: mediaSubscribeParameters('video') }, { ...reader, onError });
// Later: reader.close(), cancel the subscription, player.close().
```

`render` borrows the frame. The player closes it when `render` returns, because a hardware decoder stops when all of
its frames are held. To keep a frame, keep `frame.clone()` and close the clone yourself. An exception from `render`
goes to `onError`, or to `console.error` when there is no `onError`. The player reports a decoder that fails before
its first frame, or with `NotSupportedError`, once, and then decodes nothing more until `player.configure(decoderConfig)`. For a rendition switch,
call `player.configure(decoderConfig)` before the new track's first keyframe arrives. Frames before that keyframe still
decode with the old config. A frame marked `restart` or `resync` resets the decoder and drops the decoded frames still
waiting. When you learn of a restart before the next frame, as in a want's `onRestarted`, call `player.reset()` to do
that at once. `player.stats` counts the frames decoded, shown, dropped as late, and skipped. The player uses only `VideoDecoder`, `EncodedVideoChunk` and timers, so it also runs in a
dedicated worker, drawing onto an `OffscreenCanvas` the page transferred to it. Video there follows a clock of the
worker's own, since the audio clock lives on the main thread. See [spec/media-layer.md](../spec/media-layer.md#video-player) for the rules.

`watchBroadcast` is a complete player [built on it](#watching-a-broadcast).

### Voice: delivery per direction

Voice needs different things in each direction. Each track's sequencer takes its own policy without
touching the clock that the broadcast's other tracks share. The relay delivers every group however
late, whatever delivery timeout a subscriber sends, and answers FETCH without timestamps
([relay-interop.md](../spec/relay-interop.md#voice-delivery-on-0175-deadlines-fetch-and-group-order)),
so both policies live in the subscriber. The options work with and without a relay that honours
subscriber-side expiration: such a relay drops what is late, and the subscriber's options handle
whatever still arrives late or out of order.

**To a listener** (an agent's or a caller's voice to a person), the goal is low, steady latency,
where a gap beats a stall. Drop audio that is late against the playout target, and catch up when it
keeps arriving late. `catchUpAfterUs` makes the sequencer ask for a catch-up. A supervised
subscriber's `catchUp(key)` then replaces the subscription at the live edge, opening the new one
before it cancels the late one, which drops the relay's backlog without leaving the relay without a
subscriber. The want's `onRestarted` (reason `'catch-up'`) restarts the reader. Keep `catchUpAfterUs`
below the clock's target latency, or a resync re-anchors on the late audio first. Lateness a catch-up cannot fix is
the clock's, not the relay's: a talker resuming after a mute, or the replacement after a catch-up, late against a
position video set, resyncs on its own frame at once instead
([media subscribing](../spec/behavior.md#media-subscribing)). The subscriber's
own delivery timeout goes on the SUBSCRIBE as well, for a relay that honours it, alongside `maxAge`
(the MoQ Timestamp extension's subscriber max age, in milliseconds). The SDK sends `maxAge` only to
a relay whose SETUP declared it (`maxAgeSupported` on a `connectRelaySubscriber` connection), so it
is safe to set against any relay. It bounds what the relay still holds for this subscriber (a group it
has not sent or not yet had acknowledged once a newer group is that old), not a queue further down
the path ([subscriber max age](../spec/relay-interop.md#subscriber-max-age-max_age)).

```ts
// subscriber is a supervised subscriber (connectSupervisedSubscriber).
const voice = createFrameReader(
  createFrameSequencer({ clock, grouping: 'frame', lateDropUs: 60_000, catchUpAfterUs: 300_000 }),
  { onFrame: input.push, onCatchUp: () => subscriber.catchUp('voice') },
);
subscriber.want(
  'voice',
  { namespace, track: 'audio', parameters: { objectDeliveryTimeout: 150, subgroupDeliveryTimeout: 150 } },
  { ...voice, onError },
);
```

Leave a voice listener's reorder window at its default, none. Music is different ([playing music or AAC](#playing-music-or-aac)). Under frame grouping each audio frame is a
group of its own, and the relay sends each group on a stream of its own, so two neighbouring frames
can arrive swapped. With no window the sequencer drops the second to arrive as behind
(`stats.behind`), and the player conceals it. A window would wait for it, but it holds every later
frame while an earlier one is missing, and on a path with real loss most missing frames are lost, or
resent too late to use: each costs the whole window, the player underruns, and its buffer grows and
keeps the delay. Set a window only when `stats.behind` makes up most of the sequencer's discards
(against `stats.late`) on a path with little loss, and size it just over the gap between a swapped
frame and the one that overtook it, not to a resend. Audio that arrives in order is never held; a
frame after a real loss waits up to the window, then plays with `gap`. With groups of several
frames, a window also keeps the last frame of a group that arrives after the next group's first: the
next group waits for the earlier group's end, which normally comes with its last frame.

On a path with little loss, a reorder window recovers swapped frames and reduces synthesized audio.
On a path with real packet loss, a reorder window increases underruns and mouth-to-ear latency
without recovering most lost frames, because resends typically arrive after the window expires
([measurements](../spec/relay-interop.md#voice-playout-tuning-on-0179)).

**To an agent** (a person's voice to speech-to-text), the goal is every word, soon after the person
stops. Completeness comes from the person's publisher and the reorder window, not from FETCH. Give
the person's audio track a longer delivery timeout of 1 to 2 s instead of audio's 500 ms, with
`mediaTrackProperties('audio', { subgroupTimeoutUs: 2_000_000 })`, so the publisher's transport keeps
resending through loss. On the agent, drop nothing as late. Wait for a missing group at least as
long as that timeout, because a resent group can arrive that long after the one that follows it. A
frame after a group that never came carries `missingGroups`, the group IDs to act on.

```ts
const words = createFrameReader(
  createFrameSequencer({ clock, grouping: 'frame', lateDropUs: Number.POSITIVE_INFINITY, reorderWindowUs: 2_000_000 }),
  {
    onFrame(frame) {
      if (frame.missingGroups) noteGap(frame.missingGroups.firstGroupId, frame.missingGroups.lastGroupId);
      transcriber.push(frame);
    },
  },
);
```

**From a text-to-speech agent** that sends its reply faster than real time, each frame stamped with
its slot, hold what arrives early and play it at its timestamp. Without `timestampPlayout` a frame more
than the clock's target latency ahead resyncs the clock forward and the player drops most of the reply.
The lead is how far ahead of the clock the player wants frames: pass the input's own.

```ts
const input = player.addInput({ clock, decoderConfig: audioDecoderConfigFromTrack(audioTrack) });
const reply = createFrameReader(
  createFrameSequencer({ clock, grouping: 'frame', timestampPlayout: { leadUs: () => input.playoutLeadUs } }),
  { onFrame: input.push },
);
```

A live talker's frames are never early, so they play as without it. Delay that underruns add while a
queue builds is given back once frames come early again, as without it.

**Filling a gap** an agent cares about, such as the audio a catch-up skipped or groups that missed its
own deadline: ask for the groups again with `fill`, on the want (`subscriber.fill(key, range)`) or on a
plain subscription (`subscription.fill(range)`). A fill is for completeness, in a transcriber, a recording
or an agent, and never for live playout: fetched audio arrives seconds after capture, and the live
player drops audio more than 40 ms late, so the player never uses fills. The live subscription keeps
delivering; the filled objects arrive on `onFillObject`, late and possibly repeating ones `onObject`
had, so route them to the transcriber, not the live player. A fill belongs to the subscription it was
made on: after `onRestarted` or `onSwitched`, fill again.

```ts
let lastLive: number | undefined;
let fillFrom: number | undefined;
subscriber.want('words', { namespace, track: 'audio' }, {
  onObject(object) {
    // The replacement's first object after a catch-up shows where the skipped groups end.
    if (fillFrom !== undefined && object.groupId > fillFrom) {
      const range = { startGroup: fillFrom, endGroup: object.groupId - 1 };
      const fill = subscriber.fill('words', range);
      void fill?.ended.then((end) => {
        // A failed group does not stop the others: each one is listed. A fill cut short asked for only some.
        if (end.kind === 'failed' && end.cause === 'groups') for (const { group } of end.failedGroups) noteGap(group, group);
        else if (end.kind !== 'complete') noteGap(range.startGroup, range.endGroup);
      });
    }
    fillFrom = undefined;
    lastLive = object.groupId;
    transcriber.pushLive(object);
  },
  onFillObject: (object) => transcriber.pushLate(object),
  onRestarted({ reason }) {
    if (reason === 'catch-up' && lastLive !== undefined) fillFrom = lastLive + 1;
  },
});
```

A fill sends one standalone FETCH per group, with at most `maxInFlight` open at once (default 8; a
finished group starts the next), at priority 255, the lowest, by default. The relay serves one
group per FETCH and refuses a wider range, so the SDK never asks for one. See spec/relay-interop.md,
"Fills: FETCH".

## Control and telemetry

Apps that send media often send small data beside it. A robot reports telemetry, and a remote
cockpit sends it controls. Most of this data is **latest-wins**: a newer value makes the older one
useless. Some of it is not, such as an emergency stop that must arrive even when a newer message
follows. Choose the pattern per track.

### Each side publishes its own track

A publisher connection serves one namespace. So each side of a two-way app has its own publisher,
and subscribes to the other side's namespace with a subscriber. The robot publishes `video` and
`telemetry` under `['room', 'robot']`, and subscribes to `control` under `['room', 'cockpit']`. The
cockpit does the reverse. Each side's token must grant publishing under its own namespace and
subscribing under the other's.

```ts
import { connectRelayPublisher, connectSupervisedSubscriber, defineTrack, jsonCodec } from '@caprid/relay';
import { createDocumentService, createLatestValueReader } from '@caprid/relay/media';

// Shared by both sides. parseTelemetry and parseControl check a value's shape and return it, or throw.
const Telemetry = defineTrack('telemetry', jsonCodec(parseTelemetry));
const Control = defineTrack('control', jsonCodec(parseControl)); // { sentAt: number; ... }

// On the robot.
const publisher = await connectRelayPublisher({ url, getToken, namespace: ['room', 'robot'] });
const telemetry = createDocumentService(publisher.registerTrack({ track: Telemetry }));
telemetry.serve({ signal }).catch(onError);
setInterval(() => telemetry.update(readSensors()), 50);

const subscriber = await connectSupervisedSubscriber({ url, getToken });
const control = createLatestValueReader({
  codec: Control.codec,
  onValue: (command) => applyControl(command),
  late: (command) => Date.now() - command.sentAt > 500,
  onCatchUp: () => subscriber.catchUp('control'),
});
subscriber.want(
  'control',
  { namespace: ['room', 'cockpit'], track: Control, parameters: { subscriberPriority: 0 } },
  { ...control, onError },
);
```

Given a typed track's writer, the document service takes values and encodes them with the track's
codec; given a `codec`, the reader decodes each newer value once, before `late` and `onValue`. A
payload the codec refuses counts in `reader.stats.undecodable`.

The reader delivers a value only when it is newer than every value before it. The `late` and
`onCatchUp` options are optional. The next section explains them.

### Latest-wins values

Send each value as a group of its own, holding one object. `track.write()` does this, and so does a
document service. `createDocumentService(track)` from `@caprid/relay/media` is the simplest
latest-wins publisher. `update(value)` replaces the value it holds. While a write is in progress,
later updates replace one another, so only the newest is sent next. The service also sends the
current value again on every relay subscription. That matters because an update made while the relay
has no subscription is only held, not sent. After a failed write, it waits `retryDelayMs` (1 s by default)
before it sends again. For a value that changes quickly, pass a smaller one:
`createDocumentService(track, undefined, { retryDelayMs: 100 })`.

Make each value complete, not a change to the previous one. A viewer that joins late starts at the
relay's latest group ([late subscribers](../spec/relay-interop.md#late-subscribers-and-location-filters)),
and the viewer drops values that arrive superseded.

**Under congestion, the relay drops nothing.** When the viewer's downlink is too slow for the track,
the relay keeps sending every group, however late, and you cannot ask it to drop superseded
ones unless the relay declares the MoQ Timestamp extension's max age (`maxAgeSupported` on a
`connectRelaySubscriber` connection). A supporting relay skips groups that a newer one has
superseded for longer than the `maxAge` you subscribe with. The SDK sends `maxAge` only to such a
relay, so it is safe to set ([voice](#voice-delivery-per-direction)). Delivery timeouts and
descending group order do not change this: the relay ignores the subscriber's timeouts, and the
publisher's only bound the publisher's own link to the relay
([delivery timeouts](../spec/behavior.md#delivery-timeouts),
[measurements](../spec/relay-interop.md#voice-delivery-on-0175-deadlines-fetch-and-group-order)).
So the viewer does the dropping:

- `createLatestValueReader` from `@caprid/relay/media` drops any value older than the newest one it
  has seen, as in the example above. Group IDs rise within one subscription and start over when a
  want restarts or moves to a new generation, so the reader starts over there too. Spread it into the
  want's handlers, and keep the want's `drainMs` at 0.
- To know when a value is too old to act on, put the time it was taken in the payload and pass a
  `late` predicate. Comparing that time with the viewer's clock assumes the two machines' clocks
  agree. The reader drops a late value. On the first late value after a value it delivered, it calls
  `onCatchUp`. Set the limit above the lateness the viewer's link can reach. Below it, the values after a
  catch-up are late too, and the reader delivers nothing until the link speeds up. There, call the supervised subscriber's `catchUp(key)`. It replaces the subscription at
  the live edge, which drops the relay's backlog, and runs `onRestarted` with reason `'catch-up'`.
  `reader.stats` counts the values delivered, superseded and late, and the catch-ups.
  `staleAfterMs` does not help here, because a backlog is not silence.
- Give control and telemetry a subscriber priority ahead of the video on the same connection. The
  relay orders what it sends you by your subscriber priority alone, where a lower number is more
  urgent ([measured](../spec/relay-interop.md#subscription-parameters)). The media defaults are 16
  for audio and 96 for video ([subscribing to media](#subscribing-to-media)).

A message that must arrive, such as a command, is not latest-wins. Await a `track.write()` or
`writeJSON()` for each one. A concurrent write rejects, so queue commands in your own code. A write
waits for relay demand and sends once the relay subscribes. The write deadline (10 s by default)
covers both the wait and the transport write, so a `WRITE_TIMEOUT` does not prove the command was
never delivered. Check its `phase`: only `'waiting-for-demand'` means no bytes went out. Commands can also arrive out of order, so number them in
the payload if order matters. Nothing confirms that a viewer acted on a command. If you need that,
have the viewer reply on its own track.

### Latency and staleness: where each is set

The publisher and the viewer set different things, under similar names:

| Setting | Side | What it does |
| --- | --- | --- |
| `createPlayoutClock({ targetLatencyUs })` | viewer | The viewer's lateness budget. It does not add a playout delay: the clock anchors on the first frame. Under keyframe grouping (video) it is how late a frame may be before the sequencer drops it with its group, and it sets when a resync happens. Frame-grouped audio is dropped once it is later than the clock's `lateDropUs` (40 ms by default) instead. The default target is twice the longest recent keyframe interval, or 2 s before there is one. The audio-only constant is 500 ms ([subscribing to media](#subscribing-to-media)). |
| Resync | viewer, automatic | When no frame has arrived within the budget for a whole target latency and the lateness is steady (a growing stall or a draining backlog restarts the wait), or the next keyframe is more than one target latency ahead, the sequencer re-anchors the clock and marks the frame `resync`. A lasting increase in delay then costs about one target latency, not a stall ([media subscribing](../spec/behavior.md#media-subscribing)). |
| `catchUpAfterUs` with `catchUp(key)` | viewer | Replaces the subscription at the live edge once frames keep arriving late. The want restarts with reason `'catch-up'` ([voice](#voice-delivery-per-direction)). |
| `late` with `onCatchUp` on `createLatestValueReader` | viewer | Drops values your predicate calls late, and on the first one calls `onCatchUp`, where `catchUp(key)` replaces the subscription ([latest-wins values](#latest-wins-values)). |
| `staleAfterMs` on `want` | viewer | Resubscribes a track that has been silent that long. The want restarts with reason `'stale'`. Use it only for tracks that are never silent while live. |
| `mediaTrackProperties('video', { keyframeIntervalUs, targetLatencyUs })` | publisher | Sizes only the publisher's subgroup delivery timeout for video: the target latency less the keyframe interval, never less than the interval. It does not set the viewer's latency. Video requires the keyframe interval; if you don't know it up front, as with live WebRTC ingest, pass the longest your source is expected to use, or `2_000_000` (2 s). |
| Delivery timeouts (`0x02`, `0x06`) | publisher | The publisher fails an object that waited too long to reach its transport (`0x02`), and resets a group whose end the relay has not acknowledged in time (`0x06`). They bound the publisher's own link and have no effect past the relay ([delivery timeouts](../spec/behavior.md#delivery-timeouts)). |

## Client diagnostics

Every client can record what it saw (links coming and going, dial attempts, subscriptions
restarting, audio running dry, the tab going to the background) and publish it, for a collector or
an operator to read while it happens. It is in `@caprid/relay/diagnostics`.
Nothing is sent while nobody subscribes.

A client publishes its diagnostics on a publication of its own, separate from its media, at
`<account>/diag/<app>/<group>/<client>`. Your server mints the client's token, so your server fixes
the path: `group` is the id you already group clients by (a room, an event), and `client` is the id
you give this client, random per session and never a person's name. One token and one connection
carry both, the token granting the media and that one diag path:

```json
{ "root": "huddle", "get": ["rooms/<room>"], "put": ["rooms/<room>/p/<pid>", "diag/huddle/<room>/<pid>"] }
```

A collector's key then reads diagnostics and never media: `{ "root": "<account>", "get": ["diag"] }`.

```ts
import { createDiagnostics, publishDiagnostics, watchPage } from '@caprid/relay/diagnostics';

// Name the app and its build: they go in the recorder's start event, with the SDK's version and the browser.
const diagnostics = createDiagnostics({ app: { name: 'huddle', build: BUILD_SHA } });
const relay = await connectSupervisedRelay({ getToken, diagnostics });
const media = relay.publish(['rooms', room, 'p', pid]);
const publication = publishDiagnostics(diagnostics, relay.publish(['diag', 'huddle', room, pid]));

// Your own events and counters, alongside the SDK's. Ids and counters only: they leave the client.
diagnostics.event('app.joined', { participant: pid });
diagnostics.section('app.video', () => ({ layer, freezes }));
```

A client that only plays reports the same way. It wants its media and publishes nothing but its
diagnostics:

```ts
const diagnostics = createDiagnostics({ app: { name: 'player', build: BUILD_SHA } });
// The token grants { get: ["events/<id>"], put: ["diag/player/<id>/<viewer>"] }.
const relay = await connectSupervisedRelay({ getToken, diagnostics });
relay.want('video', { namespace: ['events', id], track: 'video', generations: true }, { onObject });
relay.want('audio', { namespace: ['events', id], track: 'audio', generations: true }, { onObject });
const unwatch = watchPage(diagnostics);
publishDiagnostics(diagnostics, relay.publish(['diag', 'player', id, viewer]));
```

Each published root's tracks move to each new connection with it, so the diag tracks follow
reconnects and rotations. A supervised publisher can also carry them on its media broadcast,
`publishDiagnostics(diagnostics, publisher)`, but then whoever reads them can read the media too.

The SDK reports into the recorder when you give it one: the supervised connections (their status,
the transport and relay host they ended up on, generations, and every want's subscribe, first object,
restart, move and error, with how long a move waited for its first object and how far behind a
catch-up was), frame writers (what became of each frame, bytes sent, keyframe requests, and gaps in
the timestamps the encoder hands over), frame readers (bytes, arrival gaps, objects that arrived out
of order, the spread of arrival delays, and the sequencer's counters) and, through
`watchAudioInput`, audio player inputs (their counters, and each stretch of concealed audio). The
supervised connections also report each dial attempt (framing, relay host, how long, and whether it
came up, timed out or was refused), why a `withWebSocketFallback` transport fell back to WebSocket,
each root they publish, and, while live, the transport's RTT and send rate where the browser's
WebTransport `getStats()` gives them. `watchPage(diagnostics)` adds the page: visibility, freezes,
the back/forward cache, going offline, and network changes. A supervised publisher reports under the scope `publisher`, a supervised subscriber under
`subscriber`, and a supervised relay, which carries the links and wants of both, under `relay`. Give
each writer and reader a scope of its own, and a second subscriber too:

```ts
const relay = await connectSupervisedRelay({ getToken, diagnostics });
publishDiagnostics(diagnostics, relay.publish(root));
// Or, on separate connections:
const subscriber = await connectSupervisedSubscriber({ getToken, diagnostics });
const roster = await connectSupervisedSubscriber({ getToken, diagnostics: diagnostics.scope('roster') });
const audio = createFrameWriter(track, { grouping: 'duration', diagnostics: diagnostics.scope('audio') });
const reader = createFrameReader(sequencer, { onFrame: input.push, diagnostics: diagnostics.scope(`${peer}/audio`) });
watchAudioInput(diagnostics.scope(`${peer}/audio`), input);
```

The recorder holds the last 10 minutes of events. `diag.events` carries them, and `diag.stats`
carries a snapshot of every section once a second. When the relay subscribes to `diag.events`, the
client first sends everything it holds, so a collector that starts following after a complaint
still sees what led up to it. Another follower that joins while one already reads gets live events
only; give its subscription a location filter to ask the relay for the groups it still holds.

Counters run from the start, so a collector takes rates from the change between two snapshots: bits
per second from `bytes`, for instance. spec/behavior.md, "Client diagnostics", lists every field.

Both tracks go behind media on a congested uplink: their publisher priorities are 224 for events and
240 for stats, where audio has 16 and video 96 (`eventsPriority` and `statsPriority` change them). A
snapshot that cannot go out within two stats intervals is dropped, since the next one replaces it.
Events are never dropped that way.

```ts
import { followDiagnostics } from '@caprid/relay/diagnostics';

const unfollow = followDiagnostics(subscriber, { namespace: clientRoot, generations: true }, {
  onEvents: (events, { instance }) => events.forEach((event) => log(instance, event)),
  onStats: (snapshot) => store(snapshot),
});
```

A collector follows a client's diag path, here one participant's, each generation as it appears:

```ts
const unfollow = followDiagnostics(collector, { namespace: ['diag', 'huddle', room, pid], generations: true }, handlers);
```

Diagnostics published on a client's media broadcast instead can be read only with read access to
that broadcast, media included. A central collector whose credential reads every client's broadcast
is for debugging, and should be off before anyone else's clients are on the relay.

### CMCD

`publishCmcd` adds a third track, `diag.cmcd`, for tools that speak CMCD v2 (CTA-5004-B): Event mode
records, one per remote media track, derived from the same recorder. A remote media track is a frame
reader on a want, so give each one a scope, and watch each audio input under the same scope as its
reader. Each record's `cid` is the track's broadcast path and name. The records are in the shape
draft-wilaw-moq-cmcd-event-timeline-00 gives them, each object an MSF Event Timeline array, but no MSF
catalog asks for the track yet: you call `publishCmcd` with the configuration yourself.

```ts
import { publishCmcd } from '@caprid/relay/diagnostics';

const diag = relay.publish(['diag', 'huddle', room, pid]);
publishDiagnostics(diagnostics, diag);
const cmcd = publishCmcd(diagnostics, diag, {
  // A record every 10 s, and at each play state change, error and trip to the background.
  events: ['t', 'ps', 'e', 'b'],
  intervalMs: 10_000,
  enabledKeys: ['sid', 'cid', 'sta', 'br', 'mtp', 'bl', 'bs', 'bsa', 'bsd', 'dfa', 'ec', 'msd', 'com.mux-freezes'],
  // Keys only the app knows: here, the video freezes Huddle counts, as a custom key, and its own dropped frames.
  keys: ({ cid, type }) =>
    type === 'v' ? { 'com.mux-freezes': String(freezes(cid)), dfa: videoPlayer(cid).stats.dropped } : undefined,
});
```

A collector reads the records with `onCmcd`:

```ts
followDiagnostics(collector, { namespace: ['diag', 'huddle', room, pid], generations: true }, {
  onCmcd: (records) => records.forEach(({ T, data }) => send(T, data)),
});
```

`intervalMs` below 5000 counts as 5000. `batchCount` and `batchIntervalMs` gather records into fewer
groups. Values follow CTA-5004-B's types: numbers, `true`, strings, and lists as their Structured
Field text, such as `"br": "(1200;v)"`. The SDK leaves out what it cannot know honestly, such as
`ltc` and `pt`. spec/behavior.md, "CMCD", has every key and how it is estimated.

### When the first connection fails

A client that never connects publishes nothing, and that is the client you most want to hear from.
The recorder holds its `start` event and every `dial` attempt (with the framing, the relay host, the
outcome and, behind a WebSocket fallback, why it fell back) whether or not a connection came up.
Send what it holds to your own server when the first connection fails. `connectSupervisedRelay`
rejects at once only when the relay refuses the token or an argument is wrong; a timeout or a lost
network is retried with backoff until the connection comes up or `signal` aborts. So report on a
rejection, and on a first connection that is not up in the time you will wait:

```ts
const diagnostics = createDiagnostics({ app: { name: 'huddle', build: BUILD_SHA } });
// `sendBeacon` survives the page closing; keep the body under its 64 KiB limit.
const report = () => {
  // The start event, then the latest 200.
  const [start, ...rest] = diagnostics.events();
  const body = { instance: diagnostics.instance, events: [start, ...rest.slice(-200)], stats: diagnostics.snapshot() };
  navigator.sendBeacon(`/api/rooms/${room}/diagnostics/${pid}`, JSON.stringify(body));
};
const notUp = setTimeout(report, 15_000);
try {
  relay = await connectSupervisedRelay({ getToken, diagnostics, signal });
} catch (error) {
  report();
  throw error;
} finally {
  clearTimeout(notUp);
}
```

`events()` returns the `start` event first, then the rest, oldest first. The SDK sends diagnostics
nowhere but the relay.

## Errors and recovery

Branch on `code` and `phase`, not on message wording. SDK lifecycle errors use these stable codes:

| Code | Application response |
| --- | --- |
| `CONNECTION_TIMEOUT` | Connecting exceeded its deadline. Consider a new connection with backoff. |
| `WRITE_TIMEOUT` | Inspect the phase below, then choose the next object or group explicitly. |
| `DELIVERY_TIMEOUT` | An object outlived its delivery timeout before it reached the transport. The data is stale. Do not retry it as it is. Choose fresh data or the next random-access point. See [delivery timeouts](../spec/behavior.md#delivery-timeouts). |
| `CLOSED` | The handle is closed. Use an open connection, track, or group. |
| `WRITE_PENDING` | Await the outstanding operation, or finish or abort the open group, before you start another. |
| `NAMESPACE_NOT_SOLICITED` | Received namespace solicitations do not cover this publisher. Check the namespace and token configuration. A later matching solicitation can restore demand. Reported at once, from `announced` and from a write waiting for demand, when the token grants no publishing at all (a `get` claim and no `put` claim). No solicitation will ever come then: connect with a token whose `put` claim covers the namespace. |
| `NAMESPACE_ENDED` | The relay ended the namespace announcement. Open a replacement publisher if appropriate. |
| `SUBSCRIPTION_REQUEST_FAILED` | An async subscription request failed. Inspect its preserved MOQT request error and the connection state. |
| `SUBSCRIPTION_OVERFLOW` | The event buffer filled, and the SDK cancelled the subscription. Choose a suitable capacity or consume faster before you subscribe again. |
| `SUBSCRIPTION_CHANGED` | Upstream demand ended or changed during an operation. Choose fresh data or a new random-access point. |
| `UPDATE_QUEUE_FULL` | Eight updates already wait for the subscription's acceptance. Wait for `subscribed` before you update again. |
| `PREFIX_OVERLAP` | The prefix equals, contains, or falls under one this connection already discovers. Widen one iterator's prefix and filter, or use a second connection. |
| `RECONNECTING` | A supervised publisher had no live generation for the write. Write the next object, or the next keyframe, once it is live again. |
| `GOAWAY` | The relay requested migration. Open a replacement connection. A supervised connection never reports it for a connection that is up: it keeps serving and moves to a new connection make-before-break. A GOAWAY before the relay's SETUP fails that attempt, which the supervisor retries as any other failure: `onStatus` reports it while reconnecting, and nothing does during a rotation, where the old connection serves on. |
| `TRANSPORT_ERROR` | Inspect the original cause and the connection state before you decide whether to reconnect or publish again. |
| `TRANSPORT_UNAVAILABLE` | Supply a transport implementation in a runtime without browser WebTransport. In Node, import from `@caprid/relay/node` with `@caprid/relay-quic` installed. |
| `UNAUTHORIZED` | The relay refused the connection's credentials: no token, a bad, malformed, or expired one, or an endpoint path the token does not grant. Supply a valid token before you connect again. In phase `connection`, the credential of a live session expired or its grant was revoked ([token expiry](#token-expiry)). Browsers and native QUIC (`@caprid/relay/node`) report it. |

`connecting` covers token resolution and connection setup. `connection` marks a connection-wide
failure, and makes no claim about individual writes that were in flight. `subscription` marks an
async subscription request failure or a local event-buffer overflow. Publishing records
`waiting-for-demand`, `opening-stream`, `writing`, or `closing` before it enters each step. A
`WRITE_TIMEOUT` or `DELIVERY_TIMEOUT` in `waiting-for-demand` means this attempt sent no object
bytes. For a timeout, or a transport or subscription failure, in a transport phase, allow for partial
delivery. `closing` can fail after all object bytes were sent. Opening a group can start sending its
header before the first object write. A phase records where the failure started, and a later call on
the failed handle can report that same error.

For `WRITE_PENDING`, and for calls rejected because a handle is already closed, the phase describes
the refused operation, and that call sends nothing. A write or group refused with `CLOSED` because
its track or group is already closed reports phase `waiting-for-demand`, the phase that means nothing
was sent. `CLOSED` can also interrupt an operation already in flight. It then carries that
operation's phase, so the code alone does not rule out partial delivery.

No code or phase promises safe replay. Account for previous attempts, data freshness, and your
application's deduplication policy. A successful write means the transport accepted it, not that a
viewer acknowledged it. A plain connection never retries or reconnects. The
[supervisors](#stay-connected-supervised-connections) reconnect, but never replay a write.

`UNAUTHORIZED` is the one code that says the relay refused the credentials. The relay closed the
session with MOQT session termination code `UNAUTHORIZED` (0x2). `MALFORMED_AUTH_TOKEN` (0x16) and
`EXPIRED_AUTH_TOKEN` (0x18) map to it too. In phase `connecting` the relay refused to connect. In
phase `connection` it ended a live session whose credential expired or whose grant was revoked
([token expiry](#token-expiry)). The SDK reports it in browsers and over native QUIC. No other connection failure, and no uncovered namespace, proves that the
relay denied authentication. The relay refuses a subscription outside the token's grant per request,
through `onError` (MOQT `UNAUTHORIZED`, 0x1), and leaves the connection open.

A clean connection shutdown still resolves `closed` without an error, and later operations fail
with `CLOSED`. After a failed connection, `closed` and later connection operations expose the same
failure. Caller cancellation reasons and token-provider exceptions keep their identity. Argument and
serialization errors keep their usual JavaScript types. Subscription `onError` callbacks keep the
separate MOQT `RequestError` contract and numeric protocol codes.

`@caprid/relay` exports `RelayError`, `RelayErrorCode`, and `RelayErrorPhase`. A wrapped transport or
session failure keeps the original error in `cause`.

```ts
import { RelayError } from '@caprid/relay';

try {
  await track.writeText('current state');
} catch (error) {
  if (error instanceof RelayError && error.code === 'WRITE_TIMEOUT') {
    console.log('Write deadline expired during', error.phase);
    // Choose what to publish next using phase and application freshness/deduplication policy.
  } else {
    throw error; // Includes the caller's original AbortSignal reason.
  }
}
```

## Package boundaries

- `@caprid/relay` (the `ts/` root package) owns the Relay product API and the authentication
  convention.
- `@caprid/moq-core` (`packages/moq-core`) is a generic protocol package under Apache-2.0 that builds
  on its own. It uses standard streams, has no runtime dependencies, and imports no player, UI, or
  media engine.
- `@caprid/moq-media` holds the format side of media: LOC, MSF catalogs, WebCodecs mapping, the
  frame sequencer and playout clock, and the audio and video players. It depends only on
  `@caprid/moq-core`, never on `@caprid/relay`. `@caprid/moq-mediabunny` adds Mediabunny packets,
  with `mediabunny` as a peer dependency.
- `@caprid/relay-quic` and `@caprid/relay-websocket` are transport adapters that the application
  passes as `createTransport`. `@caprid/relay` has neither as a dependency. `@caprid/relay-quic` is
  an optional peer, which `@caprid/relay/node` loads when no `createTransport` is given. The
  WebSocket adapter is the one package with a third-party runtime dependency, `@moq/qmux` at an
  exact version ([ADR 0005](../docs/adr/0005-websocket-adapter-wraps-moq-qmux.md)).
- `subscriber.trackSource` exposes the generic `MoqTrackSource` contract for player integrations.
  It covers track requests in protocol terms, with the core's `onOk` and `onDone` handler names, and
  closure observation. It has no track listing, and no operation to close the shared connection.

`@caprid/moq-core` started from an attributed snapshot of the Video.js protocol modules and their
regression tests. `packages/moq-core/UPSTREAM.json` records the source.

## Initial scope

The SDK supports reliable-stream track subscriptions, subscription updates and cancellation,
[namespace discovery](#discover-namespaces), and publication on a dedicated connection, of data or
of encoded media through `@caprid/relay/media`. The [supervisors](#stay-connected-supervised-connections)
add reconnection, resubscription, and token rotation on a live session. The borrowed generic
interface also exposes FETCH and TRACK_STATUS. The SDK offers `moqt-22`, then `moqt-20` as a
fallback, and speaks whichever the relay selects.

The SDK does not implement datagram reception, discovery of tracks within a namespace, or a Video.js
adapter. On a plain connection, a GOAWAY ends the connection with an error. Subscriptions still
waiting for their first response end with it, never through `onError`: `subscribed` rejects with
`SubscriptionConnectionClosedError`, and `ended` resolves `terminated`. You can open a replacement.
A supervised connection keeps serving instead, and moves to a new connection make-before-break,
as it does before its token expires.

A custom `createTransport` factory supports tests, and runtimes with a compatible transport. The
default uses browser WebTransport. A factory whose transport carries MOQT directly on QUIC, rather
than on a WebTransport session, returns `framing: 'native-quic'`. The core then sends the endpoint's
path, token, and authority in SETUP. `@caprid/relay-websocket`'s factories return
`framing: 'websocket'`, which sends none of them, as on WebTransport. See
[networks without UDP](#networks-without-udp-qmux-over-websocket).

## Development

Contributor setup, checks, formatting, and the opt-in live Relay smoke test for this workspace are
in the root [README](../README.md#development).
