# Relay Python SDK

> **Note:** The published task-oriented Relay and media guides now live in [`../docs/guides/`](../docs/guides/connecting.md) and at [caprid.com/docs](https://www.caprid.com/docs/). This file is retained for local reference and repo-checkout walkthroughs.

The Python SDK for Relay. It connects to a Relay endpoint from any Python 3.11+ asyncio program,
publishes data, and subscribes to track objects. No browser is involved. The SDK speaks MOQT
directly on QUIC (native QUIC) through aioquic.

The SDK is three packages on PyPI, released together at one version:

| Package | Import name | Contents |
| --- | --- | --- |
| `caprid-relay` | `caprid_relay` | Relay connections, publishing, subscribing, and supervised connections. `caprid_relay.media` adds media publishing and reading. |
| `caprid-moq-core` | `moq_core` | The generic MOQT protocol core. `caprid-relay` depends on it. |
| `caprid-moq-media` | `moq_media` | Optional LOC and MSF media format helpers. The `opus` extra adds Opus encoding and decoding. |

The shared protocol pins, behavior contract, and test vectors live in [spec](../spec/README.md). The
[root README](../README.md) describes the whole repository. Before 1.0, a minor version can break the
API, and [CHANGELOG.md](CHANGELOG.md) says what changed. This guide follows the `main` branch, which
can be ahead of the latest release.
For what the SDKs do about loss, delay, and low bandwidth, see
[unreliable networks](../docs/networks.md).

## First round trip

In this section you publish one object and receive it back through Relay, from a new project that
installs the SDK from PyPI. You need Python 3.11 or later and [uv](https://docs.astral.sh/uv/). The
SDK dials native QUIC through aioquic, not a browser, HTTP/3, or a WebSocket, so the endpoint and
your network must allow QUIC traffic over UDP.

### Endpoint and credentials

For the hosted Relay, you need one thing: a short-lived Relay JWT that can **publish and
subscribe** under its root, which is the namespace prefix the token grants. Ask your application's
backend owner for it. For another Relay deployment, also ask its operator for an HTTPS Relay
endpoint.

The SDK uses tokens but does not issue them. Caprid issues them as Client tokens. Sign up at
`app.caprid.com`, then mint a Client token through Caprid's Switchboard API, or sign one in your
backend with a signing key. [Credentials](https://www.caprid.com/docs/guides/credentials/) says
which credential goes where. Only the Client token belongs in a client, and a relay never accepts an
API key.

A connect call with no `url` dials the hosted Relay, `https://relay.mux.global`, with the token's
root as the path. A token rooted at `acme/rooms/42` connects to
`https://relay.mux.global/acme/rooms/42`. The SDK reads the root from the token without verifying
it, and the relay verifies the token. Name namespaces relative to the root: `["p", "a"]`, not
`["acme", "rooms", "42", "p", "a"]`. A namespace is a list or tuple of fields (the `Namespace` type), never a
slash path: a type checker refuses `"p/a"`, and at run time it raises `TypeError`. The connection cannot reach outside that root. A token that is
not a JWT, or has no `root` claim, raises `TypeError` before anything connects and tells you to pass
`url` ([token-rooted endpoint](../spec/behavior.md#token-rooted-endpoint)).

The Caprid relays carry announcements between regions, so a publisher and a subscriber can each use
their nearest relay ([a viewer on another relay](../spec/relay-interop.md#a-viewer-on-another-relay)).
Pass `url` to choose the endpoint yourself: a nearby region, a room below the token's root, or
another deployment. A path the token does not grant fails at connect with `UNAUTHORIZED`. A client
that spans several rooms under one grant can use the bare host, where namespace fields include the
token's root ([namespaces](../spec/behavior.md#subscribing)).

`room_endpoint` builds a room-rooted endpoint, so you do not assemble the URL by hand. Given only the
room, it uses `DEFAULT_ENDPOINT`, `https://relay.mux.global`. Pass an endpoint first for another
relay:

```python
from caprid_relay import room_endpoint

url = room_endpoint(["acme", "rooms", "42"])
# 'https://relay.mux.global/acme/rooms/42'
url = room_endpoint("https://ord.relay.mux.global", ["acme", "rooms", "42"])
# 'https://ord.relay.mux.global/acme/rooms/42'
```

It appends each field to the endpoint's path and keeps the endpoint's query. It encodes nothing,
because the relay reads the path without decoding it. A field may hold only letters, digits, and
`-._~!$&'()+,;=:@`, and may not be `.` or `..`. Any other field raises `ValueError`. To reach a room
with such a field, use the bare host
([room-rooted endpoints](../spec/behavior.md#room-rooted-endpoints)).

The round trip below reads the token from `RELAY_TOKEN`. Set it with the hidden prompt shown there
for manual runs. Automation can inject it through its secret manager. Do not put tokens in commands,
source files, URLs, or committed `.env` files. The SDK sends the token as the `jwt` query parameter of the
endpoint, so scrub query values and token strings from URLs, traces, and exception reports before
you collect them. Browser consumers have an additional
[console exposure risk](../ts/GUIDE.md#browser-token-exposure).

### Install and run

Create a project and add the SDK:

```sh
mkdir relay-hello && cd relay-hello
uv init --bare
uv add caprid-relay
```

`pip install caprid-relay` in a virtual environment works too. `caprid-relay` brings
`caprid-moq-core` with it. Add `caprid-moq-media` as well to publish or read media.

`caprid_relay` re-exports the core types its own signatures use: `MoqtObject`, `MessageParameters`,
`SubscribeOk`, `RequestError`, `Closed`, and the rest of the "Protocol types borrowed from the core"
row in [the vocabulary](../spec/vocabulary.md). Import other protocol types from the core package,
such as the location filters for `subscribe(parameters=...)`:
`from moq_core import AbsoluteLocationFilter`.

Save this as `hello.py`:

```python
import asyncio
import os
import uuid

from caprid_relay import WantHandlers, connect_relay_publisher, connect_supervised_subscriber, read_text

NAMESPACE = ["hello", uuid.uuid4().hex[:8]]  # fresh for each run, relative to the token's root


def get_token() -> str:
    return os.environ["RELAY_TOKEN"]


async def main() -> None:
    received: asyncio.Future[str] = asyncio.get_running_loop().create_future()

    # Subscribe first: the publisher's write() waits until someone wants the track.
    async with await connect_supervised_subscriber(get_token=get_token) as subscriber:
        subscriber.want(
            "greeting",
            NAMESPACE,
            "greetings",
            WantHandlers(on_object=lambda obj: received.set_result(read_text(obj)), on_error=received.set_exception),
        )
        async with await connect_relay_publisher(namespace=NAMESPACE, get_token=get_token) as publisher:
            track = publisher.register_track("greetings")
            await track.write_text("hello, relay")
            print("received:", await received)


asyncio.run(main())
```

Enter the token at the hidden prompt, then run the script:

```sh
printf 'Relay token: ' && read -rs RELAY_TOKEN && echo && export RELAY_TOKEN
uv run hello.py
```

It prints `received: hello, relay`. That line is what proves the round trip. A completed
`write_text()` only means the transport accepted the object.

With no `url`, both connections dial the hosted Relay with the token's root as the path, so the
namespace is relative to the root. To use another endpoint, pass it as the first argument to both
calls. The publisher announces that namespace, and its `write_text()` waits for relay demand before it
sends anything. The subscriber's `want` creates that demand. A fresh namespace can briefly reject a
subscription with request error 16 `unroutable` while its announcement propagates, for about a round
trip, and the want retries it until the subscription succeeds. A rejection that no wait fixes, such
as an unauthorized track, reaches `on_error`. Each `async with` closes its connection when the block
exits, even on an error.

This script has no run deadline, and a write that times out waiting for demand fails the run.
[The full demo](#run-the-full-demo-from-a-checkout) adds a deadline and a write retry, and can run
the publisher and subscriber in separate processes.

## Run the full demo from a checkout

The repository's mux_global demo is the same round trip, built to show what a longer-lived program
handles. It has a run deadline, retries only writes that provably sent nothing, prompts for the
token and redacts it from its output, and can run either side alone. You need Git and
[mise](https://mise.jdx.dev/getting-started.html) on PATH. mise installs the repository's pinned
Python and uv. Run the commands in Bash from the repository root.

```sh
git clone https://github.com/caprids/relay-sdks.git
cd relay-sdks
mise install
mise run python:install
```

The combined demo starts both sides in one process. Its subscriber is the same
[supervised subscriber](#stay-connected-supervised-connections) `want`, which retries request error
16 `unroutable` with capped backoff. The
publisher retries a write only when the write deadline expired before any bytes were sent. Once
a write starts sending, a failure stops the run. The demo never replays bytes the relay may already
hold.

At the prompts, enter the endpoint, ending in your token's root, and a **fresh namespace below it**.
The demo splits `quickstart/unique-run` into `["quickstart", "unique-run"]`. The SDK itself sends
fields verbatim. Both connections use those fields and the track `ticker`. If your token authorizes
only one exact namespace, enter the bare host as the endpoint and that whole namespace (a namespace
needs at least one field), and avoid overlapping publishers and stale cached objects.

```sh
read -r -p "Relay HTTPS endpoint with your token's root as its path: " RELAY_URL
read -r -p 'Namespace below that root (slash-separated): ' RELAY_NAMESPACE
mise run python:example:mux-global -- --url "$RELAY_URL" --namespace "$RELAY_NAMESPACE" --track ticker --count 1 --timeout 30
# Enter the Relay token at the hidden prompt.
```

The output includes these lines. Byte counts, timings, and ordering vary:

```text
starting             mode=both namespace=... track=ticker count=1
publisher connected  ...
subscriber connected ...
announced            ...
subscribed           ...
published            seq=1 bytes=...
received             group=0 bytes=... seq=1 ageMs=...
finished             published=1 received=1
```

`finished published=1 received=1` means success. A completed write only means the transport accepted
the object. The `received` line is what proves the round trip. The 30-second deadline covers
connection setup, waiting for demand, retries, and reception. An error prints a redacted `failed`
line and exits nonzero. Either way, the demo cancels and awaits its background tasks and closes both
connections.

The complete example is [demo.py](examples/mux_global/demo.py), with imports, token configuration,
and byte decoding. It bounds the run with `asyncio.timeout` and enters the SDK's async context
managers through `AsyncExitStack`, so it can run either side or both. Each connection closes when the
context exits, even if the second connection fails. Ordinary cleanup needs no `CancellationToken`. An
application with a fixed mode can write the same lifecycle as
`async with await connect_relay_publisher(...) as publisher:`.

### Subscribe and publish separately

Use two terminals in the same checkout. In **each** terminal, set `RELAY_URL` and `RELAY_NAMESPACE`
with the prompts above, using exactly the same values. Each process prompts for its own token. The
subscriber needs subscribe permission and the publisher needs publish permission. Start them within
60 seconds of each other, in either order. A subscriber started first retries the fresh-namespace
rejection. A publisher started alone waits for demand and fails at the overall deadline.

Subscribe to one object:

```sh
mise run python:example:mux-global -- --mode subscribe --url "$RELAY_URL" --namespace "$RELAY_NAMESPACE" --track ticker --count 1 --timeout 60
```

Publish one object from the other terminal:

```sh
mise run python:example:mux-global -- --mode publish --url "$RELAY_URL" --namespace "$RELAY_NAMESPACE" --track ticker --count 1 --timeout 60
```

The subscriber succeeds with `finished published=0 received=1` and the publisher with
`finished published=1 received=0`. Both modes handle errors and clean up as the combined run does.
See [demo options](examples/mux_global/README.md) for more objects and intervals.

### Use the local packages in your application

Inside a checkout, the uv workspace already holds all three packages as editable sources. Put a
script in `python/` and run it from the repository root with
`mise exec -- uv run --project python python python/your_script.py`.

## If the run fails

- A connection or handshake failure: check the endpoint, the Relay JWT's expiry and permissions, TLS
  trust, and whether QUIC over UDP can reach the relay. The demo redacts tokens. Keep them out of
  diagnostic reports.
- Repeated request error 16 `unroutable` (or `404 Broadcast not found` on older relays): check that
  the publisher is still running and that both sides use exactly the same authorized namespace.
  Error 16 `not found` means the namespace is announced but the track is not, so check the track
  name. The subscriber's retries stop at the run deadline.
- `waiting ... no relay demand yet` until the deadline: start the matching subscriber, and check the
  token's namespace prefix and its publish and subscribe permissions.
- A write failure after demand: delivery may be partial. The demo stops without resending. Decide
  whether to send fresh data or to replay under an explicit application policy before you try again.

## Subscription lifecycle

A subscriber connection can only subscribe. Publishing uses a separate publisher connection. The
names both SDKs use for each concept, and why, are in [SDK vocabulary](../spec/vocabulary.md).

`subscribe` returns a `RelaySubscription` at once. Await `subscription.subscribed` for the relay's
answer. It returns the acceptance info, which `on_subscribed` also receives. It raises
`SubscriptionRequestError` on rejection or request timeout, `SubscriptionConnectionClosedError` if
the connection ends first, or your own reason if you cancelled. Await `subscription.ended` to learn
that the subscription can no longer deliver, and why. It settles once and never raises. Its value
has the `kind` (`rejected`, `terminated`, or `cancelled`), the protocol `cause`, whether the
subscription had been `accepted`, and the `error`.

Both are `RelayAwaitable` objects, not bare futures, as are the publisher's `announced` and every
connection's `closed`. Any number of tasks can await them. A cancelled waiter or a timed-out
`asyncio.wait_for` leaves the result intact. `done()`, `result()`, and `add_done_callback()` read it
without allocating.

```python
subscription = subscriber.subscribe(namespace, track, RelaySubscriptionHandlers(on_object=handle))
await subscription.subscribed  # raises on rejection, closure, or cancel
subscription.ended.add_done_callback(lambda done: print("subscription", done.result().kind))
```

Cancelling a subscription stops that consumer, including any trailing objects after
`on_publisher_done`. Closing the connection stops all of its subscriptions. `on_publisher_done`
settles neither awaitable. It is the publisher's control notification: trailing objects can still
arrive, and the request stays open until you cancel it or the connection ends. The full state table
is in the [behavior contract](../spec/behavior.md#subscription-lifecycle).

The SDK sends namespace fields verbatim. You can subscribe to a known track directly. The SDK does
not interpret the payload or assume that a track holds audio, video, or timestamps. An accepted data
subscription has no inactivity deadline. The request timeout bounds only the relay's first answer.
The SDK schedules no application-level keepalive, but the aioquic transport sends a QUIC PING after
1 second in which it has sent nothing, on publisher and subscriber connections alike. The PING keeps
an idle connection open and lets a receive-only subscriber survive a NAT rebinding: the relay keeps
sending to the old address until a packet arrives from the new one. The Python transport offers a
3-second QUIC idle timeout, unless the `QuicConfiguration` you pass sets an `idle_timeout` other than
aioquic's 60-second default. Both ends use the lower offer, so a relay that dies without closing the
connection is noticed 3 to 4 seconds later on a low-latency path, instead of after the relay's own 10
seconds. Each subscription
cancels independently. Your application owns connection shutdown.

A subscription without a location filter (no `parameters`, or `NoLocationFilter()`) starts at the
beginning of the relay's cached latest group, on every track. A subscriber that joins an ongoing
track receives that group, which can be stale, and everything published after. It can therefore get
data it already has, for example from a snapshot or from before a reconnect, so make messages that
append to state safe to apply twice, and put a timestamp in short-lived ones such as cursors and
reactions, so readers can drop old messages. To reach further back, pass
`MessageParameters(location_filter=RelativeGroupFilter(groups_before_next=N))`, where `1` starts at
the current group and `N` starts N-1 groups before it. You can also pass an `AbsoluteLocationFilter`
with an explicit start. The relay serves either from its cache, as far back as it still holds. Both
filters come from `moq_core`. See
[late subscribers](../spec/relay-interop.md#late-subscribers-and-location-filters).

Object callbacks are plain synchronous callables that run as streams deliver objects. The SDK adds no
application queue, no ordering across streams, no JSON decoding, no clock synchronization, and no
media scheduling. To await work without blocking delivery, use
[`subscribe_events`](#consume-asynchronously). Handle subgroup resets and connection closure in your
code. The API does not promise exactly-once or gap-free delivery. The SDK reports every reset it
receives, but the relay may drop a reset for a subgroup it had not begun forwarding. An aborted group
can then leave no trace except a gap in group IDs
([subgroup resets](../spec/relay-interop.md#subgroup-resets)). `on_publisher_done` may arrive before
trailing objects in transit, and it does not end the subscription. Cancel the subscription when you
are finished with it.

The SDK sends every `MessageParameters` field you set, but moq-relay acts on only some of them. It
honors `subscriber_priority` and `location_filter` on the subscribe. It ignores `group_order` (the
relay always serves Descending), `new_group_request`, both delivery timeouts, and a per-request
`authorization_tokens`. Because the relay ignores `new_group_request`, there is no protocol keyframe
request through the relay. An application that needs one sends it to the publisher on a track of its
own. See [subscription parameters](../spec/relay-interop.md#subscription-parameters).

For media, `caprid_relay.media.media_subscribe_parameters(kind)` gives a subscription the subscriber
priority that puts audio ahead of video when the viewer's downlink is congested. It uses 16 for audio
and 96 for video, the same values `media_track_properties` gives the publisher. moq-relay orders what
it sends a viewer by subscriber priority alone and ignores the publisher's, so without it audio waits
behind video's backlog. Pass other parameters as `overrides`. A `subscriber_priority` there replaces
the default. See [media subscribing](../spec/behavior.md#media-subscribing), which also covers
`caprid_relay.media.FrameReader`, the reader that turns a media track's objects into frames in decode
order.

```python
from caprid_relay.media import media_subscribe_parameters

audio = subscriber.subscribe(namespace, "audio", handlers, parameters=media_subscribe_parameters("audio"))
video = subscriber.subscribe(namespace, "video", handlers, parameters=media_subscribe_parameters("video"))
```

`subscription.update(parameters)` sends REQUEST_UPDATE, the protocol's way to change what an accepted
subscription delivers. **moq-relay does not implement it.** The relay never acknowledges an update.
Any update, including `MessageParameters(forward=0)` or an empty one, ends the subscription within one
round trip with `on_publisher_done` (status 2 `track ended`) and stops delivery. `on_update_ok` never
fires. To pause, cancel the subscription and subscribe again later. To change the track, the
priority, or the filter, use a [switchable subscription](#switching-tracks), which opens the new
subscription before it cancels the old one
([relay interop deviation 4](../spec/behavior.md#relay-interop-deviations)). Subscribing with
`parameters=MessageParameters(forward=0)` does not work either. moq-relay refuses it with request
error 3 `FORWARD=0 not supported` through `on_error`, and the connection stays open.

The protocol allows updates only after acceptance. An update you issue before `on_subscribed` waits
in order and goes out as soon as the relay accepts. At most eight can wait, and one more raises a
`RelayError` with code `UPDATE_QUEUE_FULL`. Updating an ended subscription raises `RelayError` with
code `CLOSED`. A relay that refuses an update with REQUEST_ERROR reaches `on_error`, which ends the
subscription.

Re-subscribing after `on_publisher_done` creates a new request, and it cannot bring back a finished
track. Once the publisher has gone, the relay answers with request error 16 `unroutable`. While the
publisher's namespace stays announced, the relay replays the finished track's cached last group
followed by another done, one round trip later each time. Do not re-subscribe to a track the
publisher ended until your application knows new content exists. A status-2 done alone does not show
that, because moq-relay also sends one after this subscription's own `update()`, and then
re-subscribing is how you apply the change. Apply retry backoff to done callbacks as well as to
retryable request errors, and define any continuity policy in your application. See
[publisher restarts and resubscription](../spec/relay-interop.md#publisher-restarts-and-resubscription)
for retry, trailing-object, and publisher-generation guidance.

### Connection options and argument errors

`connect_relay_subscriber` has one deadline, `connect_timeout` in seconds, that covers token
resolution and both handshakes. On Linux, a relay address that refuses the connection (nothing
listens on its UDP port) fails at once with `TRANSPORT_ERROR` in phase `connecting`, with the
operating system's `ConnectionRefusedError` in the `__cause__` chain, as in TypeScript. On other
systems such as macOS, and for an address that never answers, the attempt waits out the deadline and
fails with `CONNECTION_TIMEOUT`.

The optional `cancellation` token controls the connection's whole lifetime. Cancelling it closes an
established connection, and `closed` carries the reason. An explicit `jwt` query parameter on the
endpoint takes precedence over `get_token`, matching the Relay authentication convention. An empty
one (`?jwt=`) is a `ValueError` before anything connects: put a token in it, or drop it and use
`get_token`. An endpoint with another scheme than `https`, a fragment, or userinfo is also a
`ValueError`. An endpoint that is not a string holding an absolute URL with a host is a `TypeError`.
With no `url`, a missing `get_token`, or a token that names no root, is a `TypeError`, and a root
that cannot be a URL path is a `ValueError`, all before the transport is used.

Every deadline (`connect_timeout`, `request_timeout`, and `write_timeout`) must be greater than 0 and
at most 2147483.647 seconds, the same bound the TypeScript SDK's timers impose. A value outside that
range is a `ValueError`. A value that is not a number, including a `bool`, is a `TypeError`.

In-flight operations re-raise your application's exact cancellation reason. With a bare `cancel()`,
that reason is `Cancelled`, which is not a `RelayError`. Handle lifetime cancellation separately from
SDK errors: when you stop normally, compare the exception to your `CancellationToken.reason`.
`RelaySubscriber` is also an async context manager that closes on exit.

Namespaces are lists or tuples of 1 to 32 non-empty string fields, sent verbatim without splitting on
`/`. A single `str` is a `TypeError`, not a one-field namespace. [protocol.json](../spec/protocol.json)
pins the 32-field protocol limit, and more fields is a `ValueError`. Track names must be non-empty
strings. Both rules apply to publishing and subscribing alike. The SDK checks them before it calls
the token provider or the transport factory, or reads any connection state. See the Arguments table
in [behavior.md](../spec/behavior.md#arguments).

See [Errors and recovery](#errors-and-recovery) for stable SDK error codes, phases, and preserved
transport causes.

### Token expiry

The relay ends a session when its token expires, and a live session cannot take a new token. Every
connection exposes `expires_at`, the time that will happen. It comes from the JWT's `exp` claim, or
from a `RelayCredential` your token provider returns when the token is not a JWT or your server knows
better.

```python
from datetime import UTC, datetime

from caprid_relay import RelayCredential, connect_relay_subscriber


async def get_token() -> RelayCredential:
    token, expires = await fetch_relay_token()  # your server
    return RelayCredential(token, datetime.fromtimestamp(expires, UTC))


subscriber = await connect_relay_subscriber(url, get_token=get_token)
print("ends at", subscriber.expires_at)
```

At that time the connection closes with `UNAUTHORIZED` in phase `connection`. The plain connections
do not prevent it, so open a replacement before then. The
[supervised connections](#stay-connected-supervised-connections) do this for you. They open the
replacement before closing the old connection, a minute before expiry by default (`rotate_before`).

If you already have a token, hand it back on the first dial and fetch a fresh one on subsequent
dials (a `GOAWAY` rotation reuses the live token when it is not near expiry and stays on the same
host). Omitting `url` takes the room endpoint from the
token's `root` claim automatically, so you do not need to pre-fetch a token just to build a URL:

```python
def make_token_provider(initial_token: str | None):
    async def get_token() -> str:
        nonlocal initial_token
        if initial_token is not None:
            token, initial_token = initial_token, None
            return token
        return await fetch_relay_token()

    return get_token
```

### Switching tracks

REQUEST_UPDATE names no track, so moving a viewer between layers (`video-hi`, `video-mid`,
`video-lo`) takes a new subscription. `subscribe_switchable` keeps one set of handlers on whichever
subscription is active and moves them make-before-break. `switch_to` subscribes to the new track
while the old one keeps delivering, and cuts over once a new object passes `until`.

```python
from caprid_relay import CancellationToken, SwitchableHandlers

switchable = subscriber.subscribe_switchable(
    namespace,
    "video-mid",
    SwitchableHandlers(
        on_switched=lambda info: decoder.reset(),  # the next object starts the new layer
        on_object=lambda obj, track: decoder.decode(obj, track),
    ),
)
await switchable.subscribed


def near_playhead(obj) -> bool:
    # Your own timestamps, not group IDs: no later than the next frame, a few frames behind at most.
    t = timestamp_of(obj)
    return last_delivered - 5 * frame_duration <= t <= last_delivered + frame_duration


# Keep the old layer open for a second to deliver groups still in flight on it.
probe = CancellationToken()
asyncio.get_running_loop().call_later(5, probe.cancel)
await switchable.switch_to("video-hi", until=near_playhead, drain=1.0, cancellation=probe)
```

- Handlers see only the active subscription, and get its track name as their last argument.
  `on_switched` receives a `SwitchedInfo` (`from_track`, `to_track`, `subscribed`) before the first
  object of the new track. A switchable has no `update()`. To change a filter or priority, switch to
  the same track with new `parameters`. Parameters are not inherited.
- `until` defaults to `"first-object"`. That works where delivery is in order, but it can skip media.
  The relay starts a subscription at its cached latest group, which can be stale, and a subscriber on
  another relay can lose the first object. Compare your own timeline, not group IDs, because each
  track numbers its own groups.
- `switch_to` starts at once and returns a `RelayAwaitable`. A timed-out `wait_for` on it leaves the
  switch pending. Pass `cancellation=` to abandon it. The awaitable raises, and the old track keeps
  playing, if the new subscription fails, a newer `switch_to` replaces it, or the token is cancelled.
  `ended` settles when the active subscription ends. `cancel()` cancels everything. See
  [switching tracks](../spec/behavior.md#switching-tracks) for the full contract and measured cutover
  times.

## Consume asynchronously

`subscribe_events` creates a subscription owned by a single async iterator. Always wrap the loop in
the iterator's async context manager, so that a `break`, a consumer exception, or task cancellation
releases the subscription:

```python
async with subscriber.subscribe_events(["sensors", "lab"], "readings", capacity=32) as events:
    async for event in events:
        if event.type == "object":
            await process_reading(event.value.payload)
        elif event.type == "subgroup_reset":
            print("Objects may be missing", event.value)
        elif event.type == "publisher_done":
            print("Publisher finished; trailing objects may arrive", event.value)
        # break is safe inside async with; consumer exceptions propagate after cleanup.
```

Python's `async for` alone does **not** close an iterator on `break`. Instead of `async with`, you can
use `try`/`finally: events.close()` or `contextlib.aclosing(events)`. Cancelling a task that awaits
`anext()` also closes the subscription. That includes the expiry of `asyncio.timeout()` or
`asyncio.wait_for(anext(events), ...)`. The caller receives `TimeoutError`, the subscription is
cancelled, and later reads return end of iteration. Use these deadlines to end consumption, not to
skip an idle interval and resume. To cancel this iterator without affecting the connection, pass a
separate `CancellationToken` as `cancellation=`. The loop raises the cancellation reason and consumer
exceptions to its caller.

The default capacity is **64 events**, lifecycle events included. It counts events, not bytes, and an
object may be up to 16 MiB plus properties. An overflow discards the queued events, cancels the
subscription, and raises `SubscriptionOverflowError`. A request failure raises
`SubscriptionRequestError`. Connection closure raises `SubscriptionConnectionClosedError`, before or
after acceptance, and even for a clean close, because closure does not prove that every object
arrived. These errors propagate out of the loop to the caller. `publisher_done` is an event, never
the end of iteration. Events keep their arrival order, with no ordering across streams and no
transport-wide backpressure. Leaving early releases the owned subscription and its observers without
closing `subscriber` or other consumers. Only one pending `anext()` is supported, and a concurrent one
raises `RuntimeError`. See the
[complete event and ownership contract](../spec/behavior.md#async-subscription-consumption).

An `async def` subscription callback raises `TypeError` before anything is sent. A synchronous
callback that returns an awaitable emits `RuntimeWarning`. The SDK closes a returned coroutine, and
cancels a returned future or task and observes its exception. The SDK never awaits callbacks, so use
`subscribe_events` for async consumers. The SDK copies the handlers when it creates the subscription,
so later assignments to the handler object do not change that subscription.

## Stay connected: supervised connections

`connect_relay_publisher`, `connect_relay_subscriber` and `connect_relay` never reconnect or resubscribe. A
live application that has to survive network loss can use the supervisors instead. They take the same
connection options and return once their first connection is up. With no `url`, every later
connection dials the endpoint the first one rooted at its token's root, so a later token that does
not grant that path fails with `UNAUTHORIZED` rather than moving the connection.

```python
from caprid_relay import SupervisionBackoff, WantHandlers, connect_supervised_publisher, connect_supervised_subscriber

publisher = await connect_supervised_publisher(
    url,
    namespace=["room", participant_id],  # the root: each connection serves root + one generation field
    get_token=get_token,
    on_status=lambda status, error: print("publisher", status, error),
)
video = publisher.register_track("video")  # the same writer across reconnects

subscriber = await connect_supervised_subscriber(url, get_token=get_token)
subscriber.want(
    "alice/video",
    ["room", "alice"],
    "video",
    WantHandlers(
        on_object=decoder.push,
        on_restarted=lambda reason, namespace: decoder.reset(),  # the gap is not filled
        on_switched=lambda info: decoder.reset(),  # a newer generation took over with no gap; see below
        on_error=lambda error: print("gave up on alice/video", error),
    ),
    generations=True,
    stale_after=3.0,
)
```

The supervised publisher reconnects with backoff, from 0.5 s up to 10 s, whenever its connection
ends. Each connection is a new **generation** with its own namespace: the root plus a field that sorts
by start time. Each generation gets a fresh namespace because the relay never hands existing
subscriptions to a reconnected publisher, and can keep serving a dead one's cached objects
([publisher recovery](../spec/publisher-recovery.md)). Only the SDKs' wants follow generations,
though. For viewers that subscribe to one namespace directly, such as a Rust or `@moq/watch` player,
pass `generations=False`. Every connection then announces the root itself, and each track's group
IDs continue across connections instead of restarting at 0. On a rotation, the replacement announces
the root while the old connection still serves; once tracks move, the old connection closes, viewers
get `PUBLISH_DONE`, and they resubscribe (a `want` without `generations=True` does that at once).
If you self-host your relay, it must prefer the newest announcer when two publishers share a
namespace ([duplicate announce](../spec/relay-interop.md#duplicate-announce)). The trade-off is that viewers
no longer get a make-before-break cutover (expect a brief gap and `on_restarted` instead of
`on_switched`), and SDK wants must leave `generations` off (the default). The publisher registers
every track again on each generation. It never replays writes. While no generation is up, a write
raises `RECONNECTING` at once, and so does an operation that the connection's end interrupted. Write
the next object, or the next keyframe, when the publisher is live again. A
`caprid_relay.media.FrameWriter` on a supervised track treats `RECONNECTING` as an interruption and
resumes at the next keyframe.

`want(key, namespace, track, handlers, ...)` keeps one track subscribed until `unwant(key)`. It
retries the announce race. With `generations=True`, `TRACK_ENDED` means the want waits for a strictly
newer generation of that track, even across reconnects. `on_publisher_done` runs immediately. Streams
already on their way can still deliver objects for up to a second before `on_restarted`.

On a fixed namespace the want resubscribes at once when `PUBLISH_DONE` ends a subscription that
was making progress, which is what a publisher replaced on the same namespace looks like. This can
replay the cached last group and end-of-track. Compare group and object IDs within a publication
only: a replacement publisher can reuse them.

In other cases the want retries `PUBLISH_DONE` or a rejection that waiting may fix, with backoff
from 0.25 s up to 8 s, or as soon as its namespace is announced again
(after `TRACK_ENDED`, announced again after a withdrawal), so a restarted publisher is picked up
within about a round trip of its announcement. It also moves to the replacement connection. With
`stale_after` in seconds, it resubscribes a track that went silent. Set that only for tracks that are
never silent while live. With `generations=True`, it discovers the publisher's root and stays on the
newest generation, moving as soon as a newer one is announced, with no application channel. A
rejection that waiting does not fix, such as bad credentials or a malformed request, reaches
`on_error`, and the want stops. To change the backoff bounds, pass
`SupervisionBackoff(initial_delay=..., max_delay=...)` as `reconnect=` to any supervisor or as
`retry=` to a want. See the [supervised contract](../spec/behavior.md#supervised-connections).

A move to a newer generation is make-before-break, as with `switch_to`. The old subscription keeps
delivering until the new generation delivers, and `on_switched` runs at the cutover with a
`WantSwitchedInfo` instead of `on_restarted`. Wanting the same key again with another track or other
parameters moves the same way, so a supervised viewer changes layers without a gap:

```python
# Cut over once the new layer reaches what was already shown, and let the old one finish in-flight groups.
subscriber.want(
    "alice/video",
    namespace,
    "video-hi",
    handlers,
    generations=True,
    until=lambda obj: timestamp_of(obj) >= last_shown_timestamp,
    drain=1.0,
)
```

`until` and `drain` mean what they mean on [`switch_to`](#switching-tracks), and apply to every move
of the want. Compare your own timeline, never group IDs, because each generation and each track
numbers its own groups. Wanting the key again with only `until`, `drain`, `stale_after`, `retry`, or
the handlers changed swaps them without resubscribing. Another namespace, or turning `generations` on
or off, replaces the want.

The supervisors **rotate** before the token expires ([token expiry](#token-expiry)), so a long
session never reaches the relay's deadline. `rotate_before` seconds (default 60) before `expires_at`,
they call `get_token` again and open the replacement while the old connection still serves. The
publisher's next generation is announced, each track moves to it once viewers subscribe there, and
the old generation closes. Each want moves its subscription to the new connection, as in any other
move. When the want's target is unchanged, the cutover is invisible: no callback runs, and nothing is
lost or repeated. Call `rotate()` to rotate now, for example after you revoke a token. See
[rotation](../spec/behavior.md#rotation).

They rotate the same way when the relay sends **GOAWAY**, as a relay does when it drains: the
connection keeps serving until the replacement has taken over, and the status stays `live`. The
replacement reuses the live token while more than 10 s of it is left, so a drain doesn't send every
client to your token endpoint at once, and it dials after a random wait of up to a second, so they
don't all redial in the same instant. If the relay names a new URI on the same host, the replacement
dials it; pass `allow_goaway_host_change=True` to follow a URI on another host.

For video, viewers keep the old generation's picture until the new generation's first keyframe. A
`FrameWriter` asks for that keyframe through `on_keyframe_needed` as soon as viewers subscribe to the
new generation, so honor it. In a live test that honored the request, video switched 46 to 206 ms
after `rotate()`, and no viewer went more than one frame without a picture. An encoder that ignores
the request switches at its next scheduled keyframe, up to one keyframe interval later. The move
also reports `True` from `demand_changes()` while demand carries over. Force a keyframe on it, but
don't restart the encoder. moq-relay can't give a live connection a new token today, so every
rotation opens a new connection and generation.

### Test recovery by dropping the transport

To check how your application handles a lost connection, close the transport under it on purpose.
`caprid_relay.quic.connect_quic` is the factory the connect functions use when `create_transport`
is left out. Wrap it, keep each transport it opens, and close them when you want a drop:

```python
from caprid_relay import connect_supervised_publisher, connect_supervised_subscriber
from caprid_relay.quic import connect_quic

opened = []


def create_transport(url, protocols):
    connecting = connect_quic(url, protocols)
    opened.append(connecting.transport)
    return connecting


def drop_connections():
    """Drop every open connection, as a network loss would."""
    for transport in opened:
        transport.close(0, "chaos: dropped")
    opened.clear()


publisher = await connect_supervised_publisher(
    url, namespace=namespace, get_token=get_token, create_transport=create_transport
)
subscriber = await connect_supervised_subscriber(url, get_token=get_token, create_transport=create_transport)
```

After `drop_connections()`, each supervisor reports `reconnecting` and then `live` through
`on_status`. The publisher comes back as a new generation, and each want resubscribes on the new
connection. Against `ord.relay.mux.global`, a want following generations was receiving again about
1 s after the drop.

## Discover who is publishing, with no server

A call needs the list of people in it, and a dashboard needs the list of cameras that are up. The
relay already knows which namespaces its publishers have announced, so an application can read that
list from the relay and run no roster server of its own. `subscriber.publishing_roots()` reads the
list and keeps it correct across reconnects and token rotations. The example below is a room roster,
but the API has no notion of a room. It follows whatever prefix you give it.

### The namespace layout

A publishing-roots view reads one layout and treats it as a contract: a prefix, then a root, then a
generation.

```text
room/standup                     the prefix, which you choose
room/standup/ada                 a root: one live party, named by its last field
room/standup/ada/0mwmoh58v0da3   a generation: one connection of ada's supervised publisher
```

- The **prefix** is any namespace the subscriber's token allows it to discover, or `()` for the
  connection's whole scope. On a [room-rooted endpoint](#endpoint-and-credentials), `()` makes each
  participant a root directly under the room. Use a subspace such as `("p",)` instead when the room
  also holds namespaces that are not participants.
- Each namespace one field below the prefix is a **root**. A root is one entry in the list, and its
  last field is its `id`.
- A [supervised publisher](#stay-connected-supervised-connections) on `[*prefix, id]` announces each
  of its connections one field below its root, as a **generation**. The view counts a root once,
  however many generations it has had.
- An unsupervised publisher (`connect_relay_publisher`) on `[*prefix, id]` announces the root itself.
  It counts too.
- The view ignores anything deeper than a generation, and the prefix itself.

Publishing here means announced. A publisher announces its namespace when it registers its first
track, before it writes anything. A publisher with no track announces nothing, so it is never a
root.

### Follow the roots

Each party publishes under the prefix at its own id. Any party that wants the list opens a view on
the prefix.

```python
from caprid_relay import (
    MoqtObject,
    PublishingRootsChange,
    PublishingRootsHandlers,
    WantHandlers,
    connect_supervised_publisher,
    connect_supervised_subscriber,
)

prefix = ["room", room_id]

# Every party publishes under the prefix, at its own id.
publisher = await connect_supervised_publisher(url, namespace=[*prefix, my_id], get_token=get_token)
camera = publisher.register_track("video")

# Any party that wants the list follows the prefix.
subscriber = await connect_supervised_subscriber(url, get_token=get_token)


def on_changed(change: PublishingRootsChange) -> None:
    for root in change.added:
        if root.id == my_id:
            continue  # the view reports your own publisher too

        def on_object(obj: MoqtObject, root_id: str = root.id) -> None:
            show_frame(root_id, obj)

        subscriber.want(
            f"video/{root.id}", root.namespace, "video", WantHandlers(on_object=on_object), generations=True
        )
    for root in change.removed:
        subscriber.unwant(f"video/{root.id}")
    print("loaded" if change.initial else "changed", [root.id for root in change.present])


roots = subscriber.publishing_roots(
    prefix,
    PublishingRootsHandlers(
        on_changed=on_changed,
        on_error=lambda error: print("discovery failed for good", error),
    ),
)
```

With ada already in the room, bob joining and then closing the publisher, ada's process prints:

```text
loaded ['ada']
changed ['ada', 'bob']
changed ['ada']
```

`on_changed` is required. It receives one `PublishingRootsChange`:

- `added` holds the roots that started publishing. On the first call it holds every root that was
  already publishing, which can be none.
- `removed` holds the roots that stopped. It is empty on the first call.
- `present` is a tuple of every `PublishingRoot` after the change, in the order the view first saw
  them.
- `initial` is true on the first call only. That call is the load, and it always comes, even for an
  empty prefix. An application that announces arrivals skips it. Every later call names at least one
  root in `added` or `removed`.

The view itself has the same state. `roots.loaded` is false until the first `on_changed`, so you can
tell an empty room from one that has not loaded yet. `roots.present` is the same tuple `on_changed`
last received. `roots.close()` stops the view. It is idempotent, and the view delivers nothing after it.
`subscriber.close()` closes every view too, without calling its handlers.

Each `root.namespace` is the prefix followed by the root's `id`. Hand it to `want()` with
`generations=True`, as above, to follow that root's media across its publisher's reconnects and
rotations. Unwant the key when the view removes the root.

What the view reports, and when:

- The load comes about one round trip and 0.05 s after the call.
- A publisher's clean `close()` removes its root about 105 ms later on the same relay, and about 210
  ms later from another relay of the cluster. The view waits 0.1 s after the relay withdraws a
  root's last namespace before it removes the root.
- A crashed or frozen publisher stays announced until the relay's idle timeout. The view removes its
  root about 3 s after the crash for a publisher on the native QUIC transport, which offers a 3 s idle
  timeout, and 10 to 13 s after it for one in a browser.
- A publisher's token rotation reports nothing. Neither does the subscriber's own rotation.
- While the subscriber reconnects, the view keeps its last state. Once the new connection has
  loaded, one `on_changed` reports what changed meanwhile, with additions and removals together. A
  root whose removal was already pending when the connection dropped can be removed in a later call.

`on_error` runs only for a failure that no retry fixes, such as a relay without namespace discovery.
The view has closed by then. See the [publishing-roots contract](../spec/behavior.md#publishing-roots).

### Presence: read the documents with a want

A root tells you that something is announced. It does not tell you who it is, and a frozen publisher
stays announced for about 10 s. The TypeScript SDK has presence helpers for this. Each party
publishes a small JSON document on a `presence` track and resends it every 2 s as a heartbeat
([TypeScript guide](../ts/GUIDE.md#presence-a-document-and-a-heartbeat-for-each-root)).

The Python SDK has no presence helper. A Python application can still read presence, because the
track is plain JSON with no added fields. Each object is one party's whole document, in a group of
its own. Want the `presence` track of each root and keep the newest document. A want can deliver the
relay's cached copy of an object again after it resubscribes, so count an object only when it is
newer than the last one. Newer means a larger group ID in the same generation, or a newer
generation.

```python
import time

from caprid_relay import (
    MoqtObject,
    PublishingRootsChange,
    PublishingRootsHandlers,
    WantHandlers,
    connect_supervised_subscriber,
    read_json,
)

STALE_AFTER = 6.0  # three of the publishers' 2 s heartbeats

subscriber = await connect_supervised_subscriber(url, get_token=get_token)
documents: dict[str, object] = {}
payloads: dict[str, bytes] = {}
heard: dict[str, float] = {}
route: dict[str, str] = {}  # the generation each want is subscribed to
newest: dict[str, tuple[str, int]] = {}  # the (generation, group) of the last object counted


def is_stale(root_id: str) -> bool:
    return time.monotonic() - heard[root_id] >= STALE_AFTER


def counts(root_id: str, group_id: int) -> bool:
    """Whether an object is newer than the last one counted. A relay's cached copy is not."""
    generation = route.get(root_id)
    if generation is None:
        return False
    if root_id not in newest:
        return True
    last_generation, last_group = newest[root_id]
    if generation == last_generation:
        return group_id > last_group
    return generation > last_generation or is_stale(root_id)  # generations sort by start time


def on_presence(root_id: str, obj: MoqtObject) -> None:
    if obj.status != "normal" or not counts(root_id, obj.group_id):
        return
    newest[root_id] = (route[root_id], obj.group_id)
    if payloads.get(root_id) != obj.payload:
        try:
            document = read_json(obj)
        except ValueError:
            return  # not JSON: keep the document you had
        payloads[root_id] = obj.payload
        documents[root_id] = document
        print("document", root_id, document)
    if root_id in documents:
        heard[root_id] = time.monotonic()


def follow(root_id: str, namespace: tuple[str, ...]) -> None:
    def on_object(obj: MoqtObject) -> None:
        on_presence(root_id, obj)

    def on_generation(generation_namespace: tuple[str, ...]) -> None:
        route[root_id] = generation_namespace[-1]

    subscriber.want(
        f"presence/{root_id}",
        namespace,
        "presence",
        WantHandlers(
            on_object=on_object,
            on_subscribed=lambda info, generation_namespace: on_generation(generation_namespace),
            on_switched=lambda info: on_generation(info.to_namespace),
        ),
        generations=True,
    )


def on_changed(change: PublishingRootsChange) -> None:
    for root in change.added:
        follow(root.id, root.namespace)
    for root in change.removed:
        subscriber.unwant(f"presence/{root.id}")
        for state in (documents, payloads, heard, route, newest):
            state.pop(root.id, None)
        print("left", root.id)


roots = subscriber.publishing_roots(["room", room_id], PublishingRootsHandlers(on_changed=on_changed))


def live() -> dict[str, object]:
    """Members heard from within the stale window."""
    return {root_id: document for root_id, document in documents.items() if not is_stale(root_id)}
```

Against three TypeScript parties that call `publishPresence`, this prints each document once, then a
new one when dora changes the document, and `left` when bob closes the publisher and carol is killed:

```text
document bob {'name': 'Bob', 'handRaised': False}
document carol {'name': 'Carol', 'handRaised': False}
document dora {'name': 'Dora', 'handRaised': False}
document dora {'name': 'Dora', 'handRaised': True}
left bob
left carol
```

Treat a document as untrusted input, and check its shape before you use it. Any party whose token can
publish under the prefix can send any JSON.

How fast this learns that a party has gone:

| What happened | What you see | When |
| --- | --- | --- |
| The party closed its publisher | Its root in `removed` | About 105 ms later on the same relay |
| The party crashed or froze | `live()` drops it | 6 s after its last heartbeat, with the default 2 s heartbeat |
| The party crashed or froze | Its root in `removed` | At the relay's idle timeout: about 3 s later for a native QUIC party, 10 to 13 s for a browser |

A Python party that publishes no `presence` track is still a root, so `publishing_roots()` lists it.
A TypeScript presence view does not, because it reports a party only once it has read a document
from it. The track format is in the [presence track](../spec/media-layer.md#presence-track) section
of the media-layer spec.

### Select one kind of party with a label

To list one kind of party, put a label in the namespace before the id, and view the prefix that ends
with the label. Publish participants on `["room", room_id, "participant", who]` and bots on
`["room", room_id, "bot", name]`. Then follow only the participants:

```python
participants = subscriber.publishing_roots(
    ["room", room_id, "participant"],
    PublishingRootsHandlers(on_changed=lambda change: print("participants", [root.id for root in change.present])),
)
```

The relay filters by prefix, so it sends this view nothing about bots. A label after the id, or
inside a presence document, would make every viewer discover everything and filter it locally.

The view's prefix must end one field above the ids. With this layout a view on `["room", room_id]`
loads empty, because every generation is three fields below it.

### Things to check

- **An empty list with no error can mean a token problem.** If the subscriber's token does not grant
  the prefix, the relay accepts the request and sends nothing. The view loads empty, and `on_error`
  never runs.
- **A publisher needs a track to be listed.** A publisher announces its namespace when it registers
  its first track.
- **Handlers must be synchronous.** Passing an `async def` as `on_changed` or `on_error` raises
  `TypeError` from `publishing_roots()`. The SDK logs a handler that raises, and the view carries
  on.
- **A closed subscriber raises.** `publishing_roots()` on a closed subscriber raises `RelayError`
  with code `CLOSED`.
- **The view includes you.** Your own publisher is a root under the prefix like any other. Skip your
  own `id` where it matters.
- **Views and wants can overlap.** One connection can hold a view on a prefix, more views on
  prefixes under it, and wants on the roots, all at once. They share one discovery request. Only
  `namespace_events`, on an unsupervised subscriber, refuses an overlapping prefix with
  `PREFIX_OVERLAP`, and `()` overlaps every other prefix.
- **A publisher's own reconnect can look like a leave.** A rotation opens the new connection before
  it closes the old one, so it reports nothing. A reconnect after a lost connection has no old
  connection to overlap with. If the relay sees the old connection close before the new one
  announces, the view removes the root and then adds it again. Want the root again when the view
  adds it, as the samples above do.

## Publishing lifecycle

A publisher connection serves one namespace with any number of tracks. It uses a separate transport
from subscriber connections. Publishing needs no camera, microphone, catalog, or timestamps. To
publish and subscribe on one connection, use
[`connect_relay`](#publish-and-subscribe-on-one-connection). Its publications behave as described here.

Publishing follows Relay's announce-and-serve flow. `register_track()` registers the track and sends
nothing. `write()` waits for the relay to subscribe upstream, which is called demand, before it sends
bytes. Start a subscriber to create that demand. The write deadline, `write_timeout`, defaults to 10
seconds and covers both the wait for demand and the transport write.

A `RelayError` with code `WRITE_TIMEOUT` and `phase == "waiting-for-demand"` means this attempt sent
no object bytes. Choose the next write by your application's freshness and deduplication policy: the
code alone does not prove that a replay is safe. If the relay has solicited namespace prefixes but
none covers this publisher's namespace, the demand deadline raises `NAMESPACE_NOT_SOLICITED` instead.
Check the token and namespace rather than retrying blindly. The track stays open, and a later
matching solicitation can let it continue. An ordinary absence of subscribers still raises
`WRITE_TIMEOUT`.

A token that grants no publishing at all never gets a solicitation, so the SDK fails it early. When
the connection's token is a JWT with a `get` claim and no `put` claim, a write that would wait for
demand raises `NAMESPACE_NOT_SOLICITED` at once instead of timing out, and so does `announced`. This
usually means the publisher connected with a viewer's token. The connection and the tracks stay open,
but nothing will publish until you connect with a token whose `put` claim covers the namespace. The
SDK reads the claims without verifying them and checks nothing else: a token whose `put` grants some
other namespace still raises `NAMESPACE_NOT_SOLICITED` at the write deadline.

A failed or cancelled write resets its stream and leaves `track.closed` false while the publisher
connection stays open. A change in the relay's subscription raises `SUBSCRIPTION_CHANGED`, and a
transport deadline raises `WRITE_TIMEOUT`. The next write uses a new group ID. Choose fresh data or
the next random-access point, because bytes already delivered cannot be withdrawn. If demand went
away, the next write waits for a new relay subscription, and `demand_changes()` keeps reporting
changes.

The publisher announces its namespace when you register the first track. `publisher.announced`
settles when that announce has reached the wire. The relay acknowledges nothing more, and it routes
subscribes to the namespace about a round trip later. It rejects a subscribe that arrives before then
with request error 16 (`DOES_NOT_EXIST`), reason `unroutable`. A subscriber on another relay of the cluster waits
longer, until its relay learns the route.

The SDK does not retry a subscribe. A subscriber can wait for `subscriber.namespace_events(prefix)`
to report the namespace `announced`, which avoids the race. The prefix matches whole fields, and
a namespace equal to the prefix is reported as the prefix itself, so `("program",)` discovers a
publisher on `("program",)`. The empty prefix `()` discovers the connection's whole scope: every
namespace in the room on a room-rooted endpoint, and nothing from other rooms. It can instead retry that rejection within
its own budget, as a supervised subscriber's [want](#stay-connected-supervised-connections) does. A
process that owns both sides awaits `announced` before subscribing, which narrows the race but does
not close it: subscribing as soon as the publisher's `announced` settles can still fail with
`unroutable`, especially across relays ([measurements](../spec/relay-interop.md#announce-propagation)). With
discovery, a later `unroutable` means the namespace has gone since. Wait for its next `announced`
instead of retrying on a timer ([discovery contract](../spec/behavior.md#discovery)). `announced`
stays pending while no solicitation covers the namespace, and the connection's closure ends it if
that comes first. For a token that grants no publishing at all, it raises `NAMESPACE_NOT_SOLICITED`
at once, as described above.

Each write copies its bytes and sends one independent group that holds one object. Await each write.
A concurrent call raises `WRITE_PENDING` instead of growing a queue. Completion means the transport
accepted the complete group, not that a viewer acknowledged it. The publisher keeps nothing to replay
after it sends an object. What a late subscriber gets also depends on relay caching and subscription
filters. A failed write may have delivered partial data, and the SDK does not retry it.

Optional `track_properties` on `register_track()` and `properties` on `write()` carry explicit
protocol metadata as `KeyValuePair` values. Property types, and values of even-numbered types, must
be non-negative integers up to `2**64 - 1`, the largest value the core's varint carries. A `bool` is
not an integer here. Values of odd-numbered types must expose a bytes-like buffer, and the SDK copies
them. An invalid property raises `TypeError` that names the property index, before a write starts or
a track is registered. At the same point, these raise `ValueError`:

- a byte value longer than 65535 bytes
- `track_properties` that encode to more than 65525 bytes (the room `SUBSCRIBE_OK` has), hold more
  than 64 pairs (the relay's limit), or carry a `0x0E` above 255 or a `0x22` other than 1 or 2 (values
  draft-22 rules out). Any of these would leave the track unsubscribable.
- object `properties` on `write()` that encode to more than 64 KiB, which the relay drops silently

The SDK measures the encoding with the core's own encoder, so an oversized property never opens a
stream. The SDK adds no default timescale, timestamp, or LOC media packaging. An object's payload is
limited to 16 MiB.

`prop_int` and `prop_bytes` build a property in the form its type requires, and check it when it is made
rather than at the write. `prop_int` raises `TypeError` for an odd type, and `prop_bytes` for an even one.
On the way back, `int_property`, `bytes_property` and `publisher_priority_of` return the value already
narrowed, or `None` when there is none. `moq_media` adds `loc_timescale` and `loc_video_config`:

```python
from caprid_relay import OBJECT_DELIVERY_TIMEOUT, int_property, prop_int

track_properties = [prop_int(OBJECT_DELIVERY_TIMEOUT, 500)]
timeout_ms = int_property(track_properties, OBJECT_DELIVERY_TIMEOUT)  # int | None
```

The SDK encodes properties as supplied, but subscribers see the relay's output. The relay strips
most object properties: only the object Timestamp (`0x10`, or the older `0x06`) survives, rescaled
to microseconds by the declared Timescale (`0x08`). Every other object property, including Video
Config, is dropped. Tracks without a declared
Timescale, and objects without a Timestamp, get relay-clock timestamps. Declaring
`track_properties=[KeyValuePair(0x08, 1_000_000)]` keeps supplied Timestamp values unchanged.

Every `SUBSCRIBE_OK` carries the relay's track properties, not the publisher's: `0x08` = 1,000,000,
`0x0E` = 128 unless the publisher set it, and `0x22` = 2. The relay would refuse every subscriber to a
track whose `0x0E` or `0x22` is out of range, or that has more than 64 track properties, which is why
`register_track()` refuses those. A subscription with `MessageParameters(include_properties=0)` gets
no track properties, and objects with no properties at all, not even a Timestamp. Keep application
metadata that must arrive intact in payloads, and read the received track timescale when you
interpret timestamps. See [Relay property handling](../spec/behavior.md#relay-property-handling) for
the observations and media guidance.

Two properties also set delivery timeouts in milliseconds (draft-ietf-moq-transport-22 §5.2):
`0x02` (`OBJECT_DELIVERY_TIMEOUT`) and `0x06` (`SUBGROUP_DELIVERY_TIMEOUT`). Set either as a track
property, or on a group's first object to override the track's value for that group. On any later
object, the property is only sent. If the relay's subscription carries its own values, the smaller
non-zero value wins. 0 means no timeout, and values above 2147483647 are clamped.

The object timeout bounds an object's age, from the `write()` or `group.write()` call until the
transport takes the object. That happens when its stream write returns, after aioquic has transmitted
the bytes. Waiting for demand and for room under the settling-group limit counts too. Until the
group's value is fixed, just before its stream opens, the publisher's value alone times the object.
An object already older than the fixed value fails then, before any stream opens. An object that
outlives the timeout raises `DELIVERY_TIMEOUT` in its current phase and resets its group with code
`DELIVERY_TIMEOUT` (0x2). The group's later writes fail too, and the track stays open. A write that
waits for demand fails at whichever of `write_timeout` and the object timeout comes first.

The subgroup timeout starts when the publisher hands a group's FIN to the transport. If the relay has
not acknowledged the FIN by then, the publisher resets that settling group (code `DELIVERY_TIMEOUT`,
0x2). The track hears nothing of it, and the group frees its place under the settling-group limit.
The relay neither sends these values upstream nor forwards the properties, so only
the publisher's own properties take effect. Because `0x06` is now a timeout, do not send the older
LOC Timestamp ID `0x06`. Use `0x10`.

`track.close()` cancels an outstanding write and ends that track. Other tracks keep running.
`track.abort(error)` (or `track.abort()`) ends the track as failed instead: viewers receive status
0 (`internal error`) in `on_publisher_done` rather than 2 (`track ended`). The relay forwards only
that status, not `error`; locally, any in-flight write or open group fails with `error` (or a
`CLOSED` `RelayError`) and is reset.
`await publisher.close()` ends all tracks, retracts the namespace, and waits for transport shutdown.
That includes QUIC's closing period after CONNECTION_CLOSE (RFC 9000 §10.2), about three probe
timeouts, roughly 0.3 s against a relay 50 ms away. Because `close()` waits for it, a process that
exits right after `close()` leaves no UDP socket open and sees no `ResourceWarning`. TypeScript
returns sooner because the browser keeps its closing period to itself. A track name cannot be reused
on the same publisher connection, even after its writer closes.

### Publish and subscribe on one connection

`connect_relay` opens one connection that subscribes as `connect_relay_subscriber` does and publishes
any number of namespaces. A participant in a room needs one connection and one token for both
directions:

```python
from caprid_relay import RelaySubscriptionHandlers, connect_relay

async with await connect_relay(get_token=get_token) as session:
    me = session.publish(["room", "p", my_id])
    video = me.register_track("video")

    session.subscribe(["room", "p", their_id], "video", RelaySubscriptionHandlers(on_object=render))
    async with session.namespace_events(["room", "p"]) as events:
        async for event in events:
            ...  # Everyone else under the prefix. The relay never reports this connection's own namespaces.
```

`publish()` returns a `RelayPublication`. Its tracks work as on a publisher connection, and
`announced` settles the same way. Publish another namespace with another `publish()` call. The token
must grant every namespace the connection publishes and every one it subscribes to.

- `await publication.close()` ends that namespace's tracks, waits for their last groups, and withdraws
  the namespace. The connection stays open. The namespace stays taken on this connection, so
  publishing it again raises `ValueError`.
- If the relay stops soliciting a namespace, only its publication ends. `await publication.closed`
  returns `Closed` with a `NAMESPACE_ENDED` error, and the publication's writes and registrations
  raise that error. A publisher connection would end instead.
- The relay does not route the connection's own announcements back to it. Its discovery leaves them
  out, and the relay refuses a subscribe to one of the connection's own tracks with request error 16.
- `await session.close()` closes every publication, then the connection. Unlike
  `RelaySubscriber.close()`, it is a coroutine, because it waits for the publications' groups as
  `RelayPublisher.close()` does. A `RelaySession` has every `RelaySubscriber` method and property, but
  it is not a `RelaySubscriber` instance.

`connect_supervised_relay` does the same and reconnects. Each connection is one generation. By
default the supervisor serves every root you publish as the root followed by that generation's
field, so all of a client's namespaces move to a new connection together (pass `generations=False`
to `relay.publish` to keep a root's namespace across connections instead):

```python
from caprid_relay import PublishingRootsHandlers, WantHandlers, connect_supervised_relay

relay = await connect_supervised_relay(get_token=get_token, on_status=lambda status, error: show(status))
me = relay.publish(["room", "p", my_id])  # served as room/p/<my_id>/<generation>
video = me.register_track("video")  # the writer outlives the connections


def on_changed(change):
    # Your own root is not reported. The relay never routes a connection's own announcements back to it.
    for root in change.added:
        relay.want(f"video/{root.id}", root.namespace, "video", WantHandlers(on_object=render), generations=True)
    for root in change.removed:
        relay.unwant(f"video/{root.id}")


relay.publishing_roots(["room", "p"], PublishingRootsHandlers(on_changed=on_changed))
```

It has every `want()` and `publishing_roots()` feature of the supervised subscriber, and the track
writers of the supervised publisher. If the relay stops soliciting one of your roots, the supervisor
replaces the whole connection, so every root moves to the next generation together.
`relay.generation` is the live connection's field, and `on_generation` receives it as each
connection comes up. `await relay.close()` drains the publications' groups as
`RelaySession.close()` does. See the [supervised relay contract](../spec/behavior.md#supervised-relay).

### Advanced media groups

A media track needs more than one object per group. LOC and MSF map one GOP to one MOQT group whose
object 0 is the keyframe. `open_group()` waits for relay demand as `write()` does, then returns a
`RelayGroupWriter`. The group writer appends objects with increasing IDs and sends the group's FIN on
`close()`. Pass the keyframe to `open_group()` itself to send it as object 0. Its delivery timeout
then counts the wait for the stream, which a bare `open_group()` has no object to charge.

Opening the group, each `group.write()`, and `group.close()` each get their own `write_timeout`
deadline. Time between calls does not count. A timeout resets that group and raises
`WRITE_TIMEOUT`. The track stays open for a new group at the next keyframe.

The following sketch is media publishing, not the data quickstart. The optional
[moq-media format package](packages/moq-media/README.md) supplies `loc_properties` and
`loc_track_properties`. Your encoder supplies the encoded frames, timestamps, and codec
configuration. Install `caprid-moq-media` alongside `caprid-relay` when you publish media (the
development workspace includes it). It also has the MSF catalog builder, source URLs, and H.264
configuration helpers that the Video.js example uses.

```python
from moq_media import loc_properties, loc_track_properties

video = publisher.register_track("video", track_properties=loc_track_properties())

if video.has_demand:  # the relay currently has an upstream subscription for the track
    group = await video.open_group(keyframe_bytes, properties=loc_properties(timestamp_us, video_config=avcc))
    await group.write(delta_bytes, properties=loc_properties(next_timestamp_us))
    await group.close()
```

A group that fails part-way, because the relay's subscription changed or ended, is reset instead of
completed, and the track stays open. Start the next group at the next keyframe.

Serve the catalog before you gate encoding on demand. Viewers read the catalog first, and only then
subscribe to the video track, which is what gives it demand. If the catalog waits for the encoder's
first output, and the encoder waits for `has_demand`, neither ever starts, and no viewer gets video.
Either build the catalog from the encoder configuration you already know, or encode regardless of
demand until the first decoder configuration arrives, then encode only while `video.has_demand` is
true.

`demand_changes()` iterates relay demand. It yields the current state first. After that it yields
`True` when the relay subscribes or replaces its subscription, so `True` can repeat, and `False` when
the subscription ends. A catalog track uses it to re-send its document on each relay subscription:

```python
async for demanded in catalog.demand_changes():
    if demanded:
        await catalog.write(catalog_document)
```

Demand is the relay's own subscription, not a viewer count and not a liveness signal. The relay fans
one upstream subscription out to every downstream viewer, so a second viewer produces no new `True`
and gets the relay's cached copy. The relay cancels the subscription about one round
trip after the last viewer leaves. The next viewer then brings a new `True` and a re-send. A viewer
that resubscribes on the same connection within about 30 seconds can receive the relay's cached copy
before the re-sent one. `True` does not prove that anyone is watching, so write only state that is
safe to serve from cache and to receive more than once. Pausing an encoder while there is no demand
is safe, because a frame written then reaches no viewer. Resume at a keyframe, which a `FrameWriter`
asks for through `keyframe_needed`.

When the first viewer is on another relay, or is a moq-lite viewer such as `@moq/watch` on any relay,
the publisher's relay subscribes once to look up the track's info, cancels about 50 ms later, and
subscribes again. The track sees `True`, `False`, `True`. Objects written during that first
subscription reach no viewer, so do not rely on the first objects after demand begins. See
[relay demand](../spec/relay-interop.md#relay-demand) and
[a viewer on another relay](../spec/relay-interop.md#a-viewer-on-another-relay).

`caprid_relay.media` has both loops above ready-made. It is the media publishing policy the Video.js
example runs on:

- `CatalogService(track, document)` re-sends a document on every relay subscription, and retries a
  failed send while demand remains. It has no `update`: for a catalog that changes, such as when the
  resolution changes, use `DocumentService`.
- `DocumentService(track)` does the same for a document you replace with `update(document)`, such as
  a media timeline. It also sends the latest document on each update while the relay is subscribed.
  The document goes out whole, as one object of at most 16 MiB, and `update` raises `ValueError` for
  more bytes than that. Split large state across several tracks, each with its own document service, rather
  than chunking one document.
- `FrameWriter(track)` maps encoded frames onto groups. By default a keyframe opens a group and
  deltas append to it, and audio, whose every frame is a keyframe, goes out in 100 ms groups
  (`group_duration_us` to change it), so the relay handles 10 groups a second rather than 50. For
  audio, `grouping="duration"` is better still: it ends each group with its last frame instead of
  when the next one comes, and refuses a frame that has neither `timestamp_us` nor a LOC Timestamp.
  `grouping="frame"` sends one group per frame, for low-rate standalone values such as events.
  Never use it for audio or video: one group per media frame puts unnecessary load on the relay
  network. So does audio under `grouping="keyframe"`, or under the default when its frames have no
  timestamps. A writer that keeps up more than 20 single-frame groups a second warns once
  (`CAPRID_RELAY_FRAME_GROUPING_RATE`). The writer skips frames the relay has no subscription for
  instead of waiting on the deadline, and resumes at the next keyframe after any failure.

Each `await writer.write(frame)` returns what became of the frame (`sent`, `skipped`, `stale`,
`dropped`, `interrupted`, or `ended`) instead of raising. The writer serves writes from several tasks
in call order. When more than `max_backlog` frames wait behind the one being written, the writer
drops frames instead of queueing them. For video with deltas it drops the waiting frames and the
group in progress. For audio at the default grouping, and under `"duration"` and `"frame"`, it drops
the oldest waiting frame. `max_backlog` defaults to 8 for the first and has no default for the rest, so no frame is dropped
for the backlog, and memory is unbounded while delivery is blocked.
For self-paced (synthetic or file-backed) publishers—live capture is already wall-clock paced
upstream—a pacing loop that stalls and bursts more than `max_backlog` frames to catch up will drop
the backlog and open GOP; skip missed ticks instead of bursting, raise `max_backlog` for
multi-channel server publishers, and monitor event-loop lag.
`writer.keyframe_needed` and `on_keyframe_needed=` say when the next frame must be a keyframe: after a
demand change, a failure, a stale frame, or a drop. An encoder can then force one. A frame is any
object with `payload`, `key`, `properties`, and `discontinuity` attributes, so your own encoded-sample
type works once it carries its LOC properties. Pacing and time-based frame dropping stay in your
code. Pass a `stale` predicate to have the writer drop frames that went stale while a write blocked.
The contract is the "Media publishing" section of
[behavior.md](../spec/behavior.md#media-publishing). `examples/videojs_stream` puts all of this
together.

### Text and JSON

Track and group writers have `await writer.write_text(text, properties=...)` and
`await writer.write_json(value, properties=...)`. Each call writes one UTF-8 object, with the same
demand, deadline, cancellation, and encoded byte-size limits as `write()`. The group writer's versions
also accept `status`. A serialization error leaves the writer usable.

Use the exported readers in subscription callbacks:

```python
from caprid_relay import RelaySubscriptionHandlers, read_json, read_text

text_handlers = RelaySubscriptionHandlers(on_object=lambda obj: print(read_text(obj)))
json_handlers = RelaySubscriptionHandlers(on_object=lambda obj: print(read_json(obj)))
```

`read_text(obj)` keeps a leading U+FEFF and raises `UnicodeDecodeError` on malformed UTF-8.
`read_json(obj)` parses UTF-8 JSON without schema validation and raises `ValueError` on invalid input,
which includes `UnicodeDecodeError` and `JSONDecodeError`. To skip malformed objects, catch decoding
errors inside the callback. Empty text is valid, but empty JSON is not. The readers leave payload
bytes and metadata unchanged, and the SDK adds no content-type properties.

JSON writing uses compact `json.dumps` with `ensure_ascii=False` and `allow_nan=False`. Unsupported
values, cycles, non-finite numbers, and unpaired surrogates fail locally. Reading also rejects `NaN`
and `Infinity`. Other conversions follow Python's standard JSON behavior. Text writing uses strict
UTF-8 encoding. Raw byte `write()` and plain subscriptions remain available.

### Typed tracks

Define a track once, with its name and a codec for its payloads, and use the definition on both
ends. The type checker then knows what the writer takes and what the reader gets:

```python
from dataclasses import dataclass
from typing import Any

from caprid_relay import MoqtObject, TypedSubscriptionHandlers, define_track, json_codec


@dataclass
class ChatMessage:
    text: str
    sender: str


def parse_chat(value: Any) -> ChatMessage:
    return ChatMessage(text=value["text"], sender=value["sender"])


Chat = define_track("chat", json_codec(parse_chat))  # with pydantic: json_codec(ChatMessage.model_validate)

writer = publisher.register_track(Chat)
await writer.write_value(ChatMessage(text="hi", sender="ada"))


def show(message: ChatMessage, obj: MoqtObject) -> None:
    print(message.sender, message.text)


subscriber.subscribe(["room", "42"], Chat, TypedSubscriptionHandlers(on_value=show, on_decode_error=log))
```

- A typed track is a track name, not a namespace: pass the namespace as before. `register_track`,
  `subscribe`, `subscribe_switchable` and `want` accept one, on every connection kind, including the
  supervised ones. The plain-name and bytes calls are unchanged.
- `register_track(Chat)` returns a `TypedTrackWriter`: the usual writer plus
  `write_value(value, properties=...)`, and its `open_group()` groups have `write_value` too. The value
  is encoded before anything is sent, so an encoding error leaves the writer usable.
- `TypedSubscriptionHandlers`, `TypedSwitchableHandlers` and `TypedWantHandlers` add
  `on_value(value, obj)` and `on_decode_error(error, obj)` (a switchable's also get the track name
  last). `on_object` still sees every object, first. Passing `on_value` or `on_decode_error` with a
  plain track name raises `TypeError`.
- Status-only objects (end of group or track) never reach the codec. When the codec raises, the
  object is skipped and the subscription carries on; without `on_decode_error`, a warning goes to
  the `caprid_relay` logger.
- `json_codec(parse)` encodes as `write_json` does, and also writes a pydantic model as its JSON-mode
  `model_dump()` and a dataclass as its fields. It decodes as `read_json` does, then calls `parse`,
  which returns the value or raises. Without `parse`, values are the decoded JSON, typed `Any`. Any
  object with `encode(value) -> bytes` and `decode(payload) -> value` methods is a codec too.
- Where you read objects yourself, such as `subscribe_events()`, `Chat.read(obj)` decodes one
  (check `obj.status == "normal"` first).
- `LatestValueReader(on_value, codec=Telemetry.codec, late=...)` hands `on_value` and `late` the decoded
  value, and its `subscription_handlers()` and `want_handlers()` work directly with a typed track. An
  object that does not decode is still judged, so it supersedes older ones, and is counted in
  `stats.undecodable`.
- `caprid_relay.media.TypedDocumentService(writer, value)` is a document service for a typed writer:
  `update(value)` takes a value and encodes it with the writer's codec.

With ty, pass a named, annotated callback (as `show` above) to the handler dataclass; ty does not yet
infer the parameter types of a `lambda` there.

## Control and telemetry

Apps that send media often send small data beside it. A robot reports telemetry, and a remote
cockpit sends it controls. Most of this data is **latest-wins**: a newer value makes the older one
useless. Some of it is not, such as an emergency stop that must arrive even when a newer message
follows. Choose the pattern per track.

### Each side publishes its own track

A publisher connection serves one namespace. So each side of a two-way app has its own publisher,
and subscribes to the other side's namespace with a subscriber. The robot publishes `video` and
`telemetry` under `["room", "robot"]`, and subscribes to `control` under `["room", "cockpit"]`. The
cockpit does the reverse. Each side's token must grant publishing under its own namespace and
subscribing under the other's.

```python
import asyncio
import json
import time

from caprid_relay import (
    MessageParameters,
    connect_relay_publisher,
    connect_supervised_subscriber,
    read_json,
)
from caprid_relay.media import DocumentService, LatestValueReader

# On the robot.
publisher = await connect_relay_publisher(url, namespace=["room", "robot"], get_token=get_token)
telemetry = DocumentService(publisher.register_track("telemetry"))
serving = asyncio.create_task(telemetry.serve())


async def report() -> None:
    while True:
        telemetry.update(json.dumps(read_sensors()).encode())
        await asyncio.sleep(0.05)


reporting = asyncio.create_task(report())

subscriber = await connect_supervised_subscriber(url, get_token=get_token)
control = LatestValueReader(
    lambda obj: apply_control(read_json(obj)),
    late=lambda obj: time.time() - read_json(obj)["sent_at"] > 0.5,
    on_catch_up=lambda: subscriber.catch_up("control"),
)
subscriber.want(
    "control",
    ["room", "cockpit"],
    "control",
    control.want_handlers(on_error=on_error),
    parameters=MessageParameters(subscriber_priority=0),
)
```

The reader delivers a value only when it is newer than every value before it. The `late` and
`on_catch_up` arguments are optional. The next section explains them.

### Latest-wins values

Send each value as a group of its own, holding one object. `track.write()` does this, and so does a
document service. `caprid_relay.media.DocumentService(track)` is the simplest latest-wins publisher.
`update(value)` replaces the value it holds. While a write is in progress, later updates replace one
another, so only the newest is sent next. The service also sends the current value again on every
relay subscription. That matters because an update made while the relay has no subscription is only
held, not sent. After a failed write, it waits `retry_delay` seconds (1 by default) before it sends again, so
pass a smaller value for a value that changes quickly.

Make each value complete, not a change to the previous one. A viewer that joins late starts at the
relay's latest group ([late subscribers](../spec/relay-interop.md#late-subscribers-and-location-filters)),
and the viewer drops values that arrive superseded.

**Under congestion, the relay drops nothing.** When the viewer's downlink is too slow for the track,
the relay keeps sending every group, however late, and you cannot ask it to drop superseded
ones unless the relay declares the MoQ Timestamp extension's max age (`RelaySubscriber.max_age_supported`).
A supporting relay skips groups that a newer one has superseded for longer than the
`MessageParameters(max_age=...)` (milliseconds) you subscribe with. The SDK sends it only to such a
relay, so it is safe to set ([subscriber max age](../spec/relay-interop.md#subscriber-max-age-max_age)).
Delivery timeouts and descending group order do not change this: the relay ignores the subscriber's
timeouts, and the publisher's only bound the publisher's own link to the relay
([delivery timeouts](../spec/behavior.md#delivery-timeouts),
[measurements](../spec/relay-interop.md#voice-delivery-on-0175-deadlines-fetch-and-group-order)).
So the viewer does the dropping:

- `caprid_relay.media.LatestValueReader` drops any value older than the newest one it has seen, as
  in the example above. Group IDs rise within one subscription and start over when a want restarts
  or moves to a new generation, so the reader starts over there too. Pass its `want_handlers(...)`,
  with your own callbacks as keyword arguments, and keep the want's `drain` at 0. For a plain
  subscription, pass `subscription_handlers(...)` instead.
- To know when a value is too old to act on, put the time it was taken in the payload and pass a
  `late` predicate. Comparing that time with the viewer's clock assumes the two machines' clocks
  agree. The reader drops a late value. On the first late value after a value it delivered, it calls
  `on_catch_up`. There, call the supervised subscriber's `catch_up(key)`. It replaces the
  subscription at the live edge, which drops the relay's backlog, and runs `on_restarted` with reason
  `"catch-up"`. A restart does not re-arm `on_catch_up`: it runs again only after a value is
  delivered. Set the limit above the lateness the viewer's link can reach. Below it, the values after
  a catch-up are late too, and the reader delivers nothing until the link speeds up. `reader.stats` counts the values delivered, superseded and late, and the catch-ups.
  `stale_after` does not help here, because a backlog is not silence.
- Give control and telemetry a subscriber priority ahead of the video on the same connection. The
  relay orders what it sends you by your subscriber priority alone, where a lower number is more
  urgent ([measured](../spec/relay-interop.md#subscription-parameters)).
  `caprid_relay.media.media_subscribe_parameters` gives audio 16 and video 96.

A message that must arrive, such as a command, is not latest-wins. Await a `track.write()` or
`write_json()` for each one. A concurrent write raises `WRITE_PENDING`, so queue commands in your own
code. A write waits for relay demand and sends once the relay subscribes. `write_timeout` (10 s by
default) covers both the wait and the transport write, so a `WRITE_TIMEOUT` does not prove the
command was never delivered. Check its `phase`: only `"waiting-for-demand"` means no bytes went
out. Commands can also arrive out of order, so number them in the payload if order matters. Nothing confirms that a viewer acted on a command. If you need
that, have the viewer reply on its own track.

### Latency and staleness: where each is set

The publisher and the viewer set different things, under similar names:

| Setting | Side | What it does |
| --- | --- | --- |
| `PlayoutClock(target_latency_us=...)` | viewer | The viewer's lateness budget. It does not add a playout delay: the clock anchors on the first frame. Under keyframe grouping (video) it is how late a frame may be before the sequencer drops it with its group, and it sets when a resync happens. Frame-grouped audio is dropped once it is later than the clock's `late_drop_us` (40 ms by default) instead. The default target is twice the longest recent keyframe interval, or 2 s before there is one. The audio-only constant is 500 ms ([moq-media](packages/moq-media/README.md)). |
| Resync | viewer, automatic | When no frame has arrived within the budget for a whole target latency and the lateness is steady (a growing stall or a draining backlog restarts the wait), or the next keyframe is more than one target latency ahead, the `FrameSequencer` re-anchors the clock and marks the frame `resync`. A lasting increase in delay then costs about one target latency, not a stall ([media subscribing](../spec/behavior.md#media-subscribing)). |
| `late` with `on_catch_up` on `LatestValueReader` | viewer | Drops values your predicate calls late, and on the first one calls `on_catch_up`, where `catch_up(key)` replaces the subscription at the live edge. The want restarts with reason `"catch-up"` ([latest-wins values](#latest-wins-values)). |
| `stale_after` on `want` | viewer | Resubscribes a track that has been silent that many seconds. The want restarts with reason `"stale"`. Use it only for tracks that are never silent while live. |
| `media_track_properties("video", keyframe_interval_us=..., target_latency_us=...)` | publisher | Sizes only the publisher's subgroup delivery timeout for video: the target latency less the keyframe interval, never less than the interval. It does not set the viewer's latency. Video requires the keyframe interval; if you don't know it up front, as with live WebRTC ingest, pass the longest your source is expected to use, or `2_000_000` (2 s). |
| Delivery timeouts (`0x02`, `0x06`) | publisher | The publisher fails an object that waited too long to reach its transport (`0x02`), and resets a group whose end the relay has not acknowledged in time (`0x06`). They bound the publisher's own link and have no effect past the relay ([delivery timeouts](../spec/behavior.md#delivery-timeouts)). |

The TypeScript sequencer can also ask to catch up when frames keep arriving late
(`catchUpAfterUs` with `catchUp(key)`). The Python sequencer cannot yet, but `catch_up(key)` on a
supervised subscriber is there to call.

## Client diagnostics

Every client can record what it saw and publish it, for a collector or an operator to read while it
happens: `caprid_relay.diagnostics`, the counterpart of the TypeScript SDK's
`@caprid/relay/diagnostics`, on the same wire. Nothing is sent while nobody subscribes
([contract](../spec/behavior.md#client-diagnostics)).

A client publishes its diagnostics on a publication of its own, separate from its media, at
`<account>/diag/<app>/<group>/<client>`. Your server mints the client's token, so your server fixes
the path: `group` is the id you already group clients by (a room, an event), and `client` is the id
you give this client, random per session and never a person's name. One token and one connection
carry both, the token granting the media and that one diag path, such as
`{"root": "huddle", "get": ["rooms/<room>"], "put": ["rooms/<room>/p/<pid>", "diag/huddle/<room>/<pid>"]}`.
A collector's key then reads diagnostics and never media: `{"root": "<account>", "get": ["diag"]}`.

```python
from caprid_relay import connect_supervised_relay
from caprid_relay.diagnostics import DiagnosticsApp, create_diagnostics, publish_diagnostics

# Name the app and its build: they go in the recorder's start event, with the SDK's and Python's versions.
diagnostics = create_diagnostics(app=DiagnosticsApp("huddle", BUILD_SHA))
relay = await connect_supervised_relay(get_token=get_token, diagnostics=diagnostics)
media = relay.publish(["rooms", room, "p", pid])
publication = publish_diagnostics(diagnostics, relay.publish(["diag", "huddle", room, pid]))

# Your own events and counters. Ids and counters only: they leave the client.
diagnostics.event("app.joined", {"participant": pid})
diagnostics.section("app.video", lambda: {"layer": layer, "freezes": freezes})
...
await publication.close()
```

The recorder holds the last 10 minutes of events (`keep`, in seconds) and at most 5,000
(`keep_events`). `diag.events` carries them, and `diag.stats` carries a snapshot of every section once
a second (`stats_interval`). When the relay subscribes to `diag.events`, the client first sends
everything it holds, so a collector that starts following after a complaint still sees what led up to
it. Both tracks go behind media on a congested uplink (publisher priorities 224 and 240), and a
snapshot that cannot go out within two intervals is dropped, since the next one replaces it.

A client that never connects publishes nothing. What the recorder holds is yours to read
(`diagnostics.events()`, `diagnostics.snapshot()`), so send it to your own server when the first
connection fails.

A collector follows a client's diag path, each generation as it appears, and gets each event once:

```python
from caprid_relay.diagnostics import FollowDiagnosticsHandlers, follow_diagnostics

unfollow = follow_diagnostics(
    collector,  # a SupervisedSubscriber or a SupervisedRelay
    ["diag", "huddle", room, pid],
    FollowDiagnosticsHandlers(
        on_events=lambda events, instance, backlog: [log(instance, event) for event in events],
        on_stats=store,
    ),
    generations=True,
)
```

The SDK reports into the recorder when you give it one: the supervised connections (their status, the
framing and relay host they ended up on, each dial attempt with how long it took and whether it came up,
timed out or was refused, generations, each root they publish, and every want's subscribe, first object,
restart, move and error, with how long a move waited for its first object and how far behind a catch-up
was), frame writers (what became of each frame, bytes sent, slow writes, keyframe requests, and gaps in
the media timestamps the encoder hands over) and frame readers (bytes, arrival gaps, objects that
arrived out of order, the spread of arrival delays, and the sequencer's counters). While a connection
is live, a `transport` section carries what aioquic knows of it: RTTs, bytes and packets sent, bytes
received, packets and bytes lost, and its pacing rate. A supervised publisher reports under the scope
`publisher`, a supervised subscriber under `subscriber`, and a supervised relay under `relay`. Give
each writer and reader a scope of its own:

```python
from caprid_relay.media import FrameReader, FrameWriter

relay = await connect_supervised_relay(get_token=get_token, diagnostics=diagnostics)
audio = FrameWriter(track, grouping="duration", diagnostics=diagnostics.scope("audio"))
reader = FrameReader(sequencer, diagnostics=diagnostics.scope(f"{peer}/audio"))
```

The field names are the TypeScript SDK's, so a collector reads both the same way: spec/behavior.md,
"Client diagnostics", lists every field. There is no `watch_page`, since Python runs in no browser, no
`watch_audio_input`, since `moq_media` has no audio player input, and no `fallback` event, since there
is no WebSocket fallback factory.

### CMCD

`publish_cmcd` publishes a third track beside the other two, `diag.cmcd`: CMCD v2 (CTA-5004-B) records,
one per remote media track, derived from what the recorder holds, in the shape
draft-wilaw-moq-cmcd-event-timeline-00 gives them. The records are the TypeScript SDK's, byte for byte:

```python
from caprid_relay.diagnostics import publish_cmcd

root = relay.publish(["diag", "huddle", room, pid])
publication = publish_diagnostics(diagnostics, root)
cmcd = publish_cmcd(
    diagnostics,
    root,
    events=("t", "ps", "e"),  # every 10 s, on a play state change, on an error
    interval=10.0,
    keys=lambda track: {"com.example-freezes": str(freezes[track.cid])},
    enabled_keys=["cid", "br", "mtp", "sta", "bs", "bsa", "bsd", "dfa", "ec", "msd", "com.example-freezes"],
)
```

A remote media track is a frame reader that reads a want, with `cid` its namespace and track. From what
the SDK records, a record carries `sta`, `br`, `mtp`, `dfa`, video starvation (`bs`, `bsa`, `bsd`,
`bsda`, from arrival gaps), `ec`, `msd`, `sid`, `sn` and `st`. Nothing in Python records an audio
player's buffer or a page, so there is no `bl`, `tbl`, audio starvation or `bg`, and every track is `v`,
unless you record an `audio` or `page` section the way the TypeScript SDK's `watchAudioInput` and
`watchPage` do, or set the keys with `keys`. A collector reads the records with
`FollowDiagnosticsHandlers(on_cmcd=...)`. spec/behavior.md, "CMCD", has every key and rule.

## Errors and recovery

Branch on `code` and `phase`, not on message wording. SDK errors use these stable codes:

| Code | Application response |
| --- | --- |
| `CONNECTION_TIMEOUT` | Connecting exceeded its deadline. Consider a new connection with backoff. |
| `WRITE_TIMEOUT` | Inspect the phase, then choose the next object or group explicitly. |
| `DELIVERY_TIMEOUT` | The object outlived its delivery timeout (property `0x02`) before reaching the transport, and its group was reset. The data is stale. Write fresh data, at the next random-access point for a group, instead of retrying it as-is. |
| `CLOSED` | The handle is closed. Use an open connection, track, or group. |
| `WRITE_PENDING` | Await the outstanding operation, or finish or abort the open group, before starting another. |
| `NAMESPACE_NOT_SOLICITED` | The relay's namespace solicitations do not cover this publisher. Check the namespace and token configuration. A later matching solicitation can restore demand. Raised at once, by `announced` and by a write waiting for demand, when the token grants no publishing at all (a `get` claim and no `put` claim). No solicitation will ever come then: connect with a token whose `put` claim covers the namespace. |
| `NAMESPACE_ENDED` | The relay ended the namespace announcement. Open a replacement publisher if appropriate. |
| `SUBSCRIPTION_REQUEST_FAILED` | An async subscription request failed. Inspect its preserved MOQT request error and the connection state. |
| `SUBSCRIPTION_OVERFLOW` | The event buffer filled and the subscription was cancelled. Choose a larger capacity or consume faster before subscribing again. |
| `SUBSCRIPTION_CHANGED` | Upstream demand ended or changed during an operation. Choose fresh data or a new random-access point. |
| `UPDATE_QUEUE_FULL` | Eight updates already wait for the relay to accept the subscription. Wait for `subscribed` before updating again. |
| `PREFIX_OVERLAP` | `namespace_events` refused a prefix that equals, contains, or falls under one this connection already discovers. Nothing was sent. Widen one iterator's prefix and filter, or use a second connection. |
| `GOAWAY` | The relay asked the client to migrate. Open a replacement connection. A supervised connection never raises it for a connection that is up: it keeps serving and moves to a new connection make-before-break. A GOAWAY before the relay's SETUP fails that attempt, which the supervisor retries as any other failure: `on_status` reports it while reconnecting, and nothing does during a rotation, where the old connection serves on. |
| `RECONNECTING` | A supervised publisher or relay had no generation up, or the connection ended under the operation. Nothing was replayed. Write the next object, or the next keyframe, once the publisher is live. |
| `TRANSPORT_ERROR` | Inspect the original cause and the connection state before deciding whether to reconnect or publish again. |
| `TRANSPORT_UNAVAILABLE` | No transport is available in this runtime. In TypeScript, supply a transport where browser WebTransport is missing. In Node, import from `@caprid/relay/node` with `@caprid/relay-quic` installed. |
| `UNAUTHORIZED` | The relay refused the connection's credentials: no token, a bad, malformed, or expired one, or an endpoint path the token does not grant. Supply a valid token before connecting again. TypeScript reports it in browsers and over native QUIC too. |

Each error also has a `phase`:

- `connecting` covers token resolution and connection setup.
- `connection` marks a failure of the whole connection. It makes no claim about individual writes
  that were in flight.
- `subscription` marks an async subscription request failure or a local event-buffer overflow.
- Publishing records `waiting-for-demand`, `opening-stream`, `writing`, or `closing` before it enters
  each step.

A `WRITE_TIMEOUT` in `waiting-for-demand` means this attempt sent no object bytes. For a timeout, a
transport failure, or a subscription failure in a transport phase, allow for partial delivery. A
failure in `closing` can come after all object bytes were sent. Opening a group can start sending its
header before the first object write. A phase records where the failure came from, and a later call
on the failed handle can report that same error.

For `WRITE_PENDING`, and for calls refused because a handle is already closed, the phase describes
the refused operation, and that call sends nothing. A write or group refused with `CLOSED` because
its track or group is already closed reports phase `waiting-for-demand`, the phase that means nothing
was sent. `CLOSED` can also interrupt an operation already in flight. It then carries that
operation's phase, so the code alone does not rule out partial delivery.

No code or phase promises a safe replay. Account for previous attempts, data freshness, and your
application's deduplication policy. A successful write means the transport accepted it, not that a
viewer acknowledged it. The plain connections do not retry or reconnect, and the
[supervisors](#stay-connected-supervised-connections) do.

`UNAUTHORIZED` is the one code that says the relay refused the credentials. The relay closed the
session with MOQT session termination code `UNAUTHORIZED` (0x2). `MALFORMED_AUTH_TOKEN` (0x16) and
`EXPIRED_AUTH_TOKEN` (0x18) map to it too. It can come in any phase. In phase `connection` it means
the credential of a live session expired or its grant was revoked ([token expiry](#token-expiry)).
TypeScript reports it in browsers and over native QUIC too. No other connection
failure, and no uncovered namespace, proves that authentication was denied. A subscription outside
the token's grant is refused per request through `onError` or `on_error` (MOQT `UNAUTHORIZED`, 0x1),
and the connection stays open.

A clean connection shutdown still resolves `closed` without an error, and later operations fail with
`CLOSED`. After a failed connection, `closed` and later connection operations expose the same
failure. Caller cancellation reasons and token-provider exceptions keep their identity. Argument and
serialization errors keep their usual Python types. The subscription `on_error` callback keeps the
separate MOQT `RequestError` contract and its numeric protocol codes.

Python raises one `RelayError`, with the `code` above and a `phase`, as TypeScript does. The
`RelayErrorCode` and `RelayErrorPhase` aliases type them. The only subclasses are the three
subscription errors that carry extra data: `SubscriptionRequestError`, `SubscriptionOverflowError`,
and `SubscriptionConnectionClosedError`. Branch on `code`, never on the message.

A wrapped transport or session failure keeps the original exception in `__cause__`. The transport's
own exception is not a `RelayError`. A failure that surfaces through the Relay connection or
publishing API wraps it in a `RelayError` with `code == "TRANSPORT_ERROR"` and the transport's
exception as `__cause__`. Read that exception by its shape, as in TypeScript, not by its class, which
is private:

- `source` is `"stream"` when the peer reset or stopped one stream. `stream_error_code` is the peer's
  code, or `None` when unknown.
- `source` is `"session"` when the connection is over. `close_code` and `reason` are set when the
  peer closed it.

`moq_core.transport.is_stream_error` and `is_session_error` test for each shape. A credential refusal
is the relay's application CONNECTION_CLOSE with code 0x2 and reason `"unauthorized"`, and the SDK
reports it as `code == "UNAUTHORIZED"` instead. Explicit caller cancellation, including
`asyncio.CancelledError`, passes through unchanged.

```python
from caprid_relay import RelayError

try:
    await track.write_text("current state")
except RelayError as error:
    if error.code != "WRITE_TIMEOUT":
        raise
    print("Write deadline expired during", error.phase)
    # Choose what to publish next using phase and application freshness/deduplication policy.
```

## Transport

`connect_relay_subscriber` and `connect_relay_publisher` default to `caprid_relay.quic.connect_quic`,
native QUIC on aioquic. It is the same wire path `@caprid/relay-quic` uses on Node. MOQT runs
straight on the QUIC connection with no HTTP/3. The ALPN offers `moqt-22`, then `moqt-20` as a
fallback. SETUP carries the endpoint's path (with the token) and authority
([ADR 0004](../docs/adr/0004-python-dialing-end-speaks-native-quic.md)). The connection ends with an
application CONNECTION_CLOSE. TLS verification uses aioquic's default, the CA bundle from `certifi`,
not the operating system's certificate store. To supply a `QuicConfiguration` (custom CAs, QUIC
parameters), or any other implementation of the `moq_core.MoqtTransport` interface, pass
`create_transport`:

```python
from aioquic.quic.configuration import QuicConfiguration
from caprid_relay import connect_relay_subscriber
from caprid_relay.quic import connect_quic

configuration = QuicConfiguration(is_client=True, cafile="/path/to/ca.pem")
subscriber = await connect_relay_subscriber(
    url, create_transport=lambda url, protocols: connect_quic(url, protocols, configuration=configuration)
)
```

The package has no WebTransport session and no HTTP/3. Native QUIC is its only way to dial a relay.

Every connection has a read-only `framing`, typed `Framing`: `"native-quic"` with the default factory,
or whatever an application's own `create_transport` names in its `ConnectingTransport`
(`"webtransport"` when it names none). On `RelayPublisher`, `RelaySubscriber` and `RelaySession` it is
fixed for the connection's life. On the supervised connections it is the current connection's, `None`
while none is up, and it holds the new value by the time `on_status("live")` runs. The first
`on_status("live")` runs before the connect call returns its handle, so read the first value from the
handle. A rotation keeps the status `live` and calls no `on_status`; a supervised publisher or relay
calls `on_generation` once the replacement serves, with `framing` already naming its transport.

The connection lets the relay keep 1000 unidirectional streams open to it at once, the same number
`@caprid/relay-quic` grants. The relay delivers each group on a stream of its own, and the credit for a
finished stream returns over the subscriber's uplink, so the number is how far that uplink can fall
behind before delivery stalls. aioquic's own limit is 128 and it has no option to change it.

### Receive throughput

The QUIC stack is pure Python, so the CPU of the event loop's one core limits a subscriber's receive
rate, not the network. On an idle host, a connection receiving 1 MiB objects from a relay spends
about 33 ms of CPU per MB, a ceiling of roughly **30 MB/s**. A host whose CPU is contended, or an
application that does its own work on the same loop, gets much less. The adapter reads every datagram
already waiting on the socket before it transmits. Most of the remaining cost is aioquic's per-packet
receive work, which includes decrypting each packet in Python.

Media bitrates are far below this ceiling, but bulk data transfers may not be. A subscriber that
falls behind gets no signal. The relay keeps queueing toward it, and the only symptoms are growing
end-to-end latency and growing subscriber memory. The SDK has no transport-wide backpressure. The
async consumption limits bound local buffering only (see
[async subscription consumption](../spec/behavior.md#async-subscription-consumption)).

## Video.js media example

[videojs_stream](examples/videojs_stream/README.md) streams live H.264, either a generated test
pattern or a transcoded file, with optional Opus audio, in the MSF and LOC shape that the unreleased
Video.js MoQ engine expects. Until that ships, watch it with `watchBroadcast` from
`@caprid/relay-browser`, as its README shows. It needs the `examples` dependency group (PyAV, numpy),
which `uv sync` installs by default. Follow that example's setup after you finish the data quickstart.

## Voice bot example

[voice_bot](examples/voice_bot/README.md) is a parrot voice bot for a browser user. It decodes the
user's microphone with `moq_media.opus.OpusDecoder`, waits for a pause, answers with `OpusEncoder`,
and sends an interrupt when the user talks over it. Speech-to-text, a language model, and
text-to-speech plug in through one async function, and the text of each reply goes on the transcript
track. The bot publishes through a supervised publisher, so a dropped connection comes back as a new
generation and the page follows it. Its browser side is `ts/examples/voice-bot`.

## Package boundaries

- `packages/caprid-relay`, imported as `caprid_relay`, owns the Relay product API, the authentication
  convention, the aioquic transport, and the media publishing and reading policy in
  `caprid_relay.media`.
- `packages/moq-core`, imported as `moq_core`, is the generic protocol package. It builds on its own,
  declares no dependencies, and imports no transport, player, UI, or media engine. It works over the
  abstract `moq_core.transport.MoqtTransport` interface that `caprid_relay` supplies.
- `packages/moq-media`, imported as `moq_media`, holds the LOC and MSF format helpers. It depends only
  on `moq_core` and imports neither Relay nor a transport library. Only `moq_media.opus` imports PyAV.
- `subscriber.track_source` exposes the generic `MoqTrackSource` contract for other integrations. It
  makes track requests in protocol terms, with the core's `on_ok` and `on_done` handler names, and
  observes closure. It has no track listing and no way to close the shared connection.

All three packages are Apache-2.0. The core is a port of the TypeScript core, which is itself an
attributed snapshot of the Video.js protocol modules and their regression tests. See
`packages/moq-core/UPSTREAM.json`.

## Differences from the TypeScript SDK

The observable behavior is the same. The spelling follows Python conventions:

| TypeScript | Python |
| --- | --- |
| `connectRelaySubscriber({ url, getToken, signal, connectTimeoutMs })` | `connect_relay_subscriber(url, get_token=..., cancellation=CancellationToken(), connect_timeout=seconds)` |
| `connectRelay(options)` returns a `RelaySession` that extends `RelaySubscriber`; `session.close()` returns a promise | `connect_relay(url, ...)` returns a `RelaySession` that has every `RelaySubscriber` method but is not a subclass; `await session.close()` |
| `subscriber.subscribeEvents(options, { capacity, signal })` | `subscriber.subscribe_events(namespace, track, capacity=..., cancellation=...)` |
| `subscriber.namespaceEvents({ prefix, capacity, signal })` | `subscriber.namespace_events(prefix, capacity=..., cancellation=...)`. `NamespaceEvent.namespace` is `tuple[str, ...] \| None`. It is `None` only on a `loaded` event, which marks the end of the relay's initial snapshot, so check `type` before you read it. The snapshot takes no `capacity`, so a large room does not overflow the queue (without MoQ Active Count `loaded` is an estimate, and any part of the snapshot that lands after it counts). A prefix that overlaps one the connection already discovers raises `RelayError` with code `PREFIX_OVERLAP`. |
| `subscriber.subscribe({ namespace, track, parameters }, handlers)` | `subscriber.subscribe(namespace, track, RelaySubscriptionHandlers(...), parameters=...)` |
| `onSubscribed`, `onPublisherDone` | `on_subscribed`, `on_publisher_done` |
| `publisher.registerTrack({ track, trackProperties, writeTimeoutMs })` | `publisher.register_track(track, track_properties=..., write_timeout=seconds)` |
| `writer.write(bytes, { properties })` | `await writer.write(payload, properties=...)` |
| `write()` takes any `ArrayBufferView`. A string, `ArrayBuffer`, or array raises `TypeError`. | `write()` takes any object with the buffer protocol (`bytes`, `bytearray`, `memoryview`, and others). A `str` or `list[int]` raises `TypeError`. |
| `subscriber.closed` resolves `{ error? }` | `await subscriber.closed` returns `Closed(error=...)` |
| `AbortSignal` | `CancellationToken` (`cancel(reason)` closes every connection given the token) |
| `RelayError` with `code` and `phase` | `RelayError` with `code` and `phase` |
| Varints capped at 2^53-1 | Full 64-bit range (Python integers are exact) |
| `openGroup()`, `hasDemand`, `demandChanges()`, `writer.closed` | `open_group()`, `has_demand`, `demand_changes()`, `writer.closed` (see `spec/behavior.md`) |
| `subscriber.trackSource` | `subscriber.track_source` |
| `writeText()`, `writeJSON()` | `write_text()`, `write_json()` on track and group writers |
| `readText(object)`, `readJSON(object)` | `read_text(obj)`, `read_json(obj)` |
| `roomEndpoint([endpoint,] room)` throws `RangeError` | `room_endpoint([endpoint,] room)` raises `ValueError` |
| Browser `WebTransport`, or `@caprid/relay-quic` on Node | aioquic native QUIC client (`caprid_relay.quic.connect_quic`) |
| `subscriber.want(key, { namespace, track, generations, staleAfterMs, retry, until, drainMs }, handlers)` | `subscriber.want(key, namespace, track, WantHandlers(...), generations=..., stale_after=seconds, retry=..., until=..., drain=seconds)` |
| `onSubscribed(info, { namespace })`, `onRestarted({ reason, namespace })`, `onSwitched({ from, to, subscribed })` | `on_subscribed(info, namespace)`, `on_restarted(reason, namespace)`, `on_switched(WantSwitchedInfo)` with `from_namespace`, `from_track`, `to_namespace`, `to_track` |
| `connectSupervisedRelay({ ..., onGeneration })` with `onGeneration({ generation })`; `relay.close()` returns a promise | `connect_supervised_relay(url, ..., on_generation=...)` with `on_generation(generation)`, the field itself; `await relay.close()` |
| `SupervisionBackoff` in milliseconds (`initialDelayMs`, `maxDelayMs`) | `SupervisionBackoff` in seconds (`initial_delay`, `max_delay`) |
| `subscriber.publishingRoots({ prefix }, { onChanged, onError })`; `present` is a `Map` by id | `subscriber.publishing_roots(prefix, PublishingRootsHandlers(on_changed=..., on_error=...))`; `present` is a tuple of `PublishingRoot`, and `on_changed` is required |
| `createDiagnostics({ keepMs, keepEvents, app: { name, build } })`, `publishDiagnostics(diagnostics, publisher, { statsIntervalMs })` in `@caprid/relay/diagnostics` | `create_diagnostics(keep=seconds, keep_events=..., app=DiagnosticsApp(name, build))`, `publish_diagnostics(diagnostics, publisher, stats_interval=seconds)` in `caprid_relay.diagnostics`; `await publication.close()` |
| `followDiagnostics(subscriber, { namespace, generations }, { onEvents(events, { instance, backlog }) })` | `follow_diagnostics(subscriber, namespace, FollowDiagnosticsHandlers(on_events=...), generations=...)` with `on_events(events, instance, backlog)` |
| `watchPage`, `watchAudioInput` | None: no browser, and no audio player input in `moq_media` |
| `publishPresence`, `createPresenceView` in `@caprid/relay/media` | No helper. Read the `presence` track with a want ([recipe](#presence-read-the-documents-with-a-want)). |

## Scope and limits

The SDK subscribes to tracks over reliable streams, updates and cancels subscriptions, discovers
namespaces with `namespace_events` ([discovery contract](../spec/behavior.md#discovery)), and publishes
on a dedicated connection or on one that also subscribes (`connect_relay`). The supervised
connections add reconnection, resubscription, and token rotation. The generic core also exposes FETCH
and TRACK_STATUS. The SDK offers `moqt-22`, then `moqt-20` as a fallback, and speaks whichever the
relay selects.

The SDK does not refresh the token of a live session, receive datagrams, or discover tracks within a
namespace. A GOAWAY ends the connection with a `RelayError` of code `GOAWAY`. Subscriptions still
waiting for their first response end with it, never through `on_error`: `subscribed` raises
`SubscriptionConnectionClosedError` and `ended` resolves with `terminated`. Callers can open a
replacement connection. A supervised connection keeps serving instead, and moves to a new connection
make-before-break, as it does before its token expires.

## Development

Contributor setup, checks, formatting, and the opt-in live Relay smoke test for this workspace are in
the root [README](../README.md#development).

`packages/caprid-relay/tests/test_publish.py` runs the data publishing and subscribing integration
tests without a live relay:

```sh
cd python && mise exec -- uv run pytest packages/caprid-relay/tests/test_publish.py
```

`test_quic.py` runs the full smoke-test assertion list over a real QUIC loopback: native QUIC
listeners on `localhost` (aioquic, self-signed certificates) in front of the in-memory relay hub
(`tests/relay_helpers/quic_hub.py`). That exercises the default transport end to end in
`python:check`. The same file holds the native QUIC dialing end to the transport adapter rules, one
test per rule, against the conformance peer's native QUIC mode. `test_quic_session.py` drives the
session against a loopback server on the same QUIC plumbing (`tests/relay_helpers/quic_server.py`).
That server can impair its inbound link to test backpressure, the drain before close, pruning, the
keepalive, and the socket. The stream halves have in-process tests that need no socket:
`test_quic_streams.py` holds them to the same expectations as the core's in-memory `Pipe`.
`test_quic_aioquic.py` pins the aioquic internals the adapter reaches into, all named in
`caprid_relay/quic/_aioquic.py`, and the aioquic behavior its workarounds exist for. A test that
needs real packets handshakes a client and server `QuicConnection` in memory
(`tests/relay_helpers/quic_pair.py`). The package requires `aioquic>=1.7.1,<1.10`. The adapter reads
private members of aioquic, which have changed between its minor versions, so the range has an
upper bound. Check that test module and the rest of the suite against a new minor version before
widening it. The live smoke test dials native QUIC.

import-linter keeps `moq_core` from importing `caprid_relay`, `moq_media`, or any transport library,
and keeps `moq_media` from importing Relay or a transport library. The contracts are in
`pyproject.toml`. `packages/caprid-relay/tests/test_boundaries.py` pins the declared dependency lists.
`packages/moq-core/tests/test_spec_protocol.py` and `test_spec_vectors.py` check the core against the
shared `../spec`, which keeps this SDK in lockstep with the other languages.
