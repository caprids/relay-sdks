# SDK behavior contract

Every Relay SDK, in any language, implements the same protocol pin and the same observable
semantics. This document states those semantics without reference to any one language. The
language READMEs describe how each API spells them. This file says what must be true, and
`vocabulary.md` fixes the public names every SDK uses for the concepts named here.

`protocol.json` holds the machine-readable pins. Each SDK has a test that checks its constants
against that file.

## Connection

- The MOQT version is the draft pinned in `protocol.json`, currently draft-ietf-moq-transport-22
  with wire identifier `moqt-22`, and draft-ietf-moq-transport-20 (`moqt-20`) as a fallback. An SDK
  offers `moqt-22`, then `moqt-20`, and no other protocol identifier, and speaks whichever the relay
  selects. The two drafts differ on the wire only in the LOCATION_FILTER parameter, which the core
  encodes for the negotiated one. moq-relay selects `moqt-22` from 0.15.0, so every relay version
  the SDKs support speaks it, but before 0.17.3 it frames LOCATION_FILTER the draft-20 way on
  `moqt-22` too ([draft-22 LOCATION_FILTER framing](relay-interop.md#draft-22-location_filter-framing)).
- Authentication is a JWT supplied by the application. The SDK sends it as the `jwt` query
  parameter on the endpoint URL. An explicit `jwt` parameter already present on the URL takes
  precedence over a token callback, and the callback is not called. An empty `jwt` parameter
  (`?jwt=` or a bare `?jwt`), including one among several `jwt` parameters, is an argument error
  (see "Arguments") rather than a way to connect with no credential. The SDK does not treat it as
  absent. A whitespace-only value is not empty and is sent as given, as a token callback's would be.
- The endpoint is optional. A connect call given none dials the hosted Relay rooted at its token's
  root, the [token-rooted endpoint](#token-rooted-endpoint). A connection given an endpoint is
  unchanged.
- An SDK removes `.` and `..` segments from the endpoint's path before it dials, on every transport,
  as the WHATWG URL parser does for `https`. An encoded dot (`%2e`, any case) counts as a dot, `..`
  removes the one segment before it, an empty one included, and nothing above the root, and a dot
  segment at the end leaves its slash: `/a/./b/%2E%2e/c` is `/a/c` and `/a/b/..` is `/a/`. This
  changes no other percent-encoding, empty segment, trailing slash or query. moq-relay 0.17.11
  refuses a session whose path has a dot segment ([endpoint paths](relay-interop.md#endpoint-paths)). Cases: `vectors/endpoint-path.json`
  ([#452](https://github.com/muxinc/relay-sdks/issues/452)).
- SDK-generated logs and error text do not include the token, and SDK tooling does not persist it
  to disk. Tooling redacts the supplied token from browser diagnostics it forwards. The browser
  itself is outside that guarantee: Chromium can log the full authenticated WebTransport URL on
  handshake failure. Applications must sanitize captured diagnostics before storing or forwarding
  them. See [browser token exposure](../docs/guides/connecting.md#browser-token-exposure).
- Connecting has one deadline that covers token resolution and both handshakes, transport and
  MOQT setup.
- A session's control stream stays open for the session's lifetime (draft-22 §6.3). When the peer
  stops or resets the control stream a session opened, the session fails at once in both SDKs,
  whether it publishes or subscribes: it closes the transport with session termination code
  `INTERNAL_ERROR` (0x1), and the connection reports `TRANSPORT_ERROR` in phase `connection` with
  the stream's error as its cause. A subscription still waiting for its first response fails with
  the connection. A connection that publishes and subscribes has one control stream, which its
  subscribe session watches.
  A control stream that fails because the session ended is not such a stop: the connection reports
  how the session ended, with the peer's close code when it sent one. A relay's `UNAUTHORIZED`
  close at [credential expiry](#credential-lifetime) is reported that way, apart from the Chromium
  publisher exception described there
  ([#279](https://github.com/muxinc/relay-sdks/issues/279)). A local close is not a stop either,
  and is still reported as a clean close
  ([#577](https://github.com/muxinc/relay-sdks/issues/577)).
- The browser transport may end a silent connection after about 5 s while data is outstanding.
  The SDK reports it as `TRANSPORT_ERROR` in phase `connection` and cannot tell it apart from other
  losses. See [browser transport limits](../docs/guides/errors-and-recovery.md#browser-transport-limits).

### Transport fallback

- The connection's transport is the application's choice, through the transport factory. The
  default stays the browser's WebTransport (TypeScript) or native QUIC (Python, and `@caprid/relay/node`):
  the SDK never falls back to another transport by itself. The defaults are public so an
  application can wrap one: TypeScript's `webTransport()` returns the factory the connect calls use
  when `createTransport` is left out, and fails `TRANSPORT_UNAVAILABLE` where the runtime has no
  WebTransport that can negotiate protocols. Python's default is `caprid_relay.quic.connect_quic`.
- The TypeScript SDK's opt-in `@caprid/relay-websocket` package carries MOQT on QMux over a WebSocket,
  TCP to the same host and port as the endpoint (`https:` becomes `wss:`), for networks that block
  UDP and browsers without a usable WebTransport. `createWebSocketTransport()` always dials it.
- `withWebSocketFallback()` dials WebTransport first. The race is between the relay's SETUP over
  WebTransport and the WebSocket being ready, not between the two handshakes (#544, #543): a
  WebTransport session can be ready and still never carry a SETUP. If the relay's first stream (its
  SETUP) has not arrived over WebTransport within `webSocketDelayMs` of the dial starting (default
  250 ms, the Connection Attempt Delay of Happy Eyeballs, RFC 8305), it dials QMux over WebSocket
  alongside it, whether or not the WebTransport handshake has completed, and a WebTransport
  handshake that fails sooner starts the WebSocket dial at once. While the WebSocket dial is in
  progress, a WebTransport handshake that failed, sooner or later, is dialed again 1 second after the
  failure, then 2, 4 and so on after each further one, one WebTransport dial at a time, racing the
  WebSocket. A short path blip can fail the handshake at once and stall the WebSocket's TCP connect
  for seconds; the retry lets WebTransport carry the session once the path is back, instead of
  leaving the connection to the WebSocket dial until the connection deadline. Retries stop once a
  dial carries the session, the connection is closed or the WebSocket dial fails, so a network that
  refuses UDP, where the WebSocket is ready within the second, sees none. A WebTransport dial made
  again races as the first one does. A WebTransport session that is ready carries the session from
  then on, and keeps it if the relay's SETUP arrives before the WebSocket is ready: the WebSocket
  dial is then closed. A WebSocket that is ready first carries the
  session and WebTransport is closed. If WebTransport was ready by then and the WebSocket selected
  the same MOQT version, the session moves: what it wrote is written again on the WebSocket (its
  CLIENT_SETUP), and the connection's framing is `websocket`. The session does not see the move, and
  a SETUP that would have arrived later over WebTransport is not waited for. There is no separate
  SETUP deadline. When the relay ends the WebTransport session before its SETUP (a credentials
  refusal among them) and the client sees that before a WebSocket is ready, the session stays on
  WebTransport and reports it, and the WebSocket dial is closed. A WebSocket that is ready first
  has already taken the session, so the relay's answer then comes from the WebSocket: one attempt
  more within the same connection, not a retry of the connection. A relay that refuses the
  WebSocket upgrade as well, as it does for credentials it does not accept, gives no WebSocket to
  move to, and the refusal is reported from WebTransport. A connection that ends up on
  WebSocket reports why, as one value on the connection and to the `onFallback` callback:
  `unavailable` (no usable WebTransport, or the runtime refused the dial), `slow` (WebSocket was
  ready before the WebTransport handshake completed) or `failed` (the handshake failed, including
  after the WebSocket dial had started as `slow`, or the session moved because the WebSocket was
  ready before the relay's SETUP arrived over WebTransport). When WebTransport was dialed again,
  the report's error is the last dial's handshake failure, or, when that dial was ready and the
  session moved because the WebSocket was ready before its SETUP, the error saying so. A
  WebTransport dial made again that carries the session leaves the connection's report as it was,
  `failed`, with framing `webtransport`, and `onFallback` is not called. When WebTransport was ready
  by the end of the head start but its SETUP had not arrived, the report says `slow` with an error
  naming the head start, and stays so if WebTransport then keeps the session. A WebSocket dial that fails while WebTransport is still dialing or waiting
  for its SETUP is recorded on the report as `toError`, and a connection that then times out
  carries it as the `CONNECTION_TIMEOUT`'s cause. The connection fails only once both dials have
  failed, the WebTransport dial in progress when the WebSocket dial failed included, with the
  WebSocket dial's failure; no WebTransport dial starts after the WebSocket dial has failed. Where the
  runtime has no WebTransport that can negotiate protocols, it dials WebSocket at once. Each connection, a supervisor's reconnects and rotations included, decides
  afresh. Nothing is remembered between connections. A WebTransport session that is refused after
  the relay's SETUP (for example when its credentials expire) is not retried over WebSocket.
- Both transports run the same session. The differences come from the relay and from TCP
  ([QMux over WebSocket](relay-interop.md#qmux-over-websocket)). Streams share one TCP connection, so
  a lost packet holds up every stream (head-of-line blocking). Datagrams are unavailable. A
  credentials refusal arrives as a failed WebSocket handshake, reported as `TRANSPORT_ERROR` in phase
  `connecting`, not `UNAUTHORIZED`. A send stream's close resolves once its FIN reaches the socket,
  not the relay ([transport adapter](transport-adapter.md#known-deviations)).
- The application can give the SDK a cancellation primitive, such as an abort signal or a
  cancellation token, that governs the connection's entire lifetime rather than only setup.
- Every connection exposes a way to observe its closure and the error that caused it, if any.
- Every connection says which transport it runs on, as `framing`: `webtransport`, `native-quic` or
  `websocket` ([TA-1](transport-adapter.md)), typed `TransportFraming` in TypeScript and `Framing` in
  Python ([#381](https://github.com/muxinc/relay-sdks/issues/381)). It is the transport factory's
  `framing`, read once the transport is ready, the value the connection's CLIENT_SETUP is built
  for, and read again in TypeScript once the relay's SETUP has arrived: a factory may move the
  session between `webtransport` and `websocket`, which take the same SETUP, in between, and the
  connection reports the second read. A factory that leaves `framing` out is WebTransport, as SETUP
  takes it. On `RelayPublisher`, `RelaySubscriber` and `RelaySession` it is fixed for the
  connection's life from then on. A `withWebSocketFallback()` connection reports the dial that
  carries the session, never `webtransport` while both are dialing, because the connection reads
  the factory only once `ready` has resolved, and `websocket` when the session moved there because
  the WebSocket was ready before the relay's SETUP arrived over WebTransport. Python's default
  factory gives `native-quic`; Python has no WebSocket transport, so `websocket` appears there only
  from an application's own factory. The supervised connections' `framing` follows the connection
  that serves ([supervised connections](#supervised-connections)).
- A GOAWAY from the relay ends the connection with an error. The application opens a replacement.
  Subscriptions still awaiting their first response end as terminated by the closure (see
  "Subscription lifecycle"). Accepted or cancelled requests do not receive a second initial
  response. The core's own track source still fails pending requests through their error callback.
  Opt-in [supervised connections](#supervised-connections) keep serving and move to a new connection
  make-before-break ([rotation](#rotation)). The primitives never do.

### Credential lifetime

- A session lasts until its credential expires, and no longer. moq-relay ends a session at its
  grant's deadline: the JWT's `exp` with the reference auth server (`moq auth serve`), and no
  later with Caprid's. A live session cannot take a new token: the relay ignores
  AUTHORIZATION_TOKEN on later requests, and revalidation re-checks the credential the session
  connected with ([token expiry](relay-interop.md#token-expiry)). Plan to replace a connection
  before its credential expires.
- The token provider runs once per connection, while connecting. It returns a token, or a
  `RelayCredential`: the token together with `expiresAt` / `expires_at`, the time the relay stops
  honoring it. An empty token sends none, as before. A credential of the wrong shape is a
  `TypeError`. An invalid `Date` (TypeScript) or a naive `datetime` (Python) is a `RangeError` /
  `ValueError`.
- Every connection exposes `expiresAt` / `expires_at`: the credential's expiry when the provider
  gave one, otherwise the `exp` claim of the JWT it connected with (a bare token from the provider,
  or a `jwt` already on the URL), read without verifying it. A token that is not a JWT with a
  numeric `exp` leaves it unknown (`undefined` / `None`). The primitives only report it. They never
  replace a connection.
- At that time the relay closes the session with MOQT session termination code `UNAUTHORIZED`
  (0x2), reason `unauthorized`. Both SDKs report it as `UNAUTHORIZED` in phase `connection` on the
  connection's closure, and operations still pending fail with it. On moq-relay 0.17.0 the close
  arrives about 80 ms after `exp`. One exception: a TypeScript publisher in Chromium sees the relay
  abort its control stream before WebTransport reports the close code, and reports
  `TRANSPORT_ERROR` in phase `connection` instead. A Chromium subscriber reports
  `UNAUTHORIZED`.
- [Supervised connections](#supervised-connections) replace their connection make-before-break
  before the credential expires. See [rotation](#rotation).

### Keep-alive

- A connection whose client sends nothing cannot survive an address change or a NAT rebinding.
  Only the client can start a migration
  ([RFC 9000 Section 9](https://www.rfc-editor.org/rfc/rfc9000#section-9)), and surviving a
  rebinding needs the peer behind the new address to send after it
  ([RFC 9308 Section 3.2](https://www.rfc-editor.org/rfc/rfc9308#section-3.2)). The relay's own
  pings go to the old address and cannot help. The SDK schedules no application-level keep-alive
  except the PADDING stream below. Keeping a connection open is otherwise left to peer traffic and
  the transport's own keep-alive, the first of the options
  [draft-22 Section 15.6.1](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-15.6.1)
  lists for keeping an idle session open.
- Native QUIC uses the QUIC stack's keep-alive. `@caprid/relay-quic` has quinn send one once it
  has sent nothing for 1 second, and Python's native QUIC transport sends a QUIC PING once it has
  sent nothing for 1 second. A WebSocket runs over TCP, and sends no keep-alive of the SDK's.
- Both native transports offer a 3-second QUIC idle timeout (Python's only when the caller's
  `QuicConfiguration` left aioquic's 60-second default). Both ends use the lower of the two offers
  (RFC 9000 §10.1) and moq-relay offers 10 seconds, so the 3 seconds decide how soon a relay that
  dies without a CONNECTION_CLOSE or a GOAWAY is noticed: 3 to 4 seconds after the last packet heard
  on a low-latency path, since a PING sent after it restarts the timer. The timer is never shorter
  than three probe timeouts (RFC 9000 §10.1), so on a path with a long or variable round trip it
  runs longer, and a stalled Python event loop reports it late. With 30 seconds (TypeScript) and 60
  (Python) it was the relay's 10 seconds plus up to one keep-alive interval: a subscriber on a local
  moq-relay 0.17.18 killed with SIGKILL went `reconnecting` 14.0 s (TypeScript) and 15.0 s (Python)
  after the kill, and 3.99-4.02 s with 3 seconds. The relay notices the SDK's own death as soon. A
  browser cannot set its WebTransport idle timeout (Chromium's is 9 seconds against moq-relay
  0.17.x, below). The replacement subscription starts live, as after any restart; `fill()` asks for
  the gap.
- A browser's WebTransport gives the page no QUIC PING. Against moq-relay 0.17.x, Chromium's own
  keep-alive does not fire before its 9-second idle timeout. So a page that only listens sends
  nothing. After an address change its session ended at that timeout and a supervised subscriber
  reconnected about 0.4 s later, while a page with anything to send migrated in about 48 ms
  (voice benchmark finding R-45-01).
- So on a WebTransport session (the transport factory's `'webtransport'` framing, the default)
  the TypeScript SDK sends its own keep-alive. Once the session has neither sent nor received any
  MoQT data for the keep-alive interval, it opens one unidirectional PADDING stream and another
  every interval while that stays true. MoQT data is a stream the peer opens, or a chunk, FIN or
  reset in either direction; the SDK's sessions carry no datagrams. The PADDING stream holds
  only its stream type, `0x132B3E28`, and FIN. The receiver must discard it
  ([draft-22 Section 11.5.1](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-11.5.1)),
  and moq-relay 0.17.9 and 0.17.10 read it to its end and drop it, on `moqt-20` and `moqt-22`. A
  session that sends or receives media sends none.
- The interval is 1000 ms by default, for every WebTransport session: publisher, subscriber, or
  one connection that does both (`connectRelay`), supervised or not, and through `withWebSocketFallback()` when WebTransport wins.
  `keepAlive: { intervalMs }` sets it, from 0 (exclusive) to 2147483647, and `keepAlive: false`
  turns it off. Any other value is an argument error, raised before anything connects. The
  keep-alive starts once SETUP has completed, counts silence from the last data, and stops at the first sign
  the connection is ending: the transport's closure settling, the peer's incoming streams ending or
  failing, or the connection closing. It never asks an ending transport for a stream (Chromium has
  crashed when asked for one on a torn-down WebTransport). A PADDING stream that cannot be opened
  or written is skipped and never ends the connection. At most one open is pending at a time. One the transport holds
  back (no stream credit) is written only if the session has carried nothing for an interval when
  it opens, and reset otherwise; the next one is due an interval after the later of that write and
  the last traffic.
- A PADDING stream is data outstanding until the relay acknowledges it. So in Chromium a listener
  whose path hears nothing at all is closed by blackhole detection, about 5 s after the first
  unanswered PADDING stream ([browser QUIC limits](relay-interop.md#browser-quic-limits)), rather
  than at the 9 s idle timeout. A supervised connection reconnects sooner; an outage of 6-9 s that
  a silent listener used to outlast now ends its session. Inferred from the two Chromium limits,
  not measured.
- Never PADDING datagrams. Draft-22 Section 11.5.2 has the receiver discard them, but moq-relay
  0.17.x reads every datagram as an OBJECT and ends the session on one that is not.
- The keep-alive keeps the path alive, so the relay learns a new address. It does not detect a dead
  path ([issue #403](https://github.com/muxinc/relay-sdks/issues/403)). A browser can run timers
  less often in a hidden tab, and the keep-alive with them.
- TypeScript only: the Python SDK dials no WebTransport.

### Scoped release

Connections, supervisors, and event views support scoped release through `async with` in Python and
`await using` (or `using`) in TypeScript. Exiting the scope calls `close()`, whether the block
finishes normally or raises. `close()` does not receive the exception, and the exception propagates
unchanged unless `close()` itself fails (for example, when a supervisor's status callback throws on
`closed`). When `close()` fails while an exception is active, Python raises the `close()` error with
the block's exception as its context, and TypeScript throws a `SuppressedError` holding both.
Because every `close()` on these types is idempotent, releasing after `close()` or releasing twice
is a no-op. Both SDKs support scoped release on the subscriber, the publisher, the connection that
does both, the three supervisors, and the bounded event iterators (`subscribeEvents` /
`subscribe_events`, `namespaceEvents` / `namespace_events`). In TypeScript, types whose `close()`
returns a promise implement `[Symbol.asyncDispose]`, and types whose `close()` returns `void`
implement `[Symbol.dispose]`; `await using` accepts either. The TypeScript SDK installs each
disposer only where the runtime defines the symbol and adds no polyfill. Elsewhere, the objects are
unchanged and the application calls `close()` directly. Writers, publications, and players do not
support scoped release. Closing a writer on an exception would end a truncated group as if it were
complete.

## Error identities and operation phases

Branch on `code` and `phase`, not message wording. SDK lifecycle errors use these stable codes:

| Code | Application response |
| --- | --- |
| `CONNECTION_TIMEOUT` | Connecting exceeded its deadline; consider a new connection with backoff. |
| `WRITE_TIMEOUT` | Inspect the phase below, then choose the next object or group explicitly. |
| `DELIVERY_TIMEOUT` | An object outlived its [delivery timeout](#delivery-timeouts) before it reached the transport. The data is stale: do not retry it as it is; choose fresh data or the next random-access point. |
| `CLOSED` | The handle is closed; use an open connection, track, or group. |
| `WRITE_PENDING` | Await the outstanding operation or finish/abort the open group before starting another. |
| `NAMESPACE_NOT_SOLICITED` | Received namespace solicitations do not cover this publisher; check the namespace and token configuration. A later matching solicitation can restore demand. Reported at once, and final for the connection, when the token grants no publishing at all (a `get` claim and no `put` claim): connect with a token whose `put` covers the namespace ([publishing](#publishing)). |
| `NAMESPACE_ENDED` | The relay ended the namespace announcement; open a replacement publisher if appropriate. |
| `SUBSCRIPTION_REQUEST_FAILED` | An async subscription request failed; inspect its preserved MOQT request error and the connection state. |
| `SUBSCRIPTION_OVERFLOW` | The event buffer filled; the subscription was cancelled. Choose a suitable capacity or faster consumption before subscribing again. |
| `PREFIX_OVERLAP` | `namespaceEvents` / `namespace_events` was given a prefix that equals, contains or falls under one this connection is already discovering (draft-22 §9.15). Nothing was sent. Widen one iterator's prefix and filter, end the other iterator first, or use another connection. |
| `UPDATE_QUEUE_FULL` | More than eight updates were issued before the subscription was accepted; await acceptance (`onSubscribed` / `on_subscribed`) before updating again. Nothing was sent for the refused update. |
| `SUBSCRIPTION_CHANGED` | Upstream demand ended or changed during an operation; choose fresh data or a new random-access point. It can be group-level: the relay may stop one group's stream while its subscription continues, so check `hasDemand` / `has_demand` rather than assume demand ended. |
| `RECONNECTING` | A [supervised publisher](#supervised-publisher) had no live generation for the operation, or the connection under it ended (phase `connection`). Nothing is replayed: write the next object once the publisher is live again. |
| `GOAWAY` | The relay requested migration; open a replacement connection. A supervised connection never reports it for a connection that is up: it rotates instead ([rotation](#rotation)). A GOAWAY before the relay's SETUP fails that attempt, retried as any other failure: reported with the status while reconnecting, and not at all during a rotation, where the old connection serves on. |
| `TRANSPORT_ERROR` | Inspect the original cause and connection state before deciding whether to reconnect or publish again. In TypeScript, a `connecting`-phase `TRANSPORT_ERROR` usually means the browser abandoned the handshake, so a retry policy should treat it like `CONNECTION_TIMEOUT` (see [browser transport limits](../docs/guides/errors-and-recovery.md#browser-transport-limits)). |
| `TRANSPORT_UNAVAILABLE` | Supply a transport implementation in a runtime without a WebTransport that can negotiate protocols; in Node, import from `@caprid/relay/node` with `@caprid/relay-quic` installed (TypeScript). |
| `UNAUTHORIZED` | The relay refused the connection's credentials: no token, a bad, malformed or expired one, or an endpoint path the token does not grant. Supply a valid token before connecting again. In phase `connection`, the relay ended a live session because its credential expired or its grant was revoked ([credential lifetime](#credential-lifetime)); connect again with a fresh token. TypeScript reports it in browsers and over native QUIC (`@caprid/relay/node`); against relays before moq-relay 0.17.0 a browser does not see the close, so there it arrives as `TRANSPORT_ERROR`. |

`connecting` covers token resolution and connection setup. `connection` marks a connection-wide
failure. It makes no claim about individual writes that were in flight. `subscription` marks an
async subscription request failure or local event-buffer overflow. Publishing records
`waiting-for-demand`, `opening-stream`, `writing`, or `closing` before entering each step.
A `WRITE_TIMEOUT` or `DELIVERY_TIMEOUT` in `waiting-for-demand` means this attempt sent no object bytes. For timeouts or transport/subscription failures in a transport
phase, conservatively allow for partial delivery. `closing` can fail after all object bytes were
sent. Opening a group can start sending its header before the first object write. A phase records
the failure's origin, and a later call on the failed handle can report that same error.

For `WRITE_PENDING` and calls rejected because a handle is already closed, phase describes the
refused operation. That call sends nothing. A write or group refused with `CLOSED` because its
track or group is already closed reports phase `waiting-for-demand`, the phase that means nothing
was sent. `CLOSED` can also interrupt an operation already in flight. It then carries that
operation's phase, so the code alone does not rule out partial delivery.

No code or phase promises safe replay. Account for previous attempts, data freshness, and your
application's deduplication policy. Successful writes mean transport acceptance, not viewer
acknowledgment. The SDK does not automatically retry or reconnect, outside the opt-in
[supervised connections](#supervised-connections). `UNAUTHORIZED` is the one code that
says the relay refused the credentials: the relay closed the session with MOQT session termination
code `UNAUTHORIZED` (0x2; `MALFORMED_AUTH_TOKEN` 0x16 and `EXPIRED_AUTH_TOKEN` 0x18 map to it too).
Draft-22 §12.2 defines it as refusing to establish a session, but moq-relay also closes a live
session with it when the session's grant expires or is revoked, so both SDKs map it in any phase:
`connecting` before the relay's SETUP, `connection` after it. A close in the turn SETUP
arrives stays `TRANSPORT_ERROR`. From moq-relay 0.17.0 a
browser sees the relay's close (CLOSE_WEBTRANSPORT_SESSION with code 2 and reason `unauthorized`), so
TypeScript reports it in browsers as well as over native QUIC. Against older relays the browser lost
the close, and a refusal arrived as `TRANSPORT_ERROR`. Neither another connection failure nor
an uncovered namespace proves authentication was denied. A subscription outside the token's grant
is refused per request, through `onError` / `on_error` (MOQT `UNAUTHORIZED`, 0x1), and leaves the connection open.

Clean connection shutdown still resolves `closed` without an error. Subsequent operations fail
with `CLOSED`. After a failed connection, `closed` and subsequent connection operations expose the
same failure. Caller cancellation reasons and token-provider exceptions retain their identity.
Argument and serialization errors keep their idiomatic language types. Subscription `onError` /
`on_error` callbacks retain the separate MOQT `RequestError` contract and numeric protocol codes.

Both SDKs export one Relay error type, `RelayError`, with a stable `code` discriminant and a `phase`
field, plus the three subscription errors that carry payload (`SubscriptionRequestError`,
`SubscriptionOverflowError`, `SubscriptionConnectionClosedError`). There are no other subclasses.
Callers branch on `code`. Human-readable messages are not a compatibility contract. Wrapped
transport and session failures retain the original cause: TypeScript in `RelayError.cause`, Python
chained as `__cause__`. Transport-layer exceptions are not Relay errors. A Relay operation that fails
on the transport raises `TRANSPORT_ERROR` with the transport exception as its cause.

Local argument errors remain `TypeError`/`RangeError` in TypeScript and `TypeError`/`ValueError` in
Python: a value of the wrong type or shape is a `TypeError` in both languages. A value of the right
type outside its bound is a `RangeError` in TypeScript and a `ValueError` in Python. The
[Arguments](#arguments) table lists the rules. A refused concurrent operation uses `WRITE_PENDING`
and does not cancel the active operation. Caller-provided cancellation reasons bypass wrapping,
including non-Error JavaScript values and Python task cancellation. Connection failures are shared
with pending publishing operations. Their connection phase does not establish whether those writes
sent bytes.

## Arguments

The values an application hands the SDK that end up on the wire are checked in their original
container, copied once, and only then used. Both roles apply the same rules, so a namespace the
publisher accepts is one the subscriber accepts. Arguments are checked before connection or slot
state at every entry point: a bad argument is reported the same way on a closed connection or a busy
track, and it never reaches the token provider, the transport factory, a request id or a stream. The
token root is the exception: the provider supplies it, so it is checked after the provider runs, and
still before the transport factory. The
portable cases live in `vectors/arguments.json` and run in every SDK's suite. The table also lists
the local checks that stay where they are consumed (deadlines, track registration, object status,
event capacity). They follow the same class rule, and only track registration is checked after
connection state, because it depends on the connection's registry.

| Argument | Rule | `TypeError` in both languages | `RangeError` (TypeScript) / `ValueError` (Python) | Checked at |
| --- | --- | --- | --- | --- |
| Namespace | 1 to 32 non-empty string fields in an array (TypeScript) or a list or tuple (Python, typed `Namespace`, so a type checker refuses a string too); sent verbatim, never split or joined on `/`. The 32-field limit is `limits.maxNamespaceFields` in `protocol.json`. A discovery prefix follows the same rule, except that it may be empty (0 to 32 fields): `[]` / `()` is the connection's whole scope. | any other container, including a single string; no fields; a field that is not a non-empty string | more than 32 fields | `connectRelayPublisher` / `connect_relay_publisher`; `publish` on a connection that publishes and subscribes; `subscribe`, `subscribeEvents` / `subscribe_events`, `trackSource.subscribe` / `track_source.subscribe`; the prefix of `namespaceEvents` / `namespace_events` |
| Track name | A non-empty string, in both roles. | anything else | | `registerTrack` / `register_track`; the three subscriber entry points |
| Properties | A list of `{type, value}` pairs. `type` is a non-negative integer; an even type carries a non-negative integer, an odd type carries bytes, which are copied. Integers are bounded by what the language's core varint carries: 2^53-1 in TypeScript, 2^64-1 in Python. Each byte value is at most `limits.maxPropertyValueBytes` (its 16-bit wire length). A track's properties encode to at most `limits.maxTrackPropertiesBytes` (65,525 bytes, the room SUBSCRIBE_OK leaves them), hold at most `relay.limits.maxTrackProperties` (64) pairs, and keep Default Publisher Priority (`0x0E`) at most 255 and Default Publisher Group Order (`0x22`) at 1 or 2 (`trackProperties`, draft-22 §10.4 and §10.5), because otherwise the track registers but every subscribe to it fails while the publisher's writes time out. An object's properties on `write` encode to at most `relay.limits.maxObjectPropertiesBytes` (64 KiB), because the relay drops a larger object without an error to either side. The SDK measures the encoding with the core's own encoder before any slot or stream is taken. | not a list; a pair without the shape; a type or integer value that is not a non-negative integer the varint carries; bytes where an integer belongs or an integer where bytes belong | a byte value longer than its wire length; a list whose encoding exceeds its bound; track properties with more than 64 pairs, or a `0x0E` or `0x22` value draft-22 rules out | `registerTrack` / `register_track`; `write` on a track or group writer |
| Property constructor | `prop.int` / `prop_int` takes an even type, `prop.bytes` / `prop_bytes` an odd one; the value follows the Properties rule for its type, and byte values are copied. Track and object list bounds apply where the property is used, not here. | a type of the other parity; otherwise as Properties | as Properties, for one pair | `prop.int`, `prop.bytes` / `prop_int`, `prop_bytes` |
| Endpoint | A string holding an absolute `https` URL with a host and no fragment or userinfo. Dot segments in its path are removed, not refused ([connection](#connection)). A `jwt` query parameter, when present, is not empty; this holds for every `jwt` parameter when there are several. Or no endpoint at all (`undefined` in TypeScript, `None` in Python), when the token roots it (Token root). | not a string, including `null` in TypeScript; a string that does not parse as an absolute URL, including an `https` URL with no host | another scheme; a fragment or userinfo; an empty `jwt` parameter | `connectRelaySubscriber` / `connect_relay_subscriber`, `connectRelayPublisher` / `connect_relay_publisher` |
| Token root | With no endpoint, a token provider whose token is a JWT: three `.`-separated parts whose second is a JSON object in unpadded base64url, read without verifying the token. Its `root` claim is a string. The root without its leading and trailing `/`, split on `/`, follows the Room rule; an empty root roots nothing ([token-rooted endpoint](#token-rooted-endpoint)). Checked after the provider runs, before the transport factory. | no token provider; no token or an empty one; a token that is not such a JWT; a `root` claim missing or not a string; as Room, such as an empty field (`acme//rooms`) | as Room: a field with a character the Room rule refuses, `.` or `..`, or more than 32 fields | the four connect calls with no endpoint |
| Room | The endpoint follows the Endpoint rule and the room the Namespace rule. Each room field is also made only of the characters a URL path carries unchanged and the relay reads back as the same field, `A`–`Z`, `a`–`z`, `0`–`9` and `-._~!$&'()+,;=:@`, and is not `.` or `..` ([room-rooted endpoints](#room-rooted-endpoints)). Checked endpoint first, then room. | as Endpoint and Namespace | as Endpoint and Namespace; a room field with any other character, such as a space, `%`, `/`, `*`, `?`, `#`, `\` or a non-ASCII character, or a field that is `.` or `..` | `roomEndpoint` / `room_endpoint` |
| Deadline | A number in (0, 2147483647] milliseconds in TypeScript, (0, 2147483.647] seconds in Python: the largest delay a JavaScript timer holds, and the same bound in both SDKs. The connection, request and write deadlines share one check. | not a number, including a boolean | zero, negative, NaN, infinite, or above the bound | `connectTimeoutMs` / `connect_timeout` on both connect calls; `requestTimeoutMs` / `request_timeout`; `writeTimeoutMs` / `write_timeout` on `registerTrack` / `register_track` |
| Track registration | A track name not yet registered on this publisher connection, including after its writer closed. Checked after the track name, properties and deadline, and after connection state. | | a name already registered | `registerTrack` / `register_track` |
| Media track timing | A media kind, `'audio'` or `'video'`; every duration a positive integer number of microseconds (a safe integer in TypeScript, an `int` other than a boolean in Python) of at most 2147483647000, the deadline bound in whole milliseconds. Video needs a keyframe interval, and a target latency is at least the keyframe interval. A publisher priority, when given, is an integer from 0 to 255. | a kind that is not a string; video without a keyframe interval; a duration or publisher priority that is not a number (TypeScript) or not an `int`, including a boolean and any float (Python) | another kind; a target latency below the keyframe interval; a duration that is zero, negative or above the bound, and in TypeScript also fractional, NaN or infinite; a publisher priority below 0 or above 255, and in TypeScript also fractional, NaN or infinite | `mediaTrackProperties` / `media_track_properties` |
| Media subscribe parameters | A media kind, `'audio'` or `'video'`; overrides that are message parameters (an object in TypeScript, `MessageParameters` in Python); a subscriber priority in them, when given, is an integer from 0 to 255. | a kind that is not a string; overrides that are not an object (TypeScript) or not `MessageParameters` (Python); a subscriber priority that is not a number (TypeScript) or not an `int`, including a boolean and any float (Python) | another kind; a subscriber priority below 0 or above 255, and in TypeScript also fractional, NaN or infinite | `mediaSubscribeParameters` / `media_subscribe_parameters` |
| Object status | `normal`, `end-of-group` or `end-of-track`; defaults to `normal`. The status is sent only with an empty payload, where it marks the end of the group or track; an object with a payload is sent as `normal`. An object sent with another status carries no properties ([draft-22 protocol boundaries](#draft-22-protocol-boundaries)). | not a string | any other string; `end-of-group` or `end-of-track` with an empty payload and a non-empty property list | `write`, `writeText`, `writeJSON` on a group writer |
| Frame writer options | `grouping` is `'auto'` (the default), `'keyframe'`, `'duration'` or `'frame'`. `maxBacklog` / `max_backlog` and `groupDurationUs` / `group_duration_us`, when given, are positive integers: a safe integer in TypeScript, an `int` other than a boolean in Python, so Python refuses `2.0` where TypeScript takes it. `groupDurationUs` is given only with `grouping` `'auto'` or `'duration'`. `stale` and `onKeyframeNeeded` / `on_keyframe_needed`, when given, are callable. | a `grouping` that is not a string; a `maxBacklog` or `groupDurationUs` that is not a number (TypeScript) or not an `int`, including a boolean and any float (Python); a `stale` or `onKeyframeNeeded` that is not callable | another `grouping` string; a `maxBacklog` or `groupDurationUs` below 1, and in TypeScript also fractional, NaN or infinite; a `groupDurationUs` with any other grouping | `createFrameWriter` / `FrameWriter`, before the track is touched |
| Frame under duration grouping | a media time: `timestampUs` / `timestamp_us`, a finite number (a Python `int` or `float` other than a boolean), else a LOC Timestamp (`0x10`) among its properties, read in the frame's LOC Timescale (`0x08`) or microseconds and converted exactly to whole microseconds, rounded down; in TypeScript the Timestamp is a safe integer | a frame with neither, or with a `timestampUs` that is not a finite number | — | `write`, before the frame joins the backlog; the open group is left as it was |
| Replaceable track demand wait | `demandWaitMs` / `demand_wait`: a number from 0 to 2147483647 milliseconds in TypeScript, 0 to 2147483.647 seconds in Python, the Deadline bound; default 2 s. Frame writer options, when given, are an object (`writer`, TypeScript) or a mapping (`writer_options`, Python); the frame writer checks what they hold when the first track is registered. | a demand wait that is not a number, including a boolean; frame writer options that are not an object or a mapping | a demand wait that is negative, NaN, infinite, or above the bound | `createReplaceableTrack` / `ReplaceableTrack`, before the first track is registered |
| Event capacity | A positive integer (a safe integer in TypeScript); defaults to 64. | not a number, including a boolean | zero, negative, fractional, NaN, or infinite | `subscribeEvents` / `subscribe_events`, `namespaceEvents` / `namespace_events` |
| Payload | A byte sequence: any `ArrayBufferView` in TypeScript; any object supporting the buffer protocol in Python (`bytes`, `bytearray`, `memoryview`, ...). Copied once. At most `limits.maxObjectPayloadBytes`. | a string, an `ArrayBuffer`, a list of integers, anything else | longer than the object payload limit | `write`, `writeText`, `writeJSON` on a track or group writer |

Messages are not a compatibility contract. The class and the point of rejection are.

## Subscribing

- Namespaces are ordered tuples of fields sent verbatim. The SDK adds no prefix and performs no
  normalization. The relay resolves a namespace relative to the endpoint URL's path. With no path
  (`https://relay.mux.global`), fields are absolute: the token's root prefix is part of the
  namespace the application supplies. With a path the token grants, such as a room-rooted endpoint
  whose path is the token's root (`https://relay.mux.global/acme/rooms/42`), the path is the
  prefix and the application supplies only the fields below it: `['p', 'a']` there addresses what
  `['acme', 'rooms', '42', 'p', 'a']` addresses on the bare host. The room-rooted endpoint is the
  recommended form: namespaces leave the token's root out, and a connection is confined to the
  path it dialed. The bare host suits a client that spans several rooms under one grant, such as
  a lobby that discovers every room. Both forms are supported, and they meet on the relay: a subscriber on either form receives a track published on the other, and
  [discovery](#discovery) on a room-rooted connection names namespaces relative to its path, as
  its prefix is. A connection to a room-rooted endpoint cannot address anything outside that room:
  an absolute namespace there names one below the room (`['acme', 'rooms', '42', 'acme', ...]`),
  so a subscribe reaches only a publisher that announced that longer namespace, and is refused as
  unroutable when there is none. A `..` field is an ordinary field. An endpoint path the token
  does not grant fails the connection with `UNAUTHORIZED`, where on the bare host a namespace
  outside the grant fails only its own subscribe, and its publish never announces. The token remains the access
  boundary: the path confines a connection, not its token, which can dial any path it grants. Measured on `*.relay.mux.global` (moq-relay 0.17.0) on one relay and across
  regions, on 2026-10-05 and again on 2026-10-20 in both SDKs over every transport, which the
  [live smoke test](#live-smoke-test) now repeats. Namespaces and track names
  follow the [Arguments](#arguments) table in both roles: an invalid one is rejected locally,
  before connecting a publisher or sending a subscription.
- `roomEndpoint(endpoint, room)` / `room_endpoint(endpoint, room)` builds the room-rooted endpoint,
  so an application does not assemble the URL itself. Given only the room, it roots
  `DEFAULT_ENDPOINT` ([room-rooted endpoints](#room-rooted-endpoints)). A connect call given no
  endpoint dials the room-rooted endpoint of its token's root on `DEFAULT_ENDPOINT`
  ([token-rooted endpoint](#token-rooted-endpoint)), so the shortest call is the recommended form.
- A known track can be subscribed directly. The SDK does not interpret payloads and does not
  assume a track carries audio, video, or timestamps.
- Object callbacks run as the stream layer delivers objects. The callback path adds no application queue, no
  ordering across streams, no automatic payload decoding, no clock synchronization, and no media
  scheduling.
- Each new subscription is independent. Re-subscribing does not resume the preceding request.
  Relay caching and location filters can deliver the same object again across subscriptions,
  including after a publisher restart. Applications own retry backoff and any cross-subscription
  continuity policy. See [publisher restarts and resubscription](relay-interop.md#publisher-restarts-and-resubscription).
- A subscription without a location filter, whether it sends no LOCATION_FILTER or an explicit
  zero-field one, carries the draft's meaning: it passes all Objects published or received via
  upstream subscriptions
  ([draft-22 Section 3.3.1](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-3.3.1)).
  Whether that reaches back into what a relay cached before the subscription is the relay's
  choice. The Caprid relay (moq-relay 0.17.0) starts it at the beginning of its latest group, and
  starts a Next Object filter after its largest object, skipping the rest of that group
  ([late subscribers](relay-interop.md#late-subscribers-and-location-filters)). A subscriber that
  needs earlier groups asks for them with a relative-group or absolute filter. An absolute start is
  served from the requested group while the relay still caches it. The SDK sends the
  filter it is given and adds none.
- The SDK sends every subscription parameter the application sets. Which ones take effect is the
  relay's choice: moq-relay 0.17.0 ignores GROUP_ORDER, NEW_GROUP_REQUEST and the delivery
  timeouts on a SUBSCRIBE, and refuses FORWARD = 0 and range filters
  ([subscription parameters](relay-interop.md#subscription-parameters)). The SDK does not warn
  about an ignored parameter.
- One parameter is the exception: MAX_AGE (`0x915C6`), the MoQ Timestamp extension's subscriber max
  age, which `maxAge` / `max_age` carries in milliseconds (0 to 2^53-1). The extension forbids
  sending it to a peer whose SETUP did not declare its MAX_AGE option (`0x915C4`), and on draft 17
  and later a relay that does not know the parameter fails the SUBSCRIBE. So both SDKs send it on
  SUBSCRIBE and REQUEST_UPDATE only when the relay's SETUP declared the option (any value: the
  value is reserved), leave it off otherwise and on a request issued before the relay's SETUP
  arrived, and never send it on FETCH, TRACK_STATUS or SUBSCRIBE_NAMESPACE, for which it is not
  defined. The caller's parameters are not changed. `maxAgeSupported` / `max_age_supported` on the
  subscriber connection says whether the relay declared it; it is known before
  `connectRelaySubscriber` / `connect_relay_subscriber` returns and does not change. Neither SDK
  declares the option itself:
  it would invite a relay to send MAX_AGE to an SDK publisher, which does not act on it. moq-dev
  main declares it and enforces the budget per subscription; moq-relay 0.17.x does neither
  ([subscriber max age](relay-interop.md#subscriber-max-age-max_age)). Implemented in both SDKs.
- The request timeout bounds only the subscription's initial response. An accepted subscription
  has no application inactivity deadline. Keeping the connection open is left to peer traffic and
  the connection's [keep-alive](#keep-alive): a PADDING stream on a WebTransport session, the QUIC
  stack's keep-alive on native QUIC. Either also lets a receive-only connection survive a NAT
  rebinding: the relay learns the new address from it.
- `update()` sends REQUEST_UPDATE, which the draft allows only on an accepted subscription
  ([draft-22 Section 3.1](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-3.1)).
  An update issued before acceptance is queued in order and sent when SUBSCRIBE_OK arrives. At most
  eight wait, and a further one raises `UPDATE_QUEUE_FULL` without sending anything. A subscription
  that ends before acceptance discards its queue, and its ending is what the application observes.
  An update on an ended subscription raises `CLOSED`. Each update consumes its own Request ID. A
  relay that acknowledges an update with REQUEST_OK reaches `onUpdateOk` / `on_update_ok`. One that
  refuses it with REQUEST_ERROR ends the subscription.
  Implemented in both SDKs. moq-relay, however, never answers a REQUEST_UPDATE: any byte on the
  request stream after SUBSCRIBE_OK ends the subscription with PUBLISH_DONE `TRACK_ENDED`, so
  against it an update ends delivery ([relay interop deviation 4](#relay-interop-deviations)).
  REQUEST_UPDATE carries no track either, so it cannot change tracks against any relay. A
  [switchable subscription](#switching-tracks) changes the track, the filter or the priority with
  a new subscription, make-before-break.
- **Fills** (TypeScript only). `subscription.fill(range, options)`, with `range` = `{ startGroup, endGroup }`, asks the
  relay again for whole groups the subscription missed while it keeps delivering. A fill is opt-in per call and is
  for completeness (speech-to-text, recording, agents), never for live playout: fetched frames arrive seconds after
  capture (a median of about 2 s in relay-dev's voice benchmark), while the live audio player drops audio more than
  40 ms late, so the live player never uses fills. It sends one standalone FETCH of the same track per group
  ([draft-22 Section 3.2](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-3.2)), ascending,
  with at most `maxInFlight` open at once (default 8, a positive integer); a finished group starts the next. Each
  FETCH has an absolute Location filter for its one group, `priority` as its SUBSCRIBER_PRIORITY (default 255, the
  lowest, so a relay that ranks FETCH streams against live ones by priority sends live first) and `fillTimeoutMs`
  as FILL_TIMEOUT. `via` accepts only `'fetch'`; anything else throws a `TypeError`. The subscription is untouched,
  and a FETCH needs no acceptance, so a fill works before the subscription is accepted. moq-relay through 0.17.18
  serves one group per FETCH and refuses a wider range, so the SDK never asks for one
  ([relay-interop.md](relay-interop.md#fills-fetch)). A fill's objects reach `onFillObject` (the `fillObject`
  event), never `onObject`: each group's objects in order, but groups fetched at once can interleave, and they can
  repeat objects the subscription delivered. FETCH objects from moq-relay 0.17.x carry no properties, so no LOC
  timestamp, and an application places them by group ID. The returned `RelayFill` has `via`, `range`, `ended` and
  `cancel()`. `ended` settles once with a `FillEnd`, never rejecting. Every `FillEnd` has `objects` (how many it
  delivered) and `failedGroups`, an array of `FillGroupFailure` (`group`, `cause`, `error`) with cause
  `request-error` (REQUEST_ERROR, or a timeout; `error` is a `RequestError`), `reset` (the stream reset or failed)
  or `not-sent` (the FETCH could not be sent, the connection was closing). A failed group does not stop the others.
  The kinds: `complete` (every group's FETCH finished, `failedGroups` empty; a relay skips objects it no longer
  holds, so that can be fewer objects than the range held), `failed` with `cause` `groups` (every group was asked
  for and at least one failed) or `subscription-ended` (with `end`, the `SubscriptionEnd`), and `cancelled` (with
  `error`) after the fill's `cancel()`. Groups not yet asked for when a fill stops are in no list. A fill belongs to
  its subscription: when the subscription ends, every open fill stops and ends `subscription-ended`. Arguments are
  checked first (whole non-negative group numbers with the end at or after the start, a priority from 0 to 255, a
  non-negative fill timeout, a positive `maxInFlight`); a fill on an ended subscription or a closed connection
  raises `CLOSED`. A subscriber does not accept the fill streams a relay sends for a SUBSCRIBE (a FETCH_HEADER keyed
  by a SUBSCRIBE's Request ID, [Section 3.4](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-3.4));
  [issue #407](https://github.com/muxinc/relay-sdks/issues/407) tracks it.
- A subscribe for a namespace the relay has not seen announced is rejected, not parked: moq-relay
  0.15.8 and 0.17.0 answer request error 16 (0x10, `DOES_NOT_EXIST`) with reason `unroutable`, and
  moq-relay through 0.15.1 answered its literal 404. The same code 16 with reason `not found` means the
  namespace is announced but the track is not, which is not the race. The relay routes subscribes to
  a namespace only once it has processed the publisher's announce, about one round trip after the
  publisher's `announced` settles, and later on a subscriber's relay that learns the route from a
  cluster peer ([announce propagation](relay-interop.md#announce-propagation)), so a subscribe that
  races the announce is rejected the same way. The SDK reports that rejection like any other,
  through `subscribed` and `on_error`, and does not retry a subscribe. An application avoids the
  race by subscribing once its [discovery](#discovery) reports the namespace `announced`, or else
  retries the rejection within its own budget rather than treating it as fatal. A
  [supervised subscriber](#supervised-subscriber)'s want retries it: 16 `unroutable` and the older
  404 without reporting them, never treating 16 `not found` as the race.
- The SDK surfaces every subgroup reset it receives, and connection closure, explicitly. It surfaces
  a reset when the relay forwards it, which may be well after the publisher's abort: moq-relay 0.15.8
  forwarded each one only when the publisher's next group began, about 0.5 s later, or 3 s after a
  3 s publisher pause. It cannot surface a reset the relay does not forward: a relay may drop a
  subgroup that was reset upstream before it began forwarding it (seen before 0.15.8, unverified on
  it), and then the subscriber sees neither objects nor a reset for that group, only a gap in group
  IDs that cannot be told apart from a group never published
  ([subgroup resets](relay-interop.md#subgroup-resets)). There is no exactly-once or gap-free
  delivery promise.
- The publisher's done notification is a control message and may arrive before trailing objects
  still in transit. It does not end the subscription: the request stays open until the application
  cancels it or the connection ends, and the SDK does not resubscribe on its own.
  It is not a prompt publisher-death detector. The SDK reports it when the relay sends it. On
  moq-relay 0.17.0 a publisher's clean close, or its connection closing, reaches existing
  subscriptions within 0.1 s, as status 2 after `close()` and as 0 when the connection drops without
  MoQ cleanup. A crashed publisher's arrives as status 0 only after the relay's QUIC idle timeout,
  about 11 s (it was about 30-35 s on 0.15.8, whose idle timeout was 30 s). A publisher on either
  SDK's native QUIC transport offers 3 s, which the relay then uses too: killed with SIGKILL, a Node
  publisher's done reached its subscriber on a local 0.17.18 after 3.0 s, against 13.0 s with the
  30 s it offered before. Through relay.mux.global
  (0.17.9) only those two codes were seen: 2 within about 0.1 s of a clean close, and 0 for a lost
  publisher connection, 10.8-13.1 s after a crash
  ([relay-interop.md](relay-interop.md#on-0179-behind-relaymuxglobal)). To follow a publisher that
  restarts, use the [supervised subscriber](#supervised-subscriber): a plain subscription reports
  the done and never subscribes again.
- Replacing a publisher on the same namespace hands off existing subscriptions only in part, and
  how depends on the relay. From moq-relay 0.17.16 (measured on 0.17.16 and again on 0.17.18) the
  relay prefers the newest publisher: new subscriptions go to a replacement as soon as it announces,
  while the old one still serves. A subscription the old publisher serves stays on it while it
  stays. When the old one went first, the relay moved existing subscriptions to the replacement in
  0-8 ms (0.17.16); when both overlapped, they got `PUBLISH_DONE` as the old one closed and had to
  subscribe again, which then reached the replacement. moq-relay 0.15.8 and 0.17.0 never moved existing subscriptions.
  On those versions, after a clean end, new subscriptions fail with request error 16 `unroutable`
  until the replacement announces, and are served by it at once after that. After a crash, the relay
  still holds the dead publisher's announcement until its QUIC idle timeout (about 11 s on 0.17.0),
  so new subscriptions are accepted and served only the old publisher's cached last object. On
  0.17.0 that can continue after the replacement announces, until the timeout, because the relay
  does not prefer the newer announcement
  ([duplicate announce](relay-interop.md#duplicate-announce)). A replacement that numbers its groups
  from 0 again works on moq-relay, but a subscriber that compares Group IDs across the change sees
  them go back: the [supervised publisher](#supervised-publisher) that keeps its root numbers on
  instead.
  Re-subscribing to a track that finished while its namespace stays announced replays the cached
  last group and another done, one round trip later each time, because the relay keeps a finished
  track cached by design. Once nobody has read it for about 30 s, moq-relay 0.17.0 forgets it and a
  subscribe gets request error 16 `not found`. Do not re-subscribe to a track the publisher ended.
  A done that followed the subscription's own `update()` is different: the track is live, and
  re-subscribing is how to apply the change against moq-relay
  ([publisher restarts](relay-interop.md#publisher-restarts-and-resubscription)).
  Applications own freshness checks and bounded recovery. See [publisher recovery](publisher-recovery.md).
- Subscriptions cancel independently of each other. The application owns connection shutdown.
- `subscribe()` returns a `RelaySubscription`: the request handle plus two awaitables. `subscribed`
  settles when the relay answers, and `ended` settles once when the subscription can no longer
  deliver. Neither implies exactly-once or gap-free delivery, and publisher completion settles
  neither. The table below is the shared contract for both.

### Subscription lifecycle

The application's subscription (see `CONTEXT.md`) is pending until the relay answers, accepted after
SUBSCRIBE_OK, and ended once it can no longer deliver. Every ending is recorded as a
`SubscriptionEnd` with a `kind` (`rejected`, `terminated`, `cancelled`), the protocol `cause`
(`request-error`, `connection-closed`, `cancelled`), whether the subscription had been `accepted`,
and the `error`. Implemented in both SDKs.

| State | Event | `subscribed` | `ended` | Callbacks |
| --- | --- | --- | --- | --- |
| pending | SUBSCRIBE_OK | resolves with the acceptance info | stays pending | `onSubscribed` |
| pending | REQUEST_ERROR: rejection, request timeout, or the request stream failing before an answer | rejects `SubscriptionRequestError`, preserving the request error | resolves `kind: rejected`, `cause: request-error` | `onError` |
| pending | connection ends | rejects `SubscriptionConnectionClosedError`, preserving the connection error as its cause when known | resolves `kind: terminated`, `cause: connection-closed`, `accepted: false` | nothing on the subscription; the connection's `closed` carries the reason |
| pending | `cancel(reason)` | rejects with `reason`, or a `CLOSED` Relay error when none was given | resolves `kind: cancelled`, with the reason as `error` | nothing |
| accepted | objects, subgroup end or reset, state notify, update acknowledged (moq-relay never acknowledges one, see [deviation 4](#relay-interop-deviations)), GOAWAY on the request stream | settled | stays pending | the matching callback |
| accepted | PUBLISH_DONE | settled | stays pending: publisher completion is not an ending, trailing objects can still arrive | `onPublisherDone` |
| accepted | REQUEST_ERROR, which is how a relay refuses an `update()`; moq-relay sends none and ends the subscription with PUBLISH_DONE instead ([deviation 4](#relay-interop-deviations)) | settled | resolves `kind: terminated`, `cause: request-error`, `accepted: true` | `onError` |
| accepted | connection ends | settled | resolves `kind: terminated`, `cause: connection-closed`, `accepted: true` | nothing on the subscription; the connection's `closed` carries the reason |
| accepted | `cancel(reason)` | settled | resolves `kind: cancelled` | nothing; trailing objects stop |
| ended | anything, including a second `cancel()` | settled | settled, unchanged | nothing; `update()` raises `CLOSED`; the events iterator has already raised or reached EOF |

The core fails a pending request before it reports the closure that killed it: in the same turn
when the session notices the closure, or turns earlier when the transport fails its streams before
the session learns of it. A pre-acceptance request failure is therefore never recorded before the
turn ends, and one that arrives after the transport has already ended is left to the closure, so
the closure is the ending the subscription describes, with the connection error preserved. A
genuine rejection reaches `subscribed`, `ended` and `onError` one turn after the core delivers it.
A REQUEST_ERROR after acceptance is recorded at once.

Python asks the transport whether it has already ended. A browser's WebTransport reports its end
only through the `closed` promise, and Chromium settles it a task or more after it aborts the
request stream of a connection lost while that stream opens. So TypeScript holds a
pre-acceptance failure the core synthesized from a stream event (FIN before a response, a stream
reset or a failed stream open, but not the response timeout) until the transport's `closed` settles, and
records it as a rejection only if the connection is still up 250 ms later. A REQUEST_ERROR message
and the response timeout keep the one-turn hold.

A readiness awaitable nobody awaits cannot surface as an unhandled rejection: the SDK pre-handles
it. Awaiting it later still observes the same result.


### Room-rooted endpoints

`roomEndpoint(endpoint, room)` / `room_endpoint(endpoint, room)` returns the room-rooted endpoint
for a room, the namespace prefix its path names. Given only the room,
`roomEndpoint(room)` / `room_endpoint(room)` roots `DEFAULT_ENDPOINT`, the
`relay.defaultEndpoint` pinned in `protocol.json`. It is a pure function: it reads no
token, opens no connection and changes nothing about `connect*`. The cases live in
`vectors/room-endpoint.json` and run in every SDK's suite.

- **Validation.** The endpoint follows the Endpoint rule and the room the Namespace rule of the
  [Arguments](#arguments) table, with the same error classes, endpoint first. A room field must
  also be one or more of `A`–`Z`, `a`–`z`, `0`–`9` and `-._~!$&'()+,;=:@`, and not `.` or `..`.
  Anything else is a `RangeError` (TypeScript) or `ValueError` (Python) that names the field.
- **No encoding.** The helper percent-encodes nothing. moq-relay takes each segment of the path
  as a namespace field without percent-decoding it, so `a%20b`, `a%25b`, `a%2Fb` and `%C3%A9`
  root a connection at fields that still hold the `%` sequence, not at `a b`, `a%b`, `a/b` or `é`
  ([endpoint paths](relay-interop.md#endpoint-paths)). An encoded `/` is therefore neither a
  separator nor a refusal: it is part of a literal field. A browser's URL parser always encodes a
  space or a non-ASCII character and folds `.` and `..` segments into the path, and moq-relay
  refuses a path containing `*` with `UNAUTHORIZED`. No URL can root a connection at a field like
  these, so the helper refuses them. A namespace with such a field is still valid, and the
  application reaches it from the bare host with absolute fields.
- **Path.** The result keeps the endpoint's scheme, host and port, as the language's URL parser
  writes them. It takes the endpoint's path without its trailing slashes and appends `/` and each
  room field, so `https://relay.example` and `https://relay.example/` give the same URL. An
  existing path stays in front of the room: with `https://relay.example/acme` and
  `['rooms', '42']` the result is `https://relay.example/acme/rooms/42`.
- **Query.** The endpoint's query is kept unchanged after the new path, including a present but
  empty `?`. A `jwt` parameter stays in the query, never in the path, and the connect calls read it
  there as usual. The endpoint has no fragment to keep, because the Endpoint rule refuses one.

### Token-rooted endpoint

A connect call given no endpoint (`url` left out in TypeScript, `None` in Python) dials the hosted
Relay rooted at its token's root.
This holds for `connectRelaySubscriber`, `connectRelayPublisher`, `connectSupervisedSubscriber` and
`connectSupervisedPublisher`, and their Python spellings. The cases live in
`vectors/token-rooted-endpoint.json` and run in every SDK's suite.

- **Endpoint.** The connection runs the token provider as usual, then reads the token's `root`
  claim without verifying the token. The relay verifies it, so a root the token was not signed
  with fails at connect with `UNAUTHORIZED`, as a wrong path does. The root is a `/`-separated path:
  without its leading and trailing `/`, its fields are the room, and the connection dials what
  `roomEndpoint(DEFAULT_ENDPOINT, fields)` / `room_endpoint(DEFAULT_ENDPOINT, fields)` returns, with
  the token in `jwt`. Namespaces are then relative to the root, as on any room-rooted endpoint. An
  empty root, a grant of the whole relay, dials the bare `DEFAULT_ENDPOINT`: namespaces relative to
  an empty root are absolute.
- **Credential.** A `RelayCredential` roots the endpoint at its `token`'s root. The token's expiry
  is read as on any connection ([credential lifetime](#credential-lifetime)).
- **Failures.** A missing token provider, no token, a token that is not a JWT with a JSON object
  payload, a `root` claim that is missing or not a string, and a root the Room rule refuses all
  fail locally, before the transport factory runs, by the Token root row of the
  [Arguments](#arguments) table. The message says to pass the endpoint instead.
- **Supervisors.** A supervised connection given no endpoint keeps the endpoint its first
  connection dialed once that connection is up, and every reconnect and [rotation](#rotation) dials
  it with a fresh token. A later token whose grant does not cover that path fails `UNAUTHORIZED`
  instead of moving the connection to another room. Until the first connection is up, nothing has
  joined a room, so each attempt roots the endpoint at its own token.
- **Scope.** `root` is moq-token's claim, which the hosted Relay's tokens carry. Any other relay, or
  a room other than the token's root, takes an explicit endpoint, which the connection uses as given.

## Async subscription consumption

The Relay product API provides `subscriber.subscribeEvents(options, { capacity, signal })` in TS and
`subscriber.subscribe_events(namespace, track, capacity=..., cancellation=...)` in Python. These create
and own a new subscription immediately. They yield typed data and lifecycle events, using the same
payload objects as callbacks. The generic `MoqTrackSource` and existing `subscribe` callbacks remain
available and retain their synchronous delivery model. The handle's `subscribed` and `ended`
awaitables (see the subscription lifecycle table above) are the readiness and termination signals.
The iterator's raise or EOF is its own. It follows the product vocabulary in `vocabulary.md`. Its explicit
`publisherDone` / `publisher_done` event distinguishes publisher completion from final delivery.

- `capacity` defaults to **64 events** and must be a positive integer (a safe integer in TS).
  Every queued object **and lifecycle event** consumes one slot. This is an event-count limit,
  not a byte budget: an object may contain up to 16 MiB of payload and 1 MiB of encoded properties,
  plus decoded metadata overhead. Choose a smaller capacity for large objects. Protocol decoding
  limits also bound individual control events. The queue owns at most `capacity` event references.
  Objects retained by application code and transport buffers are outside this limit. An event
  handed directly to a waiting reader is delivered and no longer counts against queue capacity,
  even before that reader resumes. Later teardown cannot retract that handoff.
- Overflow fails immediately with `SubscriptionOverflowError`, discards the whole queue, cancels
  only the owned request and its active subgroup readers, and detaches observers. It does not
  silently drop objects and continue. Buffered data is also discarded on any other termination.
  These limits provide local buffering, **not transport-wide backpressure**.
- Events preserve callback arrival order. They do not sort groups or invent an order across streams.
  No exactly-once, gap-free, or fully drained delivery guarantee is implied.

| Event / condition | Iterator result |
| --- | --- |
| Subscription accepted | `subscribed`, with `SubscribeOk` |
| Object (including protocol object status) | `object`, with `MoqtObject` |
| Publisher control completion | `publisherDone` / `publisher_done`, with `PublishDone`, including status, stream count and reason; **iteration stays open for trailing objects** |
| Subgroup FIN | `subgroupEnd` / `subgroup_end`; only that subgroup ended |
| Subgroup reset | `subgroupReset` / `subgroup_reset`; a gap may have occurred; iteration continues |
| Publisher state change | `stateNotify` / `state_notify`, with changed parameters |
| Update acknowledged | `updateOk` / `update_ok` |
| Request GOAWAY | `goaway`, with relocation details; informational, no automatic retry |
| Request rejection, initial-response timeout, or initial request failure | Raises `SubscriptionRequestError`, preserving `requestError` / `request_error` |
| Connection ends at any point, including a clean local close | Raises `SubscriptionConnectionClosedError`, preserving the connection error as `cause` / `__cause__` if available; never a claim of drained EOF |
| Iterator `close()` / TS `return()` / Python `aclose()` | Discards buffered events, cancels the owned subscription, pending reads settle as clean EOF |
| Per-iterator abort signal / cancellation token | Discards buffered events and raises the supplied reason (or the platform's default cancellation reason) |

Before acceptance, a connection failure reaches the core's request-error callback before the
connection observer. The subscription holds that failure until the turn ends (see "Subscription
lifecycle"), so the iterator raises `SubscriptionConnectionClosedError` with the connection
exception preserved, the same as after acceptance, rather than a `SubscriptionRequestError`
carrying the core's reason string.

The iterator errors are `RelayError` subclasses with stable codes: `SubscriptionRequestError`
uses `SUBSCRIPTION_REQUEST_FAILED`, and `SubscriptionOverflowError` uses `SUBSCRIPTION_OVERFLOW`,
both in the `subscription` phase. `SubscriptionConnectionClosedError` uses `CLOSED` in the
`connection` phase and retains the underlying connection failure as its cause when present.
The callback API still receives unwrapped MOQT `RequestError` values.

A failure remains observable on subsequent reads. The first termination wins. Do not close the
shared connection merely to stop this consumer. Publisher completion never auto-cancels or
resubscribes. Choose a timeout or explicit application policy if no more data is expected.

Only one pending iterator read is supported. A concurrent read fails without disrupting the first.
It is a state error, not an argument error: a plain `Error` in TypeScript and a `RuntimeError` in
Python, and not a `RelayError`.
There is no background consumer task. TS `for await` calls `return()` on `break` or a
consumer-body exception. Use a `finally { events.close(); }` if cancelling while the body awaits
other work. A per-iterator `signal` can also interrupt a pending read. Python **requires `async
with events:`** (or `try/finally: events.close()`) around `async for` for deterministic cleanup on
early `break`, consumer exception, or task cancellation in the loop body: Python's loop alone does
not call `aclose()`. Cancelling a Python task blocked in `anext()` also closes the iterator.
Consequently, `asyncio.timeout()` or `asyncio.wait_for(anext(events), ...)` expiring cancels the
subscription. The caller receives `TimeoutError` and subsequent reads return EOF. Use those
deadlines to **end** consumption, not to skip an idle interval and resume the same subscription.
In TS, `Promise.race` does not cancel the losing read: use the iterator's abort signal to end
consumption, or retain and await that same pending read before requesting another. Consumer
exceptions propagate to the caller. The SDK never retries or swallows them. Stop using abandoned
iterators explicitly. Garbage collection is not the ownership policy. Connection observation and
cancellation listeners are removed on teardown, and pending reads settle.

### Synchronous callback policy

Subscription callbacks must be synchronous in both APIs, including the generic core. A declared
async callback is rejected with `TypeError` during `subscribe`, before allocating a request ID.
For a synchronous function that returns an awaitable dynamically, Python emits `RuntimeWarning`,
closes a returned coroutine, or cancels a returned Future/Task and observes its eventual
exception. Other custom awaitables are diagnosed and discarded without running them. TS reports a
`TypeError` to `console.error` once per handler per subscription and observes every returned
promise's rejection. JS promises cannot be cancelled, so already-started work may continue.
Delivery never awaits these results, and such callbacks are unsupported. Ordinary synchronous
return values remain ignored.

A callback that throws or raises synchronously ends nothing. It is the application's code, so the
SDKs never read its exception as a reset of a subgroup or fetch stream, never as the peer's protocol
violation (even when it is a `MoqtProtocolError`), and never as a reason to cancel the request. Both
SDKs contain the exception, report it, and keep delivering to that handler and to the others. The
rule holds for every callback an application gives either SDK: those of `subscribe`,
`subscribeSwitchable` / `subscribe_switchable` and a supervised `want`; those given to the borrowed
track source, `subscriber.trackSource` (`subscriber.track_source` in Python); and those given to the
generic core directly, for subscribe, fetch, track status, namespace subscriptions, the session
callbacks and the publish session callbacks. A callback that raises while the session tears down is
contained the same way, and teardown goes on to its end.

The generic core contains each call it makes into a handler. The product subscription also contains
each of its consumers, so that with several consumers on one subscription, one that raises keeps
the event from none of the others. An exception is reported once, by the layer that caught it.
TypeScript reports to `console.error`, with the thrown value as the error's cause. Python logs the
exception and its traceback at error level, on the `caprid_relay` logger when the product
subscription caught it and on the `moq_core` logger when the core did. Python contains `Exception`
only, so a cancellation still propagates. To end a subscription from inside a handler, call its
`cancel()`; raising does not end it
([issue #575](https://github.com/muxinc/relay-sdks/issues/575)).

Use the iterator for awaited work. If starting independent work deliberately, use a synchronous
callback that returns nothing and arrange its task lifetime and error handling explicitly.

Handlers are validated and snapshotted when `subscribe` is called. Set them all before subscribing.
Later assignments to the original handler object do not change an existing subscription. Request
rejection and local/session teardown now cancel the request stream and active subgroup readers.
Teardown suppresses subsequent end/reset callbacks and protocol errors from those cancelled readers.
It does not report cancellation as a network gap. An actual reset while the subscription is active
still invokes the gap callback. Publisher completion leaves readers active for trailing objects.

## Switching tracks

Changing what a viewer receives (a simulcast or ABR layer, a location filter, a priority) takes a
new SUBSCRIBE: draft-22 REQUEST_UPDATE names no track, and moq-relay ends a subscription on any
update. The draft recommends subscribing to the alternate track before cancelling the old one
([draft-22 Section 3.7.2](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-3.7.2)).
`subscriber.subscribeSwitchable(options, handlers)` / `subscriber.subscribe_switchable(namespace,
track, handlers, parameters=...)` does that for the application. Implemented in both SDKs, on the
primitive subscriber. A supervised want moves the same way when it follows a newer generation or
is wanted again with another track or parameters ([moves](#supervised-subscriber)).

- One subscription at a time is **active**, and only its events reach the handlers. Each handler
  gets the active track's name as its last argument. Every subscription underneath is an ordinary
  subscription with the lifecycle above. The handle has no `update()`.
- `switchTo(track, { parameters, until, drainMs, signal })` / `switch_to(track, parameters=...,
  until=..., drain=..., cancellation=...)` subscribes to `track` in the same namespace. The track
  may be the active one, which is how to change parameters. `parameters` are not inherited: omitted
  means none. The new subscription is **pending**, and the active one keeps delivering. The
  arguments, the connection and the switchable's own state are checked at once. A failed check
  leaves any pending switch alone.
- **Cutover.** Each object of the pending subscription is offered to `until`. `'first-object'`
  (the default) accepts the first object. A synchronous predicate accepts each object it returns
  true for. Objects it refuses, and the pending subscription's other events, are discarded, with
  one exception. Its objects, subgroup ends and resets are held (the latest 256), and those that come
  after the accepted object in its own subscription follow it. Those are its later groups, and
  its group's later objects, subgroup ends and resets. Across relays a later group can arrive before the object that cuts
  over, and the predicate refuses it as too far ahead.
  On the first accepted object:
  1. The old subscription is cancelled.
  2. `onSwitched` / `on_switched` runs with the old track, the new track and the new
     subscription's SUBSCRIBE_OK.
  3. The accepted object is delivered, then the held events that come after it, in arrival order.

  `switchTo` resolves with the same record.
- **Avoiding a gap needs a timeline.** The SDK knows no media time, and group IDs are not one.
  Each track numbers its own groups, and the SDK's publisher counts them from the track's first
  sent group, so layers that gained demand at different times disagree. An application that must
  not skip media supplies a predicate. It compares the object's own timeline (a timestamp property,
  a frame number) with what the active subscription delivered, and accepts an object within a few
  frames of it. The same check refuses a stale first object. The relay starts a subscription at its
  cached latest group, and that group is old if the publisher skipped the track while nobody watched
  it. A subscriber on another relay can also lose the first object altogether.
- **Drain.** Groups arrive out of order across streams, especially through another relay, so an
  older group of the old track can still be in flight at the cutover. `drainMs` / `drain` (default
  0) keeps the old subscription open for that long. It takes 0 up to the bound every SDK deadline
  has (2147483647 ms, 2147483.647 s), the longest a JavaScript timer holds. Beyond it, or negative,
  is a `RangeError` / `ValueError`, and a non-number a `TypeError`. While it drains, its objects, subgroup ends
  and resets still reach the handlers, with the old track's name, if they belong to a group no
  later than the largest it had delivered. Its later groups and other events are discarded. When
  the time is up, it is cancelled. An old subscription that had delivered nothing is cancelled at
  once.
- **A failed switch leaves the active subscription delivering.** A switch fails, reaching no
  handler, when:
  - The pending subscription ends before its cutover. The switch fails as `subscribed` would.
  - A newer `switchTo` supersedes it. The switch fails with `CLOSED`.
  - The signal or token cancels it. The switch fails with the signal's or token's reason.
  - The predicate throws. The switch fails with that error.
- **Endings.**
  - `subscribed` settles with the SUBSCRIBE_OK of the first subscription to become active. If the
    switchable ends before that, it fails as the first subscription's `subscribed` does.
  - `ended` settles with that subscription's `SubscriptionEnd` when the active subscription ends
    other than by a cutover, or on `cancel()`. A REQUEST_ERROR ending also reaches `onError` with
    the track.
  - Any pending switch then fails, with `CLOSED` or with the connection error if the connection
    ended. Any drain stops.
  - Publisher completion is not an ending, as for any subscription.
  - `switchTo` on an ended switchable raises `CLOSED`.
- **Measured** on moq-relay 0.17.0 at `*.relay.mux.global` (2026-10-06). The test switched between
  two layers written frame for frame every 50 ms, with a frame-window predicate and a 1 s drain. The
  cutover came about 140 ms after `switchTo` with publisher and subscriber on one relay (sjc), and
  about 1 to 1.6 s with the subscriber on another (fra). The live smoke test asserts that no frame
  is missing across the cutover, in both runtimes of each SDK. Without the predicate and drain, a
  `'first-object'` switch skipped a frame in most cross-relay runs.

## Discovery

A subscriber can learn which namespaces under a prefix are announced, without an application
channel of its own. `subscriber.namespaceEvents({ prefix, capacity, signal })` in TS and
`subscriber.namespace_events(prefix, capacity=..., cancellation=...)` in Python send one
SUBSCRIBE_NAMESPACE for the prefix. They return a bounded iterator with the same ownership,
capacity, overflow and cancellation rules as [async subscription consumption](#async-subscription-consumption).
The iterator owns the request, never the connection.

- Each event is `announced` or `unannounced`, with the full namespace: the prefix's fields followed
  by the rest, sent verbatim. The relay names each namespace relative to the prefix, and the SDK
  joins the two. A namespace equal to the prefix is reported as the prefix itself: moq-relay names
  it with the empty suffix ([measured](relay-interop.md#namespace-discovery)).
- The events are edge-triggered per namespace. Draft-22 lets a relay name a namespace again, and
  moq-relay does when its route changes. Those repeats are dropped, so an application that tracks
  the `announced` set holds the relay's current view. A NAMESPACE_DONE for a namespace the relay
  never named closes the connection with `PROTOCOL_VIOLATION`, as draft-22 §9.15 requires.
- The prefix follows the namespace argument rules, checked before connection state, except that it
  may be empty (0 to 32 non-empty fields). The empty prefix is draft-22's "every namespace", which
  moq-relay scopes to the connection: the namespaces under the connection's path that its token
  grants. On a [room-rooted endpoint](#room-rooted-endpoints) that is the whole room, each namespace
  reported relative to it, and nothing from other rooms
  ([measured](relay-interop.md#namespace-discovery)). It overlaps every other prefix. The prefix
  matches whole fields: `['room', 'a']` does not cover `['room', 'ab']`.
- One connection discovers each prefix tree once. Draft-22 §9.15 has a relay answer a
  SUBSCRIBE_NAMESPACE whose prefix overlaps one already open on the session (equal, shorter or
  longer, field by field) with PREFIX_OVERLAP. moq-relay 0.17.0 does not enforce this, so the SDK
  refuses such a prefix itself, with `PREFIX_OVERLAP` in phase `subscription`, before anything is
  sent, and behaves the same against every relay. The prefix is free again once its iterator has
  ended. To watch both `['room']` and `['room', 'a']`, discover `['room']` and filter. A
  supervised subscriber does this itself ([shared discovery](#shared-discovery)).
- The subscriber connection's SETUP carries the SOLICIT option (`0x40B5A` = 1,
  draft-lcurley-moq-solicit-00), so the relay advertises namespaces only on these requests. Without
  it, moq-relay 0.17.0 pushes an unsolicited PUBLISH_NAMESPACE for everything in scope right after
  SETUP, and a SUBSCRIBE_NAMESPACE stream then carries nothing. The publisher connection does not
  send SOLICIT: it never asks for namespaces.
- **The snapshot boundary.** The iterator yields one `loaded` event, after the `announced` events
  for the namespaces already announced when the relay accepted the request, and before any later
  change. It is `{ type: 'loaded' }` in TS, and in Python a `NamespaceEvent` whose `type` is
  `"loaded"` and whose `namespace` is `None`. An application that tracks the `announced` set holds
  the relay's view at that point, and an empty set then means nothing is announced, not that nothing
  has arrived yet.
  - With MoQ Active Count negotiated (draft-lcurley-moq-active-count), the boundary is exact. The
    subscriber connection's SETUP declares the option (`0x40B64` = 1). When the relay's SETUP declares
    it too, the REQUEST_OK answering SUBSCRIBE_NAMESPACE carries the count of NAMESPACE messages that
    make up the snapshot (parameter `0x40B66`), and `loaded` follows the last of them, at once on a
    count of 0. Every NAMESPACE counts, repeats included. The core closes the session with
    `PROTOCOL_VIOLATION` when the count is missing while negotiated or present while not, when any
    other REQUEST_OK carries it, and when a NAMESPACE_DONE, a GOAWAY or the stream's end comes inside
    the counted set. No deployed moq-relay declares the option. moq-dev main does.
  - Otherwise the relay sends no marker, and `loaded` is the SDK's estimate: REQUEST_OK, then
    `SNAPSHOT_QUIET_MS` (50 ms) without an entry, each entry restarting the window, and never later
    than `SNAPSHOT_LIMIT_MS` (1 s) after REQUEST_OK, so a root whose announces never pause still
    loads. moq-relay 0.17.x writes REQUEST_OK and then the whole snapshot back to back: on 2026-11-03
    every entry arrived within 0.13 ms of REQUEST_OK for 12 namespaces on ord (20 of 20 trials), and
    within 0.94 ms for 60 namespaces with the subscriber on fra (10 of 10)
    ([measurement and probe](https://github.com/muxinc/relay-sdks/issues/422#issuecomment-6599550554)). A snapshot that loss
    splits by more than the window reports its late part as later `announced` events.
- **What takes capacity.** Only the changes after `loaded` do. The snapshot's events, `loaded`
  itself, and the `unannounced` events a clean end yields take none: the relay can deliver either
  burst in one stream read, which the core dispatches in one turn, so no reader keeps up, and the
  relay bounds both by what is announced. The queue then holds the snapshot plus at most `capacity`
  later changes, and a reader that falls more than `capacity` changes behind still overflows.
  Without MoQ Active Count, an announce or withdrawal that lands before the estimated `loaded`
  counts as snapshot.
- Discovery timing, measured on moq-relay 0.17.0 at `*.relay.mux.global` (2026-10-06):

  | What | Same relay (sjc) | Subscriber on another relay (fra) |
  | --- | --- | --- |
  | Already-announced namespaces arrive after the request | ~50 ms | ~110 ms |
  | A new announce arrives after the publisher's `announced` settles | ~50 ms | ~140 ms |
  | `unannounced` after the publisher's clean `close()` | ~50 to 300 ms | ~150 to 400 ms |
  | `unannounced` after the publisher process is killed | ~12 s (QUIC idle timeout; about 3 s since the native QUIC transports offer 3 s) | ~12 s |

  An announce learned from a cluster peer looks the same as a local one. Nothing in the event says
  which relay holds the publisher.
- A prefix the token does not cover is accepted and stays silent. The relay does not reject it.
  An event is about the relay's routing table, not a publisher's health: `announced` does not mean
  any track has content, and a namespace two publishers announce
  ([duplicate announce](relay-interop.md#duplicate-announce)) is reported once.
- Discovery is how a subscriber avoids the [announce race](#subscribing). A subscribe sent on the
  same connection once `announced` arrives was never rejected `unroutable` on moq-relay 0.17.0
  (0 of 160 trials on 2026-10-06, both SDKs, same relay and another relay), while one sent as soon
  as the publisher's `announced` settled was rejected 6 to 14 of 40 times on the same relay and
  40 of 40 on another ([announce propagation](relay-interop.md#announce-propagation)). This is an
  observation of that relay, not a protocol guarantee. A subscriber that waits for `announced` needs
  no timed retry for the race. A later `unroutable` means the namespace has gone since. `unannounced`
  follows, and the next `announced` is the cue to subscribe again. `not found` still means the track
  is not there.
- Endings: a REQUEST_ERROR, the request timeout, or the request's stream failing raises
  `SubscriptionRequestError`. A stream that fails without a REQUEST_ERROR first waits up to the
  same closure grace as a subscription. The connection ending raises
  `SubscriptionConnectionClosedError`, a full queue `SubscriptionOverflowError`, and the signal or
  cancellation its reason. A relay that finishes the request cleanly ends the iterator without an
  error, after `unannounced` for every namespace still announced (draft-22 §9.15 treats the end
  of the response stream as a withdrawal of each), and after any events still queued, which a
  clean end does not discard. After an error ending, treat every namespace as withdrawn. A GOAWAY
  on the request stream is not surfaced. The connection's GOAWAY ends the connection.

## Supervised connections

The primitives above never reconnect or retry. Applications can opt into a supervision layer
built only on them: `connectSupervisedPublisher` / `connect_supervised_publisher` and
`connectSupervisedSubscriber` / `connect_supervised_subscriber`, and `connectSupervisedRelay` /
`connect_supervised_relay`, which does both on one connection ([supervised relay](#supervised-relay)).
It owns the recovery policy in
[publisher recovery](publisher-recovery.md), so live applications don't each write it again. Neither supervisor changes what
the primitives do. Python gives the backoff bounds and `stale_after` in seconds, and its want
handlers take the namespace as a second argument.

Every supervisor:

- Resolve once their first connection is up. A first attempt that fails on its arguments, or
  because the relay refused the credentials (`UNAUTHORIZED`), rejects with that failure. Any other
  failure is retried with backoff, bounded only by the cancellation primitive, whose abort rejects
  with its reason. After the first connection, every ending is retried, `UNAUTHORIZED` included,
  since the token provider runs again on each attempt.
- Reconnect whenever the connection ends without the application closing it: an error, or a clean
  close by the relay. The delay starts at 500 ms and doubles up to 10 s. Each delay is drawn
  from the upper half of its ceiling (jitter), and the backoff starts over after a connection that
  stayed up longer than the longest delay. Both bounds are options.
- Report `connecting`, `live`, `reconnecting` and `closed` through a status callback, with the
  error that ended the previous connection or failed the last attempt. `closed` settles once the
  supervisor stops: `close()` (no error), the cancellation primitive (its reason), or a first
  attempt that is not retried (that failure). It never rejects. A [rotation](#rotation) reports
  nothing: the status stays `live`.
- Replace their connection before its credential expires, make-before-break ([rotation](#rotation)).
- Treat a GOAWAY from the relay as a request to rotate, not as the connection ending: the connection
  keeps serving, and a [rotation](#rotation) replaces it, with no `reconnecting` status (draft-22
  §6.6.1). The status stays `live`. A GOAWAY that arrives with the relay's SETUP, before the
  connection is handed back, counts as one on a connection that is up: a replacement the relay
  drains at once rotates again, paced, while the connection it replaces serves on. Only a GOAWAY
  before the relay's SETUP fails the attempt, which is retried as any other failure.
- Say which transport the connection that serves runs on, as a read-only `framing`: that
  connection's own `framing` ([connection](#transport-fallback)), or `undefined` / `None` while no
  connection serves: before the first, while reconnecting, and from `close()` on. There is no
  callback argument or observable for it. It already holds the new connection's value when the
  status callback reports `live`, and it is `undefined` / `None` again before the status callback
  reports `reconnecting`. A [rotation](#rotation) keeps the status `live` and changes `framing` in the
  turn the replacement takes over, together with `generation`, before `onGeneration` /
  `on_generation` runs for it. A supervised subscriber has no generation and no callback marks its
  rotation, so an application that shows the transport reads `framing` when it renders, not once per
  `live` ([#381](https://github.com/muxinc/relay-sdks/issues/381)).
- Given no endpoint, dial the [token-rooted endpoint](#token-rooted-endpoint) their first connection
  dialed, once it is up, for every later connection, so a later token whose grant does not cover it
  fails `UNAUTHORIZED` instead of moving to another room.

### Rotation

A rotation replaces a supervisor's live connection make-before-break, so that no connection reaches
its credential's expiry ([credential lifetime](#credential-lifetime)) and viewers see a switch
instead of a drop. It is not a reconnect: the old connection keeps serving until the new one has
taken over.

- **When.** `rotateBeforeMs` / `rotate_before` (default 60 s) before the live connection's
  `expiresAt` / `expires_at`, but never earlier than halfway through the time left when it
  connected, so a credential shorter than the margin still serves half its life. A connection whose
  expiry is unknown never rotates on its own. `rotate()` rotates now, for an application that
  revokes credentials or wants a fresh token. It is a no-op while no connection is up. A GOAWAY
  from the relay rotates too, as below.
- **GOAWAY.** The relay sends GOAWAY when it drains: it serves its
  sessions on for a while and asks them to move. The supervisor rotates:
  - **Pacing.** The first GOAWAY rotates at once. A GOAWAY on a connection that was up for less
    than the reconnection backoff's longest delay continues a streak, since its connection landed on
    the draining relay again before anything steered new connections away from it. The first two in
    a streak rotate at once; from the third, the rotation waits out the reconnection backoff first,
    so the supervisor does not redial a draining relay in a loop while its connection still serves.
    A GOAWAY that reaches a replacement before it has taken over rotates it once it has.
  - **Spread.** Before dialing, it waits a random share of 1 s, or of a tenth of the GOAWAY's
    timeout when that is shorter, so the clients of a draining relay do not all redial in the same
    instant. The old connection serves meanwhile.
  - **Token.** It reuses the live connection's token while its expiry is unknown or more than the
    overlap (10 s) away, so a drain does not send every client to its token provider at once. Close
    to the expiry, for a replacement that dials another host than the live connection's, after a
    failed attempt, or for a `rotate()` that arrived first, the provider runs as for any rotation.
    Another host is a URI on another host, or an empty URI on a connection an earlier GOAWAY moved
    to another host, since that dials the configured endpoint. A `rotate()` made while the reused token is dialing is not answered by that
    replacement: it rotates again, with a fresh token, once it has taken over.
  - **New Session URI.** An empty URI, which moq-relay sends, dials the configured endpoint. A
    non-empty one (draft-22 §6.6.1) is dialed for the replacement when it is a valid relay endpoint
    with the live connection's host and port. It carries the endpoint's `jwt`, if it has none of its
    own, only when it names the same path: a token granted for one path is sent nowhere else. A URI
    on another host is ignored unless `allowGoawayHostChange` / `allow_goaway_host_change` is set,
    and then gets the provider's token. If the attempt fails, the retries dial the configured
    endpoint, as do later connections.
  - The replacement is always taken, whatever its credential: the live connection is draining.
  - The live connection serves on until the replacement has taken over, so a published namespace
    the relay stops soliciting after the GOAWAY is still lost there: the connection is given up as
    after any other lost root, rather than kept serving nothing.
- **The replacement** connects with the same options, so the token provider runs again. A failed
  attempt is retried with the reconnection backoff while the old connection lives. If the old one
  ends first, the supervisor reconnects as after any other ending. When a rotation the supervisor
  started on its own gets a credential that expires no later than the live one, it discards the
  replacement and lets the live connection run to its end: two connections the relay ends together
  replace nothing. `rotate()` and a GOAWAY's rotation always take the replacement.
- **Overlap.** The old connection closes once everything has moved to the new one, after 10 s at
  most, or sooner if it ends on its own.
- **Publisher.** The replacement is the next generation. Every registered track is registered on it,
  and `onGeneration` / `on_generation` runs for it once it is up. `generation` names it from then on.
  A publication that keeps its root (`generations: false` / `generations=False`,
  [supervised publisher](#supervised-publisher)) is announced on the replacement under the same
  namespace while the old connection still serves it, as draft-22 §7.6.1 describes for a publisher
  moving to a new session, and each track's Group IDs carry on from the old connection's.
  Each track's writer keeps writing to the old generation until the track has demand on the new one
  or has none on the old one, and then moves at the start of its next write or group, never under
  one: a group opened on the old generation finishes there. Subscribers following generations move
  to the new one when it is announced, which creates its demand. `hasDemand` and `demandChanges()`
  follow the generation the writer is on, and report no `false` when demand carries over. They report
  `true` again on the move, as they do when the relay replaces its upstream subscription, so state an
  application writes on demand (a catalog) reaches the new generation. A frame writer on the track
  needs a keyframe on the move. Its open group keeps finishing on the old generation, and the
  keyframe lets the encoder start the new generation's first group at once rather than at its next
  scheduled keyframe. When the
  overlap runs out, every track moves regardless of demand, and the old generation closes as
  `close()` closes it.
- **Subscriber.** The replacement is a new connection, and every want **moves** its subscription to
  it make-before-break, as a [move](#supervised-subscriber) does: the replacement opens pending on
  the new connection while the old subscription keeps delivering. A want following generations
  discovers the root on the new connection first. Then:
  - **Same target** (namespace, track and parameters): the same publisher's stream continues. The
    replacement's first object cuts over without `until`. The replacement starts at the latest
    group, so that object is usually one the old subscription delivered. It is dropped, as is every
    object at or before the last location the old subscription delivered, and delivery carries on
    from the first one after it. A subgroup end the old subscription reported is not reported
    again. The cutover does not wait for a new object: both connections receive each object within
    a fraction of a millisecond, and while the old one delivers each first the replacement would
    never take over, holding the old connection for the whole overlap. No callback marks the cutover, no `onSwitched`, `onRestarted` or `onSubscribed`,
    and nothing is lost or repeated, so decoders keep their state. The old subscription is
    cancelled, not drained. If the current subscription of a want following generations receives
    `TRACK_ENDED`, cancel a pending replacement for that track on the same or an older generation:
    it can only replay finished content. Otherwise, once either subscription has heard `PUBLISH_DONE`,
    nothing is dropped: a restarted publisher numbers its groups from 0 again.
  - **Same target, a publisher that numbers lower**: a publisher that restarted on the same
    namespace without the want hearing `PUBLISH_DONE` (one outside the SDKs, or a supervised
    publisher's own crash) can number its groups below what the old subscription delivered, and
    every object of the replacement would then be dropped as a repeat until its Group IDs caught up:
    an hour-old stream would stall for an hour. A replacement repeats the relay's latest group at
    once, and a relay further behind only by its lag on the mesh. So once a second has passed since
    the cutover, with nothing new delivered, an object that is still at or before that line but later
    than every repeat before it shows the publisher moving on below it: the want restarts there, with
    `onRestarted` / `on_restarted` reporting `publisher-done`, then `onSubscribed` / `on_subscribed`
    with the replacement's acceptance, then that object and those after it. An earlier object arriving
    late is still dropped. Up to a second, plus the time to the next object, is lost.
  - **Same target, nothing delivered yet**: a want whose track has delivered no object has no
    first object to wait for, and waiting would hold the old connection for the whole overlap. Its
    replacement cuts over when its SUBSCRIBE is accepted, with no callback, and the old subscription
    is cancelled. This relies on the relay sending the track's first object on both subscriptions
    when it is published around that moment. The draft does not promise that. Relay did it in every
    trial measured on ord (#524).
  - **Rediscovering the same target**: the new connection can announce a finished generation
    before the one still delivering. Keep the live subscription while waiting for an eligible
    generation. The earlier announcement alone does not cause a restart.
  - **Another target**, a newer generation announced on the new connection or a re-want: an
    ordinary move, with `until`, the drain and `onSwitched`.
  - The old connection closing under the old subscription leaves the replacement to carry on, and
    a replacement refused or ended before its cutover is retried after the retry backoff, as a
    move's is. The new connection ending restarts the want with `connection`. A want with no
    accepted subscription starts over on the new connection at once. A rotation to a connection
    that is itself rotated away before the cutover moves on to the newest one.

### Supervised publisher

- Each connection is a **generation**. It serves the application's root namespace followed by one
  generation field the SDK chooses: the start time in fixed-width base 36, then four random
  characters. Generations therefore sort by age as strings. The token must grant the root. The
  root plus one field must satisfy the namespace rules, checked when the supervisor starts.
  `generation` exposes the live generation's field and namespace, and a callback runs once each
  generation is up and every track is bound to it.
- **Two handover mechanisms.** Generations are the default and are unchanged: a fresh namespace per
  connection, which a want with `generations: true` follows through discovery and moves to before
  the old one goes, on any relay version. It needs a viewer that discovers generations, so only the
  SDKs' supervised subscribers follow it. A publication can instead keep its root
  (`generations: false` / `generations=False` on `connectSupervisedPublisher` /
  `connect_supervised_publisher`, and on a supervised relay's `publish`): every connection, a
  reconnect included, announces the root itself, with no generation field, so any viewer that
  subscribes to the root directly, as any MOQT client can, survives the publisher's rotations.
  - **Rotation.** The replacement announces the same namespace while the old connection still
    serves, both serve during the overlap, and the old one closes once every track has moved, as
    draft-22 §7.6.1 describes. The tracks move as for generations: at the next write or group once
    a track has demand on the replacement, which a new subscription creates, since the relay prefers
    the newest publisher, or has none on the old one, and all of them once the overlap runs out. A
    viewer the old connection served gets `PUBLISH_DONE` as it closes and subscribes again, which a
    supervised subscriber does at once ([supervised subscriber](#supervised-subscriber)).
  - **Group IDs carry on.** To its subscribers the namespace's track is one track across
    connections, so each connection's writer numbers its groups on from where the last one stopped,
    overlap included, instead of from 0. Starting again at 0 made a supervised subscriber that
    rotated in the same moment skip every group as a repeat until the IDs passed the old ones
    (measured on moq-relay 0.17.18: a 13-14 s stall, until the new IDs passed the old ones). The numbering lives in
    the process: a publisher process that restarts numbers from 0 again, which a supervised
    subscriber detects ([rotation](#rotation)).
  - **Relay versions.** It needs a relay that prefers the newest of two publishers on one
    namespace: moq-relay 0.17.16 or later (measured on 0.17.16 and on 0.17.18, with relay-sdks,
    Rust and moq-dev's own viewers). moq-relay 0.17.0 ranks the two arbitrarily, and 0.15.8 gave new
    subscribers to the newest ([duplicate announce](relay-interop.md#duplicate-announce)).
  - `generation` and `onGeneration` / `on_generation` still name each connection; its namespace is
    the root. A want with `generations: true` finds nothing to follow under such a root: subscribe
    to the root itself.
- `registerTrack` checks its options at once, under the same rules as the primitive's, and returns
  a writer that outlives the generations. The supervisor registers the track again on every
  generation. Track names are unique per supervised publisher, including after their writer
  closes. A track closed by the application is never registered again.
- **Writes are never replayed.** While no generation is up, `write`, `writeText`, `writeJSON` and
  `openGroup` fail at once with `RECONNECTING` in phase `connection`, and `hasDemand` is false. An
  operation that the connection's end interrupts also fails with `RECONNECTING`, never `CLOSED`.
  A frame writer therefore treats it as an [interruption](../CONTEXT.md), not a retirement, and
  resumes at the next keyframe on the next generation. The writer's `closed` is true only once the
  application closed the track or the supervisor stopped.
- `demandChanges()` spans generations. It reports the current state first, `false` when a
  generation that had demand is lost, and the next generation's changes after it. It ends when
  the track closes.
- **A generation whose token grants no publishing stays up.** The supervisor checks each
  generation's own token, since the provider can return a different one per connection. A
  generation whose token grants no publishing ([publishing](#publishing)) serves nothing: its
  writes that would wait for demand fail with `NAMESPACE_NOT_SOLICITED` (after the 250 ms
  closure grace that tells a failed operation from the connection's end), not `RECONNECTING`.
  The supervisor does not reconnect for it, since the session has not ended, so a token that cannot
  publish never drives a reconnect loop. The next rotation, at the credential's expiry or on
  `rotate()`, asks the provider again and checks the new token. A supervised relay's publications
  behave the same.
- `close()` stops reconnecting and closes the live generation, as the primitive's `close()` does.

### Supervised subscriber

- `want(key, options, handlers)` keeps a subscription to one track open until `unwant(key)`.
  Arguments are checked at once. Wanting a key again with the same namespace and
  generation-following updates the want in place. The handlers, the retry backoff, the stale
  threshold, `until` and the drain are swapped. Another track or other parameters **move** the
  subscription (below). Another namespace or generation-following replaces the want.
- Each want runs one subscription at a time on the live connection, two while a move is pending:
  - **Retried at once**, without backoff: the connection ended (the want moves to the replacement
    connection), the followed generation was withdrawn with none newer, a move came before the
    subscription was accepted, or, on a fixed namespace (not following generations), `PUBLISH_DONE`
    ended a subscription that had made progress (an object with a payload from a later group than its
    first). That is the signature of a publisher replaced on the same namespace, by a handover that
    keeps its root or a relay retiring its route, and the replacement serves a new subscription at
    once: waiting out the backoff cost 170-210 ms of a 208-294 ms gap (moq-relay 0.17.18), where a
    subscription made then is accepted in 31-55 ms. It happens once per progress. A subscription that
    then only replays the cached last group and another done made no progress, and a refusal (the
    namespace withdrawn for a moment) is a rejection, so both wait out the backoff below and the
    namespace being announced again cuts it short: a broken upstream cannot make the want spin.
  - **Wait for a newer generation** when a want following generations receives `PUBLISH_DONE`
    0x2 `TRACK_ENDED` on its current subscription. The relay may still announce that generation
    and replay its cached last group and end-of-track on every subscription. Keep discovering,
    but do not subscribe to that track on the ended generation or an older one, even after a
    subscriber reconnect. Compare generation fields, not announcement order: discovery can replay
    older announcements first. A replacement whose clock puts its generation before the ended one
    will also be skipped. A newer generation can start at group zero. Remember the last finished
    generation separately for each track until the want is withdrawn or replaced. Wanting another
    track on the same key need not wait: the publisher may still be serving it.
  - **Retried after backoff** (from 250 ms, doubling up to 8 s, with jitter): the announce race
    (16 `unroutable`, or the older 404), every other rejection not listed below, any other
    `PUBLISH_DONE`,
    a REQUEST_ERROR after acceptance, and a subscription that went stale. Only an object with a
    payload from a later group than the subscription's first resets the backoff. Cached objects
    followed by a done are not progress, and neither is a status object such as the end-of-track
    marker a relay sends one group after the cached last group, so a finished track still
    announced on a fixed namespace is replayed no faster than the backoff allows.
  - **Woken by the namespace being announced again.** A want on a fixed namespace (not following
    generations) that waits out a backoff watches its namespace with SUBSCRIBE_NAMESPACE on the
    namespace itself, and subscribes at once when the namespace is announced after its latest
    attempt started, in the request's first answer or later. The backoff then starts again from
    its shortest delay, for the new publisher's announce race. The want holds one such watch from
    its first wait until a subscription is accepted, so an announcement between two attempts is
    not missed; one watch per namespace per connection is shared by every want on it. After
    `PUBLISH_DONE` 0x2 `TRACK_ENDED` the namespace may still be announced for the publisher that
    ended the track, so only an announcement the watch saw follow a withdrawal wakes the wait. In
    every case the backoff still runs as the fallback. A watch that cannot open or that ends
    leaves the backoff alone. The watch is one more user of the connection's
    [shared discovery](#shared-discovery): a followed root or publishing-roots view over the
    namespace serves it, and a wider one opened later takes it over without losing what it saw.
    Measured through
    relay.mux.global, this picks up a replacement 60-145 ms after it announces, against 1.6-7.2 s
    once the backoff has grown ([relay-interop.md](relay-interop.md#on-0179-behind-relaymuxglobal)).
  - **Surfaced, after which the want stops and is forgotten:** a rejection that no wait fixes.
    These are REQUEST_ERROR 0x1 `UNAUTHORIZED`, 0x3 `NOT_SUPPORTED`, 0x4 `MALFORMED_AUTH_TOKEN`,
    0x5 `EXPIRED_AUTH_TOKEN`, 0x11 `INVALID_RANGE` and 0x12 `MALFORMED_TRACK`, reported as
    `SubscriptionRequestError`. Discovery refusing the root is surfaced the same way.
- `staleAfterMs` / `stale_after` resubscribes when no object arrived for that long, measured from
  acceptance or the last object. It is for tracks that are never silent while live: after a
  publisher crash, moq-relay 0.17.0 can hold an accepted subscription on the dead publisher's
  cached object for about 11 s. Without it, silence is not a failure.
- **Following generations.** With `generations: true`, the want's namespace is a supervised
  publisher's root. The supervisor discovers the root ([discovery](#discovery)) and subscribes on
  the newest generation announced one field below it. Deeper namespaces are ignored. Discovery is
  shared per connection ([shared discovery](#shared-discovery)), and the want subscribes as soon as
  it sees a generation, without waiting for the snapshot to load. The want moves as soon as a newer
  generation is announced, even while the old one is still announced, as a crashed publisher's is
  until the relay's idle timeout. It also moves when the current generation is withdrawn and an
  older one is still announced. With none announced, it waits. No application channel is needed.
- **Moves are made before the break**,
  as on a [switchable subscription](#switching-tracks). A move is a newer generation, or a re-want
  with another track or parameters. Once the current subscription has been accepted, the want opens
  the replacement as **pending** while the current one keeps delivering:
  - Each object of the pending subscription is offered to `until` (`WantOptions.until` /
    `until=`). `'first-object'`, the default, accepts the first. A synchronous predicate accepts
    each object it returns true for. The objects it refuses are discarded, except those that come
    after the accepted object, which follow it as on a switchable. A new generation's
    namespace is fresh, so its first group is its publisher's first. The first-object default is
    never worse than a break, and an application with a timeline passes a predicate that compares
    it. Group IDs are not a shared timeline: each generation and track numbers its own groups. A
    predicate that throws is logged and accepts the object, so application code never stalls a
    move.
  - **Cutover.** On the first accepted object, the old subscription is cancelled, or drains for
    `drainMs` / `drain` (default 0) as a switchable's does. Then `onSwitched` / `on_switched` runs
    with the old and new namespace and track and the new SUBSCRIBE_OK, and then the accepted
    object is delivered. A move runs neither `onRestarted` nor `onSubscribed`.
  - **The old subscription ends first** (`PUBLISH_DONE`, as when a supervised publisher replaces
    its connection, a REQUEST_ERROR, or the stale threshold). For `TRACK_ENDED` while following
    generations, cancel a pending subscription to the same track on the ended generation or an
    older one, as for a rotation. Otherwise the pending subscription carries on
    and cuts over on its next object, whatever `until` says, since there is nothing left to
    compare. `onPublisherDone` still runs for the old one. The stale threshold counts objects from
    either subscription. When it passes during a move, only the old subscription ends, and the
    replacement gets a full threshold of its own before the want restarts with `stale`.
  - **The pending subscription fails before its cutover.** A rejection no wait fixes is surfaced,
    and the want stops, unless the key was wanted again with another target first. Then the want
    reports `onRestarted` for the subscription it cancelled (its own ending's reason, else
    `terminated`), and tries the new target at once. Any other failure leaves the current subscription delivering, and the move
    is retried after the retry backoff, sooner if the want asks for something else. If the old
    subscription had already ended, `onRestarted` reports its reason instead. The failed
    replacement still waits out its backoff; its own announcement does not wake the wait.
  - A newer move supersedes a pending one. A re-want back to the current track and parameters
    cancels the pending one. A move before the current subscription is accepted replaces it at
    once, since there is nothing to overlap. The connection's end takes both subscriptions, and
    the want restarts with `connection`.
- **Catch-up**. TypeScript's `catchUp(key)` replaces the want's accepted subscription
  make-before-break: it subscribes again with the want's options while the late subscription keeps
  delivering, so a want with no location filter starts at the newest group, and cancels the late
  one at the replacement's first object it had not delivered, which makes the relay drop what it
  still holds queued for it. Objects the late subscription already delivered are dropped when the
  replacement repeats them, as it does with the newest group's first objects, and skipped if they
  arrive late afterwards
  ([draft-22 Section 3.1](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-3.1)
  allows the two subscriptions; [Section 7.4.1](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-7.4.1)
  is the same make-before-break). Once the late subscription delivers from a later group than the
  replacement's first repeat, or that repeat is from a group the late one already left, the late
  one has caught up by itself: the replacement is cancelled, with no restart, and the late one
  carries on. Whatever made it late is then downstream of the relay, in the link's own queue, which
  a replacement on the same link cannot skip, so the next catch-up waits out the retry backoff
  instead of opening another replacement at once and doubling the traffic on that link. If the late subscription ends first (`stale`, `terminated`), nothing else is
  delivering, so the replacement takes over at its first object even then, and a repeat is not
  delivered again. At that cutover `onRestarted` reports `catch-up` (or the late
  subscription's own ending, if it ended meanwhile), then `onSubscribed` the replacement's
  acceptance, before its first object, as after any restart. The late subscription is not drained.
  The replacement opens without delay when the late subscription had progressed (delivered an
  object from a later group than its first), and otherwise after the retry backoff, so a link too
  slow for the track cannot make it spin. A replacement the relay refuses is dropped, a refusal no
  wait fixes excepted, and the late subscription carries on. It is ignored for an unknown key,
  while no subscription is accepted, and while a catch-up, a move or a rotation is under way, since
  each of those opens a replacement at the live edge already. A rotation that starts during a
  catch-up, whether its replacement is open or it is still waiting out its backoff, takes the
  catch-up over: its cutover reports `catch-up`, and so does the cutover of its retry if the relay
  refuses its replacement. So does a catch-up whose backoff ends while a rotation is under way,
  before the new connection has found the generation to subscribe to. Through relay-sdks 0.2.0 it was break-before-make:
  with no subscriber left, moq-dev main dropped its subscription upstream at once, the publisher
  reset the group in flight, and the relay then refused to FETCH that group (`unsupported`) in
  relay-dev's voice benchmark (findings A-17, C-8 and C-FETCH; reproduced locally with 0 refusals
  made before the break). Python's `catch_up(key)` is still break-before-make, as TypeScript's was:
  it cancels the late subscription, which makes the relay drop what it still holds queued for it,
  and subscribes again with the want's options; `on_restarted` reports `catch-up`. Its replacement
  opens without delay when the cancelled subscription had progressed, and otherwise after the retry
  backoff. It is ignored for an unknown key and while no subscription is accepted, and during a
  move it ends both subscriptions and makes the replacement for whatever the want asks for then.
  A key that is not a string is a `TypeError` in both languages. Catch-up exists
  because moq-relay 0.17.5 (measured) and 0.17.7 (read in source) drop nothing for a late
  subscriber, whatever delivery timeout the subscriber sends
  ([relay-interop.md](relay-interop.md#voice-delivery-on-0175-deadlines-fetch-and-group-order)). It
  is meant to work with a relay that honours that timeout too
  ([moq-dev/moq#5881](https://github.com/moq-dev/moq/issues/5881)): such a relay drops the late
  groups itself, and a catch-up then clears only what still arrives late.
  A TypeScript frame reader's `onCatchUp` and a latest-value reader's `onCatchUp` / `on_catch_up` are its
  usual callers ([media subscribing](#media-subscribing), [latest-value reading](#latest-value-reading)).
  Measured on 2026-10-17 against a local moq-relay 0.17.5, with a 3 s outage on a 600 kbit/s link
  carrying a 400 kbit/s audio track (`ts/scripts/probe-catch-up.mjs`, two runs each): without
  catch-up, the listener got 401 and 407 of 1,200 frames: once delivery resumed (about 5 s after
  the link came back, as QUIC recovered), it got a few frames a second, about 800 ms late, to the end
  of the run 8 s later. With `catchUpAfterUs` 300 ms and a late-drop limit of 100 ms, one catch-up
  followed the resumption, the listener got 796 and 801 of 1,200 frames, and latency was back at
  21 ms within a second.
- Handlers receive the current subscription's objects, subgroup endings and resets, and its
  `PUBLISH_DONE`. `onSubscribed` receives the namespace the subscription was made on: the
  generation's, when following one. `onRestarted({ reason, namespace })` runs when an accepted
  subscription ends and will be replaced, before any object of the replacement. Its reason is
  `publisher-done`, `stale`, `generation`, `connection`, `terminated` or `catch-up`. `generation` remains for
  a withdrawal with none newer announced. Decoders drop state that assumed continuity there, and at
  `onSwitched`. Rejections before acceptance, the announce race included, never reach
  a handler unless they are surfaced.
- **Nothing is fetched to fill a gap on its own.** A replacement subscription after a restart starts
  live with the want's parameters, so objects published between two subscriptions are not delivered
  unless the application asks. A move leaves no gap only as far as its `until` and drain allow.
  `PUBLISH_DONE` can arrive before the last data streams. When `TRACK_ENDED` leaves a want following
  generations with no eligible replacement pending, report `onPublisherDone` immediately and keep
  delivering the current subscription's trailing objects before `onRestarted`. If a trailing object
  shows that the publisher restarted numbering after a rotation, deliver it without an extra restart
  or `onSubscribed`: the want reports one restart at the end of the drain. Finish when the number
  of subgroup streams that ended or reset reaches the reported Stream Count, or after 1 s, whichever
  comes first. An unknown count gets the same 1 s limit. Cancellation, changing target or the
  subscription ending cuts the wait short. Otherwise trailing objects are discarded when the
  subscription is cancelled for its replacement.
- **Fills** (TypeScript only). `fill(key, range, options)` makes a [fill](#subscribing) on the want's
  current subscription and returns its `RelayFill`, or `undefined` for an unknown key or while no
  subscription is accepted; its arguments are checked either way. Its objects reach `onFillObject`.
  The fill belongs to the subscription it was made on and ends with it (`subscription-ended`), so
  after `onRestarted` or `onSwitched` the application fills again on the new one: the usual use is
  to fill the groups a catch-up skipped.
- `close()` cancels every want, closes every publishing-roots view without calling its handlers,
  and closes the connection.

### Supervised relay

`connectSupervisedRelay` supervises one [connection that publishes and subscribes](#one-connection-that-publishes-and-subscribes).
It has the supervised subscriber's wants and publishing-roots views, and `publish(root)` for any
number of roots. Python's `connect_supervised_relay` passes `on_generation` the generation field
itself, where TypeScript's `onGeneration` takes `{ generation }`. Its `close()` is a coroutine, as
`RelaySession.close()` is.

- **A generation is a connection.** Each connection gets one generation field, chosen as for a
  supervised publisher, and serves every published root followed by that field. All of a client's
  namespaces therefore change generation together, and a viewer following one root's generations
  sees the same field on the others. `generation` exposes the live field, each publication's
  `namespace` its live namespace, and a callback runs once each connection is up and every
  publication's tracks are registered on it.
- **Publications.** `publish(root)` checks the root at once (the root plus one field must satisfy the
  namespace rules) and returns a publication whose `registerTrack` behaves as the supervised
  publisher's: writers outlive the connections, track names are unique per publication, and writes
  are never replayed. A root published once stays taken, also after its publication closes.
  `close()` on a publication ends its tracks, waits for their groups, and withdraws it from every
  connection; the connection and the other publications carry on.
- **Everything moves together.** A reconnect brings every root, track and want back on the next
  connection. A [rotation](#rotation) registers every track on the replacement and moves each one as
  the supervised publisher does, moves every want as the supervised subscriber does, and closes the
  old connection once both have moved, or after the overlap.
- **A lost root replaces the connection.** When the relay stops soliciting one of the roots while
  the connection lives, the supervisor reconnects with that `NAMESPACE_ENDED` error: every root
  moves to the next generation together. The old connection drains in the background. A
  `connectRelay` connection would end only that publication.
- **No loopback.** As on `connectRelay`, the relay does not route the connection's own announcements
  back to it, and a want for one of its own tracks is refused. During a rotation the old and new
  connections are two sessions, so each would see the roots the other announces; `publishingRoots`
  leaves out every namespace under a root the supervisor publishes, so its own roots are never
  reported.
- `close()` cancels every want and view, ends every publication's tracks, and closes the connection
  as `RelaySession.close()` does, draining their groups.

Measured on 2026-11-19 against ord.relay.mux.global, TypeScript SDK on Node over native QUIC
(`ts/scripts/probe-supervised-relay.mjs`), 3 of 3 runs: two peers each published two roots with one
track each (one object every 200 ms), followed each other's roots, and wanted both of the other's
tracks with `generations: true`. Halfway through an 8 s run, A rotated. Both of A's roots moved to
the new generation together; A held 2 connections in all and B 1; B moved to A's new generation by
a switch, with no restart, and received 39 to 40 objects on each track; and neither roster listed
its own root. Before the SDK left its own roots out, A's roster listed A during the overlap.
The Python SDK over aioquic (`python/scripts/probe_supervised_relay.py`, the same scenario) passed
the same eight checks in 3 of 3 runs on 2026-11-19. B received 40 objects on each of A's tracks, 19
to 20 of them before the rotation, with one switch and no restart per want. A received 39 on each
of B's.

### Publishing roots

A supervised subscriber can report the roots that are publishing now under a prefix, so an
application can build a room roster with no server state beyond minting tokens
([issue #422](https://github.com/muxinc/relay-sdks/issues/422)). Publishing means announced, not
necessarily sending objects. `subscriber.publishingRoots({ prefix }, { onChanged, onError })` in TS
and `subscriber.publishing_roots(prefix, PublishingRootsHandlers(on_changed=..., on_error=...))` in
Python return `PublishingRoots` (`loaded`, `present`, `close()`). TS gives `present` as a map by id,
Python as a tuple of `PublishingRoot` in the same order.

- **What a root is.** Each namespace one field below the prefix is a root, named by that field
  (`PublishingRoot`: `id`, and `namespace`, the prefix followed by `id`). The layout is a contract:
  a namespace two fields below the prefix is read as one of the root's generations, as a supervised
  publisher announces them. A root with only its own namespace announced is an unsupervised
  publisher (depth 1). Deeper namespaces, and the prefix itself, are ignored.
- **Added and removed.** A root is added when its first namespace is announced. When its last
  namespace is withdrawn, it is removed once it has had none for 100 ms, so a namespace announced
  within that time keeps it present with nothing reported. A supervised publisher's rotation
  announces the next generation as the old one goes, so it reports nothing, and neither do the
  relay's repeats. The 100 ms exists because the relay does not order two sessions' messages:
  when the rotating publisher had no demand, the subscriber saw the old generation withdrawn before
  the new one was announced in 24 of 75 rotations on 2026-11-03, by at most 0.2 ms, on ord and from
  fra
  ([issue #424](https://github.com/muxinc/relay-sdks/issues/424)). A root is removed about 100 ms
  after its publisher's clean `close()` reaches the relay (about 105 ms on the same relay, 210 ms
  from another), and at the relay's idle timeout after a crash: about 10 to 12 s for a publisher in a browser, about
  3 s for one on a native QUIC transport, which offers a 3 s idle timeout. The 100 ms counts
  only while the view's discovery is delivering. While its request is replaced by a covering one
  ([shared discovery](#shared-discovery)), or after its stream has failed, a pending removal waits
  for the next load, which settles it or starts the 100 ms again.
- **`onChanged(change)`.** The first call is the load: `initial` is true and `added` lists every
  root publishing, possibly none. It runs once, even when nothing is publishing. Every later call names at
  least one root in `added` or `removed`. `present` is every root after the change, by id, in the
  order the view first saw them. It is the same object until the set of roots changes, so a UI can
  compare it by identity.
- **`loaded` and `present`.** `loaded` is false and `present` is empty until the first load. After
  it, `present` is empty only when no root is publishing. The first load waits for
  [the snapshot boundary](#discovery), so it comes about one round trip plus `SNAPSHOT_QUIET_MS`
  after the connection is up, or right after the counted snapshot with MoQ Active Count.
- **Across connections.** A publishing-roots view never reports the connection changing.
  - A [rotation](#rotation): the view follows the old connection's discovery until the new
    connection's discovery has loaded, then reports the difference, normally none. New roots are
    added at once. A root the new snapshot misses is removed only once the new discovery has shown
    it no namespace for 100 ms, since a root announced just after the new snapshot was taken
    reaches the old session first. The view keeps the old connection open meanwhile, as a want's
    subscription does, for at most the 10 s overlap.
  - A reconnect: the view keeps what it last reported (`present` and `loaded` unchanged) while no
    connection is up and while the next connection's discovery loads. At the load it reports the
    new roots in one `onChanged`. It removes a root the new snapshot misses in a later `onChanged`,
    once the new discovery has shown that root no namespace for 100 ms. So the view removes a root
    that stopped during the outage about 100 ms after the load. The view waits because a snapshot
    taken between a publisher rotation's withdrawal and its next announce misses a root that is
    still publishing ([issue #427](https://github.com/muxinc/relay-sdks/issues/427)). The same
    rule covers a root whose 100 ms was running, or ran out, when the old discovery ended. It
    stays when the snapshot shows it, and its 100 ms starts again when the snapshot does not.
    Roots still there report nothing, whatever their generations did.
  - A discovery that ends while its connection stays up (the relay finished it, or a REQUEST_ERROR a
    wait may fix) is asked again after the want retry backoff, with the view held the same way. A
    failure no wait fixes (a permanent REQUEST_ERROR, such as `NOT_SUPPORTED` from a relay without
    namespace discovery) calls `onError`, and the view is closed.
- **Handlers** must be synchronous, as a want's are. A throw from `onChanged` is logged and the view
  carries on. Handlers never run inside `publishingRoots()` itself. `close()` is idempotent, and
  nothing is delivered after it.
- **Arguments** are checked at once: an options object in TS, `PublishingRootsHandlers` with an
  `on_changed` in Python, and a prefix that follows the namespace rules with room for the two fields
  under it, or is empty (0 to 30 fields). The empty prefix follows the roots directly under the
  connection's scope ([discovery](#discovery)). The token must allow discovering the prefix. A prefix outside the
  token's grant loads with no roots, since the relay accepts the request and sends nothing
  ([namespace discovery](relay-interop.md#namespace-discovery)), and `onError` is never called. An
  empty view with no error can therefore mean the token does not grant the prefix.
- **Limits.** Without MoQ Active Count the load is an estimate. A snapshot that loss splits by more
  than `SNAPSHOT_QUIET_MS` shows its late roots as later additions on the first load. After a
  reconnect or a rotation, the view reports a root the new snapshot misses as removed and then
  added again only when the root's announce comes more than 100 ms after the load. Three things
  can delay an announce that long: loss that splits the snapshot, a publisher rotation with a gap
  that long, and a subscriber rotation to another relay that learns of a new root late.

### Shared discovery

A supervised subscriber connection opens at most one SUBSCRIBE_NAMESPACE per prefix tree, shared by
every want that follows generations, every want waiting for its namespace to be announced again,
and every publishing-roots view.

- A root under the prefix of an open request is served from that request by filtering, and nothing
  is sent. A want under a publishing-roots view's prefix therefore subscribes on the generation
  the view's request already saw.
- A root that covers open requests replaces them with one request on the root. Draft-22 §9.15
  forbids overlapping requests on one session, so the replacement is break-before-make. Each want and
  view on a replaced request keeps what it saw while the new request loads, and only the differences
  are reported: a want keeps its subscription, and a view reports nothing unless a root was added or
  removed in between. A view reports them one by one, not as one change: a new root as soon as the
  new request announces it, and a root the load does not confirm once it has had no namespace for
  100 ms after the load.
- A request stays open 5 s after its last want or view goes, so one that resubscribes at once reuses
  it, and it never narrows while it is in use. `PREFIX_OVERLAP` therefore never arises between wants
  and views. `namespaceEvents` still refuses an overlapping prefix for an application's own
  discovery.
- A request's ending (a REQUEST_ERROR, or the relay finishing it) belongs to the wants and views on
  its own root. Each want or view under that root moves to a request on its own root the same way,
  keeping what it saw, so a publishing-roots view refused on its prefix never fails or restarts a
  want under it. The `unannounced` events `namespaceEvents` yields for a clean end are part of that
  ending, so no want or view sees them as withdrawals.
- A covering request follows the token's grant, and moq-relay answers a prefix outside the grant
  with REQUEST_OK and nothing. A want under such a root then loses its generation when the covering
  request loads. Give the subscriber a token that allows discovering the widest root it follows.

## Publishing

- Publishing uses a connection whose token is authorized to publish the namespace: a dedicated
  publisher connection, which serves one namespace and any number of tracks, or a connection that
  also subscribes ([one connection that publishes and subscribes](#one-connection-that-publishes-and-subscribes)),
  which serves any number of namespaces. Everything below holds for both.
- Publishing follows the relay's announce-and-serve flow. Connecting a publisher announces its
  namespace. Registering a track makes it servable and sends nothing. The relay learns of the track
  when a subscriber asks for it. A write waits for the relay to subscribe upstream before sending
  bytes. A subscriber creates that demand.
  If namespace solicitations have arrived but none currently covers the publisher namespace when
  the demand deadline expires, the write reports a namespace coverage error instead of an ordinary
  demand timeout. Check the token and namespace before retrying. This does not prove authorization
  was denied: solicitations can arrive independently, and a later matching prefix permits writes.
  The one exception is a token that grants no publishing at all, below.
- `publisher.announced` settles once the namespace has been handed to the transport on a
  solicitation that covers it, no earlier than the first registered track. It is the strongest fact
  the publisher has: the relay acknowledges an announce with nothing and routes subscribes about a
  round trip later. It stays pending while no solicitation covers the namespace, and the
  connection's closure terminates it if that comes first, with the closure's error or `CLOSED`
  after a clean shutdown. What a write waiting for demand reports at its deadline meanwhile depends
  on whether any solicitation arrived: `NAMESPACE_NOT_SOLICITED` when some did and none covers the
  namespace, `WRITE_TIMEOUT` when none arrived at all.
- **A token that grants no publishing fails at once.** moq-relay solicits a publisher's namespaces
  from its token's publish grant, so a token that grants subscribing and nothing to publish gets no
  solicitation and no refusal at all ([get-only publisher](relay-interop.md#get-only-publisher)). On
  the wire that silence looks like a solicitation that has not arrived yet, so the SDKs read the
  token instead (#489). When the connection's token is a JWT with a `get` claim and no `put` claim,
  read without verifying it, every publication on that connection fails with
  `NAMESPACE_NOT_SOLICITED` and a message that names the token's missing publish grant:
  `announced` rejects at once, in phase `connection`, and a write or group that would wait for
  demand fails at once, in phase `waiting-for-demand`, instead of at its deadline. Connecting and
  `registerTrack` / `register_track` still succeed, the connection and its tracks stay open, and
  demand that arrives anyway is served. Unlike the general case above, this error is final for the
  connection: a session's grant cannot change, so no later solicitation will come. There is no
  timer on `announced`, and the SDK never sends PUBLISH_NAMESPACE to provoke a refusal.
  The rule is narrow. Anything it does not match skips the check and leaves the relay the
  authority:
  - `get` is a string or a non-empty array of strings. A token without one, including a token with
    neither claim, is skipped.
  - `put` is absent, which is how Switchboard writes an empty publish grant, or an empty array. A
    `put` string (`""` grants everything under the root), a non-empty array, `null` or any other
    type is skipped.
  - A token with `publish` or `subscribe` claims uses moq-auth's pattern encoding, which never mixes
    with `put` and `get`, and is skipped. So are a token that is not a JWT with a JSON object
    payload and a connection with no token.
  - The SDKs do not match `put` prefixes against the namespace. A `put` that grants some other
    namespace gets solicitations for that prefix, and its writes report `NAMESPACE_NOT_SOLICITED`
    at the deadline, as above.
  This check is the only use the SDKs make of `put` and `get`. With `exp`
  ([credential lifetime](#credential-lifetime)) and `root`
  ([token-rooted endpoint](#token-rooted-endpoint)), they are the only claims the SDKs read, and
  they never verify them. Code that matched `WRITE_TIMEOUT` for a get-only token now sees
  `NAMESPACE_NOT_SOLICITED`.
- Two publishers may announce the same namespace, and nothing warns either one or any subscriber.
  From moq-relay 0.17.16 the relay gives new subscribers to the newest of them (measured on 0.17.16
  and 0.17.18), which is what a [supervised publisher](#supervised-publisher) that keeps its root
  relies on during its own rotation's overlap; existing viewers stay on the publisher that served
  them until it goes. On moq-relay 0.17.0 the relay picks one of the two announcing connections for new subscribers,
  effectively at random (a hash of the namespace and each connection's random hop id ranks the
  routes before their age does). The choice is stable while both stay connected, and the other
  publisher gets no demand at all. Existing viewers stay on the publisher that served them, and
  when it retracts they get done status 2 (or, if it crashed, done status 0 about 11 s later) and
  do not move. New subscribers then go to the remaining one. After a crash, new subscribers may be
  routed to the dead publisher and served its cached last object until the relay's idle timeout.
  moq-relay 0.15.8 instead gave every new subscriber to the newest announcer. Neither SDK can detect
  which publisher serves a viewer. Keep one publisher per namespace, apart from a supervised
  publisher's own overlap.
- The default write deadline is 10 seconds and covers both waiting for demand and the transport
  write.
- A timeout, cancellation, transport write failure, or relay subscription change resets the
  affected write's stream and leaves the track open while the publisher connection remains open.
  A stream that opens after cancellation is reset without sending payload bytes. The next explicit
  write uses a new group ID. Failed groups are never reused. After demand disappears, later writes
  wait for a new relay subscription. Applications choose fresh data or the next random-access point
  after a failure. Already delivered bytes cannot be withdrawn. There is no automatic retry.
- A write's payload must be a byte sequence in the language's own terms, and its properties must
  follow the [Arguments](#arguments) table. Anything else is rejected before the write starts, which
  is a local argument error and leaves the track usable. An oversized property is such an error too,
  not a transport failure once demand arrives.
- Each write copies its bytes and sends one independent group containing one object. Only one
  write may be pending per track. A concurrent write is rejected rather than queued.
- Write completion means the transport accepted the complete group, not that any viewer received
  it. The transport accepted the group once its FIN was handed to the transport, not once the relay
  acknowledged it, so a track is not limited to one group per round trip. Until that
  acknowledgment the group is a settling group (see `CONTEXT.md`). Closing a track does not wait
  for its settling groups. A settling group is never reset when the relay subscription changes or
  ends. Only its own [delivery timeout](#delivery-timeouts) resets it. One that fails later
  (STOP_SENDING, a reset, its delivery timeout, the session ending) is dropped without an
  error on the track, and frees its place under the limit below: the cause surfaces as demand, a new relay subscription, or the connection's
  closure. While a publisher connection has 64 settling groups, the next write or group waits in
  `opening-stream` under its write deadline before opening its stream, so a stall is a
  `WRITE_TIMEOUT`, not a transport failure. Open groups do not count toward that limit. This also
  bounds how much a Python publisher accepts into a dead uplink, since its writes complete once
  the transport has sent the FIN. `publisher.close()` waits for the connection's settling groups for
  up to the largest write deadline among its tracks before it ends the session. In Python the same
  wait also covers each ended track's PUBLISH_DONE (see deviation 2). Delivery timeouts end some
  settling groups sooner and leave this bound unchanged. Groups still unacknowledged
  by then may be lost, and the close still succeeds. A write that
  completed just before the relay ended its subscription may reach no viewer, and no error follows.
- There is no publisher-side retention or replay of written tracks. Late-subscriber behavior depends
  on relay caching and subscription filters. A [stored track](#stored-tracks) is the exception: the
  application holds its objects and the publisher reads them back on request.
- A publisher connection answers TRACK_STATUS
  ([draft-22 Section 9.13](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-9.13))
  for its tracks, on `moqt-22` and `moqt-20` alike, as the SUBSCRIBE for the same track would be
  answered, without creating a subscription or sending objects. A registered track that is not
  closed gets TRACK_STATUS_OK (a REQUEST_OK) with the track's properties, as SUBSCRIBE_OK carries
  them, and LARGEST_OBJECT once the track has written an object: the largest group and object ID
  whose write the transport took, across every relay subscription the track has had on this
  connection. Any other track gets REQUEST_ERROR `DOES_NOT_EXIST` (`unknown track`), as a SUBSCRIBE
  does. An answer that does not fit its control message (track properties at the size limit
  together with a long LARGEST_OBJECT) gets `INTERNAL_ERROR`. The publisher then FINs the request
  stream and reads nothing more from it. Demand, the write slot and every track writer are
  unaffected, and the application is not told. SUBSCRIBE_OK still carries no LARGEST_OBJECT
  (see [Draft-22 protocol boundaries](#draft-22-protocol-boundaries)). moq-relay `main` from
  moq-dev/moq#5991 asks the publisher for a track's status before it subscribes on behalf of
  another relay, and fails that relay's subscribe when the publisher refuses, so a track crosses
  two relays there only because the publisher answers
  ([a viewer on another relay](relay-interop.md#a-viewer-on-another-relay)). Implemented in both
  SDKs.
- A failed write may have delivered partial data. There is no automatic retry.
- The publisher encodes supplied track and object properties as protocol metadata. The raw transport
  API adds no default timescale, timestamp, or LOC media packaging. Subscribers expose the properties received
  from the relay, which may differ from those sent by the publisher. End-to-end preservation of
  arbitrary properties is not guaranteed. See [Relay property handling](#relay-property-handling).
- Object payloads, encoded object properties and individual property values are limited to the
  sizes in `protocol.json`.
- Closing a track writer cancels an outstanding write and ends that track. Other tracks continue.
  Closing the publisher ends all tracks, retracts the namespace, and waits for transport shutdown.
  A track's subscription ends with PUBLISH_DONE (`TRACK_ENDED`) after its data streams close, then
  a FIN, which needs moq-relay 0.15.4 or later. Neither connection sends GOAWAY
  ([relay interop deviations](#relay-interop-deviations)).
- Aborting a track writer (`abort(reason?)`) ends the track because publishing it failed, so a
  subscriber can tell a partial track from a complete one. It is `close()` except that the
  subscription ends with PUBLISH_DONE `INTERNAL_ERROR` instead of `TRACK_ENDED`, and an outstanding
  write or open group fails with `reason` (a `CLOSED` error without one) and is reset. Only the first
  end counts: `abort()` after `close()`, or `close()` after `abort()`, changes nothing. There is no
  other status and no reason the viewer receives: moq-relay passes on only whether the track ended
  cleanly, so viewers get status 0 `internal error` with the relay's own reason phrase, as for a
  publisher whose connection dropped ([subgroup resets](relay-interop.md#subgroup-resets)). A
  supervised track's `abort()` aborts its writer on every generation it is registered on.
- Track names cannot be reused within a publisher connection, including after their writer closes.
- A track writer may open a multi-object group: objects are appended with object IDs 0, 1, 2, ...
  on one stream, and closing the group FINs the stream. Object 0 is the group's random-access point,
  which is how LOC/MSF media (one GOP per group) is published. A group that fails part-way is reset
  rather than completed, and the track stays open for the next group. Whether a subscriber learns
  of the reset depends on the relay (see [Subscribing](#subscribing)). Only one write or group may
  be pending per track. The write deadline applies separately to opening a group (including demand),
  each object write, and closing the group. Idle time between operations is unrestricted. Aborting a
  group after it closed cleanly has no effect: the FIN already ended the stream, and a reset after
  complete delivery is ignorable
  ([draft-22 Section 11.3.2](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-11.3.2)).
  Implemented in both SDKs.
- A track writer exposes whether the relay currently demands the track and lets the application
  observe every change, so a state-shaped track such as a catalog can re-send its document on each
  relay subscription.
  Demand observers emit the current state first, include replacement subscriptions (a repeated
  "demanded" value), and finish when the track ends. A closed track reports no demand. Demand is
  the relay's single upstream subscription for the track: the relay shares it across every
  downstream viewer, so additional viewers produce no further notification, and when it ends is
  the relay's choice (moq-relay 0.15 and later cancel it about one round trip after the last viewer
  leaves, and earlier relays held it for about 30 seconds). Demand is therefore neither a viewer
  count nor a liveness signal. A document re-sent on each demanded value reaches the viewers who
  join during one relay subscription from the relay's cache, not as a re-send, so a state-shaped
  track writes only state that is safe to serve from cache and to receive more than once
  ([relay demand](relay-interop.md#relay-demand)). When the first viewer is on another relay, or
  is a moq-lite viewer on any relay, the publisher's relay first subscribes briefly to answer a
  track-info query and then subscribes again, so objects written during the first subscription reach
  no viewer, with or without a
  `SUBSCRIPTION_CHANGED` error. A live publisher cannot rely on its first objects after demand
  begins being delivered ([a viewer on another relay](relay-interop.md#a-viewer-on-another-relay)).
  That is moq-relay 0.17. `main` asks with TRACK_STATUS instead, which the publisher answers (see
  above), and subscribes once ([TRACK_STATUS on moq-relay main](relay-interop.md#track_status-on-moq-relay-main)).
  Implemented in both SDKs.

### One connection that publishes and subscribes

`connectRelay` / `connect_relay` opens one connection that does everything a subscriber connection
does and also publishes. MOQT gives a session no fixed role, and moq-relay serves both directions on
one session when the token grants both: it solicits the session's announces from the token's publish grant
whatever the session sends in SETUP, and routes its subscriptions as for any subscriber.

- **One session.** The connection sends one SETUP. It declares SOLICIT, as a subscriber
  connection does, but not MoQ Active Count: that would oblige the publishing side to count the
  NAMESPACE entries it answers the relay's solicitations with, which it does not do. Its discovery
  therefore loads by the timing rules, as against every deployed moq-relay. The relay's requests to it, the solicitations that carry its announces and the
  SUBSCRIBEs for its tracks, are served by the publishing side; its own requests and the data they
  receive are the subscribing side's. One token covers both, so it must grant every namespace the
  connection publishes and every one it subscribes to.
- **Publications.** `publish(namespace)` announces a namespace and returns its publication, whose
  tracks behave as a dedicated publisher's do (registration, demand, writes, `announced`). The
  connection announces any number of namespaces, each once its first track is registered. A
  namespace published once stays taken on the connection, also after its publication closes.
  Closing a publication ends its tracks, waits for their unacknowledged groups as a publisher's
  `close()` does, and withdraws the namespace (NAMESPACE_DONE). The connection stays open.
- **A lost namespace ends only its publication.** When no solicitation covers a namespace any more,
  its publication ends with `NAMESPACE_ENDED` and the namespace is withdrawn; later writes and
  registrations fail with that error. The connection and its other publications carry on. A
  dedicated publisher ends its whole connection instead.
- **No loopback.** The relay never routes a connection's own announcements back to it. Its namespace
  discovery does not report the namespaces it publishes, and a subscribe to one of its own tracks is
  refused: request error 16 on moq-relay.
- **Shutdown.** `close()` ends every publication's tracks, waits for their groups, retracts every
  announce, then closes the connection and every request on it. In Python it is a coroutine, while
  `RelaySubscriber.close()` returns at once. So a Python `RelaySession` has every `RelaySubscriber`
  method and property but is not a `RelaySubscriber` instance.
- **Supervision.** `connectSupervisedRelay` / `connect_supervised_relay` reconnects and rotates
  such a connection ([supervised relay](#supervised-relay)).

Measured on 2026-11-18 against ord.relay.mux.global, TypeScript SDK on Node over native QUIC
(`ts/scripts/probe-relay-session.mjs`), 3 of 3 runs: two peers each opened one connection, announced
two namespaces with one track each and subscribed to both of the other's tracks, and received all 30
objects on all four. Each peer's discovery reported only the other's two namespaces, and a loopback
subscribe was refused with request error 16. moq-relay 0.17.2's source agrees: the session's
publish and subscribe halves are both derived from the token, and routes announced by a session are
hidden from it.

The Python SDK passed the same check on 2026-11-19 against ord.relay.mux.global over aioquic
(`python/scripts/probe_relay_session.py`, `mise run python:probe:relay-session`), 3 of 3 runs. Each
of the four cross subscriptions received all 30 objects written, then the track's end-of-track
status object. Each peer's discovery reported only the other's two namespaces, and the relay refused
the loopback subscribe with request error 16.

### Stored tracks

A stored track is a track whose objects the application already holds, such as a recording on disk,
and reads back on request: video on demand over MoQ FETCH. It is registered with
`publisher.registerStoredTrack(options)` (`RegisterStoredTrackOptions`), which takes the track name
and properties as `registerTrack` does, the track's Largest Object, whether that is the track's last
object (`endOfTrack`, default true), and `readObjects`, the reader. It returns a `RelayStoredTrack`,
which has no writer: nothing is written to a stored track. TypeScript only; Python follows once the
design settles. The decision is
[ADR 0008](../docs/adr/0008-stored-tracks-serve-fetch-from-an-application-reader.md).

- A publication of a connection that also subscribes (`connectRelay`'s `publish()`) registers stored
  tracks the same way, in its namespace (`publication.registerStoredTrack`), and closing the publication
  closes them.
- Registration sends nothing, and the name is unique on the connection across stored and written
  tracks. Arguments are checked first, as for `registerTrack`: the track properties by the same rules,
  `largestObject` as non-negative safe integers, `endOfTrack` as a boolean and `readObjects` as a
  function.
- `readObjects({ group, startObject, endObject, signal })` returns the objects of one group from
  `startObject` through `endObject` (inclusive; absent means through the end of the group), in
  increasing Object ID order, each with its `objectId`, `payload` and optional `properties`, which are
  checked and copied as a written object's are and sent as they are. An Object ID left out is an object
  that does not exist; an empty array means none in the range exists. `undefined` means the group's
  status is unknown, such as a group a recording missed. `signal` aborts when the answer is no longer
  wanted: the requester cancelled, the track was closed, or the connection ended. The publisher reads
  one group at a time, in the order it sends them, and never twice for one request.
- The relay's SUBSCRIBE is answered with SUBSCRIBE_OK carrying the track properties and
  LARGEST_OBJECT. A fill it asks for
  ([draft-22 Section 3.4](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-3.4))
  is served on a fill fetch stream read from `readObjects`. The subscription delivers no other stored
  object. With `endOfTrack`, each forwarding subscription whose Location filter passes it gets one
  object at the Location right after Largest Object with status End of Track
  ([Section 11.1.1](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-11.1.1)),
  on a subgroup stream of Largest Object's group that is then FINed. moq-relay finishes the group
  its fill delivered only when such a stream arrives; without it the relay never finishes the
  track's last group ([measured](relay-interop.md#stored-tracks-and-fetch-on-0179)). A stream that
  fails to open or to write is tried again, up to three times in all with 100 ms and 200 ms waits
  between, while the subscription still forwards; after that a later REQUEST_UPDATE tries again. The
  subscription stays open until the relay ends it or the track is closed.
- A FETCH ([Section 3.2](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-3.2),
  [Section 9.11](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-9.11)) is
  answered from `readObjects`, on `moqt-22` and `moqt-20` alike. Its range is the Location filter with
  the fetch rules: no filter is `{0, 0}` through Largest Object, an open or later end stops at Largest
  Object, and a relative start counts back from the next group. A range that starts past Largest Object
  gets REQUEST_ERROR `INVALID_RANGE`, Range Filters get `INVALID_FILTER`, and a closed stored track gets
  `DOES_NOT_EXIST`. FETCH_OK carries End Location (the range's end, and for a range that ends with a
  whole group, that group's last object, which is read first; a group with no objects ends at its first
  Location, and one of unknown status fails the FETCH, below), End Of Track when `endOfTrack` is set and End Location is Largest Object, and the track
  properties unless the FETCH set `INCLUDE_PROPERTIES` to 0. A reader failure before FETCH_OK gets
  REQUEST_ERROR `INTERNAL_ERROR`. Then one fetch stream: FETCH_HEADER, every object of the range in the
  FETCH's group order (Ascending by default) and Object ID order, each at the track's Default Publisher
  Priority (`0x0E`, else 128) and in subgroup 0, then a FIN, and a FIN on the request stream.
- Gaps follow [Section 3.2.2](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-3.2.2).
  Objects that do not exist are left out unmarked. An End of Range indicator
  ([Section 11.4.1.2](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-11.4.1.2))
  covers every Location after the last entry written, so unknown status is marked only where nothing
  known comes before it: a range whose every group is unknown is one End of Unknown Range at End
  Location. Anywhere else an unknown group cannot be marked exactly (its last Object ID is unknown, and
  a known group's tail of objects that do not exist has no Location to end a marker at), so the stream
  is reset with `UNKNOWN_OBJECT_STATUS` (0x6) once the objects before it are written, the draft's other
  choice; in Descending order every unknown group is handled that way. A whole end group of unknown
  status leaves End Location unknown, so the FETCH gets REQUEST_ERROR `INTERNAL_ERROR`. A reader that
  rejects, or answers an object outside its request or out of order, or an object the stream cannot
  carry (a payload over 16 MiB), resets the stream with
  `UNKNOWN_OBJECT_STATUS` too: the publisher cannot determine the next object
  ([Section 12.5](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-12.5)).
  For a fill, either reset is the fill's failure signal and the subscription carries on.
- Cancellation follows [Section 3.2.4](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-3.2.4):
  the relay resetting the FETCH's request stream, or stopping either of its streams, resets both with
  `CANCELLED` at once, even while a read is pending, and aborts the read. A subscription's end resets its fill fetch stream with `CANCELLED`.
- `RelayStoredTrack.close()` refuses later requests for the track, ends the relay's subscriptions with
  PUBLISH_DONE `TRACK_ENDED`, and cancels the FETCHes and fills being served. The connection's end,
  and `publisher.close()` (or the publication's `close()`), close every stored track.
- The relay holds what it fetched only while its upstream subscription lives, and gives no access to it
  once the publisher has gone, so a stored track is on offer for as long as its publisher stays
  connected ([measured](relay-interop.md#stored-tracks-and-fetch-on-0179)).
- The generic core does the same one level down: `RegisterTrackOptions.storedObjects`
  (`StoredObjectSource`: `endOfTrack` and `readObjects`, whose objects carry `Uint8Array` payloads and
  key-value properties), with the Largest Object from `getLargestObject`.

### Served namespaces

A served namespace answers the relay's requests beneath a namespace on demand, without registering
each track: a mapper next to a store of recordings announces one namespace and serves any recording by
name, and the relays learn a name only when someone asks for it. It is set up with
`publisher.serveNamespace(options)` (`ServeNamespaceOptions`: `prefix`, `resolve`, `maxTracks`,
`idleTimeoutMs`), which returns a `RelayServedNamespace` (`prefix`, `closed`, `close()`). TypeScript
only, like stored tracks. The decision is
[ADR 0009](../docs/adr/0009-served-namespaces-resolve-stored-tracks-on-demand.md).

- Nothing is sent at the call, and nothing per track is ever announced. The connection's one announce
  covers it: moq-relay 0.17.9 routes a SUBSCRIBE for any namespace beneath an announced one to its
  announcer, in one region and across regions, and refuses one beneath no announced namespace itself
  (request error 16 `unroutable`) ([measured](relay-interop.md#served-namespaces-on-0179)). Like the
  first registered track, the call lets the deferred announce go out.
- A publication of a connection that also subscribes (`connectRelay`'s `publish()`) serves a namespace
  the same way, beneath its own namespace (`publication.serveNamespace`), and closing the publication
  closes it. In the core, an announced namespace goes out once a track is registered in it or a served
  prefix lies at or beneath it.
- `prefix` is a list of namespace fields beneath the publisher's namespace, default `[]` (everything
  beneath it). It is checked as a namespace is, and with the publisher's namespace may hold at most 32
  fields. Two served prefixes on one connection may not overlap, one containing the other: a
  `RangeError`. `resolve` must be a function; `maxTracks` (default 1024) and `idleTimeoutMs` (default
  60000) are integers from 1 and from 0.
- A SUBSCRIBE, FETCH or TRACK_STATUS for a track no registered track answers, whose namespace starts
  with the publisher's namespace and the prefix, is passed to `resolve({ path, track, kind, signal })`:
  `path` is the request's namespace fields after the prefix (empty for the prefix itself), `track` the
  track name, `kind` `subscribe`, `fetch` or `track-status`, and `signal` aborts once nobody can use the
  answer (the served namespace closed, or the connection ended). A registered track at the same name
  always answers instead, even once closed, so registered tracks behave exactly as before.
- `resolve` answers a `StoredTrackDefinition`, what `registerStoredTrack` takes less the track name
  (`trackProperties`, `largestObject`, `endOfTrack`, `readObjects`), checked by the same rules. The
  request, and every later one for that track, is then served exactly as a [stored
  track](#stored-tracks) registered with that definition: SUBSCRIBE_OK, the fill, the End of Track
  object, FETCH and TRACK_STATUS_OK.
- `null` or `undefined` refuses the request with REQUEST_ERROR `DOES_NOT_EXIST` (moq-relay 0.17.9 passes
  it on as request error 16 `not found`), for every kind, FETCH included. A throw, a rejection or a
  definition that fails its checks refuses it with REQUEST_ERROR `INTERNAL_ERROR`, and the connection
  carries on.
- Requests for the same track (namespace and name) that arrive while its `resolve` is pending share
  that one call, and its answer; `kind` is the first request's. A track found is kept: later requests
  for it are served without calling `resolve`. Nothing else is kept, so a `null` answer or a failure is
  asked about again on the next request.
- A kept track is evicted once no request is being served from it (no relay subscription, no FETCH or
  TRACK_STATUS in flight) for `idleTimeoutMs`, and, beyond `maxTracks` kept tracks, the least recently
  used one nobody is served from is evicted at once. A track in use is never evicted, so the bound can
  be exceeded while requests last. An evicted track is resolved again on its next request. Eviction
  sends nothing: it only happens to a track with no subscription.
- moq-relay 0.17.9 keeps each subscription it makes to a stored track open for 30 s, on its own request
  stream, so a served namespace holds every track the relay asked for in the last 30 s whatever
  `maxTracks` says, and the publisher needs that many bidirectional streams of credit: at QUIC's usual
  100, requests stall once about 100 tracks are held, with no error until the subscriber's request
  timeout ([measured](relay-interop.md#the-folder-mapper-at-scale-on-0179)).
  So `serveNamespace` raises the connection's credit itself, with no option: at the call, to at least
  `maxTracks` plus 256, and from then on it doubles the credit whenever the relay has more than half of
  it open, up to 65535. It never lowers a credit the transport already grants. The credit stays QUIC's
  100 on a connection that serves no namespace. A connection that also subscribes (`connectRelay`)
  raises it the same way, on its one transport. This needs a transport that can raise the credit during
  the session (`raiseIncomingBidirectionalStreamLimit`, [TA-29](transport-adapter.md#streams)):
  `@caprid/relay-quic` can. QMux over WebSocket (`@caprid/relay-websocket`) cannot: `@moq/qmux` 0.3.3
  grants 100, fixed when the session is created, so a publisher serving a namespace over WebSocket still
  stalls once the relay holds about 100 of its tracks. A browser's WebTransport cannot raise it either,
  so a browser publisher keeps the browser's own limit.
- The relay's bindings of a served track are not reported to registered tracks' writers, and its name
  may repeat a registered track's name at another namespace.
- `RelayServedNamespace.close()` stops serving: later requests beneath the prefix are refused as for a
  namespace the publisher does not serve (SUBSCRIBE and TRACK_STATUS `DOES_NOT_EXIST`, FETCH
  `NOT_SUPPORTED`) unless a registered track answers them, pending `resolve` signals abort and their
  requests get `DOES_NOT_EXIST`, and every kept track is closed as `RelayStoredTrack.close()` closes a
  stored track. A new prefix may then overlap it. The connection's end, and `publisher.close()`, close
  every served namespace.
- The generic core does the same one level down: `MoqtPublishSession.serveNamespace`
  (`ServeNamespaceOptions`: `trackNamespacePrefix`, the full namespace prefix, and `resolve` answering
  `StoredTrackDefinition` with `largestObject` (`undefined` for a track with nothing published) and
  `storedObjects`), which returns `ServedNamespace` (`close()`).

### Delivery timeouts

[Draft-22 Section 5.2](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-5.2) gives each group two delivery timeouts, in milliseconds:
SUBGROUP_DELIVERY_TIMEOUT (`0x06`) bounds how long a group's FIN may wait for acknowledgment, and
OBJECT_DELIVERY_TIMEOUT (`0x02`) bounds how old an object may be when it reaches the transport.
There are no options for them: an application sets the publisher's values with the track and object
properties it already passes.

- **The value.** Each group's value is fixed just before its stream opens, after any wait for
  settling room. For a group opened without its first object, the publisher's side is fixed when
  that object is written. The publisher's is the property on the group's first object when present,
  and the track property otherwise. On any later object the property is ignored. The subscriber's is the
  parameter on the relay subscription's SUBSCRIBE, as updated by any REQUEST_UPDATE so far. When
  both are non-zero the smaller applies, and otherwise the non-zero one. A value of 0 means no timeout. A value
  above 2147483647 ms is clamped to that bound, and registration refuses neither 0 nor a clamped
  value. Both types are even, so their values are integers: the [Arguments](#arguments) table
  already refuses bytes there. A REQUEST_UPDATE carrying either parameter is acknowledged with
  REQUEST_OK, and the new value applies to groups whose stream opens after it. Groups already open
  or settling keep theirs.
- **The subgroup timeout** starts when the group's FIN is handed to the transport, the moment its
  operation completes and it becomes a settling group. If the relay has not acknowledged the FIN
  when it expires, the stream is reset with `DELIVERY_TIMEOUT` (0x2), as Section 5.2 requires before
  the stream reaches "all data committed". Nothing is reported to the track: the group leaves the
  settling set like any other late failure and frees its place under the 64-group limit. The timer
  belongs to the group, so it keeps running through a relay subscription change or end and through
  the track's PUBLISH_DONE. Only the connection's end stops it.
- **The object timeout** counts from the call that hands the object over (`write()`, `openGroup()`
  / `open_group()` given the group's first object, or the group's `write()`) to the moment the
  transport takes the object, so waiting for demand, for settling room, for the stream and behind
  the group's earlier bytes all count. Section 5.2 starts the clock when the application provides
  the object, so a bare `openGroup()` has none to time: only the write deadline bounds its wait for
  demand, settling room and the stream. Opening a group with its first object (`payload`, with
  optional `properties`) puts that wait on the object's clock, and its `0x02` property is known
  before the stream opens. The call returns once the transport takes the object, with
  `objectCount` / `object_count` at 1, or fails like a `write()` and returns no group. Properties without a payload are a
  TypeError. The age is checked again
  just before the object is handed over, as Section 5.2 requires. Until the group's value is fixed
  only the publisher's value times the wait. An object already older than the fixed value fails
  then, before any stream opens. When it expires the operation fails with `DELIVERY_TIMEOUT`
  in its current phase, and a stream already open is reset with code 0x2. In a group the whole
  group is reset and its later writes fail with the same error. No stream is opened again for it
  (Section 5.2: SHOULD NOT). The track stays open and the next write uses a new group ID, as after
  any interruption. The object timeout runs alongside the write deadline: whichever expires first
  fails the write, with `DELIVERY_TIMEOUT` or `WRITE_TIMEOUT`. Once the transport has taken an
  object, its bytes cannot be timed out. In TypeScript the transport has taken an object when its
  stream write resolves, so an object queued behind stream flow control is still timed. In Python,
  when the stream write returns, once aioquic has transmitted the bytes.
- **On moq-relay 0.15.8, 0.17.0 and 0.17.5** (and 0.17.7, read in source) neither value has any
  effect beyond the publisher.
  A subscriber's values are sent on SUBSCRIBE as `parameters.objectDeliveryTimeout` /
  `subgroupDeliveryTimeout` (`object_delivery_timeout` / `subgroup_delivery_timeout`) and the relay
  drops nothing for them: measured on 0.17.5, a listener with a 100 ms timeout behind a link too
  slow for the track received every group, up to 11 s late
  ([relay-interop.md](relay-interop.md#voice-delivery-on-0175-deadlines-fetch-and-group-order)). A
  late listener's remedies are the sequencer's late drop and catch-up
  ([media subscribing](#media-subscribing)). The relay
  never sends either parameter upstream: its SUBSCRIBE carries only `0x10`, `0x20`, `0x21`, `0x22`
  and `0x23`, plus `0x35` only to opt out of properties, which the relay never does
  ([subscribe.rs](https://github.com/moq-dev/moq/blob/cd59d15b07c2c2c8a5bfa8a2e82b3bbc24e82a76/rs/moq-net/src/ietf/subscribe.rs#L187-L199)), its REQUEST_UPDATE only `0x10`, `0x20` and `0x21`,
  and it states that it never negotiates the Section 5.2 parameter ([error.rs](https://github.com/moq-dev/moq/blob/cd59d15b07c2c2c8a5bfa8a2e82b3bbc24e82a76/rs/moq-net/src/ietf/error.rs#L85)).
  It drops both track properties and the `0x02` object property, and reads an object's `0x06` as a
  Timestamp ([Relay property handling](#relay-property-handling)), so a first-object `0x06` reaches
  viewers as a Timestamp. In production the publisher's own values are therefore the only ones that
  apply, and a track property is the safer way to set the subgroup timeout. The reverse also holds:
  a publisher that still sends timestamps as `0x06` (the draft-ietf-moq-loc-03 id) now gives each
  group a subgroup timeout equal to its first object's timestamp. Applications must not send a
  timestamp as `0x06`. LOC Timestamp is `0x10`.
- **Defaults** belong to the media tier, not the write slot: `registerTrack` sets none, and
  [media publishing](#media-publishing) gives media tracks a subgroup timeout.

Implemented in both SDKs.

### Send order

The TypeScript publisher opens every data stream of a track that declares a Default Publisher
Priority (`0x0E`) with a send order of `-1 - p`, for the first integer `p` among its track
properties: from -1 for priority 0 down to -256 for 255. A transport adapter takes it as
`createUnidirectionalStream({ sendOrder })` ([TA-28](transport-adapter.md#streams)), where a
higher value goes first and every other stream has 0.

- Under a congested uplink the publisher's own transport then sends a more urgent track's bytes
  first: with the media defaults, audio (-17) ahead of video (-97). Without it, the audio streams
  share the uplink with the video streams that have bytes queued, and wait behind them before the
  relay sees them.
- Draft-22's lower-is-more-urgent priority (§5.1) is turned around into WebTransport's
  higher-first order, and kept below 0, because the control and request streams have 0: a
  backlogged track never holds up SUBSCRIBE_OK, PUBLISH_DONE or a request.
- A track without the property gets no send order, so its streams share 0 with the control streams
  and go ahead of every track that declares a priority. A catalog or a media timeline registered
  without one reaches a joining viewer ahead of the media it describes.
- Every stream of a track has the same send order, so the mapping prefers no group of a track over
  another. The transport decides how equal streams share the uplink, and a later group's stream can
  still finish first.
- Three transports apply it ([TA-28](transport-adapter.md#streams)): Firefox's `WebTransport` from
  155, `@caprid/relay-websocket`, whose QMux scheduler sends highest first and round-robin among
  equals, and `@caprid/relay-quic`, as quinn's stream priority. Chromium's does not: Chromium 153 has no
  `WebTransportSendStream` and drops the option, so a Chromium publisher sends as before. The
  Python SDK sets none: aioquic has no stream priorities.
- It orders only what the publisher still holds. A backlog already in the network, in a deep
  bottleneck queue, delays audio and video alike. What the relay sends each viewer is ordered by the
  viewer's subscriber priority.
- Over QMux on WebSocket that is most of the backlog. `@moq/qmux` hands the socket bytes whenever
  less than 64 KiB is waiting on it, and the browser's TCP send buffer below takes as much as the
  kernel allows, first in, first out. A browser cannot bound that buffer, as the Rust QMux in
  moq-dev/moq does with `TCP_NOTSENT_LOWAT`, so on an uplink that video fills, audio waits behind
  seconds of video.
  Measured on 2026-12-09 with `ts/scripts/websocket-audio` (`mise run ts:bench:websocket-audio`,
  `WS_AUDIO_NETNS`): Chromium 153 published audio and 30 fps video (a 10-delta keyframe every 2 s)
  through the SDK's frame writers over real TCP to an in-memory relay 40 ms away (a 40 ms round
  trip, the floor of every audio figure):

  | uplink | video | audio p50 | p95 | max | audio writes over 100 ms |
  | --- | --- | --- | --- | --- | --- |
  | no cap | 1.5 Mbit/s | 41 ms | 42 ms | 211 ms | 0 of 9,001 |
  | 2 Mbit/s | 1.5 Mbit/s | 66 ms | 338 ms | 457 ms | 0 of 3,001 |
  | 1 Mbit/s | 1.5 / 0.4 Mbit/s, 15 s each | 2.1 s | 4.2 s | 4.6 s | 1,056 of 4,501 |
  | 700 kbit/s | 1.5 Mbit/s | 5.5 s | 6.6 s | 7.1 s | 1,991 of 2,958 |

  At 700 kbit/s the browser's TCP stack held 250–430 kB the relay had not read, and a 16 KiB
  `@moq/qmux` send buffer instead of 64 KiB moved audio by 0.4 s (p50 5.1 s). On the 1 Mbit/s
  link audio was 0.6 s late a second after the step up to 1.5 Mbit/s, 4 s late nine seconds in,
  and back to 41 ms seven seconds after the step down. A 3 s outage of a 3 Mbit/s uplink stopped
  audio for 5 s and left it 6.6 s late.
- Measured on 2026-10-20 with `ts/scripts/probe-send-order.mjs`: a Firefox 155 page published
  50 fps audio (160-byte frames, one group per frame) and about 1 Mbit/s of 30 fps video (a 40 kB
  keyframe each second) to sjc through an uplink capped at 800 kbit/s, and a subscriber on a clean
  path timed the audio from capture to arrival. "Off" is the same publisher with the send
  order stripped from every stream:

  | uplink queue | send order | runs | audio p50 | p95 | p99 | max |
  | --- | --- | --- | --- | --- | --- | --- |
  | none (no cap) | on | 1 | 51 ms | 52 ms | 53 ms | 54 ms |
  | 50 ms | on | 3 | 89 ms | 105–106 ms | 108–109 ms | 110–115 ms |
  | 50 ms | off | 4 | 120–125 ms | 207–229 ms | 264–302 ms | 326–444 ms |
  | 300 ms | on | 1 | 328 ms | 354 ms | 359 ms | 361 ms |
  | 300 ms | off | 1 | 352 ms | 463 ms | 655 ms | 923 ms |

  A fifth run without it, on the 50 ms queue, delivered no audio at all: every audio group waited
  out its 500 ms subgroup timeout behind video. With the order turned around (video first), no audio
  arrived either, which shows Firefox schedules by it. In Chromium 153 on, off and turned around
  measured the same (audio p50 119–121 ms on the 50 ms queue). Video arrived alike either way.

### Write phases and interruptions

Every write and every open group is one operation occupying the track's write slot (see
`CONTEXT.md`). The operation records its phase before each step, and this table is the shared test
list both SDKs implement: what the caller sees, what reaches the wire, and what state the track is
left in. The Source column separates what the protocol rules from SDK policy. Section numbers refer
to [draft-ietf-moq-transport-22](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html)
unless stated otherwise.

| Phase | Interruption | Reported to the caller | Wire effect | Track afterwards | Source |
| --- | --- | --- | --- | --- | --- |
| waiting-for-demand | write deadline expires | `WRITE_TIMEOUT`, or `NAMESPACE_NOT_SOLICITED` when solicitations arrived but none covers the namespace; phase `waiting-for-demand` | nothing sent | open; the next write waits for demand again | SDK policy: the protocol has no timer for awaiting a subscription (§15.6 only warns of idle timeout) |
| waiting-for-demand | the operation starts with no demand, on a connection whose token grants no publishing | `NAMESPACE_NOT_SOLICITED` at once, phase `waiting-for-demand` | nothing sent | open; every later write that would wait for demand fails the same way | SDK policy: a session's grant cannot change, so no solicitation will come ([publishing](#publishing)) |
| waiting-for-demand | object timeout expires: the publisher's value, the only one that applies before the group's value is fixed | `DELIVERY_TIMEOUT`, phase `waiting-for-demand` | nothing sent | open; the next write waits for demand again | §5.2: an object's age counts from when the application provided it, and is checked before it reaches the transport |
| waiting-for-demand | relay subscription ends while waiting | the wait continues until the deadline | nothing sent | open | SDK policy |
| waiting-for-demand | caller cancels | the caller's reason, unwrapped; phase `waiting-for-demand` | nothing sent | open | SDK policy |
| waiting-for-demand | track closed | `CLOSED`, phase `waiting-for-demand` | nothing sent | ended | SDK policy |
| waiting-for-demand | connection ends | the connection's own error (phase `connection`), or `CLOSED` after a clean shutdown | nothing sent | ended | §6.6: streams and subscriptions end with the session |
| opening-stream | write deadline expires or caller cancels | `WRITE_TIMEOUT` or the caller's reason; phase `opening-stream` | a stream that opens after the failure is reset before any object is written, code `DELIVERY_TIMEOUT` (0x2) or `CANCELLED` (0x1); its header may precede the reset (RESET_STREAM_AT) | open; the next write uses a new group ID | §11.3.2: a stream closed before all objects are delivered MUST be reset, and the reset SHOULD include the header; the deadline itself is SDK policy |
| opening-stream | object timeout expires, while waiting for settling room or for the stream, or the object is already older than the value fixed just before the stream opens | `DELIVERY_TIMEOUT`, phase `opening-stream` | no stream opens, or a stream that opens after the failure is reset before any object is written, code `DELIVERY_TIMEOUT` (0x2) | open; the next write uses a new group ID | §5.2 MUST reset with `DELIVERY_TIMEOUT`; §11.3.2 |
| writing | object timeout expires before the transport takes the object | `DELIVERY_TIMEOUT`, phase `writing`; a group's earlier objects may have been delivered. Never `closing`: the object is with the transport by then | stream reset, code `DELIVERY_TIMEOUT` (0x2); the group's later writes and `close()` fail with the same error, and no stream is opened again for it | open; the next write uses a new group ID | §5.2: MUST reset with `DELIVERY_TIMEOUT`, SHOULD NOT open a new stream for the subgroup |
| writing, closing | write deadline expires | `WRITE_TIMEOUT`, phase `writing` or `closing`; object bytes may have been delivered, and `closing` can fail after all of them were. In TypeScript `closing` can only fail before the FIN is handed to the transport; Python's `closing` can still wait on transport backpressure | stream reset, code `DELIVERY_TIMEOUT` (0x2) | open; the next write uses a new group ID | §11.3.2 MUST reset; §5.2 and §16.11.4 for the code; the deadline is SDK policy |
| opening-stream, writing, closing | caller cancels (AbortSignal, task cancellation, or `group.abort()`) | the caller's reason unwrapped, or `CLOSED` when `abort()` gave none; the current phase | stream reset, code `CANCELLED` (0x1) | open | §11.3.2 MUST reset; code choice is SDK policy (§12.5 SHOULD be relevant) |
| opening-stream, writing, closing | the transport refuses the stream or fails a write, other than the relay stopping the operation's own stream | `TRANSPORT_ERROR` with the cause preserved; the current phase | stream reset, code `INTERNAL_ERROR` (0x0), when a stream exists | open | SDK policy |
| opening-stream, writing, closing | relay subscription replaced or ended, or the relay stopped the operation's stream (STOP_SENDING, §11.3.2) | `SUBSCRIPTION_CHANGED`; the current phase; after a stop the transport error is kept as the cause. The same code whichever of the stop and the subscription change arrives first, and nothing further is reported for the operation | stream reset, code `CANCELLED` (0x1); after a stop the QUIC stack has already answered with its own RESET_STREAM (RFC 9000 §3.5) | open; the next write waits for new demand only if the relay subscription ended, and proceeds at once while it is still live | §3.1.2: the publisher MUST reset open streams of a cancelled subscription; §11.3.2: a subscriber MAY stop a subgroup stream whose group is no longer of interest, which does not by itself end the subscription; treating a new SUBSCRIBE as a replacement rather than a concurrent subscription is SDK policy (§3.1, ADR-0001) |
| opening-stream, writing, closing | track closed | `CLOSED`; the current phase | stream reset, code `CANCELLED` (0x1) | ended | §9.9: every stream is closed or reset before the track ends |
| opening-stream, writing, closing | connection ends | the connection's own error (phase `connection`), or `CLOSED` | streams end with the session; a reset that is still sent carries `SESSION_CLOSED` (0x3), or `GOING_AWAY` (0x4) after GOAWAY | ended | §12.2; §16.11.4 for the codes |
| none: refused before an operation starts | a write or group on a track that already ended, or a write on a group already closed with its FIN | `CLOSED`, phase `waiting-for-demand` | nothing sent | unchanged | SDK policy: the phase that means nothing was sent |
| any | a second write or group is started | `WRITE_PENDING`, phase `writing`; the active operation is unaffected | nothing sent | unchanged | SDK policy: one pending operation per track |
| after the FIN is handed over (settling group) | subgroup timeout expires before the relay acknowledges the FIN | nothing; the operation had completed | stream reset, code `DELIVERY_TIMEOUT` (0x2); the group leaves the settling set | open, whether or not the subscription or the track has ended since | §5.2: MUST reset the stream when the timer expires before all data is acknowledged |
| after a clean group close | `abort()` | nothing; `closed` stays true and a repeated `close()` returns | nothing sent | open | §11.3.2: a reset after all data and the FIN is ignorable |

A failed group's ID is never reused, which is stricter than §2.2 (a subgroup may resume on a new
stream after a premature reset). Group IDs increase monotonically and object IDs start at 0 within a
group (draft-ietf-moq-msf-01 §6). A group may end without an `END_OF_GROUP` marker (§12.1). There
is no automatic retry, and the application chooses the next random-access point after a failure.
MSF and LOC say nothing about an abandoned group. Implemented in both SDKs.

### Relay property handling

These are deployment observations, separate from the SDK guarantees above. Tests against
production moq-relay 0.15.8 on 2026-09-28 (3 of 3 runs identical) found the following, and the
same matrix was identical on production 0.17.0 on 2026-10-05. moq-relay 0.17.5 and earlier strip
object properties: the relay stores each object as its size and a timestamp only, so no other
object property can survive it (a cluster interop run through 0.17.5 also delivered only `0x10`). This
is fixed upstream in [moq-dev/moq#5494](https://github.com/moq-dev/moq/pull/5494), which keeps
object properties through the relay, but no release has it yet.

- Of the object properties, only Timestamp (`0x10`) reaches a subscriber. The relay also reads
  `0x06`, the Timestamp id of draft-ietf-moq-loc-03, as a Timestamp and forwards it as `0x10`.
  Every other object property tested was dropped, even- and odd-typed alike: Timescale (`0x08`),
  Video Config (`0x0D`), `0x02`, `0x04`, `0x05`, `0x0B`, and `0x40` to `0x43`. Object payloads and
  IDs were preserved.
- Timestamps are rescaled to microseconds using the declared Timescale: with track Timescale 90000,
  a Timestamp of 123456 arrives as 1371733. An object-level Timescale takes precedence over the
  track's. With Timescale 1,000,000 a supplied Timestamp passes through unchanged.
- A track without a declared Timescale gets relay-clock timestamps on every object, replacing any
  Timestamp the publisher supplied. So does an object without a Timestamp on a declared track.
  This departs from LOC, which defines a Timestamp without a Timescale as wall-clock microseconds
  since the Unix epoch. Such a stamp from a publisher does not survive this relay.
- `SUBSCRIBE_OK` carries the relay's own track properties for every track: Timescale (`0x08`) =
  1,000,000, Default Publisher Priority (`0x0E`) = 128, and Default Publisher Group Order (`0x22`,
  decimal 34) = 2 (descending). A publisher's own `0x0E` passes through, its `0x22` is replaced
  with 2, and its other track properties (for example `0x0D`, `0x40`, `0x41`) are dropped.
- A track registered with a Default Publisher Priority (`0x0E`) above 255 or a Default Publisher
  Group Order (`0x22`) other than 1 or 2 makes the relay refuse **every** subscribe to it with
  REQUEST_ERROR 18 `invalid value`. The publisher gets no error. Its writes time out waiting for
  demand. Draft-22 rules both values out (§10.4, §10.5), so the SDKs refuse them at registration.
- **On 0.17.0**, a track registered with more than 64 track properties makes the relay refuse
  **every** subscribe to it with REQUEST_ERROR 18 `too many` (`MAX_PROPERTIES`, an implementation
  limit), again with no error to the publisher. The relay accepts 64 pairs, or one byte value filling the
  rest of a maximal `SUBSCRIBE_OK`. The SDKs refuse such a track at registration
  (`relay.limits.maxTrackProperties`).
- **From 0.17.0**, an object whose property block is larger than 64 KiB (65,536 bytes) is dropped
  by the relay: it stops that stream, and the subscriber sees a gap with no reset, while the
  publisher's write succeeds. The SDKs refuse such a write (`relay.limits.maxObjectPropertiesBytes`; upstream `434ab81f5`, an
  implementation limit rather than a draft one).
- **On 0.17.0**, a subscription with `INCLUDE_PROPERTIES` = 0 gets an empty track property list in
  `SUBSCRIBE_OK` and objects with no properties at all, Timestamp included
  ([publisher.rs](https://github.com/moq-dev/moq/blob/cd59d15b07c2c2c8a5bfa8a2e82b3bbc24e82a76/rs/moq-net/src/ietf/publisher.rs#L683-L695)).

This is not an exhaustive registry compatibility test or a promise about future relay versions.
Compared with the 0.14.17 and 0.15.1 observations, the `0x0E` in `SUBSCRIBE_OK` and the
invalid-value refusal are new.

For publisher-defined media timing, declare a track timescale and put timestamps in that unit on
objects. To sync a broadcast's tracks, stamp them all from one clock. That convention, and the
player's playout clock, are in
[media-layer.md, Shared timeline and playout clock](media-layer.md#shared-timeline-and-playout-clock). Interpret received timestamps using the received track timescale. A timestamp's presence
alone does not establish that the publisher supplied it. Do not treat a relay-generated timestamp
as the application's event time or a synchronized wall clock. Put application metadata that must
arrive intact in the payload (or a separate metadata track's payload). For the Video.js media
example, codec configuration is also carried in the catalog's `initDataList`, so decoding does not
depend on Video Config object-property forwarding.

Evidence and protocol naming: at
moq-relay 0.15.8, the relay's
[track property implementation](https://github.com/moq-dev/moq/blob/b00be0ffc3734addcdd5e6ad4b348ae055e70957/rs/moq-net/src/ietf/properties.rs),
[SUBSCRIBE_OK track properties](https://github.com/moq-dev/moq/blob/b00be0ffc3734addcdd5e6ad4b348ae055e70957/rs/moq-net/src/ietf/publisher.rs#L575-L587)
and [frame model](https://github.com/moq-dev/moq/blob/b00be0ffc3734addcdd5e6ad4b348ae055e70957/rs/moq-net/src/model/frame.rs).

### Typed properties

The raw `{type, value}` pair (`PublishProperty` / `KeyValuePair` in TypeScript, `KeyValuePair` in Python) stays
accepted everywhere. Next to it, both SDKs build and read properties by the form a type requires, so a caller names
the form once instead of narrowing a `number | bytes` value by hand.

- **Constructors.** `prop.int(type, value)` / `prop_int(type, value)` builds an integer property and
  `prop.bytes(type, value)` / `prop_bytes(type, value)` a byte property, copying the bytes. Each refuses a type of the
  other parity with a `TypeError` that names the other constructor, and checks the value as the
  [Arguments](#arguments) Properties row does, at once. Both return a `KeyValuePair`, which a track's or an object's
  property list accepts as is.
- **Readers.** `intProperty(properties, type)` / `int_property(properties, type)` returns the first integer value of
  `type`, and `bytesProperty` / `bytes_property` the first byte value; each returns nothing when there is none. A pair
  whose value has the other form, which only a hand-built pair can hold, is skipped (a Python `bool` is not an
  integer). They live in the core next to `KeyValuePair` and the product packages re-export them.
  `publisherPriorityOf(properties)` / `publisher_priority_of(properties)` reads Default Publisher Priority (`0x0E`).
- **Constants.** `DEFAULT_PUBLISHER_PRIORITY` (`0x0E`), `OBJECT_DELIVERY_TIMEOUT` (`0x02`) and
  `SUBGROUP_DELIVERY_TIMEOUT` (`0x06`) are exported under the same names in both SDKs. The LOC ids stay in the media
  package ([Media helpers](#media-helpers)).

## Text and JSON helpers

- Both product SDKs provide opt-in text and JSON writes on track and group writers and standalone
  readers for received objects. The protocol core remains payload-agnostic.
- Each helper encodes or decodes one complete UTF-8 object. Text readers preserve a leading U+FEFF
  and reject malformed UTF-8. JSON readers additionally reject invalid JSON, including non-standard
  `NaN` and `Infinity` tokens. Empty text is valid, but an empty payload is not JSON.
- Writes delegate to the byte writer, retaining its options, metadata, grouping, demand,
  concurrency, cancellation, deadlines, and size limit (measured in encoded bytes). Serialization
  failures occur before starting a write and leave the writer usable.
- JSON uses the language's standard serializer and parser, with no schema validation or automatic
  content-type properties. Unsupported values fail locally, including, at any depth, a number that
  is not finite, a `Map` or `Set` in JavaScript, and a `set` in Python. JavaScript also rejects top-level
  values for which `JSON.stringify` returns undefined. Runtime-specific number, Unicode, and
  serialization conversion rules are documented in each SDK's README. This is not canonical JSON.
- Readers do not mutate payloads or metadata. Decode failures propagate to the caller. Applications
  catch them inside object callbacks when they want to skip malformed objects.

## Typed tracks

A typed track (`defineTrack` / `define_track`) is a track name with the codec its payloads use. Both SDKs accept one
wherever a track name goes on a live track, and the value type then follows the track from the writer to the
handlers. Every track name and bytes form stays as it is. See [vocabulary](vocabulary.md#typed-tracks-definetrack-typedtrack-payloadcodec-writevalue-onvalue)
for the names.

- **Definition.** `defineTrack(name, codec)` checks the name as a track name and the codec for `encode` and `decode`
  functions (a `TypeError` otherwise). A typed track names a track, never a namespace. It registers and subscribes
  under its name, so a subscriber may read a typed track by name and a typed subscriber may read a track written as
  bytes: the codec is a convention between the two ends, never sent.
- **JSON codec.** `jsonCodec(parse?)` / `json_codec(parse=None)` encodes as the JSON write helper does and decodes as
  the JSON reader does, then passes the parsed value through `parse`, whose throw refuses the payload. Without `parse`
  values are untyped (`unknown` / `Any`). Python's encoder also writes a pydantic model as its JSON-mode dump and a
  dataclass as its fields, so `json_codec(Model.model_validate)` can encode the values it decodes; JavaScript's
  `JSON.stringify` already serializes objects.
- **Writing.** Where a typed track is registered (`registerTrack` on a publisher, a publication, a supervised publisher
  or a supervised relay's publication), the writer also has `writeValue` / `write_value`, and so do its open groups.
  It encodes with the codec, then writes as `write()` does, with the same options and semantics. An encode failure
  fails the call before anything is sent and leaves the writer usable.
- **Reading.** A typed track's subscription, switchable subscription or want takes handlers with `onValue` /
  `on_value` and `onDecodeError` / `on_decode_error`.
  - `onObject` still receives every object, first. Then a normal object's payload is decoded and `onValue` receives
    the value and the object (and, on a switchable subscription, the active track name).
  - A status-only object (an end of group or track) carries no value: it is never decoded and reaches no value
    callback.
  - A payload the codec refuses goes to `onDecodeError` with the error and the object, or, without one, is logged
    (`console.error`; a warning on the `caprid_relay` logger). The object is skipped and the subscription carries on.
  - Both callbacks follow the [synchronous callback policy](#synchronous-callback-policy).
  - Value callbacks with a track name are a `TypeError` at the call.
  - Fill objects, `subscribeEvents` / `subscribe_events` events and anything else that hands over raw objects are
    read with `TypedTrack.read(object)`, which decodes a normal object and refuses a status-only one with a
    `TypeError`.
- **Readers and services.** The [latest-value reader](#latest-value-reading) takes a `codec`; the
  [document service](#media-publishing) on a typed track's writer takes values (`TypedDocumentService`): `update`
  encodes at once, an encode failure leaves the current value in place, and `value` is the latest value beside
  `document`, its bytes.
- **Types.** Writer, handlers, reader and service infer the value type from the typed track or codec: a value of
  another type is a compile-time error in TypeScript and a ty diagnostic in Python. In TypeScript, value callbacks
  on a track name do not compile either. Code that implements these interfaces itself (a test double for a
  publisher or a subscriber) must accept the typed forms too; the SDK's own helpers that take such an object
  (`createReplaceableTrack`, the presence helpers, `followDiagnostics`) need only the track name forms.

## Media helpers

The optional `@caprid/moq-media` / `moq-media` packages implement pure format helpers. Raw Relay
writers keep their existing byte/group behavior. No automatic media packaging is added to them.
The media pins in `protocol.json` and exact bytes and parsed values in `vectors/media.json` apply
to both languages.

- LOC track properties declare a timescale (default 1,000,000). Object properties carry Timestamp
  (0x10), Timescale (0x08), and explicitly supplied Video Config (0x0D) / Audio Config (0x0F).
  Callers supply configs only on keyframes. Timestamps arrive in microseconds. Other timescales
  round to the nearest integer tick, ties upward. Inputs and the resulting tick count must be
  nonnegative safe integers (at most 2^53−1). The timescale must be positive.
- The LOC timestamp reader (`locTimestampUs` / `loc_timestamp_us`) returns an object's
  Timestamp (0x10) in microseconds, or nothing when the object has no Timestamp that is a
  nonnegative safe integer. It scales by the first Timescale that is a positive safe integer,
  looking at the object's Timescale (0x08), then the track properties' (as `SUBSCRIBE_OK` carries
  them), and skipping any other value. It never reads the catalog's `timescale`: msf-01 §5.2.21
  does not tie that field to the LOC Timestamp. The result is
  `round(value × 1,000,000 / timescale)`, ties upward. With no Timescale it is the value itself,
  LOC's wall-clock microseconds. A result past 2^53−1 reads as nothing. Pinned by `vectors/media.json`
  `locTimestamps`.
- The LOC property readers return the first usable value of their id: `locTimescale` / `loc_timescale` the first
  Timescale (0x08) that is a positive safe integer, from one property list (an object's or a track's), and
  `locVideoConfig` / `loc_video_config` the Video Config (0x0D) bytes. Each returns nothing when there is none.
- The independent MSF catalog is compact UTF-8 JSON with `version: "draft-01"` and explicit
  per-track namespace, LOC packaging, and live status. It omits `isComplete`: msf-01 §5.1.3 forbids
  the field while false and forbids removing it once added. Absent optional fields are
  omitted, as is empty init data. Catalog strings must be valid Unicode, with no lone surrogates.
  Entries are ordered `video`, `audio`, the `media` list in caller order, the media timeline, then
  data in caller order. Init-data entries have
  `<track-name>-init` IDs and inline base64 data. Numbers must be finite. Integral values must be safe integers and have no decimal suffix.
  Fractional values use ECMAScript JSON number spelling, including its exponent threshold.
- The end-of-broadcast catalog (`buildMsfEndCatalog` / `build_msf_end_catalog`) is msf-01 §11.3's
  final document: `version`, the optional `generatedAt`, `isComplete: true`, and an empty `tracks`
  array, encoded by the same rules. A publisher sends it only when a broadcast ends on purpose,
  after every media track has ended (closing a track sends PUBLISH_DONE Track Ended), and never on
  a crash or a lost connection.
- `avc1` and `avc3` video entries require non-empty init data: the builder rejects one without it
  rather than leave the track out of the catalog. Build the catalog once the encoder or demuxer has
  produced the avcC. The codec suffix comes from the record's profile/constraints/level. The `avc1`/`avc3` prefix is retained.
  Header inspection rejects truncated/wrong-version headers. It does not decode SPS semantics.
- Audio defaults to Opus. Opus always declares 48,000 Hz and defaults to channel configuration
  `"2"`. Any other audio codec, such as AAC (`mp4a.40.2`), has no defaults: the builder rejects an
  entry without its sample rate and channel configuration, since Opus's would misconfigure its
  decoder. In TypeScript the type requires both too; in Python `AudioTrackInfo` raises on
  construction. Video and audio
  entries carry `label` (msf-01 §5.2.10) when the caller gives one, which must be a string, `renderGroup` (§5.2.11), 1
  unless the caller names another, and `altGroup` (§5.2.12) when the caller names one. The reader returns a track's
  `label` as declared when it is a string. Both group numbers must be non-negative safe integers, and the members of
  an alternate group must share a role and a render group ([media-layer.md](media-layer.md#several-media-tracks)). No target latency or buffer is set. Data entries have only name and optional role beyond the
  common fields, and reject the media roles `video`,
  `signlanguage`, `audio`, `audiodescription`, `caption`, and `subtitle`. Track names must be
  non-empty and unique.
- Video entries carry the custom fields `rotation` (clockwise degrees: 90, 180 or 270) and `flip`
  (`true`: mirror horizontally after the turn), WebCodecs' `VideoDecoderConfig` fields, when the
  caller gives them, and leave them out at 0 and `false` ([media-layer.md](media-layer.md#video-orientation),
  issue #416). The builder refuses any other rotation and a non-boolean flip. TypeScript only so
  far: Python's builder cannot write them yet.
- Namespace inputs are sequences of fields, never bare strings. Catalog namespace fields must be
  non-empty and cannot contain `/`: the supported Video.js
  catalog dialect joins/splits namespace fields using that separator. Source URL components
  support arbitrary valid UTF-8 and escape every byte outside `[A-Za-z0-9_]` as lowercase `.xx`.
  Source composition accepts explicit `https://` or `moqt://` URLs without a fragment or credentials,
  preserves authority/path/query, supplies `/` for an absent path, defaults to the `catalog` track,
  and percent-escapes an optional `c4m` token using RFC 3986 unreserved characters.
- Python H.264 helpers accept three- or four-byte Annex B start codes, omit Annex B padding zeros,
  extract SPS/PPS, construct a four-byte-length avcC, and convert access units to four-byte NAL
  lengths. SPS/PPS/AUD are dropped by default. Retaining them is an explicit option. avcC creation
  rejects missing/wrong-kind parameter sets, more than 31 SPS or 255 PPS, and NALs over 65,535 bytes.
  Construction supports Baseline, Main, and Extended profiles (66, 77, 88). Other profiles are
  rejected until their SPS-derived chroma/bit-depth extension fields are implemented. Encoder-generated
  avcC records of other profiles can still be passed to the catalog builder. The extension requirement
  is reflected in [FFmpeg's avcC writer](https://patches.ffmpeg.org/doxygen/4.4/avc_8c_source.html).
- The avcC codec string refuses a `level_idc` that ITU-T H.264 Table A-1 does not define (anything
  but 9, 10–13, 20–22, 30–32, 40–42, 50–52 and 60–62), since no decoder accepts it. Chrome on macOS
  writes `level_idc` 1 for small renditions. `correctAvcLevel` / `correct_avc_level` replace such a
  level, in the avcC header and the level byte of each SPS in it, with the lowest Table A-1 level
  whose MaxFS, MaxMBPS and per-dimension limit fit the coded size and frame rate (60 fps when
  unknown), skipping level 11 where `constraint_set3_flag` would make it mean 1b. A defined level is
  never changed. Both catalog builders apply it to the advertised init data and codec string; a
  catalog track with an undefined level and no `width` and `height` is rejected. TypeScript's
  `videoTrackFromDecoderConfig` corrects only its codec string (at 60 fps) and keeps the init data
  exact, so the catalog corrects it for the frame rate a caller adds.
- TypeScript consumes encoder/demuxer-provided avcC or hvcC and length-prefixed packets, and exposes
  only `avcCodecString`, `hevcCodecString` and `aacCodecString` for header inspection. It does not
  expose Annex B parsing or construction APIs. `@caprid/moq-media` maps standard WebCodecs decoder
  configs for four-byte-length AVC and HEVC, Opus, and AAC, copying the exact description buffer/view
  range. HEVC derives its codec string from the hvcC with the sample entry the caller names (else the
  config's prefix), refuses `lengthSizeMinusOne` other than 3, and refuses an `hvc1` record without a
  VPS, SPS and PPS; `hev1` records are copied whatever arrays they hold. It returns the luma bit depth
  and the config's colour fields, which the catalog builder does not emit. AAC requires the
  AudioSpecificConfig as the description (ADTS is refused) and derives `mp4a.40.<object type>`. `chunkToLocFrame` accepts native encoded video
  or audio chunks, copies their payload bytes unchanged, preserves microsecond presentation
  timestamps, and attaches supplied configs only to key chunks. Callers preserve encoder output
  order. These helpers require no browser globals at import time.
  The optional `@caprid/moq-mediabunny` file-input adapter borrows public packet payloads and rejects
  metadata-only packets. Its `videoTrackFromInputTrack` passes the file's sample entry to the HEVC
  mapper, since Mediabunny's decoder config names every HEVC track `hev1`. Both chunk and packet helpers accept a shared integer timestamp offset
  to normalize negative timestamps. Input timestamps must be safe integers and the final timestamp
  follows the LOC nonnegative safe-integer contract. The adapter retains compatibility re-exports
  of the config mappers and `LocFrame` type from the media package.
- The catalog reader (`parseMsfCatalog` / `parse_msf_catalog`) takes a catalog object's payload
  and the catalog track's namespace, and returns the version, generation time, completeness, and
  track descriptions in document order. It reads the independent form only. It rejects a payload
  that is not a UTF-8 JSON object (no byte-order mark, no `NaN`/`Infinity`), a missing or
  non-string `version`, a version other than `draft-01` or the deployed alias `1` (msf-01 §5.1.1:
  a subscriber MUST NOT parse a version it does not understand), a missing `tracks` array, a
  `deltaUpdate`, and init data that is not base64 (decoded as WHATWG `atob` does). Everything else
  is ignored when not understood, as msf-01 requires: unknown fields, fields of the wrong JSON type,
  non-integral widths, heights, sample rates, bitrates, render and alternate groups, and generation
  times, track entries that are
  not objects or have no string name, and init entries whose type is not `inline`. A track's
  slash-joined `namespace` is split back into fields, dropping empty ones (the builder's dialect).
  A track without one inherits the catalog track's namespace (§5.2.2). Packaging is returned as
  declared, `loc` or otherwise, and payloads are not interpreted. Absent packaging reads as the
  empty string and absent `isLive` as false. `initRef` resolves through `initDataList` to bytes.
  An unresolved reference leaves the track without init data. A video `rotation` is read only when
  it is 0, 90, 180 or 270, and `flip` only when it is a boolean (TypeScript; Python ignores both for
  now). Every parsed track has a `kind`. It is `video` or `audio` only when the track's role is that
  role and it declares a non-empty string codec, and such a track carries only its own role's
  fields: the decoder-config helpers take only these two kinds, so their codec is always present.
  Every other track is `other` and keeps its declared role, codec, and every field the reader
  understands. That includes a `video` or `audio` track without a usable codec, which no decoder
  can be built for, so a player that narrows on `kind` never picks it. Narrow on `kind`, not
  `role`. Every builder document must read
  back as its vector's `parsed` value. `groupMsfTracks` / `group_msf_tracks` groups parsed tracks
  into the sets a viewer picks one track from: tracks sharing a render group and an alternate group
  form one set, every other track is a set of its own, and sets are ordered by their first track.
- One timeline, and the playout clock
  ([media-layer.md](media-layer.md#shared-timeline-and-playout-clock)): every
  LOC media track one catalog lists is stamped in microseconds since the Unix epoch, its capture
  time on the publisher's system clock, with Timescale 1,000,000 declared on the track. The
  broadcast clock (`createBroadcastClock` / `BroadcastClock`) pins an integer-microsecond origin
  on its monotonic source (`originUs`) to an integer Unix-epoch time (`originEpochUs`). It maps
  times on its own source as `originEpochUs + source − originUs`, rounded to whole microseconds
  with ties upward. It maps a capture clock with another origin and rate (an `AudioContext`,
  Chromium's `MediaStreamTrackProcessor`) through a source timeline:
  `anchor + round(s − anchor s) − captureLatencyUs`. A calibration pair `(s, at)` re-anchors when
  there is no anchor, or when the anchor (without the capture latency) is off by more than
  `toleranceUs` (5 ms). Uncalibrated, the first timestamp anchors at `now()`. The capture latency
  defaults to 0, must be a nonnegative safe integer, and can be changed between timestamps. No
  helper knows a device's latency. It maps sample index `n` as `first + floor(n × 1,000,000 / rate)`. The playout clock
  (`createPlayoutClock` / `PlayoutClock`) is master-audio: its position is the latest audio report
  plus elapsed local time. It paces by wall clock while idle, after `stopAudio` / `stop_audio`,
  and after `audioTimeoutUs` (500 ms) without a report arriving (measured from arrival, not
  from the report's `atUs`). `due` answers `wait` (early by at most
  `maxVideoDelayUs`, 1 s), `show` (late by at most `lateDropUs`, 40 ms), or `drop`. A frame further
  ahead is shown at once. Wall pacing re-anchors on a frame more than `maxVideoDelayUs` early or
  more than the target latency late. The target latency (`targetLatencyUs` / `target_latency_us`)
  is the option when given, a positive number. Otherwise it is twice the longest of the last four
  keyframe intervals reported (`reportKeyframeInterval` / `report_keyframe_interval`, each positive),
  and 2 s before any is. `reset()` keeps the reported intervals and counts itself in `resets`. Both clocks read an injected
  monotonic microsecond source and need no DOM or transport. The decisions are pinned by
  `vectors/clock.json`. Implemented in both SDKs.
- The Media Timeline track (msf-01 §7; [media-layer.md](media-layer.md#media-timeline-track)).
  The broadcast clock's `originEpochUs` / `origin_epoch_us` is the origin as integer
  Unix-epoch microseconds: as given, or else read once at creation as the system clock
  (`Date.now()`, `time.time_ns()`) less the source time elapsed since the origin. An entry for a
  timeline timestamp `t`, location `(g, o)` (object defaults to 0) and wall-clock time `w`
  (defaults to `t`, the epoch-anchored timeline, and 0 means unknown) is
  `[floor(t / 1000), [g, o], floor(w / 1000)]`. Every number must be a nonnegative safe integer.
  The document builder encodes entries in the order given as compact JSON. The reader rejects a
  payload that is not a UTF-8 JSON array (no byte-order mark, no `NaN`/`Infinity`). It reads a
  record whose first three items are a number, an array whose first two items are numbers, and a
  number, all nonnegative safe integers, and ignores extra items. It skips every other record.
  It does not decompress. The catalog builder's
  optional timeline description emits one entry after video and audio and before data:
  `packaging` and `role` `mediatimeline`, `mimetype` `application/json`, `isLive`, and `depends`.
  `depends` defaults to the video track's name followed by the audio track's, whichever exist. Each name must be a
  video or audio track of the same catalog, and the list must be non-empty with no duplicates.
  The timeline's name defaults to `timeline` and joins the uniqueness check. The catalog
  reader returns `depends` (string items only) and `mimetype` as declared. The timeline accumulator
  (`createMediaTimeline` / `MediaTimeline`) holds one broadcast's entries, each built as the entry
  helper builds it (wall-clock time defaulting to the timestamp), and keeps at most `maxEntries` / `max_entries` (a positive
  safe integer, default 512), dropping the oldest. Each add returns the independent document of the
  retained entries. Before the first it is `[]`. A rejected entry leaves the timeline unchanged.
  Retention is pinned by `vectors/media.json`. Cadence (one entry per video group that was sent)
  and the publishing rules are in media-layer.md. Implemented in both SDKs.
- The Opus packet duration (`opusPacketDurationUs` / `opus_packet_duration_us`) reads RFC 6716
  §3.1's TOC byte: the frame length from the configuration (SILK 10, 20, 40 or 60 ms, hybrid 10 or
  20 ms, CELT 2.5, 5, 10 or 20 ms), times one frame for code 0, two for codes 1 and 2, and for code 3
  the low six bits of the next byte. An empty packet, or a code 3 packet without that byte, reads as
  nothing. Pinned by `vectors/media.json` `opusPacketDurations`.
- The interrupt track (`INTERRUPT_TRACK`, `interrupt`; [media-layer.md](media-layer.md#interrupt-track))
  carries one interrupt per group as compact UTF-8 JSON: `track` (default `audio`), the
  optional `fromUs`, then `untilUs`, with no `fromUs` key when it is absent. The builder
  (`buildInterrupt` / `build_interrupt`) and the reader (`parseInterrupt` / `parse_interrupt`)
  refuse an empty or non-string track, a track that is not valid Unicode, a timestamp that is not a
  nonnegative safe integer, and a `fromUs` that is not before `untilUs`. The reader refuses a
  payload that is not a UTF-8 JSON object, reads an integral number such as `2e3` as an integer,
  and ignores unknown fields. A listener applies an interrupt for an audio track it plays as a cut
  of that range. Pinned by `vectors/media.json` `interrupts`, `interruptErrors`, `interruptReads`
  and `interruptReadErrors`. The track name by `protocol.json`.
- The transcript track (`TRANSCRIPT_TRACK`, `transcript`; [media-layer.md](media-layer.md#transcript-track))
  carries one version of one segment per group as compact UTF-8 JSON: `seq`, `track`
  (default `audio`), `fromUs`, the optional `untilUs`, `text` and `final`, in that order, with no
  `untilUs` key when it is absent. The builder and the reader (`buildTranscriptSegment` /
  `build_transcript_segment`, `parseTranscriptSegment` / `parse_transcript_segment`) refuse a `seq`
  or timestamp that is not a nonnegative safe integer, an empty or non-string track, a track or
  text that is not valid Unicode, a non-string text, a non-boolean `final`, an `untilUs` not after
  `fromUs`, and a final segment without `untilUs`. The reader refuses a payload that is not a UTF-8
  JSON object, reads an integral number as an integer, and ignores unknown fields. A cut starts at
  the later of the range's `fromUs` (or 0) and the floored playout position, and changes nothing
  when that is not before `untilUs`. Otherwise a `Transcript` remembers it, drops the segments
  starting in it, and ends any segment running past its start there, final and marked cut. `apply`
  keeps a segment's latest version, clipped by the remembered cuts in order of start: refused if it
  starts inside one (a final version refused this way also drops the line held for its segment),
  ended at the start of the first it runs into. It refuses any version of a segment the talker sent
  final, even one a cut dropped, and an interim version of a cut segment. A final version of a cut
  segment replaces it, clipped. It returns whether the held line changed. Lines are ordered by `fromUs`, then `seq`. At a position, the lines are
  those with `fromUs` at or before it, and there are none while idle. Pinned by `vectors/media.json`
  `transcriptSegments`, `transcriptSegmentErrors`, `transcriptSegmentReads`,
  `transcriptSegmentReadErrors`, `transcripts` and `transcriptCutErrors`. The track name by
  `protocol.json`.
- Python's Opus encoder and decoder (`moq_media.opus`, the `opus` extra; ADR 0006) are
  PyAV's libopus. The encoder takes signed 16-bit PCM, or a PyAV frame, in runs: the first call of a
  run gives the timeline timestamp of its first sample and later calls refuse one, packet *k* of a
  run is stamped at that timestamp plus *k* × 20 ms, and ending the run pads its partial frame with
  silence and drains the encoder. Defaults are voice: mono, 32 kb/s, libopus's `voip` application.
  The decoder returns s16 PCM at the caller's rate and channel count, and resets on request, at a
  discontinuity. TypeScript exports no counterpart: applications encode with WebCodecs, and the
  audio player decodes with an internal libopus WebAssembly build.
- Encoding, pacing, and time-based frame dropping remain application responsibilities. Catalog
  serving, GOP grouping and recovery are the [Media publishing](#media-publishing) policy below, and
  reading frames in decode order within a latency budget is [Media subscribing](#media-subscribing),
  both implemented in both SDKs.

## Media publishing

The media publishing policy lives in the product package (`@caprid/relay/media`, `caprid_relay.media`)
over registered tracks, one tier above the write slot. It knows no format. A frame carries its own
object properties and a catalog is bytes. Implemented in both SDKs.

- A catalog is a state-shaped track. The catalog service sends its document on the current relay
  demand and again on every later relay subscription, including a replacement subscription (the
  repeated "demanded" value), so a viewer joining after a relay reconnect receives it. A viewer
  joining while one relay subscription lasts triggers no re-send and is served the relay's cached
  copy. Its document is fixed. Not adopted: MSF's
  publish-on-change with a Joining FETCH from the relay cache. A plain SUBSCRIBE against the tested
  relay is live-edge only, re-sending is
  what the Video.js player relies on, and MSF-01 §6's one-object-per-stream sentence is treated as
  a draft defect because it contradicts LOC-04 §4.2 and MSF-01 §5.
- A catalog write that fails while the track stays open is retried after a configurable delay
  (default one second) for as long as demand remains, keeping only the current document. Losing
  demand ends the retries until the next relay subscription. The service runs until cancelled or
  until the track ends, and raises the failure that ended the track when a write exposed it.
- A document service serves a state-shaped track whose document the application replaces, such as
  the media timeline. It sends the latest document, each time as a new group, on every relay
  subscription as the catalog service does, and again on every update while the relay is
  subscribed. It sends nothing before the first document. An update without relay demand only
  replaces the document. An update made during a write is sent after it. Retries follow the
  catalog's rule but always send the latest document. A retirement during a write ends the service
  with that failure. The track ending otherwise ends it quietly.
  On a [typed track's](#typed-tracks) writer it takes values and encodes each with the track's codec.
- Either service takes, in place of fixed bytes, a document builder (`DocumentBuilder`): a function
  of a namespace that returns the document's bytes. For each write the service opens the group
  first and builds the document from the namespace that group goes out on, so each relay
  subscription gets a document naming where it is served. Under a supervised publisher that is the
  generation the subscription arrived on, however far a [rotation](#rotation) has got, with no
  shared state to switch. A retry builds again. A builder that raises, or returns something that is
  not bytes, has its group reset and ends the service with that failure, never retried, even when it
  is a `RelayError`. A subscription the relay makes on a generation the track has already moved off
  gets nothing, as for any supervised track. The document service's
  `update` takes either form, and its `document` is `undefined` / `None` while the latest is a
  builder. A typed track's service takes values only.
- A group writer says which namespace its group goes out on (`namespace`): the publisher's, or under
  a supervised publisher the generation the group was opened on, which a later move of the track
  does not change.
- A frame writer maps encoded frames onto one track's groups. Its default, auto grouping, suits video
  and audio alike, as the next item describes. Under keyframe grouping, the LOC
  mapping for video, a keyframe FINs the open group and opens a new one, and deltas append to it.
  Under duration grouping, the mapping for audio, frames append to the open group until it holds
  the group duration of media (`groupDurationUs` / `group_duration_us`, default 100 ms,
  `DEFAULT_GROUP_DURATION_US` in both SDKs). Under frame grouping every frame is its own
  single-object group, for low-rate values that each stand alone, such as diagnostics events, and
  never for media. Object properties are sent as the frame supplies them.
- Duration grouping exists because every group is a QUIC stream and relay bookkeeping: one group
  per 20 ms Opus frame is 50 a second per audio track, which costs relays real CPU. 100 ms, about
  what a player's loss concealment covers and what moq-dev's own publishers adopted, is 10 a second.
  The cost of a longer group: a reset (a delivery timeout, a stale frame after its open, an
  interruption) loses the group's undelivered frames rather than one; the subgroup delivery timeout
  starts at the group's FIN, so a stall can add up to one group duration of audio lag before it
  fires; and moq-relay starts a plain subscription at the beginning of its latest group, so a late
  joiner receives up to one group duration of older audio first.
- Auto grouping is keyframe grouping with one exception, for media whose every frame is a keyframe,
  as every Opus and AAC frame is. Until the writer is given its first delta, a keyframe joins the
  open group, rather than opening the next, when its media time is at or after that of the group's
  first frame and less than the group duration (`groupDurationUs` / `group_duration_us`, default
  100 ms) past it. Such audio goes out in the same 100 ms groups as under duration grouping. From
  the first delta on, the writer behaves exactly as under keyframe grouping, so video is grouped
  one GOP to a group, however short its GOPs, and every group starts with a keyframe.
  - What counts is the order of the `write` calls, not when each frame's turn comes. A keyframe
    written before the first delta and still waiting in the backlog when the delta is written is
    grouped, and dropped when stale, as one before any delta. The backlog's bound and what a full
    backlog drops change at once, with the `write` call that brings the delta.
  - A keyframe opens a group as always when none is open or the open one was ended under it (a
    demand change), when the track moved to another generation, when it is flagged as following a
    discontinuity, and when it or the group's first frame has no media time. So audio without
    timestamps still goes out one group per frame, and gets the warning below.
  - A group is FINed when a keyframe opens the next, about one frame later than under duration
    grouping, which is why that stays the better choice for audio. It also refuses frames without a
    media time.
  - Until the first delta no frame depends on another. A stale keyframe is dropped and leaves the
    group open, a discontinuity FINs the group rather than resetting it, and in Python
    cancelling a write that is still waiting leaves it open. A delta that follows a stale keyframe still waits for the next keyframe.
  - A keyframe that joins a group is not its first object, and a receiver under keyframe grouping
    reports it as a delta, so the SDK's video player does not reconfigure its decoder there. This
    can happen to video only where keyframes follow one another before the first delta: at its
    start, or in all-intra video. A publisher whose codec configuration can change there uses
    keyframe grouping, or a viewer may not decode the new configuration until the next group.
  - An outcome's `namespace` says that a frame opened its group, where its being a keyframe does
    not.
  - `keyframeCases` in `spec/vectors/frame-grouping.json` holds the cases.
- A writer under any grouping warns once when it opens more than 20 single-frame groups a second
  for three seconds in a row, because that is media sent one group per frame. Frame grouping does
  this, and so do keyframe grouping with audio, auto grouping with audio that has no timestamps,
  with all-intra video, and duration grouping with a group duration no longer than a frame. A group
  that a second frame joins does not count. The seconds are counted end to end from the writer's
  first group, on the local clock. The first group opened after the third one, however much later,
  brings the warning, given once its frame's write is done, and a second with 20 such groups or
  fewer starts the count again. The limit lies between duration-grouped audio, 10 groups a second,
  and 20 ms frames, 50; 60 ms frames, about 17, stay under it. It takes three seconds, because a
  burst is no rate. The warning says how many groups a second the writer sends, that they put
  unnecessary load on the relay network, and to use duration grouping for audio. Its code is
  `CAPRID_RELAY_FRAME_GROUPING_RATE`: TypeScript passes it to `process.emitWarning`, or puts it
  before the message on `console.warn` where there is no such channel, and Python gives a
  `RuntimeWarning` whose message starts with it. The warning changes no outcome, and a warning
  channel that throws never fails a write: in Python, where a filter can also make the warning an
  error, what was raised goes to the event loop's exception handler. Groups that were never opened,
  for want of demand, do not count. The `frameRates` in `spec/vectors/frame-grouping.json` hold the
  boundary cases.
- The SDK's own frame-grouped writers, [client diagnostics](#client-diagnostics) and CMCD, never give
  that warning. They are normally far below the limit: a snapshot a second, a CMCD record every few
  seconds, and events as they happen. But a replay sends up to 32 objects at once, and the
  application chooses the stats interval and what events it records, so they are exempt rather than
  trusted to stay below it. The `send` section has no field for the warning: under frame grouping its
  `groups` equals its `objects`, and their growth is the rate.
- Under duration grouping a frame's media time is its `timestampUs` / `timestamp_us`, else its LOC
  Timestamp in its LOC Timescale. `write` refuses a frame with neither, as [Arguments](#arguments)
  lists: guessing frame lengths would be silently wrong for other codecs, and one group per frame
  would bring back the load the grouping exists to remove. The writer opens a new group with a
  frame when no group is open, when the open one was ended under it (a demand change) or the
  track moved to another generation, when the frame is flagged as following a discontinuity, when
  its media time is before the open group's first, or when it is the group duration or more past
  the group's first. It FINs the open group first, unless the write slot already ended it. A frame
  that joins a group FINs it at once when it ends at or past the group duration, its length judged
  by the step from the frame before it in the same group, so the relay sees the group end without
  waiting for the next frame. `spec/vectors/frame-grouping.json` holds the boundary cases. Every
  frame decodes on its own, so a stale frame is dropped without touching the open group, and after
  an interruption, a demand change or a drop the next frame simply opens a new group: no keyframe
  is ever needed.
- Writes on one writer are served one at a time, in the order they were called, so an encoder whose
  output callback cannot await may call `write` without waiting for the previous one. Frames
  waiting behind the one being written are the writer's backlog, bounded by `maxBacklog` /
  `max_backlog` (a positive integer, default 8 under keyframe grouping, and under auto grouping
  from the first delta the writer is given; a value that is not a number is a `TypeError` and one
  below 1 is a `RangeError` / `ValueError`, as [Arguments](#arguments) lists). Under duration and
  frame grouping, and auto grouping before any delta, there is no bound unless one is given, so no
  frame is dropped for the backlog, and memory is then unbounded while delivery is blocked (open).
  A caller that awaits every write never has a backlog. A waiting write that is cancelled (in
  Python only, because a TypeScript promise cannot be cancelled) leaves the backlog, and under
  keyframe and auto grouping leaves a gap: the frame after it is treated as following a
  discontinuity, and a keyframe is needed.
- A frame that arrives at a full backlog means the transport has fallen behind, and the writer
  drops rather than queues. Under keyframe grouping, and auto grouping from the first delta, every
  waiting frame is dropped and the open group is reset at once. The frame being written into it, if
  any, is dropped too. The arriving frame then opens the next group if it is a keyframe, and is
  dropped otherwise, as is every delta after it until the next keyframe. Otherwise, when a bound is
  set, the oldest waiting frame is dropped and the arriving frame takes its place at the back.
- A frame the relay has no subscription for when its turn comes is skipped at once. The writer never
  waits on the write deadline, because an encoder loop cannot block. A relay demand change (a new or
  replacement subscription, or its end) ends the open group in the write slot at once. The writer
  finds it ended at the next frame, even one written before it has seen the change, and skips deltas
  until the next keyframe. The open group is not replayed.
- Under keyframe and auto grouping a writer says when it needs a keyframe (`keyframeNeeded` /
  `keyframe_needed`): from its start until a keyframe arrives, and again from each demand change,
  interruption, stale or discontinuous frame, or drop until the next keyframe arrives. A keyframe
  arrives when `write` is called with it, whether or not it is later sent. A demand change that a
  keyframe already covers enters no such state: one waiting in the backlog or opening its group, or
  a group still open after the change, which only a keyframe can have opened. A supervised track's
  [move](#rotation) to a new generation counts as a demand change, though it ends no group, so the
  group still open on the old generation does not cover it. The
  optional `onKeyframeNeeded` / `on_keyframe_needed` callback runs synchronously on every entry into that
  state after the start, so an encoder can force a keyframe instead of waiting out its interval. An
  exception from it is reported (to `console.error`, or to the asyncio loop's exception handler) and does not
  touch the writer. The writer watches the track's demand from its creation until it closes or the
  track ends. In Python it is therefore created with an event loop running. Under duration and frame grouping no
  keyframe is ever needed.
- A frame that starts a group (a keyframe, the frame that opens a duration group, or under frame grouping every frame) opens it as the
  group's first object, so a [delivery timeout](#delivery-timeouts) counts the wait for settling
  room and for the stream. When that open fails, no group came back, so the outcome names none.
- Lateness is the application's. An optional `stale` predicate is consulted before a group is
  opened, again once a frame has opened its group (the frame went out with the open, and a stale
  one has its group reset), and before each later write, since time passes inside those steps. A stale frame is
  dropped, an open group that depended on it is reset, and deltas are dropped until the next
  keyframe. A frame flagged as following a discontinuity resets the open group the same way.
- A failure is one of two kinds. It ends the writer (a retirement, see `CONTEXT.md`) exactly when
  the error code is `CLOSED` or the track reports `closed` afterwards, and likewise when the track
  is already closed as a frame's turn comes. That frame and every later one are reported as ended,
  with the error, and nothing further touches the track. Any other failure (an interruption) resets
  the group, leaves the track open, and reports the frame as interrupted with its error. The next
  keyframe, or the next independent frame, opens a new group. The FIN of the previous group that a
  keyframe triggers is part of that keyframe's write: a retirement during it ends the writer, while
  an interruption during it is absorbed, because the previous group's delivered objects stand and
  the new group opens regardless. A group the writer resets for a drop is not a failure. Demand
  alone never decides: no demand is also what a track nobody subscribes to looks like.
- A media track gets a default [delivery timeout](#delivery-timeouts) from
  `mediaTrackProperties(kind, options)` / `media_track_properties(kind, ...)`, whose track
  properties go to `registerTrack` / `register_track` beside the format's own (for LOC,
  `locTrackProperties()`): a stall then costs stale frames, not lasting latency. They hold one
  SUBGROUP_DELIVERY_TIMEOUT, in whole milliseconds rounded up from microseconds. Audio's is 500 ms.
  Video's is the [target latency](../CONTEXT.md) less the keyframe interval, and never less than the
  interval. The target latency defaults to twice the interval, so video's default is one interval.
  An explicit subgroup timeout replaces either default. Both SDKs' types require the keyframe
  interval for video, and audio takes neither it nor a target latency; the runtime still refuses
  video without one for callers the types do not reach. A publisher that does not know the interval
  up front, such as a live WebRTC ingest, passes the longest the source is expected to use, or 2 s,
  the interval live platforms usually ask encoders for. It is a track property because moq-relay
  reads an object's `0x06` as a Timestamp, and because the relay ignores both sides' values only the
  publisher's own enforcement applies.
  - No object timeout is set. The frame writer opens each group with its first frame, so an object
    timeout would count the wait for settling room, but once the group's stream is open
    Chromium's WebTransport takes each object at once even during a stall (every write resolved in
    under 1 ms through a 2 s blackout).
    Whether the defaults should add one is undecided.
  - Audio's value is measured, not derived from the target latency, which would let a whole stall's
    audio through late. Through a 2 s uplink blackout to sjc, with the subscriber on a clean path,
    it brought the player's audio lag after the stall from 2.44 s to 0.43 s (0.27 s before it),
    and under a 4 s 80 kbit/s uplink cap from 4.6 s to 1.6–1.7 s. Without it, audio's 50 groups a
    second fill the 64-group settling limit during a stall, so both tracks' groups wait up to about
    1 s to open. These measurements predate duration grouping and used one group per frame. With
    100 ms groups the timer starts at the group's FIN, so a stall can add up to 100 ms more before it
    fires, and audio's 10 groups a second leave the settling limit far more room.
    The timer starts when a frame's FIN is handed over, so the audio from a stall's last 500 ms
    survives and arrives late: after an uplink stall the player's lag can rise by up to about the
    audio timeout. With the defaults of the WebCodecs example at the time, three 2 s uplink blackouts raised it by
    214, 168 and 511 ms (2170 ms without), so the live bar is a rise below the audio timeout plus
    100 ms, not a fixed jitter allowance.
  - A subgroup timeout resets a settling group the writer has moved past. It reports nothing to the
    writer and raises no keyframe-needed, since the open group decodes without it. Under keyframe
    grouping the open group has no timer until its FIN, at the next keyframe, so its objects can
    wait out a stall in the transport. Dropping late video is then the reader's.
  - A downlink stall is outside the publisher's reach: the relay keeps a stalled viewer's backlog
    whatever these values are.
- The same properties put audio ahead of video with a Default Publisher Priority (`0x0E`), lower
  being more urgent (draft-22 §5.1): 16 for audio and 96 for video, the values Huddle set by hand,
  pinned in `spec/protocol.json` as `mediaTrackProperties.publisherPriority`. An explicit publisher priority
  replaces either default. Group headers leave the priority out, so it is the track's value for
  every group.
  - The TypeScript publisher's transport sends the more urgent track first when the uplink is
    congested, in Firefox, in Node and over WebSocket ([send order](#send-order)). Chromium's
    WebTransport and the Python publisher do not.
  - On moq-relay 0.17 the default changes no delivery from the relay. The relay passes a publisher's `0x0E` to
    viewers in SUBSCRIBE_OK, but orders what it sends a viewer by subscriber priority alone and
    ignores the publisher's when subscriber priorities tie
    ([relay interop](relay-interop.md#subscription-parameters)).
    A viewer that wants audio first under congestion asks for it with its own SUBSCRIBER_PRIORITY,
    which `mediaSubscribeParameters` / `media_subscribe_parameters` gives it with the same values
    ([media subscribing](#media-subscribing)).
- Every frame gets exactly one outcome: sent, skipped, stale, dropped, interrupted or ended. The
  writer returns it rather than raising, so a caller keeps counters without catching per frame, and
  the group the frame was written to or that was reset on its behalf travels with it. The outcome of
  a frame that opened its group also carries the namespace that group went out on (`namespace`), so
  a media timeline can keep its entries per generation, since Group IDs are per generation. The
  outcome of a frame that opened nothing, or joined a group already open, carries none. Closing the
  writer FINs the open group, reports every waiting frame as dropped, and refuses further frames
  with `CLOSED`. The registered track stays the application's to close.
- A replaceable track (`createReplaceableTrack` / `ReplaceableTrack`) publishes a track the
  application can replace mid-stream, for interruptions ([track
  replacement](media-layer.md#track-replacement)). It registers its first track under the given name
  and lists it in the catalog (`catalog.service.update(catalog.build(name))` /
  `catalog_service.update(build_catalog(name))`) at creation. Each replacement registers a new track,
  `<name>-<n + 1>` for replacement `n` from 1 unless the application names it, updates the catalog
  with that name, drops what the old track has not sent (frames still waiting resolve `dropped`, the
  old frame writer closes) and closes the old track. The new track takes every frame written from the
  call on. Registration or a catalog that fails leaves the current track in place, and a new track
  registered before the catalog failed is closed; the failed attempt uses its name up, and the next
  asks for the next. Closing retires the current track at once, so nothing waiting on it goes out
  later, and finishes once every old track still closing has closed. Frames written to a replacement while the relay has
  not subscribed to it wait, in order, until its first relay subscription or until the demand wait
  (default 2 s, 0 for none) runs out, then go to the frame writer one at a time, so a listener that
  subscribes once the new catalog reaches it misses none of the new reply. The first track never
  waits. Closing drops what has not been sent and closes the current track; writes and replacements
  are refused after it. Every frame still gets exactly one outcome.

## Media subscribing

A track's objects arrive in any order across group streams: after a stall, an older group's stream
can finish after newer groups have started.
The raw subscription delivers them as they arrive. A frame sequencer (`createFrameSequencer` /
`FrameSequencer`, in the format packages) turns one track's objects into frames in decode order and
drops what is too late against the broadcast's playout clock. A frame reader (`createFrameReader` /
`FrameReader`, in `@caprid/relay/media` and `caprid_relay.media`) is a subscription's or a want's handlers
that drive a sequencer and poll it when a wait ends. It knows no format. Implemented in both SDKs.

- A viewer subscribes to a media track with the parameters from
  `mediaSubscribeParameters(kind, overrides)` / `media_subscribe_parameters(kind, overrides)`, in
  `@caprid/relay/media` and `caprid_relay.media`.
  They hold a SUBSCRIBER_PRIORITY that puts audio ahead of video, lower being more urgent: 16 for
  audio and 96 for video, the same values as the [publisher priorities](#media-publishing), pinned
  in `spec/protocol.json` as `mediaSubscribeParameters.subscriberPriority`. The overrides are copied
  onto a new result, and an explicit subscriber priority, an integer from 0 to 255, replaces the
  default. A kind other than `'audio'` or `'video'`, or a priority outside that range, is refused
  like the media track timing [arguments](#arguments).
  - This is the priority that decides delivery on moq-relay 0.17. The relay orders what it sends a
    viewer by subscriber priority alone and ignores the publisher's `0x0E` even when subscriber
    priorities tie (2.1 s against 26.9 s
    of lag with different subscriber priorities on a congested link, no difference with publisher
    priorities alone; [relay interop](relay-interop.md#subscription-parameters)). Without it, a
    viewer whose downlink is congested gets no audio preference, whatever the publisher declared.
  - Measured on 2026-10-20 against ord (moq-relay 0.17.5) with `ts/scripts/probe-subscriber-priority.mjs`:
    a Node publisher on a clean path sent 50 fps audio (160-byte frames, one group per frame) and
    about 1 Mbit/s of 30 fps video (a 40 kB keyframe each second), both registered with
    `mediaTrackProperties`, and a Node subscriber behind a downlink capped at 800 kbit/s (100 ms
    queue) timed the audio from capture to arrival, after a 5 s warm-up of a 25 s run. "Off"
    subscribes with no parameters, as the SDK did before the helper. "Inverted" sends audio 96 and video 16. The
    probe read each SUBSCRIBE off the subscriber's request streams: SUBSCRIBER_PRIORITY 16 and 96
    with the helper, none without. On a clean path every mode delivered audio in 1 to 2 ms.

    | subscriber priority | runs | audio p50 | p95 | p99 | max | audio received after the warm-up |
    | --- | --- | --- | --- | --- | --- | --- |
    | on (audio 16, video 96) | 3 | 43–45 ms | 70–72 ms | 74–76 ms | 76–93 ms | 995 of about 1,000 published |
    | off | 3 | 176–181 ms | 243–245 ms | 253–259 ms | 308–441 ms | 996 of about 1,000 published |
    | inverted (audio 96, video 16) | 2 | 11.9 s, 2 frames; none | | | | 2 and 0 of about 1,000 |

    Video lagged 7.7 to 8.3 s at p50 either way: the cap is below its rate, and the relay keeps a
    stalled viewer's backlog. The relay stamped each group stream header with the track's `0x0E` in
    every mode, so a group header does not show what the viewer asked for. A track without `0x0E`
    gets 128 in its headers, and delivery still follows SUBSCRIBER_PRIORITY: the same runs without
    `mediaTrackProperties` gave the same latencies, and inverted audio starved again
    ([relay interop](relay-interop.md#group-stream-priority-in-source)).
  - It has to be chosen before SUBSCRIBE: on that relay any `update()` ends the subscription
    ([deviation 4](#relay-interop-deviations)), so a viewer that wants another priority switches or
    subscribes again. SUBSCRIBE_OK carries the publisher's `0x0E` only after the choice is made.
  - The relay serves each viewer separately, so the priority orders only that viewer's own tracks
    against each other. A track subscribed without it gets the relay's default.

- Lateness is measured against the playout clock's position, which advances in real time through a
  stall. While the clock is idle nothing is late. The budget is the clock's target latency, one
  setting for every track of the broadcast. The sequencer reports the interval between the
  keyframes of consecutive groups to the clock, so the default follows the stream. Only a keyframe
  that can still be delivered reports one: an old duplicate does not move the budget.
- A frame's timestamp is its LOC Timestamp, scaled by the object's Timescale, then the track
  properties from SUBSCRIBE_OK. An object without one is counted (`untimed`) and ignored. An
  end-of-group status object ends its group. A repeated object is ignored.
- Keyframe grouping (video): frames go out in order, group by group and object by object, as soon
  as they are next. In-order delivery adds no delay. A frame more than the target latency behind the
  position is past its deadline: its group is abandoned, and so is any group whose keyframe is.
- When the next frame is missing (a gap inside the group being delivered, a still-open group whose
  next frame has not arrived, or the next group's object 0), later frames wait only while a newer
  group's keyframe is waiting, and only until the position passes the last delivered frame's
  timestamp plus the target latency (at once if nothing was delivered yet), and while the clock is
  idle until the group ends or is reset. The group is then passed over. The wait does not hold when
  the waiting keyframe (the one of the lowest newer group that has its keyframe) is more than the
  target latency ahead of the position: the sequencer then resyncs forward on that keyframe at once,
  as described under Resync forward below (#511). A group whose stream ended with
  a hole, or was reset, is passed over at once. A group that ended after its last object was
  delivered is followed by the next group with no discontinuity. Any other group that ends or is
  reset without its keyframe is discarded, since it can never be delivered, and the end or reset of
  a group that has not been seen is kept only for the next group.
- When the next group ID has not been seen, the lowest group holding its keyframe waits while that
  keyframe is not yet due (its timestamp ahead of the position), since the missing group may still
  arrive or may never have been sent (a failed group's ID is not reused). Groups and objects behind
  what was delivered or passed over, or below the group being delivered, are dropped as behind.
- Frame grouping (audio): every frame stands alone and goes out at once in group and object order. A
  group may hold several frames, one per object, as a group opened with `openGroup()` /
  `open_group()` writes them. The position is then a group and an object, so a group's later objects
  are still ahead of its first. A frame whose group ID skips past the last delivered one, whose
  object ID skips within the last delivered group, or that opens a newer group past its object 0,
  carries `gap`. A frame more than the clock's `lateDropUs` behind the position is dropped, so a
  burst after a stall cannot build a lasting backlog in the player. One behind what was delivered
  (an earlier group, or an earlier object of the same group) is dropped as behind. Nothing waits
  unless a reorder window is set (below).
- Per-track delivery policy is TypeScript only. Python keeps the defaults. Three sequencer options
  tune one track without touching the clock its other tracks share. Each default leaves the
  behaviour above unchanged:
  - `lateDropUs`, frame grouping only: the late-drop limit for this track instead of the clock's.
    `Infinity` drops nothing as late, for a reader that wants every frame (speech-to-text).
  - `reorderWindowUs`, frame grouping only (default 0): a frame whose group ID is more than one past
    the last group delivered, dropped or known to be over waits, with every newer one, for the
    missing group (a later object of the last group taken is not held), until
    the window has passed since that frame's group arrived (on the clock's local time). A missing
    group that arrives in time goes out in order with no `gap`. After the window the waiting frames
    go out with `gap`. A newer group's frames wait the same way while the group taken before them
    is still open (neither its end nor a reset has arrived), since a later object of it may still
    come: with groups of several frames, the last frame of one group can arrive after the next
    group's first, on a stream of its own (a customer's AAC test, with 47-frame groups over
    WebSocket on iOS Safari, had such frames 21 to 43 ms out of order). That frame then goes out in
    order, before them, and the wait ends with the group's end or reset. When the window ends first,
    the newer frames go out with no `gap` (nothing was seen missing), and the open group's later
    objects are behind. A group's end normally comes with its last frame, so frames in order are
    not held. A group that ended or was reset with nothing in it releases the wait at once,
    whenever its end arrived, before the first delivery or after a restart included.
    A frame that turns late while it waits is dropped as late. For a reader that wants every frame
    of a talker, the window should be at least the publisher's delivery timeout (audio's default is
    500 ms): a group the publisher's transport is still resending can arrive that long after the
    group that follows it, and moq-relay 0.17.5 delivers it however late. With a relay that
    honours a subscriber's delivery timeout, the agent's subscription sends none, or one at least
    as long as the window.
  - `catchUpAfterUs`: when frames keep arriving late with none delivered, from the first one
    dropped as late to the latest one at least this long apart (on the clock's local time), the
    next poll returns `catchUp: true`, once, until a frame is delivered again. A restart does not
    re-arm it, so a replacement that is late from its first frame resyncs rather than catches up
    again. That replacement starts at the live edge, behind no backlog, so its lateness is the
    clock's: until a frame of it is judged against a position, one late by less than a quarter of
    the target latency (while no audio report paces the clock) resyncs at once, as a frame that
    ends a silence does (below), and that resync does not re-arm it either. The TypeScript reader calls `onCatchUp`, whose owner replaces the subscription at the
    live edge (a want's [catch-up](#supervised-subscriber)). Set it below the target latency, or a
    resync re-anchors on the late frames first. In TypeScript it may be a function of the clock's
    current target latency, held to the same rules, so it can follow a target that the keyframe
    interval lowers. It is called when the sequencer is created, to check it, and then at each poll
    that finds frames arriving late with none delivered and no catch-up signalled yet. When the
    threshold is below the target latency, a poll judges the catch-up before the resync, even one
    that comes late enough to find both due, and after `catchUp: true` the replacement has the
    target latency less the threshold, both as they were at that poll, before a resync falls back. A
    target that drops after the signal, or one that dropped before it and made the resync overdue,
    does not shorten that. At or above the target latency, the resync comes first, and a poll that
    resyncs does not also return `catchUp: true`.
- A delivered frame whose group ID is more than one past the previous delivered frame's carries
  `missingGroups` (TypeScript only): the inclusive range of group IDs of which nothing was
  delivered, whether never received, reset, or dropped as late or behind. It is the gap report an
  application acts on. Nothing in the SDK fetches the missing groups. A trailing loss is reported
  only with the next delivered frame, and never across a restart, where group IDs start over.
- The first frame after anything was skipped carries the discontinuity `gap`. A decoder resets
  there, as at a keyframe it can start from. No gap is marked before the first delivery.
- Resync: once frames have arrived but none within the budget for one whole target latency of the
  position, with their lateness steady, the sequencer delivers the newest late group that still has
  its keyframe (or the newest late frame), marks it `resync`, and resets the clock, which
  re-anchors on the next frame shown. Under frame grouping the sequencer anchors it on the frame
  it delivers (`due()` from idle), except under timestamp playout, whose own position stands in
  until the player reports: left idle, the clock would be anchored by another track's next frame
  (video's), whose timeline can lead audio's by more than the late-drop limit, and the audio after
  the resync would be dropped again before the player could report. Lateness is steady while it stays within a quarter of the
  target latency of where it stood when the wait began, judged on every late object, held or
  arriving. A stall's growing lateness and a draining backlog's shrinking one restart the wait.
  That group keeps collecting its later objects and its end while it waits. The wait is measured on
  the clock's local time (`localNow()` / `local_now_us()`). If another track resets or re-anchors
  the shared clock meanwhile (a reset, or a position that no longer moves with local time, by more
  than a quarter of the target latency), a candidate back within the budget (or facing an idle
  clock) is delivered normally instead, and otherwise the wait starts over on the new timeline.
- Resync forward: a keyframe that would open the next delivered group (or, under frame grouping, a
  frame) more than the target latency ahead of the position means the clock was anchored on a
  backlog, as after a resync during a long stall. The sequencer resets the clock and marks that
  frame `resync`, so the backlog does not become lasting latency. Under frame grouping that frame
  anchors the clock, as at a resync. It does so in a poll of its own:
  frames before it in the same poll are returned first, with a wait of 0.
  A wait for a missing frame does not put this off (#511). When the sequencer is waiting on a gap
  inside the group being delivered, or on a next group that started without its keyframe, and the
  waiting keyframe is more than the target latency ahead of the position, it passes over the group
  it was waiting on and every group below the keyframe's (each started without its keyframe, and
  each counted once in `skippedGroups` / `skipped_groups`), resets the clock, and delivers the
  keyframe marked `resync` with `resyncs` counted. Waiting out the gap deadline first would
  deliver the keyframe marked `gap` on a clock that was never reset, and the backlog would stay as
  latency for the rest of the stream.
  A lasting increase in delay therefore costs one target latency, not a black or silent player.
- Resuming after a silence (frame grouping): a frame that arrives after nothing of the
  subscription arrived for at least the target latency (on the clock's local time), and that is
  late by less than a quarter of the target latency while no audio report paces the clock (the
  clock is not in `audio` mode), resyncs at once: it is delivered marked `resync`, the clock is
  reset and anchored on it, and nothing is dropped. Audio a relay held through a stall arrives about
  as late as the stall was long, and is dropped as usual, as is audio a relay holds as the talker
  resumes, once it is that late. Audio a talker sends after a mute is fresh: its lateness
  is how far the position leads its timeline, because another track anchored the clock during the
  silence or the wall clock carried the position through it. Video, on the same clock, anchors on
  pictures whose timestamps lead the audio that arrives with them by the audio's capture latency and
  framing, often more than `lateDropUs`. Dropping that audio kept the player from ever playing or
  reporting it, so audio never took the clock back: listeners of a talker who unmuted after a long
  mute dropped hundreds of frames and caught up again and again, each replacement as late as the
  audio before it. A frame judged while audio reports pace the clock is judged as before: audio is
  the master, and it is this track's own audio or another's.
- Timestamp playout (TypeScript only, frame grouping only, off by default): `timestampPlayout`
  holds a frame that arrives ahead of its timestamp, for a talker that sends faster than real time
  (a text-to-speech agent). A frame, and every one after it, waits until its timestamp is within
  the lead (`leadUs`, default 100 ms; a function is read at every poll, and a value it returns that
  is not a finite number from 0 up counts as the default) of the position; the poll's wait says when.
  While the clock has no position, the first frame considered anchors one of the sequencer's own,
  that frame's timestamp at the clock's local time, until the clock has a position or is reset. Only
  a frame more than `horizonUs` (default 30 s) ahead of the position (or, before the clock has one, of
  the sequencer's own) resyncs forward; one within it is held instead. Late drop, resync and catch-up are unchanged. The held bound grows to cover the
  horizon at 2.5 ms frames. A frame held is counted once (`early`). The audio player input's
  `playoutLeadUs` is the lead that keeps its jitter buffer at its target. The sequencer keeps the
  least delay seen from the clock's position to its local time since the clock was last reset, with
  the lead in force then; when the delay now exceeds it, less any growth of the lead since, by more
  than 40 ms (underruns left the clock behind), held frames are released early by the excess beyond
  those 40 ms, so the player's jitter buffer holds it and trims it back. A lead that changes while
  the delay does not releases nothing early.
- A want's Restart or Move restarts the sequencer: everything held is forgotten, group IDs start
  over, the clock is reset so the new timeline is not judged against the old anchor, and the next
  frame carries `restart`, even when nothing was delivered before and even when that frame comes
  by a resync. A Move also brings the new subscription's track
  properties.
- A later subscription accepted on a reader that already read objects (`onSubscribed` /
  `on_subscribed` after an object, with no Restart or Move since) restarts the sequencer the same
  way, before taking its track properties: an application may keep one reader across wants, and a
  new want may read another track (another simulcast layer), whose group IDs are its own and may
  sit far below the old track's. Judged against the old track's groups, every frame would be
  dropped as behind until the new track's IDs passed them. The first subscription on a reader, and
  one accepted right after a Restart (a want's retry), do not restart it again.
- `poll()` returns the frames ready now, at most `maxFrames` / `max_frames` (a positive integer,
  default all), and how long until a wait can end: 0 when more is ready now, nothing when only a new
  object can change it.
  Frames not taken stay held and are judged again at the next poll. While the clock is idle and
  frames are held, it asks to be polled again after 50 ms, since the clock may anchor without any
  new object. At most about 1,024 frames are held: past that, as when nothing polls, everything
  held is dropped as late and the next frame carries `gap`. The TypeScript reader polls after every
  event, the Python reader while a read is pending. Both poll again when that time comes, or after
  50 ms if sooner: another track may reset or re-anchor a shared clock meanwhile, which no event of
  this track's reports. The TypeScript reader hands each frame to `onFrame`. An event fed from within
  `onFrame` is applied after the frame in hand, and a Restart or Move fed that way drops the rest of
  the batch, which belongs to the replaced subscription. The Python reader is
  iterated and takes one frame per read, so a slow reader gets fresh frames, not a backlog. Both treat
  each group as one subgroup, as the frame writer sends it. A want read through a reader keeps
  `drainMs` / `drain` at 0, the default: a drained old subscription's groups would arrive after the
  Move, indistinguishable from the new subscription's. Counters: delivered, late (too late against
  the clock's position, or dropped past the held bound), behind (arrived behind what was delivered or
  passed over), skipped groups, resyncs, untimed, and in TypeScript early. The decisions are pinned by
  `vectors/frame-sequencer.json`.
- A listener follows a track replacement by the catalog: `findReplacementTrack` /
  `find_replacement_track` returns nothing while a newer catalog still lists the track playing (its
  namespace and name). Otherwise it returns, in this order: the first track listed with that
  track's namespace and role whose name is its base name (the name without a trailing `-<n>`, `n`
  decimal digits) followed by a higher revision (`n` compared as a number, a name without one being
  revision 1); when the track has no `altGroup`, the first track listed with its namespace, role and
  render group; and otherwise nothing (a removal, not a replacement). A rendition therefore never
  resolves to a sibling ([following a revision](media-layer.md#track-names)). The order is pinned by
  `vectors/media.json` (`trackReplacements`).
- Playback is TypeScript only, in `@caprid/moq-media`: the headless audio player
  (`createAudioPlayer`, with `warmAudioPlayer` and `createFrameHold` for joining sooner) and video
  player (`createVideoPlayer`, with `canvasRenderer`) take frames from a frame reader, decode them
  (Opus with bundled WebAssembly libopus by default, otherwise WebCodecs) and present them on the broadcast's playout clock. Their contract is in
  media-layer.md, [Audio player](media-layer.md#audio-player) and
  [Video player](media-layer.md#video-player).
  Python has no player.

### Latest-value reading

A latest-wins track, such as telemetry or a control, sends each value as a one-object group, and a
newer value makes every older one useless. The relay does not drop the older ones for a slow viewer
(moq-relay 0.17, [measured on 2026-11-04](relay-interop.md#voice-delivery-on-0175-deadlines-fetch-and-group-order)),
and group streams can arrive out of order, so the viewer drops them. A latest-value reader
(`createLatestValueReader` / `LatestValueReader`, in `@caprid/relay/media` and `caprid_relay.media`)
is a subscription's or a want's handlers that deliver only values newer than the last one judged. It is the viewer's counterpart of the
[document service](#media-publishing) and knows no format.

- An object is judged when its location (group ID, then object ID) comes after every location
  judged since the reader started or last restarted. Any other object is superseded, and the reader
  drops it with no callback.
  A status object (an end of group or track) carries no value, and the reader ignores it.
- A judged object goes to the optional `late` predicate. When the predicate returns true, the
  object is dropped as late. Otherwise `onValue` / `on_value` receives it. A late object still
  counts as judged, so an older one that arrives after it is superseded. The predicate is the
  application's own test, such as a capture time in the payload against the viewer's clock.
- The first late object since the start, or since a delivered value, calls `onCatchUp` /
  `on_catch_up`. It is not called again until a value is delivered. A restart does not re-arm it,
  as with the sequencer's `catchUpAfterUs`: a replacement that is late from its first value is
  still behind the old subscription's bytes on the viewer's link, and catching up again only
  repeats the gap. Its usual body is the supervised subscriber's
  [catch-up](#supervised-subscriber), whose restart restarts the reader.
  - Set `late` above the lateness the viewer's link can reach. Below it, every value after the
    catch-up is late, and the reader delivers nothing until the link is faster than the track.
  - Measured on 2026-11-05 against ord with the viewer's downlink shaped to 300 kbit/s (1 s FIFO)
    and a 400 kbit/s track of 1,000-byte one-object groups every 20 ms, over 20 s. The age of the
    value the viewer held, sampled every 50 ms, had a p50 of 2.7 s, a p90 of 6.9 s and a max of
    14.0 s when every arrival was applied, with 146 applied after a newer one. The reader alone
    gave 2.3 s, 4.2 s and 4.7 s. With `late` at 1 s and a catch-up, it gave 0.7 s, 1.1 s and
    1.7 s, over six catch-ups. With `late` at 500 ms, the replacement's first values were already
    later than that, so one catch-up was followed by nothing delivered. Before this rule, the
    same run caught up every 0.6 s and delivered nothing either.
- A want's Restart or Move restarts the reader, because the new subscription numbers its groups
  afresh. A want read through a reader keeps `drainMs` / `drain` at 0, as with a frame reader.
- A later subscription accepted on a reader that already judged a value (`onSubscribed` /
  `on_subscribed` after a value, with no Restart or Move since) restarts the reader the same way,
  as with a frame reader: an application may keep one reader across wants, and a new want may read
  another track or a republished one, whose group IDs are its own and may sit far below the old
  track's. Judged against the old track's newest group, every value would be superseded until the
  new track's IDs passed it. The first subscription on a reader, and one accepted right after a
  Restart (a want's retry), have nothing to forget. Like a restart, it does not re-arm the catch-up.
- With a `codec`, each judged object is decoded before `late`, and `late` and `onValue` / `on_value`
  receive the value and the object. A payload the codec refuses is still judged, so it supersedes older
  ones; it is counted as undecodable, goes to `onDecodeError` / `on_decode_error` (logged without
  one), and is neither delivered nor late.
- An exception from `onValue`, `late`, `onCatchUp` or `onDecodeError` is logged, and the reader carries on. A `late`
  predicate that raises counts as false, so the value is delivered.
- Counters: delivered, superseded, late, catch-ups, undecodable.

## Publishing a broadcast

`publishBroadcast` in `@caprid/relay-browser` captures `MediaStreamTrack`s, encodes them with WebCodecs and publishes
them as one broadcast ([media-layer.md](media-layer.md#browser-broadcasts),
[ADR 0010](../docs/adr/0010-browser-capture-and-playback-package.md)). TypeScript only.
Tested over a fake publisher, a supervised one and the in-memory relay hub (`ts/tests/publish-broadcast.test.ts`), and
in browsers with `watchBroadcast` playing it (`ts/scripts/test-publish-broadcast.mjs`). The WebCodecs example page
runs both halves in two tabs on the Relay (`ts/scripts/test-webcodecs-page.mjs`).

- It takes the `registerTrack` and `closed` slice of a publisher, a `RelayPublisher` or a `SupervisedPublisher`, and
  never closes it. `{ video, audio }` is the `main` feed; `{ feeds: { main, screen } }` names each, at least one. A feed
  name that is not lowercase ASCII letters and digits with at least one letter, or is `video` or `audio`, is a
  `RangeError`. A kind given as `null` is in the feed, muted. A browser without the encoder, frame and canvas (video)
  or encoder and audio data (audio) classes a given kind needs gets a `NotSupportedError` naming what is missing, and
  bad options a `TypeError` or `RangeError`, before anything is registered: among them a `videoEncoding` codec that is
  not `avc1`, a range out of bounds, an `audioEncoder` with other than 1 or 2 channels, and a presence document JSON
  cannot encode. The catalog track is registered first, then the feeds' tracks, then presence. If the publisher refuses one, its error
  is thrown and the tracks registered before it are closed.
- `main`'s tracks are `video` and `audio`, in render group 1. Another feed `F` has `F-video` and `F-audio`, in the next
  free render group, which stays `F`'s for the broadcast's life. The catalog lists feeds by render group. Every track
  carries its feed's name as its `label`. The catalog is served on every relay subscription with a
  `DocumentBuilder`, so each names the namespace it arrived on: the generation under a supervised publisher. The
  first catalog waits until every kind with a track knows its decoder configuration, for 2 s at most, after which
  whatever is known goes out; a muted kind does not hold it back. Later changes update it at once.
- `addFeed(name, feed)` checks the feed as `publishBroadcast` does, refuses a name in use with a `RangeError`, and
  registers its tracks. The catalog lists the feed once every kind with a track knows its decoder configuration, or 2 s
  after it was added with what is known. `removeFeed(name)` updates the catalog and presence, then stops the feed's
  encoders and capture and closes its tracks. Removing a feed that is not there does nothing. The last feed can be
  removed: the catalog then lists no tracks, without `isComplete`, even when it had not been published yet. A removed feed's `replace` rejects. A feed added again
  under its name publishes on the next revision of each track name, even while the old tracks still close.
- A feed that cannot go on (a track the browser cannot encode, or three encoder errors with no output between them) is
  removed and reported as `feed-failed` while the broadcast has other feeds, and ends the broadcast when it is the only
  one. A `replace` with a track of the wrong kind rejects and changes nothing.
- Video defaults: H.264 Constrained Baseline at the lowest level `correctAvcLevel` fits to the coded size and frame
  rate; the coded size from the track's settings, rounded down to even; the frame rate from the settings, at most 30;
  `40 × (w·h)^0.75 × fps/30` bits per second; `latencyMode: 'realtime'`; avcC framing. Every decoder configuration the
  encoder emits has its avcC level corrected before it reaches the catalog and the keyframes' LOC Video Config. Each
  default gives way to the feed's `videoEncoding`.
- Video pacing: one frame per frame interval, drawn at the configured size whatever the track's size, centred with its
  aspect ratio kept. A keyframe at least every `keyframeIntervalMs` (2 s by default, which also sizes the track's
  delivery timeouts in `mediaTrackProperties`), on the frame writer's `keyframeNeeded`, and at the first frame after a
  track is given or an encoder is rebuilt. While a requested keyframe is still in the encoder, neither the writer's
  need nor the interval asks for another. The request is over once the encoder outputs that frame or a later one, or
  after 2 s (or the interval, if longer) with neither, so a need that stands then, or arises later, asks again at the
  next frame. A frame is not encoded while the encoder has two queued or a flush runs, while the writer has a backlog,
  or, once the catalog lists the track, while the track has no demand.
- An encoder that has taken three frames, put none out and queues none is holding its output (Firefox's H.264
  encoder): from then on each frame is flushed out after it is encoded.
- A video group opens at a keyframe the broadcast requested, or at any keyframe while the frame writer needs one. A
  keyframe the encoder makes on its own, at a scene cut or after a flush (Firefox 155 after every flush), goes into the
  open group as a delta does. Viewers set their target latency from the spacing of the groups, and a group per frame
  would leave the audio about 67 ms.
- Audio defaults: Opus `voip`, 20 ms frames, DTX on, in-band FEC off, 32 kbps mono (`voiceEncoderConfig`), or with
  `audioProfile: 'music'` Opus `audio`, DTX off, 96 kbps, stereo when the track's settings say two channels. An
  `audioEncoder` replaces the profile's configuration, its `numberOfChannels` deciding the capture's channels. The
  configuration is checked with `isConfigSupported` at the capture context's rate, then the minimal Opus
  configuration with the same rate, channels and bitrate, else the feed fails with a `NotSupportedError`. DTX is
  turned off when a probe (40 silent frames, then 3 of tone) shows the packets' timestamps and durations ending short
  of the last input, as Chromium's do. The catalog entry comes from the configuration, before the first
  packet.
- Audio capture is the audio worklet of [browser capture](media-layer.md#browser-capture), in 20 ms blocks on the
  `audioContext` option or a 48 kHz context the broadcast creates, resumes with each audio track it is given, and
  closes. The encoder's inputs carry its own sample count from 0, and each packet's place in it is the later of its
  timestamp and the previous packet's end: the timestamp keeps a DTX silence in time, and the previous end covers
  Firefox's lookahead and an encoder that stamps every packet with the first input's time (Firefox 155 does with
  inputs stamped near the Unix epoch). The place maps back through the block it started in onto the broadcast clock,
  and an audio processor's delay, read per block, adds to the block's capture latency. A packet is written only while
  the track has demand, under duration grouping: 100 ms groups (`DEFAULT_GROUP_DURATION_US`) of five 20 ms packets,
  10 groups a second while talking. With DTX on, a silence's sparse packets each open a group, about 2.5 a second;
  with DTX off (Chromium), a silence goes out as 10 groups a second of small packets.
- `replace(kind, track)` gives the kind a new source on the same encoder, track name and configured size, and
  `replace(kind, null)` mutes it: no frames are encoded or sent, and output the encoder still held is not sent after
  an unmute either (video drops output stamped at or before the last frame encoded before the mute, frame timestamps
  increasing strictly even on a coarse clock; the audio encoder is closed and the next block builds another). A muted microphone is disconnected from the capture graph, and the catalog entry stays. A track whose `readyState` is `ended`, given or found when the next frame or
  block is due, counts as `null`. A kind the feed was created without is added.
- An encoder error builds a new encoder. Its first decoder configuration keeps the track name when the codec, size and
  init data match the listed one; otherwise the track moves to its next revision: `video-2` is registered, listed in
  the catalog in place of `video`, then the old writer and track close. Revision numbers count from 2 and are never
  reused, also across a feed's removal. Three encoder errors with no output between them fail the feed. Each is reported to
  `onEvent` (`rebuild`, `revision`).
- With `presence`, the document is published with `publishPresence` plus the reserved key `media`:
  `{ "main": { "video": "on" | "muted", "audio": … }, "screen": … }`, a kind present only if the feed has it and a feed
  only while the broadcast does, updated on every change. A document with its own `media` key is a `RangeError`. When the broadcast ends, the document goes on
  without `media`, since the presence track lasts as long as the publisher.
- The broadcast ends at `close()`, the signal, the publisher's `closed`, a track that ends under a writer, or a fatal
  failure. The signal starts the end like `close()` and does not cut the catalog off. It stops the encoders and
  capture, sends an end catalog when the catalog track is open and was served,
  waiting up to 1 s while the relay subscribes, and closes every track it registered. `closed` resolves with the
  failure, if any, and never rejects. A broadcast that ended holds no listener on the signal, and the publisher's
  `closed` reaction no longer reaches it, so a long-lived publisher or signal does not keep it in memory.

## Watching a broadcast

`watchBroadcast` in `@caprid/relay-browser` plays a broadcast in a browser
([media-layer.md](media-layer.md#watching), [ADR 0010](../docs/adr/0010-browser-capture-and-playback-package.md)).
TypeScript only. Tested over the in-memory relay hub (`ts/tests/watch-broadcast.test.ts`) and in browsers
(`ts/scripts/test-watch-broadcast.mjs`).

- The watcher wants the catalog under its key prefix as soon as it is created, on the namespace given, with
  `generations` (default `true`). It parses each catalog against the namespace the want's subscription is on, and
  wants a media track that the catalog serves beside itself on the given namespace with the same `generations`, so a
  move to a newer generation changes no want. A catalog whose groups arrive out of order does not undo a newer one.
- Feeds are the catalog's render groups that list a video or an audio track with a codec, in catalog order. A feed's
  renditions are its first video alternate group; its audio is its first audio track a decoder can be configured for.
  A feed takes its name from the non-empty `label` that all labelled media tracks of its render group have, played or not, else from its tracks' names (`video`,
  `audio` and their renditions and revisions are `main`'s; `F-video` and `F-audio` are `F`'s), else it is
  `group-<render group>`. A name another feed has taken gets `-<render group>` appended.
- A catalog update that adds or drops feeds is one `feeds` event with `feeds`, `added` and `removed`, after each dropped
  feed became `ended`. A feed is followed by its name. One dropped and listed again is a new feed, `idle`; one whose
  tracks changed to their next revision within one update keeps playing on the new tracks.
- All feeds play on one playout clock, reset when the first of them starts to play. One audio input leads it: the first
  to report, until it is removed or quiet for the clock's audio timeout. Another input's frames wait until they are no
  more than its `playoutLeadUs` and 20 ms ahead of the position, or are further ahead than the target latency, or no
  input leads. It plays at rate 0.97 from more than 20 ms ahead until less than 5 ms ahead, and takes the lead after
  500 ms of reports more than 40 ms behind (`ts/tests/audio-sync.test.ts`).
- A feed's audio that is late by up to a quarter of the target latency plays until it has once been at most 40 ms behind
  the clock, or led it, since the clock's last reset. After that it is dropped when more than 40 ms late. This is judged
  for each feed, so a feed whose audio joins late is heard while another feed's audio leads the clock.
- `play` wants the selected rendition (the first listed by default) with `mediaSubscribeParameters('video')` and a
  cutover at object 0, and the audio with `mediaSubscribeParameters('audio')` only while the feed's `AudioContext`
  runs; until then the feed reports `waitingForGesture`. `select` re-wants the same key with the new track, so the
  switch is make-before-break and `active` changes at the new track's keyframe. A catalog update that changes the
  selected track's decoding reconfigures the decoder without a new want; one that replaces the track follows it with
  `findReplacementTrack`, and the selection moves with it.
- A want restart resets the video player. A decoder `DataError` is reported as recoverable. A `NotSupportedError`, or a
  failure with no frame decoded since the last one, stops the feed (`errored`); `play` again retries it.
- With `catchUp` (default `true`), each media track's sequencer gets `catchUpAfterUs = (t) => min(1 s, t / 2)`, of the
  clock's current target latency when the sequencer judges a late streak, and its `onCatchUp` calls the subscriber's
  `catchUp(key)`. With `catchUp: false` the sequencers have no catch-up, and a late track resyncs. Every want restart
  of a feed's track is a `restart` event with the subscriber's reason; one with reason `'catch-up'` also counts in
  `stats.catchUps`.
- While the catalog lists no video track in any feed, the target latency the sequencers and the audio player read is
  `AUDIO_ONLY_TARGET_LATENCY_US`; otherwise it is the clock's own, whether or not the video plays. A catalog update that
  raises it applies at once. Once a catalog has listed no video, a lower one, also the clock's own, applies once every
  playing audio input has been added for 200 ms and its output delay plus held audio, frames waiting for the clock
  included, is at most the new target less 80 ms. Neither restarts, flushes or trims the audio.
- A playing feed with no frame shown for 1 s is `stalled`, and `playing` again at the next frame shown. Its position
  holds still meanwhile. Video that joins a feed playing audio has 1 s to show its first frame.
- The broadcast ends (`ended`) at once at an end catalog (`isComplete`), or 30 s after its root is removed from the
  subscriber's `publishingRoots` after having been present. Until then every want stays. The root being present again,
  `close`, either final state, or the view's `onError` cancels the 30 s. While the subscriber's `status` is not `live`
  they do not run, and they start again in full once it is. The watcher reads `status` every 250 ms, so it
  can miss a shorter outage. A subscriber passed without `status` counts as live.
- While the root is gone, a playing feed with video stalls by the rule above. One that plays only audio is `stalled`
  once the root has been gone and no audio has arrived for 1 s, and `playing` at the next audio frame or when the root
  is back. `play` works while the root is gone: the feed is `loading` until its first frame, or without video until
  audio arrives or the root is back. A paused or unplayed feed stays `idle`.
- A catalog want the relay refuses, a first catalog that does not parse,
  or the subscriber's `closed` resolving errors it (`errored`). Either state releases every key the watcher holds. A later
  catalog that does not parse is reported, and the last good one stands.
- `pause` unwants the feed's media keys and keeps the catalog wanted. `close` unwants every key the watcher holds and
  never calls the subscriber's `close` or `rotate`, nor closes an `AudioContext`.

## Client diagnostics

Both SDKs: TypeScript in `@caprid/relay/diagnostics`, Python in `caprid_relay.diagnostics`, neither
exported from the package root. It is for every client, whether it publishes media or only plays it
([issue #435](https://github.com/muxinc/relay-sdks/issues/435)). A client records what it saw and
publishes it on two tracks of a publication of its own, separate from its media, sent only while
something subscribes, so a client nobody watches sends nothing. The wire is one contract: both SDKs
write and read the same track names, object shapes and field names (camelCase, units in the names,
milliseconds on the wire whatever the language's own durations are), and
[`vectors/diagnostics.json`](vectors/diagnostics.json) holds the cases both test suites check. The
recorder, `publishDiagnostics` / `publish_diagnostics` and `followDiagnostics` / `follow_diagnostics`
are in both, and so are what the SDK reports into a `diagnostics` option (below), each item saying
where the two differ, and [CMCD](#cmcd) on a third track (`vectors/cmcd.json`). Python has no `watchPage`, since it runs in no browser, no `watchAudioInput`,
since `moq_media` has no audio player input, and no `fallback` event, since it has no WebSocket
fallback factory.

- Where: by convention `<account>/diag/<app>/<group>/<client>`. The application's server mints the
  client's token, so the server fixes the path: `group` is the id the application already groups
  clients by (a room, an event) and `client` the id it gives this client, random per session and
  never a name. One token and one connection carry the media and the diagnostics, the token granting
  that one diag path besides its media, for example
  `{ root: "huddle", get: ["rooms/<room>"], put: ["rooms/<room>/p/<pid>", "diag/huddle/<room>/<pid>"] }`
  for a participant and `{ root: "pulse", get: ["events/<id>"], put: ["diag/player/<id>/<viewer>"] }`
  for a viewer that only plays. A collector's key then reads diagnostics and never media:
  `{ root: "<account>", get: ["diag"] }`. (moq-relay 0.17.17 checks no token itself: it admits each
  session through its auth server (`--auth-url`; Switchboard on Caprid's fleet), which matches a `put`
  or `get` prefix on segment boundaries as its whole subtree and takes several prefixes per role.
  Tested on a local Switchboard and three 0.17.17 relays, muxinc/relay-stats#2; not yet on the fleet.)

- A recorder (`createDiagnostics`, Python `create_diagnostics`) holds events and stats sections. It has a random `instance` id,
  twelve base-36 characters. An event is a JSON object with `t` (wall clock, milliseconds since the
  epoch), `seq` (the recorder's sequence number, from 0) and `kind`, plus its own fields; the
  recorder sets the first three and ignores them in the fields given. Events are held for 10 minutes
  and at most 5,000 by default, oldest dropped first (`keepMs` and `keepEvents`; Python `keep`, in
  seconds, and `keep_events`). Kinds the SDK records are plain words; an
  application's start with `app.`. Fields carry ids and counters, never names, labels or media.
- The recorder records a `start` event when it is created, with sequence number 0, and holds it for
  its life, outside the 10 minutes and the count, so a follower that arrives late still learns what
  the client runs: `sdk` (the SDK's version), `app` and `build` when `createDiagnostics` is given
  `app: { name, build? }` (Python: `create_diagnostics(app=DiagnosticsApp(name, build))`), and the
  runtime. In TypeScript: `brands`, `platform` and `mobile` from `navigator.userAgentData` where it
  has them, each brand as its name and version, GREASE brands left out; else `userAgent`,
  `navigator.userAgent`; `node`, Node's version, in Node; and `webTransport`, whether the runtime has
  a `WebTransport`. In Python: `python` (the interpreter's version), `implementation` (such as
  `CPython`) and `platform` (`platform.platform(terse=True)`, such as `Linux-6.8.0`), and no
  `webTransport`, since the Python SDK has no WebTransport client
  ([ADR 0004](../docs/adr/0004-python-dialing-end-speaks-native-quic.md)). `events()` returns it first.
- What the recorder holds is the application's to read (`events()`, `snapshot()`) before any
  connection: a client whose first connection fails publishes nothing, so the application can send
  what it holds to its own server instead. The SDK sends it nowhere else.
- A stats section is a name and a function read at each snapshot. A snapshot is every section's
  value by name; a section whose function throws reads `{ "error": message }`.
- A scope (`scope(name)`) is the same recorder under a name: its events carry `source`, the name
  (a scope of a scope joins the names with `/`), and its section names are prefixed with the name
  and a dot. The SDK pieces that take a `diagnostics` option report into the recorder or scope they
  are given.
- `publishDiagnostics` registers `diag.events` and `diag.stats` on the publication it is given (a
  publisher, a supervised publisher, or a root published on a
  [supervised relay](#supervised-relay), such as the client's diag path) and writes them through a frame writer under frame
  grouping, so a write without relay demand is skipped. Each object is one group, sent as a
  keyframe, and its payload is UTF-8 JSON:
  - `diag.events`: `{ "instance", "backlog"?: true, "events": [event, ...] }`. Each time the relay
    subscribes to the track (its first subscription and every replacement), everything the
    recorder holds goes first, marked `backlog`, in objects of 200 events (more each when it holds
    over 6,400, so a replay is at most 32 objects); after that each event goes in an object of its
    own as it is recorded, while the track has demand. An event recorded before the replay is sent
    rides in the replay. Right after a replacement subscription a few live events can still arrive
    ahead of its replay, so a follower that needs order sorts by `seq`.
  - `diag.stats`: `{ "instance", "t", "stats": snapshot }`, once a second while the track has
    demand (`statsIntervalMs`; Python `stats_interval`, in seconds).
  - Both tracks declare a Default Publisher Priority (`0x0E`) behind every media default, so they
    never hold media up on the publisher's congested uplink ([send order](#send-order)): 224 for
    `diag.events` and 240 for `diag.stats` by default, inside the 128 to 240 that
    draft-jennings-moq-metrics-03 gives metrics. Each is an option, an integer from 0 to 255.
    moq-relay 0.17 orders what it sends a follower by the follower's subscriber priority alone.
  - `diag.stats` declares an OBJECT_DELIVERY_TIMEOUT (`0x02`) of two stats intervals, and only
    the newest snapshot waits behind the one being written, so a snapshot that cannot go out in two
    intervals is dropped instead of queued: the next one supersedes it. `diag.events` declares
    none, because an event is not superseded and a lost one is gone until the next replay.
  - An event or a section value JSON cannot encode (a BigInt, a cycle; in Python also any value of no
    JSON type, such as a set or bytes) is sent as `{ "error": "not encodable as JSON" }` in its place,
    an event keeping `t`, `seq`, `kind` and `source` (a `source` only when JSON can encode it: the
    root recorder keeps whatever `source` the application gives); the rest of the object is sent as
    it is. A
    float that is not finite is sent as `null`, as `JSON.stringify` writes it, in both SDKs.
- Demand is the relay's own subscription, shared by every follower, so a follower that subscribes
  while another already does gets live events but no replay from the client; a location filter on
  its subscription asks the relay for the groups it still holds.
- `followDiagnostics` wants both tracks on a supervised subscriber or a supervised relay
  (following generations when asked), delivers each recorder's events once (a replay repeats
  sequence numbers already delivered), and skips objects that are not valid JSON of these shapes.
- Reading the tracks takes read access to where the client publishes them. On a diag path of its own
  that is the `diag` subtree alone; a client that publishes them on its media broadcast instead
  exposes its media to anyone who reads them, and a central collector with a credential that reads
  every client's broadcast is for debugging only.
- What the SDK reports into a `diagnostics` option, in both SDKs unless an item says otherwise. An
  error in an event is a RelayError's code and phase, or an error's name (Python: its class name), then its message, with `jwt=` values and JWT-shaped strings redacted,
  at most 300 characters. Where an event has `code` beside it, that is the RelayError's code, or
  the error's name, with nothing but letters, digits, `_`, `.` and `-`, at most 64 characters: what
  CMCD's `ec` carries.
  - A supervised publisher, under its scope `publisher`, a supervised subscriber, under
    `subscriber`, and a supervised relay, under `relay`: a `link` event on each status change
    (`status`; `framing`, the transport's framing, and `relay`, the endpoint's host and port, when it
    goes live; `error`, what ended the last connection, with `code`), and a `link` section (`status`, `framing`,
    `relay`, `connects`, and the `generation` of a publisher or relay). The section holds `framing` and
    `relay` only while the status is `live`, and they are the connection serving then: a rotation's
    replacement once it takes over, never an attempt still connecting or one the supervisor discarded,
    and neither while reconnecting or closed. Before
    [#382](https://github.com/muxinc/relay-sdks/issues/382), 0.6.0 named the field `carrier` on the
    `link` and `dial` events and in the `link` section, and kept the last connection's values in
    the section while reconnecting. `relay` is never the path or
    the query, which can carry the token; it joins a client's lines with that relay's logs. The publisher and the relay add a `generation` event for each generation
    they serve, a reconnect's or a rotation's; a subscriber's connections serve no namespace, so it
    reports none.
  - Each of them also reports a `dial` event for every connection attempt, its first and each
    reconnect's or rotation's, as it ends: `attempt` (from 1), `framing` (the transport's framing:
    the one that came up, or on a failure the last one dialed), `relay` (the host and port, as
    above), `ms` (from the attempt's start, the token's fetch included, to its outcome) and
    `outcome`: `ok`, `timeout` (`CONNECTION_TIMEOUT`), `refused` (`UNAUTHORIZED`) or `error`, each but
    `ok` with `error` as above. An attempt the client's own `close()` cut short is not reported. A
    field the attempt never reached is absent: no `relay` when the token never came, no `framing`
    before a transport was made. When the transport factory fell back to a second transport
    (`withWebSocketFallback` starting its WebSocket dial, `@caprid/relay-websocket`; TypeScript only,
    since Python has no fallback factory), a `fallback` event comes first: `attempt`, `from` and `to` (the framings), and `reason`: `unavailable` (no
    usable `WebTransport`, or the runtime refused the dial, with `error`), `slow` (its handshake had
    not completed within the WebSocket delay, 250 ms by default, or the relay's SETUP had not arrived
    over it within 2 seconds, with `error`) or `failed` (the handshake failed, or the session moved
    to the WebSocket, with `error`), and
    `toError` when the WebSocket dial failed while WebTransport could still carry the attempt. It is
    reported whichever dial then won, and whether the attempt succeeded: a WebSocket dial stuck
    behind a proxy reads as a `fallback` then a `dial` that timed out on `websocket`. A factory
    tells the supervisor through a `fallback` field beside its `framing`, read when the attempt
    ends; the SDK does not import the WebSocket package. Python's connection attempt fills in what
    it reached for the supervisor through an internal context variable, so the public connect
    functions take no extra argument.
  - A `publication` event when the publisher or relay publishes a root (`what: 'published'`) and
    when its publication closes (`closed`), with the root as `namespace`, so a client's diagnostics
    name what it publishes; each generation adds its field, as the `generation` events say. A
    `want` event's `subscribed` names what the client reads, with `namespace` and `track`.
  - While a connection is live, a `transport` section from the transport's `getStats()` (Python
    `get_stats()`, which may also answer synchronously), where it has one, read about once a second
    and cached, so a snapshot never waits for it. Each field is
    present only when the runtime gives it, units in the names: `rttMs`, `rttVarMs` and `minRttMs`
    (WebTransport's `smoothedRtt`, `rttVariation` and `minRtt`, to a tenth), `sentBytes`,
    `receivedBytes`, `sentPackets`, `receivedPackets`, `lostPackets`, `lostBytes`, `sendRateKbps`
    (`estimatedSendRate`, bits per second, over 1000) and `atSendCapacity`. Chromium gives the three
    RTTs and the send rate, none of the counters (its WebTransportConnectionStats has only those and
    the datagram counters). The WebSocket transport and the native QUIC transport
    (`@caprid/relay-quic`) give none: QMux hides the WebSocket's `bufferedAmount`, and the native
    addon exposes no connection stats, so no section. Python's aioquic transport
    (`caprid_relay.quic`) gives the three RTTs once a first RTT sample has arrived (aioquic's
    smoothed RTT, RTT variance and minimum RTT), `sentBytes` (UDP payload bytes sent),
    `receivedBytes` (UDP payload bytes received, which the SDK counts because aioquic stops counting
    once a path is validated), `sentPackets` (packets built, ACK-only ones included), `lostPackets`
    and `lostBytes` (what aioquic's loss detection declared lost, which the SDK counts by wrapping
    its loss hook), and `sendRateKbps`, aioquic's pacing rate: its congestion window over the
    smoothed RTT. It has no `receivedPackets` (the SDK sees datagrams, not packets) and no
    `atSendCapacity`. All of these are aioquic internals, pinned by the SDK's tests. There is no section until a read gives at
    least one of the fields, and none while a read gives none (an empty section would read as a
    transport that measured nothing). The section leaves when the connection ends.
    The three RTTs are what qlog's `quic:recovery_metrics_updated` calls `smoothed_rtt`,
    `rtt_variance` and `min_rtt` (draft-ietf-quic-qlog-quic-events); a `dial` is qlog's
    `quic:connection_state_updated` from `attempted` to `handshake_complete` or `closed`.
    draft-pardue-moq-qlog-moq-events (-03) has no event for a connection, its endpoint or its
    transport, so the names here are the SDK's own; the format is not qlog's.
  - The supervised subscriber and the supervised relay also report a `want` event at each turn of
    a want's life: `what` is `subscribed` (with the `namespace`), `first-object` (`firstObjectMs`,
    once per want: from the `want` call to its first object), `publisher-done` (`statusCode`),
    `restarted` (`reason`), `switched` (`from`, `to`, and `firstObjectMs`: from the replacement's
    SUBSCRIBE to the object that cut over, the wait a layer move spends on a keyframe) or `error`
    (with `code`). A want's `onSubscribed` is told where the subscription was made, `namespace`
    and `track` (Python: `on_subscribed(info, namespace, track)` for a callback that takes a third
    positional argument, `on_subscribed(info, namespace)` for one that does not).
    A `restarted` for `catch-up` adds `behindMs` when the want's objects carry a LOC Timestamp: the
    latest object's arrival delay (arrival time less media time) over the least since the
    subscription was accepted, which is how much later than its best the want was receiving, so no
    clock sync is needed. Their `wants` section has each want's `track`, whether it is
    `subscribed`, the `objects` delivered, its `restarts` and the last restart's reason,
    `firstObjectMs` once there is one, `groupResets` (subgroup streams reset before their end) and
    `deliveryTimeouts` (of those, the ones reset with DELIVERY_TIMEOUT, `0x2`, read from the stream
    error's `streamErrorCode`, Python `stream_error_code`, [TA-22](transport-adapter.md#error-shape)). A want that is unwanted
    or fails for good leaves the section, and every want leaves it when the subscriber or relay
    closes.
  - What a client cannot see of a give-up: a group the relay never opens a stream for (it dropped
    it for a slow subscriber, or the publisher's stream was reset before the relay forwarded any of
    it) reaches the client only as a group ID it never gets, which the frame reader's sequencer
    counts in `skippedGroups` once it passes over it, not as a reset. Whether moq-relay passes the
    publisher's DELIVERY_TIMEOUT code on to subscribers, rather than its own, is not measured, so
    `deliveryTimeouts` counts the code the subscriber received, not who timed out.
  - A frame writer, under the scope it is given: a `send` section with the track's `demand`, the
    writer's `objects`, their payload `bytes`, `groups` and `backlog`, how many frames ended each way
    (`outcomes`), `slowWrites`, writes that took over 100 ms from the call to the outcome,
    `keyframeRequests`, the times it came to need a keyframe after its start (each call of
    `onKeyframeNeeded`, Python `on_keyframe_needed`), and `inputGaps` and `longestInputGapMs`, gaps in the media timestamps of the
    frames handed to it, judged by the arrival-gap rule below: frames lost before the writer, at the
    encoder, while everything after it looks healthy. Each is an `input-gap` event (`ms`). A gap counts
    only while the relay wants the track: a frame handed over without demand is not measured, and the
    end of demand (a `false` from the track's demand changes) forgets the latest media time, so the
    first frame after demand returns is measured from nothing. An encoder may idle a track nobody
    subscribes to (a simulcast layer), and that idle time is not frames lost. A frame's
    media time is its `timestampUs` (Python: a `timestamp_us` attribute), else the LOC Timestamp (`0x10`) among its properties in the
    Timescale (`0x08`) beside it, microseconds without one; a frame with neither is skipped. An interval
    is measured from the latest media time so far, so frames in decode order (B-frames) are no gap; a
    timestamp at or behind it is not one either, and one over a second behind it starts a new timeline,
    measured from there. Removed when the writer closes.
  - A frame reader, under the scope it is given: a `receive` section with what it reads, once a
    want says (`namespace`, joined with `/`, and `track`, from its `onSubscribed` and each move's
    `onSwitched`; a reader on a plain subscription has neither), the `objects` read and
    their payload `bytes`, `sinceObjectMs` (how long since the latest object, across restarts, once
    there is one), the `arrivalGaps` and `longestGapMs`, `reordered` (objects that arrived
    after a later group or object of the same subscription) and `longestReorderWaitMs` (the longest
    one arrived after the first object that overtook it), `delaySpreadMs` (below), and the
    sequencer's `stats` when it has them, as `sequencer` (Python's `FrameSequencerStats` under the
    TypeScript names, `skipped_groups` as `skippedGroups`; it has no `early`); an
    `arrival-gap` event (`ms`) when the silence before an object is longer than 250 ms and than eight
    times the moving average of the ordinary intervals. That average starts from the median of the
    first four intervals, before which no gap is judged, so a slow cadence is learned rather than
    reported. A gap counts only within one subscription's delivery: the silence around a Restart or
    Move is not a gap, nor is the silence before an accepted subscription's first object (each
    `onSubscribed` starts the measure over), so a reader the application keeps across wants counts
    no gap for the time between one want ending and a later want's first object. A Restart or Move
    starts the reorder count's order and the delay spread over, as does a later subscription that
    restarts the sequencer (one accepted after the reader read objects). `delaySpreadMs` is `{ p50, p95, max }`, by
    nearest rank, over the objects of the last five seconds that carry a LOC Timestamp: each one's
    arrival time less its media time (in the Timescale the object or the track declares,
    microseconds without one), less the least of them in the window, so the two clocks need no
    sync. It is absent with no such object in the window. Removed when the reader closes.
  - Counters are cumulative from the piece's start. [CMCD](#cmcd) is derived from them.
  - `watchPage(diagnostics)`, in a browser, TypeScript only: a `page` event on each change, with `what`: `visible` or
    `hidden` (`visibilitychange`), `freeze` or `resume`, `pagehide` or `pageshow` (with `persisted`,
    whether the page goes into or comes back from the back/forward cache), `online` or `offline`,
    and `connection` (`effectiveType`, `rttMs`, `downlinkMbps`) when `navigator.connection` changes,
    where the browser has it; and a `page` section: `visibility`, `hiddenMs` (cumulative, the
    current stretch included), `freezes`, `online` and the connection's fields. A background tab's
    timers are slowed, which looks like network trouble, and a frozen or cached page looks like a
    client that left. Where there is no `document` it records nothing. It returns the function that
    stops.
  - `watchAudioInput(diagnostics, input)`, for an audio player input, TypeScript only (`moq_media`
    has no audio player input): an `audio` section with the
    input's stats, and, from a look every 100 ms, one event per episode of filled audio (concealed
    or synthesized instead of received) once 300 ms pass with none: `audio-dropout` for 250 ms or
    more of filled audio, `audio-conceal` for 60 ms or more, with the episode's `ms`,
    `concealedMs`, `synthesizedMs`, `underruns` and `late`.

### CMCD

Both SDKs. `publishCmcd(diagnostics, publication, options?)` (Python
`publish_cmcd(diagnostics, publisher, **options)`) publishes a third track, `diag.cmcd`, on the same
publication as `diag.events` and `diag.stats`: CMCD v2 (CTA-5004-B) Event
mode records, one per remote media track at each trigger, derived from what the recorder already
holds. The records are in the shape draft-wilaw-moq-cmcd-event-timeline-00 gives them, so they are
**record-compatible, not conformant**: the draft has a broadcaster's MSF catalog ask for the track
in `publishTracks` (its namespace and name, packaging `eventtimeline`, eventType
`urn:cta:cmcd:2026`, a `cmcdConfig`), and the SDK reads no catalog yet. The application calls
`publishCmcd` with the configuration itself, and the track goes on the client's diag path.
Catalog-driven `publishTracks` (CMCD, and later `moqlog` and `moqmetrics` tracks) is the route to
conformance. CMCD has no keys for send-side, link, transport or call signals (RTT, loss, dial
attempts, fallbacks, input gaps); those stay in `diag.events` and `diag.stats`. Both SDKs derive the
records by the same rules from the same sections and events, and write the same bytes:
`spec/vectors/cmcd.json` holds cases both test suites check (a framed record, a batched group, a
record with application keys), the track's properties, the banned keys and objects a follower skips.

- Framing. Each group is one object, sent as a keyframe, whose payload is UTF-8 JSON: an MSF Event
  Timeline array (draft-ietf-moq-msf-02 §8) of records `{ "T", "data" }`, each with the `T` index
  alone, the wall clock in milliseconds since the epoch when the record was triggered. `T` is CMCD's
  `ts`, which `data` never carries. A group holds one record unless batching is on. Group IDs start at
  0 and go up by one per group written; a group that fails is not reused, as on any track.
- Values. The draft says every `data` value is a string holding the CMCD value, but its own example
  carries numbers (`"bl": 4068`, `"bsd": 321`). The SDK follows CTA-5004-B's types instead: an
  Integer or Decimal is a JSON number, a Boolean is `true`, a String or Token is a JSON string of the
  bare value (no Structured Field quotes), and an Inner List is a JSON string holding the list's
  Structured Field text, as the draft's `"br": "(5000;v 320;a)"`. So `bl` reads `"(200;a)"`, where
  the draft's example has a number. Keys go in alphabetical order (CTA-5004-B §4.1, item 10). `v` is
  2 and `e` the trigger, in every record: the draft requires `v`, and CTA-5004-B §2.2 requires the
  event key on every Event mode report.
- Demand, as for the other two tracks: nothing is sent while the relay has no subscription to
  `diag.cmcd`, a trigger without demand makes no record, and nothing is replayed. A batch still
  gathering when demand goes is dropped.
- Priority. `diag.cmcd` declares a Default Publisher Priority of 232 by default (option `priority`),
  between `diag.events` (224) and `diag.stats` (240). A record is small and comes at most every few
  seconds, and it carries starvation durations and error codes that are reported once, so losing one
  loses them, unlike a snapshot the next supersedes; it still goes behind the events it summarizes. It
  declares no delivery timeout, for the same reason.
- Configuration, after the draft's `cmcdConfig`. Python spells each option in snake case, takes its
  durations in seconds, and raises a ValueError where TypeScript throws a RangeError:
  - `events`: the triggers, a non-empty array of `t`, `ps`, `e` and `b`, all four by default. The
    draft's other events (ads, mute, player size, content and bitrate changes, custom) are a
    RangeError: the SDK cannot see them.
  - `intervalMs` (Python `interval`, seconds): how often a `t` record goes, 30000 by default. Below
    5000 counts as 5000, as the draft's §6 asks a client to coerce a low interval.
  - `enabledKeys` (Python `enabled_keys`): the keys a record may carry. Default every key the SDK derives (the table below).
    `v` and `e` go in every record whatever it says, and so does a key CTA-5004-B requires beside an
    event: `sta` with `ps`, `ec` with `e`. A key the draft bans (`ab`, `cmsdd`, `cmsds`, `d`, `dl`,
    `h`, `lab`, `nor`, `nr`, `ot`, `rc`, `rtp`, `sf`, `smrt`, `su`, `tab`, `ttfb`, `ttfbb`, `ttlb`,
    `url`, and `ts`) is a RangeError, and none is ever sent.
  - `sid`: the session ID, 1 to 64 characters; by default the recorder's `instance`.
  - `batchCount` and `batchIntervalMs` (Python `batch_count`, and `batch_interval` in seconds): records gather in a group until there are `batchCount` of
    them, or `batchIntervalMs` has passed since the group's first record, whichever comes first.
    Records left over when `batchCount` writes a group start a group of their own, timed from then.
- Remote tracks. A remote media track is a frame reader whose `receive` section names what it reads,
  which a want's reader does. Its `cid` is that namespace and track joined with `/`: the namespace the
  current subscription was made on, the generation's when following one, so it is the broadcast path
  the relay serves and joins with the relay's own logs, and it changes when the publisher's
  generation does. Longer than CTA-5004-B's 128 characters, its last 128 are kept. Its type token is
  `a` when an `audio` section (`watchAudioInput`) sits under the same scope, and `v` otherwise. A
  Python reader learns what it reads from its want's `on_subscribed`, which passes the track as a
  third argument to a callback that takes one, as the frame reader's does.
- Triggers. A `t` every interval and a `b` (the page went to the background or came back, from the
  `page` events `hidden` and `visible`) make one record per remote track. A `ps` makes one for the
  track whose `sta` changed; the tracks are looked at once a second while `diag.cmcd` has demand,
  and the first look learns each state without a record (a track that appears later makes one with
  its first state). Every other trigger looks too, and a change its look saw first makes its `ps`
  records right after its own. An `e` is made at once when a want fails
  for good, for its track, or when a `link` event carries an error, for every track. With no remote
  track, a trigger makes one record without `cid`. An error whose `e` is not among the events, or
  that comes without demand, is held: a want's for its track's next record, the connection's for
  each track's next record, kept across a move (and, while there is no track, for the tracks the
  next look finds, or else the next record without a track). A want that fails after its reader
  has closed still gets its record, with its `cid`, `ec` and `sta` `f`.
- The keys, each sent only when known:

  | Key | Type and unit | From |
  | --- | --- | --- |
  | `v` | Integer | 2 |
  | `e` | Token | the trigger: `t`, `ps`, `e` or `b` |
  | `sid` | String | the `sid` option, else the recorder's `instance` |
  | `sn` | Integer | from 0, one per record of this publication |
  | `st` | Token | `ll`, low-latency live |
  | `cid` | String | the track's namespace and name |
  | `sta` | Token | audio: `p` while the input's `playing`, else `r` once it has played (`playStarts`), else `s`. Video: `s` before its first object, `r` once the reader's `sinceObjectMs` is over a second, else `p`. `f` once its want failed for good, until a want subscribes or moves to it again |
  | `br` | Inner list, integer kbps | the track's payload bytes over the looks of the last 10 seconds (spanning at least one), times 8 over 1000; absent when none arrived. Looks stop without demand, so after a stretch without it the rate starts again |
  | `mtp` | Inner list, kbps to the nearest 100 | every remote track's `br` rate summed by type, `(1700;v 0;a)` |
  | `bl` | Inner list, ms to the nearest 100 | audio: the input's `bufferedUs` |
  | `tbl` | Inner list, ms to the nearest 100 | audio: the input's `jitterTargetUs` |
  | `dfa` | Integer | video: the sequencer's `late` plus `behind` |
  | `bs` | Boolean | a starvation since the track's last record, or `sta` is `r`; only when true |
  | `bsa` | Inner list, integer | the track's starvations since the session's start |
  | `bsd` | Inner list, integer ms | each starvation since the track's last record, its duration, reported once |
  | `bsda` | Inner list, integer ms | the starvations' durations summed since the session's start |
  | `bg` | Boolean | a `page` section reads `hidden`; only when true |
  | `ec` | Inner list of strings | the `code` of each error since the track's last record: its want's, and the connection's, each reported once per track |
  | `msd` | Integer ms | the session's first `first-object` event's `firstObjectMs`, once per `sid` |

  How each estimate is made. `br` is CTA-5004-B's encoded bitrate of the current representation,
  which a player would read from a manifest; with no catalog, the SDK takes the rate at which the
  track's payload arrives, which is its encoded bitrate while delivery keeps up, reads low while the
  track starves or restarts, and counts no framing. `mtp` sums the same rates over every track, so it
  is what arrived, a lower bound on what the link could carry. A starvation is CTA's change to
  rebuffering: for audio an `audio-dropout` event (250 ms or more of concealed or synthesized audio:
  the player conceals shorter gaps, so a reader's own arrival gaps are not starvation), for video an
  `arrival-gap` event (over 250 ms and eight usual intervals with no object, which stops the
  picture). A publisher that stops sending on purpose, a muted microphone or a camera turned off,
  reads as starvation and `r` too; an application that knows better overrides the keys. `sta` for
  audio follows the jitter buffer: one that ran dry refills to its target before it plays again,
  which is CTA's rebuffering. `msd` runs to the first object, not to the first rendered frame, and
  `dfa` counts the frames the sequencer dropped before the decoder, not the video player's own drops.
  Starvations and errors count from the events the recorder still holds when `publishCmcd` starts.
- In Python, the SDK records no `audio` or `page` section and no `audio-dropout` or `page` event:
  `moq_media` has no audio player, and there is no page. So a Python client's tracks are `v`, as a
  Node client's are, and it derives no `bl`, `tbl`, audio `sta` or audio starvation (`bs`, `bsa`,
  `bsd`, `bsda` for an `a` track), no `bg`, and makes no `b` record, unless the application records
  those sections and events itself in TypeScript's shapes (they then follow by the same rules), or
  sets the keys with `keys`. Everything else in the table comes from what the Python SDK records.
- Left out, because the SDK cannot know them honestly: `ltc` (needs the publisher's and the client's
  clocks in sync), `pt` (the SDK renders nothing, so it has no playhead), `pb`, `tb`, `lb` and `tpb`
  (no catalog, so no ladder), `pr` (the player's rate is the application's), `cs` and `cen`; and the
  `sta` tokens `k`, `a`, `e`, `q` and `d` (seeking, paused, ended, quit, preloading), which only the
  application sees.
- Application keys. `keys(track)` is called for each track's record with its `cid`, `namespace`,
  `track`, `type`, `scope` and the trigger (Python: a frozen `CmcdTrack`), and returns keys to add or
  override, `undefined` (Python `None`) to leave one out, such as Huddle's video freeze count. A
  callback that throws is logged, and the record goes without its keys. `v`, `e`, `sn` and `sid` stay
  the SDK's. An
  application's `sta` on a `ps` record and `ec` on an `e` record stand; left out, the SDK's go back
  in, since CTA-5004-B requires them there. A returned
  key goes in only when `enabledKeys` lists it and it is one the draft allows, or a custom key (with a
  `-`, a string of at most 64 characters, as CTA-5004-B §4.1 asks); a value that is not a number,
  string or boolean is left out.
- `followDiagnostics` given `onCmcd` (Python `on_cmcd` in `FollowDiagnosticsHandlers`) also wants
  `diag.cmcd` and delivers each object's records, and skips an object that is not an array of records
  with a numeric `T` and `v` 2. Without it, it does not want the track, which a client publishes only
  with `publishCmcd`.

## Package boundaries

- The optional TypeScript Mediabunny adapter depends on the media format package and declares
  Mediabunny as a peer. Neither the core, format package, nor product SDK depends on the adapter.
- The generic media format package depends only on the core, imports no product or transport
  library, and owns no encoder outside a module behind an optional extra that its root does not
  import: Python's `moq_media.opus`, on PyAV (ADR 0006). The core imports nothing from the media
  package.
- The product package does not depend on the media format package either. Its media policy pairs
  with it structurally: a frame carries its own properties, and the frame reader drives a sequencer
  it is given.

- Each language has a product package that owns the Relay API and the authentication convention,
  and a generic MOQT core package that is protocol-only.
- The core has no runtime dependencies, no knowledge of Relay, and no player, UI, or media engine
  imports. It works over an abstract transport that the product package supplies.
- In TypeScript, transport adapters are separate packages the application passes in as
  `createTransport`, and the product package has none as a dependency. `@caprid/relay-quic` is an
  optional peer, which the Node entry point `@caprid/relay/node` loads when no `createTransport` is
  given (ADR 0002). The WebSocket adapter is the only TypeScript package with a third-party runtime
  dependency, `@moq/qmux` at an exact version (ADR 0005).
- Python's product package ships its adapter, the aioquic native QUIC client `caprid_relay.quic`,
  and depends on aioquic (ADR 0004). The core imports no transport library.
- Each language enforces this mechanically in its check task.

## Tooling conventions

Live tests and examples in every language read the same environment:

| Variable | Meaning |
| --- | --- |
| `RELAY_TOKEN` | Relay JWT. When absent, tooling prompts with input hidden. Never written to disk or printed. |
| `RELAY_URL` | Overrides the default endpoint in `protocol.json`. Must be https and must not carry the token. |
| `RELAY_SUB_URL` | Live tests only: the subscribers' relay, for a cross-relay run. Defaults to `RELAY_URL`; same rules. |
| `RELAY_NAMESPACE_PREFIX` | Namespace prefix the token authorizes. Live tests append a random field so runs never share relay state. |

## Live smoke test

Each SDK ships an opt-in test against a real relay, excluded from the default check. It publishes
and subscribes on the same random namespace, then asserts:

1. A publisher connection and a subscriber connection both open with the supplied token.
2. Once the publisher's `announced` settles, subscriptions to two tracks on the namespace are
   accepted, retrying the fresh-namespace rejection while the announce propagates. A
   [supervised subscriber](#supervised-subscriber)'s wants make them and never resubscribe
   during the run.
3. Binary payloads, an empty payload, and a text payload all arrive intact. Each is written once,
   after a warm-up marker the subscriber drops has arrived on that track: a `SUBSCRIBE_OK` does not
   mean the path to the publisher is ready ([a viewer on another relay](relay-interop.md#a-viewer-on-another-relay)).
   The report records the warm-up writes.
4. Closing one track writer does not affect delivery on another track.
5. A late subscriber decodes `LARGEST_OBJECT` from a populated track's `SUBSCRIBE_OK` and receives the next live object.
6. The subscriber's [discovery](#discovery) on the namespace's parent prefix reports the namespace
   `announced` once the publisher's `announced` settles, then `unannounced` after the publisher's
   clean `close()`, and nothing else for that namespace. The report records how long the withdrawal took.
7. A want following a [supervised publisher](#supervised-publisher)'s root receives the first
   generation's objects. When a second supervised publisher starts on the same root while the
   first is still up, the want moves to the newer generation make-before-break. Both generations
   beat one shared counter every 50 ms, and the want cuts over once a beat of the new one is within
   a few of the latest delivered, with a 1 s drain. It reports one `onSwitched` and no
   `onRestarted`, and no beat number is missing across the move, on one relay and across two. The
   report records how long the move took. Closing the second track with both publishers still
   connected reports one `TRACK_ENDED` and one `publisher-done` restart. No cached object or
   second completion arrives in the next second.
8. A [switchable subscription](#switching-tracks) moves from one layer to another
   make-before-break. The layers carry the same frame numbers, one group per frame, and no frame
   number is missing across the cutover. The report records how long the cutover took.
9. A room-rooted endpoint, whose path is the run's namespace (built with `roomEndpoint` /
   `room_endpoint`, so the namespace prefix must hold only
   [room fields](#room-rooted-endpoints)), takes namespaces relative to that path
   ([subscribing](#subscribing)). A publisher on each form and a subscriber on each form
   receive each other's objects, discovery on each form names both publishers in its own form,
   and the relay refuses an absolute namespace on the rooted connection without delivering any of
   the room's objects. The report records how long discovery took and the refusal.
10. All connections close cleanly once the test closes them.

Adding an assertion here means adding it to every SDK's smoke test. The TypeScript test runs the
same scenario over each transport it ships: native QUIC in Node, WebTransport in Chromium, and QMux
over WebSocket in Node and Chromium, with WebTransport in Firefox, WebKit and Firefox over WebSocket,
and the WebTransport-to-WebSocket fallback on request (`RELAY_RUNTIME`).
See [relay interoperability](relay-interop.md#reproduce-against-a-local-relay) for a local moq-relay test.

## Not yet specified

Datagram reception, discovery of tracks within a namespace (namespace discovery is [specified](#discovery)),
and player adapters (such as a Video.js playback adapter over the headless players in
[Media subscribing](#media-subscribing)) are not implemented in any SDK and have no contract yet. Add them here when the first SDK gains them.

## Draft-22 protocol boundaries

- `MAX_REQUEST_ID` and `REQUESTS_BLOCKED` were removed after draft-16
  ([draft-22 Appendix A.6](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#appendix-A.6)).
  They are not draft-22 request-budget messages. Unknown control messages terminate the session,
  as required by [Section 9](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-9).
- An unrecognized wire Object Status terminates the session with `PROTOCOL_VIOLATION`, following
  [Section 11.1.1](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-11.1.1).
  The `UNKNOWN_OBJECT_STATUS` stream-reset code has a different meaning: a FETCH publisher cannot
  determine whether an object exists ([Section 12.5](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-12.5)).
  Ordinary subgroup transport resets remain per-stream delivery events.
- Only an Object with status Normal can have properties
  ([Section 11.1.2](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-11.1.2),
  [#514](https://github.com/muxinc/relay-sdks/issues/514)).
  - On receipt, a subgroup object whose status is not Normal and whose Properties block is not empty
    terminates the session with `PROTOCOL_VIOLATION`. The object is not delivered, and the
    subscription sees the session close, not a subgroup reset. An empty Properties block on such an
    object is accepted, because a subgroup stream with the PROPERTIES bit writes one on every object.
  - A publisher never sends one. A group writer's `write`, `writeText` and `writeJSON` refuse an
    end-of-group or end-of-track status together with an empty payload and a non-empty property
    list. They raise `RangeError` (TypeScript) or `ValueError` (Python) with the other argument
    checks, before the group's state is read and before anything is written, and the group stays
    usable ([Arguments](#arguments)). The core subgroup writer refuses the same object with a
    protocol error as a second barrier, for a caller that writes through `@caprid/moq-core` or
    `caprid-moq-core` directly. It sends nothing of the refused object and does not close the session.
  - The status is on the wire only when the payload is empty
    ([Section 11.1.1](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-11.1.1)),
    so an object with a payload is Normal whatever status the caller named, and it keeps its
    properties.
  - Nothing else can carry the combination. A track writer's `write`, `openGroup` with a first
    object, and the media frame writer send only Normal objects. An object in a FETCH response has
    no status field, and its end-of-range markers have no Properties block. Datagrams are not
    read ([Not yet specified](#not-yet-specified)).
- A publisher retains no objects of a written track, so it serves no fills for one
  ([Section 3.4](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-3.4)).
  A [stored track](#stored-tracks) serves its fills and FETCHes from the application's reader; the
  rest of this bullet and the next are about written tracks.
  A SUBSCRIBE or REQUEST_UPDATE with `FILL_PARAMETERS` is answered as if the parameter were absent
  (SUBSCRIBE_OK, or REQUEST_OK for an update), and nothing about the subscription changes. Neither
  SDK publisher reports a Largest Object there (only in TRACK_STATUS_OK, below), so every fill range is empty and no fill fetch stream
  opens. The TypeScript core's publish session can report one (`getLargestObject` on a registered
  track, for embedders such as Video.js). It then sends `LARGEST_OBJECT` in SUBSCRIBE_OK and
  REQUEST_OK, and fails a nonempty fill the way
  [Section 3.4.1](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-3.4.1)
  requires: it opens a fill fetch stream, writes the FETCH_HEADER (committed where the transport has
  `commit()`), resets it, and counts it in PUBLISH_DONE's Stream Count.
- A publisher connection serves SUBSCRIBE, SUBSCRIBE_NAMESPACE (the announce carrier) and
  TRACK_STATUS, and FETCH for a [stored track](#stored-tracks) (TypeScript). It answers PUBLISH with
  REQUEST_ERROR `UNINTERESTED` and every other request (FETCH for any other track, written or
  unknown, PUBLISH_NAMESPACE, SUBSCRIBE_TRACKS) with `NOT_SUPPORTED`: a non-relay endpoint may
  implement a subset and should answer the rest that way
  ([Section 1.6](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-1.6)).
  A subscriber connection answers SUBSCRIBE_TRACKS with `NOT_SUPPORTED` too.
- TRACK_STATUS_OK from either SDK publisher carries LARGEST_OBJECT once the track has written an object, as
  [Section 9.20.17](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-9.20.17)
  requires ("If Objects have been published on this Track the Publisher MUST include this
  parameter"). The publisher's SUBSCRIBE_OK still does not, so the two answers differ there,
  where [Section 9.13](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-9.13)
  says they carry the same parameters. Adding it to SUBSCRIBE_OK changes what every relay's
  upstream subscription sees and turns a fill request into a failed fill (below), and has not been
  tested against moq-relay ([publisher history](relay-interop.md#draft-22-location_filter-framing)).
  A TypeScript core track with `getLargestObject` answers TRACK_STATUS with that Largest Object, the
  same one its SUBSCRIBE_OK carries, and so does a [stored track](#stored-tracks), whose
  SUBSCRIBE_OK carries its Largest Object; moq-relay 0.17.9 accepts it and serves the fill
  ([measured](relay-interop.md#stored-tracks-and-fetch-on-0179)).

### Relay interop deviations

Four choices in the generic cores depend on how moq-relay treats the draft's teardown messages,
track aliases and request updates. All four conform to draft-22 (and draft-20). Each is recorded because the
relay's behavior, and for the first one its version, decides whether it works. The relay behavior,
the evidence and how to re-test are in [relay
interoperability](relay-interop.md#draft-22-deviations). Re-test against the relay before changing
one: on a relay older than 0.15.4 the first one aborts every viewer's track. Both SDKs agree on all
four, and the core module headers (`ts/packages/moq-core/src/protocol/publish-session.ts`,
`python/packages/moq-core/src/moq_core/publish_session.py`) state the same constraints.

1. **A subscription ends with PUBLISH_DONE, then FIN, which needs moq-relay 0.15.4 or later.**
   Draft-22 [Section 6.4.2.2](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-6.4.2.2):
   "the publisher of an Established subscription MUST send PUBLISH_DONE, before sending a FIN", and
   [Section 9.9](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-9.9):
   "A sender MUST NOT send PUBLISH_DONE until it has closed all streams it will ever open". This
   conforms. Every end the publisher chooses resets the subscription's data streams that are still
   open, writes PUBLISH_DONE with Stream Count set to the data streams opened for that
   subscription, and FINs the request stream:

   | end | PUBLISH_DONE status | reason |
   | --- | --- | --- |
   | closing a track writer, or the publisher | `TRACK_ENDED` (0x2) | `track ended` |
   | a replacement subscription supersedes an older one | `TRACK_ENDED` (0x2) | `superseded by a newer subscription` |
   | an unsupported REQUEST_UPDATE, after its REQUEST_ERROR ([Section 9.5.1](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-9.5.1)) | `UPDATE_FAILED` (0x8) | `unsupported subscription update` |
   | the subscriber FINs its direction while the subscription is live | `INTERNAL_ERROR` (0x0) | `subscriber closed its request stream` |

   No status names a replacement, and the relay finishes a track only on `TRACK_ENDED`. A
   subscription the subscriber cancels (a reset) gets no PUBLISH_DONE, and its open data streams
   are reset ([Section 3.1.2](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-3.1.2)).
   Once a subscription is ending no data stream opens on its alias, and one that finishes opening
   afterwards is reset and not counted. moq-relay 0.15.4 and later read the PUBLISH_DONE, wait for
   Stream Count data streams or a grace period (1 s), finish the track, and only then FIN their side
   of the request stream: a viewer receives an end-of-track object and PUBLISH_DONE status 2
   `track ended`. A session that closes before the relay has done so aborts the track, which a
   viewer sees as status 0 `internal error`, so closing the publisher waits for that FIN (the one
   Section 6.4.2.2 says a requester SHOULD send once the responder's FIN completes the request) on
   every subscription it ended before closing the transport (bounded, see deviation 2). The SDK
   subscriber sends that FIN too, once the publisher's FIN follows PUBLISH_DONE, so an SDK publisher
   facing an SDK subscriber directly closes without waiting out the bound. moq-relay 0.15.4 and later
   treat a FIN without PUBLISH_DONE as a failed request and abort the track. moq-relay 0.15.1 to 0.15.3 do the reverse:
   any byte after SUBSCRIBE_OK aborts the track, so every end these SDKs send reaches viewers as
   status 0 `internal error`, where a bare FIN finished the track. No behavior ends cleanly on both,
   and the SDKs cannot tell the versions apart (the relay's SETUP names only `moq-lite-rs`), so they
   require 0.15.4 or later.
2. **Neither connection sends GOAWAY.** Draft-22
   [Section 9.2](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-9.2):
   "An endpoint sends a GOAWAY message on its control stream to inform the peer it intends to close
   the session soon", and "A client MUST send a zero-length New Session URI in any GOAWAY". GOAWAY
   is optional, so omitting it conforms. The SDK sends none because it has no drain behavior: a
   GOAWAY written as the transport closes gives the peer nothing to act on. How the relay treats a
   client GOAWAY depends on its version: moq-relay 0.14.17 closes the whole session, and 0.15.1 and
   later record it and keep the session. Closing the publisher ends every subscription with
   PUBLISH_DONE and a FIN (deviation 1). It then waits, for up to the largest write deadline among
   its tracks, for the relay to acknowledge the connection's settling groups. Python also waits for
   the PUBLISH_DONEs and FINs to be acknowledged, so a short uplink outage at close does not send the
   session close while they are still in flight. After that it retracts the namespace with
   NAMESPACE_DONE, gives those writes a bounded window (250 ms), then waits up to 2 s for the relay
   to FIN its side of each ended subscription's request stream, and ends the session. None of these
   bounds reports an error when it expires. The 2 s covers the relay's 1 s grace plus a round trip. Against moq-relay the wait
   ends as soon as the relay has finished every track, typically within a round trip. Closing a
   subscriber connection closes the transport and writes nothing more on the control stream. The application observes nothing: the relay learns of the shutdown from the
   transport close, and from a publisher's PUBLISH_DONEs and retraction before it. A GOAWAY the relay sends
   is still received and handled on both connections. Sending GOAWAY becomes useful once the SDK
   can drain on it, which means giving it time to arrive before the transport closes. On relays
   older than 0.15.1 it would still close the session.
3. **A track alias is the peer's own request ID.** Draft-22
   [Section 3.1](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-3.1): "A
   publisher MAY assign the same or different Track Aliases to these subscriptions", and
   [Section 3.1.3](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-3.1.3):
   "The same Track Alias MUST NOT be used by a publisher to refer to two different Tracks
   simultaneously in the same session." This conforms, and narrows a MAY: every SUBSCRIBE_OK
   carries the SUBSCRIBE's request ID as the alias, which is unique for the session by
   construction, so an alias is never shared between subscriptions, of one track or of two. A
   request ID the peer reuses, or one with a client's (even) parity, closes the session with
   `INVALID_REQUEST_ID` before it can become an alias, as
   [Section 6.4.2.1](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-6.4.2.1)
   requires. The subscriber connection applies the same check to every request the relay opens,
   including the ones it rejects, before answering. moq-relay allocates server request IDs odd,
   from 1, so the parity check never fires against it. moq-relay 0.15.1 and 0.15.8 close the session with PROTOCOL_VIOLATION when one
   alias names two different tracks, and cancel the newer subscription when two live subscriptions
   to one track share an alias. Unique aliases avoid both. The application never sees an alias on
   the Relay surface. Nothing needs to change unless the SDK serves concurrent subscriptions to one
   track, which
   [ADR-0001](../docs/adr/0001-one-relay-subscription-per-track.md) rules out today.
4. **`update()` sends REQUEST_UPDATE, which moq-relay does not implement.** Draft-22
   [Section 9.5](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-9.5):
   "The receiver of a REQUEST_UPDATE MUST respond with exactly one REQUEST_UPDATE_OK or
   REQUEST_UPDATE_ERROR message indicating if the update was successful", per-request names for
   REQUEST_OK and REQUEST_ERROR ([Section 1.5](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-1.5)). This conforms: each `update()` on an accepted
   subscription writes one REQUEST_UPDATE, with its own Request ID, on that subscription's request
   stream. A REQUEST_OK reaches `onUpdateOk` / `on_update_ok`, and a REQUEST_ERROR reaches
   `onError` / `on_error` and ends the subscription. moq-relay answers neither, from 0.14.17 through
   0.17.0: after SUBSCRIBE_OK it only polls the request stream for closure, any inbound byte counts
   as a close there, and it then takes its normal end path, dropping its upstream demand and
   writing PUBLISH_DONE status `TRACK_ENDED` (0x2) `track ended`. A viewer that calls `update()`
   therefore gets `onPublisherDone` / `on_publisher_done` within one round trip and no further
   objects, whatever the update carried (a subscriber priority, `forward` 0, or nothing), and
   `onUpdateOk` / `on_update_ok` never fires. As after any done, the subscription's `ended` stays
   pending until it is cancelled or the connection closes. The session stays open, and a new
   subscribe on the same connection works. So against moq-relay a pause is a cancel followed by a
   new subscribe later, and a changed priority or filter is a new subscription. Subscribing paused
   is not an alternative: moq-relay 0.17.0 refuses a SUBSCRIBE with `FORWARD` = 0 with request
   error 3 (`NOT_SUPPORTED`) `FORWARD=0 not supported` and keeps the session open, where 0.15.8
   closed the session. The SDK sends the
   update anyway and does not warn. REQUEST_UPDATE support would be an
   upstream relay feature.

Both cores pin the second choice for each role: after an orderly close, the control stream of a
publish session and of a subscribe session carries SETUP and nothing else.
