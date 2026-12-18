# Connecting and authentication

Live applications should use the supervised connect functions. They open a connection to Relay, reconnect with backoff after network loss, rotate credentials before expiry, and keep tracks registered and subscribed across reconnects.

- **Publish only**: `connectSupervisedPublisher` / `connect_supervised_publisher`
- **Subscribe only**: `connectSupervisedSubscriber` / `connect_supervised_subscriber`
- **Publish and subscribe on one connection**: `connectSupervisedRelay` / `connect_supervised_relay`

If you need a single non-reconnecting connection for a short script or a custom retry loop, see [Low-level connections](low-level.md).

## Connect with a Client token

The SDK consumes short-lived Relay JWTs (**Client tokens**); it does not issue them. Mint a Client token through Caprid's Switchboard API or sign one in your backend with a signing key. Never put an API key in a client.

When you omit `url`, the SDK dials the hosted Relay (`https://relay.mux.global`) using the token's `root` claim as the path. Name namespaces relative to that root (for example `['rooms', '42']`, not `['org', 'rooms', '42']`). For worked token claim and namespace layouts, see [Tokens and paths](tokens-and-paths.md).

<!-- tabs -->
<!-- tab: TypeScript -->

```ts
import { connectSupervisedRelay } from '@caprid/relay'; // or '@caprid/relay/node' in Node 24+

const relay = await connectSupervisedRelay({
  getToken: async () => fetchClientToken(),
  onStatus: (status, error) => console.log('relay status:', status, error),
});
```

<!-- tab: Python -->

```python
from caprid_relay import connect_supervised_relay

relay = await connect_supervised_relay(
    get_token=fetch_client_token,
    on_status=lambda status, error: print("relay status:", status, getattr(error, "code", None)),
)
```

<!-- /tabs -->

`getToken` / `get_token` is called on the initial connect, on every reconnect, and on every proactive token rotation (a server-initiated `GOAWAY` rotation reuses the live token when it is not near expiry and stays on the same host). Return a fresh short-lived Client token each time rather than caching a single token forever.

### Reusing an initial token

If your client already has a token (for example, server-rendered into the page), hand it back on the first dial and fetch a fresh one on subsequent dials. You do not need to pre-fetch a token just to build a room URL: omitting `url` derives `DEFAULT_ENDPOINT/<root>` from the token's `root` claim automatically.

<!-- tabs -->
<!-- tab: TypeScript -->

```ts
let initialToken: string | undefined = serverRenderedToken;
const getToken = async () => {
  const token = initialToken;
  initialToken = undefined;
  return token ?? fetchClientToken();
};
```

<!-- tab: Python -->

```python
def make_token_provider(initial_token: str | None):
    async def get_token() -> str:
        nonlocal initial_token
        if initial_token is not None:
            token, initial_token = initial_token, None
            return token
        return await fetch_client_token()

    return get_token
```

<!-- /tabs -->

## Choosing an endpoint

Caprid relays propagate announcements between regions, so publishers and subscribers can each dial their nearest region. Pass `url` to pick a regional relay, a room sub-path below the token's root, or a Self-hosted relay.

Use `roomEndpoint` / `room_endpoint` to build a room-rooted URL without hand-concatenating paths. It validates path segments (alphanumeric plus `-._~!$&'()+,;=:@`, never `.` or `..`) and leaves them unencoded because the relay matches path bytes verbatim.

<!-- tabs -->
<!-- tab: TypeScript -->

```ts
import { roomEndpoint } from '@caprid/relay';

const hosted = roomEndpoint(['acme', 'rooms', '42']);
// 'https://relay.mux.global/acme/rooms/42'

const regional = roomEndpoint('https://ord.relay.mux.global', ['acme', 'rooms', '42']);
// 'https://ord.relay.mux.global/acme/rooms/42'
```

<!-- tab: Python -->

```python
from caprid_relay import room_endpoint

hosted = room_endpoint(["acme", "rooms", "42"])
# 'https://relay.mux.global/acme/rooms/42'

regional = room_endpoint("https://ord.relay.mux.global", ["acme", "rooms", "42"])
# 'https://ord.relay.mux.global/acme/rooms/42'
```

<!-- /tabs -->

A path outside the token's grant fails at connect with `RelayError` code `UNAUTHORIZED`. To span multiple rooms under one grant, connect to the bare host (`https://relay.mux.global`) and include the token's root in each namespace. See [Token-rooted endpoints](../../spec/behavior.md#token-rooted-endpoint) and [Room-rooted endpoints](../../spec/behavior.md#room-rooted-endpoints).

## Token expiry and proactive rotation

The relay enforces a token's `exp` claim on a live connection and terminates the session with `UNAUTHORIZED` (`0x2`) if the token expires. Supervised connections read `exp` from each JWT and proactively open a replacement connection before expiry (`rotateBeforeMs` / `rotate_before`, default 60 s before `exp`), cutting over before closing the old connection. Call `rotate()` to trigger a rotation manually.

- **Supervised publishers** open each connection as a new **generation** (appending a unique generation segment to the published namespace root). During rotation, the new generation announces before the old connection closes, so subscribers following `generations: true` / `generations=True` switch without a gap.
- **Supervised subscribers** re-establish active `want()` subscriptions on the replacement connection before tearing down the old one.
- **Status callbacks** (`onStatus` / `on_status`) report `'connecting'`, `'live'`, `'reconnecting'`, and `'closed'`. Reconnect backoff is configurable with `reconnect` (`initialDelayMs`/`maxDelayMs` in TS, `SupervisionBackoff(initial_delay=..., max_delay=...)` in Python).

If `getToken` returns a token that the relay rejects with `UNAUTHORIZED`, the supervisor still calls `onStatus` with the error; make sure your token provider fetches a fresh token rather than replaying an expired one.

## Transports and TLS trust

By default:
- **Browsers** use WebTransport over HTTP/3 (UDP).
- **Node 24+** (`@caprid/relay/node`) uses native QUIC via `@caprid/relay-quic`.
- **Python** (`caprid_relay`) uses native QUIC via `aioquic` (`caprid_relay.quic.connect_quic`).

### Networks without UDP (TypeScript)

Where UDP is blocked, the browser lacks WebTransport protocol negotiation (Firefox before 155, older Safari), opt into QMux over WebSocket (TCP 443) with [`@caprid/relay-websocket`](../../ts/packages/relay-websocket/README.md). The SDK never chooses WebSocket on its own, in any browser: for [Safari](#safari) you configure it. Keep the `https://` endpoint URL; the adapter dials `wss://` on the same host and port.

```ts
import { connectSupervisedSubscriber } from '@caprid/relay';
import { createWebSocketTransport, withWebSocketFallback } from '@caprid/relay-websocket';

// Race WebSocket if the relay's SETUP has not arrived over WebTransport after 250 ms (Happy Eyeballs)
const subscriber = await connectSupervisedSubscriber({
  getToken,
  createTransport: withWebSocketFallback({
    webSocketDelayMs: 250,
    // reason: 'unavailable' | 'slow' | 'failed'
    onFallback: ({ reason }) => console.log(`connected over WebSocket: WebTransport ${reason}`),
  }),
});

// Or force WebSocket (browser or Node)
const wsOnly = await connectSupervisedSubscriber({
  getToken,
  createTransport: createWebSocketTransport(),
});
```

WebSocket runs over TCP, so all tracks share one ordered byte stream (one lost packet stalls all tracks until TCP retransmits it) and datagrams are unavailable. See [Unreliable networks](../networks.md#retransmission). Python does not have a WebSocket transport.

To show which transport a connection is on, read its `framing`: `'webtransport'`, `'native-quic'` or `'websocket'`. A supervised connection's `framing` is the current connection's, `undefined` (Python: `None`) while it reconnects, and already updated when `onStatus('live')` runs. The first `onStatus('live')` comes before the connect call returns, so read the first value from the returned handle:

```ts
let subscriber: SupervisedSubscriber | undefined;
subscriber = await connectSupervisedSubscriber({
  getToken,
  createTransport: withWebSocketFallback(),
  onStatus: () => showTransport(subscriber?.framing),
});
showTransport(subscriber.framing);
```

#### Safari

The SDK uses WebTransport in Safari unless you configure otherwise, and it does not detect the browser. For Safari, configure the WebSocket transport yourself: pass `createWebSocketTransport()` as `createTransport`. Safari's WebTransport stops raising its incoming stream limit early in a connection, and the relay sends each group on a stream of its own, so a subscriber stops receiving once that limit is used up: after about 5 to 12 minutes with 100 ms audio groups, or a minute or two with one audio group per frame. The connection stays `ready`, with no error and no close.

`withWebSocketFallback()` does not catch this. It moves to WebSocket only when WebTransport fails or is slow to connect, and here WebTransport connects and works before it stalls. Measured on Mac Safari 27.2 only: [Browser QUIC limits](../../spec/relay-interop.md#browser-quic-limits) has the figures.

Which browsers get WebSocket is your application's decision and its own browser check. For example:

```ts
import { connectSupervisedSubscriber } from '@caprid/relay';
import { createWebSocketTransport, withWebSocketFallback } from '@caprid/relay-websocket';

// isSafari() is your application's own function. The SDK has no browser check and never picks a transport by browser.
const createTransport = isSafari() ? createWebSocketTransport() : withWebSocketFallback();

const subscriber = await connectSupervisedSubscriber({ getToken, createTransport });
```

Using WebSocket in Safari carries the TCP trade-offs above: head-of-line blocking on one TCP connection, and no datagrams.

### Node: choosing between native QUIC and WebSocket

In Node, you have two transport adapters:

- **Native QUIC** (`@caprid/relay-quic`): the default when you import connect functions from `@caprid/relay/node`, or when you pass `nativeQuicTransport()` as `createTransport`. Runs over UDP with independent streams per group.
- **WebSocket** (`@caprid/relay-websocket`): pass `createWebSocketTransport()` as `createTransport`. Runs QMux over TCP 443.

`withWebSocketFallback()` wraps only the runtime's global `WebTransport`, not native QUIC. Because Node does not have a global `WebTransport`, `withWebSocketFallback()` dials WebSocket immediately in Node and never tries native QUIC. There is no automatic QUIC-to-WebSocket fallback built into `@caprid/relay/node` today.

Some hosting platforms block outbound UDP. On those hosts, native QUIC dials time out or fail, and WebSocket over TCP 443 (`createWebSocketTransport()`) works instead (with the TCP trade-offs noted above: shared stream head-of-line blocking and no datagrams).

#### Missing native binary

`@caprid/relay-quic` loads a prebuilt platform binary from its optional dependency `@caprid/relay-quic-<platform>-<arch>[-<libc>]` (for example `@caprid/relay-quic-linux-x64-gnu`). If your package manager skipped optional dependencies or dependencies were installed on a different OS or CPU architecture than the runtime host:

- Calling `nativeQuicTransport()` directly throws an `Error` naming the missing package (`@caprid/relay-quic has no native binary for this platform (<suffix>). Install its optional dependency @caprid/relay-quic-<suffix>...`).
- Connecting through `@caprid/relay/node` wraps that load failure in a `RelayError` with `code: 'TRANSPORT_UNAVAILABLE'` (`phase: 'connecting'`), with the underlying error in `cause`. On a supervised connection, `TRANSPORT_UNAVAILABLE` is retried with backoff rather than rejecting immediately, so load `nativeQuicTransport()` up front or watch `onStatus`.

#### Trying native QUIC with WebSocket fallback

If your Node service may run where outbound UDP is blocked or the optional native binary is absent, try loading `nativeQuicTransport()` and dialing QUIC first, then fall back to `createWebSocketTransport()` on a missing binary or a dial failure (`CONNECTION_TIMEOUT` or `TRANSPORT_ERROR`). Rethrow `UNAUTHORIZED` and argument errors rather than masking them with a fallback:

```ts
import { connectSupervisedRelay, RelayError, type RelayTransportFactory } from '@caprid/relay';
import { createWebSocketTransport } from '@caprid/relay-websocket';

async function loadQuicTransport(): Promise<RelayTransportFactory | undefined> {
  try {
    const { nativeQuicTransport } = await import('@caprid/relay-quic');
    return nativeQuicTransport();
  } catch {
    return undefined;
  }
}

export async function connectNodeRelay(getToken: () => Promise<string>) {
  const quic = await loadQuicTransport();
  if (quic) {
    const abort = new AbortController();
    let live = false;
    try {
      return await connectSupervisedRelay({
        getToken,
        createTransport: quic,
        connectTimeoutMs: 5_000,
        signal: abort.signal,
        onStatus: (status, error) => {
          if (status === 'live') live = true;
          else if (!live && status === 'reconnecting') abort.abort(error);
        },
      });
    } catch (error) {
      const isDialFailure =
        error instanceof RelayError &&
        (error.code === 'CONNECTION_TIMEOUT' || error.code === 'TRANSPORT_ERROR');
      if (!isDialFailure) throw error;
    }
  }

  return connectSupervisedRelay({
    getToken,
    createTransport: createWebSocketTransport(),
  });
}
```

Read `relay.framing` (`'native-quic'` or `'websocket'`) once connected to log which transport was chosen.

Python (`caprid_relay`) uses native QUIC via `aioquic` and has no WebSocket transport, so Python backends require outbound UDP to the relay.

### Custom CAs and pinned certificates

For a Self-hosted relay using a private CA or self-signed certificate:

<!-- tabs -->
<!-- tab: TypeScript -->

```ts
import { readFile } from 'node:fs/promises';
import { connectSupervisedSubscriber } from '@caprid/relay/node';

// Node: add a private CA alongside system roots (or pass serverCertificateHashes)
const subscriber = await connectSupervisedSubscriber({
  url: 'https://relay.internal/org',
  getToken,
  ca: await readFile('relay-ca.pem'),
});
```

In a browser, pass a `createTransport` that pins the SHA-256 hash of a short-lived (≤ 14 days) ECDSA self-signed certificate via `serverCertificateHashes` (see [Reproduce against a local relay](../../spec/relay-interop.md#reproduce-against-a-local-relay) for generating the certificate and hash):

```ts
import { connectSupervisedSubscriber } from '@caprid/relay';

const hashHex = '0123...'; // 64 hex chars (SHA-256 digest of the DER-encoded certificate)
const value = Uint8Array.from(hashHex.match(/../g)!, (byte) => Number.parseInt(byte, 16));

const subscriber = await connectSupervisedSubscriber({
  url: 'https://127.0.0.1:4443/org',
  getToken,
  createTransport: (url, protocols) => {
    const transport = new WebTransport(url, {
      protocols,
      serverCertificateHashes: [{ algorithm: 'sha-256', value }],
    });
    return { transport, ready: transport.ready, framing: 'webtransport' };
  },
});
```

Browser `WebSocket` cannot pin a certificate at all: if you connect over `@caprid/relay-websocket` from a browser, the relay's TLS certificate must be trusted by the operating system or browser (for example, issued by a public CA or a locally installed CA).

<!-- tab: Python -->

```python
from aioquic.quic.configuration import QuicConfiguration
from caprid_relay import connect_supervised_subscriber
from caprid_relay.quic import connect_quic

# Python trusts certifi's CA bundle by default, not the OS store.
config = QuicConfiguration(is_client=True, cafile="/path/to/relay-ca.pem")
subscriber = await connect_supervised_subscriber(
    "https://relay.internal/org",
    get_token=get_token,
    create_transport=lambda url, protocols: connect_quic(url, protocols, configuration=config),
)
```

<!-- /tabs -->

## Browser security

### Browser token exposure

Browser WebTransport passes the token as `?jwt=<token>` on the connection URL. On a failed handshake, browsers may log the full URL—including the token—to the browser console. The SDK cannot suppress browser-generated console messages.

- Always use short-lived Client tokens scoped to the minimum required namespaces and permissions.
- Scrub `jwt` query parameters and token strings from browser console breadcrumbs, network traces, and error reporting tools before forwarding diagnostics.

### Content Security Policy

If your web app enforces a Content Security Policy (CSP), allow the origins and worker/Wasm capabilities the SDK needs:

```text
connect-src 'self' https://relay.mux.global wss://relay.mux.global;
script-src 'self' blob: 'wasm-unsafe-eval';
worker-src 'self' blob:
```

- `connect-src`: list every relay `https:` origin you dial, plus its `wss:` origin if you use `@caprid/relay-websocket`.
- `script-src` and `worker-src`: `blob:` is required for `@caprid/moq-media`'s `AudioWorklet` module; `'wasm-unsafe-eval'` is required for libopus WebAssembly loss concealment (without it, `createAudioPlayer` silently falls back to WebCodecs without loss concealment).

## Closing and process lifetime

Always close connections when done: `await relay.close()` / `await publisher.close()` drains in-flight groups and withdraws announcements cleanly.

Connections, supervisors, and event views (`subscribeEvents` / `namespaceEvents`) support automatic cleanup when the enclosing scope exits—including when an error is thrown—via `await using` in TypeScript and `async with` in Python:

<!-- tabs -->
<!-- tab: TypeScript -->

```ts
import { connectSupervisedRelay } from '@caprid/relay'; // or '@caprid/relay/node'

async function run(getToken: () => Promise<string>) {
  await using relay = await connectSupervisedRelay({ getToken });
  const pub = relay.publish(['room', 'demo']);
  const chat = pub.registerTrack({ track: 'chat' });
  await chat.writeText('hello');
} // calls await relay.close() automatically
```

`await using` works in Node and current Chromium and Firefox (requiring TypeScript 5.2+ if `skipLibCheck` is `false`). Not every Safari version implements `Symbol.asyncDispose` yet—when targeting Safari, call `close()` in a `try / finally` block instead. Writers and publications are not disposable.

<!-- tab: Python -->

```python
from caprid_relay import connect_supervised_relay


async def run(get_token) -> None:
    async with await connect_supervised_relay(get_token=get_token) as relay:
        pub = relay.publish(["room", "demo"])
        chat = pub.register_track("chat")
        await chat.write_text("hello")
    # calls await relay.close() automatically
```

<!-- /tabs -->

- In **Node**, an open connection keeps the event loop alive until closed.
- In **Python**, `await publisher.close()` and `await relay.close()` wait through QUIC's closing period (~0.3 s on a 50 ms RTT) so exiting immediately leaves no open UDP sockets or `ResourceWarning`.
