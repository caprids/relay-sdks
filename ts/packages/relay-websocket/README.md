# @caprid/relay-websocket

The Relay SDK's transport adapter for QMux over WebSocket. It carries MOQT on
[QMux](https://datatracker.ietf.org/doc/draft-ietf-quic-qmux/), which runs QUIC's streams over a reliable byte stream
(wire format `qmux-01`), inside one WebSocket connection. moq-relay serves it on TCP 443
([draft-lcurley-qmux-websocket](https://github.com/moq-dev/moq/blob/main/drafts/draft-lcurley-qmux-websocket.md)). The
adapter reaches the relay where WebTransport cannot: on networks that block UDP, and in browsers whose WebTransport
cannot negotiate protocols. It is also the transport to configure for Safari, whose WebTransport stalls after a fixed
number of incoming streams ([Safari](#safari)). It works in browsers and in Node 24. Nothing uses it unless you pass
it as `createTransport`.

It follows the transport adapter contract in [`spec/transport-adapter.md`](https://github.com/caprids/relay-sdks/blob/main/spec/transport-adapter.md), with
the deviations recorded there, and passes its conformance suite in Node, Chromium, Firefox and WebKit. QMux comes from
[`@moq/qmux`](https://www.npmjs.com/package/@moq/qmux), by the author of moq-relay's own QMux, at an exact version;
[ADR 0005](https://github.com/caprids/relay-sdks/blob/main/docs/adr/0005-websocket-adapter-wraps-moq-qmux.md) records why.
The adapter bundles a patched QMux 0.4.0 so streams that arrived before session close remain readable in order,
without returning stream credit before the application accepts them. No package manager patch is needed in your app.

## Use

Install it next to `@caprid/relay` (`npm install @caprid/relay @caprid/relay-websocket`), and pass one of its
factories as the SDK's `createTransport`. Build it once and reuse it for every connection.

```ts
import { connectRelaySubscriber } from '@caprid/relay';
import { createWebSocketTransport, withWebSocketFallback } from '@caprid/relay-websocket';

// WebTransport first; WebSocket races it once WebTransport has had 250 ms.
const subscriber = await connectRelaySubscriber({ url, getToken, createTransport: withWebSocketFallback() });

// Always WebSocket.
const other = await connectRelaySubscriber({ url, getToken, createTransport: createWebSocketTransport() });
```

- `createWebSocketTransport()` dials the endpoint's `wss:` URL and offers `qmux-01.moqt-22`, then `qmux-01.moqt-20`.
  `https:` becomes `wss:` with the path and query unchanged, so the token travels in the upgrade request. The factory
  declares `framing: 'websocket'`.
- `withWebSocketFallback({ webSocketDelayMs, onFallback })` dials the runtime's `WebTransport` first. If the relay's
  SETUP has not arrived over it within `webSocketDelayMs` of the dial starting (default 250, as Happy Eyeballs), it
  dials WebSocket alongside it, whether or not the WebTransport handshake has completed; a WebTransport handshake that
  fails sooner starts the WebSocket at once. While the WebSocket dial is in progress, a failed WebTransport handshake is
  dialed again after 1 second, then 2, 4 and so on, one at a time, racing it, so a short path blip that also stalls the
  WebSocket's TCP connect costs about a second, not the connection deadline. A network that refuses UDP, where the
  WebSocket is ready within the second, sees no retry. WebTransport keeps the session if its SETUP arrives before the
  WebSocket is ready. Otherwise the WebSocket carries the session and WebTransport is closed, and a session already
  running on WebTransport moves (the transport writes its CLIENT_SETUP again on the WebSocket). Where the runtime has
  no usable `WebTransport`, as in Node or an older Safari without it, it dials WebSocket at once. The adapter calls
  `onFallback(report)` each time a connection ends up on WebSocket, and every
  connection decides afresh. `report.reason` says why: `'unavailable'` (no usable `WebTransport`, or the runtime
  refused the dial), `'slow'` (the WebSocket was ready first) or `'failed'` (the WebTransport handshake failed, or the
  session moved because the WebSocket was ready before the relay's SETUP arrived), with what failed in `report.error`. It is the same
  `WebSocketFallbackReport` the connection's `fallback` holds, which also covers a connection that stayed on
  WebTransport after its WebSocket dial started (no callback then): `'slow'` with an `error` there means the SETUP was
  late but came before the WebSocket was ready. A WebSocket dial that failed while WebTransport was still in play is in
  `report.toError`. After `ready`, the factory result's
  `framing` and the transport's `framing` say which transport carries the session: `'webtransport'` or `'websocket'`,
  changing once to `'websocket'` if the session moves. Before `ready`,
  the transport's reads `undefined` and the factory result's reads `'webtransport'`. An application does not need
  either: every `@caprid/relay` connection, supervised or not, has a `framing` member that says which transport it
  is on.

### Safari

The SDK uses WebTransport in Safari unless you configure otherwise, and it does not detect the browser. For Safari,
configure the WebSocket transport yourself: pass `createWebSocketTransport()` as `createTransport`. Safari's
WebTransport stops raising its incoming stream limit early in a connection, and the relay sends each group on a stream of its own, so a subscriber stops
receiving once that limit is used up: after about 5 to 12 minutes with 100 ms audio groups, or a minute or two with one audio group per frame. The connection stays
`ready`, with no error and no close.

`withWebSocketFallback()` does not catch this. It moves to WebSocket only when WebTransport fails or is slow to
connect, and here WebTransport connects and works before it stalls. Measured on Mac Safari 27.2 only:
[Browser QUIC limits](https://github.com/caprids/relay-sdks/blob/main/spec/relay-interop.md#browser-quic-limits) has
the figures.

Which browsers get WebSocket is your application's decision and its own browser check. For example:

```ts
import { connectRelaySubscriber } from '@caprid/relay';
import { createWebSocketTransport, withWebSocketFallback } from '@caprid/relay-websocket';

// isSafari() is your application's own function. The SDK has no browser check and never picks a transport by browser.
const createTransport = isSafari() ? createWebSocketTransport() : withWebSocketFallback();

const subscriber = await connectRelaySubscriber({ url, getToken, createTransport });
```

The cost of using WebSocket in Safari is listed below (head-of-line blocking on one TCP connection, and no datagrams).

## What differs from WebTransport

- Every stream shares one TCP connection, so a lost packet holds up every stream behind it (head-of-line blocking).
- No datagrams.
- A relay that refuses the token answers the WebSocket upgrade with HTTP 401, which no WebSocket API exposes, so the
  SDK reports `TRANSPORT_ERROR` in phase `connecting`, not `UNAUTHORIZED`.
- A send stream's close resolves once the FIN is handed to the socket, not once the relay has it.

The relay's side, with measurements, is in [QMux over WebSocket](https://github.com/caprids/relay-sdks/blob/main/spec/relay-interop.md#qmux-over-websocket).

## Trust

The adapter uses the runtime's WebSocket and its certificate checks. A browser offers no way to pin a WebSocket's
certificate. Node trusts the platform's roots, plus any in `NODE_EXTRA_CA_CERTS`, which Node reads only at start-up.

## Tests

Run these from `ts/` in the repository.

- `pnpm test` runs the unit tests in `src/tests/` against an in-process accepting end over plain `ws://`.
- `pnpm test:conformance:websocket` runs the conformance suite in Node against `scripts/websocket-peer.js`, the
  accepting end for QMux over WebSocket.
- `pnpm test:conformance:websocket:browsers` runs the suite in Chromium, Firefox, and WebKit. Set `BROWSERS=chromium`
  to run one.
- `RELAY_RUNTIME=node-websocket,chromium-websocket pnpm test:relay` runs the live scenario over WebSocket.

## Stability

Before 1.0, a minor version can break the API. This package releases together with `@caprid/relay` at the same version;
see the [changelog](https://github.com/caprids/relay-sdks/blob/main/ts/CHANGELOG.md).

## Documentation

- [TypeScript API reference](https://www.caprid.com/docs/reference/typescript/caprid/relay-websocket/readme/):
  generated from the source with TypeDoc.
