# @caprid/relay

`@caprid/relay` is the Relay TypeScript SDK for browsers and Node. With `@caprid/moq-media` it also
plays live video and audio in a browser page, with no UI.

`connectSupervisedPublisher` and `connectSupervisedSubscriber` publish and subscribe to track objects
through Relay, Caprid's Media over QUIC (MoQ) relay service, with automatic reconnection and
credential rotation. Payloads are raw bytes, so a data track needs no media catalog or player. For
live media, [`@caprid/moq-media`](https://github.com/caprids/relay-sdks/blob/main/ts/packages/moq-media/README.md)
maps WebCodecs chunks to LOC, reads and writes MSF catalogs, and provides headless audio and video
players ([browser audio & video](https://www.caprid.com/docs/media/browser/)).

## Requirements

- **Browsers**: WebTransport in a secure context (HTTPS or localhost) is the default transport
  (verified in Chromium and Firefox 155+).
- **Node 24+**: import from `@caprid/relay/node`, which connects over native QUIC through
  `@caprid/relay-quic` ([Node](#node)).
- **Networks without UDP**: pass
  [`@caprid/relay-websocket`](https://github.com/caprids/relay-sdks/blob/main/ts/packages/relay-websocket/README.md)'s
  `withWebSocketFallback()` as `createTransport` to fall back to QMux over WebSocket on TCP 443
  ([networks without UDP](https://www.caprid.com/docs/relay/connecting/#networks-without-udp-typescript)).
- **Safari**: the SDK uses WebTransport there by default, and on Mac Safari 27.2 that connects and
  then stalls silently once Safari's fixed incoming stream limit is spent. The SDK does not switch
  for you: configure `createWebSocketTransport()` from `@caprid/relay-websocket` as `createTransport`
  for Safari in your application. `withWebSocketFallback()` does not catch the stall
  ([Safari](https://github.com/caprids/relay-sdks/blob/main/ts/GUIDE.md#safari)).
- **Credentials**: a short-lived Relay JWT authorized for the namespace you use (and an explicit
  `url` only for a relay other than the hosted one). The SDK consumes tokens; it does not issue them.
- **TypeScript 5.2+**: the type declarations reference `lib="esnext.disposable"` for `await using`. Your own `lib`
  setting does not need to include it. Older TypeScript versions require `skipLibCheck: true`.

## Install

```sh
npm install @caprid/relay
```

Optional companion packages (install matching versions):

| Package | When to add it |
| --- | --- |
| `@caprid/relay-quic` | Node 24+ native QUIC transport (`@caprid/relay/node`) |
| `@caprid/relay-websocket` | Opt-in QMux over WebSocket on TCP 443, for UDP-blocked networks or Safari |
| `@caprid/moq-media` | Live browser audio/video players, LOC framing, MSF catalogs |
| `@caprid/moq-mediabunny` | Publish existing media files with Mediabunny |
| `@caprid/relay-browser` | Publish a broadcast from `MediaStreamTrack`s with `publishBroadcast`, and play one with `watchBroadcast`: encoders, catalogs, reconnects, renditions and audio handled for you |

## Publish and subscribe

```ts
import { connectSupervisedPublisher, connectSupervisedSubscriber, readText } from '@caprid/relay';

const getToken = () => token; // short-lived Relay JWT
const namespace = ['quickstart', 'unique-run']; // relative to the token's root

const publisher = await connectSupervisedPublisher({ namespace, getToken });
const ticker = publisher.registerTrack({ track: 'ticker' });

const subscriber = await connectSupervisedSubscriber({ getToken });
const arrived = new Promise<string>((resolve) => {
  subscriber.want(
    'ticker',
    { namespace, track: 'ticker', generations: true },
    { onObject: (object) => { if (object.status === 'normal') resolve(readText(object)); } },
  );
});

await ticker.writeText('hello from @caprid/relay');
console.log(await arrived);
subscriber.close();
await publisher.close();
```

In Node and current Chromium and Firefox, `await using` replaces the two `close()` calls and closes each connection
when the block exits, including when it throws (not every Safari version supports explicit resource management yet):

```ts
await using publisher = await connectSupervisedPublisher({ namespace, getToken });
await using subscriber = await connectSupervisedSubscriber({ getToken });
```

With no `url`, each connection dials the hosted Relay (`https://relay.mux.global`) rooted at the
token's root, so namespaces are relative to that root. Pass `url` (or build one with
`roomEndpoint`) for another relay, region, or room. See
[Connecting & authentication](https://www.caprid.com/docs/relay/connecting/) and
[Low-level connections](https://www.caprid.com/docs/relay/low-level/) for single-shot
`connectRelayPublisher` / `connectRelaySubscriber` usage.

### Serve a recording (stored tracks)

A track you write is live: `write()` sends an object to whoever is subscribed. A recording is different, because the
application already holds its objects. `registerStoredTrack` serves those objects from a reader you provide.

```ts
import { readFile } from 'node:fs/promises';

const recording = publisher.registerStoredTrack({
  track: 'video',
  trackProperties: [{ type: 0x08, value: 1_000_000 }], // Timescale, as for registerTrack
  largestObject: { group: 119, object: 29 }, // the last stored object
  endOfTrack: true, // a finished recording; the default
  async readObjects({ group, startObject, endObject, signal }) {
    const file = await readFile(`recording/video/${group}.json`, { signal }).catch((error) => {
      if (error.code === 'ENOENT') return undefined; // not in the recording: its status is unknown
      throw error; // a read failure fails this request
    });
    if (!file) return undefined;
    const objects: { objectId: number; payload: string }[] = JSON.parse(file.toString());
    return objects
      .filter(({ objectId }) => objectId >= startObject && (endObject === undefined || objectId <= endObject))
      .map(({ objectId, payload }) => ({ objectId, payload: Buffer.from(payload, 'base64') }));
  },
});
// recording.close() stops serving it; publisher.close() does too.
```

Nothing is sent at registration. When the relay subscribes, the publisher answers with `largestObject`, serves the fill
the relay asks for from `readObjects`, and sends one End of Track object after the last object. When the relay sends a
FETCH, which it does for each group a viewer asks for that its cache does not hold, the publisher answers it from
`readObjects` too. A track registered with `registerTrack` still answers FETCH with `NOT_SUPPORTED`. On a connection
that also subscribes (`connectRelay`), each publication has the same `registerStoredTrack`, for its own namespace.

`examples/vod` records a live broadcast to disk and serves it this way; its
[README](https://github.com/caprids/relay-sdks/blob/main/ts/examples/vod/README.md) has the commands and what the relay
does with a stored track. The behavior contract is in
[stored tracks](https://github.com/caprids/relay-sdks/blob/main/spec/behavior.md#stored-tracks).

### Serve a namespace on demand

`registerStoredTrack` needs every track up front. A store with many recordings, such as a folder or a bucket, can
instead be served on demand: the publisher announces its namespace once, and the relay routes any request beneath it
to the publisher, which asks your `resolve` what the name means.

```ts
const served = publisher.serveNamespace({
  prefix: ['library'], // beneath the publisher's namespace; default [] (all of it)
  async resolve({ path, track, kind, signal }) {
    // path: the request's namespace fields after the prefix; track: its track name.
    const recording = await openRecording(path, track, signal); // your lookup
    if (!recording) return null; // refused with DOES_NOT_EXIST
    return {
      trackProperties: recording.trackProperties,
      largestObject: recording.largestObject,
      readObjects: (request) => recording.readObjects(request),
    };
  },
});
// served.close() stops serving it; publisher.close() does too.
```

`resolve` answers what `registerStoredTrack` takes, less the track name, and the track is then served exactly as a
registered stored track. Requests for one track that arrive together share one `resolve` call, and a track it found is
kept for later requests (`maxTracks`, default 1024; `idleTimeoutMs`, default 60000). A registered track still answers
its own name first. On a connection that also subscribes (`connectRelay`), each publication has the same
`serveNamespace`, beneath its own namespace. `examples/vod-folder` serves every MP4 in a folder this way, with an index track that maps time to
groups; its [README](https://github.com/caprids/relay-sdks/blob/main/ts/examples/vod-folder/README.md) says what the
relay does with it. The behavior contract is in
[served namespaces](https://github.com/caprids/relay-sdks/blob/main/spec/behavior.md#served-namespaces).

The relay keeps a request stream open for each track it holds while caching it, which exceeds QUIC's usual 100
once a mapper is busy. `serveNamespace` raises the connection's stream credit to match, with no option, on
`@caprid/relay-quic` (Node's default transport). Over WebSocket the credit stays 100, so serve from Node over native
QUIC. See
[served namespaces](https://github.com/caprids/relay-sdks/blob/main/spec/behavior.md#served-namespaces).

## Keep-alive

A WebTransport session that carries nothing, such as a page that only listens, sends a tiny MoQT PADDING stream
after 1 second of silence, and again every second while it stays silent. It keeps the path alive, so the relay learns a
new address after a network change. A session that sends or receives media sends none. Native QUIC and WebSocket
connections send none. Change the interval or turn it off
([keep-alive](https://github.com/caprids/relay-sdks/blob/main/ts/GUIDE.md#keep-alive)):

```ts
await connectRelaySubscriber({ getToken, keepAlive: { intervalMs: 2000 } });
await connectRelaySubscriber({ getToken, keepAlive: false });
```

## Node

`@caprid/relay/node` exports everything `@caprid/relay` does. Its `connectRelayPublisher`,
`connectRelaySubscriber`, and all `connectSupervised*` functions connect over native QUIC through
[`@caprid/relay-quic`](https://github.com/caprids/relay-sdks/blob/main/ts/packages/relay-quic/README.md), Caprid's transport adapter for Node. Native QUIC
means MOQT directly on QUIC, with ALPN `moqt-22` and a fallback to `moqt-20`. Pass the same
`https://` endpoint you pass in a browser.

### Install

```sh
npm install @caprid/relay @caprid/relay-quic
```

`@caprid/relay-quic` is an optional peer dependency that only `@caprid/relay/node` needs. It lists
a prebuilt native binary for each supported platform as an optional dependency, and your package
manager installs the one that matches ([its README](https://github.com/caprids/relay-sdks/blob/main/ts/packages/relay-quic/README.md#prebuilt-binaries)).
Without the package or the binary, a connect call fails with `RelayError` code
`TRANSPORT_UNAVAILABLE`.

### Publish and subscribe

The code is the browser example's, with a different import:

```ts
import { connectRelayPublisher, connectRelaySubscriber, readText } from '@caprid/relay/node';

const namespace = ['quickstart', 'unique-run'];
const getToken = () => process.env.RELAY_TOKEN;

const publisher = await connectRelayPublisher({ namespace, getToken });
const ticker = publisher.registerTrack({ track: 'ticker' });
await publisher.announced;

const subscriber = await connectRelaySubscriber({ getToken });
const subscription = subscriber.subscribe(
  { namespace, track: 'ticker' },
  { onObject: (object) => { if (object.status === 'normal') console.log(readText(object)); } },
);
await subscription.subscribed;

await ticker.writeText('hello from Node');
```

### Trust

By default a connection trusts the platform's root certificates. Two options change that, on
either connect function:

- `ca` adds extra trust anchors to the platform's roots. Pass PEM as a string, as bytes, or as an
  array of either. Use it for a relay behind a private certificate authority.
- `serverCertificateHashes` takes `[{ algorithm: 'sha-256', value }]`, in the W3C WebTransport
  shape. The server's certificate must match one hash, and the adapter does not validate its chain.

```ts
import { readFile } from 'node:fs/promises';

const subscriber = await connectRelaySubscriber({ url, getToken, ca: await readFile('relay-ca.pem') });
```

Connections without trust options share one adapter. Passing `createTransport` replaces the adapter
entirely. Passing it together with `ca` or `serverCertificateHashes` throws a `TypeError`. To combine
them, build the factory yourself with `nativeQuicTransport({ ca })` from `@caprid/relay-quic`.

### Process lifetime

An open connection keeps the Node process alive from the start of the dial until the connection
has closed. After that the adapter holds nothing, so a script exits by itself once it has closed
its publisher and subscriber ([TA-25, TA-26](https://github.com/caprids/relay-sdks/blob/main/spec/transport-adapter.md)). A script that stops
early without closing them keeps running.

### Native WebTransport

`@caprid/relay/node` uses `@caprid/relay-quic` even where a global `WebTransport` exists. If Node gains
a `WebTransport` that can negotiate protocols, the first connect emits a `DeprecationWarning`
(code `CAPRID_RELAY_NODE_NATIVE_WEBTRANSPORT`) through `process.emitWarning`, once per process. At
that point `@caprid/relay` connects on its own, and this entry point will be retired.

### Deno

Deno support is best effort and untested. Deno can load the entry as `npm:@caprid/relay/node` and
the addon through its npm compatibility layer. Deno's own `WebTransport` cannot negotiate protocols,
so plain `@caprid/relay` fails there with `TRANSPORT_UNAVAILABLE`.

## Stability

Before 1.0, a minor version can break the API, and [CHANGELOG.md](https://github.com/caprids/relay-sdks/blob/main/ts/CHANGELOG.md) says what changed.
`@caprid/relay`, `@caprid/moq-core`, `@caprid/moq-media`, `@caprid/moq-mediabunny`,
`@caprid/relay-quic`, `@caprid/relay-websocket`, and `@caprid/relay-browser` always release together at the same version, so
install matching versions. A release supports:

- browsers with WebTransport, and Node 24 or later on the platforms `@caprid/relay-quic` ships
  binaries for (Linux x64 and arm64 with glibc or musl, macOS arm64 and x64, Windows x64).
- MOQT draft 22 (`moqt-22`), with draft 20 (`moqt-20`) as an offered fallback.

## Documentation

- [Quickstart](https://www.caprid.com/docs/getting-started/quickstart/) and
  [Relay guides](https://www.caprid.com/docs/relay/connecting/): connecting, tokens & paths,
  pub/sub, discovery, switching tracks, control & telemetry, errors & recovery, and browser media.
- [TypeScript API reference](https://www.caprid.com/docs/reference/typescript/): generated from the
  source with TypeDoc.
- [Shared specification](https://www.caprid.com/docs/spec/): protocol pins, behavior contract, and
  test vectors every Relay SDK implements.
- **AI agents**: machine-readable docs at [llms.txt](https://www.caprid.com/llms.txt) and the
  installable Caprid skill at [SKILL.md](https://www.caprid.com/docs/agents/SKILL.md).
