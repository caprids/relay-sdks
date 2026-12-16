# Relay example: video on demand over MoQ FETCH

Start with the [JavaScript quickstart](../../GUIDE.md#first-round-trip) for runtime requirements and
endpoint and credential setup. The default endpoint is `https://relay.mux.global` at your token's root.
Use `--url` or `RELAY_URL` for another deployment. Every mode needs an authorized Relay JWT.

[vod.mjs](vod.mjs) shows how to serve a recording through a relay. It has three modes:

- `record` subscribes to a live LOC or MSF broadcast with the SDK and writes each complete group to disk.
- `serve` publishes the recording as stored tracks with
  [`registerStoredTrack`](../../README.md#serve-a-recording-stored-tracks). The relay FETCHes the groups a viewer asks
  for, and the publisher reads them from disk.
- `fetch` FETCHes every recorded group back through the relay and compares each one with the files, byte for byte.

Node has no WebTransport, so vod.mjs passes `nativeQuicTransport()` from
[`@caprid/relay-quic`](../../packages/relay-quic/README.md) as `createTransport`, as the
[mux-global example](../mux-global/README.md) does.

The token comes from `RELAY_TOKEN` or a hidden prompt. The example never writes it to a file or logs it. Read the
[credential and token exposure guidance](../../GUIDE.md#endpoint-and-credentials) before collecting diagnostics.

## Content source

Any live LOC or MSF broadcast works as the source: `record` reads its catalog track, subscribes to the tracks the
catalog lists, and keeps their objects as they arrive. Nothing in the example demuxes or decodes MP4 or any other
container.

The measured run used the Python Video.js streaming example as the live source:

```sh
mise run python:example:videojs -- --namespace live/tv
```

## Build and run

From a checkout, build the SDK and the native QUIC addon once (the addon needs a Rust toolchain; `mise.toml` pins
one):

```sh
cd ts && pnpm build && pnpm --filter @caprid/relay-quic build:native
```

Then run the three modes from `ts/`. `--namespace` is relative to your token's root. Record from the live
namespace and serve under a different one, so the recording does not collide with the live broadcast:

```sh
node examples/vod/vod.mjs record --namespace live/tv --dir /tmp/tv --duration 30
node examples/vod/vod.mjs serve  --namespace vod/tv  --dir /tmp/tv
node examples/vod/vod.mjs fetch  --namespace vod/tv  --dir /tmp/tv
```

Run `serve` in one terminal and leave it running while `fetch` runs in another. The default endpoint can connect the two
to different relays, and a relay does not forward a FETCH of an older group to another one. `fetch` then reports those
groups as `0 dropped`. To keep both on one relay, give both the same regional `--url`, such as
`https://ord.relay.mux.global/<your token root>`. `--help` prints all options without
asking for a token or connecting.

Options every mode takes:

- `--url`: defaults to `RELAY_URL`, or with neither to `https://relay.mux.global` at your token's root.
- `--room`: slash-separated fields appended to the `--url` path with `roomEndpoint`, or with no URL to the bare
  default relay, where they must start with your token's root.
- `--namespace`: slash-separated fields, relative to the endpoint's path. Required.
- `--dir`: the recording's directory. Required.
- `--catalog`: the catalog track, default `catalog`. `record` reads it to find the tracks; `serve` and `fetch` treat
  its objects as MSF catalogs.

### record

Subscribes to the live broadcast for `--duration` seconds (default 20) and writes each group that arrives complete:
it starts at object 0, has no gap, and its stream ended cleanly. A group that was cut off, or joined in the middle, is
skipped and logged. Without `--tracks`, it reads the catalog first (`--catalog`, default `catalog`) and records the
catalog track and every track the catalog lists. A track with no complete group is left out of the manifest.

### serve

Connects as a publisher on `--namespace`, registers one stored track per track in the manifest, and serves them until
Ctrl-C or `--duration`. Each track's `largestObject` and track properties come from the manifest.

The recording holds the catalog as it arrived, so each of its tracks names the namespace it was recorded from (`live/tv`
above). `serve` rewrites the `namespace` of every track entry to `--namespace` before it sends the catalog, so a player
that reads it subscribes to the recording, not to the live broadcast. Everything else in the catalog, and every other
track's objects, are served byte for byte as recorded. `fetch` compares the catalog with the same rewrite.

- `--log <file>` appends JSON lines to a file, and to stdout. They show every request the relay sends, decoded
  (`relay request`: its kind, request ID, track and parameters, so you can see the SUBSCRIBE, its fill, each FETCH and
  its range), and each group the publisher read (`group read`: track, group, the object range asked for, and how many
  objects it returned).
- `--no-end-of-track` registers the tracks with `endOfTrack: false`, which says the recording is not the whole track.
  See [What the relay does](#what-the-relay-does) for the effect.

A group the recording does not hold is answered as follows. A group before the first recorded group has no objects: the
reader returns an empty list. A group missing inside the recorded span, a hole, has unknown status: the reader returns
`undefined`, and the publisher says its status is unknown instead of claiming it is empty: a FETCH of that group alone
is refused, and a range that runs into it is cut there with a stream reset (`UNKNOWN_OBJECT_STATUS`).

### fetch

FETCHes every group in the manifest through the relay, one group per FETCH, and compares the objects with the files.

- `--tracks <a,b>` limits the tracks (default: all in the manifest).
- `--rounds <n>` fetches everything `n` times (default 1), which shows what the relay's cache does on the later rounds.
- `--concurrency <n>` is the number of FETCHes in flight (default 4).
- `--http <n>` also GETs the first `n` groups of each track from the relay's HTTP `/fetch` endpoint (default 0), with the
  token in the query string. The URL is never logged.

It prints one `track fetched` line per track and round with these fields:

- `groups`: how many groups it fetched, and `identical`: how many matched the files in object IDs and payload bytes.
- `propertiesIdentical`: how many matched the stored object properties too.
- `fetchedPropertyTypes`: the property types the fetched objects carried.
- `endOfTrack`: the groups whose FETCH_OK said End Of Track.
- `ms` and `slowestMs`: the time for the whole track and for the slowest group.
- `different`: the first ten groups that did not match, with the reason.

With `--http`, each group prints an `http fetched` line with its status, byte count and whether the body equals the
group's payloads concatenated. The last line is `fetched` with the number of `failures`. The exit status is 1 if any
group, or any HTTP response, differs from the recording, and 0 otherwise.

## Disk layout

`record` writes this, and `serve` and `fetch` read it. The full description is the module comment of
[layout.js](layout.js).

```
<dir>/manifest.json         the broadcast
<dir>/<track>/<group>.grp   one file per recorded group
```

- `manifest.json` has `format` (`caprid-vod/1`), `namespace`, `recordedAt` (ISO 8601) and `tracks`. Each track entry has
  `trackProperties` (as the relay's SUBSCRIBE_OK carried them), `groups` (the recorded group IDs, ascending) and
  `largestObject` (`{ group, object }`, the last recorded Location).
- A track's directory is its name run through `encodeURIComponent`.
- A group file holds the group's objects in Object ID order. Each object is one record: the object ID (uint32,
  big-endian), the length of its properties JSON (uint32, 0 for none), the properties (UTF-8 JSON, an array of
  `{ type, value }` where a byte value is `{ base64 }`), the payload length (uint32) and the payload bytes, exactly as
  they arrived.
- Group IDs keep the values they had live. A group the recording missed has no file.

## What the relay does

See [the relay interop notes](../../../spec/relay-interop.md#stored-tracks-and-fetch-on-0179) for measurements and
exact requests.

- The relay SUBSCRIBEs to the publisher when a viewer first asks for the track. The SUBSCRIBE asks for the Next Object
  and a fill of the last group, which the publisher serves from the recording.
- For each group a viewer asks for that the relay does not hold, the relay sends one FETCH to the publisher, one group
  per FETCH.
- A repeated FETCH, or an HTTP GET, that falls inside the relay's upstream subscription is served from the relay's cache.
  No new request reaches the publisher.
- The relay ends its upstream subscription about 30 seconds after its last consumer leaves, and its cache goes with it.
  The next FETCH is fetched from the publisher again.
- After the publisher disconnects, a FETCH gets request error 16 `unroutable`, and an HTTP `/fetch` request gets a 504
  after 30 seconds. The publisher has to stay connected for as long as the recording is offered. The example does not
  reconnect: if `serve` loses its connection it logs `connection ended` and exits.
- FETCH answers carry no object properties, so the LOC Timestamp is lost. A player needs the
  catalog and the payloads. `propertiesIdentical` in the `fetch` output shows this: it is lower than `identical` for
  any group whose recorded objects have properties, and `fetchedPropertyTypes` is empty.
- Without End of Track (`--no-end-of-track`), the relay never finishes the last group. A FETCH for it times out, and a
  viewer subscription gets no complete group.

Use a fresh namespace for runs you want to compare, so their request logs start empty.
