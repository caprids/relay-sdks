# Relay example: serve a folder of recordings on demand

Start with the [JavaScript quickstart](../../GUIDE.md#first-round-trip) for runtime requirements and endpoint and
credential setup. The default endpoint is `https://relay.mux.global`. Every mode that connects needs an authorized
Relay JWT, from `RELAY_TOKEN` or a hidden prompt; the example never logs it or writes it to disk.

[serve-dir.mjs](serve-dir.mjs) makes every MP4 under a folder readable over MoQ without uploading it and without
announcing or registering anything per file. It announces one namespace, `--prefix`, and answers whatever is requested
beneath it with [`publisher.serveNamespace`](../../README.md#serve-a-namespace-on-demand). The relays learn a file's
name only when someone asks for it, and a request for a file that moved or changed fails.

The same works over HTTP: give an `http(s)://` base URL instead of a folder, and every read becomes a `Range` request,
which is how object storage such as S3 is read. [range-server.js](range-server.js) is a local stand-in with an added
delay per request.

## Build and run

From a checkout, build the SDK and the native QUIC addon once (the addon needs a Rust toolchain):

```sh
cd ts && pnpm build && pnpm --filter @caprid/relay-quic build:native
```

Then, from `ts/`:

```sh
node examples/vod-folder/serve-dir.mjs /srv/videos --room <your token root> --prefix vod/library
node examples/vod-folder/serve-dir.mjs /srv/videos --prefix vod/library --print-addresses   # no connection
node examples/vod-folder/range-server.js /srv/videos --port 8787 --latency-ms 20 &
node examples/vod-folder/serve-dir.mjs http://127.0.0.1:8787/ --room <your token root> --prefix vod/library
```

Options: `--prefix` (required, relative to the endpoint's path), `--url`, `--room` (as in the
[vod example](../vod/README.md)), `--duration <s>`, `--log <file>` (every event as JSON lines), `--max-files <n>` (opened
files kept, default 256), `--print-addresses`. It runs until Ctrl-C and exits if the connection ends; it does not
reconnect.

## Addresses

A file at `<relative path>` is addressed as

```
<prefix>/<relative path>@m=<mtimeMs>-<size>
```

one namespace field per path segment, the last carrying the file's version: its modification time in whole
milliseconds (whole seconds, as milliseconds, for the HTTP source, from `Last-Modified`) and its size in bytes.
`--print-addresses` lists them. Whoever hands out jobs carries these addresses; the mapper never lists them to a relay.
A request whose file is missing or has another version is refused (the relay passes on 16 `not found`), so a moved or
changed file fails instead of serving other bytes under its old name. A file that changes after it was opened fails its
next group read from a folder; over HTTP, its next read from the store (what the mapper already holds, such as the
catalog, the index or a group still in its read-ahead, is served until the file is evicted). Names are checked before
anything is read: a field may not be empty, `.`, `..` or hold a `/`, and a path may not leave the folder, through a
symbolic link either, or the HTTP base URL.

## Tracks

Each file is a broadcast of four stored tracks, all ending with End of Track:

- `catalog`: one object, the MSF catalog, built from the file header with Mediabunny and `@caprid/moq-media`'s
  decoder-config mappers (through `@caprid/moq-mediabunny`'s `videoTrackFromInputTrack` and
  `audioTrackFromInputTrack`). Every track says `isLive: false`; the video entry has the file's frame rate (frames over
  its presentation span).
- `video`: group N is the frames from the Nth keyframe to the next one, in decode order, one frame per object, each
  with its LOC Timestamp (and the decoder config on the keyframe). AVC or HEVC, as the mappers are: an iPhone's HEVC
  Main or Main 10 HLG file is served as it is, `hvc1` or `hev1`, with its hvcC as the init data. A Dolby Vision file
  with an HEVC base layer (profile 8.4) is served as plain HEVC: its Dolby Vision box is ignored, and its metadata NAL
  units stay in the frames, which an HEVC decoder skips. Colour (HLG, BT.2020) and bit depth have no MSF catalog
  field; they reach the decoder in the hvcC's SPS.
- `audio`: only when the mappers support the codec: Opus or AAC (the AudioSpecificConfig from the `esds` is the init
  data, `mp4a.40.2` for AAC-LC). Group N holds the audio frames presented during video group N, so the tracks share
  group numbers; the decoder config rides on each group's first frame. For another codec, such as AC-3, the catalog
  leaves audio out. When an AAC track's priming starts before zero, every track is shifted by the same offset, as for
  Opus pre-skip, and the index's `offsetUs` records it (21333 µs for the FFmpeg test files: 1024 samples at 48 kHz).
- `index`: maps time to groups and carries every frame's presentation timestamp, which a FETCH through moq-relay 0.17.9
  drops with the object properties. Layout `caprid-vod-index/1`, described in
  [the media layer notes](../../../spec/media-layer.md#vod-index-track-folder-mapper): group 0 is a summary of every
  group (start, duration, frames, bytes), and group 1 + N holds group N's frame timestamps. `groupsForRange` in
  [mapper.js](mapper.js) maps a time range to groups.

## Reads

Every byte comes through a Mediabunny `CustomSource` whose `read(start, end)` asks the range source
([range-source.js](range-source.js)) for that range: a file is never read whole, and nothing is prepared ahead of time.
Opening a file reads its header and builds the GOP map from packet metadata; for a fragmented MP4 that means every
`moof`, `mfra` or not, because the index lists every frame. The mapper reads with Mediabunny's prefetch off, so the
store sees exactly the header bytes; once the GOP map is known, each read is widened to one average group's span, so a
group costs one or two reads instead of one per frame. Requests that arrive together for one file share one header
read, across tracks, and opened files are kept (`--max-files`, and 120 s after last use).

## Measured

On relay.mux.global (moq-relay 0.17.9) on 2026-10-30, with [measure.mjs](measure.mjs). The full table and the method
are in [the relay interop notes](../../../spec/relay-interop.md#served-namespaces-on-0179), and the raw output in the
[receipt](../../../docs/research/served-namespaces-2026-10-30.md).

- The relay routes a request for any name beneath the announced prefix to the mapper, in one region and across
  regions. Across regions it forwards the subscription and its fill but not a FETCH of an older group (request error 0
  `dropped`), for any stored track: history is readable through the publisher's region only.
- First access to a file (the catalog) from local disk: 74-124 ms to the first object for 60 s files, 1.1 s for a
  one-hour 1080p file, whose 3.5 MB `moov` takes about 1 s to read and map. Over HTTP with 20 ms per request a
  progressive MP4 costs 250-290 ms, and a fragmented one 2.4 s, because its 96-98 `moof` reads are sequential.
- The relay's first request for each track SUBSCRIBEs with a fill of the newest group, which the mapper reads whole:
  0.53 MB for the 60 s files and 0.77 MB for the hour file.
- A middle group of a file nobody had touched: first object in 100-230 ms, from one or two store reads.
- Ten simultaneous first requests for one file: one header read.
- An opened one-hour file holds about 22 MB of heap and 9 MB of external memory, mostly Mediabunny's sample tables.
- Every group fetched back was byte-identical to the file's packets.

HEVC and AAC, on 2026-11-02 with [verify-live.mjs](verify-live.mjs) (receipt:
[hevc-aac-2026-11-02.md](../../../docs/research/hevc-aac-2026-11-02.md)): a 20 s 1080p30 HEVC Main 10 HLG file with a
Dolby Vision 8.4 box and AAC-LC stereo, the four HEVC test fixtures and an AVC + AAC fixture, served from one region:
every catalog parsed back with `parseMsfCatalog`, and every video, audio and index group fetched back matched the
file's packets and timestamps.

To check a serve end to end, `verify-live.mjs` serves the files, fetches each catalog and parses it, then fetches every
group of every track and compares it with the file read independently; it exits non-zero on any difference:

```sh
RELAY_TOKEN=... node examples/vod-folder/verify-live.mjs <media dir> --room <your token root> --files a.mp4,b.mp4
```

To re-measure, generate test media with ffmpeg (the receipt has the commands) and run:

```sh
RELAY_TOKEN=... node --expose-gc examples/vod-folder/measure.mjs <media dir> --room <your token root> \
  --files a.mp4,b.mp4 --concurrent --failures [--http-latency-ms 20] [--memory a.mp4]
```

`--concurrent` and `--failures` copy `header-start.mp4` and `header-end.mp4` from the media folder, which must exist.
