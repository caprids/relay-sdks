# Relay example: serve a folder of recordings on demand

Start with the [JavaScript quickstart](../../GUIDE.md#first-round-trip) for runtime requirements and endpoint and
credential setup. The default endpoint is `https://relay.mux.global`. Every mode that connects needs an authorized
Relay JWT, from `RELAY_TOKEN` or a hidden prompt; the example never logs it or writes it to disk.

[serve-dir.mjs](serve-dir.mjs) makes every MP4 under a folder readable over MoQ without uploading it and without
announcing or registering anything per file. It announces one namespace, `--prefix`, and answers whatever is requested
beneath it with [`publisher.serveNamespace`](../../README.md#serve-a-namespace-on-demand). The relays learn a file's
name only when someone asks for it, and a request for a file that moved or changed fails.

## Build and run

From a checkout, build the SDK and the native QUIC addon once (the addon needs a Rust toolchain):

```sh
cd ts && pnpm build && pnpm --filter @caprid/relay-quic build:native
```

Then, from `ts/`:

```sh
node examples/vod-folder/serve-dir.mjs /srv/videos --room <your token root> --prefix vod/library
node examples/vod-folder/serve-dir.mjs /srv/videos --prefix vod/library --print-addresses   # no connection
```

Options: `--prefix` (required, relative to the endpoint's path), `--url`, `--room` (as in the
[vod example](../vod/README.md)), `--duration <s>`, `--log <file>` (every event as JSON lines), `--max-files <n>` (opened
files kept, default 256), `--print-addresses`. The relay keeps one request stream open per track it holds, for 30 s
on moq-relay 0.17.9, more than QUIC's usual limit of 100; `serveNamespace` raises the connection's limit itself, so the
example sets no option. It runs until Ctrl-C and exits if the connection ends; it does not reconnect.

## Addresses

A file at `<relative path>` is addressed as

```
<prefix>/<relative path>@m=<mtimeMs>-<size>
```

one namespace field per path segment, the last carrying the file's version: its modification time in whole
milliseconds and its size in bytes.
`--print-addresses` lists them. Whoever hands out jobs carries these addresses; the mapper never lists them to a relay.
A request whose file is missing or has another version is refused (the relay passes on 16 `not found`), so a moved or
changed file fails instead of serving other bytes under its old name. A file that changes after it was opened fails its
next group read, and so does a group read during which it changes: the mapper checks the version before and after each
group read. A new request for a file the mapper keeps open is checked too, so a changed file is refused as not found
rather than accepted and failed later. Names are checked before anything is read: a field may not be empty, `.`, `..` or hold a `/`, and a path
may not leave the folder, through a symbolic link either.

## Tracks

Each file is a broadcast of four stored tracks, all ending with End of Track:

- `catalog`: one object, the MSF catalog, built from the file header with Mediabunny and `@caprid/moq-media`'s
  decoder-config mappers (through `@caprid/moq-mediabunny`'s `videoTrackFromInputTrack` and
  `audioTrackFromInputTrack`). Every track says `isLive: false`; the video entry has the file's frame rate (frames over
  its presentation span). A video track the file says to show turned or mirrored, such as a portrait clip from a
  phone, keeps its coded `width` and `height` and adds `rotation` (clockwise degrees, 90, 180 or 270) and `flip`
  (mirror horizontally after the turn), read from the track header's display matrix. A file whose matrix is any other
  transform, such as a 45° turn, is refused: its requests fail, and `--log` has the reason. See
  [video orientation](../../../spec/media-layer.md#video-orientation).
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

## What the relay does

On relay.mux.global (moq-relay 0.17.9), measured on 2026-10-30; the details are in
[the relay interop notes](../../../spec/relay-interop.md#served-namespaces-on-0179).

- The relay routes a request for any name beneath the announced prefix to the mapper, in one region and across
  regions, with the address's `@`, `=`, `-` and `.` unchanged. Across regions it forwards the subscription and its fill
  but not a FETCH of an older group (request error 0 `dropped`), for any stored track: history is readable through the
  publisher's region only.
- The relay's first request for each track SUBSCRIBEs with a fill of the newest group, which the mapper reads whole,
  then FETCHes the group asked for.
- The relay keeps each subscription it makes to a track open for 30 s, on a request stream of its own, so the mapper
  holds one stream per track asked for in the last 30 s. At QUIC's usual credit of 100 it stalled once about 100 were
  held; `serveNamespace` now raises the connection's credit as they add up, over native QUIC. Over WebSocket the
  credit stays 100 and the stall remains. See
  [the folder mapper at scale](../../../spec/relay-interop.md#the-folder-mapper-at-scale-on-0179).
