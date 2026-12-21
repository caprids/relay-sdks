# Media layer: LOC packaging and MSF catalogs

The media layer is what both SDKs add above bytes, groups and demand, so that an encoder's output
plays in a LOC/MSF player and a player can read it back. This document explains how each piece is
shaped and why, which drafts it reads and where it departs from them, and what was measured. It
does not repeat the testable rules: [behavior.md](behavior.md) holds them, in
[Media helpers](behavior.md#media-helpers), [Media publishing](behavior.md#media-publishing) and
[Media subscribing](behavior.md#media-subscribing), and [vocabulary.md](vocabulary.md) records the
public names. Where this document and behavior.md describe the same behavior, behavior.md is the
contract.

It began on 2026-09-18 as a proposal to move the media code out of the Python Video.js example into
the SDKs. Everything below is built, except what [Not built](#not-built) lists.

## What ships

| Piece | Package | Section |
| --- | --- | --- |
| LOC properties, MSF catalog builder and reader, source URL, H.264 configuration records (Python), WebCodecs config mappers (TypeScript) | Format packages: `@caprid/moq-media`, `moq-media` (`moq_media`) | [Format helpers](#format-helpers), [Reading side](#reading-side) |
| Render and alternate groups, `groupMsfTracks` / `group_msf_tracks` | Format packages | [Several media tracks](#several-media-tracks) |
| Broadcast clock, source and sample timelines, playout clock | Format packages | [Shared timeline and playout clock](#shared-timeline-and-playout-clock) |
| Frame sequencer; timestamp playout in TypeScript only | Format packages | [Frame reader](#frame-reader) |
| Frame writer, catalog service, document service, `mediaTrackProperties`, `mediaSubscribeParameters` | Product packages: `@caprid/relay/media`, `caprid_relay.media` | [Media publishing](#media-publishing) |
| Frame reader, latest-value reader | Product packages | [Frame reader](#frame-reader), [behavior.md](behavior.md#latest-value-reading) |
| Audio player, video player, frame hold, echo-cancellation loopback, render clock | `@caprid/moq-media` only | [Audio player](#audio-player), [Video player](#video-player) |
| Interrupt and transcript formats, `Transcript` | Format packages | [Interrupt track](#interrupt-track), [Transcript track](#transcript-track) |
| Replaceable track; `findReplacementTrack` / `find_replacement_track` | Product packages; format packages | [Track replacement](#track-replacement) |
| Media Timeline format and accumulator, published with the document service | Format packages | [Media Timeline track](#media-timeline-track) |
| Presence track: `publishPresence`, `createPresenceView`, `PRESENCE_TRACK` | `@caprid/relay/media` only | [Presence track](#presence-track) |
| Opus encoder and decoder | Python only, `moq_media.opus`, behind the `opus` extra | [Package placement](#package-placement) |
| Browser capture, encoding and playback: `publishBroadcast`, `watchBroadcast` | `@caprid/relay-browser` only | [Browser broadcasts](#browser-broadcasts) |

The callers in this repository are the Python [Video.js streaming
example](../python/examples/videojs_stream/README.md) and [voice bot](../python/examples/voice_bot/README.md),
`@caprid/relay-browser`, and the TypeScript [bring-your-own-encoder](../ts/examples/own-encoder/README.md) and
[Mediabunny](../ts/examples/mediabunny/README.md) examples. The format packages' READMEs show
current usage.

## What a media publisher has to know

The product SDKs stop at bytes, groups and demand, on purpose: "The SDK adds no default timescale,
timestamp, or LOC media packaging" (behavior.md). Everything a LOC/MSF player such as Video.js's
needs above that line, the Python Video.js example once carried by hand: 347 lines in its
`moq_media.py` and about 250 lines of catalog serving and group mapping in `stream.py` (2026-09-18),
none of it encoder or network code, and the Video.js publisher branch had written the same again in
TypeScript. Each row is now a helper or SDK behavior:

| Step | What it takes | Now | Where the knowledge comes from |
| --- | --- | --- | --- |
| Timing | Timescale 1,000,000 declared as a track property on every track; Timestamp and Timescale on every object, Video Config on keyframes | `locTrackProperties`, `locProperties` | draft-ietf-moq-loc-04; [relay property handling](behavior.md#relay-property-handling) for why the track property is mandatory against the relay |
| Decoder configuration | SPS and PPS from the encoder's Annex B extradata, an avcC built from them, and `avc1.PPCCLL` read from the avcC's bytes 1 to 3 | `H264Config` (Python); in a browser, WebCodecs supplies the avcC (`videoTrackFromDecoderConfig`) | ISO/IEC 14496-15, RFC 6381 §3.3 |
| Bitstream contract | Every access unit re-framed from Annex B start codes to 4-byte length prefixes, without SPS, PPS and AUD, because `avc1` promises parameter sets out of band | `H264Config.to_avcc` (Python); WebCodecs outputs AVC format | ISO/IEC 14496-15 |
| Catalog document | `version`, a namespace per track, `packaging: "loc"`, `isLive`, `role`, codec and dimensions, `initDataList` with inline base64 entries and per-track `initRef`; no `isComplete`, which would declare a live broadcast over | `buildMsfCatalog` | draft-ietf-moq-msf-01 §5, read against the Video.js parser |
| Catalog track | The document re-sent on every relay subscription, transient failures retried while demand remains | Catalog service | Video.js `parse-source.ts`; the demand semantics in behavior.md |
| Group mapping | A video group opened on each keyframe the package asked for, or any keyframe while the writer needs one; other frames appended, the encoder's own keyframes included ([why](behavior.md#publishing-a-broadcast)); audio in 100 ms groups (duration grouping); after a failure or loss of demand, deltas discarded until the next keyframe | Frame writer | MSF group mapping; Video.js `track-publisher.ts`; moq-dev's 100 ms audio groups |
| Source URL | `moqt://host/path#msf:<ns>--catalog&c4m=<token>`, with every byte outside `[A-Za-z0-9_]` in a namespace field escaped as `.xx` | `composeMoqSource` | msf-01 §11.1; Video.js `parse-source.ts` |
| Relay reality | The avcC carried in the catalog as well as on keyframes, because the relay drops odd-typed object properties | The builder rejects an `avc1` entry without init data | Observed against relay 0.14.17 and on production since (behavior.md); on relay.mux.global on 2026-11-09, Video Config arrived on none of 10 keyframes |

## Where the line goes

Three tiers, and in browsers a fourth. The SDK owns the bottom two everywhere, and the browser tier
in browsers ([ADR 0010](../docs/adr/0010-browser-capture-and-playback-package.md)).

| Tier | Owner | Contents |
| --- | --- | --- |
| Browser capture and playback | SDK, `@caprid/relay-browser` only | `MediaStreamTrack` capture, WebCodecs encoder configuration, pacing, reconnection, and playing a broadcast back. See [Browser broadcasts](#browser-broadcasts). |
| Encoding | Application | Capture, encoder configuration, pacing, time-based drop policy, reconnection. PyAV, GStreamer, ffmpeg, WebCodecs by hand. |
| Media packaging | SDK | LOC object properties, the MSF catalog and its serving loop, the source URL, decoder configuration records, keyframe-to-group mapping |
| Transport | SDK | Connections, tracks, groups, demand, deadlines, cancellation |

Below the browser tier, the boundary is the encoded frame: bytes, a timestamp, and a keyframe flag. That is what a WebCodecs
`EncodedVideoChunk` carries and what Video.js's `loc-packaging.ts` consumes. The SDK never configures
an encoder in the format or product packages, and never decides there that a frame is too old to send: a frame writer's optional `stale`
predicate is the application's. The one place the tiers touch, decoder configuration, gets helpers
in the packaging tier, because an `avc1` catalog entry is meaningless without an avcC and PyAV hands
back Annex B.

## TypeScript input integration

`@caprid/moq-media` accepts native WebCodecs chunks and decoder configs: `chunkToLocFrame`,
`videoTrackFromDecoderConfig` and `audioTrackFromDecoderConfig`, and in the other direction
`videoDecoderConfigFromTrack` and `audioDecoderConfigFromTrack`. The [bring-your-own-encoder
example](../ts/examples/own-encoder/README.md) connects `VideoEncoder` output to LOC/MSF and Relay
without a media engine. The helpers copy chunk bytes without converting the bitstream. Encoding,
callback buffering and capture remain application concerns.

The optional `@caprid/moq-mediabunny` adapter handles file-input packets, demonstrated by the
[MP4 example](../ts/examples/mediabunny/README.md). Mediabunny owns demuxing. Decoder config
mapping, LOC properties, MSF catalogs and source URLs belong to `@caprid/moq-media`, with no
Mediabunny dependency. The adapter keeps compatibility re-exports of the config mappers.

TypeScript consumes supplied AVC or HEVC configuration and four-byte-length packets. Annex B splitting,
SPS/PPS reconstruction and conversion are Python-only, for the PyAV example. The config mappers
support AVC, HEVC, Opus and AAC ([HEVC and AAC](#hevc-and-aac)). Grouping, demand, backlog bounding and catalog serving are SDK code in
`@caprid/relay/media` (`createFrameWriter`, `createCatalogService`, `createDocumentService`), which
both TypeScript examples call. Pacing remains example code: the bring-your-own-encoder example skips capture
while the encoder is busy, the frame writer has a backlog, or video has no demand, and the
Mediabunny example paces file packets in real time.

## The pieces

### Format helpers

Pure functions and small records in the format packages. No I/O and no writer types, so a test or
a script that never opens a connection can use them. The TypeScript package started as an
attributed snapshot of the Video.js `media/moq` modules (`UPSTREAM.json`), as `@caprid/moq-core`
did; the last column names the module each helper came from.

| Helper | TypeScript | Python | Video.js module |
| --- | --- | --- | --- |
| LOC property registry (`0x10` Timestamp, `0x08` Timescale, `0x0D` Video Config, `0x0F` Audio Config) and the microsecond default | `LOC_TIMESTAMP`, `LOC_TIMESCALE`, `LOC_VIDEO_CONFIG`, `LOC_AUDIO_CONFIG`, `MICROSECONDS_PER_SECOND` | the same names | `loc.ts` |
| Track properties for a LOC track (declared timescale), object properties for one frame (timestamp, timescale, config when supplied) | `locTrackProperties`, `locProperties` | `loc_track_properties`, `loc_properties` | `loc-packaging.ts` |
| Catalog builder: video, audio and data track descriptions, a media list and a media timeline in, MSF `draft-01` JSON bytes out; the end-of-broadcast catalog | `buildMsfCatalog`, `buildMsfEndCatalog` | `build_msf_catalog`, `build_msf_end_catalog` | `build-catalog.ts` |
| Source URL composer, and the namespace and track-name escaping it depends on | `composeMoqSource`, `encodeNamespaceName`, `encodeNameComponent` | `compose_player_url`, `encode_namespace_name`, `encode_name_component` | `parse-source.ts` |
| H.264 configuration: SPS/PPS from Annex B, avcC from SPS/PPS, `avc1.PPCCLL` from an avcC, Annex B to AVCC re-framing | `avcCodecString` only; the browser does the rest | `H264Config`, `extract_parameter_sets`, `build_avcc`, `avc_codec_string`, `annexb_to_avcc` | `avc-codec.ts` |
| Opus packet duration from its TOC byte (RFC 6716 §3.1) | `opusPacketDurationUs` | `opus_packet_duration_us` | none |

The catalog builder is where most of the value is, because it refuses to build what a player cannot
play. Its rules come from what the example and the Video.js publisher learned:

- An `avc1` or `avc3` entry with no init data is refused: the whole call fails rather than build a
  catalog without the track, because a silently missing video track fails far from its cause. A
  publisher builds the catalog once the encoder or demuxer has produced the avcC. WebCodecs never
  puts parameter sets in band for `avc` format, and the relay drops the per-keyframe Video Config
  property, so a track advertised without `initRef` is one a player configures from once and never
  recovers from.
- The H.264 codec string is derived from the avcC when one is supplied, not copied from the
  requested profile: an encoder may honor the profile and still choose its own constraint flags and
  level, and the string is the only place the player learns the bitstream contract.
- Opus declares `samplerate: 48000` whatever the encoder was fed, because that is the rate an Opus
  stream decodes at (RFC 7845 §5.1), and `channelConfig` is a string. Audio defaults to Opus, and
  only Opus has defaults (48 kHz, `"2"`): an entry in any other codec, such as AAC, without its
  sample rate and channel configuration is refused, since Opus's would misconfigure its decoder.
- Members of one alternate group share a role and a render group (see
  [several media tracks](#several-media-tracks)).
- Data tracks are emitted with name and role only, and a media role on one is refused: an entry
  with no codec and a media role would round-trip into an undecodable renderable track.
- Fields the caller left out are omitted, never nulled, and the document is compact JSON, so the
  bytes are stable enough to compare and to put in `spec/vectors/`.
- A deliberate end of broadcast follows msf-01 §11.3: the application ends its media tracks, then
  sends `buildMsfEndCatalog`'s document (`isComplete: true`, no tracks) on the catalog track. A
  failure does not send it. The Python Video.js example and the Mediabunny example do this.

### Media publishing

The stateful part lives in the product packages, beside `RelayTrackWriter`, and knows no format: a
frame carries the object properties its caller built (`locProperties`, or `chunkToLocFrame` in a
browser), and a document is bytes. [behavior.md](behavior.md#media-publishing) is the contract. The
application composes the pieces: it registers each media track with `locTrackProperties()` and
`mediaTrackProperties(kind, ...)`, wraps it in a frame writer, builds the catalog with
`buildMsfCatalog`, and serves that with a catalog service, or with a document service when the
catalog changes. No one call does all of this ([Not built](#not-built)).

`mediaTrackProperties` / `media_track_properties` gives a media track its default subgroup delivery
timeout (audio 500 ms; video the target latency less the keyframe interval, but never less than one
interval, so one interval by default) and Default Publisher Priority (audio 16, video 96). A viewer subscribes with
`mediaSubscribeParameters` / `media_subscribe_parameters` for the matching SUBSCRIBER_PRIORITY,
the only priority moq-relay 0.17 orders delivery by.

The catalog service is the loop the example's `serve_catalog()` ran on 2026-09-18, generalized:

- On every `true` from the catalog track's demand, write the document as one independent group. The
  repeated `true` for a replacement relay subscription matters most, because a viewer joining after
  a relay reconnect needs it. Every catalog object is a random-access point, which the MSF
  independent catalog form requires.
- Its document is fixed, or built per relay subscription from the namespace the subscription's group
  goes out on (`DocumentBuilder`), so a supervised publisher's catalog names each generation it is
  served on. A catalog that changes is served by the document service instead (see
  [Keeping the catalog current](#keeping-the-catalog-current)), whose `update()` sends the new
  document as a new group at once while the relay is subscribed, and on the next subscription
  otherwise. It sends the latest document, not every update: updates made while a write is in flight
replace one another, and only the last goes out. It never skips one with the same bytes as the last.
- A transient write failure is retried after a pause (default 1 s) while demand remains, keeping
  only the latest document. A track that ends ends the service.
- The application registers a track before listing it in a catalog. Removing a track from the
  catalog does not free its name on the connection, which behavior.md already forbids reusing.

The frame writer is the mechanism the example's `publish_media()` had on 2026-09-18, without the
example's time-based staleness policy:

- Auto grouping (the default, for video and audio): keyframe grouping, except that until the first
  delta a keyframe joins an open group that spans less than `groupDurationUs` / `group_duration_us`, so
  audio goes out in 100 ms groups ([the rule](behavior.md#media-publishing)).
- Keyframe grouping (video): a keyframe closes the open group and opens a new one, and a
  delta appends to it. While the relay has no demand, each frame is reported `skipped` at once,
  without waiting on the write deadline, because an encoder loop cannot block for ten seconds.
  When demand returns, and after any group failure, deltas are skipped until the next keyframe.
- Duration grouping (audio): frames append to the open group until it holds `groupDurationUs` /
  `group_duration_us` of media, default 100 ms, and the frame that brings it there FINs it at once.
  Audio used to go out one group per frame, LOC-05 §4.1's example mapping, which is
  50 QUIC streams a second per 20 ms Opus track and real CPU on the relays; moq-dev's publishers
  moved to 100 ms groups for the same reason. Each frame needs a media time, `timestampUs` /
  `timestamp_us` or its LOC Timestamp, and a frame without one is refused. MSF-02 places a GOP's
  samples in one group and says nothing specific to audio.
- Frame grouping (low-rate values that each stand alone, such as diagnostics events, never media):
  every frame is its own single-object group. A writer that keeps up one group per frame at a
  media rate, under any grouping, [warns once](behavior.md#media-publishing).
- The writer sends the frame's properties as given. Video Config or Audio Config rides a keyframe
  only when the caller put it there, for consumers that receive odd-typed properties; the catalog
  stays the copy players rely on.
- Calls on one writer are served in arrival order, so a callback-driven encoder can call it without
  tracking a pending write. The backlog is bounded in frames, not groups: Video.js's three queued
  groups are seconds of video, too much for live. Under keyframe grouping, and auto
  grouping once a delta came, the bound defaults to 8 frames, and a full backlog drops it with the open group and resumes at the next keyframe. Duration
  and frame grouping have no default bound, so they drop no frame for the backlog unless the
  application sets one, and then drop the oldest.
- Under keyframe and auto grouping the writer says when it needs a keyframe (`keyframeNeeded` /
  `keyframe_needed`), and `onKeyframeNeeded` / `on_keyframe_needed` fires on each entry into that
  state, so the encoder can force one rather than wait out its interval. A new relay subscription,
  an interruption, a drop, and a supervised track's move to a new generation all count.
- Each `write` reports what became of its frame: `sent`, `skipped`, `stale`, `dropped`,
  `interrupted`, or `ended` (`FrameOutcome.kind` in both SDKs). The writer keeps only `groups`,
  `objects`, `backlog`, `keyframeNeeded` / `keyframe_needed` and `ended`. An application counts the
  outcomes it cares about, grouped the way it wants, and adds `frame.payload`'s length if it wants
  bytes. The Python example's `finished` line does this.
- An interruption resets the group and leaves the track open. A track that ends on its own is an
  `ended` outcome, for that frame and every later one, and the writer's `ended` holds the error.
  It is not an exception, because the encoder keeps producing frames. Only a `write` after the
  application's own `close()` raises `CLOSED`. An application that wants the example's
  stop-the-run policy stops on the first `ended` outcome.

A viewer that joins mid-GOP needs no replay from the publisher. A plain SUBSCRIBE to moq-relay
starts at the beginning of the relay's latest group, so a viewer joining while the relay is
subscribed gets the group from its keyframe out of the relay's cache
([relay interop](relay-interop.md#late-subscribers-and-location-filters)). Only a new relay
subscription reaches the publisher. The writer then skips deltas until the next keyframe. It raises
`onKeyframeNeeded` unless a keyframe is already due, as before the first one, or already covers the
new demand ([behavior.md](behavior.md#media-publishing)), so an encoder must also start on a keyframe. It does not replay the open group.

### Reading side

Three readers, symmetric with `read_text` and `read_json`:

- Parse a catalog object into track descriptions, in the independent catalog form:
  `parseMsfCatalog` / `parse_msf_catalog` ([behavior.md](behavior.md#media-helpers)). Delta updates
  are not read; no publisher in this repository emits them. The TypeScript reader is the Video.js
  parser's independent-catalog path. The Python example's `--verify` logs the track list it reads.
- Turn a track's objects into frames in decode order within a latency budget: the
  [frame reader](#frame-reader) below.
- Read an object's timestamp: `locTimestampUs` / `loc_timestamp_us` gives its Timestamp in
  microseconds, scaled by the first Timescale it finds on the object, then in the track properties
  (`SUBSCRIBE_OK`'s, as the relay sends them). It does not read the catalog's `timescale`: msf-01
  §5.2.21 never ties that field to the LOC Timestamp, and a catalog that set it for another purpose
  would silently rescale a Timestamp LOC defines as microseconds. With no Timescale, the Timestamp
  already is microseconds since the epoch (LOC §2.3.1.1). Reading `0x10` as raw microseconds works
  against moq-relay only because it rescales every timestamp to microseconds and declares Timescale
  1,000,000. A relay that passes the publisher's Timescale through needs the scaling. Video.js's
  `toLocFrame` was the reference. Unlike it, `locTimestampUs` reads only `0x10`, not draft-03's
  Timestamp ID `0x06`.

## Several media tracks

A broadcast can carry simulcast
layers and more than one source, such as a camera and a screen share. msf-01 describes both with
two integers on a track entry:

- `renderGroup` (§5.2.11): tracks "designed to be rendered together", such as a camera and its
  microphone.
- `altGroup` (§5.2.12): "alternate versions of one-another", such as the same camera at three
  bitrates. "A subscriber typically subscribes to one track" of the group, and alternates "MUST
  have matching media time sequences".

### Building

`buildMsfCatalog` / `build_msf_catalog` takes a `media` list of video and audio track
descriptions, each with an optional `renderGroup` / `render_group` (default 1) and `altGroup` /
`alt_group`. In TypeScript each entry names its role (`{ role: 'video', ... }`). In Python it is a
`VideoTrackInfo` or an `AudioTrackInfo`. An entry also takes a `label` (msf-01 §5.2.10), a human-readable string
that the builder writes as given and the reader returns. The [browser tier](#track-names) puts the feed's name there.
The single `video` and `audio` inputs remain, as shorthand
for one-entry lists listed before `media`, so existing callers build the same bytes. A group
participant publishing a camera in three layers, a microphone, and a screen share with its audio
lists:

| Track | Role | `renderGroup` | `altGroup` |
| --- | --- | --- | --- |
| `video-720p`, `video-360p`, `video-180p` | video | 1 | 1 |
| `audio` | audio | 1 | — |
| `screen-video` | video | 2 | — |
| `screen-audio` | audio | 2 | — |

These names follow the [browser broadcast convention](#track-names): the first feed keeps `video`
and `audio`, and every other feed and every rendition is named from them.

The builder refuses:

- a duplicate track name, across media, data and the media timeline, as before
- a render or alternate group that is not a non-negative safe integer
- an alternate group whose members differ in role or render group. Alternates are one content, so
  they play with the same companions. A viewer picks one track per alternate group within a
  render group, which is only well defined when the alternate group sits inside one render group.

The media timeline's default `depends` is the first video track
then the first audio track. Name the tracks to index others. Alternates are time-aligned but their
group IDs are not (see [switching tracks](behavior.md#switching-tracks)), so a timeline's
locations point into its first dependency only.

### Reading and choosing

The catalog reader returns `altGroup` / `alt_group` beside `renderGroup` / `render_group`, as
declared. `groupMsfTracks` / `group_msf_tracks` turns a parsed track list into the sets a viewer
chooses from, in order of each set's first track: tracks sharing a render group and an alternate
group form one set, and every other track is a set of its own, alternate group or not. A viewer
plays one track from each set of the render group it wants, and moves between alternates with
`want(..., { until })` (`want(..., until=...)`), which already holds the old track until the new
one has started.

The helper picks nothing: bandwidth estimation, layout and which render group is on screen belong
to the player. It skips no track either: a track with no alternate group, a data track among them, comes back
as a set of one. Tracks sharing an alternate group but declaring no render group form one set.

### Keeping the catalog current

A publisher's encoder configuration can change mid-broadcast: a camera switch, a resized shared
window, a codec fallback from H.264 to VP8. Each change is a new catalog. Serve the catalog with
`createDocumentService` / `DocumentService` instead of the fixed catalog service, and `update()` it
with the rebuilt bytes when the configuration changes. The new document goes out as a new group at
once while the relay is subscribed. The service does not compare bytes, so skip an update whose
bytes have not changed. Register a new track before the catalog that lists it. A track removed from the
catalog keeps its name on the connection.

msf-01 §5.3 fixes a track's attributes to its namespace and name: "To modify any attribute, a new
track with a different Namespace|Name tuple is created". The rule sits among the delta-update
rules, but its wording is general, so the conforming way to change a codec, its init data or its
dimensions is a new track: register `video-2`, list it in place of `video` in the next catalog,
and let viewers move to it with `want(..., { until })`. Rewriting a listed track's entry in place
works only with viewers that reconfigure their decoder on every catalog, and is outside msf-01.

Either way, a viewer can receive a key frame before the catalog that describes it, because the catalog and the
media are separate tracks. Until relays forward object properties, the catalog is the only copy of
the decoder configuration a viewer can rely on, so a viewer that sees a key frame it cannot decode
with its current configuration waits for the next catalog and drops frames until then. Once relays
forward them, the LOC Video Config property on each key frame (`0x0D`) is the earlier copy, and a
viewer can prefer it. To shorten the wait, a publisher updates the catalog before it sends the
first key frame of the new configuration.

Not covered: `temporalId` / `spatialId` (§5.2.16, §5.2.17, the temporal and spatial layer a
scalable-coded track carries) and delta catalog updates.

## Shared timeline and playout clock

Implemented in both format packages.
[behavior.md](behavior.md#media-helpers) holds the testable rules.

### One timeline, anchored at the Unix epoch

A broadcast is the set of media tracks one MSF catalog lists. Its publisher stamps every one of
them from one broadcast clock:

- The LOC Timestamp of each object is the presentation time of its first sample: its capture time,
  in microseconds since the Unix epoch on the publisher's system clock. Each track declares
  Timescale 1,000,000 (`locTrackProperties` / `loc_track_properties`). That is LOC's own default
  unit and zero (draft-04 §2.3.1.1: without a Timescale, the Timestamp is wall-clock microseconds
  since the epoch). The Timescale is declared anyway because moq-relay replaces the Timestamp of a
  track without one with its own clock (see below). With a Timescale, LOC §2.3.1.2 leaves the
  anchor to the application, and this convention fixes it at the epoch.
- Audio and video share that anchor. A track never starts its own count at zero: audio stamped from
  a sample counter is anchored at the broadcast time of its first sample, and video stamped from
  capture timestamps is mapped onto the same epoch as everything else.
- Every broadcast on this convention shares one unit and one zero, so timestamps line up across
  catalogs as well as within one: huddle participants, a third-party data track, several viewers
  playing in lockstep. That is the only binding between catalogs that the drafts define (msf-01
  §5.2.8 `targetLatency`, §7 Media Timeline, §8 Event Timeline, all in wall-clock time). How well
  two broadcasts line up is bounded by how far apart their publishers' system clocks are, and by
  each publisher's capture-latency error (see [Capture latency](#capture-latency)).
- This replaced the original
  convention, which zeroed each broadcast at its own monotonic origin. Under that convention a
  player could reach wall-clock time only through the millisecond-resolution Media Timeline, which
  rules out honouring `targetLatency` per frame and leaves syncing between broadcasts undefined.
  The cost is that a publisher with a wrong system clock now produces wrong wall-clock times, and
  that nothing on the wire signals which anchor a broadcast uses. The epoch anchor is a convention
  between the SDKs and players that follow this document. A receiver that does not know it sees
  only an application-defined anchor (LOC §2.3.1.2).
- The catalog puts the video and audio entries in one render group unless the caller names
  another: `renderGroup: 1` (msf-01 §5.2.11, "tracks with the same group number SHOULD be rendered
  simultaneously"). That is msf-01's way to say tracks play together, and moq-rs catalogs already
  send it. A second source, such as a screen share, takes its own render group (see
  [several media tracks](#several-media-tracks)). There is no
  `timeline` field, because msf-01 defines none and a player ignores fields it does not know. The
  builder sets no target latency or buffer, which §5.2.8 and §5.2.9 require to be identical within
  a render group. The catalog reader returns `renderGroup` as declared. The Video.js MoQ player
  parses it but does not act on it yet.
- A supervised publisher's next generation is a new broadcast with a new broadcast clock. Its
  timestamps continue on the same epoch, less any step in the system clock between the two
  clocks' creation. A player still resets its playout clock wherever it resets its decoders: at a
  Restart, at a Move, and on a new catalog.
- The playout clock below syncs the tracks of one broadcast. Playing several broadcasts in lockstep
  (msf-01 §5.2.9: "Players with identical buffer lengths are likely to be synchronized") needs no
  more than a shared target latency on the viewer's own wall clock, and is left to the player.

What the relay does to timestamps is in
[Relay property handling](behavior.md#relay-property-handling). A track with a declared timescale
keeps the publisher's timestamps, rescaled to microseconds. A track without one, or an object
without a Timestamp, gets the relay's own clock instead. A received Timestamp cannot tell you which
of these happened, so a player must not use relay-clock stamps to sync, and a publisher must declare
the timescale on every media track. The format helpers do this by default. None of these rewrites
is permitted by MOQT-22 §8.4, which says a relay must forward properties unmodified (see
[Spec gaps](#spec-gaps)).

### Broadcast clock (publisher)

`createBroadcastClock()` / `BroadcastClock()` pins one moment on a monotonic source to the system
clock, and maps the common timestamp sources onto the epoch timeline from there. It reads an
injected monotonic microsecond source. The default source is `performance.now()` in TypeScript and
`time.monotonic_ns()` in Python. The pinned moment is the origin: `originUs` on the source and
`originEpochUs` on the epoch (see [The origin's wall-clock time](#the-origins-wall-clock-time) for
how the system clock is read). A time on the source maps to `originEpochUs + (t − originUs)`, so
the timeline advances at the monotonic source's rate and an NTP step during the broadcast does not
move it.

Every other clock a publisher reads has its own origin, and often its own rate. A source timeline
maps one of them onto the broadcast timeline. The application calibrates it with measured pairs:
"source time `s` happened at `at` on the broadcast clock's source". A pair replaces the current
anchor when there is none, or when the anchor predicts it more than `toleranceUs` off (default
5 ms): the source drifted, or it jumped. Between anchors, timestamps keep the source's own spacing.
A timeline never calibrated anchors its first timestamp at the moment it arrives.

| Operation | TypeScript | Python | Result |
| --- | --- | --- | --- |
| Origin, on the source clock | `originUs` | `origin_us` | Integer µs; defaults to the source's time at creation, rounded |
| Origin, as wall-clock time | `originEpochUs` | `origin_epoch_us` | Integer µs since the Unix epoch; defaults to the system clock at creation less the time since the origin |
| Time on the timeline now | `now()` | `now_us()` | `originEpochUs + source − originUs`, integer µs |
| Map a time on the clock's own source | `fromSourceUs(t)` | `from_source_us(t)` | `originEpochUs + t − originUs`, rounded to integer µs, ties upward |
| Map a clock with another origin | `sourceTimeline({ toleranceUs, captureLatencyUs })` | `source_timeline(tolerance_us=, capture_latency_us=)` | A mapper; tolerance defaults to 5,000, capture latency to 0 |
| Measured pair | `timeline.calibrate(s, at?)` | `timeline.calibrate(s, at_us=)` | Re-anchors (returns true) when unanchored or off by more than the tolerance |
| Source time to timestamp | `timeline.timestampUs(s)` | `timeline.timestamp_us(s)` | `anchor + round(s − anchor s) − captureLatencyUs`; unanchored, the first call anchors at `now()` |
| Change the capture latency | `timeline.captureLatencyUs = n` | `timeline.capture_latency_us = n` | Integer µs, at least 0; applies to later timestamps, not to calibration |
| Anchor a sample counter | `sampleTimeline(rate, { firstSampleUs })` | `sample_timeline(rate, first_sample_us=)` | A mapper; the anchor defaults to `now()` |
| Sample index to timestamp | `timeline.timestampUs(n)` | `timeline.timestamp_us(n)` | `anchor + floor(n × 1,000,000 / rate)` |

#### Browser capture

The recipe has to work in Chromium, Firefox and Safari. `MediaStreamTrackProcessor` cannot be the
default, because Firefox has none and Safari's handles video only, in workers (MDN compat data,
2026-10). The portable path:

- **Video.** Draw the camera into a canvas, or wrap a `<video>` element in a `VideoFrame`, and stamp
  each frame with `clock.now()` when it is captured. That clock is `performance.now()`, which
  every browser has.
- **Audio.** Route the microphone through an `AudioContext` (`MediaStreamAudioSourceNode` into an
  `AudioWorkletNode`), and stamp each chunk with the context time of its first frame, in
  microseconds, through a source timeline calibrated from the context's render clock.
- **Calibrating for capture.** The worklet sees fresh microphone input when the context renders.
  So the calibration pair is a context time and the `performance.now()` time at which it was
  rendered. The worklet posts each block with the context frame rendered so far (`currentFrame`
  plus the quantum). The main thread times each block's arrival, and over a sliding one-second
  window the block that arrived soonest after its render gives the pair:
  `calibrate(renderedUs, arrivalUs)`. Messages only ever arrive late, so the earliest is the best
  estimate. Calibrating on every block costs nothing, because a pair re-anchors only when it
  disagrees by more than the tolerance. `createRenderClock` in `@caprid/moq-media` and
  `captureMicrophone` in `@caprid/relay-browser` implement this.
- **Not `getOutputTimestamp()`.** The engines disagree on what it returns. Chromium (147) follows
  the Web Audio spec: `contextTime` is reaching the *speaker* at `performanceTime`, so render time
  is `contextTime + baseLatency + outputLatency`. Firefox (148) returns
  `currentTime − outputLatency` and `performance.now() − outputLatency`, which is the render pair
  shifted back by the output delay, and it steps with each audio callback. The formula
  `calibrate((contextTime + baseLatency + outputLatency) × 1e6, performanceTime × 1000)` agrees with
  the render clock to within about 15 ms in Chromium (median 5 ms). In Firefox it stamps audio early
  by the output delay: 40–50 ms, measured on a PulseAudio null sink.
- **Contiguous blocks.** Start a new block wherever `currentFrame` is not the frame expected next.
  On a new node's first `process()` call, Chromium (147) reports `currentFrame` 0 and only later the
  real frame. A block stamped from that 0 starts tens of milliseconds before its samples.
- **Why the AudioContext.** The context runs at one fixed sample rate whatever the microphone is,
  because the browser resamples. When the user switches devices, say from a laptop microphone at
  48 kHz to Bluetooth earbuds at 16 kHz, the count does not change rate. The context also keeps
  running through the gap while the device switches, emitting silence, so the count never stalls.
- **Drift.** The context clock follows the output device, so it drifts against
  `performance.now()`, and it changes when the output device does. Regular calibration absorbs
  both. A new `AudioContext` restarts its time at zero: give it its own render clock and source
  timeline.
- **Encoders.** Do not trust an audio encoder to carry input timestamps through. Chromium's Opus
  encoder counts samples from its first input and ignores later gaps. Firefox's stamps each chunk
  6.5 ms (its lookahead) before the input it came from. Feed the encoder one contiguous sample
  count, and map each chunk back to context time through the block its timestamp falls in. Encode
  every block, with or without demand, so the count never skips. A new context needs a new
  encoder.
- **The Chromium alternative.** Where `MediaStreamTrackProcessor` exists, its `VideoFrame` and
  `AudioData` timestamps count from the system's monotonic zero, not from `performance.now()`'s
  ([Chromium](https://chromium.googlesource.com/chromium/src/+/211cf780d86979929937ef73b6a27f13b9ea8e70%5E!/)).
  Map them through an uncalibrated source timeline. The first frame's capture-to-callback delay
  becomes a constant offset of a few milliseconds.

#### Capture latency

No browser API reports a microphone's own input latency. A timeline built from when samples reach
the page cannot see the time before that, so audio is stamped late by it, a player plays it late
against video, and on the shared epoch it is late against every other participant too. Chromium's
`MediaStreamTrack.getSettings().latency` does not help: it read 2.7 ms for the built-in microphone
and 5.3 ms for AirPods below, against real delays of about 30 ms and 190 ms.

A source timeline subtracts a capture latency the application supplies, `captureLatencyUs` /
`capture_latency_us`, from every timestamp it returns, so the Timestamp keeps LOC's meaning: the
presentation time of the first sample. Calibration pairs are unaffected. Set it when the source
timeline is created and again whenever the input device changes. A change applies from the next
timestamp. The helpers ship no device table. An application that knows its devices sets the
latency per device. The WebCodecs example estimates from the microphone's label: 190 ms for a
Bluetooth headset (a label containing "AirPods" or "Bluetooth"), 30 ms otherwise.

Folding the latency into the Timestamp is allowed (LOC draft-04 defines it only as the "Timestamp of
the encoded media frame") and no draft has a separate field for it, but it has costs:

- Audio is stamped at its corrected capture time, video at the time the frame reached the page,
  unless the application also subtracts a camera latency. The two are equally "capture time" only
  as far as both corrections are right.
- A relay or player that judges an object's age against its own wall clock sees corrected audio as
  that much older: 30 ms for a laptop microphone, 190 ms for AirPods. draft-lcurley-moq-timestamp-01
  §4.1 measures age against the newest object on the same track instead, where a constant
  correction cancels out. Only a change in the correction, at a device switch, moves it.
- The label heuristic under-corrects AirPods in call mode (470–600 ms measured, below) by about
  280–410 ms. Only an application that can tell call mode apart can do better.

Measured with the [device latency lab](../tools/device-latency/README.md) on macOS 26.6 (MacBook
Air, Chrome and Firefox, 2026-10-13). The figure is how late the capture
recipe stamps a click, net of what the browser reports for the output path:

| Input | Output | Chrome | Firefox |
| --- | --- | --- | --- |
| Built-in microphone | Built-in speakers | 30 ms | 35–38 ms |
| AirPods microphone | Built-in speakers | 162–192 ms | — (no clean run) |
| Built-in microphone, AirPods mic open (call mode) | AirPods | 470 ms | 117 ms, with the output misreported |
| AirPods microphone, call mode | AirPods | 600 ms | 511 ms |

The AirPods microphone delivers about 160 ms later than the built-in one. A reference-microphone
run (161.8 ms) and a clap run (157.8 ms) agree. Call mode, which macOS enters whenever an
application opens the AirPods microphone while playing to them, is 470–600 ms off in both browsers,
and its output delay moves too, so no constant corrects it well.

The same runs show the output side, which the playout clock reads from `outputLatency`. On AirPods
in music mode, Chrome reports 171 ms and misses about 30 ms more. Firefox keeps reporting 34 ms and
misses about 320 ms. After a switch back to the speakers, Firefox's `outputLatency` stays at the
AirPods value (165 ms), and Chrome keeps about 44 ms of extra error. Both are player-side errors:
the playout clock plays audio that much late, or early, and no publisher correction reaches them.

#### Audio processing

A browser's own noise suppression is a classical Wiener filter: it lets through typing, clatter,
reverb and other noise that is not steady. Its echo canceller is the platform's, and in Chromium
it hears only audio WebRTC plays (see [Echo cancellation](#audio-player)). `createAudioProcessor`
runs the microphone through a pluggable engine in an `AudioWorklet` before the capture worklet, so
the same processing runs in every engine with Web Audio worklets:

- **The graph.** `MediaStreamAudioSourceNode` → `processor.node` → the capture worklet. The node
  takes two inputs, both mixed down to mono: 0 the microphone, 1 the reference, the far-end audio
  the page plays (`AUDIO_PROCESSOR_REFERENCE_INPUT`), which an echo canceller removes. Its one
  output is the processed mono audio.
- **Engines and kernels.** An engine is an algorithm: an id (the mode that selects it), the source
  of a kernel factory that runs in the worklet scope, and a `load()` that fetches its WebAssembly on
  the main thread, since the worklet scope cannot fetch. Each engine's factory is registered by a
  worklet module of its own, so the processor's module never changes when an engine is added, and an
  engine's assets load only when a processor first selects it. The worklet compiles the bytes:
  Chromium (153) cannot post a compiled `WebAssembly.Module` to a worklet (the port's
  `messageerror` fires), and it compiles asynchronously so a quantum does not stall.
- **Frames.** A kernel processes fixed frames of `frameSize` samples. The processor fills them from
  render quanta and delays its output by `frameSize − gcd(frameSize, quantum)` samples, the most
  the processed audio can fall behind at a fixed quantum. At the default 128 samples, that's 640
  for 768-sample frames, 448 for 480. Until the first render the processor assumes 128. If the
  quantum changes midstream, it preserves queued audio and adds silence only for any shortfall.
  `latencyUs` reflects the actual buffering plus the kernel's own `latencyFrames`; 0 when off. Add it to the source
  timeline's `captureLatencyUs`, or audio is stamped late by it.
- **Switching.** `setMode` switches between `off` and the engines while audio flows. The output
  jumps by the change in delay, a gap or a skip of up to a few tens of milliseconds, so it is for a
  user's choice, not for adapting continuously. Audio passes through unchanged while an engine
  loads.
- **Failing open.** An engine that cannot start (a fetch, a compile, a sample rate it cannot run
  at) or a kernel that throws leaves the processor passing audio through, with `state: 'failed'`
  and `error` saying why: a call never loses its microphone to an engine.
- **Not twice.** With a noise-suppression engine, open the microphone with
  `noiseSuppression: false`: the browser's Wiener filter in front of a neural suppressor only adds
  artefacts. With an echo-cancellation engine, `echoCancellation: false` too, and play the far end
  directly rather than through the Chromium loopback.
- **Figures.** The worklet reports every quarter second and at each change of state: rendered and
  processed audio, kernel frames, the 95th percentile and the longest time a frame took, the share
  of a core in all (`load`), and overruns, render quanta in which the kernel took longer than the
  quantum lasts. Neither Chromium's (153) nor Firefox's (155) worklet scope has `performance`, so
  it times with `Date.now()` (`timing: 'date'`): each frame's time is whole milliseconds, only `load`
  stays close, and a quantum counts as an overrun only when its time is more than a millisecond
  over, so some are missed.

Applications pick engines by job: `noiseSuppressionEngine` and `echoCancellationEngine` run today's
recommended algorithm for each, which follow.

GTCRN ships as the first engine (`gtcrnEngine`): a small streaming speech-enhancement network (MIT)
compiled to WebAssembly with SIMD by `@sapphi-red/gtcrn-wasm` (197 KB, 116 KB gzipped), which the
application installs and passes in. At 48 kHz it takes 768-sample (16 ms) frames and runs the
network at 16 kHz inside the WebAssembly. Its own delay, by cross-correlation of its output against
its input, is 890 samples (18.5 ms); 256 (16 ms) at 16 kHz. In the processor that is 1,530 samples,
31.9 ms. The kernel checks the module's imports and exports against the 0.0.3 release it adapts
before running it. Heavier full-band engines (DeepFilterNet3) and commercial ones take the same
contract; none ships yet.

sonora ships as the echo canceller (`sonoraEngine`): WebRTC's audio processing module (AEC3, its
high-pass filter, optionally its noise suppressor and AGC2) ported to Rust (BSD-3-Clause),
compiled to WebAssembly with SIMD behind a small C ABI (`sonora/`, built by
`scripts/build-sonora-wasm.sh` into `src/sonora-wasm.ts`, 508 KB, 181 KB gzipped, importing
nothing). It is committed as base64, as the libopus decoder is, and `load()` imports it
dynamically, so a bundler splits it into a chunk that loads only when an application selects the
engine. It takes 480-sample (10 ms) frames at 48 kHz; the reference frame goes in before the
microphone frame, and AEC3 estimates the delay between them itself. Its own delay is 238 samples
(5.0 ms) by cross-correlation against white-noise bursts, 526 with its noise suppressor, so 14.3 ms
(20.3 ms) in the processor. Its high-pass filter takes out what is below about 100 Hz, and it
processes up to 32 kHz, so white noise loses part of its top band; a voice above 100 Hz keeps over
80 % of its energy. To chain a neural suppressor after it, run a second processor with that engine
on its output.

Measured on 2026-12-04 with `mise run ts:test:audio-processing` (headless Chromium 153, a Linux
Sprite; Firefox below): a voice-like harmonic series, on and off every 250 ms, under steady noise at about −30 dBFS.
Offline (an `OfflineAudioContext`), the output was late by exactly the 1,530 samples reported, took
the noise in the pauses down by 31.1 dB, and kept 97 % of the voice's level. Realtime, GTCRN
processed 2,752 of 2,757 ms rendered in 172 frames, at 2 ms per 16 ms frame (p95, whole
milliseconds) and no overrun; an echo-cancellation stand-in that subtracts its reference from the
same signal output silence, so the reference reaches the kernel sample-aligned. The same network
took 1.49 ms per frame in Node on that machine, about 9 % of its core; the audio-quality lab
measured 1.89 % of an Apple Silicon core (DNSMOS OVRL on keyboard typing 1.92 raw, 2.13 with WebRTC's
Wiener suppressor, 2.61 with GTCRN, 2.91 with DeepFilterNet3). No open model removes competing
voices.

sonora, in the same runs: an echo of the reference (the signal 50 ms later at half its level, through
a `DelayNode`) taken down by 31.8 and 41.9 dB over the second half of a 3 s phase, at 1 ms per 10 ms
frame (p95; the longest 11 to 13 ms, the first), in 3,000 ms of 3,008 rendered. Firefox 155, on a
PulseAudio null sink, ran every phase the same: the offline output again late by exactly 1,530
samples with the noise 31.1 dB down, and sonora's echo 34.1 dB down. Its worklet scope has no
`performance` either. In Node, on a linear echo (50 ms, plus a reflection 5 ms after it), sonora
reached 43 dB ERLE after 4 s and 32 dB in the first second, at 0.33 ms per frame; the audio-quality
lab measured 29 to 38 dB ERLE (AECMOS echo 4.71 to 4.77) on 30 ms, 190 ms Bluetooth and nonlinear
echo, at 1.76 % of an Apple Silicon core. On this Sprite GTCRN takes about 10 % of a core, in one
burst every 16 ms: Firefox missed a quantum's deadline 2 to 7 times in 188 frames there.

#### Stamping

Stamp the encoder's input (`new VideoFrame(frame, { timestamp })`, the `AudioData` timestamp) and
the encoded chunks carry the timeline, so `chunkToLocFrame` passes it through unchanged. WebCodecs
timestamps are 64-bit microseconds, so epoch values fit. If a chunk still carries the clock's own
source time, `timestampOffsetUs: clock.originEpochUs - clock.originUs` maps it. Both are whole
microseconds, so that offset is valid. A camera has a capture latency too, typically a frame or
two. Subtract it from the video timestamps if you know it.
A sample timeline suits sources with no clock of their own to calibrate against, such as a file
or a synthetic tone. A live device's counter drifts against the monotonic source by up to about
100 ppm, and it changes rate and stalls when the device changes. Use a calibrated source timeline
for live capture instead.

### Playout clock (player)

`createPlayoutClock()` / `PlayoutClock()` answers one question for the video renderer: when should
the frame with this timestamp be shown? It is DOM-free and transport-agnostic, with the same
injected time source as the broadcast clock, so a Python player or a test drives it with numbers.

Audio is the master. The audio path calls `reportAudio(timestampUs, atUs?)` /
`report_audio(timestamp_us, at_us=None)` with the timeline timestamp that is audible at local time
`at` (default: now). That is the timestamp leaving the speaker. In a browser, take the context
time audible now from the render clock: `currentTime` sampled against `performance.now()`,
min-filtered as for capture, minus `baseLatency + outputLatency`. The player maps that context
time to the media timestamp it scheduled there, then reports `reportAudio(mediaUs, nowUs)`.
`getOutputTimestamp()` gives the same answer in Chromium, but in Firefox (148) its pair is the
render pair, and reporting from it plays audio late by the output delay (33–36 ms measured). Read
the latencies fresh for every report: the output delay changes with the device. Switching to
Bluetooth earbuds can add 150 ms or more, and a value cached at startup leaves video that far
ahead. Where an application reports at handover time instead, it subtracts the jitter-buffer
depth, the current `outputLatency`, and any extra path, such as a WebRTC loopback for echo
cancellation. A
step in the output delay moves the position once. Video then holds frames, or drops them, by that
step and stays in sync after it. Between reports the clock extrapolates at real-time rate:
`position = reported + (now − at)`. Reports re-anchor it, so the audio device's drift never builds
up. Audio silence is measured from when the latest report arrived, not from its `at`, so a report
that describes a moment slightly in the past still counts as fresh.

The clock has three modes:

| Mode | When | Position |
| --- | --- | --- |
| `idle` | Created, or after `reset()`, with nothing reported or asked yet | None; the next `due()` anchors wall pacing |
| `audio` | A report arrived within `audioTimeoutUs` | Extrapolated from the latest report |
| `wall` | No audio has ever been reported, after `stopAudio()` / `stop_audio()`, or once reports have been silent for `audioTimeoutUs` | Wall clock from an anchor: the first frame asked about from `idle`, or the audio position when audio went quiet, so nothing jumps |

The next audio report returns the clock to `audio`.

`due(timestampUs)` compares the frame with the position: `offset = timestamp − position`, where
positive means the frame is early. The decision is one of three:

| Decision | When | The renderer |
| --- | --- | --- |
| `wait`, with `waitUs = ceil(offset)` | `0 < offset ≤ maxVideoDelayUs` | Holds the frame and asks again after the wait |
| `show` | `−lateDropUs ≤ offset ≤ 0`, or a re-sync (below) | Shows it now |
| `drop` | `offset < −lateDropUs` | Discards it; audio has already moved past it |

Every decision carries `offsetUs`, rounded to integer µs, so the application can log its sync error.
From `idle`, the first `due()` anchors wall pacing on that frame and returns `show` with offset 0.

Re-sync with `maxVideoDelayUs`. In `audio` mode, a frame more than `maxVideoDelayUs` early is
shown now and not held: video that far ahead of audio means the two tracks are not on one timeline,
and freezing the picture would not fix that. The offset reports the gap. In `wall` mode, a frame
more than `maxVideoDelayUs` early, or more than the target latency late, re-anchors the clock on
itself and is shown. This covers a timeline jump and recovery after a network stall, which would
otherwise make every later frame late. A frame reader never passes a frame that late, so behind one
the late re-anchor happens only at its resync. A late frame in `audio` mode is always judged against audio and dropped. If video is late
consistently, the audio path needs a deeper buffer, and the clock cannot add one.

| Option | TypeScript | Python | Default | Why |
| --- | --- | --- | --- | --- |
| Late-drop threshold | `lateDropUs` | `late_drop_us` | 40,000 | A late frame makes audio effectively early; EBU R37 puts the audio-early limit at 40 ms |
| Lead before re-sync | `maxVideoDelayUs` | `max_video_delay_us` | 1,000,000 | Above a deep audio jitter buffer plus output latency |
| Audio silence before wall pacing | `audioTimeoutUs` | `audio_timeout_us` | 500,000 | Reports come every 10–20 ms; half a second without one is a stall or a mute |
| Target latency | `targetLatencyUs` | `target_latency_us` | 2 × the longest of the last four reported keyframe intervals; 2,000,000 before any | Two GOPs: room to wait for a late group and still decode up to the next keyframe; see [Frame reader](#frame-reader). For a broadcast with no video, pass `AUDIO_ONLY_TARGET_LATENCY_US` (500,000); see [Audio player](#audio-player) |
| Time source | `now` | `now_us` | `performance.now()` µs / `time.monotonic_ns() // 1000` | Injected so tests are exact |

The clock does not buffer, decode, or render frames. The [video player](#video-player) does that on top of
it. The clock never changes how much audio is buffered.
The target it is built for is the broadcast guidance of ITU-R BT.1359 and EBU R37: audio within
about ±45 ms of video, and not audibly early.

A player's decoders do not carry timestamps through either. After a gap in its input, Chromium's
Opus decoder (147) keeps counting from before the gap. So either reset the audio decoder wherever the
next timestamp is not the one expected, or do what the [audio player](#audio-player) does: give the
decoder contiguous timestamps and map its output back. Chromium does not trim Opus's 6.5 ms pre-skip, so its decoded
audio plays that much late.

#### Measured in browsers

`mise run ts:test:av-sync` publishes
the WebCodecs example's canvas and microphone and plays them back in the same page, through the
production Relay in Chromium and through the in-memory relay hub in Firefox (and, since Firefox 155,
through the Relay too, as described below). Every 600 ms the canvas
flashes white and a synthetic microphone beeps. The A/V offset is how much later the beep reached
the player's output after it was emitted than the white frame was shown after it was captured.
Frame quantization does not count, because the white frame's own capture time is the video
reference. The figures are net of the beep's path to the capture worklet. That path stands in for
a real microphone's input latency, which no browser reports ([Capture latency](#capture-latency)), and it was 0–55 ms here.
"Settled" leaves out events emitted or played within 2 s of any switch. Results from 2026-10-07, in
ms, positive when audio is late:

| Phase | Chromium 147, Relay: settled mean [min, max] | Firefox 148, hub: settled mean [min, max] |
| --- | --- | --- |
| Baseline | 3.9 [−6.1, 22.3] | −2.4 [−13.6, 0.4] |
| Second microphone (16 kHz) | 2.0 [−13.9, 10.0] | −0.4 [−1.6, 0.8] |
| Replaced capture context | 2.5 [−6.7, 10.3] | −0.5 [−2.2, 2.4] |
| Output delay +200 ms | 8.4 [−4.1, 28.9] | −0.2 [−6.9, 4.1] |
| Audio resumed after a 3 s gap | 8.3 [−6.0, 27.1] | −4.3 [−6.2, −0.9] |

Across all phases, Chromium's mean was 4.7 ms (p95 17.5, worst 28.9) and Firefox's was −1.5 ms
(p95 5.6, worst −13.6). Transients stayed within the same bounds: the worst event in the 2 s after
any switch was −14.1 ms in Chromium and −8.2 ms in Firefox. The output-delay step held video once
for about 230 ms, as designed. During the audio gap the clock paced video by the wall clock, with no
dropped frame and no pause between frames longer than 44 ms. With the defaults (`lateDropUs` 40 ms,
`maxVideoDelayUs` 1 s, `audioTimeoutUs` 500 ms), no frame was dropped in any phase. The one
outlier came at startup: the first flash, emitted before any audio had reached the player, was off
by −246 ms while the clock was still pacing by the wall clock.

A re-run on 2026-10-14, after every timestamp moved onto the Unix epoch, gave the same
picture with 8 s phases: settled means between 2.2 and 5.3 ms in Chromium through the Relay and
between −3.6 and 0.8 ms in Firefox through the hub, with no frame dropped in either.

The same runs show how far `getOutputTimestamp()`'s capture formula lands from the render clock.
In Chromium it was +5 ms (median; p5 −1, p95 16). In Firefox it was −48 ms (p5 −50, p95 −42),
which would stamp audio that much early. With players reporting from `getOutputTimestamp()`, Firefox
played audio 33–36 ms late, and Chromium's settled offsets stayed within ±17 ms.

Firefox reaches the Relay over WebTransport from 155 (stable 2026-09-01), which added the
`protocols` option and the `protocol` attribute. Firefox 148 has neither, and the SDK refuses a
session that negotiates no protocol ([transport-adapter.md](transport-adapter.md), TA-7). A run on
2026-10-19, with Playwright's
Chromium 153 and Firefox 155 both through the production Relay (sjc), passed every phase, in ms:

| Phase | Chromium 153, Relay: settled mean [min, max] | Firefox 155, Relay: settled mean [min, max] |
| --- | --- | --- |
| Baseline | 6.1 [1.1, 15.6] | −1.8 [−3.1, 0.5] |
| Second microphone (16 kHz) | 4.2 [−2.3, 11.2] | −2.5 [−4.8, 0.5] |
| Replaced capture context | 3.2 [−4.9, 13.3] | −4.3 [−6.1, 1.2] |
| Output delay +200 ms | 5.0 [−12.3, 20.8] | −3.5 [−5.5, −0.5] |
| Audio resumed after a 3 s gap | 4.8 [−19.3, 29.4] | −2.0 [−5.1, 1.2] |

Each dropped at most one frame in the whole run. The same day's Firefox run through the hub failed,
in 148 and in 155 alike, with nearly every video frame judged late. The cause was the test hubs,
which put each object on a stream of its own so that frame readers never saw a whole group, not
lateness. Both hubs were fixed on 2026-10-20.

Over QMux over WebSocket (`@caprid/relay-websocket`), Firefox 148 and Playwright's WebKit both passed
the live data scenario against a local moq-relay 0.17.5 on 2026-10-17
([QMux over WebSocket](relay-interop.md#qmux-over-websocket)). The A/V sync run has not been
repeated over WebSocket. Firefox also needs an audio server: without one, its `AudioContext` stays
suspended. Its H.264 `VideoEncoder` (148, Linux) holds about 41 frames, 1.4 s, even with `latencyMode: 'realtime'`, while VP8, VP9 and AV1 return each frame within
milliseconds. So its video arrives that much after its audio. The playout clock keeps audio the
master and would drop video that late, so the Firefox run gives the player a 1.6 s audio jitter
buffer. Firefox 155 still needs it: with a 150 ms buffer it showed no video through the Relay.
Playwright's WebKit (Safari 26.4's engine, on Linux) runs the hub scenario with short phases
(settled offsets 4–7 ms), but at full length it stops responding partway through. It cannot open a
WebTransport session to the Relay (it can reach it over WebSocket, above), and its
`getOutputTimestamp()` is seconds off. It is opt-in
(`AV_SYNC_RUNS=webkit:hub`) and says nothing about Safari on macOS.

### Frame reader

Implemented in both SDKs.
[behavior.md](behavior.md#media-subscribing) holds the testable rules.

Each group travels on its own stream, and streams are not ordered relative to each other. After a
2 s stall through the impairment proxy, the live A/V test's player, which fed every video object to
one decoder in arrival order, crashed its decoder on `… g10/o0, g6/o1 … g6/o4, g9/o0, g9/o1,
g10/o1`: the tail of group 6's stalled stream arrived after group 10's keyframe. Nothing was lost.
The same stall left about 2.3 s of audio scheduled ahead, against about 0.14 s normally, because the
player re-anchored its jitter buffer on the first late frame.

The frame sequencer is the decision engine, a pure state machine in the format package like the
playout clock: events in, frames out, and how long until a wait can end. The frame reader in the
product package is the glue. It is a subscription's or a want's handlers, feeds every event to the
sequencer, and polls again when the wait ends. The product package cannot import the format
package, so the reader takes the sequencer as an argument.

- **One budget.** Lateness is measured against the playout clock's position, the media time that
  should be playing now. It advances in real time through a stall, so a burst that arrives after one
  is already behind it. Nothing depends on the publisher's and viewer's system clocks agreeing. The
  budget is the clock's `targetLatencyUs`, so all tracks of a broadcast and the clock's own late
  re-anchor share one number.
- **The default follows the stream.** The video sequencer reports the interval between the
  keyframes of consecutive groups. The clock keeps the last four and takes twice the longest, so a
  forced keyframe (`onKeyframeNeeded`) does not shrink the budget. Before two consecutive keyframes
  have arrived it is 2 s, twice the examples' one-second keyframe interval. msf-01 has no catalog
  field for keyframe spacing, and its `targetLatency` (§5.2.8) means end-to-end wall-clock latency,
  so neither is read.
- **Video waits only while it is worth it.** In-order frames go out at once. A gap, or a still-open
  older group, holds newer frames until the last delivered frame's timestamp plus the target
  latency, because the missing frame is later than that one. A group that has not been seen may
  never come, since a failed group's ID is not reused, so the next keyframe waits for it only while
  it is not yet due. Past the deadline the sequencer skips to the next keyframe within the budget and
  marks a `gap`, and the player resets its decoder there. One exception: when the waiting keyframe
  is more than the target latency ahead of the position, the sequencer does not wait for the
  deadline. It resyncs forward on that keyframe at once (below).
- **Audio is not held.** No audio frame depends on another, so a frame more than the clock's
  `lateDropUs` behind the position is dropped at once, and nothing waits for a missing one. A budget
  of two GOPs for audio would keep almost all of a 2 s blackout's burst, and the player would
  re-anchor on it and stay that far behind.
- **Resync.** If frames keep arriving but none within the budget for one whole target latency,
  and their lateness holds steady, the path delay has grown for good. Lateness that keeps growing
  is a stall, and lateness that shrinks is its backlog draining. Neither resyncs, because the frames
  the clock would anchor on are about to be caught up with. The sequencer delivers the newest late keyframe group (or audio
  frame), marks it `resync`, and resets the clock so it re-anchors there, rather than leave the
  player black or silent. An audio resync anchors the clock on its frame at once: video, whose
  pictures lead the audio that arrives with them, would otherwise anchor it first and leave the
  audio late again.
- **Audio after a silence is not a backlog.** A talker who unmutes sends fresh frames, while a relay
  that held audio through a stall delivers it about as late as the stall was long. So a frame that
  ends a silence of at least the target latency, late by less than a quarter of the target
  latency, resyncs on itself at once instead of being dropped, unless audio reports pace the
  clock. Later than that, it is judged as before, so a backlog is still dropped and caught up with. Without it, a
  camera that re-anchored the clock during a long mute left the talker's audio 40–60 ms late against
  it: every frame was dropped before the player could report, and each catch-up's replacement was as
  late again.
- **Resync forward.** A clock anchored on old frames, by a resync onto a delay that later
  recovered, sees fresher frames arrive more than the target latency ahead of its position. That is
  a resync too, forward, so the old delay does not become lasting latency. The player drops the
  audio and video it had scheduled on the old anchor. Video resyncs forward on a keyframe, and a
  wait for a missing frame does not hold it back: the sequencer passes over the group it was
  waiting on, and any group below the keyframe's that started without its own, and delivers the
  keyframe marked `resync` (#511). A video-only stream has no audio track to reset the shared
  clock, so without this a gap during a backlog would keep the backlog as latency.
- **Restart and Move.** A want's Restart or Move restarts the sequencer, since group IDs start over,
  and marks the next frame `restart`. So does a later subscription accepted on a reader that already
  read one, since its group IDs are its own track's: a Huddle listener that kept its video reader
  across a layer change through none (video-mid, unwanted, then video-hi wanted) judged video-hi's
  groups, about 150 below video-mid's, as behind, and dropped all 8,427 of its frames for 5 min
  until they passed (call wxj-qbcb-amj, 2026-12-03).
- **Catch-up (TypeScript only).** A resync re-anchors on the newest late frames and leaves the relay's
  backlog in place, so the delay behind a stall becomes lasting latency. With `catchUpAfterUs`, a sequencer whose frames keep arriving late with
  none delivered for that long asks its owner to replace the subscription at the live edge instead,
  which drops the backlog. The threshold has to stay below the target latency, or the resync comes
  first. Since the target latency follows the keyframe interval, `catchUpAfterUs` is a number or a
  function of the current target latency, held to the same rules (positive, finite) (#682). The
  function is called when the sequencer is created, to check it, and at each poll that finds a late
  streak not yet signalled. A threshold below the target latency is judged before the resync, even by
  a poll that finds both due, and the replacement then has the target latency less the threshold, as
  they were at the signal, before a resync falls back; a target that drops before or after the signal
  does not shorten that. At or above the target, the resync comes first and is never signalled
  together with a catch-up. Python's sequencer has no catch-up.

Measured live on 2026-10-15: the A/V test (`mise run ts:test:av-sync`) in Chromium 147 against
`sjc.relay.mux.global`, through a UDP impairment proxy that, 4 s into playback, either blacked out
both directions for 2 s or capped the uplink at 80 kbit/s (1 s queue) for 4 s. The publisher uses
the default delivery timeouts. The player reads
both tracks through frame readers, keeps a 150 ms audio jitter buffer, drops audio whose slot has
passed instead of re-anchoring on it, and re-anchors at a resync, a restart, or a schedule more than
100 ms beyond its depth. "Ahead" is the audio scheduled ahead of the context's time at each later
phase boundary, the first about 6 s after the impairment:

| Impairment | Before (the player decoding in arrival order) | With the frame reader, final round |
| --- | --- | --- |
| None | Passes; 130–185 ms ahead | 3 of 3 passed; 130–158 ms ahead |
| 2 s blackout | 0 of 2: `EncodingError` from an old group's tail after a newer keyframe, or about 2.6 s ahead for the rest of the run | 3 of 3 passed; 120–170 ms ahead |
| Uplink capped for 4 s | 0 of 2: `EncodingError`, or about 3.5 s ahead for the rest of the run | 3 of 3 passed; 126–197 ms ahead |

Over the rounds before the final one, after the media delivery timeouts landed: 14 of 15 unimpaired runs, 11 of 12
blackouts and 11 of 11 capped runs passed. Unimpaired, the readers' counters stayed at zero skips and
resyncs, with at most two audio frames dropped as late. The two failures were an unimpaired video
stall of 3.2 s, before the player's last fixes and not seen again, and the WebCodecs example's own
encoder-queue guard ("The audio encoder cannot keep up") tripping after one blackout.

Getting here took three rules found in these runs: a resync only on a steady delay, a resync
forward when the clock is behind what arrives, and the player's bounded jitter buffer.

The publisher side of the same stall is the
delivery timeouts. They derive from the same keyframe interval, about one interval for video, under
the reader's two, so a publisher stops spending bandwidth on frames the reader would drop. Nothing
links the two on the wire.

#### Timestamp playout

TypeScript only (the frame sequencer's `timestampPlayout`), off by default. A text-to-speech agent
generates its reply faster than real time, and MoQ lets it send each frame as it is generated,
stamped with its slot on the timeline, rather than pace it as WebRTC must. A player then has to hold
what arrives early and play each frame at its timestamp. The sequencer without it does not: a frame
more than the clock's target latency ahead of the position (`AUDIO_ONLY_TARGET_LATENCY_US`, 500 ms,
for audio) resyncs it forward, as after a stall, which drops what the player holds and re-anchors on
the newest frame, and the jitter buffer trims what it holds beyond its target. relay-dev's offline
replay of bursty TTS traces through it discarded about 90% of the clip (moq-netbench
`plans/README.md`, "Stage 4 wave 2's agent cells").

```ts
const input = player.addInput({ clock, decoderConfig });
const sequencer = createFrameSequencer({
  clock,
  grouping: 'frame',
  timestampPlayout: { leadUs: () => input.playoutLeadUs },
});
```

- A frame, and every frame after it, waits until its timestamp is within `leadUs` of the clock's
  position. The poll's `waitUs` says when, so a frame reader releases each frame on time.
- The lead is what the player holds beyond what is audible: `input.playoutLeadUs`, the output delay
  (`baseLatency + outputLatency + player.outputDelayUs`) plus the jitter target now, keeps the
  jitter buffer at its target. A longer constant lead leaves more held than the target, and the
  buffer's trim drops the excess every second; a shorter one leaves the buffer short of its target.
  Default 100 ms, the player's default target and a 40 ms output delay.
- While the clock has no position (nothing has played yet, or after a reset), the first frame
  anchors a position of the sequencer's own on the clock's local time. The clock's takes over as
  soon as the player reports.
- Only a frame more than `horizonUs` (default 30 s) ahead of the position, the clock's or the
  sequencer's own, resyncs forward, as a timeline jump. The
  sequencer holds up to a horizon of frames (at 2.5 ms each), beyond the 1,024 it holds otherwise.
- A live talker's frames are never early, so they play as without it: late drop, resync and
  catch-up are unchanged. `stats.early` counts the frames held. A restart (a want's Restart or Move)
  drops every frame held.
- **Delay added by underruns is given back.** Each underrun leaves the clock further behind local
  time, by the silence it played. Without timestamp playout, frames that then arrive early fill the
  jitter buffer past its target and its trim gives that delay back. With it, frames reach the buffer
  only a lead ahead, so the buffer never holds more than its target and never trims: a queue that
  built and drained would leave its delay for good. So the sequencer keeps the least delay seen from
  the clock's position to its local time since the clock was last reset, with the lead in force then,
  and releases held frames early by however much the delay now exceeds it, less any growth of the
  lead since (a jitter target that grew holds more on purpose), beyond 40 ms (a frame or two of report
  noise). The buffer then holds that excess and trims it, as it does without timestamp playout. A TTS
  talker whose frames came early all along has added nothing, and plays at its timestamps as before.

**Measured on relay-dev's voice benchmark.** Stage 4ai-tts (relay-sdks build tag
`netbench/stage4-ai`, 5a4bd33, the same code without the give-back above; moq-relay 0.17.9; runs
run-20261029-054413-95db41, run-20261029-102627-5276c7, run-20261029-105904-7de8ee and
run-20261029-112630-e14a13; finding C-3 in relay-dev `moq-netbench/results/voice/FINDINGS.md`): the
agent's TTS fed at four times real time, each frame stamped with its slot. With timestamp playout
the listener played 100% of the audio on a clean path, 99.7% with 60 ms loss bursts and 98.1% on
LTE with a download (R 89.2, 87.9 and 71.6). Without it, the same player played 5% (R 11.2 clean):
it resyncs on early frames. WebRTC fed the same bursts played 39.2% clean (38.3% on LTE) and dropped
the rest, whatever its jitter buffer target; paced, it played 100%. Wave 2's agent cells (finding
R-AG-01) had shown the player without it failing the same feed live: every clean round suspect, and
on LTE 2,497 and 2,159 ms mouth-to-ear with 41.4 and 24.1 drops a minute, R 0.

The same runs found the give-back's reason (finding A-16): on LTE with a download, a paced talker
through timestamp playout sat at 960 ms mouth-to-ear (R 43.5), against 378 ms for the bursty talker
and 540 ms for paced WebRTC; with 60 ms loss bursts, 252 against 146 ms. A simulation of the
sequencer and the playout clock with a model of the jitter buffer (its grow, shrink, trim and hard
bound; a paced 20 ms talker; a queue growing to 700 ms over 30 s, then draining) reproduces it: the
median mouth-to-ear 10 to 30 s after the drain was 120 ms without timestamp playout and 840 ms with
it, as the clock never caught up. With the give-back it is 140 ms. The bursty talker through the
same queue played 98.1% at 300 ms after the drain without the give-back, 97.4% at 120 ms with it;
on a path without a queue neither talker changed (bursty 100% played, paced 100 ms). The bench has
not run the give-back yet.

Measured locally on 2026-10-29 (relay-3cnp.399, before the give-back): moq-relay 0.17.9
(`30fd9d450`) built from source and the talker in one network namespace of relay-dev's moq-netbench
rig (`rig local`), the listener in the other behind the rig's profile (`rig apply`, the downlink
shaped on the peer), both on this SDK over native QUIC. The listener is relay-sdks' own receive chain
composed as the example listener (frame reader, frame sequencer, audio input, its worklet and the
WASM Opus decoder), with Web Audio stood in for in real time (558-frame render callbacks, a 20 ms
output delay); a frame counts as played when its decoded audio reaches the output. A TTS agent sends
six 8 s turns, 2 s apart, each handed over at four times real time from its first frame's slot
(2,400 frames of 20 ms), with and without `timestampPlayout` (`leadUs: () => input.playoutLeadUs`).
Without it the player discarded about 91% of the clip on every link: the sequencer dropped most
frames as late and the jitter buffer trimmed about 6 s, and what it did play came up to 5.9 s before
its slot. With it, every frame that arrived played, at a constant delay from its slot within each
turn (the listener's own delay plus the lead), with no trim and no resync; QUIC's resends on the
lossy link arrived while their frames were still held. The one frame lost in a second lossy run was
100 ms into the first turn, sent 75 ms ahead of its slot: too little lead for a resend over a 50 ms
round trip, as for any frame a live talker sends.

| Link (rig profile) | Played without it | Its losses | Played with it | Mouth-to-ear from the slot, with it |
| --- | --- | --- | --- | --- |
| Clean | 203 of 2,400 (91.5% dropped) | 1,938 late, 6.18 s trimmed | 2,400 of 2,400 | 40 ms (53 ms max) |
| `loss-random-2` (50 ms RTT, 2% loss) | 206 (91.4%) | 1,942 late, 6.20 s trimmed | 2,400; 2,399 in a second run | 64 ms (77 ms) |
| `narrow` (30 ms RTT, 2/1 Mbit/s, 500 ms FIFO) | 210 (91.2%) | 1,935 late, 6.16 s trimmed | 2,400 | 47 ms (60 ms) |
| `narrow`, a bulk CUBIC download filling the FIFO | 215 (91.0%) | 1,921 late, 6.61 s trimmed, 12 resyncs | 2,398 (2 late, 1 underrun) | 473 ms (513 ms) |

### Audio player

TypeScript only, in
`@caprid/moq-media`: `createAudioPlayer({ context })` plays any number of inputs, usually one per
speaker, into one `AudioContext`. Each `player.addInput({ clock, decoderConfig })` takes frames in
decode order from a frame reader (`onFrame: input.push`), decodes them with WebCodecs, holds them in
a jitter buffer in an `AudioWorklet`, and reports what is audible to its broadcast's playout clock.
Every input goes through its own gain into `player.output`, which the application connects. The
player has no UI and no transport, so the Video.js renderer can use the same core behind its own
frames-in, clock-out seam.

**Decoding.** The decoder is built from the catalog entry (`audioDecoderConfigFromTrack`), or
defaults to Opus at 48 kHz. Decoders count output timestamps on from their first input (see
[Playout clock](#playout-clock-player)). A gap up to 1 s, from frames lost or dropped as behind or
late, keeps the decoder. The input gives the decoder each frame with the gaps before it taken out,
so the decoder's input is contiguous, and maps each output back by the gap in force where that output
starts. This works whether a decoder counts on from its first input, as Chromium's does, or keeps its
input's timestamps. The worklet fills the gap with silence. Replacing the decoder at every gap, as the
input once did, cost more than the gap. In a customer's AAC test, 1,029 frames dropped as behind made
564 decoder resets, one per run of dropped frames. Each reset made the frames after it wait for the
old decoder's flush, and started a fresh AAC decoder without the previous frame's overlap. The input
starts a new decoder only where a frame starts a new timeline: a gap over 1 s, as for Opus with
concealment, or a discontinuity before any frame's length is known (an AAC frame's comes with the first
decoded output). For Opus the previous frame's length is read from its TOC byte (RFC 6716 §3.1), so the
check does not wait for decoder output. At a jump the old decoder is flushed, not closed: a frame reader
can deliver frames and the jump after them in one poll, before any of them is decoded, so the old
decoder first outputs what it was given, and the frames after the jump wait for the new decoder until
it has. A frame that starts before the previous one ended is behind it and is dropped
as late. A `resync` or `restart` closes the decoder, drops its pending output, and flushes what the
buffer holds, all of which belongs to the replaced timeline. A `restart` also forgets earlier cuts.
A `resync` keeps them, because audio a talker interrupted can still arrive behind one. A context at another rate than the decoder's gets linearly resampled
audio.

**Loss concealment.** WebCodecs' `AudioDecoder` has no packet-loss concealment and cannot decode
the in-band FEC (LBRR) an Opus encoder puts in the next packet, so a frame that never came would
play as silence. With `lossConcealment` on (the default), an Opus input decodes instead with libopus
1.5.2 compiled to WebAssembly (decoder only, 116 KB, imports nothing; built by
`ts/packages/moq-media/scripts/build-opus-wasm.sh` from pinned sources and committed as base64,
with its SHA-256 checked by a test). It decodes synchronously on the main thread with one decoder
for the input's life. At a `gap` (frames skipped: lost, or too late for the sequencer) the next
frame's FEC rebuilds the frame just before it when that packet carries LBRR, and libopus's
concealment synthesizes the rest of the gap, up to 120 ms, from the decoder's own state. Past that,
the worklet plays silence, as for any gap. The filled audio carries the missing timestamps, so the
buffer plays on without a hole. The main thread fills every gap up to 1 s that no cut spans, and the
decoder follows on from the concealment. The worklet holds filled audio only where it continues held
audio (playing, or filling to its target) or playback (still playing, a quantum having just taken the
last sample), as its own silence fill works inside held audio; once the buffer has run dry, been
flushed or never filled, it drops the fill, which would play late and add its length to the delay. The
worklet decides, not the main thread, whose reports of the buffer's state are up to one report (about
20 ms) old: deciding there filled gaps that came after the buffer ran dry but before its report, and
left a loss while the buffer was filling to its target as silence. A gap that spans a cut or exceeds
1 s is not filled, and a `resync` or a `restart` starts a new timeline: each resets the decoder, so the
frame after it is not decoded from state that belongs before the gap. `synthesizedUs` and
`recoveredUs` count what was filled, less, from the next report, what the worklet dropped.
`lossConcealment: false`, a codec other than Opus, or a realm without WebAssembly decodes with
WebCodecs as described above. Measured offline on stage-2 netbench arrivals at 2% random loss
(relay-dev `moq-netbench/docs/moq-optimisation.md`): drops from about 56 a minute to 16 with
concealment alone and 3 with the publisher's in-band FEC, at no added delay.

**Jitter buffer.** A ring in the worklet, in the context's frames, starting from the numbers
Huddle's player worklet runs with (`demos/huddle`):

| Rule | Default | Why |
| --- | --- | --- |
| Hold the target before playing, at the start and after running dry | 60 ms | Three 20 ms Opus frames: room for one late frame and a burst of two. Huddle runs on the Relay with this start. The A/V test's fixed 150 ms was sized for video and Firefox's encoder, not for voice |
| Grow the target after an underrun | +40 ms | Two Opus frames: react hard, since the shrink below gives it back within seconds when the spike was a one-off (relay-dev relay-3cnp.170; Huddle grew 20 ms and gave it back in 16 s) |
| Count an underrun only when audio comes back within the ceiling, and not after a flush | | A longer dry spell is the talker going quiet, which no buffer would cover; audio after a flush starts a new timeline |
| Shrink the target after 2 s with no underrun | −10 ms, to 20 ms | The jitter is measured where it shows, in what the buffer never used (the trim below), so the floor only has to cover a render callback and timing noise. Measured on network arrivals replayed offline, not on a busy page: a main thread that stalls delays decoded audio on its way to the worklet, and a lower floor leaves less room for that before an underrun (which then grows the target). Huddle's 40 ms floor and 8 s cadence held audio 20–60 ms longer than WebRTC's NetEQ on every stage-2 netbench path, from the same arrivals (relay-dev `moq-netbench/docs/moq-optimisation.md`) |
| Ceiling | 400 ms, and never more than the clock's target latency less the output delay and 40 ms | Huddle's ceiling; a frame further ahead of the clock than its target latency makes the frame sequencer resync forward, which would flush the buffer |
| Trim, each second, held audio that never dipped to the target | when ≥ 5 ms, and not while the playback rate is below 1 or the input holds (`trimLatency: false`) | A burst after a stall would otherwise stay as lasting latency, since audio arrives as fast as it plays; a rate below 1 gains that delay on purpose |
| Hard bound | 2 × target + 60 ms, under the ceiling; the ceiling when the input holds | Huddle's backlog bound |
| A frame that never came, inside held audio | silence for its length, up to 1 s | Keeps later audio on time. With loss concealment the main thread fills an Opus gap before it reaches the worklet (above), so this covers what concealment leaves and the WebCodecs path |

**Codecs without loss concealment.** The table's numbers are Opus's, measured on voice. Any
other codec, such as AAC (`mp4a.40.2`), has no packet-loss concealment, so every frame dropped and
every trim is heard. In music that is a click. An input whose `decoderConfig.codec` is not `opus`
defaults to a 250 ms target, a floor at its start target (under its ceiling), and `trimLatency:
false`. A default floor, for any codec, gives way to a lower ceiling from the clock's budget, so a deeper
default never holds a frame further ahead than the clock's target latency. When the ceiling rises again,
the floor comes back, and the target with it. A floor the application sets
holds above it, as before. It holds the latency that underruns and bursts add, and only the ceiling drops audio. Each
option the application sets wins. `audioPlayoutDefaults(codec)` returns the defaults and a 150 ms
reorder window for the track's frame sequencer. The sequencer does not know the codec, and a quick
join creates it before the catalog, so its own default stays 0. These numbers come from a customer's
AAC test (AAC-LC stereo, 48 kHz, 512 kbps, one frame per group). With the Opus defaults, Chrome on Wi-Fi
dropped 15% of the frames as behind, with 564 decoder resets and 17 underruns. Playback was clean with
a 150 to 300 ms reorder window and a fixed 250 ms buffer on desktop, and a fixed 400 ms buffer on an
iPhone over Wi-Fi. Holding, not shedding latency without a click, is the simplest clean choice. A rate
nudge shifts the pitch, and a pitch-preserving time-stretch (WSOLA) is a project of its own. Trimming
only in silence rarely finds any in music. A fixed buffer at the ceiling also trims a little whenever a
frame arrives earlier than any before it, and played clean in that test.

**Joining sooner.** The recommended join for a listener whose time to first audio matters, such as a voice
conversation; the voice bot example's `listenAudio` joins this way. The parts are optional API, and a
player that uses none of them joins as the sections above describe. They exist for relay-dev's voice
benchmark (relay-3cnp.351, stage 4.3), which found MoQ's first audio about 200 ms behind WebRTC's on
a clean path, all of it between the catalog and the audio SUBSCRIBE. Profiled in Chromium, that time
is the listener's own: the benchmark page waited for its diagnostic tap's first block plus 200 ms
(about 285 ms) before subscribing, and the page built the `AudioContext` (about 30 ms,
synchronous), loaded the tap's and the player's worklet modules and libopus one after another after
the catalog (about 25 ms more). The relay's part, SUBSCRIBE to SUBSCRIBE_OK, was two round trips, as
for the catalog. A join that is quick:

1. Starts the connect, then builds the audio side while the handshake and the catalog are on their
   way: the `AudioContext`, `context.resume()` and `warmAudioPlayer(context)`, which loads the
   jitter buffer's worklet module and compiles libopus at once. A player created on that context
   later loads neither again. Its libopus load decodes the embedded module with the engine's
   `Uint8Array.fromBase64` where there is one (`loadWasmOpus({ nativeBase64: true })`), instead of
   a JavaScript loop that holds the main thread for several milliseconds, tens on a busy page.
   Order matters: the context's constructor blocks the main thread, so built after the catalog it
   also delays the SUBSCRIBE_OK and the first objects behind it (measured: 55 ms later). The warm
   belongs inside the user's gesture at the connect: an `AudioContext` created outside a gesture
   stays suspended, so the page creates the context in the click and warms it there. Warming at page
   load measured no faster (289 ms audible against 284 for warming at the connect).
2. Subscribes to the audio track before the player exists, with the frame reader delivering into
   `createFrameHold()`. When the input exists, `hold.release(input.push)` passes every frame kept,
   in order, and every later one straight on. Nothing is dropped or judged by the hold: the
   sequencer has already delivered those frames. A listener that knows the track's name by
   convention (`audio`) subscribes at once with the catalog's subscription, saving the catalog's
   round trips (the fastest row below); the catalog still decides the decoder, so the input is
   added when it arrives. One that waits for the catalog to name the track subscribes after it.
   A talker's [interrupt track](#interrupt-track) is subscribed as soon as the catalog lists it, not
   after the player exists: audio already waits in the hold, and an interrupt sent meanwhile must
   cut it. Interrupts that come before the input exists are applied (`input.cut`) before the hold is
   released, so audio the talker had cut never plays.

A shorter hold before the first audio (`joinJitterTargetUs`, 40 ms against the 60 ms target) was
measured in relay-dev's benchmark (stage 4.3b, finding R-43B-01) and left out: first audio at 242 ms
against 249 clean, but 2 drops in the first 10 s on clean, and 8 against 0 at 2% loss. The play
start stays at the jitter target.

The input records its start in `input.joinPhases` (`AudioInputJoinPhases`), on its clock's time
source: `addedUs`, `firstPushUs`, `firstDecodedUs` (the first decoded audio handed to the
worklet), `firstPlayUs` (when the worklet's first play start renders: each report carries the
context frame where it happened) and `firstAudibleUs` (that plus the output delay clock reports
add). `player.joinPhases` (`AudioPlayerJoinPhases`) has when the worklet module and libopus were
ready, on `performance.now()`. The rest of a join, the transport's ready, the catalog, the SUBSCRIBE
sent, its SUBSCRIBE_OK and the first object, the application sees in its own callbacks.

Measured on a Sprite (relay-3cnp.351): headless Chromium 153 joining a moq-relay at moq-dev main
`6298cbcdf` 20 ms round trip away (a network namespace with 10 ms of netem each way; the talker,
the bench's own, reaches the relay over the same path, as a near cell's does), the benchmark's
shipped player, the benchmark page's order and the joins above, 8 cold joins each (16 for the first row), a fresh browser each. Milliseconds from
the connect's start, medians; "audible" is `firstAudibleUs` or, for the page's own order, the
first clock report's audible time:

| Join | SUBSCRIBE sent | SUBSCRIBE_OK | First object | Audible | Range |
| --- | --- | --- | --- | --- | --- |
| The page's order (73de7ab) | 481 | 525 | 536 | 624 | 599–650 |
| The page's order without the tap's wait | 206 | 249 | 258 | 349 | 327–360 |
| Built after the catalog, subscribed at it, held | 140 | 239 | 256 | 354 | 311–406 |
| Warmed at the connect, subscribed at the catalog, held | 140 | 184 | 193 | 284 | 272–290 |
| Warmed when the page loaded, before the join (24 joins) | 139 | 184 | 193 | 289 | 270–291 |
| Warmed, subscribed at once with the catalog's subscription | 94 | 140 | 144 | 234 | 216–254 |

The transport was ready at 67 ms and the catalog parsed at 139–140 in every row. The first row
matches the benchmark's stage 4.3 cells on a clean near path (connect to audible 634, catalog
161, subscribe 492, first object 554), where WebRTC was audible at 422. The hold held nothing in
these runs: the warmed player was ready before the first object came. Three of about 155 joins that
built the audio side at the connect had an `AudioContext` constructor that took 1.2–6.8 s; none of
about 100 that built it after the catalog, nor 24 that built it when the page loaded, nor 24 more
at the connect in a repeat. With no added delay (the relay on loopback) the page's order was
audible at 470 ms and the warmed join at 164; there the audio side cannot hide under the network:
built at the connect it delayed the transport's ready from 6 to about 55 ms, and built after the
catalog the join was audible at 175.

On relay-dev's voice benchmark, stage 4.3b (run `run-20261028-194400-949931`, relay-sdks build tag
`netbench/stage4-ttfa` = `8eb9246`, moq-relay 0.17.9, 4 rounds per cell), the median time from the
connect's start to the first audible audio, shipped player against quick join: clean 627 ms
against 249 (WebRTC 419; MoQ over WebSocket with the quick join 399); at 2% random loss 957
against 503 (WebRTC 861); at a handover 880 against 456. The quick join had 0 drops in the first
10 s on clean (finding R-43B-01, relay-dev `moq-netbench/results/voice/FINDINGS.md`).

**Clock.** About every 20 ms the worklet posts the context frame it is rendering and the timeline
timestamp of the sample there. The main thread times those posts with a [render clock](#browser-capture),
on the playout clock's own time source, and reports `reportAudio(timestamp, renderedAt +
baseLatency + outputLatency + player.outputDelayUs, input.stats)`, reading the latencies fresh each
time. While the buffer is dry it reports nothing, so the clock runs on by itself and frames that
missed their slot are dropped as late instead of played late.

The input calls four members of its clock, `targetLatencyUs`, `localNow`, `reportAudio` and
`stopAudio` (`AudioInputClock`), so a player can pass its own clock instead of a `PlayoutClock`. The Video.js renderer does: its
clock holds where the buffer ran dry rather than handing over to wall pacing, which would step the
position back when audio resumes. Such a clock needs to know what the worklet has played, which it
cannot rebuild from the frames pushed and the timing of reports, so each report carries the input's
stats, refreshed with it:

| Stat | Meaning |
| --- | --- |
| `heldUntilUs` | Timeline timestamp just past the newest held sample: the end of decoded audio, or `null` when nothing is held |
| `dryAtUs` | Timeline timestamp of the read position where the buffer last ran dry while playing, until it plays again; `null` otherwise, and after a flush or a cut that empties it |
| `playStarts` | Bumped each time playback starts: at the start, after running dry, after a flush or a cut that emptied it |

A report whose `playStarts` is newer than the one before is of audio played after the buffer last
ran dry. A report with the same count, still in flight when it ran dry, is the tail before it. A clock
can hold at `dryAtUs` while it is set and release on the first report of a newer `playStarts`.
`PlayoutClock` ignores the third argument: its behavior is pinned by the shared vectors, and it
paces by wall clock while the buffer is dry.

**Playback rate.** `input.playbackRate` (and the `playbackRate` option), from 0.5 to 2, default 1,
is how much held audio each output frame plays, from the next render quantum. A player that owns
its latency, as the Video.js renderer's controller does with ±5 % for seconds at a time, nudges
it: above 1 sheds latency, below 1 gains it, where trimming would cut audibly and running dry
would play silence. The worklet keeps a fractional read position and reads between held samples
by linear interpolation, as the resampler does, carrying the fraction across quanta and rate
changes, so a change does not click. Pitch shifts with the rate (about 0.85 semitone at 5 %), and there
is no time-stretching. Held audio, the jitter target, trims, the hard bound and underruns stay in
held audio, and `bufferedUs` stays timeline time. Below rate 1 the input does not trim: held
audio that never dips to the target is the latency being gained, and trimming it would cut out what
the slower rate added. Only the hard bound limits it then, and back at rate 1 the usual trim
applies. A player that keeps more latency than that holds it upstream and meters frames in, as the
Video.js renderer does with its subscriber buffer. Reports carry the timestamp at the fractional
read position of the reporting quantum's first sample, so a `PlayoutClock` extrapolating at rate 1
between reports is off by at most |rate − 1| × 20 ms, 1 ms at 5 %. Rate 0 is not a rate: pausing
is `context.suspend()`.

**Audio-only target latency.** The clock's 2 s default waits for keyframe intervals that an
audio-only broadcast never reports. `AUDIO_ONLY_TARGET_LATENCY_US`, 500 ms, is the smallest budget
that still holds the 400 ms jitter-buffer ceiling plus a wired output delay (about 50–60 ms in
Chromium's headless runs below), and it cuts the silence before a resync from 2 s to half a
second. A Bluetooth output delay lowers the ceiling instead: to 260 ms at a 200 ms delay.
ITU-T G.114 puts the limit for most conversation at 400 ms one way, so a jitter buffer near the
ceiling is already the network's failure, not a setting to plan for. The default stays a constant
the application passes, rather than a clock preset or an automatic default, because the clock's
behavior is pinned by shared vectors in both SDKs. `watchBroadcast` reads the catalog, so it applies
the constant itself while a broadcast lists no video ([Watching](#watching)).

**Cut.** `input.cut({ fromUs, untilUs })` drops received audio in a timeline range: what the
buffer holds, output still in the decoder, and, when the range has an `untilUs`, frames that arrive
later inside it, until a `restart`. The
first audio from the cut's start on is joined on without silence for the range cut out. Audio from
before the cut's start that was still decoding can land first and plays as usual, and a frame lost
outside the range is still filled with silence. With no range it drops
everything held. A talker's interrupt, read from the [interrupt track](#interrupt-track), is a cut
range as it is. The worklet reports at once on the quantum after it applies a cut, and
`input.stats.cutHeardAtUs` then says when that quantum reaches the speaker (its render time plus the
output delay, on the clock's time source), so the cut audio has stopped there; `onCutHeard(atUs)`
says so as it happens. It is `null` from each `cut()` until the buffer has applied it. [Track
replacement](#track-replacement) times a barge-in with it.

**Echo cancellation.** Chromium's echo canceller takes only audio that WebRTC plays as its
reference. `createEchoCancellationLoopback(context, player.output)` sends the output through two
local `RTCPeerConnection`s into a media element. Firefox and Safari cancel echo from all page output
and need none. The loopback adds its receiver's buffering, which no API reports: set
`player.outputDelayUs` if video must stay in sync with it.

Measured live on 2026-10-16 with `mise run ts:test:audio-player`: headless Chromium plays the
WebCodecs example's synthetic microphone (a steady tone) through the example's audio-only listener,
8 s steady, then a cut of everything held and the next 300 ms of the timeline. "Delay" is the
broadcast clock's now less the playout clock's position: capture to audible, with no microphone
latency. Medians [p95]:

| Path | Frames | Underruns | Buffer, ms | Delay, ms | Output latency, ms |
| --- | --- | --- | --- | --- | --- |
| In-memory hub | 399 | 0 | 55 [70] | 124 [132] | 59.6 |
| Relay (`sjc`) | 401 | 0 | 64 [84] | 183 [191] | 51.6 |

In both runs the target shrank from 60 to 50 ms during the steady phase, playback resumed after the
cut with no underrun, and the frame sequencer resynced nothing.

Rerun on 2026-10-19 with two phases between the steady phase and the cut: playback rate 0.95 for a
second, then 1.05 for a second.
"Delay moved" is the playout delay at the end of the phase less at its start. A second at ±5 %
should move it 50 ms. "Largest step" is the largest difference between two consecutive output
samples, read through an `AnalyserNode` every 20 ms (a rerun after the fix for running dry at a
fractional rate, which none of these phases did, moved the delay by +49.2 / −49.1 ms on the hub and
+49.0 / −49.2 ms on the Relay): the 0.3 tone's own steepest is 0.0174 at rate
1 and 0.0181 at 1.05, and a click would be far larger. Neither phase trimmed or concealed audio,
and the clock's position never stepped back between 20 ms ticks:

| Path | Phase | Underruns | Delay moved, ms | Buffer p50 [p95], ms | Largest step |
| --- | --- | --- | --- | --- | --- |
| In-memory hub | 0.95 | 0 | +49.1 | 76 [111] | 0.0174 |
| In-memory hub | 1.05 | 0 | −49.0 | 80 [105] | 0.0183 |
| Relay (`sjc`) | 0.95 | 0 | +49.1 | 74 [92] | 0.0174 |
| Relay (`sjc`) | 1.05 | 0 | −49.4 | 68 [96] | 0.0183 |

The steady phases in the same runs: hub 399 frames, buffer 46 [56] ms, delay 101 ms, output
latency 42 ms; Relay 400 frames, buffer 43 [53] ms, delay 142 ms. The hub's steady phase concealed
25 ms of frames that came late, which no rate phase did.

### Video player

TypeScript only, in
`@caprid/moq-media`. `createVideoPlayer({ clock, decoderConfig, render })` decodes one video track
with WebCodecs and hands each decoded frame to `render` when the broadcast's playout clock says it
is due. It takes frames in decode order from a frame reader (`onFrame: player.push`). It has no UI
and no transport. The motivating consumer is a Video.js playback adapter. The application opens the
connection with the SDK and hands it to Video.js, which keeps the media element API, the UI and the
choice of rendition. The SDK keeps the protocol, the timing and the decode.

```ts
const clock = createPlayoutClock();
const player = createVideoPlayer({
  clock,
  decoderConfig: videoDecoderConfigFromTrack(videoTrack),
  render: canvasRenderer(canvas),
});
const reader = createFrameReader(createFrameSequencer({ clock }), { onFrame: player.push });
subscriber.subscribe({ namespace, track: 'video', parameters: mediaSubscribeParameters('video') }, { ...reader, onError });
```

Share the clock with the broadcast's audio input and with every frame reader's sequencer. Audio
then drives the video. Without audio, the clock paces it by the wall clock.

`watchBroadcast` in `@caprid/relay-browser` is built on the player. The WebCodecs example's
`watchVideo`, which `watchBroadcast` replaced, was its first user. Before the player existed it kept its own
decoder, keyframe wait and paced queue.

**Presenting.** Decoded frames wait in a queue in the order the decoder outputs them, which is
presentation order. The player asks the clock about the earliest, `clock.due(frame.timestamp)`. A
decoded frame's timestamp is its chunk's, the LOC timestamp on the broadcast timeline. On `show` the
player hands the frame to `render`. On `drop` it closes the frame. On `wait` it sets one timer and
asks again when it fires. The timer is at most 50 ms, because the audio input or another track's
sequencer can move or reset the shared clock meanwhile. The frame reader polls at the same bound
for the same reason. The player rounds waits up to whole milliseconds. Browsers truncate a timeout to
whole milliseconds, so a frame due in 33.3 ms woke the player after 33 ms. The browser then clamped
the remaining 0.3 ms wait to 4 ms as a nested timer, and frames showed about 4 ms late. Rounding up
took the wall-paced p95 sync error from 3.8 to 4.0 ms down to 1.0 ms on a hub run.

The player also asks the clock each time the decoder outputs a frame, not only when its timer
fires. A frame that is due or late then leaves the queue as soon as the next frame is decoded, and
only frames ahead of the clock wait. That matters in a hidden tab. Chromium runs a hidden page's
timers at most once a second, and once a minute after five minutes without sound (its throttling
policy, not measured here). A player paced by its timer alone would hold every frame decoded
meanwhile.

The queue has no bound in frames. The clock bounds it in time. It shows the head within
`maxVideoDelayUs` (1 s by default), or at once as a re-sync. A hardware decoder whose pool of frames
is full therefore outputs again as frames are shown. That first `watchVideo` kept at
most 16 decoded frames and drew the oldest early past that, for three reasons. The player covers
each without a frame count:

- Throttled timers let decoded frames pile up. Asking the clock at each decoded frame keeps only
  the frames ahead of it.
- A hardware decoder stops outputting while its pool of frames is held. The head is due within
  `maxVideoDelayUs`, so the decoder resumes. A bound larger than the pool never trips, because the
  check runs on output and no output comes.
- Audio may lag video by more than the bound. The bound counts frames, but the wait is time. The
  audio player's 400 ms jitter ceiling plus its output delay, about 450 ms, is 14 frames at 30 fps
  and 27 at 60 fps. A bound of 16 would draw 60 fps video about 180 ms early in normal playback. The
  clock's limit holds at any frame rate.

Before `watchVideo` moved onto the player, its live test drew no frame early past the bound in any
phase (`overflowed` 0 through the in-memory hub, 2026-11-06). The move changed one number. Over
four runs of each through the hub (`ts:test:watch-video` as it was then), the
old `watchVideo` drew frames 3.2 to 4.1 ms after the clock said they were due in 10 of 12 samples
taken at the phase boundaries. Its timers took fractional milliseconds, so the truncation and 4 ms
clamp above applied. The player drew them 0.1 to 1.0 ms after in all 12. The resumed phase's mean
A/V offset moved by about the same amount, from a range of 0 to 3.7 ms to a range of 5.5 to 7.1 ms
(positive is audio late), inside the test's ±45 ms. The player's frames are within 1 ms of the clock, so the rest of that offset lies between
the clock and the audible audio.

**Borrowed frames.** `render(frame)` borrows the frame. The player closes it when `render` returns,
and a sink that keeps a frame keeps `frame.clone()`. A hardware decoder has a fixed pool of output
frames and stops outputting while all of them are held. Headless Chromium 153 has no GPU and decodes
in software, so a prototype that held 120 output frames unclosed did not stall. All 120 came out in
66 ms. That run says nothing about a hardware decoder's pool. Because the player closes every frame
in one place, a sink cannot stall the decoder by forgetting to close one. An exception from `render` goes to `onError`, or to
`console.error` without one. The player still closes the frame and plays on.

The issue asked whether the output should be a callback that closes the frame or a canvas. It is
a callback that borrows the frame, so the player stays headless and a Video.js adapter or a WebGL
renderer passes its own. `canvasRenderer(canvas)` is the quick start. It draws each frame onto an
`HTMLCanvasElement` or an `OffscreenCanvas` and sizes the canvas to the frame's display size when
that changes. `videoDecoderConfigFromTrack(track)` reads the decoder config from the catalog: the
codec, the init data as the description, the width and height as the coded size when both are
present, and `optimizeForLatency`.

**Decoding.** The decoder needs a keyframe to start from. At each discontinuity the player decides
what to do with the frames before it:

| When | The player |
| --- | --- |
| It starts | Skips frames until a keyframe, which configures a new decoder |
| `gap` | Flushes the decoder and keeps the frames waiting, which are still on the timeline. The flush outputs what the decoder holds, including frames held for reordering, and the decoder then takes only a keyframe. The sequencer delivers a keyframe after a gap. A frame after a gap that is not a keyframe is skipped, as is every frame until one |
| `resync` or `restart` | Resets the decoder, which drops the output it still holds, closes every frame waiting, and skips frames until a keyframe. All of it belongs to the replaced timeline, and the sequencer has already reset the clock |
| The decoder fails | Opens a new decoder at the next keyframe and skips frames until it. A decoder that fails before it output any frame, or with a `NotSupportedError`, fails for good. A new decoder with the same config would fail the same way at every keyframe, so the player skips every frame until `configure(config)` |
| `reset()` | Does now what a `resync` or `restart` does. Call it when the app learns of a restart before the next frame arrives, such as from a supervised want's `onRestarted`. The restart has already moved the clock, so the frames waiting would look due and fill the gap with the old picture. A `restart` frame right after it finds nothing left to reset |
| A frame marked `key` is not a keyframe | WebCodecs inspects a chunk marked `key` and throws a `DataError` when it is not one, leaving the decoder configured. The player reports it, keeps the decoder, and skips frames until the next keyframe. It does not count as the decoder failing for good |
| `configure(config)` | Applies the config at the next keyframe pushed. Frames pushed before that keyframe still decode with the config they belong to, as at a rendition switch made before the new track's first keyframe arrives |

The issue's sketch reset the decoder at every discontinuity. A gap flushes it instead, because the
frames decoded before the gap are still due on the same timeline. A reset would drop the ones the
decoder still holds. Keeping the decoder as it is would leave it holding references from before the
gap. After an open-GOP keyframe, such as an HEVC CRA, the leading pictures would decode against
them. In headless Chromium 153, `flush()` followed at once by the next keyframe's `decode()` output
every frame in order with no error (2026-11-09). That the flush also drops the references comes
from how Chromium's decoders flush, not from a measurement. Headless Chromium has no HEVC decoder.

The player relies on these stream conventions. The drafts leave each one open, and the SDK's
publishers follow them all:

- **A keyframe opens each group.** The frame sequencer marks object 0 of a group as `key`. MOQT-22
  lets a subgroup start at any Object ID, and MSF-01 §4.1 keeps a GOP within one group without
  saying the group starts at a keyframe. LOC-04's "Object 0 is the IDR frame" is in an example. A
  frame marked `key` that is not one is skipped, as above. Reading LOC Video Frame Marking (0x09)
  where present would let the sequencer mark keyframes from the stream itself.
- **The LOC timestamp is the presentation time.** LOC-04 §2.3.1.1 says only "the timestamp of the
  encoded media frame", and there is no decode-time property. The player paces each decoded frame
  by its timestamp, which is right for B-frames only when publishers stamp presentation time.
- **The decoder config is the catalog's or `configure()`'s.** The player ignores Video Config
  (0x0D). It is odd-typed, and relay.mux.global still drops it. In the video player's live test on
  2026-11-09, none of 10 keyframes arrived with it, against 10 of 10 through the in-memory hub. Neither
  draft says whether 0x0D or the catalog's init data wins. An adapter that sees a new config calls
  `configure()`.
- **Catalog `width` and `height` are a hint.** MSF-01 §5.2.26 makes them the maximum encoded size.
  `videoDecoderConfigFromTrack` passes them as `codedWidth` and `codedHeight`, which WebCodecs also
  treats as a hint.
- **The payload format follows the codec string.** An `avc1` track with init data decodes as
  length-prefixed NAL units with the avcC as `description`. A track with no init data decodes as
  Annex B.
- **Alternates share a timeline.** MSF-01 §4.2 requires altGroup tracks to be time-aligned, but not
  to share an origin or a timescale. Switching renditions on one player by comparing timestamps
  relies on the SDK's publishers stamping every rendition on one broadcast clock.

`player.stats` (`VideoPlayerStats`) counts frames `decoded`, `shown` (handed to `render`),
`dropped` (by the clock), `skipped` (while waiting for a keyframe, or after the decoder failed for
good), `decoderResets` and `errors`,
and holds the frames `queued` now and `lastOffsetUs`, the clock's offset for the last frame shown.
`dropped` and `skipped` call for different fixes. Frames dropped mean video arrives too late for
the clock. Frames skipped mean frames came before a keyframe, or the decoder cannot decode the track. `player.joinPhases`
(`VideoPlayerJoinPhases`) holds `createdUs`, `firstPushUs`, `firstDecodedUs` and `firstShownUs`, on
the clock's local time source.

**Workers.** The player uses only `VideoDecoder`, `EncodedVideoChunk` and timers, so it runs in a
dedicated worker as it is. A prototype in headless Chromium 153 found `VideoDecoder`,
`EncodedVideoChunk`, `requestAnimationFrame` and `WebTransport` in a dedicated worker, and drew
decoded frames onto an `OffscreenCanvas` transferred to it. For video alone, a worker can run the
connection, the frame reader and the player on a wall-paced clock of its own. `AudioContext` does
not exist in workers, so the audio-driven playout clock lives on the main thread. A/V sync with the
player in a worker would need the main thread's audio reports posted across, their times converted
between the two realms' `performance.now()` through `performance.timeOrigin`. That is not built.

Measured on 2026-11-06 with `mise run ts:test:video-player`. Headless Chromium 153.0.8010.12 publishes
the WebCodecs example's canvas (320×180 AVC at 30 fps, a keyframe every second) and a synthetic
microphone through the in-memory hub. Three players play the video back. `wall` has a clock of its
own and draws onto a canvas element. `audio` shares the audio-only listener's clock. `worker` plays
the `wall` player's frames in a dedicated module worker onto a transferred `OffscreenCanvas`. The
window starts once all three show video and audio drives the `audio` player's clock, which in
headless Chromium was about 2 s after the first video frame. Over 8 s of the broadcast timeline the
publisher encoded 241 frames:

| Player | Shown | Dropped | Errors | Sync error p50 / p95 / max, ms | First frame shown, ms after creation |
| --- | --- | --- | --- | --- | --- |
| `wall` | 241 | 0 | 0 | 0.2 / 0.5 / 0.8 | 26 |
| `audio` | 241 | 0 | 0 | 0.62 / 8.6 / 10.3 | 27 |
| `worker` | 241 | 0 | 0 | 0.9 / 1.0 / 1.0 | 11 |

The sync error is the clock's `|offsetUs|` for each frame shown. The `audio` player's is larger
because each audio report moves the clock a little between the player's timers. Its clock ran on
audio for every 20 ms sample in the window. Every canvas showed the publisher's two colors within
one level per channel. The page's decoders output 724 frames and the worker's 362. The players
closed every one exactly once. The run used the player after it began asking the clock at each
decoded frame.

## Interrupt track

A talker that stops mid-utterance, a
voice bot the user talks over, has already sent audio its listeners hold in their jitter buffers and
have in flight. Stopping its writes does not stop that audio. The interrupt track tells listeners to
drop it.

**The track.** A data track in the broadcast's namespace, named `interrupt` by default
(`INTERRUPT_TRACK`), listed in the catalog by name with no role, so a listener subscribes only to a
talker that can interrupt. Each interrupt is one object in a group of its own, its payload compact
UTF-8 JSON (`buildInterrupt` / `build_interrupt`):

```json
{"track":"audio","fromUs":1760000000000000,"untilUs":1760000000300000}
```

| Field | Meaning |
| --- | --- |
| `track` | The audio track in the same namespace whose audio to drop. Required, a non-empty string. |
| `fromUs` | Optional. Drop from this timestamp on, on the broadcast timeline. Absent: from the oldest audio the listener holds. |
| `untilUs` | Required. Drop before this timestamp: the end of the last audio the talker sent. |

Timestamps are non-negative safe integers in microseconds on the broadcast timeline the audio is
stamped on, and `fromUs`, when present, is before `untilUs`. A reader (`parseInterrupt` /
`parse_interrupt`) refuses a payload that breaks those rules and ignores fields it does not know, so
later versions can add some.

**The talker** sends an interrupt when it stops before the end of what it has sent, with `untilUs`
the end of the last audio frame it wrote: for a Python talker on `OpusEncoder`, the last packet's
`timestamp_us` plus its `duration_us`. It drops any audio it has encoded and not sent, and starts
its next audio at or after `untilUs`. On a live clock that comes on its own. It leaves `fromUs` out
to drop everything the listener has not played yet, which is what barge-in wants: the talker cannot
know how far behind each listener plays. With `fromUs` set, a talker can let a listener finish
audio up to a point, such as the end of a word.

**The listener** applies an interrupt for an audio track it plays as a cut,
`input.cut(interrupt)`: it drops what the buffer holds and what is still decoding in the range,
and frames that arrive later inside the range, which covers audio still in flight on the audio
track when the interrupt overtakes it. Audio from before a `fromUs` still plays, wherever it is. The listener ignores an interrupt for a track it does
not play and reports one that does not parse.

**No sequence number.** A cut can only drop audio before its `untilUs`, and the talker's next audio
starts at or after it, so an interrupt that arrives late, twice, or out of order with a newer one
drops nothing it should not. Group IDs give the order anyway. For the same reason a listener that
joins and is handed the track's latest object (a relay cache) drops only audio older than what it
will play. Nothing about an interrupt needs the relay to deliver it before the audio it cuts.

**What it does not do.** Detecting that the user is talking (VAD, turn detection) is the talker's
business, as is cancelling whatever produced the audio. The convention cuts audio only. A listener
applies the same interrupt to the [transcript](#transcript-track) of the audio it cuts.

Measured live on 2026-10-19 with `mise run ts:test:audio-player`, which now sends its cut as an
interrupt (everything held and the next 300 ms of the timeline) from the publisher page to the
listener: the listener applied it 0.4 ms after the write through the in-memory hub, and 50.7 ms after
it through the Relay (`sjc`). It cut 60 ms and 39 ms of held audio, and playback resumed with no underrun.

The [voice bot example](../python/examples/voice_bot/README.md) is a talker built this way: a
Python bot answers a browser page and interrupts itself when talked over, leaving `fromUs` out. Its
test runs it over the in-memory hub. Against `sjc` on 2026-10-19, with the page in headless Chromium
on a scripted microphone, over four runs of three turns each, every interrupt reached the page's
player 32 to 50 ms after the bot's last audio, and each run cut 117 to 140 ms of held reply audio, with
no underrun.

## Track replacement

The moq.dev post 'OpenAI still has a WebRTC Problem' (2026-10-27) proposes interruptions by
replacing the audio track: the agent starts a new track for its new reply and drops the old one, and
the player discards the old track's buffer and switches to the new one by timestamp. A text-to-speech
reply is generated faster than real time, so a player can hold seconds of it, more than an
[interrupt](#interrupt-track) has to cut. TypeScript and Python publish it; the TypeScript example
listener follows it.

**The publisher.** `createReplaceableTrack(publisher, { track, catalog, ... })` in
`@caprid/relay/media`, `ReplaceableTrack(publisher, track=..., catalog_service=..., build_catalog=...)`
in `caprid_relay.media`, wraps a frame writer (duration grouping by default) over the current track.
`replace()` registers the next track, `audio-2`, `audio-3` and so on (or the application's `name(n)`),
lists it in the catalog in the old one's place, drops what the old track has not sent and closes it. The
drop happens synchronously in the call, before anything else runs, so no frame of the old track goes out after the switch.
msf-01 §5.3 makes a changed track a new name, and a name is not reused on a connection, so a new
track is the conforming way. A supervised publisher's new generation would replace the whole
connection, so the track name it is. The listener subscribes to the new track once the new catalog
reaches it, about a round trip, and a frame writer skips frames the relay has no subscription for,
so frames written to a replacement wait, in order, for its first relay subscription (`demandWaitMs` /
`demand_wait`, default 2 s), then go out. The wait is a number from 0 up to the deadline bound,
2147483647 ms or 2147483.647 s. A value that is not a number is a `TypeError`, and one that is
negative, NaN, infinite or above the bound is a `RangeError` / `ValueError`
([behavior.md, Arguments](behavior.md#arguments)).

**The listener** keeps the catalog subscription open. When a catalog no longer lists the track it
plays and lists its replacement (`findReplacementTrack` / `find_replacement_track`: a higher
revision of its name, such as `audio` to `audio-2`, or another track of the same role, render group and
namespace; see [following a revision](#track-names)), it closes the old track's frame reader and subscription, restarts the
frame sequencer (dropping every frame it holds; the clock resets), cuts everything the player
holds (`input.cut()`), starts a new transcript (sequence numbers belong to one track), and subscribes
to the new track, whose first frame then anchors the clock: the switch is by timestamp. A replacement
that comes while the listener is still setting up is followed once it has started. The listener depends on
the catalog subscription for this, so an error of it after the first catalog is reported (`onError`). A
replacement whose subscription the relay rejects, which arrives asynchronously after the old track was
closed, leaves the new track current and silent: the next catalog that still lists it subscribes to it
again, the same steps without a replacement event. A listener that joins later takes the catalog's audio track whatever its
name: it drops the subscription the quick join made by the conventional name `audio`, whose failure (a
retired track) then fails nothing. The new track must have the old one's codec, since the input keeps its decoder. The example's
`onTrackReplaced` reports three steps on the clock's time source: `seen` (the catalog arrived and the
old audio was cut), `stopped` (`onCutHeard`: the old audio has stopped at the speaker) and `started`
(the first clock report of the new track's audio, after the cut is heard). Until the cut is heard, after a
replacement or a retried subscription alike, the listener passes no report to the clock: one the worklet posted before it applied the cut describes the
old track's audio and would re-anchor the clock the restart reset.

**Against the interrupt track.** An interrupt cuts a range of one track and leaves it open, so
audio still in flight inside the range is dropped on arrival; a replacement stops reading the old
track altogether, so nothing of it can arrive late, and its new reply needs no timestamp past the
old one's end. Either stops the old audio once its message, the interrupt object or the catalog, has
reached the listener.

Measured locally on 2026-10-29 (relay-3cnp.399): moq-relay 0.17.9 (`30fd9d450`) built from source
and the talker in one network namespace of relay-dev's moq-netbench rig (`rig local`), the listener
in the other behind the rig's profile (`rig apply`, the downlink shaped on the peer), both on this
SDK over native QUIC. The talker is a TTS agent: 20 ms Opus frames handed over at four
times real time, each stamped with its slot. The listener is relay-sdks' own receive chain composed
as the example listener (frame reader, frame sequencer, audio input, its worklet and the WASM Opus
decoder), plus timestamp playout in the sequencer (the frame sequencer's `timestampPlayout`, an opt-in;
it holds a reply that arrives faster than real time), with Web Audio stood in for in real time (558-frame render
callbacks, a 20 ms output delay); a frame counts as played when its decoded audio reaches the output, read from markers the
harness puts in place of the PCM. The harness is not in this repository (relay-3cnp.399's task
directory).

Each run replaces the reply eight times, each 1.7 s into a 20 s turn, when the listener holds about
5.2 s of the old reply ahead of what it plays (6 s behind the full FIFO), nearly all of it in the
sequencer (the jitter buffer held 23 to 80 ms). The new reply starts at the replace's own time, on
`audio-2`, `audio-3` and so on, at the same speed. Times are from the talker's `replace()` call, median
and greatest of the eight, on one host's clock; "stopped" and "first heard" are read from the
output, the signals beside them from `onTrackReplaced`:

| Link (rig profile) | Catalog seen | Old audio stopped | New audio first heard | `stopped` / `started` signals |
| --- | --- | --- | --- | --- |
| Clean | 2 ms (4 ms) | 31 ms (37 ms) | 43 ms (51 ms) | 26 / 30 ms |
| `loss-random-2` (50 ms RTT, 2% loss) | 27 ms (28 ms) | 48 ms (56 ms) | 118 ms (124 ms) | 50 / 116 ms |
| `narrow` (30 ms RTT, 2/1 Mbit/s, 500 ms FIFO) | 17 ms (19 ms) | 41 ms (47 ms) | 87 ms (92 ms) | 41 / 84 ms |
| `narrow`, a bulk CUBIC download filling the FIFO | 447 ms (587 ms) | 478 ms (617 ms) | 919 ms (1,091 ms) | 474 / 911 ms |

The old audio stops one way after the replace, the catalog's trip to the listener, plus at most a
render callback and the output delay (31.6 ms here). The new audio starts about a round trip later:
the subscription to the new track reaches the relay and the talker, whose waiting frames then travel
the same way, and the jitter buffer fills to its target. In all 32 replacements the old track played
only until the catalog arrived (1 to 3 frames after the call, 17 to 31 behind the full FIFO) and none
of its remaining 5 s of held audio played later. A queue in front of the listener delays both by its
depth, as it delays everything on that link. After the listener stopped passing reports from before the cut to the clock,
a rerun gave the same numbers within a few milliseconds (clean: stopped 27 ms, first heard 43 ms;
`loss-random-2`: 51 and 119 ms).

Measured on the bench: relay-dev's voice benchmark, scenario 4ai-tts, on the build tagged
`netbench/stage4-ai` (relay-sdks 5a4bd33; runs `run-20261029-054413-95db41`,
`run-20261029-102627-5276c7`, `run-20261029-105904-7de8ee` and `run-20261029-112630-e14a13`), finding
C-4. Its interrupt comes when the listener already has 5 s of the old reply. The listener following
the replacement stopped the old audio a median 107 ms after the interrupt on the clean link (380 ms
on LTE with a download), played at most 60 ms of stale audio, and started the new reply at 107 ms. A
paced WebRTC agent did the same (96 ms, no stale audio; 560 ms on LTE against MoQ's 329), while WebRTC
fed bursts through a 2 s jitter buffer played up to 540 ms of stale audio. The benchmark's listener
also ran timestamp playout, which track replacement does not need.

## Transcript track

The text of what a talker says, such
as a voice bot's reply from its TTS, for a listener to show as the audio plays. A data track written
one group per write has no order across groups and no tie to the audio, and a transcript of audio
an interrupt cut would still claim the cut words were said. The transcript track places each piece
of text on the audio's timeline and lets an interrupt retract it.

**The track.** A data track in the broadcast's namespace, named `transcript` by default
(`TRANSCRIPT_TRACK`), listed in the catalog by name with no role. Each object is one version of one
segment, in a group of its own, its payload compact UTF-8 JSON (`buildTranscriptSegment` /
`build_transcript_segment`):

```json
{"seq":12,"track":"audio","fromUs":1760000000000000,"untilUs":1760000000480000,"text":"Hello there.","final":true}
```

| Field | Meaning |
| --- | --- |
| `seq` | Required. The segment's number. A later version of the same segment repeats it; a talker numbers its segments in timeline order. |
| `track` | Required. The audio track in the same namespace whose audio this is the text of. |
| `fromUs` | Required. Where the segment's audio starts, on the broadcast timeline. |
| `untilUs` | Optional. Where it ends, after `fromUs`. Absent while the talker does not know yet. |
| `text` | Required, possibly empty. A later version replaces it whole. |
| `final` | Required. `true`: no later version follows. A final segment has `untilUs`. |

Numbers are non-negative safe integers, timestamps in microseconds on the timeline the audio is
stamped on. A reader (`parseTranscriptSegment` / `parse_transcript_segment`) refuses a payload
that breaks those rules and ignores fields it does not know.

**Versions.** A segment can be sent more than once: interim versions while its text or its end is
not known, then a final one. An STT talker sends its partial hypotheses this way. A TTS talker sends
an interim version just before the segment's first audio, so that a listener has it when the audio
plays, and the final one when its last audio is sent. A listener keeps a segment's final version
against any later one, and otherwise the last version it read. Groups can arrive out of order, so an
interim version read after a newer interim one shows until the final one replaces it.

**Interrupts retract.** A talker that interrupts its audio sends no final version for the segment
it cut. The interrupt ends it. A listener applies the interrupt to its transcript at its playout
position: audio before the position was heard, so the cut starts at the later of the interrupt's
`fromUs` and the position. It drops the segments that start inside the cut, and ends the one playing
at the cut's start there and marks it cut. It remembers the cut, so a version that arrives later is
treated as if it had arrived first, as the audio player treats audio that arrives late: a segment
that starts inside the cut is dropped, one that runs into it is ended at its start, and an interim
version of a cut segment changes nothing. The talker's final version of a cut segment, delayed past
the interrupt, is clipped the same way, so a segment whose audio ended before the cut is no longer
marked cut.

**Showing it.** A listener shows a segment once its playout clock reaches `fromUs`: the text
appears as the audio it belongs to plays, not when it arrives, and a segment the interrupt dropped
is never shown.

`Transcript` (`createTranscript()` / `Transcript()`) is that listener's state for one audio track:
`apply(segment)` keeps a version and says whether it changed anything, `cut(range, positionUs)`
applies an interrupt (a parsed `Interrupt` is the range), and `linesAt(positionUs)` /
`lines_at(position_us)` gives the segments whose audio has started, in timeline order, each a
`TranscriptLine` with a `cut` flag. It is pure, so both SDKs hold it to the same vectors. A segment
is known by its `seq` within one run of the talker's track, so a listener uses a new `Transcript`
when the talker starts over, and a talker that starts over should not reuse its last run's numbers
(the example bot starts at the clock's millisecond). The transcript keeps every segment it is given.
A long-lived listener that wants a bound starts a new one.

**No ordering track or sequence across segments.** The timeline gives the order (`fromUs`), and
`seq` only names a segment so that its versions find each other. A relay that hands a late joiner
the track's latest object hands it the latest version of one segment, which is all the transcript
it can have: earlier segments are history the talker would publish another way.

The [voice bot example](../python/examples/voice_bot/README.md) publishes the text of each part of
its replies, and its page shows each line as the audio reaches it, marked where it was talked over.
Measured against `sjc` on 2026-10-19, with the page in headless Chromium on a scripted microphone,
over four runs of three turns each: each interim segment reached the page 65 to 72 ms before its
audio played (14 segments; the first of a run is not measured, while the clock is idle), every line
appeared with its audio, and every reply the user talked over was shown marked cut, with no
underrun. The margin is about the jitter buffer's depth, since the bot sends the text just before
the audio: a talker that knows its text earlier, as a TTS does, can send it sooner.

## Presence track

[Issue #422](https://github.com/muxinc/relay-sdks/issues/422). Who is in a room and what each member
says about itself, such as a display name, a join time or a host flag, with no roster server. A
[publishing-roots view](behavior.md#publishing-roots) says which roots are announced under a prefix,
but not who is behind them. A
frozen or crashed publisher also stays announced until the relay's idle timeout, about 10 s on
`ord`. The presence track gives each member a document that names it and keeps proving that the
member is alive. TypeScript ships its helpers in `@caprid/relay/media`. Python has none yet.

**The track.** A data track in each member's generation namespace (`<prefix>/<member>/<generation>`),
named `presence` by default (`PRESENCE_TRACK`), with Default Publisher Priority 32 (`0x0E`), between
audio (16) and video (96). Each object is the member's whole document, compact UTF-8 JSON, in a group
of its own. The payload is the application's JSON and nothing else. The helpers add no fields, so
any MoQ client can read the track:

```json
{"name":"Ada","joinedAt":1762160400000}
```

**The publisher** (`publishPresence`) serves the document with a document service. The document goes
out on every relay subscription, including each new generation's, and on every change whose bytes
differ. The publisher sends the unchanged document again `PRESENCE_HEARTBEAT_MS` (2000 ms) after its
last change or heartbeat. With no relay subscription, a heartbeat sends nothing. A member leaves by closing its
supervised publisher, and the withdrawal of its namespace is the goodbye.

**The listener** (`createPresenceView`) follows the publishing roots under its `prefix`, each one a
member, and wants each member's presence track with `generations: true` and subscriber priority 32.

- *Order.* A document counts when it comes from the generation the listener read last with a larger
  group ID, or from a newer generation. Group IDs start at 0 in each generation and grow by one per
  write, and generations sort by their start time. A relay's cached copy repeats a group the
  listener has read, and an out-of-order group carries a smaller one, so neither counts. A stale
  member also takes a document from an older generation, because its publisher came back, possibly
  on a clock that is behind its last run. A live listener ignores a publisher restarted on such a
  clock until the member goes stale, so it shows as stale and then resumed.
- *Roster.* A member is on the roster from its first document that counts and parses until the
  publishing-roots view reports it removed. A member that never sends one is never shown.
- *Stale.* A member is stale when no document counted for 3 × `heartbeatMs` (6 s), which is before
  the relay withdraws a frozen publisher. Its next document that counts clears it. The count pauses
  only for the listener's own connection: a want restart for `connection` pauses it, and the next
  subscription starts a full window. Any other restart leaves it running.
- *Load.* The roster loads once the publishing-roots view has loaded and every member present then
  has a document, or 1 s after the publishing-roots view loaded. A document that arrives later is a join.
  The load reports every member on the roster as joined, and a member that is stale at the load as
  stale too, so a member is always reported stale before it is reported resumed.
- *Changes.* One synchronous `onChanged` reports `joined`, `left`, `updated` (the document's bytes
  changed), `stale` and `resumed`, with `present` and `initial` as in `PublishingRootsChange`. Heartbeats,
  cached copies, publisher rotations, and the listener's own reconnects and rotations report nothing.
- *End.* The view ends when its subscriber closes, with nothing reported, as the publishing-roots view does.

**No timestamp or sequence number.** The transport orders one member's documents, and only that
member's documents are ever compared. A sender clock would have to be compared with the listener's
clock to tell the age of a document, which needs clocks that agree.

**What it does not do.** A document is its member's own claim. Authority, such as who hosts or who
was removed, comes from a namespace that only an authorized token can publish, as Huddle's `host`
control document does. The first document a listener reads for a member carries no age, so a frozen
publisher's cached copy shows the member live for one stale window, then stale. A listener whose
connection drops silently, before the transport declares it dead, can see members go stale and then
resume.

## Media Timeline track

The format helpers and the timeline accumulator are in both format packages, and
[behavior.md](behavior.md#media-helpers) holds the testable rules. A publisher serves the track with
the product packages' document service, as the WebCodecs and Python Video.js examples do.

msf-01's Media Timeline track (§7) is an optional track, announced in the catalog, whose records
map media time and an MOQT location to wall-clock time. It is MSF's counterpart of HLS
`PROGRAM-DATE-TIME`. Since 2026-10-14 the broadcast timeline is itself wall-clock time, so a player that
knows this convention does not need the track to learn when a frame was captured. One that does
not can still read it here. What the track also gives is the map from time to location:
seeking behind the live edge, and generating HLS or DASH playlists, need to know which group to
fetch for a given time, and a LOC timestamp is only visible once the object has arrived.

### Entries

A timeline object's payload is a JSON array of records, each `[mediaTimeMs, [group, object],
wallclockMs]` (msf-01 §7.1.1):

- `mediaTimeMs` is the media time of the first sample in the referenced object, floored to whole
  milliseconds: `floor(timestampUs / 1000)` of its LOC timestamp on the broadcast timeline.
- `[group, object]` is that object's location in the track the timeline indexes.
- `wallclockMs` is milliseconds since the Unix epoch when that media was captured, floored. On the
  epoch-anchored broadcast timeline that is the timestamp itself, so the two numbers are equal. An
  entry helper caller with another anchor passes the wall-clock time explicitly, or 0 for unknown,
  as §7.1.1 allows.

The wall-clock time is the capture time of the indexed frame on the publisher's system clock. It
is not when the encoder produced the frame, which §7.1.1 names, and the difference is the encoder's
latency. Capture time is what lines broadcasts up with each other and what a packager writes as
`PROGRAM-DATE-TIME`. This departs from §7.1.1's wording (see [Spec gaps](#spec-gaps)).

### Cadence

One entry per group of the indexed track, for the group's first object. Under keyframe grouping
that is one entry per video keyframe group, so there is an entry at every random-access point and
nowhere else. That is what a seek needs, at one record per GOP, typically every one or two seconds.

The entries' locations point into video, the first track in `depends`. Audio is one group per
100 ms, 10 a second, and an entry for each would multiply the document for no gain: every
track in the render group is stamped on the same broadcast timeline, so a player that has found the
video location for a media time finds the audio for it by timestamp. A location cannot address
audio anyway: it is a bare `[group, object]`, and audio's group numbers (one per 100 ms) do not line
up with video's (one per GOP). msf-01's example 5.6.10 gives each track its own timeline for that.
A player here seeks audio by timestamp instead. msf-01 §7.2 still requires
`depends` to list every track the timeline applies to, so audio is listed after video. An
audio-only broadcast indexes its audio track at most once a second.

The §7.4 template, which states the mapping as a start and a constant stride, is not used. A live
encoder's GOPs vary in length (scene cuts, keyframe requests), and §7.4 requires the explicit track
whenever durations vary.

### Catalog entry

`buildMsfCatalog` / `build_msf_catalog` takes an optional `mediaTimeline` / `media_timeline`
description and lists the track after video and audio, before data tracks:

```json
{"namespace":"room/live","packaging":"mediatimeline","isLive":true,"name":"timeline","role":"mediatimeline","mimetype":"application/json","depends":["video","audio"]}
```

- §7.2 requires a "type" of `mediatimeline`, but msf-01 has no field called `type`. Both the
  packaging table (Table 3) and the role table (Table 4) list `mediatimeline`, so the entry sets
  both. The MIME type is the `application/json` §7.2 requires.
- `depends` (§5.2.14, required by §7.2) lists every track the timeline applies to, as msf-01's
  example (§5.6.9) does. It defaults to the video and then the audio track, whichever the catalog
  has, and every name must be a media track in the same catalog. A location does not say which
  track it is in, so the entries' locations point into the first track listed.
- The default track name is `timeline` (`MEDIA_TIMELINE_TRACK`).

The Video.js MoQ player (`mmcc/moq`, checked 2026-10-07) does not subscribe to a media timeline
track. Its catalog parser keeps `depends` and treats any track not packaged as `loc` as
non-renderable, so announcing the track changes nothing for it. Its `timeline.ts` has helpers for
the §7.4 template that nothing calls. Reading the explicit track for seeking is player work.

### The origin's wall-clock time

The broadcast clock records its origin as Unix-epoch microseconds, `originEpochUs` /
`origin_epoch_us`, and every timestamp it hands out is counted from there. A caller may set it, for
example from a capture device's own wall-clock stamps. Otherwise the clock reads the system clock
once, at creation, and subtracts the time between the origin and that moment on its own source:

- TypeScript reads `Date.now()`. `performance.timeOrigin + performance.now()` is finer, but it
  can fall behind the system clock, by however long the page has slept, where `performance.now()`
  does not advance while the machine sleeps. `Date.now()` has millisecond resolution, well inside
  the error of a system clock synced over the network.
- Python reads `time.time_ns()`.

Since it is read once, timestamps advance at the monotonic clock's rate from then on, not the
system clock's. The two can drift apart by tens of parts per million, a fraction of a second in an
hour, and an NTP step during the broadcast does not move the timeline. A step mid-broadcast would
otherwise move every track at once and break the playout clock's pacing. A long broadcast that has
to follow the system clock can be re-anchored at a new generation.

### Publishing the track

The rules a publisher follows:

- An entry is added only when a group's first object was sent: under keyframe grouping, a keyframe
  that opened a group on the relay. A keyframe the relay had no subscription for, or that was stale
  or interrupted, adds nothing, since its location would point at a group that does not exist.
- msf-01 §7.3 requires the first object of every timeline group to be an independent document:
  every record accumulated and still accessible. Each new entry opens a new timeline group whose
  only object is the independent document of the retained entries. A viewer that joins at the
  relay's current group gets the whole history in one object. The incremental objects §7.3 allows
  after the first are not used.
- How many entries to retain is the publisher's choice: as far back as its viewers can still fetch,
  and well under the object size limit. One entry is about 35 bytes, so an hour of the examples'
  one-second GOPs is about 126 KB. The accumulator keeps 512 by default, about 18 KB or 8.5 minutes
  of one-second GOPs, and drops the oldest.
- The timeline is a state-shaped track whose document changes. The document service
  (`createDocumentService` / `DocumentService`) sends the latest document on every relay
  subscription, as the catalog service does, and on every new entry while the relay is subscribed.
  Entries made without demand accumulate and go out with the next subscription.
- A supervised publisher's next generation is a new broadcast with a new namespace, catalog,
  broadcast clock and origin. It creates a new timeline and service, which start empty. The old
  entries point at locations in a namespace the new catalog does not list, so they are not carried
  over. Wall-clock time is what joins two generations, and both stamp their media with it directly.

The Python [Video.js streaming example](../python/examples/videojs_stream/README.md) publishes the track. The
Mediabunny example does not: a file's media has no capture time to report. Against
`sjc.relay.mux.global` (2026-10-14), every record the Python example's `--verify` viewer received
named a received keyframe's group and timestamp, and a subscriber that joined 12 s in got all seven
records so far in its first object.

### Reading

`parseMediaTimeline` / `parse_media_timeline` reads one timeline object's payload into entries, in
document order. It rejects a payload that is not a UTF-8 JSON array. Within the array it is
lenient, as msf-01 is for catalogs: a record is read when its first three items are a number, an
array whose first two items are numbers, and a number, all non-negative safe integers. Extra items are ignored, and
anything else, a §7.4 template array among them, is skipped. Whether the payload is independent or
incremental is the caller's to know from the object's position in its group. MSF_COMPRESSION
payloads are not decompressed.

## Video orientation

A phone records portrait video as landscape
frames plus a display matrix in the MP4 track header (`tkhd`) that says to turn them. A catalog without it
makes every consumer show or process the clip sideways, as the operator's renditions did. The
catalog carries it instead.

msf-01 has no field for it. Its `displayWidth` and `displayHeight` (§5.2.30, §5.2.31) give a display
size, not a turn, and a player that stretched a 1920×1080 frame into a 1080×1920 box would squash it.
msf-01 §5 lets a producer add fields whose names do not collide with the draft's, and a parser
ignores fields it does not understand. So a video entry carries two custom fields, named and defined
as WebCodecs' `VideoDecoderConfig.rotation` and `.flip`:

- **`rotation`**: clockwise degrees to turn the decoded frame by for display, 0, 90, 180 or 270.
- **`flip`**: `true` to mirror the frame horizontally (about its vertical axis) after the turn.
  WebCodecs: "Rotation applies before flip."

Both are left out when they say nothing (0, `false`), so an upright track's entry is byte for byte
what it was. `width` and `height` stay the coded size: a portrait clip from a phone is
`width: 1920, height: 1080, rotation: 90`, displayed 1080 wide and 1920 tall. These eight combinations
are every way to show a frame turned by quarter turns, mirrored or not: a vertical mirror is
`rotation: 180, flip: true`.

**What a consumer does.** A WebCodecs player passes both fields to `VideoDecoderConfig`, where the
browser supports them, and the decoded `VideoFrame`s carry them for drawing. Otherwise it draws each
frame turned clockwise by `rotation` about its centre, then mirrored if `flip`, in a box of
`height` × `width` at 90 and 270. An operator that makes renditions turns the pixels the same way (in
FFmpeg, `transpose=clock` for 90, `hflip,vflip` for 180, `transpose=cclock` for 270, then `hflip` if
`flip`) and lists its output upright, or keeps the frames as they are and copies both fields to its
own catalog. A consumer that ignores the fields shows the coded frame, which is what every consumer
did before.

**Rules.** `buildMsfCatalog` takes `rotation` and `flip` on `VideoTrackInfo` and refuses any other
rotation and a non-boolean flip. `parseMsfCatalog` returns them on `MsfVideoCatalogTrack` (and on `MsfOtherCatalogTrack`), reading
`rotation` only when it is one of the four values and `flip` only when it is a boolean, and ignoring
them otherwise as it ignores any field of the wrong type. `videoTrackFromDecoderConfig` keeps a
WebCodecs decoder config's `rotation` and `flip`, and `videoDecoderConfigFromTrack` puts a catalog
track's back on the decoder config it builds, so `createVideoPlayer` and `canvasRenderer` show the
clip upright where the browser supports the fields. A track's orientation does not change: msf-01 §5.3
fixes a track's attributes to its name, so a publisher whose source turns starts a new track.

The names are WebCodecs' own, not a reverse-domain name such as `com.example-billing-code` in msf-01's
example §5.6.6, because a WebCodecs player can then copy them into its decoder config unchanged. The
risk is a later MSF draft defining `rotation` or `flip` with another meaning. The catalog's `version`
(`draft-01`) pins the meaning used here, and moving to a newer draft means checking these two names.

**The folder mapper** reads the display matrix through Mediabunny's
`InputVideoTrack.getTransformationMatrix()`, the track header's matrix times the movie header's
(`mvhd`). It ignores the translation, which only places the frame. It accepts the eight quarter-turn
matrices, mirrored or not, and refuses any other matrix (a 45° turn, a scale, a shear, a perspective
term). A refused file fails to open, so its requests fail rather than being served in the wrong
orientation, and the mapper's `file evicted` event carries the reason. Through moq-relay 0.17.9 a
subscriber sees request error 0 without it. It does not use Mediabunny's `getRotation()`, which rounds any angle to the
nearest quarter turn and would serve a 45° file turned by 90°. `irot` and `imir` (HEIF, ISO/IEC
23008-12) are properties of image items, not of tracks. A file whose pictures are items has no video
track, and the mapper refuses it already. Mediabunny does not read them, and FFmpeg cannot write them
into an MP4 video track, so no test file has them. FFmpeg's own "rotation" (`ffprobe`'s side data,
`-display_rotation`) counts counterclockwise: an iPhone portrait clip that `ffprobe` shows as −90 is
`rotation: 90` here. The test files were checked pixel for pixel: each catalog's `rotation` and `flip`
applied to the coded frame give FFmpeg's auto-rotated frame.

**Python** does not have the fields yet. `parse_msf_catalog` ignores them (msf-01 §5), so a Python
reader sees a turned track's coded frames, and `build_msf_catalog` cannot write them. `vectors/media.json`
holds no vector with them until it can.

## VOD index track (folder mapper)

The `vod-folder` example's mapper serves
each recording with a track named `index`, listed in its MSF catalog with role `metadata`. It exists
because a fetched recording has no timestamps of its own: FETCH answers from moq-relay 0.17.9 carry no
object properties, so the LOC Timestamp a frame was stored with does not reach the viewer
([measured](relay-interop.md#stored-tracks-and-fetch-on-0179)). It also lets a player find the groups
for a time range without reading every frame's timing. Layout `caprid-vod-index/1`; every object is
UTF-8 JSON, and times are integer microseconds on the file's presentation timeline.

- **Group 0, object 0: the summary.** `{ format: 'caprid-vod-index/1', timescale: 1000000, offsetUs,
  groups, durationUs, tracks: { video: { starts, durations, frames, bytes }, audio?: {…} } }`. Entry
  `i` of each array describes media group `i` of that track: its earliest presentation time, its
  presentation span, its object count and its payload bytes. Video group `i` runs from the `i`th
  keyframe to the next, in decode order; audio group `i` holds the audio frames presented from video
  group `i`'s start to group `i + 1`'s, so the two tracks share group numbers. An audio group with no
  frames has its video group's start and a duration of 0, so every `starts` array is sorted.
  `offsetUs` is what was added to every file timestamp so none is negative (an Opus track's pre-skip
  or an AAC track's priming can start before zero; 21333 for the FFmpeg AAC fixtures), the same in
  the LOC Timestamps of the media objects.
- **Group 1 + i: the frames of media group i.** Object 0 is `{ track: 'video', group: i, pts: […] }`,
  the presentation timestamp of each object of video group `i` in Object ID (decode) order, so B-frame
  reordering shows; object 1, when the catalog lists audio, is the same for audio group `i`.
- **Largest Object** is `{groups, 1}` with audio and `{groups, 0}` without; the track ends with End of
  Track like every stored track.
- **Reading it.** Fetch group 0 once, find the media groups for `[from, to)` by binary search on
  `starts` (from the last group starting at or before `from` through the last starting before `to`;
  `groupsForRange` in the example), fetch those media groups, and fetch index group `1 + i` for the
  timestamps of each. One FETCH covers one group on 0.17.9, so this is one request per group either way.
- **Size.** The summary costs about 57 bytes per group: 104 kB for an hour at a 2 s GOP with audio.
  The per-frame timestamps, about 2.3 MB for that hour, are split by group and fetched only for the
  groups played.

Considered: the msf-01 Media Timeline track (§7), which maps media time to a group's first object but
carries no frame counts or per-frame times and costs a whole array of records per object; a binary
layout, smaller but opaque to a reader without a parser; one index object per frame, which would make
the index as many objects as the media.

## HEVC and AAC

TypeScript only, so far (job relay-zzdb.36). Most of the recordings the folder mapper is meant for
are phone videos: HEVC Main, or Main 10 with HLG, often with a Dolby Vision box, plus AAC. The
config mappers take them the way they take AVC and Opus: they copy the decoder configuration record
and the packets' bytes, transcode nothing, convert no Annex B, and the configuration goes on key
frames (for audio in the folder mapper, on each group's first frame). The fixtures in
`ts/tests/fixtures/hevc/` cover each case below, and a live serve through relay.mux.global matched
every group with the file.

- **Codec string.** Derived from the hvcC header in ISO/IEC 14496-15 Annex E form, the one RFC 6381
  and the WebCodecs registry use: sample entry, profile space letter and profile, compatibility flags
  bit-reversed in hex, tier letter and level, then the six constraint bytes in hex without trailing
  zero bytes. `hvc1.1.6.L93.B0` is Main at level 3.1; `hvc1.2.4.L153.B0` is Main 10 at level 5.1.
  `hevcCodecString` reads it; nothing parses the SPS.
- **`hvc1` and `hev1`.** The prefix is the file's sample entry. Mediabunny's decoder config calls
  every HEVC track `hev1`, so `@caprid/moq-mediabunny`'s `videoTrackFromInputTrack` passes the sample
  entry from `getInternalCodecId()`. An `hvc1` record must hold a VPS, an SPS and a PPS: `hvc1`
  promises every parameter set out of band. An `hev1` stream may carry them in band, in its
  keyframes; its initData is still the hvcC copied from the sample entry as it is, whatever arrays it
  holds (FFmpeg writes them with `array_completeness` 0). The keyframes keep their in-band parameter
  sets, since payloads are copied unchanged, and a decoder given the hvcC as its description takes
  the in-band ones as they come.
- **NAL length size.** `lengthSizeMinusOne` must be 3, four-byte lengths, as for AVC; 0 and 1 (one-
  and two-byte lengths) are refused rather than rewritten, and 2 is reserved by the standard.
- **Frame size, frame rate.** Width and height are the config's coded size. The frame rate is the
  hvcC's `avgFrameRate` when it is set, which FFmpeg leaves at 0; otherwise a caller that knows it
  spreads it in (the folder mapper divides the frame count by the presentation span).
- **Colour and bit depth.** msf-01 has no catalog field for colour, transfer, HDR or bit depth, so
  the mapper returns none of them and `buildMsfCatalog` emits none. A player learns them from the codec string's profile
  (`.2.` is Main 10) and from the SPS VUI in the initData, which every HEVC decoder reads. A custom
  catalog field (msf-01 §5 allows them) would let a player choose before it decodes; none is
  invented here.
- **Dolby Vision.** A file with an HEVC base layer and a Dolby Vision box (`dvvC`, profile 8.4 with
  HLG compatibility, as an iPhone writes) is served as plain HEVC under its `hvc1` codec string. The
  box is ignored, the Dolby Vision RPU NAL units (type 62) stay in the payloads, and an HEVC decoder
  skips them. A `dvh1` or `dvhe` sample entry (profile 5, no HLG-compatible base layer) is not HEVC
  to Mediabunny, so such a file is refused. The fixture has the box and no RPU NAL units, so RPU
  pass-through is untested beyond byte-identical payloads.
- **AAC.** The AudioSpecificConfig from the MP4's `esds` is the initData, the codec string is
  `mp4a.40.<audio object type>` from it (`mp4a.40.2` for AAC-LC, `mp4a.40.5` for HE-AAC signalled
  explicitly), and the sample rate and channel count come from the decoder config, else from the
  AudioSpecificConfig (the extension rate for explicit SBR). ADTS, which has no description, is
  refused. When the demuxer puts an AAC track's priming (encoder delay) before zero, the folder mapper
  shifts every track by the earliest timestamp it sees, as it does for Opus pre-skip; for the FFmpeg
  fixtures, 1024 samples at 48 kHz, that is 21333 µs. The delay depends on the encoder and the
  file's edit list, and a file may have no negative timestamp at all.

The Python format package has none of this yet: no hvcC or AudioSpecificConfig reader, no HEVC or
AAC codec strings, and no shared vectors for them. Its decoder-config path is `H264Config` from
Annex B, for the PyAV publisher, and there is no Python folder mapper.

## Spec gaps

Questions the drafts leave open, found while moving the broadcast timeline onto the Unix epoch. Each
is worth raising on the MSF or LOC draft. Until then, this repository's answer is its convention.

- **No anchor for a render group.** msf-01 §5.2.11 says tracks in a render group "SHOULD be
  rendered simultaneously", and §4.2 aligns alternates, but nothing says the tracks of a group
  share a timestamp anchor, and nothing signals which anchor a track with a declared Timescale
  uses (LOC §2.3.1.2: "application-defined"). This repository anchors every track at the Unix
  epoch. draft-frindell-moq-timestamp-00 proposes a clock identifier and an origin, which would
  let a publisher say so.
- **`targetLatency` needs wall-clock time per frame.** msf-01 §5.2.8 defines it from the time a
  frame was encoded, in UTC. With an application-defined anchor, the only route to that time is
  the Media Timeline, at millisecond resolution and only at the indexed locations.
- **Encoded or captured.** msf-01 §5.2.8 and §7.1.1 both define the wall-clock time as when the
  media was encoded. Stamping capture time departs from that definition by the encoder's latency.
  The sentence has no RFC 2119 keyword, but normative text needs none (RFC 8174 §2). Lip sync,
  syncing across participants and `PROGRAM-DATE-TIME` all need capture time, which is what this
  repository stamps and indexes. draft-nandakumar-moq-tempo-00 carries an
  explicit capture timestamp next to a playout delay.
- **Two timescales.** msf-01 §5.2.21's catalog `timescale` and LOC's Timescale property (`0x08`)
  have no rule for how they relate or which wins. The readers here take the object's property,
  then the track's, and never the catalog's. LOC has no rule for object versus track precedence
  either.
- **A missing Timescale reads two ways.** LOC draft-04 §2.3.1.1 reads a Timestamp without one as
  wall-clock microseconds since the epoch. draft-lcurley-moq-timestamp-01 §3 says such a track has
  no timeline and falls back to arrival time for age decisions, though a receiver that implements
  LOC may read it as LOC does. Neither tells a relay to overwrite the Timestamp. moq-relay's
  restamping (below) is its own.
- **The relay modifies properties.** MOQT-22 §8.4 says a relay must forward properties unmodified
  and cache them. moq-relay rescales `0x10`, writes its own `0x08`, restamps tracks without a
  Timescale, and drops properties it does not know, among them `0x0D` and the publisher's other
  track properties in `SUBSCRIBE_OK`. This was read in moq-dev/moq at `5152ec74` and
  observed on production 0.15.8 and 0.17.0; [Relay property
  handling](behavior.md#relay-property-handling) holds the measurements and the upstream fix that
  no release had yet. It is a relay bug rather than a draft gap, listed here because it is why the
  readers scale by whatever Timescale arrives.
- **Capture latency has no field.** No draft has a place to declare it, so it is folded into the
  Timestamp (see [Capture latency](#capture-latency)).

## Browser broadcasts

Built, except for renditions ([ADR 0010](../docs/adr/0010-browser-capture-and-playback-package.md);
issues [#656](https://github.com/muxinc/relay-sdks/issues/656) and
[#597](https://github.com/muxinc/relay-sdks/issues/597)). `publishBroadcast` and `watchBroadcast` ship with
any number of feeds. Publishing renditions is designed but not built yet. `@caprid/relay-browser` is the browser
tier. It captures `MediaStreamTrack`s, encodes them with WebCodecs, publishes a broadcast that
survives reconnects, and plays one back. It is TypeScript only. The wire conventions below are the
part another language must follow to interoperate. The names are fixed in
[vocabulary.md](vocabulary.md#browser-media-publishbroadcast-watchbroadcast-feed). Renditions on the
publish side are a sketch until their slice ships. The rules the shipped parts are tested against are in
[behavior.md](behavior.md#publishing-a-broadcast).

### Broadcasts and feeds

A broadcast is the set of media tracks one MSF catalog lists ([shared
timeline](#one-timeline-anchored-at-the-unix-epoch)). A **feed** is one render group of a broadcast
(msf-01 §5.2.11, "designed to be rendered together"). It holds at most one video and one audio
track, such as a camera and its microphone, or a screen share and its tab audio. A participant who
shares a screen during a call publishes one broadcast with two feeds, not two broadcasts. Two
broadcasts are for things with separate lifetimes or separate tokens.

```ts
const broadcast = publishBroadcast(publisher, {
  feeds: { main: { video: camera, audio: microphone } }, // or { video: camera, audio: microphone } for the main feed alone
  presence: { name: 'Ada' },                             // optional, see "Media state in presence"
});
broadcast.addFeed('screen', { video: screen, audio: tabAudio }); // a catalog update
broadcast.feed('main').replace('video', null);                   // mute: stop encoding, keep the catalog entry
broadcast.feed('main').replace('video', otherCamera);            // device switch, see below
broadcast.removeFeed('screen');                                  // ends its tracks, a catalog update
broadcast.stats; broadcast.closed; broadcast.close();
```

The application owns `getUserMedia`, `getDisplayMedia`, device choice and permissions, and passes
tracks, not a `MediaStream`. The package exports the microphone constraints it recommends
(`echoCancellation`, `noiseSuppression` and `autoGainControl` all on), since the echo canceller only
works when they are set. Stopping a `MediaStreamTrack` the broadcast holds acts as `replace(kind, null)`.

The rules it is tested against are in [behavior.md](behavior.md#publishing-a-broadcast). Two points of this sketch are
narrower there: the options are one object, `publishBroadcast(publisher, { video, audio, presence, ... })`, as above,
and the broadcast publishes no media timeline track. A video kind muted from the start enters the catalog once it has a track
and its encoder's first decoder configuration. `audioProcessing` takes a processor the application made with
`createAudioProcessor` on the broadcast's `audioContext`, rather than its options, so the processor stays out of
bundles that do not use it.

Each feed has its own render group. `main` has 1, and every other feed takes the next number when it is first added
and keeps it if it is removed and added again. The catalog lists feeds in that order, so `main` comes first. An added
feed enters the catalog whole, once each of its tracks knows its decoder configuration, or after 2 s with the tracks
that do.

A feed can fail on its own, for example a screen too large for the browser's encoder. The broadcast then removes that
feed, reports `feed-failed`, and goes on with the others, so a failed screen share does not end a call. A failure of
the only feed ends the broadcast.

### Track names

Track names are the wire convention. A Python publisher or another client that follows it produces
catalogs that `watchBroadcast` names the same way.

| Track | Name |
| --- | --- |
| Video and audio of the feed named `main` | `video`, `audio` (the protocol defaults, so single-feed broadcasts look as they do today) |
| Video and audio of any other feed `F` | `F-video`, `F-audio` |
| Rendition `R` of a video track `T` | `T-R`, with `R` defaulting to `<height>p`: `video-360p`, `screen-video-720p` |

| A replacement of any of these (see below) | the name followed by `-<n>`, `n` counting from 2: `video-2`, `screen-audio-3`, `video-360p-2` |

Feed and rendition names are lowercase ASCII letters and digits, and not all digits, because an
all-digit last field is a replacement's revision. `video` and `audio` are not feed names. With those
rules no two of the names above are the same string, and a name splits at its hyphens one way only.
Each track also carries the feed name as its msf-01 §5.2.10 `label`. A viewer groups tracks by
`renderGroup`, not by parsing names. It takes a feed's name from the `label` its tracks share, then from the
convention above, and otherwise names it `group-<n>`. msf-01 describes `label` as human-readable, so another publisher
may label each track for itself ("1080p", "English"). Labels that differ within a render group name no feed. `addFeed` refuses a feed name in use.

**Names are never reused.** A track name is not reused on a connection, and a supervised
publisher's registrations outlive its connections (behavior.md, "Supervised connections"). So the
package keeps a revision counter per name for the broadcast's life. A track whose decoding changes
moves to its next revision as [track replacement](#track-replacement) describes: register the new
name, list it in place of the old in the next catalog, close the old track. msf-01 §5.3 makes a
changed codec, init data or size a new track. That covers:

- `replace(kind, track)` only when the configuration has to change, such as a new size the
  application asks for. The package scales a new track's frames to the configured coded size, so a
  camera switch normally keeps the encoder, its decoder configuration and the track name.
- an encoder rebuilt after an error, whose decoder configuration differs from the old one;
- a feed removed and added again under the same name, whose tracks start at the next revision
  (`screen-video-2`).

**Following a revision.** `findReplacementTrack` used to take the first listed track with the
current one's namespace, role and render group. That is ambiguous for renditions, which share all
three and their `altGroup` too, so replacing `video-360p` could land on `video-720p`. The watcher
follows a replacement in this order:

1. A listed track with the same namespace and role whose name is the current one's base name (the
   name without a trailing `-<n>`) followed by a higher revision, such as `video-360p` to `video-360p-2`.
2. Otherwise, if the current track has no `altGroup`, today's rule: same namespace, role and render
   group. This keeps catalogs from publishers that do not follow this convention working.
3. Otherwise, there is no replacement. The rendition is gone, the feed's rendition list changes, and
   the application picks again, as for any catalog update.

`findReplacementTrack` / `find_replacement_track` take this rule in both languages, pinned by
`vectors/media.json` (`trackReplacements`). The revision is the trailing decimal digits, compared as a
number, and a name without them is revision 1. Of several higher revisions the first listed wins.

### Generations

The publish side takes the `registerTrack` and `closed` slice of a publisher, which a
`RelayPublisher` and a `SupervisedPublisher` both have. The returned `SupervisedPublisher` does not
report its generations, and its track writers move to a new generation one at a time during a
rotation, so a generation callback is not a point at which the whole broadcast has moved. The
package therefore relies on two additions to `@caprid/relay/media` and `caprid_relay.media`, which
shipped first ([behavior.md](behavior.md#media-publishing)):

- **Per-subscription documents.** The catalog and document services take a `DocumentBuilder`, a
  function of the namespace the relay subscription arrived on, and build each subscription's bytes
  from it. A generation's subscriptions get a catalog naming that generation, however far a rotation
  has got, with no shared state to switch.
- **The group's namespace in a frame outcome.** A frame writer's outcome for a frame that opened a
  group says which namespace the group went out on (`FrameOutcome.namespace`, from the group
  writer's `namespace`), so the media timeline keeps its entries per generation, as a timeline's
  group IDs are per generation.

With those, a catalog always names the namespace it is served on: a generation's namespace under a
supervised publisher with generations (the default), the root under `generations: false`, and the
publisher's namespace under a plain publisher. That answers
[#461](https://github.com/muxinc/relay-sdks/issues/461) for this package. The watcher's
`generations` option goes to its wants. It defaults to `true`, unlike `want`'s, because a supervised
publisher with generations is the default publisher. A viewer of a plain
publisher, or of a supervised one with `generations: false`, passes `false`. A want with
`generations: true` finds nothing under such a root (behavior.md, "Supervised connections").

A writer that moves to a new generation resumes at the next keyframe, which the frame writer asks
for, so the encoders keep running across reconnects and rotations. One broadcast clock serves the
whole broadcast. Its timestamps are on the Unix-epoch timeline in every generation, and a player
resets its playout clock at a restart or a move anyway ([broadcast clock](#broadcast-clock-publisher)).

When an encoder errors, the package rebuilds it. When the decoder configuration changes, the package
moves the track to its next revision ([track names](#track-names)). Neither ends the broadcast.
`close()`, an aborted signal, or the publisher's `closed` resolving does, for a plain publisher and a
supervised one alike. A supervised publisher's `closed` resolves when its supervisor stops for good.

### Defaults

Every default can be overridden per feed.

- **Video codec.** H.264 Constrained Baseline, which every browser and hardware decoder accepts. The
  package chooses the level from the coded size and frame rate, and runs every decoder configuration
  the encoder emits through `correctAvcLevel` before listing it in the catalog, because Chrome can
  write an undefined `level_idc` for small sizes.
- **Video bitrate.** `40 × (width × height)^0.75 × framerate / 30` bits per second, which is about
  180 kbps at 320×240, 1.2 Mbps at 1280×720, and 2.2 Mbps at 1920×1080 at 30 fps. The exponent and
  constant are a starting point that live tests tune. An explicit `bitrate` wins.
- **Video pacing.** The encoder runs with `latencyMode: 'realtime'`. The frame rate comes from the
  track's settings, capped at 30. The package requests a keyframe every 2 s and whenever a frame
  writer needs one, unless one is already in the encoder, and skips a frame while the encoder is busy, the writer has a backlog, or the
  track has no demand.
- **Audio.** Opus, `application: 'voip'`, 20 ms frames, DTX on, in-band FEC off (WebCodecs
  `AudioDecoder` cannot recover it), 32 kbps mono at 48 kHz. The package checks this config with
  `isConfigSupported` and falls back to `{ codec: 'opus', sampleRate: 48000, numberOfChannels: 1, bitrate: 32000 }`.
  It turns DTX off where the browser's encoder stamps the packet after a silence at the previous packet's end
  rather than at its input, because there the silence would vanish from the broadcast timeline. Chromium 153
  does this and Firefox 155 does not. The package finds out by encoding a short silence and a tone first.
  A feed can ask for `audioProfile: 'music'` (Opus `audio`, the track's channel count, 96 kbps, DTX
  off) for tab or system audio. Capture uses the audio worklet and calibration of [browser
  capture](#browser-capture). Optional `audioProcessing` runs the [audio processor](#audio-processing).

### Renditions

Not in the first release, but the option and catalog layout are fixed now so adding them breaks
nothing. A feed's `video` may list renditions, each a scaled encode of the same track. They are one
`altGroup` inside the feed's render group, named as above. Each rendition encodes only while its
track has demand. Choosing a rendition is the viewer's.

### Media state in presence

`publishPresence` adds no fields ([presence track](#presence-track)). `publishBroadcast`'s `presence`
option does. It publishes the application's document with one reserved key, `media`, holding each
feed's state, and keeps it current as feeds are added, removed and replaced.

```json
{"name":"Ada","media":{"main":{"video":"on","audio":"muted"},"screen":{"video":"on"}}}
```

A kind is `on` while it has a track, `muted` after `replace(kind, null)`, and absent if the feed was
created without it. An application that passes `presence` must not use `media` itself. Speaking
flags and audio levels are not part of this convention
([#319](https://github.com/muxinc/relay-sdks/issues/319)).

### Watching

The tested rules are in [behavior.md](behavior.md#watching-a-broadcast). One detail is narrower than the sketch
below. The Chromium loopback turns on when the application passes `audio: { context, echoCancellation: true }`,
until `publishBroadcast` can tell the watcher that the page sends a microphone.

```ts
const watcher = watchBroadcast(subscriber, namespace, { onEvent });
watcher.feeds;                                    // from the catalog's render groups, kept current
const main = watcher.feed('main');
main.play({ render: canvasRenderer(canvas), audio: { context } });
main.renditions; main.active; main.select('video-180p');
main.pause();                                     // unwants its tracks; the catalog stays wanted
watcher.close();                                  // unwants every key it holds
```

`watchBroadcast(subscriber, namespace, { render, audio })` plays the first feed with video, for the
single-camera and Video.js cases. The subscriber is a `SupervisedSubscriber`, or the `Pick` of one
that the Video.js adapter passes with prefixed want keys. The watcher never closes or rotates it.

- **One clock per broadcast.** Every feed plays on the broadcast's single playout clock, so two feeds
  shown at once stay in sync. Picture-in-picture is two playing feeds: `screen` large, and `main`
  inset on its smallest rendition. Where each canvas goes is the application's.
- **One audio input leads the clock.** Each feed's audio has its own jitter buffer, and their depths differ: one that
  joined later, or ran dry less often, would play its audio earlier than the rest. Without the rule below, a two-feed
  browser test heard a re-added screen's audio 141 ms ahead of its own picture. So one input, the leader, reports the
  clock's position, and the others follow it. A follower gets each frame when the clock nears it (its jitter target, the
  output delay and 20 ms ahead), and plays at 0.97 of the rate while it is more than 20 ms ahead. A follower more than
  40 ms behind for 500 ms takes the lead, because the others can wait for it and it cannot catch up with them. When
  the leader is removed or sends nothing for the clock's audio timeout, the next input to report leads. The
  audio worklet's reports release the frames, not timers, so playback goes on in a hidden tab.
- **Audio that arrives after the picture.** Audio reaches the viewer older than the picture captured
  with it. In the hub test it is about 60 ms old on arrival and the picture about 5 ms. When a picture
  anchors the clock before any audio is heard, every audio frame is then later than `lateDropUs` (40 ms),
  and the sequencer dropped it before the player could hold enough to start and report. Catch-up did not
  help: the subscription was already at the live edge, so its replacement brought nothing new. The viewer
  heard nothing until the resync, 2 to 4 s later. So until a feed's audio has played since the
  clock's last reset, its sequencer reads a `lateDropUs` of a quarter of the target latency, the bound
  for [audio after a silence](#frame-reader). The audio plays, its first report moves the clock onto it,
  and the limit is 40 ms again. Each feed's audio has this allowance of its own. One that joins while
  another's leads does not move the clock. Its limit is 40 ms again once it is at most 40 ms behind the
  leader, or takes the lead after 500 ms further behind. Later audio than that is still dropped and caught up with. The clock and
  the sequencer are unchanged, and video is judged as before.
- **Target latency.** While the catalog lists no video in any feed, the clock's target latency reads
  `AUDIO_ONLY_TARGET_LATENCY_US`, 500 ms ([Audio player](#audio-player)). Otherwise it is the clock's
  own: 2 s, then twice the keyframe interval ([#692](https://github.com/muxinc/relay-sdks/issues/692)).
  - What the catalog lists decides, not what plays. A feed with video played with `audio` alone, and one
    whose first keyframe interval is not known yet, use the clock's own target. Muted video stays in
    the catalog, so muting a camera changes nothing.
  - Video can be added to a playing audio-only broadcast. The target rises at that catalog update. The
    audio keeps its subscription, decoder and buffer, and only the buffer's ceiling rises.
  - When the last video is dropped from the catalog, the target returns to 500 ms as soon as each audio
    input's output delay and held audio come to 420 ms or less: the target less the audio player's 40 ms
    margin, and 40 ms more for audio that reached the worklet since its last report. Sooner, the lower
    ceiling would trim held audio, or a frame further ahead than the target would make the sequencer
    resync, and either is heard. Usually they fit at once. With a Bluetooth output and a deep buffer it
    waits for the buffer to shrink. A follower's frames that wait for the clock count as held audio. A feed whose audio player still loads, or got its first frames within
    the last 200 ms, does not fit yet. One that is paused, failed or waiting for its context does not
    hold the change back. An input that never fits keeps the higher target, such as AAC's 250 ms buffer on
    a Bluetooth output with a 200 ms delay.
  - Once a catalog has listed no video, the same wait applies whenever the target would fall, also while
    video is listed. Video that joins often starts with two keyframes a frame apart, the one the new
    subscription forces and the scheduled one. The clock's own target is then about 70 ms until the next
    keyframe, which would resync the audio at the moment the video joins. A broadcast whose catalogs all
    listed video reads the clock's own target unchanged.
  - The rule lives in the watcher, which overrides only the clock's `targetLatencyUs` reading. The
    clock's `due` keeps its own target, which only video asks for.
- **The watcher picks nothing.** Which feeds play, where they render, and which rendition each uses
  belong to the application or player. The watcher lists, plays, pauses and switches when told,
  make-before-break at a keyframe.
- **Restarts and failures.** A want restart resets that feed's players, and a rotation or move switches
  on the next keyframe. A decoder `DataError` is recoverable. A `NotSupportedError`, or a failure
  before the first decoded frame, is fatal for that feed. A catalog update that changes a track's
  decoding reconfigures the decoder. A renamed track is followed as [following a revision](#track-names) describes.
- **Catch-up or continuity (`catchUp`).** A viewer can fall behind the live edge, for example when the
  relay delivers a backlog after a stall. The watcher then either goes back to live or plays on from
  where the late frames are. Both lose some frames.
  - With `catchUp: true` (the default), the watcher catches up any track whose frames keep arriving
    later than the playout clock can use. The watcher calls the subscriber's `catchUp(key)`, the relay
    drops the backlog, and the want rejoins at the live edge (a `restart` event with reason `'catch-up'`,
    counted in `stats.catchUps`). Video resumes at the next keyframe, so the picture cuts briefly, but
    the viewer stays live. This fits interactive applications such as calls and live chat, where lag
    breaks the conversation.
  - With `catchUp: false`, the watcher never replaces a subscription because it fell behind. The
    sequencer drops frames that arrive too late, so the picture can freeze, until their lateness has
    held steady for the clock's target latency (2 s to start with, 500 ms with no video). It then resyncs: the clock
    re-anchors on the late frames and playback goes on that far behind live, for as long as frames keep
    arriving that late. If the backlog clears and a keyframe arrives more than the target latency ahead
    of the position, the sequencer resyncs forward and the viewer jumps ahead. This suits one-to-many
    viewing such as a broadcast or watch-along stream, where being live matters less than not skipping
    ahead after each stall. The Video.js-style player usually wants this.
  - Leave it on for a video call, and turn it off for a live-stream player.
  - Each media track's sequencer gets `catchUpAfterUs = (t) => min(1 s, t / 2)`, read from the
    clock's current target latency `t` whenever the sequencer judges a late streak. It has to stay below the target latency,
    because a sequencer that starves for the target latency resyncs, and a resync re-anchors on the
    late frames before a catch-up can drop them (see [Frame reader](#frame-reader)). The threshold is
    1 s at the clock's starting 2 s target, and follows the target down when the keyframe interval
    is under 1 s: a 330 ms GOP gives a target of about 660 ms and a threshold of about 330 ms. With no
    video it is 250 ms.
- **Ended is not stalled.** A feed is `stalled` when no frame was shown for about 1 s while
  playing. The broadcast is `ended` when its end catalog arrives, or when its root has been gone from
  the publishing roots for 30 s. A feed is `ended` when a catalog update drops it.
- **A root that leaves without an end catalog may come back.** A publisher that loses its connection
  looks the same to the watcher as one that quit: the root leaves the roots 100 ms after its last
  namespace is withdrawn, and a supervised publisher's first reconnect attempt waits 250 to 500 ms.
  So the watcher keeps its wants and waits 30 s. The feeds that were playing are `stalled`, and they play on when
  the root returns, under the same generation or a new one.
  - A feed that plays only audio can be silent while live, so silence alone never stalls it. It is
    `stalled` once its root has been gone and no audio has arrived for 1 s.
  - The 30 s count only time the watcher's own connection is up. A connection that was down may have
    missed the root's return, so the wait starts again in full once it is back. This needs the
    subscriber's `status`. A root that leaves during the watcher's own outage is reported only by the
    next connection's discovery, and the 30 s start there.
  - The cost is that after a crash a viewer sees a stalled tile for up to 30 s after the relay
    notices. An application that wants the tile gone sooner removes it when the [presence](#media-state-in-presence)
    roster reports that the member left.
- **Audio out.** The application owns the `AudioContext` and the gesture that starts it. The watcher
  holds audio input until the context runs, instead of buffering into a suspended context, and
  reports `waitingForGesture`. In Chromium it routes audio through `createEchoCancellationLoopback`
  when the page also publishes a microphone. Firefox and Safari need no loopback.
- **Main thread.** Players run on the main thread. The render sink is `(frame) => void`, so a worker
  mode can come later without changing the API.

### What stays the application's

Layout, UI, device pickers, the gesture, `HTMLMediaElement` semantics (for Video.js), when to switch
renditions, and bandwidth estimation. The [WebCodecs example](../ts/examples/webcodecs/README.md) shows the easy path on the package. A
[bring-your-own-encoder example](../ts/examples/own-encoder/README.md) demonstrates the [format](#format-helpers) and [media
publishing](#media-publishing) tiers for applications that run their own encoder.

### Bundles and support

The package declares `sideEffects: false`. Publish and watch are independent modules, so a
publish-only bundle holds no player and a watch-only bundle holds no encoder or capture code.
`ts/scripts/check-bundles.mjs` enforces both, with budgets for a publish-only, a watch-only and a
call bundle. Audio processing, the loopback and WebAssembly load lazily. The package feature-detects
`VideoEncoder` and `AudioEncoder` and refuses with an error naming what is missing. We test each
slice on Chromium, Firefox 155 or later, and Safari before merging.

### Tests

Unit tests run in Node over the in-memory relay hub (`ts/tests/helpers/relay-hub.ts`), with fake
encoders and `MediaStreamTrack`s. Publish tests cover generation rotation, the catalog per
generation, `replace`, mute, feeds added and removed, an encoder rebuild, and the level and bitrate
defaults. Watch tests cover a catalog update, a rendition switch, a restart, a decoder failure, the
end of the broadcast, and pause and play. A headless Chromium test publishes with `publishBroadcast`
and plays with `watchBroadcast` through the hub, and forces a reconnect on both sides with both still
running. A second run of it (`PUBLISH_BROADCAST_SCENARIO=feeds`) plays a camera and a screen share
picture-in-picture, adds and removes the share while the camera plays, and measures at the audio output how far apart
the two feeds' sound and pictures are. Both run live against `ord.relay.mux.global`.

## Package placement

The media layer has two homes, matching the existing boundary rules, and in browsers a third.

- A format package per language, `@caprid/moq-media` and `moq-media` (module `moq_media`), holds
  the format helpers, the clocks, the frame sequencer and the readers, and in TypeScript the audio
  and video players. It depends on the core only (for `KeyValuePair` and `MoqtObject`), has no
  other runtime dependencies, and knows nothing about Relay. The TypeScript package started as an
  attributed snapshot of the Video.js `media/moq` modules with its own `UPSTREAM.json`, intended to
  migrate back upstream rather than fork, as the core did. The Python package ports it. The boundary
  checks hold that the format package imports nothing from the product package and no transport
  library, and that the core imports nothing from it.
- Media publishing and the frame reader live in the product package, as `@caprid/relay/media` (a
  second package entry point) and `caprid_relay.media`, because they are built from
  `RelayTrackWriter`, subscriptions, demand and the write deadline, and because Relay-specific
  observations such as the dropped Video Config property belong there. The product package cannot
  import the format package, so the frame reader takes a sequencer as an argument.
- The browser tier lives in `@caprid/relay-browser`, the only package that imports both: it
  depends on `@caprid/moq-media` and takes `@caprid/relay` as a peer dependency. It owns WebCodecs
  encoders and capture, which neither of the other two may
  ([ADR 0010](../docs/adr/0010-browser-capture-and-playback-package.md)).

The alternative was one home, everything under `caprid_relay.media` and `@caprid/relay/media`. It
is one package fewer per language. It gives up the snapshot-and-migrate story, and it puts a catalog
builder that any MoQ publisher could use behind a Relay dependency.

Encoders stay out of the product packages, and out of the format packages' roots. An `H264Config`
record that turns Annex B into an avcC is a format helper. A class that opens libx264 is not. The
exception is Python's Opus encoder and decoder, which a voice bot needs both ways: `moq_media.opus`,
on PyAV, behind the `opus` extra, and never imported by the package root
([ADR 0006](../docs/adr/0006-opus-codec-behind-an-extra.md)). The TypeScript audio player's libopus
decoder is WebAssembly committed to the package as base64, and so is the audio processor's sonora echo
canceller, behind a dynamic import. The GTCRN suppressor's WebAssembly is the application's to install.

## Keeping the languages in lockstep

The media layer uses the mechanisms the rest of the repository uses:

- `protocol.json` pins the LOC draft (`draft-ietf-moq-loc-04`), the MSF draft and catalog version
  (`draft-ietf-moq-msf-01`, `"draft-01"`), the microsecond default timescale, the LOC property
  types, the default track names (`catalog`, `video`, `audio`, `timeline`, `interrupt`,
  `transcript`), and the media priorities, each asserted by a test in every SDK.
- behavior.md's [Media helpers](behavior.md#media-helpers),
  [Media publishing](behavior.md#media-publishing) and
  [Media subscribing](behavior.md#media-subscribing) sections hold the testable rules.
- `vectors/media.json` holds catalog and end-catalog vectors (track descriptions in, exact JSON
  bytes out, and read back through the parser), catalog reads, LOC property and timestamp vectors,
  source URL vectors including the `.xx` escaping and a token, avcC and access-unit vectors, Opus
  packet durations, and the media timeline, interrupt and transcript formats. `vectors/clock.json`
  pins the broadcast clock, the timelines and the playout clock, and `vectors/frame-sequencer.json`
  the frame sequencer, so both SDKs are held to the same bytes and decisions.
- `vocabulary.md` records the public names.

## Not built

- **Replaying the open group** to a new relay subscription, as Video.js's publisher does, so the
  first viewer decodes at once. It would cost one GOP of memory per track. The relay's cache already
  serves later viewers from the group's start, and `onKeyframeNeeded` lets an encoder shorten the
  wait for the first.
- **Decoder configuration records beyond H.264, HEVC, Opus and AAC.** HEVC (`hvcC`) and AAC
  (AudioSpecificConfig) followed in TypeScript for the folder mapper ([HEVC and AAC](#hevc-and-aac));
  AV1 (`av1C`) is the same shape of helper and can follow demand.
- **Delta catalog updates, and `temporalId` / `spatialId`**, on either side (see [several media
  tracks](#several-media-tracks)).
- **Timestamp playout and the players in Python.** The audio player, the video player and the
  frame sequencer's timestamp playout are TypeScript only.
- **A/V sync with the video player in a worker** (see [Video player](#video-player)).
