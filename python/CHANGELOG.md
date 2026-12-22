# Changelog

The Python packages release together at one version: `caprid-relay`, `caprid-moq-core` and `caprid-moq-media`. Before
1.0, a minor version can break the API; each section says what changed and what to do about it. How to cut a release
is in [docs/releasing.md](../docs/releasing.md).

## Unreleased

## 0.10.1

- `caprid-relay`: after `TRACK_ENDED`, a want with `generations=True` waits for a newer generation
  instead of replaying the cached last group. Trailing streams can deliver objects for up to one
  second between `on_publisher_done` and `on_restarted`. If the relay rejects the newer generation's
  subscription for now, the want normally waits for its retry delay instead of retrying at once. Generations are ordered
  by start time, so a replacement publisher whose clock is behind the finished one's is skipped ([#710](https://github.com/muxinc/relay-sdks/issues/710)).
- `caprid-relay`: `register_track` on both plain and supervised publishers and `want` on supervised
  subscribers now raise `TypeError` for a directly constructed `TypedTrack` whose name is empty or
  not a string. Previously, a supervised publisher could return a writer that kept raising
  `RECONNECTING` even on a live connection. `subscribe`, `subscribe_events`, `subscribe_switchable`
  and `define_track` already rejected invalid names.
- `caprid-relay`: connecting now fails with a `TRANSPORT_ERROR` `RelayError` in phase `connecting` when the transport
  did not negotiate one of the MOQT protocols the SDK offers. Previously the SDK went on as if it were draft-22, and
  the connection misbehaved or failed later. This matters only if you pass your own `create_transport`: its transport
  must have a `protocol_id`, so a wrapper has to forward the inner transport's
  ([#719](https://github.com/muxinc/relay-sdks/issues/719)).
- `caprid-relay`: when a native QUIC dial fails without the peer closing the session, such as a refused connection,
  the session's `check_live()` now raises the dial failure and `close_info` stays `None`. Previously they could report
  that the peer had closed the session. The error from
  `connect_relay` and the other connect functions was already right
  ([#717](https://github.com/muxinc/relay-sdks/issues/717)).
- `caprid-relay`: an endpoint URL's `.` and `..` path segments, `%2e` forms included, are now removed before
  connecting, as the TypeScript SDK already does: `https://host/a/../b` connects to `/b`. `room_endpoint` returns the
  cleaned URL too. They used to be sent as
  written, and moq-relay 0.17.11 refuses such a connection. Older relays took an encoded segment such as `%2E%2E` as a
  literal name, so a URL that relied on that now reaches a different path
  ([#452](https://github.com/muxinc/relay-sdks/issues/452)).

## 0.10.0

> **Upgrading:** a `FrameWriter` created without a `grouping` now sends audio in 100 ms groups instead of one group
> per frame. Video is grouped as before once its first delta arrives. If your code takes every sent keyframe as the
> start of a group, use `outcome.namespace` instead. Writers that pass a `grouping` are unchanged.

- **Breaking** (behavior), `caprid-relay`: a `FrameWriter`'s default `grouping` is now `auto`, so audio on a writer
  created without a `grouping` goes out in 100 ms groups. It used to send one group per frame, because every Opus or
  AAC frame is a keyframe. Until the writer is given its first delta, a keyframe now joins an open group that spans
  less than `group_duration_us` (100 ms). From the first delta on, video is grouped exactly as before. Frames without
  `timestamp_us` or a LOC Timestamp are grouped as before. `max_backlog` also has no default bound until the writer is
  given its first delta, so audio is no longer dropped after 8 waiting frames. What to check: if you take every sent
  keyframe as the start of a group, for example to build a media timeline, use `outcome.namespace` instead, which is
  set only when the frame opened its group. If you publish all-intra video and want one group per frame, or your
  video's codec configuration can change before its first delta, pass `grouping="keyframe"`. For audio,
  `grouping="duration"` is still the better choice, because it ends each group without waiting for the next frame.
- Examples: with only `RELAY_TOKEN` set, the mux_global, voice_bot and videojs_stream examples connect at your token's
  root. They used to dial the bare default relay, which refused their namespaces or left the room empty. `RELAY_URL`
  and `--url` work as before. If you run one without either and give it a namespace that starts with your token's root,
  drop the root from it: it would now nest below the root, and miss a peer that still connects to a bare `RELAY_URL`.
  The player URL that `videojs_stream` prints has the root in it too.

## 0.9.1

- `caprid-relay`: a `FrameWriter` now warns once when it sends more than 20 single-frame groups a second for three
  seconds. That rate means media sent one group per frame, which puts unnecessary load on the relay network. Audio
  does this with `grouping="frame"`, with `grouping="keyframe"`, because every Opus or AAC frame is a keyframe, and
  with the default when its frames have no timestamps. If you see the warning for audio, change the writer to
  `grouping="duration"`, whose frames need a timestamp. It is a `RuntimeWarning` whose message starts with
  `CAPRID_RELAY_FRAME_GROUPING_RATE`, so a warnings filter can match it. The SDK's own diagnostics and CMCD tracks
  never give it.

## 0.9.0

> **Upgrading: check your audio frame writers.** Upgrading alone moves only `ReplaceableTrack`'s default writers to 100 ms groups. If you create an audio `FrameWriter` yourself with `grouping="frame"`, as earlier guides showed, it still sends one group per frame, about 50 a second per track, which puts unnecessary load on the relay network. Change it to `grouping="duration"`. Keep `grouping="frame"` on `FrameSequencer`: that is the receive side and needs no change.

- **Breaking** (behavior), `caprid-relay`: audio now goes out in 100 ms groups instead of one group per frame. One
  group per 20 ms Opus frame meant 50 QUIC streams a second per audio track, which cost relays real CPU; 100 ms groups
  are 10 a second. `FrameWriter` has a new `grouping="duration"`: frames append to the open group until it holds
  `group_duration_us` of media (default `DEFAULT_GROUP_DURATION_US`, 100 ms), and the frame that brings it there FINs
  the group at once. Each frame needs a `timestamp_us` attribute or a LOC Timestamp property, and `write` raises
  `TypeError` for one with neither. `ReplaceableTrack` now defaults its writers to `grouping="duration"`, so frames
  you write to it need timestamps (`OpusPacket` has one, and `loc_properties` carries one); pass
  `writer_options={"grouping": "frame"}` to keep one group per frame. For your own audio frame writers, change
  `grouping="frame"` to `grouping="duration"`. `grouping="frame"` keeps its meaning, for standalone values such as
  events. Subscribers need no change: `FrameSequencer(grouping="frame")` already plays groups of several frames. A
  longer group has costs: a reset or a delivery timeout loses up to a group of audio rather than one frame, and a late
  joiner, which moq-relay starts at the beginning of its latest group, receives up to 100 ms of older audio first.

- `caprid-moq-media`: `build_msf_catalog` now fixes an H.264 level that the standard doesn't define, such as the
  `level_idc` 1 that Chrome on macOS can write for small renditions. Viewers' decoders refuse those codec strings. The
  advertised avcC header, each SPS inside it and the codec string now carry the lowest level that fits the track's
  `width`, `height` and `framerate`, or 60 fps when `framerate` is unset. The new `correct_avc_level` does the same
  for your own avcC. `avc_codec_string` (and so `H264Config.codec`) now raises `ValueError` on an undefined level,
  and `build_msf_catalog` raises if such a track has no `width` and `height`.
- `caprid-relay`, `caprid_relay.media`: `CatalogService` and `DocumentService` (and `update`) take a
  `DocumentBuilder`, a callable from a namespace to bytes, in place of fixed bytes. Each relay subscription then gets
  the document built for the namespace its group goes out on, so under a supervised publisher every generation's
  viewers get a catalog naming that generation, however far a rotation has got:
  `CatalogService(track, lambda namespace: build_msf_catalog(namespace, video=video))`. Fixed bytes work as before.
  `service.document` is `None` while the latest is a builder.
- `caprid-relay`, `caprid_relay.media`: a `FrameOutcome` for a frame that opened its group carries `namespace`, the
  namespace that group went out on, which is the generation under a supervised publisher. `RelayGroupWriter` and
  `TypedGroupWriter` gained `namespace` too, so your own implementation of either, such as a test double, needs it.
- `caprid-moq-media`: `find_replacement_track` follows a higher revision of the current track's name first
  (`video-360p` to `video-360p-2`, `audio-9` to `audio-10`). It falls back to the first track with the same namespace,
  role and render group only when the current track has no `alt_group`, and otherwise finds none, so a replaced
  rendition no longer resolves to a sibling rendition.
- `caprid-moq-media`: catalog tracks have a `label` (msf-01 §5.2.10), a human-readable name. Set it on a `VideoTrackInfo`
  or an `AudioTrackInfo`, and read it from the tracks `parse_msf_catalog` returns. `publishBroadcast` in
  `@caprid/relay-browser` writes each track's feed name there.

## 0.8.0

- **Breaking**, `caprid-moq-media`: a parsed catalog track is a union you narrow on its new `kind`, so checking
  the kind types `codec` as present. `MsfCatalogTrack` is now the union `MsfVideoCatalogTrack | MsfAudioCatalogTrack |
  MsfOtherCatalogTrack` of frozen dataclasses, and it is no longer a class you can construct. A track has `kind ==
  "video"` or `"audio"` only when it declares that role and a non-empty codec, and then `codec` is a `str` and the other
  role's fields are always `None`. Every other track, including a `video` or `audio` track without a codec, is an
  `MsfOtherCatalogTrack` with its declared `role` and codec. Narrow with `track.kind == "video"` or `isinstance(track,
  MsfVideoCatalogTrack)`, not `track.role`. Code that constructs `MsfCatalogTrack(...)` constructs one of the three
  classes instead. Code that only reads fields keeps working.
- **Breaking**, `caprid-moq-media`: `build_msf_catalog` no longer publishes a wrong catalog without saying so
 . Both cases used to succeed and break playback far from the call.
  - An H.264 (`avc1`/`avc3`) `VideoTrackInfo` without non-empty `init_data` raises `ValueError`. It used to be left
    out of the catalog, so viewers got no video and nothing said why. Build the catalog once you have the avcC
    (`H264Config.avcc`), as the examples already do. With every track listed, a media timeline's `depends` is now
    always emitted as given, and an alternate group lists every member you pass.
  - Audio defaults (48 kHz, stereo) apply only to Opus. `AudioTrackInfo(codec=...)` for any other codec, such as AAC
    (`mp4a.40.2`), raises `ValueError` unless it gives `samplerate` and `channel_config`; the catalog used to carry
    `samplerate: 48000, channelConfig: "2"`, which misconfigures the decoder of 44.1 kHz or mono AAC. Types:
    `AudioTrackInfo.samplerate` is now `int | None` and `channel_config` `str | None`, both defaulting to `None`
    (Opus still declares 48000 and `"2"` in the catalog).
- **Breaking** (types only), `caprid-relay`, `caprid-moq-media`: calls the type hints allowed but the code refused at
  runtime are now type errors under a type checker. Only calls that already raised are refused, plus the two
  noted below (audio's ignored arguments, and a computed transcript `final`); nothing changes at runtime.
  - `media_track_properties` is overloaded on its kind: `"video"` requires `keyframe_interval_us`, and `"audio"` takes
    neither `keyframe_interval_us` nor `target_latency_us`, which it always ignored: such a call never raised but is now
    refused; drop them. If the keyframe interval is not known up front, as with live WebRTC ingest, pass the longest
    interval the source is expected to use, or `2_000_000` (2 s).
  - `build_transcript_segment` requires `until_us` when `final` may be `True`. A call that passes `final=until_us is not
    None` with an optional `until_us` is now refused, though it never raised; branch on `until_us` instead, as the voice
    bot example now does.
- **Breaking** (types only), `caprid-relay`: every namespace, root and prefix parameter is now typed `Namespace`
  (`tuple[str, ...] | list[str]`, exported from `caprid_relay`) instead of `Sequence[str]`. A `str` is itself a
  `Sequence[str]`, so a slash path such as `subscribe("acme/room", "video")` or `room_endpoint("acme")` passed the type
  checker and raised `TypeError` at run time; now the type checker refuses it. Run-time checks are unchanged: another
  sequence of strings, such as a `deque`, still works, but wrap it in `tuple(...)` to satisfy the type checker.
- `caprid-moq-media`: under frame grouping, `FrameSequencer` anchors the clock on the frame a resync delivers, and
  resyncs at once on a frame that ends a silence of at least the target latency and is late by less than a quarter of
  the target latency, while no audio report paces the clock, as the TypeScript SDK does: audio that resumes after a mute,
  judged against a position another track anchored meanwhile, is no longer dropped as late until a resync.
- `caprid-relay`: `namespace_events(())` and `publishing_roots((), ...)` accept the empty prefix, which discovers the
  connection's whole scope: on a room-rooted endpoint, every namespace in the room, and nothing from other rooms. Both
  used to raise `TypeError`. The empty prefix overlaps every other prefix, so `namespace_events` refuses another
  discovery on the same connection with `PREFIX_OVERLAP` while it is open. A prefix that is not a sequence of non-empty
  strings now raises a `TypeError` that names the prefix. Nothing to change in an application.
- `caprid-relay`: typed tracks, as in the TypeScript SDK. `define_track(name, codec)` pairs a track name with a
  `PayloadCodec` (`encode(value) -> bytes`, `decode(payload) -> value`), and `json_codec(parse)` makes one for JSON
  (`json_codec(Model.model_validate)` with pydantic, or a plain function). Pass the `TypedTrack` wherever a live track
  name goes: `register_track` returns a `TypedTrackWriter` with `write_value` (its groups are `TypedGroupWriter`s),
  and `subscribe`, `subscribe_switchable` and `want` take `TypedSubscriptionHandlers`, `TypedSwitchableHandlers` and
  `TypedWantHandlers`, which add `on_value` and `on_decode_error`. Status-only objects never reach the codec, and a
  decode error skips the object. `TypedTrack.read(obj)` decodes one object by hand. `caprid_relay.media` adds
  `LatestValueReader(..., codec=...)`, whose `on_value` and `late` get decoded values, with a new
  `LatestValueStats.undecodable` counter, and `TypedDocumentService` for a typed writer. Additive: track names and
  bytes work as before.
- `caprid-relay`, `caprid-moq-core`, `caprid-moq-media`: typed constructors and readers for track and object
  properties, as in the TypeScript SDK. `prop_int(type, value)`
  and `prop_bytes(type, value)` build a `KeyValuePair` in the form its type requires and raise `TypeError` on the wrong
  parity (an even type carries an integer, an odd one bytes) as soon as the property is made.
  `int_property(properties, type)` and `bytes_property(properties, type)` (in `caprid-moq-core`, re-exported by
  `caprid-relay`) and `publisher_priority_of(properties)` return `int | None` or `bytes | None`, so a type checker needs
  no `isinstance` narrowing. `moq_media` adds `loc_timescale` and `loc_video_config`. `caprid_relay` now also exports
  `DEFAULT_PUBLISHER_PRIORITY`, `OBJECT_DELIVERY_TIMEOUT` and `SUBGROUP_DELIVERY_TIMEOUT`. A hand-built `KeyValuePair`
  is still accepted everywhere. Nothing to change in an application.

## 0.7.2

- `caprid-relay`: `namespace_events` no longer ends with `SubscriptionOverflowError` on a large snapshot. The relay can
  deliver its snapshot in one stream read, and the SDK queued all of it before the reader ran, so at the default
  capacity of 64 a prefix with more than about 65 namespaces announced overflowed even a reader that was already
  waiting. A clean end's `unannounced` for every namespace did the same. Now only changes after `loaded` take
  `capacity`; the snapshot, `loaded` and a clean end's withdrawals take none, and the relay bounds them. A reader that
  falls more than `capacity` changes behind still overflows, as in the TypeScript SDK. Nothing to change in an
  application.
- `caprid-relay`, `caprid-moq-core`: added `RelayTrackWriter.abort(reason=None)` (and `RegisteredTrack.abort()` in
  `caprid-moq-core`) to end a track as failed instead of complete. Viewers see status `0` (`internal error`) rather than
  `2` (`track ended`), so a stream that stopped part-way, like a transcode whose source failed, no longer looks
  finished. The relay forwards only the failed status, not `reason`; locally, any in-flight write or open group fails
  with `reason` and is reset. On a supervised track, `abort()` aborts every generation's writer, and only the first call
  to `close()` or `abort()` takes effect. Nothing to change in an application.
- `caprid-relay`: a supervised publisher, or a supervised relay's publication, can keep its root across connections
  with `generations=False` (on `connect_supervised_publisher` and `relay.publish`), as in the TypeScript SDK. Every
  connection, including reconnects, then announces the root itself rather than the root plus a generation field, so
  viewers subscribed to the root directly survive publisher rotations. On a rotation, the replacement announces the
  same namespace while the old connection still serves, and the old connection closes once every track has moved. Each
  track's Group IDs continue across connections instead of restarting at 0. If you self-host your relay, this requires
  moq-relay 0.17.16 or later. Generations remain the default; nothing to change if you keep them.
- `caprid-relay`: a supervised subscriber's want without `generations=True` now resubscribes at once, with no backoff,
  when `PUBLISH_DONE` ends a subscription that had made progress, as in the TypeScript SDK. A resubscribe that only
  replays the finished track's cached group, or is refused, still backs off. Wants with `generations=True` are
  unchanged.
- `caprid-relay`: a want no longer stalls when a rotation's replacement subscription is served by a publisher that
  numbers its groups lower than the old subscription's, as in the TypeScript SDK. If for 1 second after the cutover
  the replacement keeps sending objects the want has already passed, the want restarts there: it calls `on_restarted`
  with `"publisher-done"`, then `on_subscribed`, then delivers the object.
- `caprid-relay`: a latest-value reader (`LatestValueReader`) starts over when a later subscription is accepted after it
  judged a value (its handlers now carry `on_subscribed`), as it already did at a want's Restart and Move, as in the
  TypeScript SDK. An application that keeps one reader across wants or subscriptions had the new track's values judged
  against the old track's newest group: group IDs count per track, so every value of a track numbered below the old one
  was dropped as superseded until it passed it. The first subscription on a reader, and one right after a Restart, are
  unchanged, and the catch-up is not re-armed. `want_handlers`' `on_subscribed` now also gets the track as a third
  argument when it takes one, as a want's own does. Nothing to change in an application.
- `caprid-relay`: the frame reader's and latest-value reader's `want_handlers` hold the application's `on_subscribed`,
  `on_restarted` and `on_switched` to the synchronous callback policy, as a want's own handlers are: an async callback
  is refused with `TypeError` when the handlers are made, and an awaitable a callback returns is closed or cancelled,
  observed, and diagnosed with a `RuntimeWarning`. The readers wrap these callbacks, so the want's guard saw only the
  wrapper: an async callback was accepted and never ran, its coroutine dropped unawaited. An application that passed
  an async callback there now gets `TypeError`; make it synchronous, or use Relay `subscribe_events()`.

## 0.7.1

- `caprid-relay`: a frame reader (`FrameReader`) starts its sequencer over when a later subscription is accepted after
  it read objects (`on_subscribed` with no Restart or Move since), as it already did at a want's Restart and Move, and
  marks the next frame `restart`, as in the TypeScript SDK. An application that keeps one reader across wants, for
  example for a video layer change through none, had the new track's frames judged against the old track's groups: group
  IDs count per track, so every frame of a track numbered below the old one was dropped as `behind` until it passed it.
  The first subscription on a reader, and one right after a Restart, are unchanged. The restart resets the playout
  clock, as a Move does, and the reader's diagnostics start their reorder count and delay spread over. Nothing to change
  in an application.
- `caprid-relay`: the native QUIC transport notices a relay that dies without closing the connection (a crash, a
  killed process, a host that vanishes) in 3 to 4 s on a low-latency path instead of 10 to 15 s. It offers a 3 s QUIC idle timeout instead of
  aioquic's 60 s, and sends its keepalive PING after 1 s of silence instead of 5 s. QUIC uses the lower of the two
  ends' offers and moq-relay offers 10 s, so every such death used to take the relay's 10 s plus up to one keepalive
  interval: a supervised subscriber on a local moq-relay 0.17.18 killed with SIGKILL went `reconnecting` 15.0 s after
  the kill and lost 483 of 50 objects a second, and now 4.0 s after it, losing 206. The relay uses the 3 s for
  the connection too, so it notices a crashed Python publisher sooner (about 3 s for a Node one, measured). A `QuicConfiguration` passed to `connect_quic` keeps any `idle_timeout` other
  than aioquic's 60 s default; set one to keep a connection open across a longer silence.
- `caprid-relay`: a frame reader's diagnostics count an arrival gap only within one subscription's delivery, as in the
  TypeScript SDK. Each accepted subscription (`on_subscribed`) measures from its own first object, so a reader the
  application keeps across wants no longer reports the time between one want ending and a later want's first object
  as an `arrival-gap`. A stall within a want is still a gap. Nothing to change in an application.
- `caprid-relay`: a `FrameWriter` with `diagnostics` sends a frame whose `timestamp_us` is an `int` too large for a
  float, such as `10**400` (#586). It used to raise `OverflowError` from `write` while counting input gaps, so the frame
  was never sent. Gap counting now treats such a timestamp like a non-finite one and uses the LOC Timestamp in the
  frame's properties. Nothing to change in an application.
- `caprid-relay`: `publish_cmcd` drops a value from the application's `keys` callback that is an `int` too large for a
  float, such as `10**400`, as it drops NaN and infinity, and still sends the record (#585). It used to raise
  `OverflowError` from the timer tick, so every record of that tick was lost, on every tick while the callback returned
  the value. Nothing to change in an application.

## 0.7.0

- `caprid-relay`: supervised connections (`connect_supervised_publisher`, `connect_supervised_subscriber`,
  `connect_supervised_relay`) now treat a relay's GOAWAY as a request to rotate, as in the TypeScript SDK. The
  connection keeps serving, and the supervisor moves to a new one make-before-break, through the same rotation that
  replaces a connection before its token expires, with no `reconnecting` status. Before, a GOAWAY ended the connection
  and the supervisor reconnected after its 0.5-10 s backoff. The rotation always takes the replacement, whatever its
  credential. It waits a random share of 1 s (or of a tenth of the GOAWAY's timeout) before dialing, reuses the live
  token while more than 10 s of it is left instead of calling `get_token`, and dials a non-empty New Session URI that
  has the live connection's host. The new keyword `allow_goaway_host_change` lets the URI name another host, which
  gets a token from `get_token`; an endpoint's own `jwt` goes only to a URI with the same host and path. A namespace
  the relay stops soliciting after the GOAWAY, while the connection still serves, is still a lost root.
  Repeated GOAWAYs from replacements that landed on the draining relay again are paced with the reconnection backoff
  from the third. The primitives still end with `GOAWAY`. In the same drain test as the TypeScript SDK's
  (`scripts/probe_goaway_drain.py`), nothing was lost and the longest gap between objects was 24-38 ms in 4 runs.
  Nothing to change in an application.
- `caprid-moq-core`: `MoqtPublishSessionConfig` takes `serves_after_goaway`. With it, a namespace whose announce
  carrier ends after a GOAWAY is reported through `on_announce_ended`, for an application that keeps the session
  serving after the GOAWAY. Without it, nothing changes.
- **Breaking**, `caprid-relay`: a publisher whose token grants no publishing fails at once (#489). The relay never
  solicits a namespace from a session whose token has a `get` claim and no `put` claim, and sends no refusal either,
  so such a publisher used to look like a healthy one with no viewers: `announced` never settled, and each write
  raised `WRITE_TIMEOUT` after its 10 s deadline. Now, when the connection's token is a JWT with a `get` claim and no
  `put` claim, `announced` raises `NAMESPACE_NOT_SOLICITED` at once, in phase `connection`, and a write or
  `open_group` that would wait for demand raises `NAMESPACE_NOT_SOLICITED` at once, in phase `waiting-for-demand`. The
  message names the token's missing publish grant. This covers `connect_relay_publisher`, publications on
  `connect_relay`, and every generation of `connect_supervised_publisher` and `connect_supervised_relay`, each checked
  with its own token. Connecting and `register_track` still succeed, the connection and its tracks stay open, and a
  supervisor does not reconnect for such a generation; its next rotation, at the credential's expiry or on `rotate()`,
  calls `get_token` again. A rotation on a relay's GOAWAY reuses the live token while more than 10 s of it is left, so
  it does not. The SDK reads the `put` and `get` claims without verifying them, only for this check, and skips it for
  anything else: a token with neither claim, a `put` of any kind other than an empty list (`""` grants everything
  under the root), a token that is not a JWT, and no token at all. It does not match `put` prefixes, so a `put` that
  grants another namespace still raises `NAMESPACE_NOT_SOLICITED` at the write deadline. Code that matched
  `WRITE_TIMEOUT` for this case now sees `NAMESPACE_NOT_SOLICITED`: connect with a token whose `put` claim covers the
  namespace.
- **Breaking**, `caprid-relay`: `ReplaceableTrack` raises `ValueError` for a `demand_wait` above 2147483.647 seconds or
  one that is infinite, such as `float("inf")` (#498). It used to accept both. This is the bound every SDK deadline
  takes, and the TypeScript SDK's `demandWaitMs` has the same one. To wait as long as possible for a replacement's
  first subscription, pass `2147483.647`, about 24.8 days; to not wait at all, pass `0`.
- `caprid-relay`: `FrameWriter` raises `TypeError` when `stale` is given and is not callable, as the TypeScript SDK
  does (#498). It used to accept it and fail at the first frame it checked. `ReplaceableTrack` raises `TypeError` for
  any `writer_options` that are not a mapping. A falsy one, such as `""`, used to be taken as no options.
- `caprid-relay` and `caprid-moq-media`: a number check that is given an `int` too large for a float, such as `10**400`,
  raises `ValueError` as the out-of-range number it is, not `OverflowError` (#583). This covers `drain` on
  `SwitchableSubscription.switch_to` and on a supervised `want`; `initial_delay` and `max_delay` of a
  `SupervisionBackoff`, given as `reconnect` or `retry`; `keep` on `create_diagnostics`; `interval` and
  `batch_interval` on `publish_cmcd`; the times and durations that `BroadcastClock`, `SourceTimeline` and
  `PlayoutClock` take; and `position_us` on `Transcript.cut`. `Diagnostics.events` compares such a `seq` with the
  sequence numbers as it does any other, so `10**400` returns no events where it used to raise `OverflowError`. Nothing
  else changes: each check refuses NaN and infinity as before.
- **Breaking**, `caprid-relay`: client diagnostics name the transport `framing`, not `carrier`, on the `link` and
  `dial` events and in the `link` section, as in the TypeScript SDK (#382). A collector, dashboard or
  `follow_diagnostics` reader that reads `carrier` from 0.6.0 clients has to read `framing` from this release on; while
  both versions report, read `framing` and fall back to `carrier`. The `link` section now holds `framing` and `relay`
  only while the status is `live`, and they are the connection serving then (#381). Before, it kept the last
  connection's values while reconnecting and after closing.
- `caprid-relay`: every connection says which transport it runs on, as a read-only `framing` typed `Framing`
  (`"webtransport"`, `"native-quic"` or `"websocket"`), which `caprid_relay` now exports (#381). On `RelayPublisher`,
  `RelaySubscriber` and `RelaySession` it is the transport factory's `framing` once the transport is ready, fixed for
  the connection's life: `"native-quic"` with the default factory, and `"webtransport"` for a `ConnectingTransport`
  that leaves it out. On `SupervisedPublisher`, `SupervisedSubscriber` and `SupervisedRelay` it is the current
  connection's, `None` while none is up. It holds the new connection's value by the time `on_status("live")` runs,
  and changes on a rotation, with `generation`, before `on_generation` runs. The first `on_status("live")` comes
  before the connect call returns, so read the first value from the returned handle.
- `caprid-moq-core`: the core contains every application callback it calls, so one that raises ends nothing and is never
  mistaken for something the peer did (#575). This covers the handlers of `subscribe`, `fetch`, `track_status` and
  `subscribe_namespace`, the session callbacks, the publish session callbacks, and the handlers an integration gives to
  `subscriber.track_source`, which reach the core unchanged. Before, an exception from `on_object` or `on_subgroup_end`
  was reported as `on_subgroup_reset` carrying the application's own error, and the rest of that subgroup was dropped;
  an exception from `on_entry` or `on_end` was reported as a fetch `on_reset` in the same way. An exception from a
  control-message handler such as `on_ok`, `on_done` or `on_goaway` cancelled the request on the wire with nothing
  logged, and no later callback for it ran. A raised `MoqtProtocolError` closed the session with `PROTOCOL_VIOLATION`.
  An exception from a session or publish session callback could stop the work in progress: a raising `on_subscribe` left
  a subscription accepted but never bound; a raising `on_ready` stopped the session reading its control stream, so a
  later GOAWAY on it was lost; and a raising callback during teardown stopped the teardown before the rest of the
  pending requests and `on_closed` heard of it. The core now logs the exception with its traceback on the `moq_core`
  logger, at error level, and carries on delivering, to that callback and to the others. It contains `Exception` only,
  so a cancellation still propagates. An exception that the subscription from `subscribe`, `subscribe_switchable` or a
  supervised `want` contains (#510) never reaches the core, so it is still logged once, on the `caprid_relay` logger.
  This is a behaviour change for an application that raised on purpose. To end a subscription or fetch from a handler,
  call its `cancel()`. To close the session, call `close()` or `destroy()`. A `destroy()` whose `on_closed` raises no
  longer raises itself.
- `caprid-relay`: a frame writer's diagnostics count an input gap only while the relay wants the track, as in the
  TypeScript SDK. A frame handed over without demand is not measured, and the end of demand forgets the latest media
  time, so a simulcast layer the encoder idled while nobody subscribed no longer reports its idle minutes as an
  `input-gap` when a viewer wants it again. With diagnostics, the writer watches demand under frame grouping too.
  Nothing to change in an application.
- `caprid-moq-core`: a subscribe session fails when the peer stops or resets the session's control stream (#577).
  This is the subscribe-side twin of the #508 fix below. `MoqtSession` used to notice a stopped control stream only
  when the whole transport closed. Until then the session stayed live, its subscriptions waited on a dead session,
  and `on_closed` did not fire. When the transport then closed cleanly, the session reported a clean close. The
  session now closes the transport with `INTERNAL_ERROR` (0x1) and calls `on_closed` with the stream's error as
  soon as the stop arrives, as the TypeScript subscribe session does. A request still waiting for its first
  response fails with the session. A `caprid-relay` subscriber reports it as `TRANSPORT_ERROR` in phase
  `connection`, and so does a `connect_relay` session, whose one control stream the subscribe session owns. A
  control stream that fails because the session itself ended is not a stop: the session still reports the
  transport's own closure, so a relay's close code such as `UNAUTHORIZED` at credential expiry is reported as
  before, and a local `close()` is still a clean close. Nothing to change in an application.
- `caprid-moq-core`: a publish session fails when the peer stops or resets the session's control stream (#508).
  Draft-22 §6.3 keeps a control stream open for the session's lifetime, so a peer that stops it has ended the
  session. `MoqtPublishSession` used to notice only when the whole transport closed. Until then the session stayed
  live, a publisher kept opening streams and writing objects that went nowhere, and `on_closed` did not fire. When
  the transport then closed cleanly, the session reported a clean close. The session now closes the transport with
  `INTERNAL_ERROR` (0x1) and calls `on_closed` with the stream's error as soon as the stop arrives, as the
  TypeScript publish session does. A `caprid-relay` publisher reports it as `TRANSPORT_ERROR` in phase
  `connection`. A control stream that fails because the session itself ended is not a stop: the session still
  reports the transport's own closure, so a relay's close code such as `UNAUTHORIZED` at credential expiry is
  reported as before. Nothing to change in an application.
- `caprid-moq-core` and `caprid-relay`: an object whose status is not normal can no longer carry properties, in
  either direction (#514). MOQT draft-22 §11.1.2 allows properties only on an object with status Normal, and requires
  an endpoint that receives them on any other object to close the session.
  - Receiving: a subgroup object with an end-of-group or end-of-track status and a non-empty Properties block now
    closes the session with `PROTOCOL_VIOLATION`. The SDK used to deliver it to `on_object` with the properties
    attached. A conforming peer never sends one, and moq-relay does not.
  - Sending: a group writer's `write`, `write_text` and `write_json` raise `ValueError` when called with an empty
    payload, a `status` of `end-of-group` or `end-of-track`, and a non-empty `properties` list. This is a behaviour
    change: the call used to succeed and send an object that a conforming receiver answers by closing the session.
    Nothing is written and the group stays open, so drop `properties` from the marker and write again. A status
    passed with a payload was never sent and still is not, so that object keeps its properties.
  - The core subgroup writer's `write_object` rejects the same object with a `MoqtProtocolError`, for a caller that
    writes through `caprid-moq-core` directly.
- `caprid-moq-media`: the frame sequencer resyncs forward through a wait for a missing video frame (#511). When a
  gap inside a group, or a next group that started without its keyframe, coincided with a clock anchored on a
  backlog, the sequencer used to wait out the gap deadline even though a newer keyframe was more than the target
  latency ahead of the position. The keyframe then went out marked `gap`, `stats.resyncs` did not count it, the
  clock was not reset, and the backlog stayed as added latency for the rest of the stream. An audio track on the
  same clock hid this, so it showed on video-only streams and while audio was silent. The sequencer now passes
  over the group it was waiting on, resets the clock and delivers the keyframe marked `resync`, as it already did
  with no gap in the way. Nothing to change in an application.
- `caprid-relay` requires `aioquic>=1.7.1,<1.10`, in place of `>=1.3,<1.4` (#569). aioquic 1.9 needs
  `cryptography` 48 or later; 1.7.1 to 1.8.0 take 43. A project that pins aioquic below 1.7.1 has to lift that pin.
  A `QuicConfiguration` passed to `connect_quic` must be built with keyword arguments, which aioquic 1.8.0 requires.
  What changes with the newer aioquic:
  - aioquic 1.7.1 sends a FIN that did not fit in the packet being built, so the adapter's retry for a dropped FIN
    is gone.
  - aioquic 1.7.0 no longer keeps the ID of every finished stream, so a long-lived publisher's connection no longer
    grows by about 28 bytes for each group it has sent.
  - aioquic now returns stream credit only as the peer's streams finish, and starts at 128 with no option. The
    connection grants the relay 1000 unidirectional streams at once instead, as `@caprid/relay-quic` does, so a
    subscriber whose uplink stalls for a moment does not stall a track that takes a stream per object.
  - A peer that selects no application protocol, or one that was not offered, still fails the dial with
    `TRANSPORT_ERROR`. aioquic now refuses that handshake itself, so the message reads
    `QUIC connection terminated: No common ALPN protocols (code 0x178)`.
  - aioquic encrypts and decrypts packets through `cryptography` instead of its own C extension. Receiving costs
    about a fifth more CPU for each MB: roughly 30 MB/s on an idle core, where aioquic 1.3 reached roughly 40. Media
    bitrates are far below both.

  Nothing to change in an application that leaves aioquic to the package.
- `caprid-relay`: a subscription callback that raises no longer ends or damages the subscription (#510). An
  exception from `on_object` or `on_subgroup_end` used to be reported as `on_subgroup_reset`, carrying the
  application's own error, and the rest of that subgroup was dropped. An exception from a handler such as
  `on_publisher_done`, `on_goaway` or `on_subscribed` used to cancel the subscription on the wire with nothing
  logged: no later callback ran and `ended` never settled. A handler that raised `MoqtProtocolError` closed the
  connection. The SDK now logs the exception with its traceback on the `caprid_relay` logger, at error level, and
  keeps delivering to every handler. This covers `subscribe`, `subscribe_switchable` and a supervised subscriber's
  `want`. Handlers given to `subscriber.track_source.subscribe` are contained by the core instead (#575). Nothing
  to change in an application.
- `caprid-moq-core`: an incoming SUBSCRIBE_TRACKS (0x51) request is refused with REQUEST_ERROR `NOT_SUPPORTED`, as
  every other request the SDK does not serve already is (#513). It used to close the whole session as an unknown
  message type. No released moq-relay sends this request, but the relay's main branch does when someone lists a
  peer's tracks, so a publisher on an older SDK would lose its connection there. A malformed SUBSCRIBE_TRACKS is
  still a protocol violation. Nothing to change in an application.

## 0.6.0

- `caprid_relay.diagnostics`, a new module: client diagnostics, as in the TypeScript SDK's `@caprid/relay/diagnostics`
  (#435). `create_diagnostics()` records events, each with a sequence number, holding the last 10 minutes, and stats
  sections read at each snapshot. It records a `start` event first (the SDK's version, `app` and `build` from
  `create_diagnostics(app=DiagnosticsApp(name, build))`, and the interpreter: `python`, `implementation`, `platform`)
  and holds it for its life. `publish_diagnostics(diagnostics, publisher)` publishes them on `diag.events` and
  `diag.stats` of a publication of the client's own, by convention `<account>/diag/<app>/<group>/<client>`, sending
  nothing while nobody subscribes and replaying what it holds each time the relay subscribes.
  `follow_diagnostics(subscriber, namespace, FollowDiagnosticsHandlers(...))` reads them, each event once. Both tracks
  have a publisher priority behind media (224 and 240, `events_priority` and `stats_priority`), and a snapshot that
  cannot go out within two stats intervals is dropped. The wire is the TypeScript SDK's, field for field, so one
  collector reads both; `spec/vectors/diagnostics.json` holds the cases both suites check. Durations are in seconds
  (`keep`, `stats_interval`). There is no `watch_page` (no browser) or `watch_audio_input` (no audio player input).
  Nothing to change in an application.
- `caprid-relay`: a `diagnostics` option on `connect_supervised_publisher`, `connect_supervised_subscriber`,
  `connect_supervised_relay`, `FrameWriter` and `FrameReader` reports into a recorder, as in the TypeScript SDK (#435):
  connection status with the carrier and the relay's host, a `dial` event per connection attempt (carrier, relay host,
  milliseconds, and `ok`, `timeout`, `refused` or `error`), generations, a `publication` event per root, every want's
  subscribe (namespace and track), first object, publisher done, restart (with `behindMs` for a catch-up), move (with
  `firstObjectMs`) and error, and the `link` and `wants` sections. A frame writer reports a `send` section (objects,
  bytes, groups, backlog, outcomes, slow writes, keyframe requests, input gaps) and `input-gap` events; a frame reader a
  `receive` section (objects, bytes, arrival gaps, reordering, the delay spread, the sequencer's counters) and
  `arrival-gap` events. While a connection is live, a `transport` section carries what the aioquic transport's new
  `get_stats()` gives: `rttMs`, `rttVarMs`, `minRttMs`, `sentBytes`, `receivedBytes`, `sentPackets`, `lostPackets`,
  `lostBytes` and `sendRateKbps` (aioquic's pacing rate). Without the option nothing changes.
- `caprid_relay.diagnostics`: `publish_cmcd(diagnostics, publisher, ...)` publishes CMCD v2 (CTA-5004-B) records on a
  third track, `diag.cmcd`, as the TypeScript SDK's `publishCmcd` does, byte for byte (#435): one record per remote
  media track at each trigger (`t`, `ps`, `e`, `b`), `cid` the track's broadcast path and name, each group an MSF
  Event Timeline array, nothing sent without demand. It derives `sta`, `br`, `mtp`, `dfa`, `bs`, `bsa`, `bsd`,
  `bsda`, `ec` and `msd` from what the recorder holds; `bl`, `tbl`, audio starvation and `bg` follow only an `audio` or
  `page` section the application records, since Python has no audio player or page. The application adds keys per
  track with `keys`. Durations are in seconds (`interval`, `batch_interval`). `follow_diagnostics` takes
  `FollowDiagnosticsHandlers(on_cmcd=...)`, and `DIAGNOSTICS_TRACKS.cmcd` names the track.
  `spec/vectors/cmcd.json` holds cases both suites check. Nothing to change in an application.
- `caprid-relay`: a want's `on_subscribed` also gets the track the subscription was made on, as a third argument, when
  the callback takes one; a two-argument callback is called as before. A frame reader on a want names what it reads in
  its `receive` section (`namespace`, `track`) and how long since its latest object (`sinceObjectMs`). A `link` or
  `want` event with an error carries its `code`. Nothing to change in an application.

## 0.5.0

- `caprid-relay`: `connect_supervised_relay(url, ...)` supervises one connection that publishes and subscribes, as in
  the TypeScript SDK (#529). It takes `connect_relay`'s options plus `reconnect`, `rotate_before`, `on_generation` and
  `on_status`, and returns a `SupervisedRelay`. A `SupervisedRelay` has the supervised subscriber's `want`, `unwant`,
  `catch_up` and `publishing_roots`, plus `generation`, `rotate()` and an awaitable `close()`. Its `publish(root)`
  returns a `SupervisedPublication` with `root`, `namespace`, `register_track` and `close`, whose track writers
  outlive the connections. Each connection is one generation, and it serves every root as the root followed by that
  generation's field, so a reconnect or rotation moves every root, track and want together. If the relay stops
  soliciting a root, the supervisor replaces the whole connection. `publishing_roots` never reports the supervised
  relay's own roots. `on_generation` receives the generation field itself, where TypeScript passes `{ generation }`.
  On ord.relay.mux.global, two peers each published two roots, followed the other's roots and wanted the other's
  tracks with `generations=True`, and one peer rotated halfway. They passed all eight checks of
  `mise run python:probe:supervised-relay` in 3 of 3 runs.
- `caprid-relay`: the supervised publisher and subscriber now run on one supervision loop, which the supervised relay
  shares, as in the TypeScript SDK. Their API is unchanged. Some timing at the edges changed. `close()` and a
  cancellation now retire every track and close the open connections in the same turn, and a supervised subscriber's
  `close()` reports `closed` before it returns. A write between connections raises `RECONNECTING` with the message
  "The supervisor is between connections". Applications need no change.
- `caprid-relay`: `connect_relay(url, ...)` opens one connection that publishes and subscribes, as in the TypeScript
  SDK (#525). It takes `connect_relay_subscriber`'s options and returns a `RelaySession`. A `RelaySession` has every
  `RelaySubscriber` method and property and an awaitable `close()`. Its `publish(namespace)` announces a namespace and
  returns a `RelayPublication` with `register_track`, `announced`, `closed` and `close`. A connection announces any
  number of namespaces with one token. A namespace the relay stops soliciting ends only its publication, with
  `NAMESPACE_ENDED`. The relay does not route a connection's own announcements back to it. Its discovery leaves them
  out, and the relay refuses a subscribe to one of the connection's own tracks. The connection does not declare MoQ
  Active Count, so its `namespace_events` loads by the timing rules. No deployed moq-relay declares that option, so a
  subscriber connection's discovery loads the same way today. A `RelaySession` is not a `RelaySubscriber` instance,
  because its `close()` is a coroutine. `connect_relay_publisher` and `connect_relay_subscriber` behave as before. On
  ord.relay.mux.global, two peers each opened one connection, announced two namespaces and subscribed to the other's
  two tracks. All four tracks delivered 30 of 30 objects in 3 of 3 runs (`mise run python:probe:relay-session`).
- `caprid-moq-core`: `create_moqt_duplex_session(transport, config)` runs the subscribe and publish drivers on one
  transport. `MoqtPublishSession` announces several namespaces. `announce()` now adds a namespace instead of
  replacing the one announced, `withdraw(namespace)` sends NAMESPACE_DONE, and `is_solicited(namespace)` reports
  whether a solicitation covers one namespace. The session announces each namespace once a track in it is registered.
  `on_announced` runs once per namespace, `AnnounceEnded` carries the `namespace` it lost, and `TrackBinding` and
  `SubscribeFailed` carry `track_namespace`. Code that builds them itself must pass it. Code that called `announce()`
  twice to move to another namespace must `withdraw()` the first. Both drivers' configs take `peer_request_ids`, the
  set of the peer's request IDs that two drivers on one transport share.
- `caprid-moq-core`: after a session's `on_closed`, none of its callbacks run, as in the TypeScript SDK (#530). A
  subscribe session that has ended starts no request, and at its end it stops every request stream and data stream it
  was reading, so a fetch reports no entry and a namespace subscription no end after `on_closed`. A request that is
  over finishes or resets its stream: a fetch FINs its side once the peer's FIN or a REQUEST_ERROR completes it, and a
  request that fails resets it. A publish session that is closing refuses SUBSCRIBE, TRACK_STATUS and
  SUBSCRIBE_NAMESPACE with `GOING_AWAY`, and from `close()` to `on_closed` reports only ends (`on_subscribe_end`, an
  `on_track_binding` with no alias). At its end it resets every data stream the application has not closed and every
  response but an announce carrier whose FIN the transport has not taken yet. Nothing to change in an application.
- `caprid-relay`: a supervised subscriber's rotation no longer holds the old connection open for the 10 s overlap
  when a want's track has delivered nothing, such as an interrupt or transcript track before its first object, as in
  the TypeScript SDK (#524). Such a want now moves when the replacement's SUBSCRIBE is accepted. On ord the old
  connection closed 10.1 to 10.3 s after `rotate()` before, in 12 of 12 rotations, and 0.13 to 0.18 s after (median
  0.15 s, 12 rotations). Nothing to change in an application.
- `caprid-relay`: a supervised subscriber's rotation no longer holds the old connection open for the 10 s overlap
  when the old connection delivers every object first, as in the TypeScript SDK (#430). A want whose target is
  unchanged now cuts over at the replacement's first object, not at the first object the old subscription had not
  delivered. Both connections receive each object within a fraction of a millisecond, so the old rule could wait out the whole overlap, and did whenever the track sent nothing new during it. Objects are still delivered once
  each, and a subgroup end the old subscription reported is not reported again. On ord, with one want on a track
  written every 100 ms, the old connection closed about 10 s after `rotate()` in 5 of 24 rotations before (over 1 s in
  8), and 0.18 to 0.28 s after in all 72 (median 0.19 s). Nothing to change in an
  application.
- `caprid-relay`: `SupervisedSubscriber.publishing_roots(prefix, PublishingRootsHandlers(on_changed=..., on_error=...))`
  reports the roots that are publishing now under a prefix, across reconnects and the subscriber's own rotations, as in
  the TypeScript SDK (#422). Publishing means announced, not necessarily sending objects. Each namespace one field below
  the prefix is a root (`PublishingRoot`: `id`, `namespace`), and one a field below a root is read as that root's
  generation, so a supervised publisher's rotations and reconnects report nothing. The first `on_changed` is the load
  (`PublishingRootsChange.initial` true, every root publishing in `added`, possibly none), and `PublishingRoots.loaded`
  tells "no root here" from "not loaded yet". After a reconnect or rotation the view reports only the roots added
  or removed meanwhile. New roots come in one call at the load. A root the new discovery misses is removed in a later
  call, once the new discovery has shown it nothing for 0.1 s, so a snapshot taken inside a publisher rotation's gap
  reports nothing (#427). An application can build a room roster with no roster server.
  `SupervisedSubscriber.close()` also closes every publishing-roots view, without calling its handlers.
- `caprid-relay`: a supervised subscriber connection now opens one namespace request per prefix tree and shares it
  between every want that follows generations, every want waiting for its namespace to be announced again, and every
  publishing-roots view. A want under another want's root or a view's prefix no longer fails with `PREFIX_OVERLAP`, and
  a view refused on its prefix leaves the wants under it alone. A want waiting on a fixed namespace is still woken by
  its announcement when a followed root or a publishing-roots view covers the namespace; before, a followed root
  closed its watch and the want waited out the whole backoff. Nothing to change in an application.
- `caprid-relay`: `namespace_events` yields `NamespaceEvent(type="loaded")` once, after the namespaces already announced
  when the relay accepted the request. Without MoQ Active Count it is an estimate: REQUEST_OK, then `SNAPSHOT_QUIET`
  (0.05 s) with no entry, and never later than `SNAPSHOT_LIMIT` (1 s) after REQUEST_OK; both are exported. `loaded`
  takes no `capacity`, so a snapshot that fills the queue still loads. **Breaking (types):**
  `NamespaceEvent.namespace` is now `tuple[str, ...] | None`, `None` for `loaded`; check `event.type` before reading
  it.
- `caprid-relay`: a namespace request whose stream fails no longer yields `unannounced` for every namespace before its
  error, which made a lost connection read as everyone leaving. Every error ending still means every namespace is
  withdrawn, and a clean end still yields `unannounced` for each one first.
- `caprid-moq-core`: MoQ Active Count (draft-lcurley-moq-active-count): `SETUP_OPTION.ACTIVE_COUNT`,
  `PARAMETER_TYPE.ACTIVE_COUNT` and `MessageParameters.active_count` (decoded only on REQUEST_OK). A session that
  declared the option and whose peer declared it too passes the count to `NamespaceSubscriptionHandlers.on_ok` and calls
  the new `on_synced()` after the counted NAMESPACE messages; the session closes with PROTOCOL_VIOLATION when the peer
  breaks the extension's rules. `caprid-relay`'s subscriber connection declares it. No deployed moq-relay does, so
  nothing changes against them. **Breaking:** `on_ok` now takes `active_count: int | None`, and `on_namespace_done`
  takes a second argument, `request_ended`, true for the withdrawals the session reports itself when a request ends;
  update handlers passed to `MoqtSession.subscribe_namespace`.

## 0.4.0

- `caprid-relay`: `SupervisedSubscriber.catch_up(key)` replaces a want's accepted subscription at the live edge,
  break-before-make, when it delivers too late to use (#447), as in the TypeScript SDK. The relay drops what it still
  held queued for the cancelled subscription, `on_restarted` reports the new reason `"catch-up"`, and the replacement
  opens at once when the cancelled one had moved past its first group, otherwise after the `retry` backoff. Code that
  matches every `RestartReason` gains a case.
- `caprid-relay`: `caprid_relay.media.LatestValueReader(on_value, *, late=None, on_catch_up=None)` reads a latest-wins
  track such as telemetry or a control (#447), as in the TypeScript SDK. Pass its `subscription_handlers()` or
  `want_handlers()`; it drops values older than the newest it judged and those the `late` predicate rejects, calls
  `on_catch_up` once per run of late values (usually `subscriber.catch_up(key)`), and counts them in `stats`
  (`LatestValueStats`). It replaces a hand-written "newest group applied" marker.
- `caprid-moq-core`: a FETCH is removed from its session once its data stream has ended (`on_end`) or reset (`on_reset`)
  and its response has arrived (#419), as in the TypeScript SDK. Before, only a REQUEST_ERROR or `cancel()` removed it,
  so its handlers, and every payload they had collected, stayed in memory for the session's life. No API change.
- Voice bot example: the bot publishes through `connect_supervised_publisher` (#442), so a lost connection no longer
  ends it. It reconnects as a new generation under `<namespace>/bot` and answers the next utterance; the voice bot
  page follows it. `run_bot` takes the `SupervisedPublisher` and no longer takes `bot_namespace`, and `bot_catalog()`
  takes no namespace. Its tracks name none, so they are in whichever generation's namespace serves the catalog. The
  README adds an install without mise and a note for scripted talkers.
- `caprid-relay`: a `FrameWriter` on a supervised publisher's track asks for a keyframe (`on_keyframe_needed`) when a
  rotation moves the track to the new generation (#444), as in the TypeScript SDK. Before, it waited for the
  encoder's next scheduled keyframe. The open group still finishes on the old generation.
- `caprid-moq-media`: the frame sequencer counts a frame dropped for arriving behind what was already delivered or
  passed over in the new `stats.behind`, no longer in `stats.late` (#431), as in the TypeScript SDK. `late` keeps the
  frames too late against the clock's position and those dropped past the held bound. A reader that reported `late`
  as one number adds `behind` to keep the old total.
- `caprid-relay`: under frame grouping the frame writer no longer drops the oldest frame once 25 wait; the backlog has
  no default bound. Those drops were all of a no-limit voice talker's loss in uplink outages of 2 s or more (A-14).
  Pass `max_backlog=25` for the old behavior. Keyframe grouping keeps its default of 8.
- `caprid-relay`: a supervised subscriber's want follows a restarted publisher sooner, and no longer loops on a finished
  track (`connect_supervised_subscriber().want()`; no API change). Measured through relay.mux.global (moq-relay 0.17.9), relay-sdks #402:
  - A want on a fixed namespace that waits out its backoff watches the namespace (SUBSCRIBE_NAMESPACE) and
    subscribes as soon as it is announced again: 60-145 ms after the new publisher announced, where the grown backoff
    took 1.6-7.2 s. The backoff stays as the fallback. After PUBLISH_DONE `TRACK_ENDED` only an announcement after a
    withdrawal wakes it, since the namespace may still be announced for the publisher that ended the track.
  - A status object (the end-of-track marker a relay sends after replaying a finished track's last group) no longer
    counts as progress. Before, it reset the backoff, so a want whose publisher ended a track but stayed connected
    re-subscribed about three times a second, receiving the track's last object again each time.
  - A plain subscription is unchanged: it reports the done (`on_publisher_done`) and never subscribes again.
- Docs only, no code change:
  - The README points at caprid.com's [credentials guide](https://www.caprid.com/docs/guides/credentials/) for
    Client tokens.
  - `SequencedFrame.key` is described as set on a group's first frame; under frame grouping that is every frame only
    when each group holds one.
  - `spec/relay-interop.md` adds two notes on publisher restarts: after a crash, the gap until a want reaches the
    replacement is moq-relay's idle timeout, 10.8-13.1 s through relay.mux.global; and restarting a track under the
    same name with Group IDs from 0 is outside the draft's model on other relays.

## 0.3.0

- `caprid-relay`, `caprid-moq-media`: track replacement for barge-in, as in the TypeScript SDK.
  `caprid_relay.media.ReplaceableTrack(publisher, track=..., catalog_service=..., build_catalog=...)` publishes a track
  whose `replace()` registers `audio-2`, `audio-3`, ..., lists it in the catalog in the old one's place, drops what the
  old track has not sent and closes it; frames written to a replacement wait for the relay's first subscription
  (`demand_wait`, 2 s). `moq_media.find_replacement_track(current, tracks)` finds the replacement in a newer catalog.
- `caprid-relay`, `caprid-moq-core`: `MessageParameters.max_age` (milliseconds, 0 to 2^53-1) is the MoQ Timestamp
  extension's subscriber max age (parameter `0x915C6`, as in the TypeScript SDK): a publisher that honors it skips a
  group once a newer group has superseded it for that long. A session sends it on SUBSCRIBE and REQUEST_UPDATE only to
  a relay whose SETUP declared the extension's `SETUP_OPTION.MAX_AGE` (`0x915C4`), never on FETCH, TRACK_STATUS or
  SUBSCRIBE_NAMESPACE, and leaves it off otherwise: moq-dev main declares it, moq-relay 0.17.x does not.
  `RelaySubscriber.max_age_supported` and `MoqtSession.max_age_supported` report whether the relay did. Nothing changes
  for an application that sets no `max_age`.
- `caprid-relay`: `url` is optional on every connect call: `connect_relay_subscriber`, `connect_relay_publisher`,
  `connect_supervised_subscriber` and `connect_supervised_publisher`. Left out, the connection dials
  `DEFAULT_ENDPOINT` rooted at the token's `root` claim, which it reads without verifying the token: the URL
  `room_endpoint` would build from that root (#374). A quickstart is now `connect_supervised_subscriber(get_token=...)`,
  with namespaces relative to the token's root. `get_token` is then required. A token that is not a JWT, has no string
  `root` claim, or has a root `room_endpoint` refuses raises `TypeError` or `ValueError` before the transport is used.
  A supervisor keeps the endpoint its first connection dialed for every reconnect and rotation. A call that passes
  `url` is unchanged.
- `caprid-relay`: a token's claims are read only from a JWT payload in unpadded base64url that is strict JSON, as in
  TypeScript. A payload with padding or another character, or with `NaN` or `Infinity`, has no claims, so its
  `expires_at` is `None` instead of its `exp`. The relay refuses such a token anyway.

## 0.2.0

- `caprid-relay`: `room_endpoint(room)` roots `DEFAULT_ENDPOINT`, the hosted Relay `https://relay.mux.global`, so a
  quickstart passes only the token's root. `room_endpoint(endpoint, room)` works as before. Both arguments are now
  positional-only: a call that names them, such as `room_endpoint(endpoint=..., room=...)`, must pass them in order
  instead.
- `caprid-relay`, `caprid-moq-core`: a publisher connection answers the relay's TRACK_STATUS (draft-22 §9.13) for its
  tracks instead of refusing it with `NOT_SUPPORTED`: TRACK_STATUS_OK with the track's properties and, once the track
  has written an object, LARGEST_OBJECT; an unknown or closed track gets `DOES_NOT_EXIST`, as a SUBSCRIBE does.
  moq-relay `main` asks a publisher for a track's status before it subscribes on behalf of another relay, and a track
  whose publisher refuses does not cross two relays there. Nothing changes for an application. In `caprid-moq-core`,
  `RegisteredTrack.object_published(location)` records what a TRACK_STATUS_OK reports as LARGEST_OBJECT, and
  `encode_request_ok` takes `track_properties`.
- `caprid-moq-core`: a REQUEST_UPDATE carrying `FILL_PARAMETERS` is acknowledged instead of ending the subscription
  with `UPDATE_FAILED`, as in TypeScript 0.1.1. The publisher reports no Largest Object, so the fill is always empty
  and no fill fetch stream opens. moq-relay sends no REQUEST_UPDATE, so the relay path is unchanged.

## 0.1.0

- `caprid-relay`: `connect_relay_publisher` and `connect_relay_subscriber` over native QUIC through aioquic,
  and the `caprid_relay.media` frame writer and catalog service.
- `caprid_relay.room_endpoint(endpoint, room)` builds the recommended room-rooted endpoint, the endpoint with the
  token's root appended to its path. It keeps the query and encodes nothing: moq-relay reads the path without
  percent-decoding it, so a field that would need encoding (a space, `%`, `/`, `*`, non-ASCII, `.` or `..`) raises
  `ValueError`, and that room is reached from the bare host.
- `caprid_relay.media.media_track_properties("audio" | "video", ...)` gives a media track a default subgroup delivery
  timeout, so a stall costs stale frames instead of lasting latency: 500 ms for audio, and for video the target
  latency less the keyframe interval, never less than one interval (one interval by default). Pass its result to
  `register_track` beside `loc_track_properties()`; video needs `keyframe_interval_us`. The Video.js streaming example
  uses it. It also sets a default publisher priority (`0x0E`) that puts audio ahead of video, 16 for audio and 96 for
  video, which `publisher_priority` replaces. moq-relay 0.17 passes it to viewers but orders delivery by their
  subscriber priority alone, so it changes no delivery there yet.
- `caprid_relay.media.media_subscribe_parameters("audio" | "video", overrides=None)` gives a viewer's subscription the
  matching subscriber priority, 16 for audio and 96 for video, the one moq-relay 0.17 orders delivery by. Pass it as
  `parameters=` to `subscribe`, `want` or `switch_to`; `overrides` adds other parameters, and its
  `subscriber_priority` replaces the default. The Video.js example's `--verify` viewer uses it.
- `open_group(payload, properties=...)` opens a group with its first object, so that object's delivery timeout counts
  the wait for demand, settling room and the stream; a bare `open_group()` has no object to time. The frame writer
  opens every group this way, so a frame whose open fails reports no `group_id`, and `groups` counts only opens that
  returned a group.
- `moq_media.AUDIO_ONLY_TARGET_LATENCY_US` (500 ms), the same constant as TypeScript's: pass it as
  `PlayoutClock(target_latency_us=AUDIO_ONLY_TARGET_LATENCY_US)` for a broadcast with no video. Without it the clock
  keeps its 2 s default, since no keyframe interval is ever reported, and a frame sequencer waits 2 s of silence
  before it resyncs. The clock's behaviour is unchanged.
- Transcripts: `moq_media.build_transcript_segment` and `parse_transcript_segment` write and read the transcript
  track's segments (`TRANSCRIPT_TRACK`, `"transcript"`): the text of a talker's audio from `from_us`, sent in interim
  and final versions that share a `seq`. `Transcript` keeps a listener's segments, retracts what an interrupt cut at
  the playout position, and gives the lines heard by a position. The voice bot example publishes the text of its
  replies: `Respond` may yield `str` before the audio it is the text of.
- Interrupts: `moq_media.build_interrupt` and `parse_interrupt` write and read the interrupt track's messages
  (`INTERRUPT_TRACK`, `"interrupt"`), which tell a listener to drop audio a talker already sent, up to `until_us`. A
  new parrot voice bot example (`examples/voice_bot`) decodes a browser user's microphone with `OpusDecoder`, answers
  with `OpusEncoder` after a pause, and sends an interrupt when talked over; its `Respond` function is where STT, a
  model and TTS plug in.
- Opus for voice bots: `moq_media.opus.OpusEncoder` and `OpusDecoder` on PyAV's libopus, installed with the `opus`
  extra (`caprid-moq-media[opus]`). The encoder turns s16 PCM into 20 ms packets stamped on the broadcast timeline, in
  runs that `flush()` ends; the decoder returns s16 PCM at the rate you ask for. `moq_media.opus_packet_duration_us`
  reads a packet's duration from its TOC byte. The Video.js streaming example's audio encoder is built on
  `OpusEncoder`.
- `caprid-moq-core` (imported as `moq_core`): the transport-independent MOQT sessions the SDK is built on.
- `ConnectingTransport.framing` accepts `"websocket"`, a factory carrying MOQT on QMux over WebSocket, which sends the
  same SETUP as `"webtransport"`. The package ships no such factory.
- Reading frames in decode order within a latency budget. `moq_media.FrameSequencer(clock, grouping=)` orders one
  track's objects across group streams, waits for a late group only while it can still matter, skips to the next
  keyframe past the deadline, drops late audio, and marks each `gap`, `resync` or `restart` where a decoder resets.
  `caprid_relay.media.FrameReader(sequencer)` drives it from a subscription's or a want's handlers and is iterated for
  frames. The playout clock holds the budget: `target_latency_us`, by default twice the longest recent keyframe
  interval (`report_keyframe_interval`), 2 s before one is known; wall pacing now re-anchors on a late frame only
  beyond it, instead of beyond `max_video_delay_us`. The Video.js streaming example's keyframe interval (`--gop`) now
  defaults to 1 s.
- Frame grouping plays every frame of a group that holds several, one per object, as `open_group()` writes them: the
  sequencer's position is a group and an object, so a group's later objects are no longer dropped as behind its first,
  and an object skipped inside a group is a `gap`. Groups of one frame, as the frame writer sends audio, behave as
  before.
- MOQT draft-22 by default: connections offer `moqt-22`, then `moqt-20` as a fallback, and speak whichever the relay
  selects. The drafts differ on the wire only in the LOCATION_FILTER parameter, which `moq_core` now encodes for the
  negotiated draft: its encoders and decoders that carry message parameters take a trailing `protocol` argument
  (default `moqt-22`), and it exports `MOQT_PROTOCOL_IDS` and `MoqtProtocolId`. `MOQT_PROTOCOL_ID` is now `moqt-22`.
  moq-relay 0.17.0 frames LOCATION_FILTER the draft-20 way on `moqt-22`, so a Next Object filter closes the session
  there; use a relative start of 0.
- `caprid-relay`: `subscriber.subscribe_switchable(namespace, track, handlers)` moves one set of handlers between
  tracks make-before-break. `switch_to(track, parameters=..., until=..., drain=..., cancellation=...)` subscribes to
  the new track while the old one keeps delivering, cuts over on the first object `until` accepts, reports
  `on_switched`, and can keep the old subscription open briefly for groups still in flight. It is how to change a
  track, filter or priority, which `update()` cannot do against moq-relay.
- `caprid-relay`: a supervised want moves make-before-break. A newer generation, or wanting the key again with another
  track or parameters, opens the replacement while the current subscription keeps delivering, and cuts over on the
  first object `until` accepts. `want` gains `until=` and `drain=` (seconds), as on `switch_to`, and `WantHandlers`
  gains `on_switched`, which receives a `WantSwitchedInfo` (`from_namespace`, `from_track`, `to_namespace`,
  `to_track`, `subscribed`). A generation move no longer reports `on_restarted("generation", ...)`; handle
  `on_switched` instead, where decoders reset. Wanting a key again with only `stale_after` changed now swaps it
  without resubscribing. Another namespace or `generations` still replaces the want.
- `caprid-moq-media` (imported as `moq_media`): LOC and MSF format helpers. `build_msf_catalog` leaves `isComplete`
  out, since a live broadcast is not complete (msf-01 §5.1.3), and `build_msf_end_catalog` builds the §11.3 catalog
  that ends a broadcast: `isComplete: true` and no tracks.
- `caprid-moq-media`: one timeline, and a playout clock for audio/video sync. `BroadcastClock` stamps every track in
  microseconds since the Unix epoch, so broadcasts line up with each other (`from_source_us`, a calibrated
  `source_timeline` for a clock with its own origin and rate, and `sample_timeline` for sample counters).
  `PlayoutClock` takes audio reports and answers `due(timestamp_us)` with a `PlayoutDecision` to wait, show, or drop,
  falling back to wall-clock pacing without audio. `build_msf_catalog` puts video and audio in one render group
  (`renderGroup: 1`, msf-01 §5.2.11), and `parse_msf_catalog` returns `render_group`.
- `caprid-moq-media`: `build_msf_catalog` describes any number of video and audio tracks. `media` takes
  `VideoTrackInfo` and `AudioTrackInfo` entries, which gain `render_group` (default 1) and `alt_group` (msf-01
  §5.2.12) for simulcast layers; members of an alternate group must share a role and a render group. `video` and
  `audio` are unchanged. `parse_msf_catalog` returns `alt_group`, and `group_msf_tracks` lists the sets of tracks a
  viewer picks one of. The module-level `moq_media.catalog.MEDIA_RENDER_GROUP` constant is gone; the default is
  `render_group`'s.
- `caprid-moq-media`: format helpers for msf-01's Media Timeline track, which maps media time to wall-clock time.
  `media_timeline_entry` turns a timeline timestamp and a group into a `MediaTimelineEntry`, `build_media_timeline`
  and `parse_media_timeline` write and read a timeline object, and `build_msf_catalog` announces the track through
  `media_timeline=MediaTimelineTrackInfo()` (`packaging` and `role` `mediatimeline`, `depends` on the video and audio
  tracks by default). `parse_msf_catalog` returns `depends` and `mimetype`. `MediaTimeline(max_entries=512)` keeps one
  broadcast's records (oldest dropped) and returns the document to send for each new entry.
- `caprid-relay`: `caprid_relay.media.DocumentService` serves a state-shaped track whose document the application
  replaces, such as the media timeline: the latest document on every relay subscription and on every `update()` while
  the relay is subscribed. The Video.js streaming example publishes the media timeline with it, and `--verify` checks
  the records against the video received.
- `caprid-relay`: `caprid_relay.media.FrameWriter` drops rather than queues, and says when it needs a keyframe.
  Concurrent `write()` calls are now served one at a time in call order, and the frames waiting are a backlog of at
  most `max_backlog` (default 8, or 25 with `grouping="frame"`; `writer.backlog` counts them). A frame arriving at a
  full backlog drops the backlog and the group in progress under keyframe grouping, and the oldest waiting frame under
  frame grouping; such frames report the new `dropped` outcome. Every relay demand change now resets the open group
  before the next frame. `writer.keyframe_needed` and the `on_keyframe_needed` callback say when the next frame must
  be a keyframe, so an encoder can force one. The writer watches demand from its creation, so create it with an event
  loop running; `close()` reports waiting frames as `dropped`. A caller that awaits each write sees no difference
  beyond the demand-change reset.
- `caprid-moq-media`: capture times on one epoch, and a Timescale-aware reader. Source timelines take a settable
  `capture_latency_us`, subtracted from every timestamp, for the input delay no device reports. `loc_timestamp_us`
  reads an object's LOC Timestamp in microseconds, applying the object's or the track's Timescale.
- `caprid-relay`: `RelaySubscriber.namespace_events(prefix, capacity=..., cancellation=...)` discovers which namespaces
  under a prefix are announced, as a bounded iterator of `NamespaceEvent`s (`announced` / `unannounced`). The
  subscriber's SETUP now sends the MoQ Solicit option, so the relay advertises namespaces only on that request.
- `caprid-moq-core`: `MoqtSession.subscribe_namespace` (SUBSCRIBE_NAMESPACE with NAMESPACE / NAMESPACE_DONE) and
  `SETUP_OPTION.SOLICIT`.
- `caprid-relay`: opt-in supervised connections, as in the TypeScript SDK. `connect_supervised_publisher` reconnects
  with backoff, serving the root namespace plus a fresh generation field per connection, and rebinds the same track
  writers to every generation; a write between generations raises the new `RECONNECTING` code and is never replayed.
  `connect_supervised_subscriber` keeps tracks subscribed through `want(key, namespace, track, WantHandlers(...))`: it
  retries the announce race, resubscribes after a done, a rejection or a stale track, moves to replacement
  connections, follows a supervised publisher's newest generation through discovery, and reports `on_restarted`. The
  primitives are unchanged. The examples' shared `announce_race.py` is retired: the demo, the Video.js example's
  `--verify` viewer and the live smoke test subscribe through `want`.
- `caprid-relay`: sessions end at the token's expiry, and the supervisors now rotate before it, as in the TypeScript
  SDK. `get_token` may return a `RelayCredential` (`token`, an aware `expires_at`); every connection exposes
  `expires_at`, from that or the JWT's `exp` claim. Both supervisors take `rotate_before` (seconds, default 60) and
  `rotate()`, and replace their connection make-before-break: the publisher moves each track to the next generation
  once it has demand there, and every want moves its subscription to the new connection as a move does. A want whose
  target is unchanged cuts over on the first object the old subscription did not deliver, with no callback, so nothing
  is lost or repeated.
