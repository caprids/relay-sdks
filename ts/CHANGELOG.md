# Changelog

The TypeScript packages release together at one version: `@caprid/relay`, `@caprid/moq-core`, `@caprid/moq-media`,
`@caprid/moq-mediabunny`, `@caprid/relay-quic` and its platform packages, `@caprid/relay-websocket`, and `@caprid/relay-browser`. Before 1.0, a minor version can break the API;
each section says what changed and what to do about it. How to cut a release is in
[docs/releasing.md](../docs/releasing.md).

## Unreleased

## 0.12.1

- `@caprid/relay`: after `TRACK_ENDED`, a want with `generations: true` waits for a newer generation
  instead of replaying the cached last group. Trailing streams can deliver objects for up to one
  second between `onPublisherDone` and `onRestarted`. If the relay rejects the newer generation's
  subscription for now, the want normally waits for its retry delay instead of retrying at once. Generations are ordered
  by start time, so a replacement publisher whose clock is behind the finished one's is skipped ([#710](https://github.com/muxinc/relay-sdks/issues/710)).
- `@caprid/relay`: when several `next()` calls wait on one `demandChanges()` iterator of a supervised publisher's
  track, each demand change now resolves one of them in order, and closing the track ends them all. Previously only
  the latest call resolved, and the earlier ones waited forever. A `for await` loop was never affected
  ([#714](https://github.com/muxinc/relay-sdks/issues/714)).
- `@caprid/relay`: `write()` and `replace()` on a closed `ReplaceableTrack` now reject with a `RelayError` whose
  `code` is `CLOSED`, like every other closed writer. They used to reject with a plain `Error`
  ([#715](https://github.com/muxinc/relay-sdks/issues/715)).
- `@caprid/relay-websocket`: streams that arrived in full just before the session closed can now still be read, in order, from
  the transport's incoming streams, which end only after the last one. Previously, those not yet read were
  dropped. The package now bundles a patched `@moq/qmux` 0.4.0, so your application needs no patch of its own
  ([#713](https://github.com/muxinc/relay-sdks/issues/713)).
- `@caprid/moq-media`: the microphone audio processor no longer loses samples when the browser renders audio in blocks
  larger than 128 frames. If the block size changes while it runs, it can add a short silence, and it reports the
  added delay at once ([#716](https://github.com/muxinc/relay-sdks/issues/716)).
- `@caprid/relay`: `writeJSON`, and `writeValue` on a `jsonCodec` track, now throw a `TypeError` for `NaN`, `Infinity`,
  a `Map` or a `Set` anywhere in the value. **Calls that silently lost data now throw**: these used to publish `null`
  for the number and an object without the entries, usually `{}`, for the `Map` or `Set`, which a reader could not tell
  from real data. The error says where the value is, such as `NaN at readings[3].tempC`, and the writer stays usable.
  The writers reject their promise; a document service or `publishPresence` on a `jsonCodec` track throws from the call
  itself, including `update()`, so catch it there if you call it from a timer. What to check: send `null` yourself where
  a number can be missing. Convert a `Map` with string keys with `Object.fromEntries(map)`, any other `Map` with
  `[...map]`, and a `Set` with `[...set]`. A `Date`, or any other value with a `toJSON` method, is still written as what
  `toJSON` returns, which is checked the same way. The bytes sent for other values do not change
  ([#648](https://github.com/muxinc/relay-sdks/issues/648)).
- `@caprid/moq-media`: `createAudioPlayer` and `createAudioProcessor` work in apps bundled for `es2020`, which
  includes Vite 5's default target. The bundler rewrote their worklet code to call a helper that does not exist in the
  worklet, so the player was silent and the processor passed nothing on
  ([#456](https://github.com/muxinc/relay-sdks/issues/456)).

## 0.12.0

> **Upgrading:** a frame writer created without a `grouping` now sends audio in 100 ms groups instead of one group
> per frame. Video is grouped as before once its first delta arrives. If your code takes every sent keyframe as the
> start of a group, use `outcome.namespace` instead. Writers that pass a `grouping` are unchanged.

- **Breaking** (behavior), `@caprid/relay`: a frame writer's default `grouping` is now `auto`, so audio on a writer
  created without a `grouping` goes out in 100 ms groups. It used to send one group per frame, because every Opus or
  AAC frame is a keyframe. Until the writer is given its first delta, a keyframe now joins an open group that spans
  less than `groupDurationUs` (100 ms). From the first delta on, video is grouped exactly as before. Frames without
  `timestampUs` or a LOC Timestamp are grouped as before. `maxBacklog` also has no default bound until the writer is
  given its first delta, so audio is no longer dropped after 8 waiting frames. What to check: if you take every sent
  keyframe as the start of a group, for example to build a media timeline, use `outcome.namespace` instead, which is
  set only when the frame opened its group. If you publish all-intra video and want one group per frame, or your
  video's codec configuration can change before its first delta, pass `grouping: 'keyframe'`. For audio, `grouping:
  'duration'` is still the better choice, because it ends each group without waiting for the next frame.
- Examples: with only `RELAY_TOKEN` set, the mux-global, vod, vod-folder and voice bot examples connect at your token's
  root. They used to dial the bare default relay, which refused their namespaces or left the room empty. `RELAY_URL`
  and `--url` work as before. If you run one without either and give it a namespace that starts with your token's root,
  drop the root from it: it would now nest below the root, and miss a peer that still connects to a bare `RELAY_URL`.
- Examples: the WebCodecs and voice bot pages connect over WebSocket in Safari, and fall back to it where WebTransport
  is missing or cannot connect. `?websocket` forces it on both, and their logs name the transport.

## 0.11.1

- `@caprid/relay`: a frame writer now warns once when it sends more than 20 single-frame groups a second for three
  seconds. That rate means media sent one group per frame, which puts unnecessary load on the relay network. Audio
  does this with `grouping: 'frame'`, with `grouping: 'keyframe'`, because every Opus or AAC frame is a keyframe, and
  with the default when its frames have no timestamps. If you see the warning for audio, change the writer to
  `grouping: 'duration'`, whose frames need a timestamp. The warning has the code `CAPRID_RELAY_FRAME_GROUPING_RATE`
  and goes through `process.emitWarning` in Node, or `console.warn` in a browser. The SDK's own diagnostics and CMCD
  tracks never give it.

## 0.11.0

> **Upgrading: check your audio frame writers.** Upgrading alone moves only `createReplaceableTrack`'s default writers to 100 ms groups. If you create an audio writer yourself with `createFrameWriter(track, { grouping: 'frame' })`, as earlier guides showed, it still sends one group per frame, about 50 a second per track, which puts unnecessary load on the relay network. Change it to `grouping: 'duration'`. Keep `grouping: 'frame'` on `createFrameSequencer`: that is the receive side and needs no change.

- **Breaking** (behavior), `@caprid/relay`: audio now goes out in 100 ms groups instead of one group per frame. One
  group per 20 ms Opus frame meant 50 QUIC streams a second per audio track, which cost relays real CPU; 100 ms groups
  are 10 a second. The frame writer has a new `grouping: 'duration'`: frames append to the open group until it holds
  `groupDurationUs` of media (default `DEFAULT_GROUP_DURATION_US`, 100 ms), and the frame that brings it there FINs
  the group at once. Each frame needs `timestampUs` or a LOC Timestamp property, and `write` rejects one with neither
  with a `TypeError`. `createReplaceableTrack` now defaults its writers to `{ grouping: 'duration' }`, so frames you
  write to it need timestamps (`LocFrame` has them); pass `writer: { grouping: 'frame' }` to keep one group per frame.
  For your own audio frame writers, change `grouping: 'frame'` to `grouping: 'duration'`. `grouping: 'frame'` keeps
  its meaning, for standalone values such as events. Subscribers need no change: the frame sequencer's
  `grouping: 'frame'` already plays groups of several frames. A longer group has costs: a reset or a delivery timeout
  loses up to a group of audio rather than one frame, and a late joiner, which moq-relay starts at the beginning of
  its latest group, receives up to 100 ms of older audio first.
- **Breaking** (types only), `@caprid/relay`: `RelayGroupWriter` gained `namespace`, the namespace the group goes out
  on. This affects code that implements `RelayGroupWriter` directly, such as a test double. A supervised publisher's
  group reports the generation it was opened on.
- New package `@caprid/relay-browser`, which plays broadcasts in a browser. `watchBroadcast(subscriber, namespace,
  options)` reads the broadcast's catalog and lists its feeds and renditions. It plays the feeds you ask for with
  WebCodecs and Web Audio, on one playout clock. It switches renditions make-before-break at a keyframe, follows catalog
  updates and replaced tracks, and resets at restarts. It reports stalls, decoder failures (each with a kind and whether
  it was fatal) and the end of the broadcast. When a publisher loses its connection, its feeds are `stalled` and play on
  once it reconnects. The broadcast becomes `ended` at its end catalog, or once its root has been gone for 30 s. After a
  crash, a tile therefore stays `stalled` for up to 30 s after the relay notices. An app can remove it sooner when the
  presence roster reports that the member left. A viewer that falls behind catches up to the live edge unless you pass
  `catchUp: false`, which plays on from the late frames instead. While the catalog lists no video, the clock's target
  latency is `AUDIO_ONLY_TARGET_LATENCY_US` (500 ms), so late audio catches up after 250 ms instead of 1 s, or resyncs
  after 500 ms instead of 2 s with `catchUp: false`. Audio that arrives a little after the picture plays from the start
  of a join or restart. It holds audio back until your `AudioContext` runs. It borrows a `SupervisedSubscriber`, or a
  `Pick` of one, and only unwants its own keys. `{ render, audio }` plays the first feed with video. Install it at the
  same version as `@caprid/relay`, which it takes as a peer dependency.
- `@caprid/relay-browser`: `publishBroadcast(publisher, { video, audio, presence })` publishes camera, screen or
  microphone `MediaStreamTrack`s as one broadcast. It encodes H.264 Constrained Baseline at a level and bitrate scaled
  to the size and frame rate (at most 30 fps, a keyframe every 2 s, and a group only at the keyframes it asks for), and
  Opus voice settings (voip, 20 ms, DTX, 32 kbps mono) in 100 ms groups, or `audioProfile: 'music'` for tab audio. DTX
  stays off in browsers whose encoder would drop a silence from the timeline, Chromium among them. Every default can be
  overridden. It takes a `RelayPublisher` or a `SupervisedPublisher`: the encoders keep running across reconnects and
  rotations, and each relay subscription gets a catalog naming the namespace it arrived on. `feed('main').replace(kind,
  track | null)` mutes and switches devices on the same encoder and track name; a failed encoder is rebuilt, and moves
  to a new track name (`video-2`) only if its decoding changed. With `presence`, your document is published with a
  `media` key holding each kind's state. Microphone capture (`captureMicrophone`), `voiceConstraints` and
  `voiceEncoderConfig` are exported on their own. `@caprid/relay-browser/publish` and `@caprid/relay-browser/watch`
  import one half alone.
- `@caprid/relay-browser`: a broadcast can have several feeds. `broadcast.addFeed('screen', { video, audio })` adds a
  screen share beside the camera while it plays, and `removeFeed` takes it away; `{ feeds: { main, screen } }` starts
  with both. A feed named `screen` publishes `screen-video` and `screen-audio`, and a feed added again takes the next
  names (`screen-video-2`). A feed that fails while others run is dropped with a `feed-failed` event instead of ending
  the broadcast. On the watch side, the `feeds` event says which feeds were `added` and `removed`, and feeds take their
  names from the catalog's track labels. Feeds that play together share one clock, audio included: the input with the
  deepest jitter buffer sets the pace, and the others wait for it.
- `@caprid/moq-media`: catalog tracks have a `label` (msf-01 §5.2.10). Set it on an entry you pass to `buildMsfCatalog`,
  and read it from the tracks `parseMsfCatalog` returns.
- Examples: the WebCodecs example now runs on `@caprid/relay-browser`, and is a small room with a roster, mute buttons
  and supervised connections on both sides. Its helper files are gone. If you copied them, this is what replaces each:

  | Old file in `examples/webcodecs` | Use |
  | --- | --- |
  | `publish-canvas.ts` | `publishBroadcast` with `canvas.captureStream()`; with an encoder of your own, the new `examples/own-encoder` |
  | `publish-microphone.ts` | `publishBroadcast(publisher, { audio })` |
  | `capture-microphone.ts` | `captureMicrophone`, or a track passed to `publishBroadcast`; `useStream(stream)` is now `useTrack(track)` |
  | `watch-video.ts` | `watchBroadcast(subscriber, namespace, { render })` |
  | `listen-audio.ts` | `watchBroadcast(subscriber, namespace, { audio })`; for interrupts and transcripts, the same file in `examples/voice-bot` |
  | `read-catalog.ts` | `watchBroadcast`'s `feeds`; for the catalog itself, the same file in `examples/voice-bot` |
  | `render-clock.ts` | `createRenderClock` from `@caprid/moq-media` |

  `watchBroadcast` follows a supervised publisher's generations by default, which `watchVideo` and `listenAudio` did not.
  If your publisher is still a plain `connectRelayPublisher`, pass `generations: false`, or no broadcast is found.

  `publishBroadcast` publishes no media timeline track and lists no data tracks, which `publishCanvas` did. An
  application that needs either builds its own catalog, as `examples/own-encoder` does.
- Examples: `talkToBot` in the voice bot example publishes with `publishBroadcast` and takes a supervised publisher. Pass
  `microphone`, a track, in place of `stream`, and drop `userNamespace`. The directory needs no files from another example.
- `@caprid/moq-media`: the frame sequencer's `catchUpAfterUs` also takes a function of the clock's current target
  latency, `(targetLatencyUs) => us`. The target latency follows the keyframe interval, and a fixed threshold at or
  above it rarely fires, because the sequencer resyncs on the late frames first. Pass
  `(t) => Math.min(1_000_000, t / 2)` to stay below it. The sequencer calls the function once when created, to check
  it, and again at each poll that finds frames arriving late with none delivered and no catch-up signalled yet. Its
  result must be positive and finite, as the number is. `watchBroadcast` uses this, so it catches up with keyframes
  less than a second apart too.
- `@caprid/moq-media`: `buildMsfCatalog` now fixes an H.264 level that the standard doesn't define. Chrome on macOS
  can encode small renditions with `level_idc` 1, and viewers' decoders refused the resulting `avc1.420001` codec
  string. The advertised avcC header, each SPS inside it and the codec string now carry the lowest level that fits the
  track's `width`, `height` and `framerate`, or 60 fps when `framerate` is unset. `videoTrackFromDecoderConfig`
  returns a codec string with the level fixed for 60 fps and leaves the init data exact for the catalog to fix. The new
  `correctAvcLevel` export does the same for your own avcC. `avcCodecString` now throws on an undefined level instead
  of returning a string that no decoder accepts, and `buildMsfCatalog` throws if such a track has no `width` and
  `height`.
- `@caprid/moq-media`: with code splitting enabled, the audio player now loads the libopus decoder (about 78 KB
  gzipped) when you call `warmAudioPlayer` or `createAudioPlayer` rather than when you import the player. Deploy
  the generated chunk alongside your entry bundle. For AAC-only playback, pass `lossConcealment: false` to both
  calls to skip the download.
- `@caprid/relay`: bundlers can now omit the track writer from apps that use `connectSupervisedSubscriber` without
  publishing. This saves about 3 KB gzipped in our supervised JSON subscriber example. No code changes are needed.
- `@caprid/relay/media`: `createCatalogService` and `createDocumentService` (and `update`) take a `DocumentBuilder`,
  `(namespace) => bytes`, in place of fixed bytes. Each relay subscription then gets the document built for the
  namespace its group goes out on, so under a supervised publisher every generation's viewers get a catalog naming
  that generation, however far a rotation has got: `createCatalogService(track, (namespace) => buildMsfCatalog({
  ...input, namespace }))`. Fixed bytes work as before. `service.document` is `undefined` while the latest is a builder.
- `@caprid/relay/media`: a frame outcome for a frame that opened its group carries `namespace`, the namespace that
  group went out on, which is the generation under a supervised publisher. A media timeline can keep its entries per
  generation with it.
- `@caprid/moq-media`: `findReplacementTrack` follows a higher revision of the current track's name first
  (`video-360p` to `video-360p-2`, `audio-9` to `audio-10`). It falls back to the first track with the same namespace,
  role and render group only when the current track has no `altGroup`, and otherwise finds none, so a replaced
  rendition no longer resolves to a sibling rendition.

## 0.10.0

- **Breaking** (types only), `@caprid/relay`, for code that implements the SDK's interfaces itself, such as a test
  double: `registerTrack` on `RelayPublisher`, `RelayPublication`, `SupervisedPublisher` and `SupervisedPublication`,
  `subscribe` and `subscribeSwitchable` on `RelaySubscriber`, and `want` on `SupervisedSubscriber` and
  `SupervisedRelay` gained the typed overload, so an implementation must accept a typed track too (`subscribeEvents`
  options widened the same way). Calling them is unchanged. `createReplaceableTrack`, the presence helpers and
  `followDiagnostics` still take an object with only the track name forms.
- **Breaking** (types only), `@caprid/relay/media`, the presence helpers: `PresencePublisher.update` and
  `PresenceViewHandlers.onChanged` are checked strictly, so a publisher no longer widens to a document type it cannot
  encode, and an `onChanged` can no longer require fields the documents lack. Only code that was unsound stops
  compiling.
- **Breaking** (types only), `@caprid/moq-media`: a parsed catalog track is a union you narrow on its new `kind`,
  so checking the kind types the codec as present. `MsfCatalogTrack` is now `MsfVideoCatalogTrack | MsfAudioCatalogTrack
  | MsfOtherCatalogTrack`. A track has `kind: 'video'` or `'audio'` only when it declares that role and a non-empty
  codec, and then `codec` is a `string` and the other role's fields are always `undefined`. Every other track, including
  a `'video'` or `'audio'` track without a codec, has `kind: 'other'` and keeps its declared `role` and codec.
  `videoDecoderConfigFromTrack` and `audioDecoderConfigFromTrack` take only the matching kind and no longer throw
  `declares no codec`. To migrate, replace `tracks.find((t) => t.role === 'video')` and the `if (!track.codec)` guard
  after it with `tracks.find((t) => t.kind === 'video')`. Checking `role` alone no longer narrows to a decodable track.
  A track built by hand needs a `kind`. Reading a field without narrowing first still compiles. At runtime the only
  differences are the new `kind` field, and that a `'video'` or `'audio'` track drops the other role's fields if a
  catalog declares them.
- **Breaking**, `@caprid/moq-media`: `buildMsfCatalog` no longer publishes a wrong catalog without saying so
 . Both cases used to succeed and break playback far from the call.
  - An H.264 (`avc1`/`avc3`) video track without non-empty `initData` throws a `TypeError`. It used to be left out of
    the catalog, so viewers got no video and nothing said why. Build the catalog once you have the avcC
    (`videoTrackFromDecoderConfig` on the encoder's or demuxer's first decoder config), as the examples already do.
    With every track listed, a media timeline's `depends` is now always emitted as given, and an alternate group lists
    every member you pass.
  - Audio defaults (48 kHz, stereo) apply only to Opus. Any other codec, such as AAC (`mp4a.40.2`), needs `samplerate`
    and `channelConfig`, and the builder throws a `TypeError` without them; it used to emit `samplerate: 48000,
    channelConfig: '2'`, which misconfigures the decoder of 44.1 kHz or mono AAC. The type says so too:
    `AudioTrackInfo` is now `OpusAudioTrackInfo | OtherAudioTrackInfo` (both exported), and a non-Opus entry without
    both fields no longer type-checks. `audioTrackFromDecoderConfig` already fills both for AAC.
- **Breaking** (types only), `@caprid/relay`, `@caprid/moq-media`: options the types allowed but the code refused at
  runtime are now type errors. Only calls that already threw stop compiling, plus the two noted below (audio's
  ignored options, and a computed transcript `final`); the runtime checks are unchanged for JavaScript callers.
  - `mediaTrackProperties` is overloaded on its kind: `'video'` requires `keyframeIntervalUs`
    (`VideoTrackPropertiesOptions`), and `'audio'` takes neither `keyframeIntervalUs` nor `targetLatencyUs`
    (`AudioTrackPropertiesOptions`), which it always ignored: such a call never threw but no longer compiles; drop them.
    `MediaTrackPropertiesOptions` is now the union of the two, which share `MediaTrackPropertiesBaseOptions`. If the
    keyframe interval is not known up front, as with live WebRTC ingest, pass the longest interval the source is
    expected to use, or `2_000_000` (2 s).
  - `FrameSequencerOptions` is a union on `grouping`: `lateDropUs`, a `reorderWindowUs` above zero and
    `timestampPlayout` type-check only with `grouping: 'frame'` (`FrameGroupingSequencerOptions`), not under the default
    keyframe grouping (`KeyframeGroupingSequencerOptions`). Both share `FrameSequencerBaseOptions`.
  - `buildTranscriptSegment` requires `untilUs` when `final` may be `true`: `TranscriptSegmentInput` is now
    `InterimTranscriptSegmentInput` (`final` absent or `false`, `untilUs` optional) or `EndedTranscriptSegmentInput`
    (`untilUs` and any `final`), both extending `TranscriptSegmentInputBase`. A call that sets `final: untilUs !==
    undefined` with an optional `untilUs` no longer compiles, though it never threw; branch on `untilUs` instead.
- **Behavior change**, `@caprid/moq-media`: the audio player's defaults depend on the codec, and a gap no longer
  replaces a WebCodecs decoder. Opus is unchanged. An input of any other codec (AAC's `mp4a.40.2`, FLAC, and so on)
  has no loss concealment, so every frame dropped or audio trimmed is heard. Such an input now starts at a 250 ms jitter
  buffer instead of 60 ms. Its floor defaults to that start instead of 20 ms, and it holds latency instead of trimming
  it: the new `trimLatency` input option, true for Opus and false otherwise, turns off the once-a-second trim and keeps
  only the ceiling as a hard bound. The new `audioPlayoutDefaults(codec)` gives these numbers, with a 150 ms
  `reorderWindowUs` to pass to the track's frame sequencer, whose own default stays 0. Options the application sets
  win. On the WebCodecs path, a frame after dropped or missing frames keeps the decoder: before, each such gap
  replaced the decoder (`stats.decoderResets`), which made later frames wait for the old decoder's flush and started a
  fresh AAC decoder without its overlap. The input now gives the decoder contiguous timestamps and maps each output
  back to its own, so this works whether the decoder counts output timestamps from its first input, as Chromium's
  does, or keeps the input's. A decoder is still replaced at a `resync` or `restart`, at a gap over 1 s, and after an
  error. To keep the old behavior for a non-Opus track, pass `jitterTargetUs: 60_000, minJitterTargetUs: 20_000,
  trimLatency: true`. See the GUIDE's [playing music or AAC](https://github.com/caprids/relay-sdks/blob/main/ts/GUIDE.md#playing-music-or-aac).
- `@caprid/relay-websocket`: `withWebSocketFallback()` dials WebTransport again while the WebSocket dial is in
  progress. A WebTransport handshake that failed used to leave the connection to the WebSocket dial alone: in a short
  path blip, which fails the handshake at once and can stall the WebSocket's TCP connect too, a supervised reconnect
  waited out the whole `connectTimeoutMs` (10 s) on the WebSocket before it tried WebTransport again, which then
  connected in under 200 ms. Now a failed WebTransport handshake is dialed again 1 second later, then after 2, 4 and so
  on, one at a time, racing the WebSocket as the first dial does: a retry that is ready keeps the session if the
  relay's SETUP arrives on it before the WebSocket is ready. A network that
  refuses UDP, where the WebSocket is ready within the second, sees no retry. When a WebTransport dial made again
  carries the session, the connection's `fallback` still says `failed`, with the last WebTransport failure as its
  `error`, and `onFallback` is not called. Nothing to change in an application.
- `@caprid/moq-media`: audio resuming after a mute is heard at once instead of dropped as late while catch-ups loop.
  On a clock audio shares with video, the camera could re-anchor the clock during the mute on its own
  timeline, which leads the audio by its capture latency and framing; the resumed audio, 40–60 ms behind it, was dropped
  before the player could report and take the clock back, and each catch-up's replacement was as late again. A
  frame-grouped sequencer now: anchors the clock on the frame a resync delivers (not under
  `timestampPlayout`); resyncs at once on a frame that ends a silence of at least the target latency and is late by less
  than a quarter of the target latency, while no audio report paces the clock; and resyncs at once on a frame of the
  live-edge replacement after its own catch-up that is late by less than that, without arming `catchUpAfterUs` again. A relay backlog after a stall is dropped
  and caught up with as before.
- `@caprid/relay`: `namespaceEvents({ prefix: [] })` and `publishingRoots({ prefix: [] })` accept the empty prefix,
  which discovers the connection's whole scope: on a room-rooted endpoint, every namespace in the room, and nothing
  from other rooms. Both used to throw a `TypeError`, which an un-awaited roster loop could hide as a roster that never
  filled. The empty prefix overlaps every other prefix, so `namespaceEvents` refuses another discovery on the same
  connection with `PREFIX_OVERLAP` while it is open. A prefix that is not an array of non-empty strings now throws a
  `TypeError` that names the prefix. Nothing to change in an application.
- `@caprid/relay`: typed tracks. `defineTrack(name, codec)` pairs a track name with a `PayloadCodec<T>`
  (`encode`, `decode`), and `jsonCodec(parse?)` is the JSON one, so a schema validator's parse function fits as it is
  (`defineTrack('chat', jsonCodec(ChatMessage.parse))`). Pass the typed track wherever a live track name goes and the
  value type follows it from the writer to the handlers:
  - `registerTrack({ track: Chat })` on every publisher kind returns a `TypedTrackWriter<T>` with `writeValue(value)`,
    and its open groups have it too.
  - `subscribe`, `subscribeSwitchable` and `want` take `onValue(value, object)` and `onDecodeError(error, object)`
    (`TypedSubscriptionHandlers`, `TypedSwitchableHandlers`, `TypedWantHandlers`). Status-only objects are never
    decoded, and a refused payload is skipped. `Chat.read(object)` decodes anywhere else, such as `subscribeEvents`.
  - `@caprid/relay/media`: `createLatestValueReader({ codec, onValue(value), late(value) })`, with
    `stats.undecodable`; `createDocumentService(typedWriter, value)` returns a `TypedDocumentService<T>` whose
    `update()` takes values; and `publishPresence` / `createPresenceView` take a typed track as `track`, so the
    publisher's and the view's document types must match.

  Track names and bytes work as before.
- `@caprid/relay-websocket`: `withWebSocketFallback()` no longer waits 2 seconds for the relay's SETUP on a
  WebTransport session that is ready. WebTransport's head
  start (`webSocketDelayMs`, default 250 ms) now ends when the relay's SETUP arrives, not when the handshake
  completes: with no SETUP by then the WebSocket is dialed, and it takes the session if it is ready before the SETUP
  arrives. Safari behind iCloud Private Relay, whose WebTransport session comes up but cannot carry a SETUP, now
  reaches WebSocket after the head start plus the WebSocket connect on every connection, where it waited 2 seconds
  more. Two things behave differently. A connection whose WebTransport handshake and SETUP together take longer than
  the head start now starts a WebSocket dial, and goes to the WebSocket if that is ready first; raise
  `webSocketDelayMs` where that happens on a healthy path. And a WebSocket that is ready while WebTransport waits for
  its SETUP takes the session at once, so the `fallback` report's `error` names the head start, or says the WebSocket
  was ready first, not a 2-second deadline. The reasons (`slow`, `failed`) mean what they did. A relay that ends the
  WebTransport session before its SETUP still keeps the session on WebTransport when that is seen before a WebSocket
  is ready; a WebSocket that is ready first has taken the session by then, and the relay's answer comes from it.
- `@caprid/relay`: connections, supervisors, and event views support `await using`, matching Python's
  `async with`. Writing `await using relay = await connectSupervisedRelay({ getToken });` closes `relay` when the
  block exits, including when it throws. Each disposer is `close()`. `RelaySession`, `RelayPublisher`,
  `SupervisedPublisher`, and `SupervisedRelay` implement `[Symbol.asyncDispose]`; `RelaySubscriber`,
  `SupervisedSubscriber`, `SubscriptionEvents`, and `NamespaceEvents` implement `[Symbol.dispose]`. The SDK installs
  each disposer only where the runtime defines the symbol (current Chromium, Firefox, and Node, not every Safari)
  and adds no polyfill; in other runtimes, behavior is unchanged. Writers and publications are not disposable.
  Hand-written implementations of these interfaces, such as test doubles, must add the new member. Projects that
  check library types (`skipLibCheck: false`) need TypeScript 5.2 or later.
- `@caprid/relay`, `@caprid/moq-core`, `@caprid/moq-media`: typed constructors and readers for track and object
  properties. `prop.int(type, value)` and
  `prop.bytes(type, value)` build a property in the form its type requires and throw a `TypeError` on the wrong parity
  (an even type carries an integer, an odd one bytes) as soon as the property is made. `intProperty(properties, type)`
  and `bytesProperty(properties, type)` (in `@caprid/moq-core`, re-exported by `@caprid/relay`) and
  `publisherPriorityOf(properties)` return the value already narrowed, so reading a received property needs no cast.
  `@caprid/moq-media` adds `locTimescale` and `locVideoConfig`. `@caprid/relay` now also exports
  `DEFAULT_PUBLISHER_PRIORITY`, `OBJECT_DELIVERY_TIMEOUT` and `SUBGROUP_DELIVERY_TIMEOUT`. The raw `{ type, value }`
  shape is still accepted everywhere. Nothing to change in an application.
- `@caprid/moq-media`: with a `reorderWindowUs` above 0, the frame sequencer keeps a frame of a multi-frame group that
  arrives after the next group's first, instead of dropping it as behind. The next group now waits, up to the window,
  while the group before it is still open (its end or reset not yet received), and the late frame goes out in order
  before it. In a customer's AAC test with 47-frame groups over WebSocket on iOS Safari, such frames arrived 21 to
  43 ms out of order and were all dropped, even with a 300 ms window. A group's end normally comes with its last
  frame, so audio in order is not held. The default window of 0, keyframe grouping (video), and the Python sequencer
  are unchanged.
- `@caprid/moq-media`: `createAudioProcessor(context, { engines, mode })` runs microphone audio through a pluggable
  engine in an `AudioWorklet` before it is encoded, the same in every browser. Its node takes the microphone on input
  0 and, for an echo canceller, the far-end playback on input 1 (`AUDIO_PROCESSOR_REFERENCE_INPUT`). `setMode('off' |
  id)` switches while audio flows. A failing engine passes audio through (`stats.state: 'failed'`). `stats` reports the
  processing time per frame, the share of a core, overruns, and `latencyUs`, the delay to add to the source timeline's
  `captureLatencyUs`. `noiseSuppressionEngine({ wasm })` and `echoCancellationEngine()` name the engines by what they
  do, and run the two below. The first is `gtcrnEngine({ wasm })`, GTCRN neural noise suppression on
  `@sapphi-red/gtcrn-wasm` 0.0.3's WebAssembly, which the application installs and serves: 31.9 ms added at 48 kHz,
  31 dB less noise in the pauses of a test signal in headless Chromium and Firefox. `sonoraEngine()` is echo
  cancellation in every browser: WebRTC's AEC3, ported to Rust by sonora, embedded as WebAssembly (181 KB gzipped)
  that loads in a chunk of its own only when selected. It took an echo of the reference down by 32 to 42 dB in
  headless Chromium and 34 dB in Firefox, with no WebRTC loopback. Other engines, such as DeepFilterNet3, implement
  `AudioProcessingEngine`. With a suppression engine, open the microphone with `noiseSuppression: false`, and with an
  echo canceller `echoCancellation: false`. Nothing changes for an application that does not call it. The embedded
  sonora module adds about 680 KB (unpacked) to `@caprid/moq-media`; bundlers keep it out of the main chunk.
- Docs only, no code change:
  - The GUIDE, the READMEs, and the connecting, errors and recovery, networks and browser media guides say that the
    SDK still defaults to WebTransport in Safari, and that an application should configure `createWebSocketTransport()`
    from `@caprid/relay-websocket` for Safari itself, not `withWebSocketFallback()`. The Mac Safari 27.2 incoming
    `MAX_STREAMS` measurement is recorded in
    [Browser QUIC limits](https://github.com/caprids/relay-sdks/blob/main/spec/relay-interop.md#browser-quic-limits).
  - Guides, READMEs and API docs describe the relay's current behavior without citing `moq-relay` version
    numbers, which a hosted Relay customer cannot see or change. Version-specific interop notes stay in
    [Relay interop](https://github.com/caprids/relay-sdks/blob/main/spec/relay-interop.md).

## 0.9.0

- **Breaking**, `@caprid/relay-websocket`: `WebSocketSessionError` and `CloseInfo` are no longer exported. The other
  transports already kept their error classes private: a transport failure is classified by its fields, not its class.
  Replace `error instanceof WebSocketSessionError` with `error.source === 'session'` (the peer's close, when there was
  one, is in `closeCode` and `reason`), or use `isStreamError` from `@caprid/moq-core` for stream failures. Where you
  typed a close as `CloseInfo`, use `{ closeCode: number; reason: string }`, the type `FallbackTransport.closed` now
  spells out. The SDK's own errors (`RelayError` and its codes) are unchanged.
- **Breaking** (types only), `@caprid/relay`: a latest-value reader (`createLatestValueReader`) has an `onSubscribed`,
  which starts it over when a later subscription is accepted after it judged a value, as it already did at a want's
  Restart and Move. An application that keeps one reader across wants (unwant a track, then want another or a
  republished one) had the new track's values judged against the old track's newest group: group IDs count per track,
  so every value of a track numbered below the old one was dropped as superseded until it passed it. The first
  subscription on a reader, and one right after a Restart, are unchanged, and the catch-up is not re-armed, as at a
  Restart. Spreading the reader into handlers picks it up; an application whose own `onSubscribed` replaces the
  reader's should call `reader.onSubscribed()` from it. What breaks is type checking: a hand-written
  `LatestValueReader`, such as a test double, needs the new `onSubscribed` method.
- **Breaking** (types only), `@caprid/relay`, `@caprid/moq-core`: added `RelayTrackWriter.abort(reason?)` (and
  `RegisteredTrack.abort()` in moq-core) to end a track as failed instead of complete. Viewers see status `0` (`internal
  error`) rather than `2` (`track ended`), so a stream that stopped part-way, like a transcode whose source failed, no
  longer looks finished. The relay forwards only the failed status, not `reason`; locally, any in-flight write or open
  group fails with `reason` and is reset. On a supervised track, `abort()` aborts every generation's writer, and only
  the first call to `close()` or `abort()` takes effect. Custom `RelayTrackWriter` or `RegisteredTrack` implementations
  (such as test fakes) need an `abort` method.
- `@caprid/relay`: a supervised publisher, or a supervised relay's publication, can keep its root across connections
  with `generations: false` (`ConnectSupervisedPublisherOptions.generations`, `SupervisedPublishOptions.generations` on
  `relay.publish`). Every connection, including reconnects, then announces the root itself rather than the root plus a
  generation field, so viewers subscribed to the root directly (such as Rust or `@moq/watch` viewers, or a want without
  `generations: true`) survive publisher rotations. On a rotation, the replacement announces the same namespace while
  the old connection still serves, and the old connection closes once every track has moved. Each track's Group IDs
  continue across connections instead of restarting at 0. If you self-host your relay, this requires moq-relay 0.17.16
  or later. Generations remain the default; nothing to change if you keep them.
- `@caprid/relay`: a supervised subscriber's want without `generations: true` now resubscribes at once, with no
  backoff, when `PUBLISH_DONE` ends a subscription that had made progress. Previously, a publisher replaced on the same
  namespace or a relay retiring its route cost the want its first retry delay (about 250 ms). A resubscribe that only
  replays the finished track's cached group, or is refused, still backs off, so a broken upstream cannot make it spin.
  Wants with `generations: true` are unchanged.
- `@caprid/relay`: a want no longer stalls when a rotation's replacement subscription is served by a publisher that
  numbers its groups lower than the old subscription's (such as a publisher restarted on the same namespace). Previously,
  every object from the replacement was dropped as a repeat until its Group IDs passed the old ones. Now, if for 1
  second after the cutover the replacement keeps sending objects the want has already passed, the want restarts there:
  it calls `onRestarted` with `'publisher-done'`, then `onSubscribed`, then delivers the object.
- `@caprid/relay`: `namespaceEvents` no longer ends with `SubscriptionOverflowError` on a large snapshot. The relay can
  deliver its snapshot in one stream read, and the SDK queued all of it in one turn, so at the default capacity of 64 a
  prefix with more than about 65 namespaces announced overflowed even a reader that was already waiting. A clean end's
  `unannounced` for every namespace did the same. Now only changes after `loaded` take `capacity`; the snapshot,
  `loaded` and a clean end's withdrawals take none, and the relay bounds them. A reader that falls more than `capacity`
  changes behind still overflows. Nothing to change in an application.
- `@caprid/relay-websocket`: `withWebSocketFallback()` decides the race on the relay's SETUP, not on the handshake
  alone (#544). A WebTransport session that was ready first used to win outright, closing the WebSocket dial; when the
  relay's SETUP then never came over it (Safari with iCloud Private Relay, #543), the connection timed out after
  `connectTimeoutMs`, and every reconnect did the same. Now the WebSocket dial is kept until the SETUP arrives, and if
  it has not come within 2 seconds of WebTransport being ready, the session moves to the WebSocket (dialed then if it
  was not already): the transport writes the session's CLIENT_SETUP again there and closes WebTransport. The connection
  reports `framing: 'websocket'` and a `fallback` with `reason: 'failed'`; a SETUP that comes late, but before the
  WebSocket is ready, keeps WebTransport, and the report says `slow`. A relay that closes the WebTransport session
  before its SETUP, as a credentials refusal does, is still not retried over WebSocket. Nothing to change in an
  application.
- `@caprid/relay`, `@caprid/relay-websocket`: a WebSocket dial that fails while WebTransport is still dialing or waiting
  for the relay's SETUP is no longer hidden. The fallback report (`TransportFallback`, `WebSocketFallbackReport`) has a
  new optional `toError` with that failure, client diagnostics' `fallback` event includes it, and a connection that then
  times out carries it as the `CONNECTION_TIMEOUT`'s `cause`.
- `@caprid/relay-websocket`: `@moq/qmux` 0.3.5 to 0.4.0, which fixes the final size of a RESET_STREAM sent while a
  write is in flight. In 0.3.5 a STREAM frame counted as sent only once the socket had drained, so a peer STOP_SENDING
  (a subscriber cancelling mid-group) that arrived while the uplink was backed up was answered with a RESET_STREAM
  whose final size left that frame out, and the rest of the write still went out after the reset. moq-relay 0.22.0
  enforces final size (RFC 9000 §4.5) and closed the publisher's whole WebSocket connection with FINAL_SIZE_ERROR
  after two such cancels. 0.4.0 counts bytes as sent once they take flow-control credit and sends nothing after the
  reset (moq-dev/moq #8230). It also ends a write parked on the peer's credit when the stream is aborted, so the
  RESET_STREAM goes out at once instead of when the peer next grants credit: a Known deviation of TA-16 is gone.
  `@moq/qmux` now depends on `@moq/clock` instead of `@moq/web-socket-stream`. Nothing to change in an application.

## 0.8.0

- `@caprid/relay`: a frame reader (`createFrameReader`) starts its sequencer over when a later subscription is accepted
  after it read objects (`onSubscribed` with no Restart or Move since), as it already did at a want's Restart and Move,
  and marks the next frame `restart`. An application that keeps one reader across wants, for example for a video layer
  change through none (unwant video-mid, then want video-hi), had the new track's frames judged against the old track's
  groups: group IDs count per track, so every frame of a track numbered below the old one was dropped as `behind` until
  it passed it. On a Huddle call that hid a camera for 5 minutes (8,427 frames dropped), and froze video for 1.5 to
  3.4 s on each layer change through none. The first subscription on a reader, and one right after a Restart, are
  unchanged. The restart resets the playout clock, as a Move does: a clock the reader shares with an audio track is reset
  too. The reader's diagnostics start their reorder count and delay spread over then. Nothing to change in an
  application.
- `@caprid/relay-quic`: a relay that dies without closing the connection (a crash, a killed process, a host that
  vanishes) is noticed in 3 to 4 s on a low-latency path instead of 10 to 14 s. The transport offers a 3 s QUIC idle timeout instead of 30 s,
  and sends its keep-alive PING after 1 s of silence instead of 4 s. QUIC uses the lower of the two ends' offers and
  moq-relay offers 10 s, so every such death used to take the relay's 10 s plus up to one keep-alive interval: a
  supervised subscriber on a local moq-relay 0.17.18 killed with SIGKILL went `reconnecting` 14.0 s after the kill and
  lost 500 of 50 objects a second, and now 4.0 s after it, losing about 220. The relay uses the 3 s too: a killed Node
  publisher's PUBLISH_DONE reached its subscriber 3.0 s after the kill, against 13.0 s before. A path that drops every packet for more than 3 s now ends the connection, where the relay's
  10 s used to; a supervised connection redials. Browsers cannot set the WebTransport idle timeout (Chromium's is 9 s against moq-relay 0.17.x).
  Nothing to change in an application.
- `@caprid/relay`: a WebTransport session now keeps its path alive while it carries nothing, through the new `keepAlive`
  connection option, on by default every 1000 ms. Once a session has neither sent nor received any MoQT data for the
  interval, the SDK opens one MoQT PADDING unidirectional stream (type 0x132B3E28, draft-22 Section 11.5.1: the
  receiver discards it; it holds only its type and FIN), and another every interval while the session stays silent
  ([Keep-alive](../spec/behavior.md#keep-alive)). A browser page that only listens sends nothing, and Chrome's own
  keep-alive does not fire before its 9 s idle timeout, so after a network change moq-relay 0.17.x never learned the new
  address: the session died at 9 s and the supervised subscriber reconnected 0.4 s later, gaps of 9.4-9.6 s (R-45-01).
  A client with something to send migrated in about 48 ms. moq-relay 0.17.9 and 0.17.10 read the padding stream and
  drop it. Native QUIC (`@caprid/relay-quic`) and WebSocket are unchanged. Most apps need to do nothing: it adds one tiny
  unidirectional stream a second on an idle session and none on one that carries media. Pass
  `keepAlive: { intervalMs }` to change the interval, or `keepAlive: false` for the old behavior, for example in a test
  that counts the streams a connection opens.
- **Breaking** (types only), `@caprid/relay`: fills. `subscription.fill({ startGroup, endGroup }, options)` and the
  supervised subscriber's `fill(key, range, options)` ask the relay again for groups a subscription missed while it
  keeps delivering. They are opt-in and for completeness (speech-to-text, recording, agents), never for live playout:
  fetched audio arrives seconds after capture, and the live audio player drops audio more than 40 ms late. The objects
  arrive on the new `onFillObject` (a `fillObject` event; on `WantHandlers` too), never on `onObject`, may repeat live
  objects, and carry no LOC timestamp from moq-relay 0.17.x, so place them by group ID. A fill sends one standalone
  FETCH per group, at most `maxInFlight` (default 8) at once and at `priority` 255 by default, because moq-relay through
  0.17.18 serves one group per FETCH. The returned `RelayFill`'s `ended` resolves a `FillEnd` (`complete`, `failed` with
  cause `groups` or `subscription-ended`, or `cancelled`) whose `failedGroups` lists every group that failed and why: a
  failed group does not stop the others. A fill ends with its subscription. What breaks is type checking, not behaviour:
  a `switch` over `SubscriptionEvent` that must be exhaustive (one that ends in a `never` check) needs a `fillObject`
  case, and a hand-written `RelaySubscription` or `SupervisedSubscriber`, such as a test double, needs the new `fill`
  method.
- `@caprid/relay`: the supervised subscriber's `catchUp(key)` is make-before-break. It opens the replacement while the
  late subscription keeps delivering and cancels the late one at the replacement's first object, dropping the
  objects it already delivered; `onRestarted('catch-up')` and then `onSubscribed` run at that cutover instead of at
  the cancel. Cancelling first left the relay with no subscriber, so moq-dev main dropped its own subscription
  upstream, the publisher reset the group in flight, and FETCHes of that group were refused (`unsupported`) in
  relay-dev's voice benchmark. A replacement the relay refuses no longer restarts the want: the late subscription
  carries on, as it does when it moves past the group the replacement started in, having caught up by itself. Nothing
  to change in an application.
- `@caprid/relay`, `@caprid/moq-core`: stored tracks (#395). `publisher.registerStoredTrack({ track, trackProperties,
  largestObject, endOfTrack, readObjects })` serves a track the application holds, such as a recording, over FETCH and
  draft-22 fills: the publisher answers the relay's FETCH from `readObjects`, puts `largestObject` in SUBSCRIBE_OK, and
  with `endOfTrack` (the default) sends one End of Track object after the last object. In core,
  `RegisterTrackOptions.storedObjects` (`StoredObjectSource`) does the same one level down, and the subgroup writer
  takes `firstObject: false`. A track registered with `registerTrack` still answers FETCH with NOT_SUPPORTED, and
  nothing changes for existing code. New example `examples/vod`, which records a live broadcast, serves the recording
  (its catalog rewritten to name the serving namespace) and fetches it back through the relay. Python follows.
- `@caprid/relay`, `@caprid/moq-core`: served namespaces (#406). `publisher.serveNamespace({ prefix, resolve,
  maxTracks, idleTimeoutMs })` answers requests beneath a namespace on demand: a SUBSCRIBE, FETCH or TRACK_STATUS that
  no registered track answers is passed to `resolve({ path, track, kind, signal })`, and the stored-track definition it
  answers (`registerStoredTrack`'s options less `track`) is served as a registered stored track would be; `null` is
  refused with `DOES_NOT_EXIST`, and a throw with `INTERNAL_ERROR` without ending the connection. Requests for one
  track that arrive together share one call, and found tracks are kept within a size bound and an idle timeout. In
  core, `MoqtPublishSession.serveNamespace` does the same one level down. Registered tracks answer exactly as before.
  New example `examples/vod-folder`, a mapper that serves every MP4 in a folder without registering anything per file.
  Python follows.
- `@caprid/moq-media`, `@caprid/moq-mediabunny`: HEVC and AAC. `videoTrackFromDecoderConfig` maps HEVC (`hvc1`,
  `hev1`) as it maps AVC: the hvcC, with four-byte NAL lengths, is copied as the init data, and the codec string is
  derived from it (`hvc1.2.4.L153.B0`). It takes a second argument, `{ sampleEntry? }`, and takes HEVC's frame rate
  from the hvcC when it states one. A Dolby Vision file with an HEVC base layer maps as plain HEVC. `audioTrackFromDecoderConfig` maps AAC (`mp4a.40.*`)
  with its AudioSpecificConfig as the init data. New `hevcCodecString` and `aacCodecString`, and in the adapter
  `videoTrackFromInputTrack` and `audioTrackFromInputTrack`, which name an `hvc1` file's sample entry that
  Mediabunny's decoder config calls `hev1`. AVC and Opus map as before. The `vod-folder` example now serves HEVC
  video and AAC audio (it left AAC out), lists the frame rate in its catalog, puts the audio config on each audio
  group's first object. Python follows.
- `@caprid/moq-media`: video orientation (#416). `VideoTrackInfo` takes `rotation` (clockwise degrees: 0, 90, 180 or
  270) and `flip` (mirror horizontally after the turn), WebCodecs' `VideoDecoderConfig` fields, and `buildMsfCatalog`
  writes them on the video entry as custom catalog fields (msf-01 has none), leaving them out at 0 and `false`, so an
  upright track's catalog is unchanged. `parseMsfCatalog` returns them on `MsfCatalogTrack`,
  `videoTrackFromDecoderConfig` keeps a decoder config's, and `videoDecoderConfigFromTrack` passes a catalog track's to
  the decoder, so the video player shows a turned clip upright where the browser supports them. `examples/vod-folder` reads them from each file's display
  matrix, so a portrait phone clip is no longer listed as landscape, and refuses a file turned by any other angle.
  Python follows.
- `@caprid/moq-core`, `@caprid/relay-quic`: a served namespace no longer stalls once the relay holds about 100 of its
  tracks, with no option. `serveNamespace` raises the connection's bidirectional stream credit to its `maxTracks` plus
  256 at once, then doubles it whenever the relay has more than half of it open, up to 65535; a connection that serves
  no namespace keeps 100. The transport seam gains an optional `MoqtTransport.raiseIncomingBidirectionalStreamLimit(count)`
  (TA-29), which `@caprid/relay-quic` implements with quinn's MAX_STREAMS and which never lowers the limit.
  `@caprid/relay-websocket` cannot (`@moq/qmux` fixes the limit at 100 when the session is created), so serve over
  native QUIC. Nothing to change in an application.
- `@caprid/moq-core`: the publish session finds a subscription by its alias, and counts a served namespace's kept
  tracks, instead of scanning every track it holds; a busy folder mapper spent about 19% of its main thread on those
  scans. Behaviour is unchanged.
- `@caprid/relay`: a frame reader's diagnostics count an arrival gap only within one subscription's delivery. Each
  accepted subscription (`onSubscribed`) measures from its own first object, so a reader the application keeps across
  wants (one per media kind, as Huddle does) no longer reports the time between one want ending and a later want's
  first object as an `arrival-gap`: a video layer that went to none and came back four minutes later logged a
  240-second gap. A stall within a want is still a gap. Nothing to change in an application.
- `@caprid/relay`: `publishDiagnostics` keeps an event's `source` in its stand-in for an event JSON cannot encode only
  when JSON can encode the `source` too, as Python's SDK does. The root recorder keeps whatever `source` the
  application gives, and one JSON cannot encode (a BigInt) made the stand-in throw, which stopped the `diag.events`
  replay for good. Nothing to change in an application.

## 0.7.0

- **Breaking**, `@caprid/relay`: a publisher whose token grants no publishing fails at once (#489). The relay never
  solicits a namespace from a session whose token has a `get` claim and no `put` claim, and sends no refusal either,
  so such a publisher used to look like a healthy one with no viewers: `announced` never settled, and each write
  failed with `WRITE_TIMEOUT` after its 10 s deadline. Now, when the connection's token is a JWT with a `get` claim
  and no `put` claim, `announced` rejects at once with `NAMESPACE_NOT_SOLICITED` in phase `connection`, and a write or
  `openGroup` that would wait for demand fails at once with `NAMESPACE_NOT_SOLICITED` in phase `waiting-for-demand`.
  The message names the token's missing publish grant. This covers `connectRelayPublisher`, publications on
  `connectRelay`, and every generation of `connectSupervisedPublisher` and `connectSupervisedRelay`, each checked with
  its own token. Connecting and `registerTrack` still succeed, the connection and its tracks stay open, and a
  supervisor does not reconnect for such a generation; its next rotation, at the credential's expiry or on `rotate()`,
  asks `getToken` again. A rotation on a relay's GOAWAY reuses the live token while more than 10 s of it is left, so
  it does not. The SDK reads the `put` and `get` claims without verifying them, only for this check, and skips it for
  anything else: a token with neither claim, a `put` of any kind other than an empty array (`""` grants everything
  under the root), a token that is not a JWT, and no token at all. It does not match `put` prefixes, so a `put` that
  grants another namespace still reports `NAMESPACE_NOT_SOLICITED` at the write deadline. Code that matched
  `WRITE_TIMEOUT` for this case now sees `NAMESPACE_NOT_SOLICITED`: connect with a token whose `put` claim covers the
  namespace.
- **Breaking**, `@caprid/relay/media`: argument checks now follow the shared rule, a wrong type is a `TypeError` and a
  value of the right type out of range is a `RangeError` (#498). This changes the error class that four calls throw,
  which matters to code that catches one class:
  - `createFrameWriter` throws `TypeError`, not `RangeError`, for a `maxBacklog` that is not a number, such as `'8'`
    or `true`. A fractional `maxBacklog` or one below 1 is still a `RangeError`.
  - `createFrameWriter` throws `RangeError`, not `TypeError`, for a `grouping` string other than `'keyframe'` or
    `'frame'`, such as `'gop'`. A `grouping` that is not a string is still a `TypeError`.
  - `createReplaceableTrack` throws `TypeError`, not `RangeError`, for a `demandWaitMs` that is not a number, such as
    `'1'` or `true`. A negative, NaN or infinite value, or one above 2147483647, is still a `RangeError`.
  - `createReplaceableTrack` throws `TypeError` for a `writer` that is not an object. It used to spread a string's
    characters into the frame writer options, or ignore a number, and carry on.
- `@caprid/moq-core`: the core contains every application callback it calls, so one that throws ends nothing and is
  never mistaken for something the peer did (#575). This covers the handlers of `subscribe`, `fetch`, `trackStatus` and
  `subscribeNamespace`, the session callbacks, the publish session callbacks, and the handlers an integration gives to
  `subscriber.trackSource`, which reach the core unchanged. Before, a throw from `onObject` or `onSubgroupEnd` was
  reported as `onSubgroupReset` carrying the application's own error, and the rest of that subgroup was dropped; a throw
  from `onEntry` or `onEnd` was reported as a fetch `onReset` in the same way. A throw from a control-message handler
  such as `onOk`, `onDone` or `onGoaway` cancelled the request on the wire with nothing logged, and no later callback
  for it ran. A thrown `MoqtProtocolError` closed the session with `PROTOCOL_VIOLATION`. A throw from a session or
  publish session callback could stop the work in progress: a throwing `onSubscribe` left a subscription accepted but
  never bound; a throwing `onReady` stopped the session reading its control stream, so a later GOAWAY on it was lost;
  and a throwing callback during teardown stopped the teardown before the rest of the pending requests and `onClosed`
  heard of it. The core now logs the throw with `console.error`, with the thrown value as the error's `cause`, and
  carries on delivering, to that callback and to the others. A throw that the subscription from `subscribe`,
  `subscribeSwitchable` or a supervised `want` contains (#509) never reaches the core, so it is still logged once. This
  is a behaviour change for an application that threw on purpose. To end a subscription or fetch from a handler, call
  its `cancel()`. To close the session, call `close()` or `destroy()`. A `destroy()` whose `onClosed` throws no longer
  throws itself.
- `@caprid/moq-core` and `@caprid/relay`: an object whose status is not normal can no longer carry properties, in
  either direction (#514). MOQT draft-22 §11.1.2 allows properties only on an object with status Normal, and requires
  an endpoint that receives them on any other object to close the session.
  - Receiving: a subgroup object with an end-of-group or end-of-track status and a non-empty Properties block now
    closes the session with `PROTOCOL_VIOLATION`. The SDK used to deliver it to `onObject` with the properties
    attached. A conforming peer never sends one, and moq-relay does not.
  - Sending: a group writer's `write`, `writeText` and `writeJSON` throw a `RangeError` when called with an empty
    payload, a `status` of `end-of-group` or `end-of-track`, and a non-empty `properties` list. This is a behaviour
    change: the call used to succeed and send an object that a conforming receiver answers by closing the session.
    Nothing is written and the group stays open, so drop `properties` from the marker and write again. A status
    passed with a payload was never sent and still is not, so that object keeps its properties.
  - The core subgroup writer's `writeObject` rejects the same object with a `MoqtProtocolError`, for a caller that
    writes through `@caprid/moq-core` directly.
- `@caprid/moq-media`: the frame sequencer resyncs forward through a wait for a missing video frame (#511). When a
  gap inside a group, or a next group that started without its keyframe, coincided with a clock anchored on a
  backlog, the sequencer used to wait out the gap deadline even though a newer keyframe was more than the target
  latency ahead of the position. The keyframe then went out marked `gap`, `stats.resyncs` did not count it, the
  clock was not reset, and the backlog stayed as added latency for the rest of the stream. An audio track on the
  same clock hid this, so it showed on video-only streams and while audio was silent. The sequencer now passes
  over the group it was waiting on, resets the clock and delivers the keyframe marked `resync`, as it already did
  with no gap in the way. Nothing to change in an application.
- `@caprid/moq-core`: an incoming SUBSCRIBE_TRACKS (0x51) request is refused with REQUEST_ERROR `NOT_SUPPORTED`, as
  every other request the SDK does not serve already is (#513). It used to close the whole session as an unknown
  message type. No released moq-relay sends this request, but the relay's main branch does when someone lists a
  peer's tracks, so a publisher on an older SDK would lose its connection there. A malformed SUBSCRIBE_TRACKS is
  still a protocol violation. Nothing to change in an application.
- `@caprid/relay`: a subscription callback that throws no longer ends the subscription (#509). A synchronous throw
  from a handler such as `onPublisherDone`, `onGoaway` or `onSubscribed` used to cancel the subscription on the wire
  with nothing logged, and no later callback for the request stream ran. A throw from `onObject` was reported as a reset of the subgroup, and
  the rest of that subgroup was dropped. The SDK now logs the throw with `console.error`, with the thrown value as
  the error's `cause`, and keeps delivering to every handler. This covers `subscribe`, `subscribeSwitchable` and a
  supervised subscriber's `want`. Handlers given to `subscriber.trackSource.subscribe` are contained by the core
  instead (#575). Nothing to change in an application.
- **Breaking**, `@caprid/relay-websocket`: `withWebSocketFallback`'s `onFallback` is called with the
  `WebSocketFallbackReport` the connection's `fallback` holds, not with `undefined` or an error (#383). Branch on
  `report.reason`: `'unavailable'` (the runtime has no usable WebTransport, or refused the dial), `'slow'` (the
  WebSocket was ready before the WebTransport handshake completed) or `'failed'` (the handshake failed);
  `report.error` holds what failed or refused it. A callback that read its argument as an error reads `report.error`
  instead; one that checked for `undefined` checks `report.reason === 'unavailable'`; one that matched
  `err.name === 'WebTransportOutpaced'` checks `report.reason === 'slow'`, and that error is gone. A callback that
  ignores its argument needs no change.
- `@caprid/relay`: supervised connections (`connectSupervisedPublisher`, `connectSupervisedSubscriber`,
  `connectSupervisedRelay`) now treat a relay's GOAWAY as a request to rotate. The connection keeps serving, and the
  supervisor moves to a new one make-before-break, through the same rotation that replaces a connection before its
  token expires, with no `reconnecting` status. Before, a GOAWAY ended the connection and the supervisor reconnected
  after its 0.5-10 s backoff, so a draining relay meant about half a second of silence or more. The rotation always
  takes the replacement, whatever its credential. It waits a random share of 1 s (or of a tenth of the GOAWAY's
  timeout) before dialing, reuses the live token while more than 10 s of it is left instead of calling `getToken`,
  and dials a non-empty New Session URI that has the live connection's host. The new option
  `allowGoawayHostChange` lets the URI name another host, which gets a token from `getToken`; an endpoint's own
  `jwt` goes only to a URI with the same host and path. A namespace the relay stops soliciting after the GOAWAY,
  while the connection still serves, is still a lost root. Repeated GOAWAYs from replacements that landed on the
  draining relay again are paced with the reconnection backoff from the third. The primitives still end with
  `GOAWAY`. Against two moq-relay 0.17.18 relays on loopback, with new connections steered to the second relay half
  a second before the first was stopped with `--drain-timeout 10s`, a supervised publisher and subscriber lost no
  object and the longest gap between objects was 32-44 ms in 9 runs, against 401-482 ms and 19-23 objects lost with
  0.5.0 (`scripts/probe-goaway-drain.mjs`, one object every 20 ms). Nothing to change in an application.
- `@caprid/moq-core`: `createMoqtPublishSession` takes `servesAfterGoaway`. With it, a namespace whose announce carrier
  ends after a GOAWAY is reported through `onAnnounceEnded`, for an application that keeps the session serving after
  the GOAWAY. Without it, nothing changes: after a GOAWAY that ending is the orderly drain and is not reported.
- **Breaking**, `@caprid/relay-websocket`: `framing` is the one name for which transport a connection runs on
  (#382). `FallbackCarrier` is removed, and `FallbackTransport.carrier` is now `FallbackTransport.framing`, still
  `undefined` until `ready`. It and `FallbackConnection.framing` are typed `'webtransport' | 'websocket'`, the two
  values of `@caprid/relay`'s `TransportFraming` the fallback dials. Read `transport.framing` where you read
  `transport.carrier`, and use `TransportFraming` from `@caprid/relay` where you used `FallbackCarrier`. No alias is
  kept. Most applications no longer need either: every connection now has its own `framing`.
- **Breaking**, `@caprid/relay/diagnostics`: client diagnostics name the transport `framing`, not `carrier`, on the
  `link` and `dial` events and in the `link` section (#382). A collector, dashboard or `followDiagnostics` reader that
  reads `carrier` from 0.6.0 clients has to read `framing` from this release on; while both versions report, read
  `framing` and fall back to `carrier`. The `link` section now holds `framing` and `relay` only while the status is
  `live`, and they are the connection serving then (#381). Before, it kept the last connection's values while
  reconnecting and after closing, and took a rotation's replacement's values while that replacement was still being
  checked, even when the supervisor then discarded it.
- `@caprid/relay`: every connection says which transport it runs on, as a read-only `framing` typed `TransportFraming`
  (`'webtransport' | 'native-quic' | 'websocket'`) (#381). On `RelayPublisher`, `RelaySubscriber` and `RelaySession`
  it is the transport factory's `framing` once the transport is ready, fixed for the connection's life, and
  `'webtransport'` for a factory that names none; behind `withWebSocketFallback()` it names the dial that won. On
  `SupervisedPublisher`, `SupervisedSubscriber` and `SupervisedRelay` it is the current connection's, `undefined` while
  none is up. It holds the new connection's value by the time `onStatus('live')` runs, and changes on a rotation, with
  `generation`, before `onGeneration` runs. The first `onStatus('live')` comes before the connect call returns, so read
  the first value from the returned handle. `RelayTransportFactory`'s `framing` is now typed `TransportFraming`, the
  same three values.
- `@caprid/relay/diagnostics`: `publishCmcd(diagnostics, publication, options)` publishes CMCD v2 (CTA-5004-B) records
  on a third track, `diag.cmcd`, in the shape draft-wilaw-moq-cmcd-event-timeline-00 gives them (#435): one record
  per remote media track at each trigger (`t`, `ps`, `e`, `b`), `cid` the track's broadcast path and name, each
  group an MSF Event Timeline array. It derives `br`, `mtp`, `bl`, `tbl`, `dfa`, `bs`, `bsa`, `bsd`, `bsda`, `sta`,
  `bg`, `ec` and `msd` from what the recorder holds, and the application adds its own keys per track with `keys`.
  Nothing is sent without demand. `followDiagnostics` takes `onCmcd`. Nothing to change in an application.
- `@caprid/relay`: a want's `onSubscribed` context carries the `track` beside the `namespace` (a `WantTarget`), and a
  frame reader on a want names what it reads in its `receive` section (`namespace`, `track`), and how long since its
  latest object (`sinceObjectMs`). A `link` or `want` event with an error carries its `code`. A test that calls
  `onSubscribed` by hand with `{ namespace }` alone needs the track too.
- `@caprid/relay/diagnostics`: a connection attempt that comes up after `close()` reports no `dial` event and leaves
  the `link` section's `carrier` and `relay` alone. Before, it recorded a `dial` with outcome `ok` and pointed the
  link at the relay the supervisor then closed. The link now takes an attempt's carrier and relay only when the
  attempt succeeds, as Python's SDK does. Nothing to change in an application.
- `@caprid/relay`: a frame writer's diagnostics count an input gap only while the relay wants the track. A frame handed
  over without demand is not measured, and the end of demand forgets the latest media time, so a simulcast layer the
  encoder idled while nobody subscribed no longer reports its idle minutes as an `input-gap` when a viewer wants it
  again. Nothing to change in an application.

## 0.6.0

- `@caprid/relay-websocket`: `@moq/qmux` 0.3.3 to 0.3.5, which fixes a connection flow-control leak. In 0.3.3, a
  receive stream cancelled with data still in flight was forgotten at once, so the data that arrived after the
  cancel, and the gap up to a RESET_STREAM's final size, were never credited back to the connection's window
  (MAX_DATA). Each mid-group unsubscribe leaked its in-flight bytes, and once about one window had leaked, the
  relay could send nothing more on that WebSocket connection, with the session still open and no error. 0.3.5 keeps
  a cancelled stream registered until FIN or RESET and credits both. It is the same bug moq-relay 0.17.17 fixed on
  the relay's side (qmux 0.5.4). Nothing to change in an application.
- `@caprid/relay/diagnostics`, a new subpath: client diagnostics (#435). `createDiagnostics()` records events, each
  with a sequence number, holding the last 10 minutes, and stats sections read at each snapshot.
  `publishDiagnostics(diagnostics, publisher)` publishes them on `diag.events` and `diag.stats` of a publication of
  its own, sending nothing while nobody subscribes and replaying what it holds each time the relay subscribes;
  `followDiagnostics(subscriber, { namespace }, handlers)` reads them, each event once. TypeScript only. Both tracks have a publisher priority behind media (224 and 240, options `eventsPriority` and
  `statsPriority`), and a snapshot that cannot go out within two stats intervals is dropped. Nothing to change in an
  application.
- `@caprid/relay`: a `diagnostics` option on `connectSupervisedPublisher`, `connectSupervisedSubscriber`,
  `connectSupervisedRelay`, `createFrameWriter` and `createFrameReader` reports into a recorder (#435): connection
  status with the transport's framing and generations, every want's subscribe, publisher done, restart, move and
  error, each frame writer's outcomes, and each frame reader's arrival gaps and its sequencer's counters.
  `watchAudioInput` in `@caprid/relay/diagnostics` reports an audio player input's counters and each episode of
  concealed audio. Without the option nothing changes.
- `@caprid/relay`: more in a `diagnostics` option (#435). A frame writer counts payload `bytes`, `keyframeRequests`,
  and gaps in the media timestamps it is handed (`inputGaps`, `longestInputGapMs`, an `input-gap` event). A frame
  reader counts payload `bytes`, objects that arrived after a later one (`reordered`, `longestReorderWaitMs`), and
  reports the spread of arrival delays over the last five seconds (`delaySpreadMs`). A want reports how long it took
  to its first object, how long a move took to the object that cut over, how far behind it was at a catch-up
  (`behindMs`), and its reset groups and delivery timeouts. A `link` event that goes live names the relay's host.
  `Frame` takes an optional `timestampUs`, which `LocFrame` already has. Without the option nothing changes.
- Client diagnostics are for every client now, not only those that publish media (#435). A client publishes them on a
  publication of its own, by convention `<account>/diag/<app>/<group>/<client>`, which its token grants beside its
  media, so a collector's key can read diagnostics without reading media. GUIDE.md has a playback-only client and a
  recipe for sending what the recorder holds to your own server when the first connection fails.
- `@caprid/relay/diagnostics`: `createDiagnostics({ app: { name, build } })`. Every recorder records a `start` event
  when it is created (the SDK's version, the app and build, the browser's client hints or user agent, Node's version,
  whether `WebTransport` exists) and holds it for its life. `watchPage(diagnostics)` records the page's visibility,
  freezes, the back/forward cache, going offline and network changes, with a `page` section. `events()` now returns
  the `start` event first, so sequence numbers of an application's own events start at 1.
- `@caprid/relay`: more in a `diagnostics` option (#435). Each supervised connection reports a `dial` event per
  connection attempt (carrier, relay host, milliseconds, and `ok`, `timeout`, `refused` or `error`), a `fallback`
  event when the transport fell back to WebSocket and why, a `publication` event per root it publishes, and the
  track in a want's `subscribed` event. While a connection is live, a `transport` section carries what the
  transport's `getStats()` gives (`rttMs`, `rttVarMs`, `minRttMs`, `sendRateKbps` in Chromium), read about once a
  second. A transport factory may return a `fallback` beside its `framing` (`TransportFallback`).
- `@caprid/relay-websocket`: `FallbackConnection.fallback` and `FallbackTransport.fallback` say why the WebSocket dial
  started (`unavailable`, `slow` or `failed`, with the error), and `FallbackTransport.getStats` is the WebTransport
  winner's, present only once WebTransport won. The SDK's supervisors read the first for diagnostics.

## 0.5.0

- `@caprid/moq-core`: after a session's `onClosed`, none of its callbacks run (#527). A subscribe session that has ended
  starts no request, and at its end it stops every request stream and data stream it was reading, so a fetch reports
  no entry and a namespace subscription no end after `onClosed`. A publish session that is closing refuses SUBSCRIBE,
  TRACK_STATUS and SUBSCRIBE_NAMESPACE with `GOING_AWAY`, and from `close()` to `onClosed` reports only ends
  (`onSubscribeEnd`, an `onTrackBinding` with no alias); a track ended with `end({ after })` is served until that end.
  On a duplex session, `subscriber.close()` and `subscriber.destroy()` now end the session in order, as `destroy()`
  does: the publisher drains before the transport closes, with the code and reason `close()` was given.
- `@caprid/relay`: `connectSupervisedRelay(options)` supervises one connection that publishes and
  subscribes. It returns a `SupervisedRelay`: the supervised subscriber's `want`, `unwant`, `catchUp`
  and `publishingRoots`, plus `publish(root)`, which returns a `SupervisedPublication` whose track
  writers outlive the connections. Each connection is one generation, and every root is served as the
  root followed by its field, so a reconnect or rotation moves every root, track and want together.
  A root the relay stops soliciting replaces the whole connection. `@caprid/relay/node` exports it over
  native QUIC. The supervised publisher and subscriber now run on the same supervision loop, with no
  change in behaviour.
- `@caprid/relay`: `connectRelay(options)` opens one connection that publishes and subscribes. It returns a
  `RelaySession`: everything a `RelaySubscriber` does, plus `publish(namespace)`, which announces a namespace and returns
  a `RelayPublication` (`registerTrack`, `announced`, `closed`, `close`). A connection announces any number of
  namespaces with one token. A namespace the relay stops soliciting ends only its publication, with `NAMESPACE_ENDED`.
  The relay does not route a connection's own announcements back to it: its discovery leaves them out, and a
  subscribe to its own track is refused. `@caprid/relay/node` exports it over native QUIC. `connectRelay` was the
  subscriber's name before it became `connectRelaySubscriber`; it now means a connection that does both (see
  spec/vocabulary.md, "Connections"). `connectRelayPublisher` behaves as before. The connection does not declare MoQ
  Active Count, so its `namespaceEvents` loads by the timing rules, as against every deployed moq-relay.
- `@caprid/moq-core`: `createMoqtDuplexSession(transport, config)` runs the subscribe and publish drivers on one
  transport. `MoqtPublishSession` announces several namespaces: `announce()` now adds a namespace instead of replacing
  the one announced, `withdraw(namespace)` sends NAMESPACE_DONE, and `isSolicited(namespace)` reports coverage for one
  namespace. Each namespace announces once a track in it is registered. `onAnnounced` runs once per namespace,
  `onAnnounceEnded` gets the `namespace` it lost, and `onTrackBinding` and `onSubscribeFailed` carry `trackNamespace`.
  Code that called `announce()` twice to move to another namespace must `withdraw()` the first.
- `@caprid/moq-core`, `@caprid/relay`: a subscriber connection ends at once when the relay stops its control stream
  (§6.3: the control stream lives as long as the session), as a publisher connection already did, instead of carrying
  on until the transport's own close.
- `@caprid/relay`: a supervised subscriber's rotation no longer holds the old connection open for the 10 s overlap
  when a want's track has delivered nothing, such as an interrupt or transcript track before its first object (#524).
  Such a want now moves when the replacement's SUBSCRIBE is accepted. On ord the old connection closed 10.1 s after
  `rotate()` before, in 12 of 12 rotations, and 0.13 to 0.15 s after (median 0.14 s, 12 rotations). A first object
  written during the rotation was delivered once in 82 of 82 trials. Nothing to change in an application.
- `@caprid/relay`: a supervised subscriber's rotation no longer holds the old connection open for the 10 s overlap
  when the old connection delivers every object first (#430). A want whose target is unchanged now cuts over at the
  replacement's first object, not at the first object the old subscription had not delivered. Both connections
  receive each object within a fraction of a millisecond, so the old rule could wait out the whole overlap, and did whenever the track sent nothing new during it. Objects are still delivered once each, and a subgroup
  end the old subscription reported is not reported again. On ord, with one want on a track written every 100 ms,
  the old connection closed 0.2 to 2.3 s after `rotate()` before (median 0.36 s, over 1 s in 6 of 23 rotations) and
  0.18 to 0.28 s after (median 0.19 s, 72 rotations). Nothing to change in an application.
- `@caprid/relay`: `SupervisedSubscriber.publishingRoots({ prefix }, { onChanged, onError })` reports the roots that
  are publishing now under a prefix, across reconnects and the subscriber's own rotations (#422). Publishing means
  announced, not necessarily sending objects. Each namespace one field below the prefix is a root, and one a field
  below a root is read as that root's generation, so a supervised publisher's rotations and reconnects report nothing. The
  first `onChanged` is the load (`initial: true`, every root publishing in `added`, possibly none), and
  `PublishingRoots.loaded` tells "no root here" from "not loaded yet". After a reconnect or rotation the view reports
  only the roots added or removed meanwhile. New roots come in one call at the load. A root the new discovery misses
  is removed in a later call, once the new discovery has shown it nothing for 100 ms, so a snapshot taken inside a
  publisher rotation's gap reports nothing (#427). An application can build a room roster with no roster server.
- `@caprid/relay/media`: presence, a live room roster with no roster server (#422). Each participant calls
  `publishPresence(publisher, document)` on its supervised publisher: the document (JSON) goes out on every relay
  subscription and every change, and again every `PRESENCE_HEARTBEAT_MS` (2 s). Everyone calls
  `createPresenceView(subscriber, { prefix }, { onChanged })`, which reports each member once its document arrives,
  with `joined`, `left`, `updated`, `stale` (no new document for three heartbeats, before the relay's ~10 s
  withdrawal of a frozen publisher) and `resumed`. A publisher's rotations and the subscriber's own reconnects and
  rotations report nothing. A publisher's reconnect is not make-before-break, so it can show as `left` then `joined`,
  or as `stale` then `resumed`. The track convention is in spec/media-layer.md, "Presence track".
- `@caprid/relay`: a supervised subscriber connection now opens one namespace request per prefix tree and shares it
  between every want that follows generations, every want waiting for its namespace to be announced again (0.4.0),
  and every publishing-roots view. A want under another want's root or a view's prefix no longer fails with
  `PREFIX_OVERLAP`, and a view refused on its prefix leaves the wants under it alone. A want waiting on a fixed
  namespace is still woken by its announcement when a followed root or a publishing-roots view covers the namespace;
  before, a followed root closed its watch and the want waited out the whole backoff. Nothing to change in an
  application.
- `@caprid/relay`: `namespaceEvents` yields `{ type: 'loaded' }` once, after the namespaces already announced when the
  relay accepted the request. Without MoQ Active Count it is an estimate: REQUEST_OK, then `SNAPSHOT_QUIET_MS`
  (50 ms) with no entry, and never later than `SNAPSHOT_LIMIT_MS` (1 s) after REQUEST_OK; both are exported. `loaded`
  takes no `capacity`, so a snapshot that fills the queue still loads. **Breaking:** `NamespaceEvent` is now a union, and `loaded` has no `namespace`. TypeScript that reads
  `event.namespace` without checking `event.type` no longer compiles, and JavaScript gets `undefined` on `loaded`; check
  `event.type` first.
- `@caprid/relay`: a namespace request whose stream fails no longer yields `unannounced` for every namespace before its
  error. It did when the stream failed before the connection's end was seen, which made a lost connection read as
  everyone leaving. Every error ending still means every namespace is withdrawn, and a clean end still yields
  `unannounced` for each one first. `@caprid/moq-core`'s `onNamespaceDone` gains a second argument,
  `{ requestEnded }`, true for the withdrawals the session reports itself when a request ends.
- `@caprid/moq-core`: MoQ Active Count (draft-lcurley-moq-active-count): `SETUP_OPTION.ACTIVE_COUNT`,
  `PARAMETER_TYPE.ACTIVE_COUNT` and `MessageParameters.activeCount` (decoded only on REQUEST_OK). A session that
  declared the option and whose peer declared it too passes the count to `NamespaceSubscriptionHandlers.onOk({
  activeCount })` and calls the new `onSynced()` after the counted NAMESPACE messages; the session closes with
  PROTOCOL_VIOLATION when the peer breaks the extension's rules. `@caprid/relay`'s subscriber connection declares it.
  No deployed moq-relay does, so nothing changes against them.

## 0.4.1

- `@caprid/moq-media`: a headless video player (#478). `createVideoPlayer({ clock, decoderConfig, render })` decodes a
  frame reader's frames with WebCodecs and calls `render(frame)` when the playout clock says each is due. Video then
  follows the audio that drives the clock, or the wall clock without audio. `render` borrows the frame. The player
  closes it when `render` returns, and a sink that keeps one keeps `frame.clone()`. `canvasRenderer(canvas)` draws onto
  an `HTMLCanvasElement` or an `OffscreenCanvas`, and `videoDecoderConfigFromTrack(track)` reads the decoder config from
  the catalog. A decoder that fails before its first frame, or with `NotSupportedError`, fails for good. The player
  reports it once and decodes nothing until `configure()`. `reset()` drops the frames waiting and what the decoder holds
  at once, as at a restart the app learns of before the next frame. A gap flushes the decoder, so the frames before it
  still come out, and a frame marked key that the decoder finds is not one is reported and skipped to the next keyframe.
  The player runs in a dedicated worker as it is. The WebCodecs example's `watchVideo` is built on it. Through the
  in-memory hub in headless Chromium, players paced by the wall clock, by audio, and in a worker each showed all 241
  frames published over 8 s (`mise run ts:test:video-player`).

## 0.4.0

- Voice bot and WebCodecs examples: `listenAudio`, `watchVideo` and `talkToBot` take a supervised subscriber
  (`connectSupervisedSubscriber`) instead of a plain one, and keep playing when the talker restarts (#404). Before, a
  listener built on `connectRelaySubscriber` went silent for good when its talker restarted. Each track is now a want:
  a start waits for a publisher that has not announced yet instead of failing on the announce race, so the callers'
  retry loops are gone. A restart cuts what the player held, and the new subscription plays live. `listenAudio`'s new
  `onRestarted({ reason, namespace })` reports it. The new `generations: true` option follows a supervised publisher's
  newest generation under the namespace, which `talkToBot` turns on. `talkToBot` replaces #442's own discovery loop
  with it and calls `onListening` once, then `onRestarted` on each move. The page no longer waits up to 5 s on a
  crashed generation that is still announced. To update a copy: pass a supervised subscriber, drop the start retries,
  and handle `onRestarted` where you handled a second `onListening`. One window remains in the supervised subscriber:
  after discovery ends or a reconnect, it can play an older generation that is still announced until the newer one is
  announced again (#482).
- `@caprid/relay/media`: `createLatestValueReader({ onValue, late, onCatchUp })` reads a latest-wins track, such as
  telemetry or a control, as its newest values (#447). Spread it into `subscribe` or `want` handlers. It drops an
  object that arrives after a newer one, drops a value the `late` predicate rejects, and calls `onCatchUp` once when
  values start arriving late, typically to call a supervised subscriber's `catchUp(key)`. A want's restart or move
  starts it over. `reader.stats` counts what it delivered and dropped. Before, a viewer kept its own "newest group
  applied" marker and had no trigger to skip past a relay backlog.
- `@caprid/moq-core`: a FETCH is removed from its session once its data stream has ended (`onEnd`) or reset (`onReset`)
  and its response has arrived (#419). Before, only a REQUEST_ERROR or `cancel()` removed it, so its handlers, and every
  payload they had collected, stayed in memory for the session's life: each group a VOD consumer fetched through
  `trackSource.fetch` stayed. Through relay.mux.global (moq-relay 0.17.9), 30 FETCHes of 2 MiB groups whose results were
  dropped left 60 MiB of `arrayBuffers` after `gc()` in Node; now 2 MiB. No API change: `cancel()` after the end is
  still allowed, and code that called it to free the fetch can stop.
- Voice bot example: `talkToBot` follows the bot's newest generation (#442). The Python bot now publishes through a
  supervised publisher, one generation below `botNamespace`, so it survives a lost connection. The page finds the
  newest generation with namespace discovery and moves to each new one, calling `onListening` again. A page copied
  from an earlier version listens at `botNamespace` itself and does not hear this bot.
- `@caprid/relay`: a frame writer on a supervised publisher's track asks for a keyframe (`onKeyframeNeeded`) when a
  rotation moves the track to the new generation (#444). Before, it waited for the encoder's next scheduled keyframe,
  so viewers switched up to one keyframe interval late. An encoder that makes keyframes only on request switched only
  when the 10 s overlap ran out. The open group still finishes on the old generation, so its viewers lose nothing.
- `@caprid/relay`: `webTransport()` returns the transport factory the connect functions use when `createTransport` is
  left out (#445). Wrap it to watch or close the transports a connection opens, for example to test recovery
  ([Test recovery by dropping the transport](../docs/guides/errors-and-recovery.md#test-recovery-by-dropping-the-transport)), instead of
  re-implementing it. The wrapper keeps the default's `TRANSPORT_UNAVAILABLE` checks and needs no casts.
- `@caprid/moq-media`: the frame sequencer counts a frame dropped for arriving behind what was already delivered or
  passed over in the new `stats.behind`, no longer in `stats.late` (#431). `late` keeps the frames too late against the
  clock's position and those dropped past the held bound. The two need different fixes: `late` a deeper buffer or a
  later target, `behind` a longer `reorderWindowUs`. In a two-browser call with frame-grouped audio and no reorder
  window, nearly all of the 1.9% counted as late was frames swapped with the next one within 5 ms. A reader that
  reported `late` as one number adds `behind` to keep the old total.
- `@caprid/relay`: under frame grouping the frame writer no longer drops the oldest frame once 25 wait; the backlog has
  no default bound. Those drops were all of a no-limit voice talker's loss in uplink outages of 2 s or more (A-14).
  Pass `maxBacklog: 25` for the old behavior. Keyframe grouping keeps its default of 8.
- `@caprid/relay`: a supervised subscriber's want follows a restarted publisher sooner, and no longer loops on a finished
  track (`connectSupervisedSubscriber().want()`; no API change). Measured through relay.mux.global (moq-relay 0.17.9), relay-sdks #402:
  - A want on a fixed namespace that waits out its backoff watches the namespace (SUBSCRIBE_NAMESPACE) and
    subscribes as soon as it is announced again: 60-145 ms after the new publisher announced, where the grown backoff
    took 1.6-7.2 s. The backoff stays as the fallback. After PUBLISH_DONE `TRACK_ENDED` only an announcement after a
    withdrawal wakes it, since the namespace may still be announced for the publisher that ended the track.
  - A status object (the end-of-track marker a relay sends after replaying a finished track's last group) no longer
    counts as progress. Before, it reset the backoff, so a want whose publisher ended a track but stayed connected
    re-subscribed about three times a second, receiving the track's last object again each time.
  - A plain subscription is unchanged: it reports the done (`onPublisherDone`) and never subscribes again.
- Docs only, no code change:
  - [Connecting & authentication](../docs/guides/connecting.md#content-security-policy) lists the Content Security Policy a page needs (#385): `connect-src`
    for each relay's `https:` and `wss:` origins, and `blob:` and `'wasm-unsafe-eval'` in `script-src`. Without
    `'wasm-unsafe-eval'` the audio player loses Opus loss concealment with no error; only
    `player.joinPhases.opusLoadedUs === null` shows it.
  - The GUIDE's `openGroup()` example carries on after `SUBSCRIPTION_CHANGED`, which a first viewer on another relay
    causes, instead of rethrowing it.
  - The GUIDE points at caprid.com's [credentials guide](https://www.caprid.com/docs/guides/credentials/) for Client
    tokens.
  - `spec/relay-interop.md` adds two notes on publisher restarts: after a crash, the gap until a want reaches the
    replacement is moq-relay's idle timeout, 10.8-13.1 s through relay.mux.global; and restarting a track under the
    same name with Group IDs from 0 is outside the draft's model on other relays.
  - Corrected: frame grouping no longer drops the oldest frame by default (`spec/media-layer.md`, the WebCodecs
    example); `SequencedFrame.key` is set on a group's first frame; `@caprid/relay/node` loads `@caprid/relay-quic`
    when no `createTransport` is given.

## 0.3.0

- `@caprid/relay-websocket`: `withWebSocketFallback()` races the two transports instead of waiting out WebTransport
  (#392). WebTransport dials first; if its handshake has not completed within the new `webSocketDelayMs` (default
  250 ms, as Happy Eyeballs, RFC 8305), the WebSocket dial starts alongside it, the first ready carries the session,
  and the other is closed. On a network that silently drops UDP, a connect no longer waits 4 s. **Breaking:**
  `handshakeTimeoutMs` is gone, and passing it throws a `TypeError`; use `webSocketDelayMs`. `onFallback` now runs when
  a connection ends up on WebSocket, and the transport's `carrier` is undefined until a dial wins.
- `@caprid/relay-quic`: `nativeQuicTransport({ qlogDir })`, or the `RELAY_QUIC_QLOG_DIR` environment variable, writes a
  qlog trace of every connection attempt into that directory, one `relay-quic-<ms>-<pid>-<n>.sqlog` file each, from
  quinn's `qlog` feature. Off by default. A trace holds packet numbers and types, sent packets' sizes, losses, and RTT and
  congestion metrics, but no frames, stream data or token. A file that cannot be created is skipped and the dial goes on; a
  directory that cannot be created throws at once. The linux-x64-gnu addon grew from 2,766,896 to 2,912,848 bytes
  (+5.3%; gzip -9: 1,306,675 to 1,372,739 bytes). Nothing to change in an application.
- `@caprid/relay-quic`: a native QUIC connection now lets the relay have 1000 unidirectional streams open at once, up
  from quinn's default of 100, and the new `nativeQuicTransport` option
  `anticipatedConcurrentIncomingUnidirectionalStreams` sets it. The relay sends each group on a stream of its own, and
  the credit for a closed stream returns over the client's uplink: in relay-dev's voice benchmark (P-06), a subscriber
  whose upload queued its uplink for about 2 s starved of stream credit at 100, and with more credit the median delay
  went from 2865 ms to 21.5 ms locally. The option is the exact limit, an integer from 1 to 65535; any other value
  throws a `RangeError` at once. Nothing to change in an application.
- `@caprid/moq-media`: fixes to the Opus loss concealment that 0.1.1 turned on. A decoder reset clears the
  record that the last packet was CELT-only, so the next gap can use in-band FEC again (it stayed off until a
  non-CELT packet decoded). The audio worklet, not the main thread's report of the buffer, which is up to about 20 ms
  old, decides whether a fill is held: a loss while the buffer fills to its target is now concealed (it was left as
  silence), and a fill that came after the buffer ran dry is dropped (it played late, adding its length to the delay).
  A gap that spans a cut resets the decoder, as a gap over 1 s already did, so the frame after it is not decoded from
  libopus state that belongs before the gap. `synthesizedUs` and `recoveredUs` no longer count fills the buffer
  dropped. Nothing to change in an application.
- `@caprid/moq-media`: parts for a quicker join. `warmAudioPlayer(context)` loads the jitter buffer's worklet module and
  compiles libopus at once, ahead of `createAudioPlayer`, which then loads neither again (libopus's base64 is decoded
  with `Uint8Array.fromBase64` where the engine has it: `loadWasmOpus({ nativeBase64: true })`). `createFrameHold()`
  keeps a frame reader's frames until the player's input exists, so a listener can subscribe to the audio before the
  player is built. `input.joinPhases` and `player.joinPhases` record when each step of the start happened. Nothing
  changes for a player that uses none of them. The WebCodecs example's `listenAudio` now joins this way: it warms the
  player at the start, subscribes to the audio with the catalog and holds the frames until the input exists. In
  relay-dev's voice benchmark, time to first audio on a clean path went from 627 to 249 ms (WebRTC 419; spec/media-layer.md,
  "Joining sooner").
- `@caprid/moq-media`: timestamp playout, off by default. The frame sequencer's
  `timestampPlayout: { leadUs: () => input.playoutLeadUs }` holds a frame that arrives ahead of its timestamp, as a
  text-to-speech agent's bursts do, and releases it once its timestamp is within the lead of the playout clock; only a
  frame more than `horizonUs` (30 s) ahead resyncs forward, where without it one more than the target latency does.
  Delay that underruns added while a queue built is given back once frames come early again (held frames go out early
  by it, less 40 ms, and the jitter buffer trims it). `stats.early` counts the frames held, and the audio input's
  `playoutLeadUs` is the lead that keeps its jitter buffer at its target. In relay-dev's voice benchmark, bursty TTS
  played 100% with it against 5% without (WebRTC fed the same bursts: 39%); spec/media-layer.md has the numbers.
- `@caprid/relay`, `@caprid/moq-media`: track replacement for barge-in. `createReplaceableTrack(publisher, { track,
  catalog: { service, build } })` in `@caprid/relay/media` publishes a track whose `replace()` registers `audio-2`,
  `audio-3`, ..., lists it in the catalog in the old one's place, drops what the old track has not sent and closes it;
  frames written to a replacement wait for the relay's first subscription (`demandWaitMs`, 2 s).
  `findReplacementTrack(current, tracks)` finds the replacement in a newer catalog. The audio input's
  `stats.cutHeardAtUs` and `onCutHeard(atUs)` say when a cut reaches the speaker (the worklet's report after a cut comes
  at once and gains `cutId`). The WebCodecs example's `listenAudio` follows a replacement (`onTrackReplaced`, with the
  phases `seen`, `stopped` and `started`, and `listener.track`). spec/media-layer.md has the local and bench
  measurements.
- `@caprid/moq-core`, `@caprid/relay`: `MessageParameters.maxAge` (milliseconds, 0 to 2^53−1) is the MoQ Timestamp
  extension's subscriber max age (parameter `0x915C6`): a publisher that honors it skips a group once a newer group has
  superseded it for that long. A session sends it on SUBSCRIBE and REQUEST_UPDATE only to a relay whose SETUP declared
  the extension's `SETUP_OPTION.MAX_AGE` (`0x915C4`), never on FETCH, TRACK_STATUS or SUBSCRIBE_NAMESPACE, and leaves it
  off otherwise: moq-dev main declares it, moq-relay 0.17.x does not. `RelaySubscriber.maxAgeSupported` and
  `MoqtSession.maxAgeSupported` report whether the relay did. Nothing changes for an application that sets no `maxAge`.
- `@caprid/relay`: `url` is optional on every connect call: `connectRelaySubscriber`, `connectRelayPublisher`,
  `connectSupervisedSubscriber` and `connectSupervisedPublisher`, from `@caprid/relay` and `@caprid/relay/node`. Left
  out, the connection dials `DEFAULT_ENDPOINT` rooted at the token's `root` claim, which it reads without verifying
  the token: the URL `roomEndpoint` would build from that root (#374). A quickstart is now
  `connectSupervisedSubscriber({ getToken })`, with namespaces relative to the token's root. `getToken` is then
  required. A token that is not a JWT, has no string `root` claim, or has a root `roomEndpoint` refuses throws a
  `TypeError` or `RangeError` before the transport is used. A supervisor keeps the endpoint its first connection
  dialed for every reconnect and rotation. A call that passes `url` is unchanged.
- `@caprid/relay`: a token's claims are read only from a JWT payload in unpadded base64url whose JSON starts at its
  first byte. A padded payload, one in standard base64 with `+` or `/`, or one with a byte order mark has no claims,
  so its `expiresAt` is `undefined` instead of its `exp`. The relay refuses such a token anyway.

## 0.2.0

- `@caprid/relay`: `roomEndpoint(room)` roots the hosted Relay, `https://relay.mux.global`, so a quickstart passes
  only the token's root. `roomEndpoint(endpoint, room)` works as before. The endpoint is exported as
  `DEFAULT_ENDPOINT`, as the Python SDK already did.
- `@caprid/moq-core`: relay-side test support (#367). `createMoqtSession` takes `perspective: 'client' | 'server'`
  (default `'client'`, unchanged): a `'server'` session allocates odd Request IDs from 1 and closes with
  `INVALID_REQUEST_ID` on an odd one from its peer, so it can stand in for the relay against a publish session over an
  in-memory pair without rewriting Request IDs on the wire. A new `@caprid/moq-core/wire` entry point exports the
  codec such a test drives the session with (control-message encoders and decoder, the deframer, subgroup and fetch
  stream readers, varints, `StreamReader`); import from it instead of `dist/protocol/*`. Nothing changes for
  `@caprid/relay`.
- `@caprid/relay`, `@caprid/moq-core`: a publisher connection answers the relay's TRACK_STATUS (draft-22 §9.13) for its
  tracks instead of refusing it with `NOT_SUPPORTED`: TRACK_STATUS_OK with the track's properties and, once the track
  has written an object, LARGEST_OBJECT; an unknown or closed track gets `DOES_NOT_EXIST`, as a SUBSCRIBE does.
  moq-relay `main` asks a publisher for a track's status before it subscribes on behalf of another relay, and a track
  whose publisher refuses does not cross two relays there. Nothing changes for an application. In `@caprid/moq-core`,
  `RegisteredTrack.objectPublished(location)` records what a TRACK_STATUS_OK reports as LARGEST_OBJECT (a track with
  `getLargestObject` reports that instead, as its SUBSCRIBE_OK does), and `encodeRequestOk` takes the Track Properties
  as a third argument.
- `@caprid/moq-media`: the audio player's jitter buffer gives back what a delay spike added in seconds rather than a
  minute: +40 ms per underrun, −10 ms after each 2 s of smooth playback, a 20 ms floor (was +20 ms, −10 ms per 8 s,
  40 ms), and trims of 5 ms or more. On stage-2 netbench arrivals replayed offline it held 9–74 ms less (clean 9, busy
  Wi-Fi 28, LEO 42, LTE 74) at about the same drops, and 1.5 drops a minute more under a bulk download's queue
  sawtooth; pass `minJitterTargetUs: 40_000` for the old floor.

## 0.1.1

- `@caprid/moq-media`: lost Opus frames are filled rather than played as silence. Opus inputs decode with libopus
  compiled to WebAssembly (116 KB, embedded), which conceals a missing frame (packet-loss concealment, up to 120 ms a
  gap) and rebuilds it from the next frame's in-band FEC when the publisher's encoder sent one. Stats `synthesizedUs`
  and `recoveredUs` count them. `createAudioPlayer({ context, lossConcealment: false })` decodes with WebCodecs as
  before, as does any input where WebAssembly is unavailable or the codec is not Opus.
- `@caprid/moq-core`: publish-session hooks for embedders such as Video.js. A registered track's `getLargestObject`
  puts `LARGEST_OBJECT` in SUBSCRIBE_OK and REQUEST_OK; with it, a nonempty fill request gets a fill fetch stream
  that is reset after its FETCH_HEADER and counted in PUBLISH_DONE. `RegisteredTrack.end({ after })` holds the
  subscriptions' end until a last group is written, also during an orderly close. Nothing changes for `@caprid/relay`,
  which uses neither.
- `@caprid/moq-core`: a REQUEST_UPDATE carrying `FILL_PARAMETERS` is acknowledged instead of ending the subscription
  with `UPDATE_FAILED`. moq-relay sends no REQUEST_UPDATE, so the relay path is unchanged.
- `@caprid/moq-core`: `MoqtTransport.protocol` is optional; a transport without it gets the `moqt-22` codec. The
  index also exports `TRACK_PROPERTY`, `compareLocations`, `isEmptyFetchRange`, `encodeFetchHeader`,
  `isRetryableRequestErrorCode`, `isRetryablePublishDoneStatus`, `utf8Decode`, `CLOSE_FLUSH_TIMEOUT_MS` and
  `CLOSE_END_ACK_TIMEOUT_MS`.

## 0.1.0

- `@caprid/relay`: `connectRelayPublisher` and `connectRelaySubscriber` for browsers over WebTransport (Chromium, and
  Firefox 155 or later), and `@caprid/relay/node` for Node 24+ over native QUIC.
- `@caprid/relay`: `roomEndpoint(endpoint, room)` builds the recommended room-rooted endpoint, the endpoint with the
  token's root appended to its path. It keeps the query and encodes nothing: moq-relay reads the path without
  percent-decoding it, so a field that would need encoding (a space, `%`, `/`, `*`, non-ASCII, `.` or `..`) throws a
  `RangeError`, and that room is reached from the bare host.
- `@caprid/relay-websocket`: a transport adapter for QMux over WebSocket, the relay's TCP 443 path for networks that
  block UDP and browsers without a usable WebTransport. Pass `createWebSocketTransport()` as `createTransport` to
  always use it, or `withWebSocketFallback()` to dial WebTransport first and WebSocket when that handshake fails or
  takes longer than `handshakeTimeoutMs` (4 s). Nothing falls back unless you pass one. Over WebSocket a refused token
  is `TRANSPORT_ERROR`, not `UNAUTHORIZED`, and every stream shares one TCP connection. `RelayTransportFactory`'s
  `framing` takes `'websocket'`, which sends the same SETUP as `'webtransport'`.
- `@caprid/relay/media`: the media publishing policy Python has as `caprid_relay.media`.
  `createFrameWriter(track, options)` maps encoded frames onto groups (a group per keyframe, or per frame) and can be
  called from a WebCodecs output callback without awaiting: frames wait in a bounded backlog (`maxBacklog`), and when
  it overflows the writer drops rather than queues. Every frame gets one `FrameOutcome`, and `keyframeNeeded` /
  `onKeyframeNeeded` say when the encoder should force a keyframe. `createCatalogService` and `createDocumentService`
  serve the MSF catalog and the media timeline on every relay subscription. The WebCodecs example publishes through
  all three.
- `@caprid/relay/media`: `mediaTrackProperties('audio' | 'video', options)` gives a media track a default subgroup
  delivery timeout, so a stall costs stale frames instead of lasting latency: 500 ms for audio, and for video the
  target latency less the keyframe interval, never less than one interval (one interval by default). Pass its result
  to `registerTrack` beside `locTrackProperties()`; video needs `keyframeIntervalUs`. The WebCodecs example uses it.
  It also sets a default publisher priority (`0x0E`) that puts audio ahead of video, 16 for audio and 96 for video,
  which `publisherPriority` replaces. moq-relay 0.17 passes it to viewers but orders delivery by their subscriber
  priority alone, so it changes no delivery there yet.
- `@caprid/relay/media`: `mediaSubscribeParameters('audio' | 'video', overrides?)` gives a viewer's subscription the
  matching subscriber priority, 16 for audio and 96 for video, the one moq-relay 0.17 orders delivery by. Pass it as
  `parameters` to `subscribe`, `want` or `switchTo`; `overrides` adds other parameters, and its `subscriberPriority`
  replaces the default.
- The publisher opens each data stream of a track with a publisher priority (`0x0E`) with a WebTransport send order
  from it, so a congested uplink sends audio before video, and both after the control streams. Through an 800 kbit/s
  uplink cap it brought a Firefox publisher's audio p99 from 264–302 ms to 108–109 ms. Firefox 155 schedules by it;
  Chromium 153 ignores it. `@caprid/relay-websocket` and `@caprid/relay-quic` schedule by it too. A transport
  adapter's `createUnidirectionalStream` now takes `{ sendOrder }` (`MoqtSendStreamOptions`, TA-28); an adapter that
  cannot schedule ignores it.
- `openGroup({ payload, properties })` opens a group with its first object, so that object's delivery timeout counts
  the wait for demand, settling room and the stream; a bare `openGroup()` has no object to time. The frame writer
  opens every group this way, so a frame whose open fails reports no `groupId`, and `groups` counts only opens that
  returned a group.
- `@caprid/moq-media`: transcripts. `buildTranscriptSegment` and `parseTranscriptSegment` write and read the
  transcript track's segments (`TRANSCRIPT_TRACK`, `'transcript'`): the text of a talker's audio from `fromUs`, sent
  in interim and final versions that share a `seq`. `createTranscript()` keeps a listener's segments, retracts what an
  interrupt cut at the playout position, and gives the lines heard by a position. The WebCodecs example's
  `listenAudio` keeps one as `listener.transcript` when the catalog lists the track, and the voice bot page shows the
  bot's words as its audio plays.
- `@caprid/moq-media`: interrupts. `buildInterrupt` and `parseInterrupt` write and read the interrupt track's messages
  (`INTERRUPT_TRACK`, `'interrupt'`), which tell a listener to drop audio a talker already sent; a parsed `Interrupt`
  is an `AudioCutRange`, so `input.cut(interrupt)` applies it. The WebCodecs example's `listenAudio` applies them when
  the catalog lists the track, and `publishCanvas` takes `data` tracks to list. A new voice bot page
  (`examples/voice-bot`) talks to the Python bot through them, on the WebCodecs example's new audio-only
  `publishMicrophone`.
- `@caprid/moq-media`: a headless audio player. `createAudioPlayer({ context })` mixes any number of inputs into one
  `output` node; each `player.addInput({ clock, decoderConfig })` decodes with WebCodecs, resets its decoder at
  discontinuities, holds audio in an adaptive `AudioWorklet` jitter buffer (60 ms to start, 40–400 ms, under the
  clock's target latency), and reports what is audible to the playout clock. `input.push` is a frame reader's
  `onFrame`; `input.cut({ fromUs, untilUs })` drops received audio in a timeline range. Also
  `createEchoCancellationLoopback` for Chromium's echo canceller, `audioDecoderConfigFromTrack`,
  `opusPacketDurationUs`, and `AUDIO_ONLY_TARGET_LATENCY_US` (500 ms) for an audio-only clock, whose 2 s default
  otherwise waits for keyframes. `createRenderClock` moved into the package from the WebCodecs example, which gains an
  audio-only listener, `listen-audio.ts`. `input.playbackRate` (0.5 to 2) nudges latency without cuts or silence, and
  an input's `clock` is any `AudioInputClock`, which each report hands the input's stats, now with `playStarts`,
  `heldUntilUs` and `dryAtUs`.
- Reading frames in decode order within a latency budget. `@caprid/moq-media`'s
  `createFrameSequencer({ clock, grouping })` orders one track's objects across group streams, waits for a late group
  only while it can still matter, skips to the next keyframe past the deadline, drops late audio, and marks each
  `gap`, `resync` or `restart` where a decoder resets. `@caprid/relay/media`'s
  `createFrameReader(sequencer, { onFrame })` is the subscription's or want's handlers that drive it. The playout
  clock holds the budget: `targetLatencyUs`, by default twice the longest recent keyframe interval
  (`reportKeyframeInterval`), 2 s before one is known; wall pacing now re-anchors on a late frame only beyond it,
  instead of beyond `maxVideoDelayUs`. Both examples now force a keyframe at least every second.
- Frame grouping plays every frame of a group that holds several, one per object, as `openGroup()` writes them: the
  sequencer's position is a group and an object, so a group's later objects are no longer dropped as behind its first,
  and an object skipped inside a group is a `gap`. Groups of one frame, as the frame writer sends audio, behave as
  before.
- Voice delivery per direction (relay-3cnp, the voice benchmark). `createFrameSequencer` takes three per-track
  options, each off by default: `lateDropUs` (frame grouping) replaces the clock's late-drop limit for one track,
  `Infinity` dropping nothing; `reorderWindowUs` (frame grouping) holds newer audio that long for a missing earlier
  group instead of dropping the latecomer; and `catchUpAfterUs` makes `poll()` return `catchUp: true` once audio has
  kept arriving late that long. `createFrameReader`'s `onCatchUp` receives it, and the supervised subscriber's new
  `catchUp(key)` replaces the want's subscription at the live edge, which drops the relay's backlog; `onRestarted`
  reports the new reason `'catch-up'`. A delivered frame after skipped groups carries `missingGroups`
  (`MissingGroups`: `firstGroupId`, `lastGroupId`). moq-relay 0.17.5 and 0.17.7 ignore a subscriber's delivery timeout,
  so on those releases these are how a subscriber bounds its delay; they work with a relay that honours it too
  ([spec/relay-interop.md](../spec/relay-interop.md)). TypeScript only.
- `@caprid/relay`: `subscriber.namespaceEvents({ prefix })` discovers which namespaces under a prefix are announced.
  The subscriber's SETUP now carries the SOLICIT option, so the relay advertises namespaces only when asked. A prefix
  overlapping one the connection already discovers is refused with the new `PREFIX_OVERLAP` code (draft-22 §9.15).
  `@caprid/moq-core` gains `session.subscribeNamespace` and `SETUP_OPTION.SOLICIT`.
- `@caprid/relay`: opt-in supervised connections. `connectSupervisedPublisher` reconnects with backoff, serving the
  root namespace plus a fresh generation field per connection, and rebinds the same track writers to every generation;
  a write between generations fails with the new `RECONNECTING` code and is never replayed.
  `connectSupervisedSubscriber` keeps tracks subscribed through `want(key, options, handlers)`: it retries the
  announce race, resubscribes after a done, a rejection or a stale track, moves to replacement connections, follows a
  supervised publisher's newest generation through discovery, and reports `onRestarted`. An `onStatus` or
  `onGeneration` that throws stops the supervisor with that error; an `onRestarted` that throws is logged and the want
  stays subscribed. Both are in `@caprid/relay/node` too. The primitives are unchanged. The examples' shared
  `announce-race.js` is retired: the demo and the live smoke test subscribe through `want`.
- `@caprid/relay`: `subscriber.subscribeSwitchable(options, handlers)` moves one set of handlers between tracks
  make-before-break. `switchTo(track, { parameters, until, drainMs, signal })` subscribes to the new track while the
  old one keeps delivering, cuts over on the first object `until` accepts, reports `onSwitched`, and can keep the old
  subscription open briefly for groups still in flight. It is how to change a track, filter or priority, which
  `update()` cannot do against moq-relay.
- `@caprid/relay`: a supervised want moves make-before-break. A newer generation, or wanting the key again with
  another track or parameters, opens the replacement while the current subscription keeps delivering, and cuts over on
  the first object `until` accepts. The new `WantOptions` fields `until` and `drainMs` work as they do on `switchTo`,
  and the new `onSwitched` handler receives a `WantSwitchedInfo` (`from`, `to`, `subscribed`). A generation move no
  longer reports `onRestarted({ reason: 'generation' })`; handle `onSwitched` instead, where decoders reset. Wanting a
  key again with only `staleAfterMs` changed now swaps it without resubscribing. Another namespace or `generations`
  still replaces the want.
- `@caprid/relay`: sessions end at the token's expiry, and the supervisors now rotate before it. `getToken` may return
  a `RelayCredential` (`{ token, expiresAt }`); every connection exposes `expiresAt`, from that or the JWT's `exp`
  claim. Both supervisors take `rotateBeforeMs` (default 60 s) and `rotate()`, and replace their connection
  make-before-break: the publisher moves each track to the next generation once it has demand there, and every want
  moves its subscription to the new connection as a move does. A want whose target is unchanged cuts over on the first
  object the old subscription did not deliver, with no callback, so nothing is lost or repeated. A session closed with
  `UNAUTHORIZED` (0x2) after SETUP, which is how moq-relay ends an expired or revoked session, is now `UNAUTHORIZED`
  in phase `connection` rather than `TRANSPORT_ERROR` or a clean close.
- `@caprid/relay-quic`: the native QUIC transport adapter for Node, with prebuilt binaries for Linux (x64 and arm64,
  glibc and musl), macOS (arm64 and x64) and Windows (x64).
- `@caprid/moq-core`: the transport-independent MOQT sessions the SDK is built on.
- MOQT draft-22 by default: connections offer `moqt-22`, then `moqt-20` as a fallback, and speak whichever the relay
  selects. The drafts differ on the wire only in the LOCATION_FILTER parameter, which `@caprid/moq-core` now encodes
  for the negotiated draft: its encoders and decoders that carry message parameters take a trailing `protocol`
  argument (default `moqt-22`), and it exports `MOQT_PROTOCOL_IDS`. `MOQT_PROTOCOL_ID` is now `moqt-22`. moq-relay
  0.17.0 frames LOCATION_FILTER the draft-20 way on `moqt-22`, so a Next Object filter closes the session there; use a
  relative start of 0.
- `@caprid/moq-media` and `@caprid/moq-mediabunny`: LOC and MSF format helpers, and an optional Mediabunny adapter.
  `buildMsfCatalog` leaves `isComplete` out, since a live broadcast is not complete (msf-01 §5.1.3), and
  `buildMsfEndCatalog` builds the §11.3 catalog that ends a broadcast: `isComplete: true` and no tracks.
- `@caprid/moq-media`: one timeline, and a playout clock for audio/video sync. `createBroadcastClock` stamps every
  track in microseconds since the Unix epoch, so broadcasts line up with each other (`sourceTimeline` with `calibrate`
  for an `AudioContext` clock or `MediaStreamTrackProcessor` timestamps, so the publisher path works in Chromium,
  Firefox and Safari; `sampleTimeline` for sample counters). `createPlayoutClock` takes audio reports and answers
  `due(timestampUs)` with wait, show, or drop, falling back to wall-clock pacing without audio. Both are DOM-free.
  `buildMsfCatalog` puts video and audio in one render group (`renderGroup: 1`, msf-01 §5.2.11), and `parseMsfCatalog`
  returns `renderGroup`.
- `@caprid/moq-media`: `buildMsfCatalog` describes any number of video and audio tracks. `media` takes
  `MediaTrackInfo` entries (`{ role: 'video' | 'audio', ... }`), and every video or audio description takes
  `renderGroup` (default 1) and `altGroup` (msf-01 §5.2.12) for simulcast layers; members of an alternate group must
  share a role and a render group. `video` and `audio` are unchanged. `parseMsfCatalog` returns `altGroup`, and
  `groupMsfTracks` lists the sets of tracks a viewer picks one of.
- `@caprid/moq-media`: format helpers for msf-01's Media Timeline track, which maps media time to wall-clock time.
  `mediaTimelineEntry` turns a timeline timestamp and a group into a record, `buildMediaTimeline` and
  `parseMediaTimeline` write and read a timeline object, and `buildMsfCatalog` announces the track through
  `mediaTimeline` (`packaging` and `role` `mediatimeline`, `depends` on the video and audio tracks by default).
  `parseMsfCatalog` returns `depends` and `mimetype`. `createMediaTimeline({ maxEntries })` keeps one broadcast's
  records (512 by default, oldest dropped) and returns the document to send for each new entry, and the WebCodecs
  example publishes the track.
- `@caprid/moq-media`: capture times on one epoch, and a Timescale-aware reader. Source timelines take a settable
  `captureLatencyUs`, subtracted from every timestamp, for the input delay no browser reports. `locTimestampUs` reads
  an object's LOC Timestamp in microseconds, applying the object's or the track's Timescale.
