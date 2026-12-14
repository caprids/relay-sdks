---
status: accepted
date: 2026-12-14
---

# Browsers get an SDK-owned capture, encode and playback tier in `@caprid/relay-browser`

`spec/media-layer.md` drew the line at the encoded frame: capture, encoder configuration, pacing and
reconnection belonged to the application, and "the SDK never configures an encoder". In a browser that
left every app to copy the WebCodecs example. One app (#656) copied seven example files, 1,663 of its
3,785 lines. It then owned audio-worklet capture, the echo-cancellation loopback, frame sequencing and
catalog handling, and its video did not survive a dropped connection, because the example's publish path
takes a plain publisher and treats every encoder or track event as fatal. Fixes to the examples never
reached it. On the playback side, the Video.js adapter repeats about 1,200 lines of the same wiring
(#597). We decided:

- **A fourth tier, browser capture and playback, owned by the SDK.** In browsers only, the SDK captures
  from `MediaStreamTrack`s, configures WebCodecs encoders, paces frames, survives reconnects, and plays a
  broadcast back. The format and product packages keep their rule: neither configures an encoder.
  Python keeps the old line. Python apps bring PyAV or GStreamer and own their encoders, and
  `moq_media.opus` ([ADR 0006](0006-opus-codec-behind-an-extra.md)) already covers voice bots.
- **One new package, `@caprid/relay-browser`**, scoped to "browser media on Relay". It depends on
  `@caprid/moq-media` and takes `@caprid/relay` as a peer dependency, so the app and the package share
  one copy (one `RelayError` identity). It is the only package allowed to import both. The boundary
  checks keep the format package free of Relay and the product package free of the format package.
  Helpers that are not media stay out of it.
- **Both halves, one design.** `publishBroadcast` publishes. `watchBroadcast` is #597's headless
  playback object, and it is the only watcher: a call tile and a Video.js element use the same one, and
  there is no separate `watchParticipant`.
- **A broadcast is one MSF catalog of one or more feeds.** A feed is one MSF render group: at most one
  video and one audio `MediaStreamTrack` designed to be rendered together, such as a camera and its
  microphone, or a screen share and its tab audio. Feeds are added and removed mid-broadcast, and the
  catalog follows. A video track may carry renditions (an `altGroup` inside its feed). The API and the
  catalog layout have room for renditions from the first release, but they ship later.
- **Supervised by default.** The publish side takes the `registerTrack`/`closed` slice that both a
  `RelayPublisher` and a `SupervisedPublisher` have. Its encoders keep running across generations, and
  each writer resumes at a keyframe. Every catalog names the namespace it is served on. For that,
  `@caprid/relay/media` first gains per-subscription documents (a service builds each relay
  subscription's bytes from the namespace it arrived on) and the group's namespace in a frame outcome.
  This is because a generation callback is not the point at which a rotation has moved every track.
  Encoder errors rebuild the encoder. A changed decoder configuration moves the track to a new name
  (msf-01 §5.3) instead of ending the broadcast. Track names are never reused, so the package
  numbers revisions.
- **The package sets defaults, and every one can be overridden.** These are H.264 Constrained Baseline,
  with the level chosen from size and rate and corrected by `correctAvcLevel`, a bitrate scaled from
  pixels × frame rate, and Opus voice settings (voip, 20 ms, DTX, 32 kbps mono). The application still
  owns `getUserMedia`, device choice, the user gesture and the `AudioContext`. The package exports the
  constraints it recommends.
- **TypeScript only.** What goes on the wire is spec, with vectors where it is bytes. That covers track
  names per feed and rendition, the catalog naming its generation, and the media state in presence.
  Python publishers and bots can then interoperate without a matching API.

## Considered options

- **Keep the line, and ship encoder-free pieces and better examples.** This was rejected because copied
  examples are what failed. Fixes still would not reach apps, and the reconnect bug lives in the part
  that would stay copied.
- **Move the line in every language.** This was rejected because the friction is in browser WebCodecs,
  worklets and `getUserMedia`. A Python camera helper on PyAV has no user asking for it.
- **Put it in `@caprid/relay/media`, importing the format package.** This breaks the product package's
  boundary, and it puts encoders in a package that every Node and Python-parity user installs.
- **Put it in `@caprid/moq-media` with Relay as a peer.** This breaks the format package's "knows nothing
  about Relay" rule and its migrate-back-upstream story.
- **Separate publish and watch designs (#656 and #597 apart), or a call-only watcher next to the
  player.** That would make two playback engines doing the same catalog, rendition, clock and restart
  wiring, which is the duplication #597 exists to remove.
- **Names.** `publishCamera` is too narrow: a screen share, a canvas and voice alone use the same path.
  We dropped `watchParticipant` and `createRelayPlayback` in favour of `watchBroadcast`, which pairs with
  `publishBroadcast`. A participant is a broadcast plus a presence entry. For the render group, we chose
  `feed` over `source` and `renderGroup`. `source` already means the clock source, the MoQ source URL and
  `trackSource`. `renderGroup` collides with MoQ groups (`openGroup`, Group IDs) in an API that also
  reports group events. See `spec/vocabulary.md`.

## Consequences

- `@caprid/relay/media` gains per-subscription documents in the catalog and document services, and the
  group's namespace in a frame outcome, before the package's first slice. `findReplacementTrack`
  follows a revision by name before it falls back to role and render group, so a replaced rendition
  does not resolve to a sibling. Python mirrors all three.
- `spec/media-layer.md` gains a fourth tier in "Where the line goes", a section for the package, and
  a third home in "Package placement". `spec/vocabulary.md` gains the browser media names.
  `spec/behavior.md` gains the testable rules when the first slice ships.
- The WebCodecs example stops carrying the pipeline. `publish-canvas`, `publish-microphone`,
  `capture-microphone`, `listen-audio`, `watch-video`, `read-catalog` and `render-clock` leave the
  example. A bring-your-own-encoder example keeps the lower tiers demonstrated. Pieces people want on
  their own, such as microphone capture, the voice encoder config and a catalog reader, are exported
  from the package rather than copied.
- `@videojs/relay-video` is rebuilt on `watchBroadcast`. If it still needs anything else from the SDK,
  that is a gap in `watchBroadcast`.
- The package follows the bundle-size rules. It declares `sideEffects: false` and splits publish and
  watch into independent modules. Audio processing, the echo-cancellation loopback and WebAssembly are
  loaded lazily. `check-bundles.mjs` gets publish-only, watch-only and call budgets, and fails if either
  half pulls in the other.
- The package joins the TypeScript release train (ADR 0003) at the train's version. Before a slice
  merges, it is tested on Chromium, on Firefox 155 or later, and on Safari.
