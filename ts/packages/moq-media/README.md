# MoQ media formats and players

`@caprid/moq-media` has headless audio and video players for the browser, playout clocks, a frame
sequencer, and the LOC and MSF formats they read.

The formats are LOC (`draft-ietf-moq-loc-04`) and independent MSF (`draft-ietf-moq-msf-01`) catalogs,
with pure helpers that map WebCodecs chunks and configs to them. [Audio playout](#audio-playout) and
[video playout](#video-playout) decode and play a subscribed track with no UI. The package depends
only on `@caprid/moq-core`. It needs no encoder, transport library, or Relay connection.

```sh
npm install @caprid/moq-media
```

The frame writer, frame reader, and catalog service that send and receive these formats are in `@caprid/relay/media`.

```ts
import { buildMsfCatalog, composeMoqSource, locProperties, locTrackProperties, parseMsfCatalog } from '@caprid/moq-media';

const catalog = buildMsfCatalog({
  namespace: ['room', 'live'],
  video: { codec: 'avc1.42E01F', width: 640, height: 360, initData: avcc },
  audio: { codec: 'opus' },
});
const video = publisher.registerTrack({ track: 'video', trackProperties: locTrackProperties() });
await group.write(encodedFrame, { properties: locProperties(timestampUs, { videoConfig: avcc }) });
const source = composeMoqSource('https://relay.example', ['room', 'live'], { token });

if (catalogObject.status === 'normal') {
  const { tracks } = parseMsfCatalog(catalogObject.payload, { catalogNamespace: ['room', 'live'] });
}
```

Shared test vectors live in `spec/vectors/media.json` and `spec/vectors/clock.json`. `UPSTREAM.json` records the
Video.js provenance.

## Catalogs

`buildMsfCatalog` emits compact UTF-8 JSON bytes. It follows these rules:

- It requires non-empty init data for `avc1` and `avc3`, and throws without it. It derives the profile, constraint, and
  level suffix from the avcC, and keeps `avc3` as `avc3`.
- Audio defaults to Opus, which it forces to 48 kHz and defaults to stereo. Any other codec, such as AAC, must give
  `samplerate` and `channelConfig`.
- It rejects empty or duplicate track names, and media roles on data tracks.
- Catalog namespaces use the player's slash-joined dialect, so it rejects a field that is empty or contains `/`. Source
  URLs can escape a literal slash in a tuple field.
- Omitted fields never become JSON nulls. Empty init data is left out for every codec.
- Catalog strings must be valid Unicode, with no lone surrogates.

`buildMsfCatalog` describes a live broadcast and leaves `isComplete` out. msf-01 §5.1.3 forbids the field while it is
false, and once a catalog carries it, it can never be removed. To end a broadcast on purpose, follow msf-01 §11.3:

1. Close the media tracks. Each close tells subscribers that the track ended.
2. If the catalog track has demand, write `buildMsfEndCatalog({ generatedAt })` to it.
3. Close the catalog track.

Do not send the end catalog after a crash or a lost connection.

`parseMsfCatalog` reads an independent catalog object's payload back into track descriptions. Each description has the
namespace tuple, name, packaging, live status, role, codec, dimensions, rates, bitrate, render group, and init data,
resolved from `initRef` to bytes. The parser rejects unsupported versions and delta updates, and ignores unknown fields.
It returns a packaging other than `loc`, such as moq-rs `cmaf`, as declared. It throws on the empty objects that mark
the end of a group or of the track, so skip objects whose `status` is not `'normal'`.

Each description has a `kind`. `'video'` and `'audio'` tracks (`MsfVideoCatalogTrack`, `MsfAudioCatalogTrack`) declare
that role and a codec, so `track.codec` is a `string` once you check `track.kind`, and they are what
`videoDecoderConfigFromTrack` and `audioDecoderConfigFromTrack` take. Every other track is `'other'`
(`MsfOtherCatalogTrack`), with its declared `role`. That includes a `'video'` or `'audio'` track without a codec, which
no decoder can be built for. Narrow on `kind`, not `role`.

For simulcast layers or a second source, pass `media`, a list of `{ role: 'video', ... }` and `{ role: 'audio', ... }`
entries. Each entry takes an optional `renderGroup`, `altGroup` and `label`:

- `renderGroup` (default 1) names tracks that play together.
- `altGroup` names alternate versions of one content, of which a viewer plays one. Members of an alternate group share a
  role and a render group.
- `label` is a human-readable name for the track, such as "Overhead camera view". `publishBroadcast` writes the feed's name
  there.

`parseMsfCatalog` returns all three fields, and `groupMsfTracks(catalog.tracks)` lists the sets that a viewer picks one track
from. See [several media tracks](https://github.com/caprids/relay-sdks/blob/main/spec/media-layer.md#several-media-tracks).

```ts
const catalog = buildMsfCatalog({
  namespace,
  media: [
    { role: 'video', name: 'video-hi', codec: 'vp8', width: 1280, height: 720, altGroup: 1 },
    { role: 'video', name: 'video-lo', codec: 'vp8', width: 320, height: 180, altGroup: 1 },
    { role: 'audio', name: 'audio' },
    { role: 'video', name: 'screen', codec: 'vp9', renderGroup: 2 },
  ],
});
```

A video track displayed turned or mirrored, such as a portrait clip from a phone, keeps its coded `width` and `height`
and says how to show it: `rotation` (clockwise degrees, 90, 180 or 270) and `flip` (mirror horizontally after the
turn), WebCodecs' `VideoDecoderConfig` fields. msf-01 has no field for this, so these are custom catalog fields, left out
when they are 0 and `false`. `parseMsfCatalog` returns them; a WebCodecs player passes them to its decoder config, or
turns each frame itself. See
[video orientation](https://github.com/caprids/relay-sdks/blob/main/spec/media-layer.md#video-orientation).

```ts
buildMsfCatalog({ namespace, video: { codec, width: 1920, height: 1080, initData, rotation: 90 } });
```

## LOC frames from WebCodecs

LOC helpers take nonnegative microsecond timestamps and a positive timescale, both safe integers (up to 2^53−1). A custom
timescale rounds to the nearest tick, with ties rounding up. Pass decoder configs only on keyframes, declare the same
timescale on the track, and keep the init data in the catalog too.

The primary browser input is native WebCodecs. The helpers use WebCodecs types but need no browser globals at import
time.

- `videoTrackFromDecoderConfig(config, { sampleEntry? })` maps an AVC (`avc1`, `avc3`) or HEVC (`hvc1`,
  `hev1`) decoder config whose description, the avcC or hvcC, declares four-byte NAL lengths. It derives the codec
  string from that record (`hvc1.2.4.L153.B0` for HEVC Main 10, level 5.1), keeping the config's sample entry unless
  `sampleEntry` names the file's own. An `hvc1` record must hold a VPS, an SPS and a PPS, because `hvc1` promises them
  out of band; an `hev1` stream may carry them in its keyframes, and its record, copied as it is, may hold none.
  msf-01 has no catalog field for bit depth or colour; a decoder reads both from the SPS in the init data. A Dolby
  Vision file whose base layer is HEVC (profile 8.4, as an iPhone writes) maps as plain HEVC: the Dolby Vision box is
  not read, and its metadata NAL units stay in the payloads for the decoder to skip. A decoder config carries no
  bitrate, and HEVC's framerate only when the hvcC's `avgFrameRate` is set, so a caller that knows them spreads them
  into the returned `VideoTrackInfo`. It keeps the config's `rotation` and `flip`.
- `audioTrackFromDecoderConfig` maps an Opus or AAC (`mp4a.40.*`) decoder config. For AAC the description is the
  AudioSpecificConfig, from an MP4's `esds`; it becomes the init data, the codec string is `mp4a.40.<object type>` from
  it (`mp4a.40.2` for AAC-LC), and the sample rate and channel count come from the config, else from the
  AudioSpecificConfig. ADTS, with no description, is refused.
- Both copy the description buffer, including the exact range of a view.
- `chunkToLocFrame` takes an `EncodedVideoChunk` or `EncodedAudioChunk` and returns
  `{ payload, timestampUs, key, properties }`. It copies the encoded bytes unchanged and attaches supplied configs only
  on key chunks. It takes the same `timescale` and config options as `locProperties`, plus an integer
  `timestampOffsetUs` for a shared track timeline. The final timestamp must be a nonnegative safe integer. Keep chunks
  in encoder output order, even when presentation timestamps are reordered.

TypeScript takes the decoder config and length-prefixed H.264 or HEVC packets that an encoder or demuxer provides.
`avcCodecString`, `hevcCodecString` and `aacCodecString` inspect the avcC, hvcC and AudioSpecificConfig headers. They do
not parse the SPS or validate a bitstream, but `avcCodecString` refuses an H.264 level the standard doesn't define.
`correctAvcLevel` replaces such a level, which Chrome on macOS writes for small renditions, with the lowest one that
fits; `buildMsfCatalog` calls it for you with the track's `framerate`. TypeScript has no Annex B
parsing, SPS or PPS reconstruction, or access-unit conversion. Python keeps its Annex B helpers for the PyAV publisher.

To publish a camera or a microphone, use [`@caprid/relay-browser`](https://github.com/caprids/relay-sdks/blob/main/ts/packages/relay-browser/README.md). To run your own
encoder, see the [bring-your-own-encoder example](https://github.com/caprids/relay-sdks/blob/main/ts/examples/own-encoder/README.md). For files that need demuxing, use the optional
[Mediabunny packet adapter](https://github.com/caprids/relay-sdks/blob/main/ts/packages/moq-mediabunny/README.md).

## Shared timeline and playout clock

Every media track shares one timeline. LOC timestamps are capture times in microseconds since the Unix epoch, with
Timescale 1,000,000 declared on each track. `createBroadcastClock()` pins the `performance.now()` clock to `Date.now()`
once and counts from there, so broadcasts from different publishers line up as closely as their system clocks do.

The publisher path below works in Chromium, Firefox, and Safari:

- **Video.** Stamp frames drawn from the camera with `clock.now()`.
- **Audio.** Route the microphone through an `AudioContext` and an `AudioWorklet`. Stamp audio from the context clock
  through `clock.sourceTimeline()`. Calibrate the source timeline with the context's render clock, a pair of a context
  time and when it was rendered, taken from the worklet block that reached the main thread soonest after its render. Do
  not calibrate from `getOutputTimestamp()`. Firefox returns that render pair shifted back by the output delay, which
  stamps audio that much early. `captureMicrophone` in `@caprid/relay-browser` calibrates this way.
- **Device changes.** The context resamples whatever device is connected and keeps running while devices change, so
  switching microphones does not shift the timeline.
- **Chromium alternative.** Where `MediaStreamTrackProcessor` exists, its timestamps count from the system's monotonic
  zero, so map them through an uncalibrated `sourceTimeline()`.
- **Microphone latency.** No browser reports a microphone's own input latency. Measured on macOS, it is about 30 ms for
  a MacBook's built-in microphone and 190 ms for AirPods. Set it as `captureLatencyUs` on the source timeline, at
  creation or whenever the device changes, and the timeline subtracts it from every timestamp. See
  [capture latency](https://github.com/caprids/relay-sdks/blob/main/spec/media-layer.md#capture-latency).

On the player, `createPlayoutClock()` makes audio the master. Report what is audible with `reportAudio(mediaUs, atUs)`:
the context time rendered now, less `baseLatency + outputLatency`. Read those two fresh on each report, because the
output delay changes with the device. Video calls `due(timestampUs)` and gets a `wait`, `show`, or `drop` decision. With
no audio, the clock paces by wall clock. Neither clock needs the DOM. See
[shared timeline and playout clock](https://github.com/caprids/relay-sdks/blob/main/spec/media-layer.md#shared-timeline-and-playout-clock).

```ts
const clock = createBroadcastClock();
const video = new VideoFrame(canvas, { timestamp: clock.now() });

// AudioWorklet blocks carry their context time. `renderedUs` and `arrivedUs` are the best pair of the last second.
const context = clock.sourceTimeline({ captureLatencyUs: 30_000 });
context.calibrate(renderedUs, arrivedUs);
const audioTimestampUs = context.timestampUs(blockContextUs);

const playout = createPlayoutClock();
// The context time audible now: rendered now, less the output delay read fresh on every report.
const latencyUs = (audioContext.baseLatency + audioContext.outputLatency) * 1e6;
playout.reportAudio(mediaTimestampAt(nowRenderedUs - latencyUs), performance.now() * 1000);
const decision = playout.due(frame.timestamp);
if (decision.action === 'wait') setTimeout(retry, decision.waitUs / 1000);
```

## Audio processing before the encoder

`createAudioProcessor(context, { engines, mode })` runs the microphone through a pluggable engine in an `AudioWorklet`
before it is captured and encoded: neural noise suppression, or echo cancellation, the same in every browser.
Connect the microphone's source node to `processor.node`, and the node to the capture worklet. `setMode('off')` or
`setMode(engine.id)` switches while audio flows. A failing engine leaves audio passing through, with `stats.state`
`failed` and `stats.error` saying why.

- `noiseSuppressionEngine({ wasm })` (mode `noise-suppression`) and `echoCancellationEngine()` (mode
  `echo-cancellation`) name the engines by what they do. Each runs today's recommended algorithm, described below. Use
  them unless you need a particular algorithm.
- `gtcrnEngine({ wasm })` is GTCRN noise suppression, a small streaming network that removes steady and non-steady
  noise such as typing and fans, but not other voices. It is about 2% of an Apple Silicon core, and it adds 31.9 ms at
  48 kHz. Install `@sapphi-red/gtcrn-wasm` at `GTCRN_WASM_VERSION` and pass its `gtcrn.wasm` as bytes or a URL. This
  package carries no WebAssembly for it.
- `sonoraEngine()` is echo cancellation: WebRTC's AEC3, ported to Rust by sonora, in WebAssembly embedded in this
  package (508 KB, 181 KB gzipped). It is imported dynamically, so a bundler puts it in a chunk of its own that loads
  only when a processor selects the engine. Connect the far-end playback to input `AUDIO_PROCESSOR_REFERENCE_INPUT`.
  It adds 14.3 ms. `{ noiseSuppression: true }` adds WebRTC's own suppressor; for a neural one, run a second
  processor with GTCRN after it.
- Any other engine, such as DeepFilterNet3 or a commercial suppressor, implements
  `AudioProcessingEngine`. That is a kernel factory's source, which runs in the worklet, and a `load()` that fetches
  its WebAssembly. The kernel processes fixed frames and gets the reference too: the far-end audio connected to input
  `AUDIO_PROCESSOR_REFERENCE_INPUT`.
- Open the microphone with `noiseSuppression: false` when a suppression engine runs, so the browser's own filter does
  not run as well. With an echo canceller, set `echoCancellation: false`, connect `player.output` to the reference
  input too, and play it directly instead of through `createEchoCancellationLoopback`.
- `processor.latencyUs` is the delay the processor adds: frame buffering plus the engine's own. Add it to the source
  timeline's `captureLatencyUs`, or audio is stamped that much late.
- `processor.stats` reports processed audio, the 95th percentile and the longest frame time, the share of a core
  (`load`), and `overruns`, the render quanta in which the engine took longer than the quantum lasts.

```ts
import gtcrnWasmUrl from '@sapphi-red/gtcrn-wasm/gtcrn.wasm?url'; // Vite; any bundler's asset URL will do

const stream = await navigator.mediaDevices.getUserMedia({ audio: { noiseSuppression: false } });
const processor = await createAudioProcessor<AudioWorkletNode>(context, {
  engines: [noiseSuppressionEngine({ wasm: gtcrnWasmUrl })],
});
context.createMediaStreamSource(stream).connect(processor.node);
processor.node.connect(captureNode);
await processor.setMode('noise-suppression'); // rejects, passing audio through, if it cannot run
timeline.captureLatencyUs = microphoneLatencyUs + processor.latencyUs; // again after each setMode
```

See [audio processing](https://github.com/caprids/relay-sdks/blob/main/spec/media-layer.md#audio-processing).

## Reading subscribed media

A subscriber reads an object's timestamp with `locTimestampUs(object.properties, { trackProperties })`, passing the
track properties from `subscription.subscribed`. It applies whichever Timescale the object or the track declares, rather
than assuming that the relay rescaled to microseconds.

`createFrameSequencer({ clock })` turns one subscribed track's objects into frames in decode order. Objects can arrive
out of order across group streams, and the sequencer drops what is too late against the playout clock.
`createFrameReader` in `@caprid/relay/media` drives it from a subscription (see
[subscribing and sequencing frames](https://www.caprid.com/docs/media/browser/#subscribing-and-sequencing-frames)). Per track, `lateDropUs`, `reorderWindowUs`, and
`catchUpAfterUs` tune audio delivery for a listener or for speech-to-text. `missingGroups` on a frame names the groups
skipped before it (see [voice delivery](https://www.caprid.com/docs/media/voice/#delivery-policy-per-direction)).

## Media timeline

msf-01's Media Timeline track maps media time to group locations, for seeking and playlists, with one record per video
group. On this timeline, media time is already wall-clock time, so a record's two times agree. Announce the track with
`mediaTimeline: {}` in `buildMsfCatalog`, which lists the video and audio tracks in its `depends`.

`createMediaTimeline` keeps one broadcast's records, 512 by default. Each time a keyframe has opened a video group,
`add` returns the document to send. Write it as a new timeline group, and again whenever the relay subscribes.
`createDocumentService` from `@caprid/relay/media` does both. See
[media timeline track](https://github.com/caprids/relay-sdks/blob/main/spec/media-layer.md#media-timeline-track).

```ts
const timeline = createMediaTimeline();
// Once the keyframe that opened video group `groupId` is written:
const document = timeline.add({ timestampUs, group: groupId });
if (timelineTrack.hasDemand) await timelineTrack.write(document); // one object, one group
const read = parseMediaTimeline(timelineObject.payload);
```

## Audio playout

`createAudioPlayer({ context })` plays decoded audio with no UI. Each `player.addInput({ clock, decoderConfig })` takes
the frames it is pushed and does the following:

- It decodes them. Opus decodes with libopus compiled to WebAssembly, which fills a lost frame by packet-loss
  concealment, or rebuilds it from the next frame's in-band FEC. Other codecs decode with WebCodecs, as does every input
  when you pass `lossConcealment: false` or WebAssembly is unavailable. `audioDecoderConfigFromTrack` reads the decoder
  config from a catalog track.
- It holds them in an adaptive jitter buffer in an `AudioWorklet`, sized by codec (`audioPlayoutDefaults(codec)` gives
  the numbers). Opus starts at 60 ms and adapts between 20 ms and 400 ms, trimming held audio to shed latency. Any
  other codec, such as AAC, has no loss concealment to cover a cut: it starts at 250 ms, never shrinks below that, and
  holds latency rather than drop audio (`trimLatency: false`), growing up to 400 ms after underruns. Its frame
  sequencer should take the 150 ms `reorderWindowUs` that `audioPlayoutDefaults` also gives.
- It reports what is audible to the broadcast's playout clock.
- It plays them through its own gain into `player.output`, the one mix that the application routes.

With code splitting enabled, the embedded libopus bytes load in a separate chunk (about 78 KB gzip) when you
call `warmAudioPlayer` or `createAudioPlayer`, not when you import the player. Deploy the generated chunks alongside
your entry bundle. Both calls load libopus by default, before the player knows the input codec. For AAC-only playback,
pass `lossConcealment: false` to both to skip the download. Single-file builds can inline dynamic imports, including
libopus and, if you use echo cancellation, Sonora.

Inputs and helpers:

- `input.cut({ fromUs, untilUs })` drops received audio in a timeline range.
- A talker's interrupt track (`INTERRUPT_TRACK`) carries cut ranges. Read one with `parseInterrupt`, and apply it with
  `input.cut(parseInterrupt(object.payload))`. `buildInterrupt({ untilUs })` writes one.
- A talker's transcript track (`TRANSCRIPT_TRACK`) carries the text of its audio. Read each segment with
  `parseTranscriptSegment` and keep the segments in `createTranscript()`. Cut the transcript on each interrupt with
  `transcript.cut(interrupt, clock.position())`, and show `transcript.linesAt(clock.position())`.
  `buildTranscriptSegment` writes a segment.
- `createEchoCancellationLoopback(context, node)` plays a node through a local WebRTC loopback, so Chromium's echo
  canceller hears it.
- `input.playbackRate`, from 0.5 to 2, lets a player that owns its latency nudge it.
- An input's clock can be the player's own `AudioInputClock`. Each report passes it the input's stats, including
  `playStarts`, `heldUntilUs`, and `dryAtUs`.
- For a quick join, `warmAudioPlayer(context)` loads what the player waits for (the worklet module and libopus) ahead of
  it, and `createFrameHold()` keeps a frame reader's frames until the input exists, so the audio can be subscribed with
  the catalog. `input.joinPhases` and `player.joinPhases` record when each step of the start happened. The voice bot
  example's `listenAudio` joins this way.
- `createRenderClock` times an `AudioContext`'s renders on the `performance.now()` clock, for capture and playout alike.

Give an audio-only broadcast's playout clock `AUDIO_ONLY_TARGET_LATENCY_US` (500 ms) as its `targetLatencyUs`. The 2 s
default waits for keyframe intervals.

The player takes structural Web Audio types, so it imports no DOM library. Its tests run under a fake context that runs
the real worklet. See [playing audio](https://www.caprid.com/docs/media/browser/#playing-audio) and
[audio player](https://github.com/caprids/relay-sdks/blob/main/spec/media-layer.md#audio-player).

## Video playout

`createVideoPlayer({ clock, decoderConfig, render })` plays one video track with no UI. It decodes the frames you
push to it with WebCodecs and calls `render(frame)` when the playout clock says each is due. It closes the frames the clock
says to drop.

```ts
import { canvasRenderer, createFrameSequencer, createPlayoutClock, createVideoPlayer, videoDecoderConfigFromTrack } from '@caprid/moq-media';
import { createFrameReader, mediaSubscribeParameters } from '@caprid/relay/media';

const clock = createPlayoutClock(); // one per broadcast, shared with the audio input
const player = createVideoPlayer({ clock, decoderConfig: videoDecoderConfigFromTrack(videoTrack), render: canvasRenderer(canvas) });
const reader = createFrameReader(createFrameSequencer({ clock }), { onFrame: player.push });
subscriber.subscribe({ namespace, track: 'video', parameters: mediaSubscribeParameters('video') }, { ...reader, onError });
```

- `render` borrows the frame. The player closes it when `render` returns, so a hardware decoder never runs out of
  frames. Keep `frame.clone()` to hold one longer.
- `canvasRenderer(canvas)` draws onto an `HTMLCanvasElement` or an `OffscreenCanvas`, sized to the frame.
- `videoDecoderConfigFromTrack(track)` reads the decoder config from a catalog track, with its `rotation` and `flip`
  when the catalog has them, so a browser that supports them draws a portrait clip upright.
- The player waits for a keyframe at the start, after a decoder error, and after a `resync` or `restart`, which also
  reset the decoder and close the frames waiting. `player.reset()` does the same at once, for a restart the app hears
  of before the next frame, such as a supervised want's `onRestarted`. `player.configure(decoderConfig)` switches the
  config from the next keyframe, as at a rendition switch.
- The player reports a decoder that fails before its first frame, or with `NotSupportedError`, once. It then decodes
  nothing until `player.configure(decoderConfig)`.
- Share the clock with the audio input so audio drives the video. Without audio, the clock paces it by the wall clock.
- It uses only `VideoDecoder`, `EncodedVideoChunk` and timers, so it runs in a dedicated worker as it is.
- `player.stats` counts frames decoded, shown, dropped by the clock, and skipped before a keyframe. `player.joinPhases`
  records when the first frame was pushed, decoded, and shown.

See [playing video](https://www.caprid.com/docs/media/browser/#playing-video) and
[video player](https://github.com/caprids/relay-sdks/blob/main/spec/media-layer.md#video-player).

## Stability

Before 1.0, a minor version can break the API. This package releases together with `@caprid/relay` at the same version.
See the [changelog](https://github.com/caprids/relay-sdks/blob/main/ts/CHANGELOG.md).

## Documentation

- [TypeScript API reference](https://www.caprid.com/docs/reference/typescript/caprid/moq-media/readme/): generated from
  the source with TypeDoc.
