# Browser audio and video

`@caprid/relay-browser` publishes and plays live video and audio in a browser page. You need no media server and no WebRTC.

```sh
npm install @caprid/relay @caprid/relay-browser @caprid/moq-media
```

```ts
import { canvasRenderer } from '@caprid/moq-media';
import { connectSupervisedPublisher, connectSupervisedSubscriber } from '@caprid/relay';
import { publishBroadcast, voiceConstraints, watchBroadcast } from '@caprid/relay-browser';

// Publish a camera and a microphone.
const media = await navigator.mediaDevices.getUserMedia({ video: true, audio: voiceConstraints });
const publisher = await connectSupervisedPublisher({ namespace: ['room', roomId, myId], getToken });
const broadcast = publishBroadcast(publisher, {
  video: media.getVideoTracks()[0],
  audio: media.getAudioTracks()[0],
  presence: { name: 'Ada' },
});

// Watch somebody else. Create or resume `context` in a click.
const subscriber = await connectSupervisedSubscriber({ getToken });
const watcher = watchBroadcast(subscriber, ['room', roomId, theirId], {
  render: canvasRenderer(canvas),
  audio: { context, echoCancellation: true },
});
```

Both sides go on after a dropped connection. The [GUIDE](../../ts/GUIDE.md#publishing-media) explains the options, publishing voice, and [what a viewer who falls behind sees](../../ts/GUIDE.md#watching-a-broadcast). The [WebCodecs example](../../ts/examples/webcodecs/README.md) is a small room with a roster and mute.

The rest of this guide covers the building blocks, for an application that runs its own encoder or player.

For existing media files rather than live camera/mic capture, add [`@caprid/moq-mediabunny`](../../ts/packages/moq-mediabunny/README.md).

## Publishing with your own encoder

A media broadcast consists of:
1. A **catalog track** describing available tracks and their decoder configurations (MSF format).
2. One or more **media tracks** (`video`, `audio`, or alternate renditions) carrying LOC-framed encoded chunks.

Use `createCatalogService` to re-send the catalog whenever relay demand starts (or `createDocumentService` if the catalog changes, for example with the resolution), and `createFrameWriter` to map encoded frames onto MOQT groups (one group per GOP for video; 100 ms groups with `grouping: 'duration'` for audio, where each frame needs `timestampUs` or a LOC Timestamp).

```ts
import { buildMsfCatalog, chunkToLocFrame, locTrackProperties } from '@caprid/moq-media';
import { connectSupervisedPublisher } from '@caprid/relay';
import { createCatalogService, createFrameWriter, mediaTrackProperties } from '@caprid/relay/media';

const publisher = await connectSupervisedPublisher({ namespace, getToken });
const catalogTrack = publisher.registerTrack({ track: 'catalog' });
const videoTrack = publisher.registerTrack({
  track: 'video',
  trackProperties: [
    ...locTrackProperties(),
    ...mediaTrackProperties('video', { keyframeIntervalUs: 2_000_000 }),
  ],
});

let forceKeyframe = false;
const writer = createFrameWriter(videoTrack, {
  onKeyframeNeeded: () => {
    forceKeyframe = true;
  },
});

// Inside your VideoEncoder output callback:
void writer.write(chunkToLocFrame(chunk, { videoConfig })).then((outcome) => {
  if (outcome.kind === 'ended') stop(outcome.error);
});
```

### Avoid the catalog-demand deadlock

Viewers subscribe to the catalog first, read the track list, and only then subscribe to `video`—which is what creates demand on `video`. If your catalog waits for the encoder's first decoder config, and your encoder waits for `videoTrack.hasDemand`, neither ever starts.

For H.264, `buildMsfCatalog` needs the avcC from the first decoder config and throws without it, so encode unconditionally until that config arrives and publish the catalog before gating on demand. (A codec whose catalog entry needs no init data, such as VP8, can instead build the catalog up front from known encoder settings.)

```ts
// Encode until the catalog has been published, then encode only while someone is watching.
if (!catalogPublished || videoTrack.hasDemand) {
  encoder.encode(frame, { keyFrame: forceKeyframe });
  forceKeyframe = false;
}
```

`writer.write(frame)` resolves to an outcome (`'sent'`, `'skipped'`, `'stale'`, `'dropped'`, `'interrupted'`, or `'ended'`) rather than rejecting on transient delivery issues, so you can call it from a WebCodecs output callback without awaiting. When more than `maxBacklog` frames wait behind the active write (default `8` for video with deltas; unbounded by default for audio), the writer drops waiting frames and calls `onKeyframeNeeded`.

### Self-paced publishers: avoid catch-up bursts after a stall

Live camera and microphone capture is already wall-clock paced upstream, so a brief main-thread stall does not produce a catch-up burst. This matters for **synthetic or file-backed publishers** that drive their own pacing loop (for example, a Node server streaming recorded files or generated channels): because `maxBacklog` defaults to `8` for video, a loop that stalls (such as during a GC pause) and then bursts more than 8 frames to catch up will overflow the backlog, drop the waiting frames and the open GOP, and wait for the next keyframe.

- Advance your timer from `now` and skip missed ticks instead of looping to catch up.
- For multi-channel server publishers that can tolerate more queuing, raise `maxBacklog`.
- Watch event-loop lag (for example with `monitorEventLoopDelay` in Node) so stalls surface before they drop frames across every channel at once.

The [bring-your-own-encoder example](../../ts/examples/own-encoder/README.md) puts these pieces together in one file.

## Subscribing and sequencing frames

Read the catalog first, with `parseMsfCatalog`. If you write the catalog reader yourself, skip objects whose `status` is not `'normal'`: they are empty, only mark the end of a group or of the track, and make `parseMsfCatalog` throw.

Objects on different group streams can arrive out of order after packet loss. Combine three pieces per broadcast:

- **`createPlayoutClock()`** (`@caprid/moq-media`): shared timeline across all tracks of a broadcast. Audio is the master clock; without audio, it paces by wall clock. For audio-only broadcasts, pass `{ targetLatencyUs: AUDIO_ONLY_TARGET_LATENCY_US }` (500 ms) so a delay increase resyncs in 500 ms instead of the 2 s video default (`watchBroadcast` does this for you).
- **`createFrameSequencer({ clock })`** (`@caprid/moq-media`): reorders objects into decode order and drops late frames against `clock`. Use `grouping: 'frame'` for audio. This is unrelated to the frame writer's `grouping`, which is best set to `'duration'` for audio, and never to `'frame'`.
- **`createFrameReader(sequencer, { onFrame })`** (`@caprid/relay/media`): returns subscription handlers you spread straight into `subscriber.want(...)` or `subscriber.subscribe(...)` (keep `drainMs` at `0`).

Always pass `mediaSubscribeParameters('audio' | 'video')` on media subscriptions so the relay prioritizes audio (`16`) ahead of video (`96`) on a congested downlink.

The SDK uses WebTransport in every browser unless you configure otherwise. If your page supports Safari, configure `createWebSocketTransport()` from `@caprid/relay-websocket` as `createTransport` for Safari, not `withWebSocketFallback()`: each group travels on its own unidirectional stream, so audio in 100 ms groups (`grouping: 'duration'`, about 10 streams/s) uses up Safari's fixed WebTransport incoming stream limit in roughly 5 to 12 minutes, and one group per frame (about 47 streams/s for AAC) in a minute or two, and then stalls silently ([Safari](connecting.md#safari)).

```ts
import { createFrameSequencer, createPlayoutClock } from '@caprid/moq-media';
import { createFrameReader, mediaSubscribeParameters } from '@caprid/relay/media';

const clock = createPlayoutClock();

const videoReader = createFrameReader(createFrameSequencer({ clock }), {
  onFrame: videoPlayer.push,
});
const audioReader = createFrameReader(createFrameSequencer({ clock, grouping: 'frame' }), {
  onFrame: audioInput.push,
});

subscriber.want(
  'video',
  { namespace, track: 'video', generations: true, parameters: mediaSubscribeParameters('video') },
  { ...videoReader, onError },
);
subscriber.want(
  'audio',
  { namespace, track: 'audio', generations: true, parameters: mediaSubscribeParameters('audio') },
  { ...audioReader, onError },
);
```

## Playing audio

`createAudioPlayer({ context })` decodes Opus frames in an `AudioWorklet` with an adaptive jitter buffer, libopus WebAssembly loss concealment (and in-band FEC recovery when the publisher enables `opus: { useinbandfec: true, packetlossperc: 10 }`), and automatic `clock.reportAudio(...)` updates.

Create one `AudioPlayer` per `AudioContext`, and add one `input` per speaker:

```ts
import {
  AUDIO_ONLY_TARGET_LATENCY_US,
  audioDecoderConfigFromTrack,
  createAudioPlayer,
  createFrameHold,
  createFrameSequencer,
  createPlayoutClock,
  type SequencedFrame,
  warmAudioPlayer,
} from '@caprid/moq-media';
import { createFrameReader, mediaSubscribeParameters } from '@caprid/relay/media';

// Inside the user's click handler (an AudioContext created outside a gesture stays suspended):
const context = new AudioContext({ sampleRate: 48_000, latencyHint: 'interactive' });
const warm = warmAudioPlayer(context); // preloads AudioWorklet + libopus Wasm during connect
warm.catch(() => {});

const clock = createPlayoutClock({ targetLatencyUs: AUDIO_ONLY_TARGET_LATENCY_US });
const hold = createFrameHold<SequencedFrame>();
const reader = createFrameReader(createFrameSequencer({ clock, grouping: 'frame' }), {
  onFrame: hold.push,
});

// Subscribe to audio immediately in parallel with fetching the catalog:
subscriber.want(
  'audio',
  { namespace, track: 'audio', generations: true, parameters: mediaSubscribeParameters('audio') },
  { ...reader, onError },
);
const audioTrack = await readCatalogAudioTrack(subscriber);

await warm;
const player = await createAudioPlayer({ context });
player.output.connect(context.destination);

const input = player.addInput({
  clock,
  decoderConfig: audioDecoderConfigFromTrack(audioTrack),
  // Raise the jitter floor (default 20 ms) if main-thread stalls or network jitter cause frequent underruns:
  // minJitterTargetUs: 80_000,
});
hold.release(input.push);
```

For non-Opus codecs such as AAC (`mp4a.40.2`) or FLAC, which have no packet-loss concealment, `createAudioPlayer` automatically starts with a 250 ms jitter buffer (`minJitterTargetUs: 250_000`) and disables latency trimming (`trimLatency: false`). Pass `audioPlayoutDefaults(audioTrack.codec).reorderWindowUs` (150 ms for non-Opus, 0 for Opus) to `createFrameSequencer` so out-of-order frames are held rather than dropped.

For microphone echo cancellation and neural noise suppression before encoding, see [Audio processing](voice.md#audio-processing-echo-cancellation-and-noise-suppression).

Check your [Content Security Policy](connecting.md#content-security-policy): `script-src` needs `blob:` (for the worklet) and `'wasm-unsafe-eval'` (for libopus Wasm). Without `'wasm-unsafe-eval'`, the player silently falls back to WebCodecs without loss concealment (`player.joinPhases.opusLoadedUs === null`).

## Playing video

`createVideoPlayer({ clock, decoderConfig, render })` decodes video frames with `VideoDecoder` and calls `render(frame)` when `clock.due(...)` says each frame is due. Pass `canvasRenderer(canvas)` for an `HTMLCanvasElement` or `OffscreenCanvas`:

```ts
import {
  canvasRenderer,
  createFrameSequencer,
  createPlayoutClock,
  createVideoPlayer,
  videoDecoderConfigFromTrack,
} from '@caprid/moq-media';
import { createFrameReader, mediaSubscribeParameters } from '@caprid/relay/media';

const player = createVideoPlayer({
  clock, // shared with audioInput for A/V sync
  decoderConfig: videoDecoderConfigFromTrack(videoTrack),
  render: canvasRenderer(canvas),
});

const reader = createFrameReader(createFrameSequencer({ clock }), { onFrame: player.push });
subscriber.want(
  'video',
  { namespace, track: 'video', generations: true, parameters: mediaSubscribeParameters('video') },
  { ...reader, onRestarted: () => player.reset(), onError },
);
```

- **Frame ownership**: `render` borrows the `VideoFrame`; the player closes it immediately when `render` returns. If you keep a frame, call `frame.clone()` and close the clone yourself.
- **Switching renditions**: call `player.configure(newDecoderConfig)` before the new track's cutover keyframe arrives (see [Switching tracks & layers](switching-tracks.md)).
- **Dedicated workers**: `createVideoPlayer` uses only WebCodecs and timers, so it runs inside a Web Worker rendering to a transferred `OffscreenCanvas` (using its own wall-clock `PlayoutClock`).

## Presence and mute state

Do not guess whether a remote camera or microphone is muted by timing gaps between decoded frames; a frame gap looks the same as a network stall. Instead, publish each participant's mute state and follow the room roster. `publishBroadcast` publishes it for you: pass `presence: { name: 'Ada' }`, and the document gets a `media` key such as `{ main: { video: 'on', audio: 'muted' } }` that follows every mute. Viewers read it with `createPresenceView`, as the [WebCodecs example](../../ts/examples/webcodecs/README.md) does.

Without `publishBroadcast`, publish the state with `publishPresence` and follow the room roster with `createPresenceView`, both from `@caprid/relay/media`:

```ts
import { createPresenceView, publishPresence } from '@caprid/relay/media';

interface ParticipantState {
  name: string;
  audioMuted: boolean;
  videoMuted: boolean;
}

// Publish your state on your supervised publisher (under [...prefix, myId]).
const me = publishPresence<ParticipantState>(publisher, {
  name: 'Ada',
  audioMuted: false,
  videoMuted: false,
});

// Call me.update(...) when the user toggles mic or camera mute.
function setAudioMuted(audioMuted: boolean) {
  me.update({ ...me.document, audioMuted });
}

function parseParticipant(value: unknown): ParticipantState {
  const { name, audioMuted, videoMuted } = value as Partial<ParticipantState>;
  if (typeof name !== 'string' || typeof audioMuted !== 'boolean' || typeof videoMuted !== 'boolean') {
    throw new TypeError('invalid participant state');
  }
  return { name, audioMuted, videoMuted };
}

// Follow everyone under the room prefix and render who is present and muted.
const roster = createPresenceView(
  subscriber,
  { prefix: ['room', roomId], parse: parseParticipant },
  {
    onChanged: ({ present }) => {
      const members = [...present.values()].filter((member) => !member.stale);
      renderRoster(
        members.map((member) => ({
          id: member.id,
          name: member.document.name,
          audioMuted: member.document.audioMuted,
          videoMuted: member.document.videoMuted,
        })),
      );
    },
  },
);
```

`publishPresence` sends updates only when the encoded JSON changes, and resends on a 2 s heartbeat so `createPresenceView` marks frozen or disconnected peers stale after 6 s. Close the publisher (`await publisher.close()`) to leave cleanly, and call `roster.close()` when unmounting the view. For heartbeats, staleness events, typed tracks, and the Python equivalent, see [Discovery and presence](discovery-presence.md#presence-metadata-and-fast-staleness-detection).

See [Media layer specification](../../spec/media-layer.md) for the exact sequencer, audio player, and video player contracts.
