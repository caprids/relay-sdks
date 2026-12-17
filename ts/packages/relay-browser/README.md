# Browser media on Relay

`@caprid/relay-browser` publishes and plays Relay broadcasts in a browser. `publishBroadcast` captures
`MediaStreamTrack`s, encodes them with WebCodecs and publishes them as one broadcast that survives reconnects.
`watchBroadcast` reads a broadcast's catalog, lists its feeds and their renditions, and plays the feeds you ask for
with WebCodecs and Web Audio. It handles catalog updates, rendition switches, publisher restarts and generations,
decoder failures, stalls and the end of the broadcast. You don't wire up frame readers, sequencers and decoders
yourself.

Install it next to `@caprid/relay`, at the same version. The package takes `@caprid/relay` as a peer dependency, so
your application and the package share one copy.

```sh
npm install @caprid/relay @caprid/relay-browser
```

## Publishing

```ts
import { connectSupervisedPublisher } from '@caprid/relay';
import { publishBroadcast, voiceConstraints } from '@caprid/relay-browser';

const media = await navigator.mediaDevices.getUserMedia({ video: true, audio: voiceConstraints });
const publisher = await connectSupervisedPublisher({ getToken, namespace: ['room', 'ada'] });
const broadcast = publishBroadcast(publisher, {
  video: media.getVideoTracks()[0],
  audio: media.getAudioTracks()[0],
  presence: { name: 'Ada' }, // published with a `media` key: { main: { video: 'on', audio: 'on' } }
});

const main = broadcast.feed('main');
await main?.replace('video', null); // mute: encoding stops, the catalog entry stays
await main?.replace('video', otherCamera); // device switch: same encoder and track name, scaled to the same size
await broadcast.close(); // an end catalog, then every track closes; the publisher stays yours
```

### A screen share beside the camera

A broadcast can carry several feeds, each a picture and its sound. Add a screen share while the camera keeps running:

```ts
const display = await navigator.mediaDevices.getDisplayMedia({ video: true, audio: true });
const [screen] = display.getVideoTracks();
broadcast.addFeed('screen', { video: screen, audio: display.getAudioTracks()[0], audioProfile: 'music' });
// The browser's own "stop sharing" button ends the track.
screen.onended = () => broadcast.removeFeed('screen');
```

Pass `{ feeds: { main: { video, audio }, screen: { ... } } }` to start with both. A feed name is lowercase letters and
digits, and the tracks of `screen` are `screen-video` and `screen-audio`. You can add a removed feed again under the same
name. If a feed fails, for example because the screen is too large for the browser's encoder, `onEvent` gets
`feed-failed`, and the other feeds keep running.

### What it does for you

- **Defaults.** Video is H.264 Constrained Baseline at the size of the track and at most 30 fps. It has a keyframe
  every 2 s, and its bitrate scales with the size and frame rate. Audio is Opus with voice settings. For tab audio,
  pass `audioProfile: 'music'`. Override any of these with `videoEncoding` and `audioEncoder`.
- **Reconnects.** Pass a `SupervisedPublisher` and the encoders keep running across reconnects and rotations. Each
  viewer gets a catalog naming the generation it is watching, and video resumes at a keyframe.
- **Failures.** The broadcast rebuilds a failed encoder. If the new one encodes differently, the track moves to a new
  name (`video-2`) and the catalog follows, so watchers switch to it.
- **What you handle.** You call `getUserMedia`, choose the devices, handle the user gesture and own the publisher.
  Microphone capture runs in the `audioContext` you pass, or in one the broadcast creates. If your application encodes
  on its own, the package also exports `captureMicrophone`, `voiceConstraints` and `voiceEncoderConfig`.

If you only publish or only watch, import `@caprid/relay-browser/publish` or `@caprid/relay-browser/watch`. Otherwise
some bundlers, including esbuild, keep the watch half's lazily loaded audio player in a publish-only bundle.

## Watching

```ts
import { canvasRenderer } from '@caprid/moq-media';
import { connectSupervisedSubscriber } from '@caprid/relay';
import { watchBroadcast } from '@caprid/relay-browser';

const subscriber = await connectSupervisedSubscriber({ getToken });
const context = new AudioContext();
const watcher = watchBroadcast(subscriber, ['room', 'ada'], {
  render: canvasRenderer(canvas),
  audio: { context },
  onEvent(event) {
    if (event.type === 'error' && event.fatal) showError(event.error);
  },
});

// Later, from a click: the audio waits until the context runs.
button.onclick = () => context.resume();

const main = watcher.feed('main');
main?.renditions; // [{ name: 'video-360p', width: 640, height: 360, ... }, ...]
main?.select('video-180p'); // switches at the next keyframe; `main.active` follows
main?.pause(); // stops the media; the catalog stays followed
watcher.close(); // unwants only the watcher's own keys
```

### Picture-in-picture

`watcher.feeds` follows the catalog, and the `feeds` event says which feeds an update `added` and `removed`. Play each one
where you want it:

```ts
const watcher = watchBroadcast(subscriber, ['room', 'ada'], {
  onEvent(event) {
    if (event.type !== 'feeds') return;
    for (const feed of event.added) {
      const canvas = feed.name === 'screen' ? largeCanvas : insetCanvas;
      feed.play({ render: canvasRenderer(canvas), audio: { context } });
    }
    largeCanvas.hidden = !watcher.feed('screen');
  },
});
```

`event.added` holds the feeds of the first catalog too. A feed that comes back after a removal is a new one to play.

### How it behaves

- **Feeds.** A broadcast is one MSF catalog. Each render group in it is a feed, with at most one video track
  (plus its alternates as renditions) and one audio track. A single-feed broadcast's feed is `main`. `watcher.feeds`
  tracks the catalog, and a feed dropped by a catalog update becomes `ended`.
- **Playing.** `feed.play({ render, audio })` wants the feed's tracks at the live edge. `render` receives each decoded
  frame when the playout clock says it is due. Every feed of a broadcast plays on one clock, so feeds shown together
  stay in sync, and video follows the audio. With two feeds' audio playing, the one with the deepest jitter buffer sets
  the pace, and the other waits for it. The `{ render, audio }` options of `watchBroadcast` play the first feed
  with video as soon as the catalog lists it.
- **Renditions.** The watcher lists renditions and switches when you call `select`. It never picks one by itself. A
  switch is make-before-break, so the current rendition plays until the new one's keyframe arrives. When the publisher
  replaces a rendition with a new track, the watcher follows it and keeps it selected.
- **Restarts and failures.** A restarted subscription resets the players, and a move to a newer generation switches
  at a keyframe. The watcher reports a decoder `DataError` and continues playback. A `NotSupportedError`, or a
  decoder that fails before its first frame, stops the feed (`errored`), and `play()` tries again.
- **Stalled and ended.** A feed is `stalled` when no frame was shown for about a second while playing, and returns to
  `playing` with the next frame. The broadcast is `ended` when its end catalog arrives, or when its root has been gone
  for 30 s (with a subscriber that has `publishingRoots`).
- **A publisher that drops out.** A publisher that loses its connection sends no end catalog. Its playing feeds become
  `stalled`, and they play on by themselves when it reconnects. After a crash, a tile therefore stays `stalled` for up
  to 30 s after the relay notices. To remove it sooner, follow the presence roster with `createPresenceView` and close
  the watcher when the member leaves. If your own connection drops, the 30 s
  count starts over from zero once it is back (with a subscriber that has `status`).
- **Audio.** You own the `AudioContext` and the user gesture that starts it. Until the context runs, the feed holds its
  audio back and reports `waitingForGesture`. Set `echoCancellation` when the page also sends a microphone, so
  Chromium's echo canceller hears the audio.
- **Catch-up or continuity.** A viewer can fall behind the live edge, for example when the relay delivers a backlog
  after a stall. `catchUp` (default `true`) decides what happens then:
  - `catchUp: true` drops the backlog and rejoins the live edge. Video resumes at the next keyframe, so the picture
    jumps, but the viewer stays live. This fits interactive applications such as calls and live chat, where lag breaks
    the conversation. Each catch-up is a `restart` event with reason `'catch-up'`, counted in `feed.stats.catchUps`.
  - `catchUp: false` does not skip to live because the viewer fell behind. Frames that arrive too late are dropped, so
    the picture can freeze, until the delay has held steady for the clock's target latency (2 s to start with, or
    500 ms while the broadcast has no video).
    Playback then continues from the late frames. It stays that far behind live for as long as frames keep arriving that
    late. If the backlog clears, the viewer jumps forward. This suits one-to-many viewing, such as a broadcast or
    a watch-along stream, where being live matters less than not skipping ahead after each stall. A Video.js-style
    player usually wants this.

  If you're building a video call, leave it on. If you're building a player for a live stream, pass
  `catchUp: false`.
- **Audio-only broadcasts.** While the catalog lists no video, the watcher uses `AUDIO_ONLY_TARGET_LATENCY_US` (500 ms)
  as the clock's target latency, so late audio catches up after 250 ms instead of 1 s. Adding or dropping video changes
  the target without interrupting the audio. Muted video is still listed, so it doesn't count as dropped.
- **A borrowed subscriber.** Pass a `SupervisedSubscriber`, or a `Pick` of its `want`, `unwant`, `catchUp`, `closed`
  and, optionally, `publishingRoots` and `status`. Make `status` a getter, so the watcher reads its current value. Every
  want key has a prefix (`keyPrefix`), and the watcher never closes or rotates the subscriber.
- **Generations.** By default `namespace` is a supervised publisher's root, and the watcher follows its newest
  generation. Pass `generations: false` for a plain publisher, or a supervised one with `generations: false`.

`onEvent` receives every watcher event: broadcast and feed state changes, rendition lists, the active rendition, the
first frame, frame sizes, waiting for a gesture, restarts with their reason, and errors with their kind and whether
they were fatal. `feed.stats` holds the video player and audio input counters and join phases. `feed.positionUs`
reports the time played since the first frame and pauses while the feed stalls.

## Limits

- **Background tabs.** Browsers throttle timers in a background tab, and video capture runs on a timer. The video a
  hidden tab publishes can slow to about a frame a second. Microphone capture runs on the audio
  thread, so this doesn't affect it.
- **Safari.** Configure `createWebSocketTransport()` from `@caprid/relay-websocket` as `createTransport` in Safari, on
  the publisher and the subscriber. Safari's WebTransport stops receiving after some minutes, with no error.

The [WebCodecs example](https://github.com/caprids/relay-sdks/blob/main/ts/examples/webcodecs/README.md) is a small room
that publishes and watches, with a roster and mute. To run your own encoder, see the
[bring-your-own-encoder example](https://github.com/caprids/relay-sdks/blob/main/ts/examples/own-encoder/README.md).

The players run on the main thread. The package declares no side effects, so a bundler keeps only what you import.

## Stability

Before 1.0, a minor version can break the API. This package releases together with `@caprid/relay` at the same version.
See the [changelog](https://github.com/caprids/relay-sdks/blob/main/ts/CHANGELOG.md).

## Documentation

- [TypeScript API reference](https://www.caprid.com/docs/reference/typescript/caprid/relay-browser/readme/): generated
  from the source with TypeDoc.
