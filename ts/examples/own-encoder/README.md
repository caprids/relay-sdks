# Bring your own encoder

[`publish-canvas.ts`](publish-canvas.ts) publishes a canvas through a `VideoEncoder` it configures itself. It uses
`@caprid/relay`, `@caprid/moq-media` and browser APIs, and is the file to copy when
[`publishBroadcast`](../../packages/relay-browser/README.md) does not take your codec, your encoder or your frames.
For a camera or a microphone, use `publishBroadcast`. It also rebuilds a failed encoder, mutes and switches devices.

```ts
import { connectSupervisedPublisher } from '@caprid/relay';
import { createWebSocketTransport, withWebSocketFallback } from '@caprid/relay-websocket';
import { publishCanvas } from './publish-canvas.js';

// WebSocket in Safari, and elsewhere where WebTransport cannot connect. isSafari: your own browser check, as in
// ../webcodecs/page.ts.
const createTransport = isSafari ? createWebSocketTransport() : withWebSocketFallback();
const publisher = await connectSupervisedPublisher({ getToken, namespace: ['demo', 'live'], createTransport });
const stop = new AbortController(); // wire your stop button to stop.abort()
try {
  await publishCanvas(canvas, publisher, { signal: stop.signal });
} catch (error) {
  if (!stop.signal.aborted) throw error;
} finally {
  await publisher.close();
}
```

`watchBroadcast(subscriber, ['demo', 'live'], { render })` plays it.

## The steps

1. **Configure the encoder** with `avc: { format: 'avc' }`, so the decoder's avcC arrives in the output metadata.
2. **Register the tracks.** `mediaTrackProperties` sets the delivery timeouts a live video track needs.
3. **Create a frame writer.** `createFrameWriter` opens a group at each keyframe and bounds its backlog. Its
   `keyframeNeeded` is true after it drops frames and for every new relay subscription, including the first one after
   a reconnect, until a keyframe is written. Ask the encoder once, not at every frame until the keyframe comes out:
   players size their buffers from the time between keyframes.
4. **Turn each chunk into a LOC frame** with `chunkToLocFrame`, and build the catalog from the first decoder
   configuration. Some encoders write an H.264 level that does not exist. `buildMsfCatalog` corrects it in the catalog,
   and the example calls `correctAvcLevel` for the copy each keyframe carries. The catalog is a function of the
   namespace, so each generation of a supervised publisher gets a catalog that names it.
5. **Capture.** Viewers subscribe to the video only after they read the catalog, and the catalog needs the encoder's
   first output. The example therefore encodes until it has the catalog, and after that only while the track has demand.

An encoder error or a changed decoder configuration stops the example. Firefox's H.264 encoder holds its output for
over a second. `publishBroadcast` flushes it, and this example does not.

## Adding audio

Publish audio beside the video with a second frame writer, `createFrameWriter(audioTrack, { grouping: 'duration' })`.
It puts 100 ms of audio in each group, and each frame needs its timestamp. List the track in the catalog's `audio`,
and stamp both tracks from one `createBroadcastClock()`. `captureMicrophone` and `voiceEncoderConfig` from
`@caprid/relay-browser/publish` give you the microphone's samples, timed on that clock, and the encoder settings. Do not
take the encoder's timestamps as they come, because Chromium and Firefox both change them. Keep each block's own
timestamp and match the packets to the blocks.
