# Talk to a voice bot in the browser

This page is the user's side of the [Python voice bot](../../../python/examples/voice_bot/README.md).
It publishes the microphone alone and plays the bot through `@caprid/moq-media`'s audio player, and
shows the text of each reply as its audio plays. When the user talks over the bot, the bot sends an
interrupt. The player then cuts the reply audio it still holds, and the transcript cuts the words the
bot did not say.

[`talk-to-bot.ts`](talk-to-bot.ts) is the part to copy. It imports [`listen-audio.ts`](listen-audio.ts), which
imports [`read-catalog.ts`](read-catalog.ts). Copy those three files into one directory. They need nothing else from
this repository. Install the packages they and the code below import:

```sh
npm install @caprid/relay @caprid/moq-media @caprid/relay-browser @caprid/relay-websocket
```

```ts
import { connectSupervisedPublisher, connectSupervisedSubscriber } from '@caprid/relay';
import { voiceConstraints } from '@caprid/relay-browser/publish';
import { createWebSocketTransport, withWebSocketFallback } from '@caprid/relay-websocket';
import { talkToBot } from './talk-to-bot.js';

// In a click handler, so the context may play and the microphone prompt shows.
const context = new AudioContext({ sampleRate: 48_000, latencyHint: 'interactive' });
const stream = await navigator.mediaDevices.getUserMedia({ audio: voiceConstraints });
// isSafari is your own check; page.ts has one.
const createTransport = isSafari ? createWebSocketTransport() : withWebSocketFallback();
const publisher = await connectSupervisedPublisher({
  namespace: ['demo', 'voice-bot', 'user'],
  generations: false, // the bot wants this namespace itself
  getToken,
  createTransport,
});
const subscriber = await connectSupervisedSubscriber({ getToken, createTransport });
await talkToBot(publisher, subscriber, {
  signal: hangUp.signal,
  botNamespace: ['demo', 'voice-bot', 'bot'],
  context,
  microphone: stream.getAudioTracks()[0],
  onInterrupt: (interrupt) => console.log('the bot stopped', interrupt.untilUs),
  onRestarted: ({ reason }) => console.log('the bot came back', reason),
});
```

- `createTransport` picks WebSocket in Safari, whose WebTransport
  [stops receiving after some minutes](../../GUIDE.md#safari). Elsewhere it falls back to WebSocket where WebTransport is
  missing or cannot connect.
- `publishBroadcast` from `@caprid/relay-browser` publishes the microphone alone, with the package's voice settings and
  DTX off. DTX sends almost nothing during a silence. The bot decides that the user stopped talking by counting quiet
  frames, so it needs them. `talkToBot` takes a plain publisher too. With a supervised one, the microphone
  comes back after a dropped connection.
- [`listenAudio`](listen-audio.ts) plays the bot's `audio` track with the audio-only target latency. The bot's catalog
  lists the interrupt track, so the listener cuts on each interrupt. `watchBroadcast` does not read the interrupt
  and transcript tracks, so this page keeps a listener of its own. `talkToBot` passes `echoCancellation: true`, so
  playback goes through Chromium's echo canceller and the bot does not hear itself.
- Because the catalog lists the transcript track, the listener keeps the bot's
  [transcript](../../../spec/media-layer.md#transcript-track): `listener.transcript.linesAt(listener.clock.position())`
  is what the bot has said so far, each line marked `cut` where it was talked over.
- `botNamespace` is the bot's root. The bot publishes through a supervised publisher, which serves
  each connection as a new generation one field below the root. The subscriber is supervised too:
  `listenAudio` wants each track with `generations: true`, so the subscriber discovers the root and
  keeps every want on the newest generation. When the bot reconnects as a newer generation, the same
  listener moves to it within a round trip of its announcement. The player drops what it held of the
  old generation and calls `onRestarted`. `onListening` runs once. A crashed generation stays
  announced until the relay's idle timeout, about 11 s, but the newer one takes over as soon as it is
  announced.
- The bot can start before or after the page: the wants wait for it. A listener start that fails,
  such as a catalog with no audio track, goes to `onError` and is tried again a second later.
- One window remains, inside the supervised subscriber: when the relay ends namespace discovery or
  the subscriber reconnects while a crashed generation is still announced, the want can play that
  older generation until the newer one's announcement arrives.

## Run it

[`page.ts`](page.ts) wraps `talkToBot` in a page with Talk and Hang up buttons, and
[`serve.mjs`](serve.mjs) serves it on http://127.0.0.1:8320, a secure context as WebTransport
needs. Start the bot before or after the page, with the same namespace, relative to your token's root:

```sh
RELAY_TOKEN=... mise run python:example:voice-bot -- --namespace demo/voice-bot
RELAY_TOKEN=... mise run ts:example:voice-bot -- --namespace demo/voice-bot
```

Without `--namespace`, both default to `RELAY_NAMESPACE_PREFIX` (or `relay-sdk-example`) plus
`voice-bot`. `--port` picks another port. If you set `RELAY_URL`, include your token's root in
it (`https://relay.mux.global/<root>`), for the bot too. `--room` appends the given fields to
it with `roomEndpoint`, as the bot's `--room` does. With no `RELAY_URL`, start them with your token's root. Open the page with `?websocket` to force WebSocket. The log names the
transport each side connected over.

With `RELAY_TOKEN` set, the page holds the token. The server listens on the loopback interface only
and never prints the token. Without `RELAY_TOKEN`, paste a token into the page.

The status line shows how much of the bot's audio the player has played, its buffer, underruns,
interrupts, and how much they cut. Below it, the bot's words appear as they play, with a dash where
the user talked over the bot. The log says how long after the bot's last audio each interrupt
landed, and when the bot's audio restarted because the bot came back as a newer generation.
