# Publish and watch live video and audio with WebCodecs

This example is a small room. Each tab can publish a picture and the microphone, and it lists and plays
everyone else in the room. [`page.ts`](page.ts) is the whole application. `@caprid/relay-browser` does the
media work. [`test-pattern.ts`](test-pattern.ts) draws the picture, a sweeping bar that flashes white once a second.

```sh
RELAY_TOKEN=... mise run ts:example:webcodecs -- --namespace acme/webcodecs
```

[`serve.mjs`](serve.mjs) serves the page on http://127.0.0.1:8321, a secure context as WebTransport needs.
Click Publish in one tab. Open the page with `?watch` in another tab, and it starts watching without a click.
The video plays, and the audio waits for the Sound button, because a browser keeps an `AudioContext` suspended
until the user clicks something.

Without `--namespace`, the room is `RELAY_NAMESPACE_PREFIX` (or `relay-sdk-example`) plus `webcodecs`.
By default the room is inside your token's root. If you set `RELAY_URL`, include the root in it
(`https://relay.mux.global/<root>`) or start the namespace with it. Otherwise the tabs connect but do not see each
other. `--room` roots the endpoint with `roomEndpoint` at the fields you give, so start those with the token's root
too. `--port` picks another port. With `RELAY_TOKEN` set, the
page holds the token. The server listens on the loopback interface only and never prints the token. Without
`RELAY_TOKEN`, paste a token into the page.

## What to copy

- **Publishing.** The Publish handler passes two `MediaStreamTrack`s and a supervised publisher to
  `publishBroadcast`. The picture comes from `canvas.captureStream(30)`. Use a camera track from `getUserMedia`
  in its place.
- **Mute.** The Mute and Stop video buttons call `replace(kind, null)`, and call it again with the track to
  undo that. Encoding stops, and the track stays in the catalog.
- **The roster.** `publishBroadcast` publishes the page's name in a presence document and adds the state of each
  track to it. `createPresenceView` reads everyone's document, so the page shows who is muted without guessing
  from missing frames.
- **Watching.** Each participant in the roster gets a tile with a `watchBroadcast` of its own. All of them borrow
  one supervised subscriber.
- **Leaving.** Stop closes the broadcast before the publisher. The broadcast sends an end catalog, so a viewer
  gets `ended`. The roster then reports that the participant left. A viewer whose network stalls gets `stalled`
  instead. So does a viewer of a participant whose connection drops. The roster removes that participant's tile, and
  adds a new one when the participant is back.
- **The transport.** `createTransport` in `page.ts` picks WebSocket in Safari, whose WebTransport
  [stops receiving after some minutes](../../GUIDE.md#safari), and `withWebSocketFallback()` elsewhere, which moves to
  WebSocket where WebTransport is missing or cannot connect. The check for Safari is the page's own. The log names the
  transport each side connected over. Open the page with `?websocket` to force WebSocket. The link to open a watcher
  keeps it.

Both connections are supervised. When one drops, it comes back, and the page goes on publishing and watching.
The page only logs it.

## Limits

- **Background tabs.** Browsers throttle timers in a background tab, and the package captures video on a timer.
  The video a hidden tab publishes can slow to about a frame a second. Its audio goes on.
- **WebSocket.** Over WebSocket one lost packet holds up every track until TCP sends it again.

## Other starting points

- [Bring your own encoder](../own-encoder/README.md) publishes a canvas with a `VideoEncoder` you configure.
- The [voice bot page](../voice-bot/README.md) publishes a microphone and plays a bot that can be interrupted.
- The [Mediabunny example](../mediabunny/README.md) publishes the video of an MP4 file.

## Tests

`mise run ts:test:webcodecs-page` opens two tabs on the page and clicks through it on the Relay
(`RELAY_TOKEN`): mute and unmute, both tabs' connections dropped, and one participant leaving.
`WEBCODECS_PAGE_BROWSER=firefox` runs it in Firefox, and `WEBCODECS_PAGE_WIRE=websocket` over WebSocket.
With `WEBCODECS_PAGE_WIRE` set to `missing`, `blocked` or `safari`, the test checks that the page picks WebSocket by
itself: without WebTransport, with WebTransport that cannot connect, and with Safari's user agent.
