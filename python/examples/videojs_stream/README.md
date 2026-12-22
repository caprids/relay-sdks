# Stream video to Relay for a browser player

`stream.py` publishes a live H.264 stream (and optional Opus audio) to a Relay namespace in the
shape the Video.js v10 MoQ engine expects. That engine is unreleased: no published Video.js version
plays MoQ yet. To watch the stream today, use `watchBroadcast` from `@caprid/relay-browser`
([below](#watch-it)).

By default it generates a test pattern (color bars, a bouncing square, and a clock so you can
read the glass-to-glass delay), with a short beep whenever the square hits a wall so you can check
audio and video sync by ear. Unmute the player and compare each beep with the square's bounce. The
first beep is at two seconds. With `--input` it transcodes a media file instead.

Media encoding uses PyAV's bundled FFmpeg (libx264, libopus), installed by the workspace's
`examples` dependency group. No system ffmpeg is needed.

## Run it

```sh
RELAY_TOKEN=... mise run python:example:videojs -- --namespace demo/tv
```

Replace `demo/tv` with a namespace of your own. It is relative to your token's root, here
`acme`, where the script connects unless you pass `--url` or set `RELAY_URL`.

## Watch it

Play the stream in a page of your own with
[`@caprid/relay-browser`](../../../ts/packages/relay-browser/README.md). The page supplies a `<canvas>`
and a `getToken` function. Its token needs the same root as the script's and must allow subscribing to
the namespace:

```ts
import { canvasRenderer } from '@caprid/moq-media';
import { connectSupervisedSubscriber } from '@caprid/relay';
import { watchBroadcast } from '@caprid/relay-browser';

// Run this in an async click handler, so the browser lets the audio play.
const context = new AudioContext({ sampleRate: 48_000 });
const subscriber = await connectSupervisedSubscriber({ getToken });
watchBroadcast(subscriber, ['demo', 'tv'], {
  generations: false, // this script publishes at the namespace itself
  render: canvasRenderer(canvas),
  audio: { context },
});
```

If you gave the script a `--url`, `RELAY_URL` or `--room`, connect the subscriber to the same endpoint. A viewer that
joins an active publisher later starts at the current GOP. Restarting a publisher on the same namespace
does not guarantee that attached viewers switch to the replacement. See
[Publisher replacement](#publisher-replacement).

The script also prints the source URL that the Video.js engine will take:

```
player url             src=moqt://relay.mux.global/acme#msf:demo-tv--catalog&c4m=<RELAY_TOKEN>
moqt://relay.mux.global/acme#msf:demo-tv--catalog&c4m=eyJ...   (only with --show-token)
```

You need it only with a development build of the engine. Add `--show-token` for the second line, the
complete URL with your token in it.

## Options

| Flag | Meaning |
| --- | --- |
| `--url URL` | Relay endpoint (default `RELAY_URL`, or `https://relay.mux.global` at your token's root) |
| `--room FIELDS` | Append these slash-separated fields to `--url` with `room_endpoint`, or with no URL to the bare default relay, where they must start with your token's root. `--namespace` is then relative to them |
| `--input FILE` | Transcode a media file. Video is scaled to `--width` by `--height`, and the file's audio becomes Opus with `--audio auto` |
| `--loop` | Loop the input file |
| `--width`, `--height`, `--fps`, `--bitrate`, `--gop` | Test-pattern size and encoder settings (defaults 640x360, 30 fps, 1.5 Mbit/s target, 1 s GOP) |
| `--rate-control abr\|cbr` | `abr` (default) sets a content-dependent bitrate target. `cbr` adds filler to approach the requested video bitrate, for bandwidth tests |
| `--audio auto\|tone\|off` | `auto` (default) uses the file's audio, or wall-hit beeps for the pattern. `tone` plays a 440 Hz sine. `off` sends video only |
| `--duration SECONDS` | Stop after a while (default: until Ctrl-C) |
| `--on-track-end stop\|continue` | What to do if a track closes mid-run. `stop` (default) fails the run. `continue` keeps publishing the surviving tracks |
| `--verify` | Also subscribe in-process and report the catalog, groups, keyframes, and timestamps received |
| `--show-token` | Print the player URL with the token filled in |

## Bitrate and bandwidth tests

The default `--rate-control abr` asks x264 for an average bitrate. Simple content can use far less:
color bars at the 1.5 Mbit/s target may encode to roughly 130 kbit/s. The target is not a guaranteed
rate or a strict peak limit. Use `--rate-control cbr` for bandwidth and congestion tests:

```sh
RELAY_TOKEN=... mise run python:example:videojs -- --namespace demo/tv \
  --rate-control cbr --bitrate 1500000 --audio off --duration 30
```

CBR enables a one-second VBV buffer and H.264 HRD/filler NALs. Encoded video approaches the target
over several seconds, and startup and individual frames can vary. Audio and transport overhead are
additional. A viewer must subscribe before the example publishes media, and backpressure or skipped
frames can still reduce the delivered rate. `--input` keeps the file's frame timing, so a source with
irregular timing can differ from the encoder's configured `--fps` rate.

`media progress` and `finished` print `encodedVideoKbps` / `encodedAudioKbps` and
`publishedVideoKbps` / `publishedAudioKbps`. These are cumulative payload kilobits per wall-clock
second since the producer started (including startup, skipped frames, and shutdown). Published rates
count completed writes. They exclude protocol overhead and do not prove receiver delivery. Compare
encoded and published rates to distinguish a compressible source from absent demand or a slow link.

`--duration` ends successfully after a normal deadline, including cancellation of a write in flight.
An unrelated encoder or publishing error still fails the run even if it coincides with the deadline.

## What goes on the wire

| Track | Shape |
| --- | --- |
| `catalog` | One MSF `draft-01` catalog JSON per group, re-sent whenever the relay subscribes again. Viewers who join while the relay stays subscribed get the relay's cached copy. Lists the `video` (and `audio`) tracks with `packaging: "loc"`, the `avc1.PPCCLL` codec string derived from the encoder's SPS, and the avcC decoder configuration inline in `initDataList`. |
| `video` | LOC-packaged H.264 in AVCC form (length-prefixed NAL units, parameter sets out of band). One MOQT group per GOP: object 0 is the keyframe, later objects the P-frames. Object properties: Timestamp (0x10, Unix-epoch microseconds: media time 0 is pinned to the system clock at start), Timescale (0x08), and Video Config (0x0D, the avcC) on keyframes. |
| `audio` | LOC-packaged Opus at 48 kHz stereo, 20 ms frames in 100 ms groups (every audio frame is a random-access point). |
| `timeline` | msf-01 §7 media timeline, announced in the catalog with `packaging: "mediatimeline"`. Each video group that went out adds a record `[mediaTimeMs, [group, 0], wallclockMs]`, and each new group of this track carries every retained record (up to 512) as one JSON document. Every track is stamped in Unix-epoch microseconds, so a record's media time and wall-clock time are the same capture time. |

The table describes what this publisher sends. The relay preserves the declared track timescale
and object timestamps, and drops the object-level Timescale and Video Config properties. The example
retains those properties for consumers that support them. Playback relies on the catalog's
`initDataList` for decoder configuration. See
[Relay property handling](../../../spec/behavior.md#relay-property-handling).

All four tracks declare Timescale = 1,000,000 as a track property, matching the Video.js publisher.
Video is written only while the relay has a live subscription for the track. Each new upstream
subscription, including one that replaces the relay's previous subscription, makes the encoder force
its next frame to an IDR, so the subscription starts at a keyframe produced for it rather than
waiting up to a whole GOP. The TypeScript `webcodecs` example does the same. Frames already queued
go first and the writer skips the deltas ahead of the forced keyframe. A subscription that changes
mid-GOP resets that group and resumes at that keyframe. The encoder runs `libx264` `veryfast` /
`zerolatency` with a fixed GOP and no B-frames so timestamps are monotonic. Each forced IDR restarts
the GOP count, so the keyframe cadence shifts with every new upstream subscription.

## Recovering from a slow or interrupted uplink

Audio and video have independent writer tasks. A blocked audio frame cannot hold up video, and
neither track builds an unlimited backlog. The producer hands each batch to the event loop before
encoding the next one, so pending thread callbacks cannot become another unbounded queue.

| Buffer | Maximum queued frames | Maximum queued payload | Stale after |
| --- | --- | --- | --- |
| Video | 120 | 16 MiB | One GOP (`--gop`, default 1 second) |
| Audio | 100 | 1 MiB | 250 ms |

The first limit reached triggers discard. These bounds cover queued payloads. The encoder and one
write in flight per track also use memory. Lag is measured against the producer's monotonic start
clock and each frame's media timestamp. Old audio is discarded individually. A video overflow or
stale frame resets the current GOP, skips its dependent frames, and resumes at a fresh keyframe.
Timestamps keep their original timeline. The publisher does not replay an outage at reduced speed.

The group mapping itself is the SDK's: each track has a `FrameWriter` from `caprid_relay.media`
(`grouping="keyframe"` for video, `"duration"` for audio, so audio goes out in 100 ms groups
rather than one group per frame), and the queue's age check is handed to it as the `stale` predicate, which the writer consults
again after a blocked write so what went stale behind it is dropped before it is sent. A five-second
group-operation deadline resets an interrupted audio frame or video GOP while keeping the track
usable. Once the link recovers, audio resumes with recent frames and video with the next usable
keyframe. A connection that closes still ends the run. This example does not reconnect.

Every second a `media progress` line reports queued frame counts, current lag (including a blocked
write), cumulative sent/skipped/dropped/stale counts, and the maximum observed lag. `staleVideo` and
`staleAudio` include buffer overflow and frames discarded while waiting for a recovery keyframe.
The shutdown path joins the producer and drains both queues so its final encoded frames are counted.

## Publisher replacement

Starting this script again on the same namespace does not recover attached viewers: the relay
never moves an existing subscription to the replacement publisher. When the script stops and its
connection closes, whether on `--duration` or Ctrl-C, viewers' subscriptions end within 0.1 s.
Killing the process (SIGKILL, or a lost host) leaves them silent, with their subscriber connections
open, until the relay's QUIC idle timeout ends them about 11 s later. Subscribes in that interval
are accepted but may serve only the killed publisher's cached last object, even after a restarted
script has announced, because the relay does not prefer the newer announcement. After a clean
stop, new subscribes fail with request error 16 `unroutable` until the restarted script announces,
and are served by it at once from then on. Do not run two copies on one namespace: the relay sends
new viewers to one of them effectively at random.

A player should report stalls using its own media-progress check, retire the old subscription under
an explicit trailing-data policy, and retry with backoff and a total recovery deadline. After a
publisher generation changes, it should reload the catalog and resume at a usable keyframe. A
`ready` connection alone does not establish that media is advancing. See the shared
[publisher recovery guide](../../../spec/publisher-recovery.md) for the callback semantics, retry
policy, and the option of switching viewers to a fresh generation-specific namespace.

## When a track ends under you

The catalog is served by the SDK's `CatalogService`: one single-object write per relay
subscription, retried after a one-second pause while demand remains, with only the current document
kept. The `timeline` track is served the same way by `DocumentService`, which also sends each new
document while the relay is subscribed. A clean finish (the `--duration` deadline, or a file without `--loop` running out) ends the
broadcast as msf-01 §11.3 describes: the media tracks close, then the end-of-broadcast catalog
(`isComplete: true`, no tracks) goes to current catalog viewers, then the catalog track closes. The
deadline leaves the publisher connection open for that. A failure or Ctrl-C does not send it.
Failed writes and media groups reset their stream and keep the track open while the publisher
connection remains open. The frame writer reports such a frame as interrupted and the example counts
it as skipped. Shutdown cancels the pause. Data that already reached the relay cannot be withdrawn.
A closed track or connection is terminal. The SDK decides that from the error code or the writer's
`closed` state after a failure (`has_demand` cannot distinguish a closed track from one with no
current subscribers) and reports the frame as ended. The example's policy below takes it from there.

An ended track is reported once, with the error, on its own `audio track ended` / `video track ended`
/ `catalog track ended` line, and the run then **fails with a non-zero exit**. That is the default
because the catalog still advertises the track: carrying on would serve viewers a stream that
silently no longer matches its own catalog: video with no audio, and no error anywhere. Pass
`--on-track-end continue` to keep publishing the tracks that survived instead. Re-registering the
track on a fresh publisher connection can restore publishing. It does not guarantee that existing
viewers switch to the replacement. The example does not reconnect.

The `finished` summary accounts for every sample the encoder produced, and it is printed even when
the run fails:

```
finished  videoGroups=30 videoObjects=1800 audioObjects=2989 skippedVideo=0 skippedAudio=11 droppedVideo=0 droppedAudio=0 discardedVideo=0 discardedAudio=0 staleVideo=0 staleAudio=0 maxLagSeconds=0.01 catalogSends=1 catalogFailures=0
```

| Counter | Meaning |
| --- | --- |
| `videoObjects`, `audioObjects` | Sent to the relay |
| `skippedVideo`, `skippedAudio` | Not sent because the relay had no subscription for the track, because a write failed before it bound, or because the group they belonged to was reset. The track is fine, and publishing resumes at the next sample or keyframe |
| `droppedVideo`, `droppedAudio` | Not sent because the track had ended. These samples are gone for good |
| `discardedVideo`, `discardedAudio` | Encoded but abandoned while queued or in flight when the run stopped |
| `staleVideo`, `staleAudio` | Discarded because of buffer overflow, excessive age, or waiting for a recovery keyframe |
| `maxLagSeconds` | Largest observed frame age relative to the producer clock |
| `catalogSends`, `catalogFailures` | Catalog documents accepted, and retryable catalog write failures |
| `timelineEntries`, `timelineSends`, `timelineFailures` | Media timeline records added (one per video group sent), documents accepted, and retryable write failures |
| `endedTracks` | Present only when a track ended, listing which |

`--verify` runs an in-process subscriber on the same tracks and prints what a player would see, which
is how the example is checked without a browser. It is a
[supervised subscriber](../../README.md#stay-connected-supervised-connections) whose wants retry the
announce race and resubscribe after a publisher's done, with audio's subscriber priority ahead of
video's (`media_subscribe_parameters`), logging each resubscription as
`verify: resubscribing`, and it waits for the publisher's `announced` and every track's acceptance
before the media starts. The catalog line lists the tracks `parse_msf_catalog`
reads back from the received document (name, packaging, codec, size or sample rate, init-data
bytes). A document it rejects is reported as a problem. Expect `keyframesWithConfig=0`: the relay
omits the Video Config object property, so players configure their decoder from the avcC in the
catalog's `initDataList`. This counter does not indicate a missing publisher configuration or a
decoder failure. Another relay may forward the property.

The viewer also reads the `timeline` track. Each document must hold at most 512 records in group
order, its newest wall-clock time must be within 5 s of when it arrived, and at the end every record
must name a received keyframe's group and that keyframe's timestamp in milliseconds. The summary
reports `timelineObjects`, `timelineEntries` (in the newest document) and `timelineMaxSkewMs`.

The format details come from the Video.js v10 sources (`packages/spf/src/media/moq`: `loc.ts`,
`build-catalog.ts`, `parse-catalog.ts`, `parse-source.ts`) at the revision pinned in
[moq-media/UPSTREAM.json](../../packages/moq-media/UPSTREAM.json).

The format helpers come from the [moq-media package](../../packages/moq-media/README.md). The catalog
and timeline services and the frame writers come from `caprid_relay.media`
([media layer](../../../spec/media-layer.md)). The example itself keeps the encoder, the pacing, the
queues, and the policy for ended tracks.
