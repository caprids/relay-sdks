# moq-relay interoperability

Both SDKs offer `moqt-22`, then `moqt-20`, and speak whichever the relay selects; moq-relay selects
`moqt-22` from 0.15.0 ([draft-22 LOCATION_FILTER framing](#draft-22-location_filter-framing)).
Their `LARGEST_OBJECT` message parameter is two bare
varints (Group, Object), matching draft-22 §9.20 and moq-relay from **0.14.17** through
**0.17.0** (`SubscribeOk` in `rs/moq-net/src/ietf/subscribe.rs` at tag `moq-relay-v0.17.0`).
Production moved to 0.17.0 on 2026-10-05. As of 2026-10-28, every Caprid relay is in the OCI fleet
(`phx`, `ord`, `iad`, and `fra`), which runs 0.17.7. The Fly relays, `sjc` among them, retired on
2026-10-23. By 2026-10-29 the fleet ran 0.17.9 in all four regions
([stored tracks](#stored-tracks-and-fetch-on-0179) were measured there).
[Upstream fix](https://github.com/moq-dev/moq/pull/3561).

Older moq-relay releases used a length prefix for this parameter. That encoding cannot
be safely auto-detected: coordinate adoption of these SDK builds with the relay upgrade.
Old SDK builds fail on subscriptions to populated tracks after the relay upgrade; these
SDK builds misdecode or reject the old relay's populated-track responses.

`INCLUDE_PROPERTIES` (`0x35`) is one raw byte with no length, matching draft-22 §9.20.21 and
moq-relay **0.17.0** (`Subscribe` in `rs/moq-net/src/ietf/subscribe.rs` at tag `moq-relay-v0.17.0`).
0.15.8 and earlier length-prefixed it. Neither relay version sends it upstream, so only an
application that sets `include_properties` / `includeProperties` on a SUBSCRIBE sees the change.
An SDK build from before 2026-10-05 that sets it
against 0.17.0 gets its whole session closed with PROTOCOL_VIOLATION (0x3) `wrong frame size`
(measured on production on 2026-10-05, 3 of 3); a current build against a relay older than 0.17.0
is misread the other way.

## Draft-22 LOCATION_FILTER framing

Draft-22's one wire change from draft-20 is the LOCATION_FILTER parameter (`0x21`): it opens with a
Location Filter Type that says which fields follow and has no length
([draft-22 §9.20.9](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-9.20.9)).
Draft-20 length-prefixed up to four fields and read the meaning from how many were present
([docs/research/moqt-22-delta.md](../docs/research/moqt-22-delta.md)). The SDKs encode the filter
for the negotiated draft. moq-relay negotiates `moqt-22` from 0.15.0, but through 0.17.2 it frames
LOCATION_FILTER the draft-20 way on every draft from 20 on (`Filter::is_draft20` and
`Param for Filter` in `rs/moq-net/src/ietf/filter.rs` at tag `moq-relay-v0.17.0`). moq-relay
0.17.3 fixed this: it frames the filter by the draft-22 rules on `moqt-22`
([moq-dev/moq#5080](https://github.com/moq-dev/moq/pull/5080), for
[moq-dev/moq#4847](https://github.com/moq-dev/moq/issues/4847)). Every Caprid relay runs 0.17.7
and has the fix. The Fly r1 fleet ran 0.17.0 without it until it retired on 2026-10-23. On 0.17.0 the two spellings are
the same bytes when the field count equals the type and every field is under 128
(`spec/vectors/location-filter.json`), so most filters work; the ones that do not are:

| filter | draft-22 bytes the SDK sends | what moq-relay 0.17.0 does on `moqt-22` |
| --- | --- | --- |
| Next Object (`next-object` / `NextObjectFilter`) | `21 05` | reads `05` as a length and closes the session with PROTOCOL_VIOLATION (0x3) `short buffer` |
| open-ended absolute `{0,0}` | `21 02 00 00` | reads it as Next Object, the draft-20 meaning of those bytes |
| any start group, start object, end delta or end object of 128 or more | type, then multi-byte fields | misreads the length and the fields that follow |

Measured on production (sjc, 0.17.0) on 2026-10-06: a subscription with no filter, the explicit
no-filter type `0x00`, `relative-group` 1 and an absolute start at group 3 were all accepted and
delivered on `moqt-22`; Next Object closed the session as above. The relay's own upstream SUBSCRIBE
to an SDK publisher carries `21 02 00 00` (Next Object, in the draft-20 framing) and a fill of
`21 01 01`, which read under draft-22 as an absolute start at `{0,0}` and a relative start of 1. No
SDK publisher acts on a subscription's filter, so that changes nothing. On `moqt-20` every shape
works, Next Object included. Every Caprid relay now runs 0.17.3 or later. Against an older
relay, a live-edge subscriber uses a relative start of 0 (the next group) rather than Next Object, as the live smoke tests do, or leaves
the filter out.

Publishers still retain no history and advertise no `LARGEST_OBJECT` in SUBSCRIBE_OK (their
TRACK_STATUS_OK does carry it, [below](#track_status-on-moq-relay-main)). The relay's
Next Object + current-group `FILL_PARAMETERS` pull (since 0.14.17, unchanged through 0.17.0, whose
upstream SUBSCRIBE was observed live on 2026-10-05) therefore has no cached publisher
content to fill; the publisher serves subsequent writes. Adding publisher retention and
backfill is a separate feature. The test fixtures send the pull parameters of 0.14.17 to 0.17.0.
An embedder of the TypeScript core that reports a Largest Object makes that fill range nonempty
once the track has content; the core then fails the fill with a reset fill fetch stream and keeps
serving the subscription ([behavior](behavior.md#draft-22-protocol-boundaries)).

## Publisher restarts and resubscription

Measured against production moq-relay 0.17.0 on 2026-10-05 with the Python SDK, three runs per
case and six for a crash (killed or stopped with SIGSTOP); on 0.15.8 on 2026-09-28 the
resubscription rows were measured with TypeScript too. A replacement publisher announced the same
namespace about 1 s after the first one ended.

| how the publisher ends | existing subscriptions | new subscribes |
| --- | --- | --- |
| `close()` on the publisher | done(2) `track ended` within 0.1 s (3 of 3; on 0.15.8 some runs gave 0 `internal error`) | request error 16 `unroutable` until the replacement announces, then served by it at once |
| its connection closes without MoQ cleanup | done(0) within 0.1 s | the same |
| the process is killed or stopped | silent, then done(0) `internal error` after about 11 s (10.9-11.35 s, 6 of 6), the relay's QUIC idle timeout; 30-35 s on 0.15.8 | accepted, but served only the dead publisher's cached last object until the replacement announces; after that, served by the replacement at once in 3 of 6 runs, and in the other 3 still the dead publisher's cached object until the idle timeout |

In every case the existing subscriptions are never moved to the replacement: they end with the old
publisher, and only a new subscribe reaches the new one. Until the idle timeout the relay still
holds the crashed publisher's announcement next to the replacement's, and 0.17.0 does not prefer
the newer of two (see [duplicate announce](#duplicate-announce) below; 0.17.16 and later do), so a
new subscribe can land on the dead one. A crashed peer is noticed only at the QUIC idle timeout, 10 s from 0.17.0
(`DEFAULT_IDLE_TIMEOUT` in `rs/moq-tokio/src/quic.rs:90` at tag `moq-relay-v0.17.0`, upstream
`a834dfdea`; 30 s at 0.15.8).

Re-subscribing to a finished track gets one of two answers, depending on whether its publisher is
still there, and neither delivers new content:

- **The publisher has gone.** Every re-subscribe gets request error 16 `unroutable`, because the
  relay answers `Unroutable` for an ended broadcast (`rs/moq-net/src/model/broadcast.rs:813-830` at
  tag `moq-relay-v0.17.0`).
  A loop that re-subscribes from the done callback runs only at the application's own retry cadence:
  over five publisher generations each subscription got exactly one done and every object arrived
  once (75 / 75), with and without cancelling, at 10 ms and 300 ms retry delays (0.15.8). Against 0.14.17 a
  closing broadcast still served its tracks, so the same loop replayed cached objects and done at
  round-trip cadence; that was the storm reported in issue #21.
- **The publisher stays connected and announced after the track ends cleanly** (its track writer
  closed). The relay keeps a finished track in a live broadcast cached and serves it again by design
  ("Publish new content under a new name", `broadcast.rs:836-850`): every re-subscribe gets
  SUBSCRIBE_OK, the cached last group again, an end-of-track object and PUBLISH_DONE status 2, about
  one round trip (50 ms) after the OK. Re-subscribing from the done callback, with the publisher
  held for 3 s over three track generations (Python rows identical on 0.15.8 and on 0.17.0, 3 of 3
  runs each; TypeScript rows measured on 0.15.8):

  | SDK | retry delay | dones | objects delivered / published |
  | --- | --- | --- | --- |
  | Python | 10 ms | 57 | 99 / 45 |
  | Python | 300 ms | 21 | 63 / 45 |
  | TypeScript | 10 ms | 51 | 93 / 45 |
  | TypeScript | 300 ms | 21 | 63 / 45 |

  A loop that keeps re-subscribing keeps the track cached: with the publisher held for 40 s at a
  300 ms retry delay, it replayed the track 89 times. From 0.17.0 a finished track that nobody reads
  for about 30 s (`TRACK_IDLE_LINGER`, upstream `166f9e87b`) is forgotten, and a subscribe then gets
  request error 16 `not found` while the publisher stays announced, and `unroutable` once it has
  gone (measured on 2026-10-05, 3 of 3: a re-subscribe 1 s after the end was replayed, 36 s after
  it was `not found`).

A done with status 2 does not say on its own why the subscription ended: moq-relay also sends it
when this viewer calls `update()` on a live track
([deviation 4](behavior.md#relay-interop-deviations)). Tell the two apart by what the application
knows:

- **The done followed this subscription's own `update()`.** The track is still live; re-subscribe
  with the new parameters. That is the documented way to change them against moq-relay.
- **The publisher ended the track** (the application knows from the publisher side, its catalog or
  its own discovery). Do not re-subscribe to it: wait for a signal that new content exists (a new
  track name in the catalog, or a new namespace or announce seen through [discovery](#namespace-discovery)),
  and back off any re-subscribe you do make. Publish restarted content under a new track name rather
  than reusing the finished one.

Each `subscribe()` creates an independent request, including its starting location.
It does not resume the preceding subscription. The SDK does not retry automatically
or suppress objects received by new subscriptions.

Applications that follow a restarting publisher should apply these policies:

- Keep at most one pending retry per logical track. Schedule retries for done
  notifications as well as retryable request errors; a delay used only for the
  fresh-namespace rejection does not bound an accepted-subscription/done loop. Cancel pending retries
  when the application stops, changes source, or closes the connection.
- Use capped exponential backoff with jitter and an application retry budget. For
  example, start around 500 ms and grow to a 5 s cap. Do not reset backoff solely on
  `SUBSCRIBE_OK` or a cached object: neither proves that a new publisher is live.
  Reset only on application-defined progress, such as advancing sequence numbers
  from the expected publisher generation. Backoff limits request load; it does not
  eliminate replay or guarantee recovery.
- Treat done as a control notification, not a data-drained signal. Trailing objects
  may arrive afterward. Define how long to drain a retired subscription before
  cancelling it, or explicitly accept losing trailing objects when cancelling
  immediately. Bound the number and lifetime of retired subscriptions.
- If continuity or duplicate suppression matters, put a publisher generation and
  sequence number in the payload and define the application's replay policy.
  Group/object IDs alone are insufficient across restarts because a new publisher
  can restart its counters. Do not discard all lower group IDs as stale.
- Choose subscription location filters to match the application's history needs.
  A new subscription's filter is not an exactly-once resume token across publisher
  generations, and opening another connection is not a cache invalidation guarantee.

Record done status and reason for diagnosis. Around a publisher shutdown both `track ended` (2)
and `internal error` (0) occur, and a crash ends with 0; neither identifies a new publisher
generation. Preserve actual errors rather than interpreting all status-0 responses as harmless
shutdowns.

### On 0.17.9 behind relay.mux.global

Measured on 2026-10-30 through `relay.mux.global` (moq-relay 0.17.9) with Switchboard tokens, Node
over native QUIC, three runs per case (relay-sdks #402, comment "Validation: following a restart"):

- **Only two done codes were sent.** A clean close of the track or of the session gave done(2)
  `track ended` 47-134 ms later. A lost publisher connection gave done(0) `internal error`: after a
  crash (SIGKILL) only at the relay's QUIC idle timeout, 10.8-13.1 s later; after an expired token
  141-222 ms before the publisher saw its own close. A freeze shorter than the idle timeout sent
  nothing, and every subscriber resumed when the publisher did.
- **Nothing reaches a subscriber sooner after a crash.** An always-open SUBSCRIBE_NAMESPACE on the
  namespace saw neither a withdrawal nor the replacement's announcement before that done.
- **A track that ends while its publisher stays connected** is replayed on every re-subscribe, as on
  0.17.0: the cached last group, an end-of-track status object one group later, and done(2). The
  supervised subscriber up to 0.3.0 counted that status object as progress, so it re-subscribed
  about three times a second for as long as the publisher stayed (57-60 dones and about 56
  repeated objects in 20 s). It now waits for the namespace to be announced again
  ([behavior.md](behavior.md#supervised-subscriber)).
- **Waking on the announcement.** Once the supervised subscriber's backoff had grown during a long
  outage, a replacement was picked up 1.6-7.2 s after it announced. Watching the namespace picks it
  up 60-145 ms after its announcement.
- **Group IDs.** A replacement publisher that numbers from Group 0 again lost no group to its
  numbering in 42 runs, at the relay, across the mesh, or in a subscriber (comment "Validation:
  Group IDs"): each publisher connection is a route of its own, and the next subscription starts on
  a fresh cache.
- **The crash gap is the relay's.** After a crash a want waits until moq-relay ends the dead
  publisher's session at its QUIC idle timeout, and only then does the replacement's announcement
  reach it. The done(0) came 10.8-13.1 s after the kill in the validation, and 11.1-13.0 s in the
  probes of #402's description, even when the replacement had announced 0.5 s after the kill.
  Draft-20 §9.5 (draft-22 §7.6, draft-23 §7.7) says that a relay that receives an authorized
  PUBLISH_NAMESPACE matching existing subscriptions to other upstream sessions MUST send the new
  publisher a SUBSCRIBE for each of them, which would carry them to the replacement as soon as it
  announces. moq-relay 0.17.x does not appear to. That is inferred from #402's measurements, not
  read in moq-relay's code. No subscriber logic shortens the gap, because nothing reaches a
  subscriber before the done. Only the publisher can, by ending its session before it goes: a clean
  close gave done(2) 47-134 ms later. A GOAWAY from the publisher (draft-20 §10.4) announces the end
  too, but the SDKs do not send one, and it was not measured.
- **Restarting under the same name.** A replacement that publishes the same track and numbers its
  groups from 0 again works on moq-relay, as above, but is outside the spec's model. Draft-20 §2.4.3
  (draft-22 and draft-23 §2.5) says that a publisher that loses state and resumes on the same track
  risks colliding with objects published before. It offers three ways out: a new track name or
  namespace, as the supervised publisher's generations do; a first Group ID larger than any used
  before, for example one based on the current time; or TRACK_STATUS, to learn the largest Group ID
  published. Against a relay other than moq-relay, a publisher that restarts under the same name
  should use time-based Group IDs. The SDKs number each track's groups from 0 and cannot do that
  today, so restart under a new namespace there.

## Duplicate announce

When two publishers announce the same namespace, moq-relay 0.17.0 routes new subscribes to one of
the two connections, effectively at random: `route_order` (`rs/moq-net/src/model/origin.rs:633-649`
at tag `moq-relay-v0.17.0`) ranks equal routes by a hash of the namespace and the route's hop chain,
and each publisher connection's announcements carry a random hop id (`stamp: Hop::random()` in
`rs/moq-net/src/ietf/subscriber.rs`), before it looks at which announcement is newer. Measured on
production on 2026-10-05 with the Python SDK, the second publisher won 6 of 12
runs. The choice was stable while both stayed connected, and the losing publisher got no demand.
When the serving publisher closed, its viewers got done(2) and did not move, and new subscribes
went to the other one at once. When it crashed, new subscribes kept getting its cached last object
until the idle timeout, and its viewers then got done(0). A local moq-relay 0.15.8 gave every new
subscribe to the newest announcer (6 of 6).

From moq-relay 0.17.16 the relay prefers the newest announcer again. Measured on 0.17.16
(2026-11-12, 24 runs) and rechecked on 0.17.18 (2026-11-25, 24 runs): new subscriptions went to the
newest publisher; when the old publisher went first, existing subscriptions moved to the new one in
0-8 ms; when the two overlapped, existing subscriptions got `PUBLISH_DONE` as the old one closed, and
viewers on moq-transport-22 resubscribed in 142-280 ms with nothing lost, almost all of it the retry
backoff, against 22-46 ms for a generations move. A supervised publisher that keeps its root relies
on this ([behavior.md](behavior.md#supervised-publisher)), and a supervised subscriber now
resubscribes at once after such a done. With the replacement numbering its groups from 0, a
supervised viewer that rotated its own connection in the same moment stalled 13-14 s until the new
Group IDs passed the old ones; with the numbering continued it lost about 1 s, most of it the
publisher's own reconnect.

## Announce propagation

The relay acknowledges a NAMESPACE entry with nothing, and it routes subscribes to the namespace
only once it has processed the entry. Measured against `sjc.relay.mux.global` on 2026-09-23 with the
Python SDK: a fresh namespace per trial, the subscriber connection already open, three interleaved
runs of twelve trials per mode. The relay was moq-relay 0.15.1, which answered the race with 404.

| subscribe issued | rejected 404 |
| --- | --- |
| at once after `register_track`, before the announce left | 13 / 36 |
| after `announced` settled (within 1 ms of `register_track`) | 4 / 36 |
| after `announced` + 100 ms | 0 / 12 |
| after `announced` + 250 ms | 0 / 12 |
| after `announced` + 500 ms | 0 / 12 |

The relay answered every subscribe in about 50 ms, one round trip from that vantage point. So the
window after `announced` is about one round trip, no publisher-side fact can close it, and the
retry belongs to the application ([behavior.md](behavior.md#subscribing)). A subscriber in another
process can observe the announce only through [discovery](#namespace-discovery), which closes the
race on 0.17.0 (below). Earlier text said "about a second"; that was the retry
interval of the original reproduction, not the window.

moq-relay 0.15.8 (production from 2026-09-28) still raced, but answered request error 16 (0x10,
`DOES_NOT_EXIST`) with reason `unroutable` instead of 404. It sends the same code with reason
`not found` for an unknown track in an announced namespace, so only the reason tells the race apart
from a request no wait can satisfy. Measured on 2026-09-28 with the Python SDK through the examples'
retry, ten trials per mode: at once after `register_track`, 6 / 10 first attempts were rejected
`unroutable`; after `announced`, 3 / 10. Every rejected trial was accepted on the second attempt,
100 ms later, and a subscribe to an unknown track in each namespace came back `not found` once,
unretried.

moq-relay 0.17.0 (production from 2026-10-05) races less often but answers the same way, so the
retry is still needed. Measured on 2026-10-05 through the examples' retry: with the Python SDK, 2 / 30
first attempts at once after `register_track` and 1 / 30 after `announced` were rejected
`unroutable`; with the TypeScript SDK, 4 / 10 and 0 / 10. Every rejected Python trial was accepted
on the second attempt, and an unknown track still came back `not found` in both SDKs.

A subscribe sent on the subscriber's own connection once its [discovery](#namespace-discovery)
reports the namespace `announced` was never rejected. Measured on 2026-10-06 against
moq-relay 0.17.0, publisher on `sjc.relay.mux.global`, subscriber on sjc or on `fra.relay.mux.global`:
a fresh namespace and publisher connection per trial, the subscriber connections already open, one
subscribe at once after the trigger, then retries every 100 ms. Both SDKs (TypeScript in Node over
native QUIC), four interleaved runs of ten trial pairs per SDK and relay, the two modes alternating
within each pair:

| subscribe issued | subscriber on sjc | subscriber on fra |
| --- | --- | --- |
| at once after the publisher's `announced` settles (baseline, Python) | 6 / 40 rejected | 40 / 40 rejected |
| at once after the publisher's `announced` settles (baseline, TypeScript) | 14 / 40 rejected | 40 / 40 rejected |
| at once after discovery reports `announced` (Python) | 0 / 40 rejected | 0 / 40 rejected |
| at once after discovery reports `announced` (TypeScript) | 0 / 40 rejected | 0 / 40 rejected |

Every rejection was request error 16 `unroutable`, and every rejected trial was accepted on the
second attempt, 100 ms later. Discovery reported the namespace a median 50 ms after the publisher's
`register_track` / `registerTrack` on sjc and 147 to 151 ms (at most 283 ms) on fra. The window on
another relay is correspondingly wider: a subscriber there that subscribed as soon as the
publisher's `announced` settled lost the race every time. The relay builds NAMESPACE entries from the same origin it
routes subscribes on (`run_subscribe_namespace_stream` → `origin.announced()` in
`rs/moq-net/src/ietf/publisher.rs` at `moq-relay-v0.17.0`), including a route learned from a cluster
peer, which matches what was measured. That is an observation of 0.17.0, not a guarantee the
protocol makes.

## Namespace discovery

moq-relay 0.17.0 serves SUBSCRIBE_NAMESPACE from client sessions
(`run_subscribe_namespace_stream` in `rs/moq-net/src/ietf/publisher.rs` at tag
`moq-relay-v0.17.0`). On draft-20 and draft-22 it answers REQUEST_OK without a request id, then writes NAMESPACE
and NAMESPACE_DONE entries named relative to the prefix. Its source is the relay's origin, which
includes routes learned from cluster peers.

- Which of two paths carries the advertisements depends on the peer's SETUP
  (`rs/moq-net/src/ietf/solicit.rs`). A peer that sends no SOLICIT option gets an unsolicited
  PUBLISH_NAMESPACE for everything in scope right after SETUP, and its SUBSCRIBE_NAMESPACE streams
  stay open but carry nothing. A peer that sends SOLICIT=1 gets only the solicited path. The relay
  itself always sends SOLICIT=1. A peer that writes the option at all, even as 0, declares it
  implements the extension, and the relay then holds it to never advertising unasked. The subscriber
  connection sends SOLICIT=1 ([behavior.md](behavior.md#discovery)). Before this, both SDKs refused
  the pushed PUBLISH_NAMESPACE with NOT_SUPPORTED and retry interval 0, which the relay reads as
  "never offer this again" (`refusal()` in `publisher.rs`) for the rest of the session.
- A prefix outside the session's grant gets REQUEST_OK and no entries, not an error.
- The prefix is scoped inside the session's own origin: the connection's path, filtered by its
  token. The relay turns the prefix into the subtree pattern `<prefix>/**`, and the empty prefix into
  `**`, so an empty prefix is the session's whole scope (`Pattern::subtree` and
  `run_subscribe_namespace_stream` at `moq-relay-v0.17.18`; `NamespaceServe` scopes it the same way
  at `moq-relay-v0.22.1`). A probe on 2026-12-08 against ord (0.17.18) used a room-rooted connection
  to `<token root>/<room>` that published `[alice]`, `[bob]` and `[peers, carol]`, and a sibling room
  `<room>-sib` that published `[eve]`. Results were the same in 3 of 3 runs:
  - An empty prefix on the room's connection got the room's three namespaces, then live announces
    and withdrawals in the room, and never `eve`.
  - An empty prefix on a connection to the token root got both rooms, each namespace led by its
    room.
  - An empty prefix on a bare-host connection got the same namespaces led by the token root, and
    nothing outside the token's grant.
  - A prefix equal to a whole namespace, `[alice]` or `[peers, carol]`, got that namespace as the
    empty suffix, which the SDKs report as the prefix itself.
- It does not answer an overlapping SUBSCRIBE_NAMESPACE with PREFIX_OVERLAP, as draft-22 §9.15
  requires: a probe on 2026-10-06 held `[a, b, c]` and `[a, b, c, pre]` open on one session, and
  both received the namespace they share. The SDKs refuse an overlapping prefix before sending it, so
  applications see the same rule against any relay.
- The relay writes NAMESPACE again for a namespace it already advertised when that namespace's
  route changes, so entries are not edge-triggered on the wire. The SDKs drop those repeats.
- Nothing on the wire marks the end of the initial snapshot. The relay writes REQUEST_OK and then
  every namespace it already holds, back to back, before any later change. A probe on 2026-11-03
  timestamped REQUEST_OK and each entry: with 12 namespaces on ord (0.17.x), every entry arrived
  within 0.13 ms of REQUEST_OK in 20 of 20 trials, and with 60 namespaces published on ord and the
  subscriber on fra, within 0.94 ms in 10 of 10
  ([measurement and probe](https://github.com/muxinc/relay-sdks/issues/422#issuecomment-6599550554)).
  A prefix with nothing under it got REQUEST_OK and nothing. The SDK's quiet-window estimate of
  `loaded` rests on this ([behavior.md](behavior.md#discovery)).
- The relay also finishes a SUBSCRIBE_NAMESPACE stream on its own only when its origin goes away,
  and then it first sends NAMESPACE_DONE for every namespace (`withdraw_requests` in `publisher.rs`
  at `moq-relay-v0.17.7`).
- No tag up to `moq-relay-v0.17.11` (2026-11-03) declares MoQ Active Count (setup option
  `0x40B64`, the REQUEST_OK parameter `0x40B66`), so against these relays `loaded` is always the
  estimate. moq-dev main declares it (`rs/moq-net/src/ietf/active_count.rs`), and then `loaded` is
  exact.
- Measured on 2026-10-06 against sjc, and from fra for a publisher on sjc (TypeScript SDK, Node):
  the snapshot arrived one round trip after the request (~50 ms, ~110 ms). A new announce arrived
  ~50 ms (~140 ms) after the publisher's `announced`, and a clean close was withdrawn within
  ~400 ms. A SIGKILLed publisher was withdrawn after ~12.2 s (~12.3 s), at the QUIC idle timeout.
- A subscribe on the same connection at once after `announced` was never rejected `unroutable`:
  0 of 160 trials on 2026-10-06, in both SDKs, on the publisher's relay and on another one, against
  6 to 14 of 40 (same relay) and 40 of 40 (other relay) for a subscribe right after the publisher's
  `announced` ([announce propagation](#announce-propagation)).

## Endpoint paths

moq-relay takes the endpoint URL's path, split on `/`, as the namespace prefix of a connection
([room-rooted endpoints](behavior.md#room-rooted-endpoints)). It does not percent-decode the
segments. Measured on 2026-10-20 on `ord.relay.mux.global` (moq-relay 0.17.5) and
`sjc.relay.mux.global` (0.17.0).
A Python publisher (native QUIC) connected to `<host>/<root>/<run>/<segment>` with the namespace
`['t']`, and bare-host discovery named the namespace the relay derived. The TypeScript smoke test,
with a room field `a b`, failed in the same way on Node (native QUIC) and Chromium (WebTransport).
Its room publisher at `.../a%20b/...` never appeared under the bare `a b` namespace.

| Path segment | Field the relay derived |
| --- | --- |
| `a%20b`, `a%25b`, `a%2Fb`, `a%2fb`, `a%2Eb`, `%2E%2E`, `%C3%A9` | the same text, `%` sequences included: never `a b`, `a%b`, `a/b`, `a.b`, `..` or `é` |
| raw `é` (UTF-8 bytes in PATH, native QUIC only; a browser URL encodes it) | `é` |
| `a~b`, `a!b`, `a$b`, `a&b`, `a'b`, `a(b)`, `a+b`, `a,b`, `a;b`, `a=b`, `a:b`, `a@b` (ord only) | the same text |
| `a*b` (ord only) | none: the connection fails with `UNAUTHORIZED` |

moq-relay 0.17.11 refuses a session whose path has a `.` or `..` segment, percent-encoded or not
(read in its source, `rs/moq-relay/src/auth.rs`, not measured), so the `%2E%2E` result above holds
only for the older versions measured. Both SDKs remove such segments before they dial
([connection](behavior.md#connection)).

An encoded `/` is a literal part of a field, not a separator and not a refusal. A browser cannot
send a raw space or non-ASCII character in a path, and the WHATWG URL parser folds `.`, `..` and
their encoded forms into the path before the request leaves. `roomEndpoint` / `room_endpoint`
therefore refuses those fields instead of encoding them. The live smoke test passed on ord with a
room field holding every character the helper allows
(`RELAY_NAMESPACE_PREFIX="<root>/a-._~!$&'()+,;=:@Z9"`), in Python and on all four TypeScript
runtimes, QMux over WebSocket included. Encoded segments were not measured over WebSocket.

## Supervised generations

Measured on 2026-10-06 against `sjc.relay.mux.global` (moq-relay 0.17.0) with the TypeScript SDK
([behavior.md](behavior.md#supervised-connections)):

- **A newer generation while the old one is still up.** A want following a root moved to a second
  supervised publisher's generation, and received its objects, about 200 ms after that publisher
  connected. That was one smoke run in Node and one in Chromium. The relay still held the first
  generation's announce, so this is the
  [duplicate announce](#duplicate-announce) case resolved by the generation order rather than the
  relay's hash ranking.
- **In-process reconnect.** The supervised publisher's native QUIC transport was closed from
  underneath it while it wrote one object every 50 ms. Reconnection backoff started at 200 ms. In
  5 of 5 runs the next generation was up 515 to 595 ms after the close, and the subscriber's want
  received its objects 656 to 742 ms after it. Writes in between failed at once with
  `RECONNECTING` (10 or 11 per run), and nothing was replayed. The want restarted with reason
  `generation` when the old generation was withdrawn, or `publisher-done` when the done arrived
  first.
- **The same with the Python SDK** (native QUIC on aioquic, same day and relay). The generation
  switch took 202 to 203 ms in 4 of 4 smoke runs. In the in-process reconnect, 5 of 5 runs had the
  next generation up 624 to 741 ms after the close and the want receiving its objects 764 to 881 ms
  after it, with 6 to 8 writes failing at once with `RECONNECTING`. The write in flight at the close
  failed with `TRANSPORT_ERROR` instead: closing the transport locally makes aioquic drain for about
  300 ms before the session ends, longer than the supervisor waits for the end to explain a failure.
  A relay's close or an idle timeout ends the session in the same turn its streams fail.

A transport closed this way still sends a QUIC close, so the relay withdraws the old generation
within a round trip. A crash leaves it announced until the idle timeout; the newer generation
still wins, as in the first case.

## Token expiry

A session lasts until its credential expires, and a live session cannot take a new one
([behavior.md](behavior.md#credential-lifetime)).
From moq-relay 0.17.0's source:

- The session holds a lease on its grant. At the grant's deadline, `Lease::ended()` returns
  `Expired` and the connection calls `session.abort(Unauthorized)` (`rs/moq-relay/src/auth.rs`,
  `Lease::ended`; `connection.rs`, the `lease.ended()` arm). The deadline is the JWT's `exp` with
  the reference auth server (`moq auth serve`), and Switchboard caps every grant at the token's `exp`
  too.
- AUTHORIZATION_TOKEN on a later request is ignored: the session's grant authorizes every request
  (`rs/moq-net/src/ietf/subscribe.rs`). Revalidation can move the deadline, but it re-checks the
  connect request the session was admitted with, not a new credential.

Measured on 2026-10-06 against a local moq-relay 0.17.0 (`--auth-url` pointing at a test auth
server that granted until the token's `exp`), with the TypeScript SDK over native QUIC:

- **Expiry.** A publisher and a subscriber connected with a token 6 s from its `exp`. Both sessions
  closed 81 to 83 ms after it, with session termination code 0x2 and reason `unauthorized`, which
  the SDK reports as `UNAUTHORIZED` in phase `connection`. The subscriber's transport reported the
  close through `closed`, the publisher's as a session error on a stream. The auth server received
  `end` with reason `expired`. The Python SDK measured the same, 82 ms after `exp`. In headless
  Chromium the subscriber reported `UNAUTHORIZED` too, within a few milliseconds of `exp`, but the
  publisher's control stream failed (`NetworkError: The stream was aborted by the remote server`)
  before WebTransport's `closed` carried code 0x2, so it reported `TRANSPORT_ERROR`.
- **Rotation.** A supervised publisher wrote one object per group every 40 ms for 40 s, and a
  supervised subscriber followed its root. Both took 12 s tokens (the subscriber's 15 s) and rotated
  5 s before expiry. The publisher rotated 5 times and the subscriber 4 times. All 989 objects
  arrived once each, in order, with no gap longer than the 42 ms between writes, no failed write,
  and the status `live` throughout. Each publisher rotation restarted the want with reason
  `generation`, each subscriber rotation with `rotation`. Before the replacement subscription
  skipped what the old one had delivered, each subscriber rotation repeated one object. The Python
  SDK, run the same way, delivered 964 of 964 objects with no gap longer than 43 ms. So did headless
  Chromium over WebTransport for 30 s: 4 publisher and 3 subscriber rotations, 737 of 737 objects,
  no gap longer than 43 ms.

To reproduce, run moq-relay with `--auth-url` pointing at `moq auth serve --key ...`, and sign
short-lived tokens with `moq auth sign --expires`.

## Get-only publisher

A publisher whose token grants subscribing and no publishing (a `get` claim and no `put` claim)
connects, and the relay never tells it that it cannot publish. moq-relay sends a publisher one
SUBSCRIBE_NAMESPACE per prefix of its token's publish grant, right after SETUP, and a session's
grant cannot change. With no publish grant it sends none, and it has no per-namespace refusal to
send instead: an unsolicited PUBLISH_NAMESPACE from a peer that declared SOLICIT is a protocol
violation (`rs/moq-net/src/ietf/subscriber.rs` in 0.17.11), so a publisher must not send one to
provoke a refusal. The SDKs therefore read the token and fail such a publisher at once
([behavior.md](behavior.md#publishing), #489).

- **Before #489.** Measured on 2026-11-08 on relay.mux.global (phx, moq-relay 0.17.11) with the
  TypeScript SDK 0.3.0 over Node native QUIC, `moqt-22`, with a tap on every control message: a
  get-only publisher received no solicitation. `announced` stayed pending until the connection
  closed, and the first write failed with `WRITE_TIMEOUT` at +10.1 s. A viewer of the namespace
  meanwhile got request error 16 `unroutable` (at +1.3, +3.3 and +5.3 s). A token whose `put`
  granted another prefix was solicited for that prefix only, and its write failed with
  `NAMESPACE_NOT_SOLICITED` at +10.2 s. One whose `put` covered the namespace was solicited and
  settled `announced`.
- **After #489.** Measured on 2026-12-02 on ord.relay.mux.global (the deployment manifest pins
  moq-relay 0.17.17), with tokens Switchboard minted for one root: a get-only token (`get: [""]`, no
  `put`) and one with `put: [""]` as well. With the get-only token, `announced` rejected with
  `NAMESPACE_NOT_SOLICITED` within 3 ms of the connection opening and the first write failed with
  it within 1 ms, in TypeScript over Node native QUIC and in Python over aioquic. The connection
  stayed open, and 3 s later the Python session had still received no solicitation at all. With
  the publishing token, `announced` settled within 4 ms of the connection opening, and with no
  viewer the write failed with `WRITE_TIMEOUT` at its 10 s deadline, as before.
- moq-dev `main` (moq-dev/moq#5282, unreleased when read) solicits a get-only session and silently
  drops the namespace it announces, from reading the code, not run. A check based on solicitations
  could not see that; the token check does.

## Relay demand

A publisher's demand is the relay's one upstream subscription for a track, not a count of
downstream viewers. Measured against `sjc.relay.mux.global` (moq-relay 0.15.8) on 2026-09-28 with
the Python SDK; on 0.17.0 on
2026-10-05 demand still ended about 50 ms after the last subscriber left:

| scenario | result |
| --- | --- |
| the only subscriber cancels, connection kept open | demand ends 50-51 ms later (3 of 3) |
| the only subscriber closes its connection | demand ends 50-51 ms later (3 of 3) |
| a second subscriber joins while the first is present | no new demanded value; the second receives the catalog from the relay's cache |
| the first of two subscribers leaves | demand stays; it ends 50 ms after the second leaves |
| a subscriber joins 2-35 s after the last one left | a new demanded value, so the catalog is re-sent (12 of 12) |
| the same connection resubscribes within about 30 s of cancelling | it receives the previous group from the relay's cache, then the re-sent one (6 of 6 at gaps of 2-20 s; 0 of 2 at 35 s; 0 of 4 from a new connection) |
| 200 subscribe/receive-one/cancel cycles in 19.3 s on one connection | 185 demanded values and 185 releases; the last release 51 ms after the last cancel |

So the relay coalesces concurrent viewers into one subscription and cancels it as soon as the last
one leaves, about one round trip later. moq-net 0.15.0 removed the hold: the relay's front drops
the source track when its last reader leaves, and its 30-second `TRACK_IDLE_LINGER` now keeps only
a cached copy of delivered groups, holding no upstream subscription (`rs/moq-net/src/model/origin.rs`
at `moq-relay-v0.15.8`, still 30 s at `moq-relay-v0.17.0`). `has_demand` / `hasDemand` is not a
liveness signal and not a reason to
keep or stop encoding, and a catalog re-sent on each demanded value is what the relay caches for
every later viewer: write only state that is safe to serve from cache, and expect a viewer to see
a document more than once.

### A viewer on another relay

When the first viewer of a track is on a different relay from the publisher, or is a moq-lite
viewer on any relay, the publisher sees two relay subscriptions, not one. Relays mesh over moq-lite, and a
lite-05 subscriber fetches a track's TRACK_INFO before it subscribes (`TrackInfoFetch` in
`rs/moq-net/src/lite/subscriber.rs` at `moq-relay-v0.17.0`). The publisher's relay can learn the
info of an IETF publisher's track only from a SUBSCRIBE_OK, so it subscribes to answer the query
(`TrackInfoServe` in `rs/moq-net/src/lite/publisher.rs`, `run_subscribe` in
`rs/moq-net/src/ietf/subscriber.rs`). Nothing reads that track, so the relay cancels the
subscription as unused about 50 ms later, and the downstream relay's real SUBSCRIBE starts a new one
after the info has made the trip back. Measured on the r1 fleet on 0.15.8 (sjc publisher, two-hop
path to fra):

```text
59.642 sjc ietf subscriber: subscribe started   track=events   (answers the TRACK_INFO query)
59.692 sjc ietf subscriber: subscribe cancelled track=events
60.072 sjc lite publisher:  subscribed started                 (the mesh SUBSCRIBE from iad)
60.072 sjc ietf subscriber: subscribe started   track=events
```

Objects written to the first subscription reach no viewer. A write still in flight when it is
cancelled fails with `SUBSCRIPTION_CHANGED`; a write that completed before the cancel was accepted by
the transport and is dropped by the relay without an error. Against local relays the first object
of a continuous publisher was lost in every run, and on the fleet the remote viewer's first object
was seq 1 or 2 on three of four paths. An IETF viewer (either SDK) on the publisher's own relay
sends no TRACK_INFO query and gets one subscription (3 of 3 on 0.17.0 on 2026-10-05). A moq-lite
viewer (the `moq` CLI, `@moq/watch`) is a lite subscriber itself, so it causes the same subscribe,
cancel, subscribe on the publisher's own relay: 11 of 11 runs on 0.17.0 had two upstream
SUBSCRIBEs, the first cancelled about 50 ms after it started. The SDKs cannot tell the two
subscriptions apart: each is a demanded value, the first followed by `false` ([ADR 0001](../docs/adr/0001-one-relay-subscription-per-track.md)).
Because publishers retain no history, the second subscription's current-group fill has nothing to
recover either. A live publisher therefore cannot count on its first objects after demand begins
reaching a viewer: write state-shaped tracks on every demanded value (the catalog service does), and
start media at a keyframe after any change (the frame writer does). The live smoke tests repeat a
warm-up marker on each track until the subscriber receives one before writing what they assert, and
`RELAY_SUB_URL` puts their subscribers on another relay.

#### TRACK_STATUS on moq-relay main

moq-relay `main` from [moq-dev/moq#5991](https://github.com/moq-dev/moq/pull/5991) (`916cd4543`,
2026-10-20; in no release through 0.17.7) learns the track another relay asks about with
TRACK_STATUS instead of a SUBSCRIBE: when the publisher's relay has no subscription for the track,
its IETF subscriber sends the publisher TRACK_STATUS (`track_status` in
`rs/moq-net/src/ietf/subscriber.rs` at `8810d7365`), answers the downstream relay's TRACK_INFO from
the TRACK_STATUS_OK, and subscribes only once the downstream relay does. A refusal fails the
downstream request, and #5991 removed the fallback to SUBSCRIBE that #5409 had added, so the
downstream relay retries forever. Draft-22 lets a relay do either
([Section 9.13](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-9.13):
relays "MAY forward TRACK_STATUS ... or MAY initiate a subscription"), and lets a non-relay endpoint
answer it NOT_SUPPORTED ([Section 1.6](https://www.ietf.org/archive/id/draft-ietf-moq-transport-22.html#section-1.6)),
which is what both SDKs' publishers did until they answered it
([behavior](behavior.md#publishing)).

Measured on 2026-10-26 on two local relays built from `main` at `8810d7365` (the voice benchmark's
relay configuration with its `[cluster.api]` keys renamed by hand, its Switchboard and its CA;
publisher on one relay, subscriber on the other, over `moqt-22`), with the live smoke tests:

| publisher | one hop | two hops | the publisher's relay logs, per track asked about |
| --- | --- | --- | --- |
| refuses TRACK_STATUS (`NOT_SUPPORTED`) | pass | fail in every runtime: Node over native QUIC, Chromium WebTransport, Node and Chromium WebSocket (TypeScript), and aioquic (Python) | `track status refused err=unsupported`, then `track info error ... err=unsupported` to the other relay, which logs `track info failed`, once per retried SUBSCRIBE |
| answers TRACK_STATUS | pass | pass, in the same five runtimes | `track status known`, then one upstream `subscribe started` under a millisecond later |

On moq-relay 0.17.7 (`e2c5b50`) the relay never sends TRACK_STATUS, and both publishers pass one
and two hops the same way; the publisher's relay there still subscribes twice per track asked
about from the other relay (subscribe, cancel, subscribe, as above), where `main` subscribes once
(32 of 32 tracks each). The early-object loss above is therefore a 0.17 behavior; on `main` with a
publisher that answers TRACK_STATUS it was not seen, though the smoke tests' warm-up markers would
hide a single lost object.

Relays before 0.15 held the upstream subscription for about 30 seconds after the last viewer left
(measured against the same endpoint on 2026-09-15);
that is no longer the case.

## Late subscribers and location filters

A plain SUBSCRIBE, with no LOCATION_FILTER or an explicit zero-field one, starts at the beginning
of the relay's latest group: a subscriber that joins an ongoing track receives that group's cached
objects and everything published after, and nothing older. `NextObjectFilter` is stricter and starts
after the relay's largest object, so it skips the rest of the current group. A relative-group or
absolute filter reaches further back into the relay's cache. moq-relay 0.17.0 resolves the filters
this way in `filter_range` (`rs/moq-net/src/ietf/publisher.rs` at tag `moq-relay-v0.17.0`).
Measured against production on 2026-09-28, on 0.15.8, and again on 0.17.0 on 2026-10-05
(3 of 3 runs): a publisher wrote groups up to 19, and every late subscriber joined between groups 9
and 10.

| subscriber | filter | groups received on 0.17.0 | on 0.15.8 |
| --- | --- | --- | --- |
| late | none (no LOCATION_FILTER sent), or explicit `NoLocationFilter()` | `[9..19]` | the same |
| late | `NextObjectFilter` | `[10..19]` | the same |
| late | `RelativeGroupFilter(groups_before_next=3)` | `[7..19]` | the same |
| late | `AbsoluteLocationFilter(start=group 2)` | `[2..19]` | `[4..19]` |

On 0.17.0 an absolute start at group 0 received `[1..19]`: the relay serves from the requested group
as far back as it still caches. On 2026-09-15, before production moved to 0.15.8, `NextObjectFilter` behaved the same
as no filter; from 0.15.8 it does not.

The draft defines an unfiltered subscription as passing all Objects published or received via
upstream subscriptions ([behavior.md](behavior.md#subscribing)); it does not require a relay to
replay what it cached before the subscription, so starting at the latest group is a legitimate
reading and not an SDK encoding problem. A late joiner that needs a decodable start or recent
history subscribes with `RelativeGroupFilter` / `{ type: 'relative-group' }` (`groups_before_next` /
`groupsBeforeNext` of `1` starts at the current group) or with an absolute start. How far back
either reaches depends on what the relay still holds; on 0.15.8 the absolute case above started
later than it asked for.

The table holds only for tracks published over moqt, as both SDKs publish. When the track's
publisher speaks moq-lite (the `moq` CLI, moq-rs, `@moq/net`), the relay treats the **first**
moqt subscriber differently: its SUBSCRIBE_OK carries no LARGEST_OBJECT, and within about 100 ms it
receives every group the publisher still retains, in one burst and out of order, whatever filter it
sent (none, `NextObjectFilter` or `RelativeGroupFilter`, on `moqt-20`; groups 0-8 in 3 of 3 runs
on 0.17.0, against 2 of 2 correct with the same producer publishing over moqt). Later subscribers are filtered
as the table says. A subscriber to a third-party moq-lite broadcast that wants the live edge drops
any group older than the newest it has seen. The fix belongs upstream in moq-relay.

## Subscription parameters

`MessageParameters` exposes every draft-22 SUBSCRIBE parameter, and both SDKs send whatever the
application sets. moq-relay decides which it acts on. Read from the source at tag
`moq-relay-v0.17.0` (`Subscribe` in `rs/moq-net/src/ietf/subscribe.rs`, the SUBSCRIBE serve path in
`rs/moq-net/src/ietf/publisher.rs`) and measured on production 0.17.0 on 2026-10-06:

| parameter | moq-relay 0.17.0 | effect for an application |
| --- | --- | --- |
| SUBSCRIBER_PRIORITY (`0x20`) | honored on SUBSCRIBE: it sets the priority the relay serves this viewer with. It is not passed upstream (the relay's own SUBSCRIBE carried 255 when the viewer asked for 7) | set it on the SUBSCRIBE; changing it later with `update()` ends the subscription ([deviation 4](behavior.md#relay-interop-deviations)) |
| publisher priority (track property `0x0E`) | carried in group headers and SUBSCRIBE_OK, but **not used** to order delivery; under congestion only subscriber priority does. Every group stream header carries the track's `0x0E`, or 128 when the track has none, whatever SUBSCRIBER_PRIORITY the viewer sent, and so does the SUBSCRIBE_OK a viewer gets unless it asked for no properties ([INCLUDE_PROPERTIES](behavior.md#relay-property-handling) = 0 empties the list): with and without `0x0E`, each subscribed with the media priorities, without SUBSCRIBER_PRIORITY and inverted, 3 of 3 per case on 0.17.0 (sjc) and 0.17.5 (ord) on 2026-10-20. On ord's capped downlink, delivery followed SUBSCRIBER_PRIORITY in both cases: inverted, audio starved even when every header said 128 ([source](#group-stream-priority-in-source)) | an app protects audio by setting its subscriber priority. The publisher's is ignored even when subscriber priorities tie (3 of 3 on 0.17.0), so the media defaults (audio 16, video 96) do not change it ([behavior.md](behavior.md#media-publishing)); a viewer sets the same values as its subscriber priority with `mediaSubscribeParameters` ([behavior.md](behavior.md#media-subscribing)) |
| LOCATION_FILTER (`0x21`) | honored, with draft-20 framing on every draft (fixed in 0.17.3) | see [late subscribers](#late-subscribers-and-location-filters) and [LOCATION_FILTER framing](#draft-22-location_filter-framing) |
| GROUP_ORDER (`0x22`) | decoded and **ignored**: SUBSCRIBE_OK states Descending whatever the viewer asked for and whatever the publisher declared (DEFAULT_PUBLISHER_GROUP_ORDER), and the relay's upstream SUBSCRIBE always asks for Descending | do not rely on group order either way. A late subscriber that asked for Ascending got its cached groups in no consistent order in 9 of 10 runs (for example `[2..10, 1, 11, 12]`), and ascending once. Upstream `main` applies it ([moq-dev/moq#5385](https://github.com/moq-dev/moq/pull/5385)), in no release through 0.17.7 |
| NEW_GROUP_REQUEST (`0x32`) | decoded and **ignored**, on SUBSCRIBE and REQUEST_UPDATE: never forwarded upstream, neither in the SUBSCRIBE for a track without a subscription nor as a REQUEST_UPDATE for one already served, which draft-22 §9.20.19 requires of a relay | there is no protocol key-frame request through this relay. An application that needs one (a decoder error, a layer switch) carries the request on its own track back to the publisher |
| OBJECT_DELIVERY_TIMEOUT (`0x02`), SUBGROUP_DELIVERY_TIMEOUT (`0x06`) | decoded and ignored; not passed upstream | only the publisher's own values apply ([delivery timeouts](behavior.md#delivery-timeouts)) |
| AUTHORIZATION_TOKEN (`0x03`) on a request | ignored: the session's grant authorizes every request | authorize at connect time |
| FORWARD (`0x10`) = 0 | refused per request: REQUEST_ERROR 3 `FORWARD=0 not supported`, session stays open | see [deviation 4](behavior.md#relay-interop-deviations) |
| range filters (`0x25` to `0x28`) | refused per request: REQUEST_ERROR 3 `range filters not supported` | — |
| INCLUDE_PROPERTIES (`0x35`) | honored | one raw byte from 0.17.0; see the top of this page |

Neither SDK's publisher declares DYNAMIC_GROUPS (`0x30`) or acts on a NEW_GROUP_REQUEST, so a relay
that forwarded it would not change the outcome for an SDK publisher yet. The relay's upstream
SUBSCRIBE to an SDK publisher carries FORWARD 1, its own priority, GROUP_ORDER Descending, a
LOCATION_FILTER and a FILL_PARAMETERS, and nothing the viewer asked for beyond the track.

To re-check after a relay upgrade, run the probe below. It subscribes with each ignored parameter
set, records the relay's upstream SUBSCRIBE and any REQUEST_UPDATE as the publisher receives them,
and the group order SUBSCRIBE_OK states, and it exits non-zero, with the differing rows, when any
of those no longer match this table. It also prints the order a late subscriber's cached groups
arrive in, for reading only: QUIC streams have no cross-stream order, so that is not compared. It is
a relay fact, not an SDK contract, so only the Python SDK runs it.

```sh
RELAY_URL="$RELAY_URL" RELAY_NAMESPACE_PREFIX="$RELAY_NAMESPACE" mise run python:probe:relay-parameters
```

### Group stream priority in source

The header priority and the send priority come from different values. Read at tag
`moq-relay-v0.17.7` (the same code at `moq-relay-v0.17.5` and `moq-relay-v0.17.0`), in
`rs/moq-net/src/ietf/`:

- The relay keeps the publisher's `0x0E` from the SUBSCRIBE_OK it gets upstream
  (`subscriber.rs:2184`, `priority: msg.properties.priority`), and uses wire 128 when there is none
  (`subscriber.rs:1787`, `priority.unwrap_or(128)`).
- It stamps that value on every group stream header it sends a viewer (`publisher.rs:2499`,
  `publisher_priority: ...to_wire(self.track.info().priority)`). Its SUBSCRIBE_OK to the viewer
  carries the same value as `0x0E` (`publisher.rs:695`), unless the viewer set INCLUDE_PROPERTIES
  to 0, which empties the SUBSCRIBE_OK properties; the headers carry it either way.
- It opens each group stream at the viewer's SUBSCRIBER_PRIORITY (`publisher.rs:2711`,
  `stream.set_priority(self.applied)`, from the subscription's priority at `publisher.rs:2362`).
  That is the value the QUIC send scheduler orders by.

To re-measure the header priority, run the TypeScript probe with and without the media track
properties. It prints each track's SUBSCRIBE_OK `0x0E` and the header priorities that arrived
(`headerPriorities`). Run it with `SUBSCRIBER_PRIORITY` set to `on`, `off` and `invert`, from `ts/`
after `mise run ts:build` and `mise run ts:build:native`:

```sh
RELAY_URL="$RELAY_URL" RELAY_TOKEN="$RELAY_TOKEN" RELAY_NAMESPACE_PREFIX="$RELAY_NAMESPACE" \
  PRIORITY_TRACK_PROPERTIES=off SUBSCRIBER_PRIORITY=invert node scripts/probe-subscriber-priority.mjs
```

## Subgroup resets

moq-relay 0.15.8 forwards a subgroup reset once it has begun forwarding that subgroup, but not at
once. Measured against production on 2026-09-28: a publisher wrote objects to a
group and aborted it after the relay had forwarded some of them. All 10 of 10 such aborts reached
the subscriber as a subgroup reset, and each arrived only when the publisher's next group began:
about 0.5 s after the abort at the publisher's normal cadence, and 3 s after it when the publisher
paused 3 s before its next group. A subscriber that must react to an abandoned group sooner than the
next group cannot rely on the reset's timing. On 0.17.0 on 2026-10-05, every partly forwarded group
aborted in the reset-code runs below reached the subscriber as a reset, about 0.55 s after the abort;
the timing relative to the next group was not re-measured.

A reset for a subgroup the relay never began forwarding is unverified on 0.15.8. On 2026-09-15,
before production moved to 0.15.8, a publisher
wrote two small objects to a group and aborted it: one subscriber received the reset, and in another
run a subscriber received nothing for that group, neither objects nor a reset, and its first group
was the next one. In a close path
where 8 MiB objects had been partly forwarded, the relay did propagate the reset. The exact
condition (bytes forwarded, time since the first object, or cache policy) was not isolated.

A subscriber therefore cannot rely on a reset to learn that a group was abandoned. A missing group
ID is the only trace, and it is indistinguishable from a group the publisher never sent. An
application that must detect loss carries its own sequence numbers in payloads.

The reset code does not carry the publisher's reason. moq-relay re-codes every subgroup reset it
forwards as 1, whatever code the publisher sent, and a PUBLISH_DONE status other than 2
`track ended` reaches viewers as 0 `internal error`. The publisher's reason phrase is dropped as
well: the relay ends its own subscriptions with a phrase of its own, `track ended` or
`internal error`. Read in moq-net's IETF publisher at `moq-relay-v0.17.0` through `v0.17.9`, and
measured on ord.relay.mux.global on 2026-12-08: a track writer's `abort()` sending status 0 with the
phrase `publisher said: internal error` reached the viewer as status 0 `internal error`, and a
`close()` beside it as status 2 `track ended`. Over native QUIC (the Python SDK,
and the TypeScript SDK in Node) the code also arrives in its WebTransport (HTTP/3) encoding, because
the relay's raw-QUIC sessions still map codes as for WebTransport: code 1 arrives as
`0x52E4A40FA8DC` (91141958510812) in `stream_error_code` / `streamErrorCode`. Measured on production 0.17.0 on
2026-10-05 (3 of 3 per case, both SDKs) and the same on a local 0.15.8. Treat a subgroup reset as
"this group was abandoned" and nothing more.

## Voice delivery on 0.17.5: deadlines, FETCH and group order

What a voice application can tune on the relay's side, measured on a local moq-relay 0.17.5 (tag
`moq-relay-v0.17.5`, the OCI fleet's image at the time, with no cache settings, as the fleet runs it) on
2026-10-17 with the Python probe below, and read in its source (`rs/moq-net/src/ietf/subscribe.rs`,
`publisher.rs`). The publisher wrote one-object groups every 20 ms, with track Timescale 1,000,000
and a LOC Timestamp on every object. For the slow-link rows the subscriber's link went through
`moq-shaper --rate 300000 --queue 1s` with 1000-byte objects, so the relay built a backlog.

| question | moq-relay 0.17.5 | effect for an application |
| --- | --- | --- |
| Does a subscriber's OBJECT_ / SUBGROUP_DELIVERY_TIMEOUT bound delivery? | no: decoded and dropped. With 100 ms set, and with neither set, the slow link delivered 600 of 600 groups, lateness p50 about 2.2 s and max about 11.5 s; a 24 s run delivered every group, the last about 24 s late. The track's 5 s default retention did not cut it short either | the relay never drops for a late subscriber. A listener bounds its own delay: the sequencer's late drop and catch-up ([behavior.md](behavior.md#media-subscribing)) |
| How does a group the relay drops show? | a group never opened leaves only a missing group ID; a stream it stops mid-group is reset with code 1 (CANCELLED), never 0x2 (DELIVERY_TIMEOUT). None occurred in the runs above | a missing group ID is the trace; the sequencer reports it as `missingGroups` |
| GROUP_ORDER (`0x22`) on SUBSCRIBE | ignored by this release, as by 0.17.0: SUBSCRIBE_OK states 2 (descending), and each group stream is sent at the subscriber priority alone, with nothing for its group's place in the order (its header carries the track's `0x0E`, or 128, [above](#subscription-parameters)). On the slow link, Descending and Ascending gave the same arrival order, oldest backlog first | there is no newest-group-first delivery to ask for on this relay |
| FETCH of a recent group | served, one group per FETCH: a two-group range is refused with REQUEST_ERROR 3 `FETCH spanning several groups not supported`. Single groups 40 ms to 29 s old (the oldest tried) came back in 1-2 ms on a clean link; with no cache capacity or duration set, as on the fleet, the 5 s retention does not age groups out of the cache | a gap can be filled from the relay group by group, which is how the SDK's `fill()` asks ([Fills: FETCH](#fills-fetch)), but on a slow link the FETCH queues behind the live backlog (2-5 s in the runs above) |
| Properties on FETCH objects | none: a standalone FETCH answers without a Timescale, so the relay writes no properties and the LOC Timestamp is lost | a fetched frame cannot be placed on the timeline from its own properties: a fill's objects reach `onFillObject` with no timestamp, so an application places them by group ID |

These rows are facts about the releases named, not about moq-relay in general. **0.17.7**, read in
source and not measured, has the same code on each path: the delivery timeouts are decoded into
unused bindings, a standalone FETCH answers unstamped, and group streams are sent at the subscriber
priority alone, with the track's `0x0E` in their headers ([group stream priority in source](#group-stream-priority-in-source)). Upstream **`main`** differs, read in source and not measured: it applies GROUP_ORDER on
the IETF publisher, and FETCH keeps object timestamps
([moq-dev/moq#5385](https://github.com/moq-dev/moq/pull/5385),
[#5494](https://github.com/moq-dev/moq/pull/5494), in neither 0.17.6 nor 0.17.7). Its delivery
timeouts are still advisory by design (`doc/concept/standard.md` at 7a13b8f8b: they "do not drop
objects or reset subgroups"), and nothing maps an IETF subscriber's budget onto the relay's
presentation-time `max_delay`: asked for in
[moq-dev/moq#5881](https://github.com/moq-dev/moq/issues/5881), and a bench relay that honours the
timeout is being built for the voice benchmark. Main since then maps the MoQ Timestamp extension's
MAX_AGE onto it instead, per subscriber, and still ignores the timeouts
([subscriber max age](#subscriber-max-age-max_age)). The SDK's delivery options
([behavior.md](behavior.md#media-subscribing)) are meant to work with and without such a relay: the
subscriber's timeout goes on the SUBSCRIBE either way, and the late drop, reorder window and
catch-up act on whatever the relay sends.

**On production, superseded groups are delivered too.** Re-measured against ord.relay.mux.global on
2026-11-04. The relay does not report its
version, and the fleet's deployment config named moq-relay 0.17.9 that day. The probe below ran with
`VOICE_PAYLOAD=1000` (about 400 kbit/s of one-object groups) and the subscriber's downlink only went
through a userspace UDP shaper at 300 kbit/s with a 1 s FIFO. The publisher's path was not shaped.
There were three runs: one with 100 ms subscriber delivery timeouts, one with GROUP_ORDER Descending
and no timeouts, and one with neither. Every run delivered 700 of 700 groups with no subgroup reset.
Lateness was p50 2.7-2.8 s, p99 11.2-11.9 s, and max 13.6-15.6 s. In each run 602-606 arrivals came
before a group older than them (`out_of_order`). A newer group never replaced an older one: the relay
sent every superseded group, late. An application that wants only the newest value drops older group
IDs itself and moves to the live edge when the backlog grows. The TypeScript and Python guides show
how.

To re-measure, against a local relay as in [Reproduce against a local relay](#reproduce-against-a-local-relay)
or a deployed one, and through an impairer for the slow-link rows (`RELAY_SUB_URL` is the
subscriber's endpoint, `VOICE_*` set the payload, timing, delivery timeouts and group order; the
script's docstring lists them):

```sh
RELAY_URL="$RELAY_URL" mise run python:probe:voice-delivery
```

### Voice playout tuning on 0.17.9

Measured on Chrome against moq-relay 0.17.9 (four rounds per setting on emulated network paths):

- **Jitter buffer floor (`minJitterTargetUs`).** With no reorder window, an 80 ms floor
  (`minJitterTargetUs: 80_000`) cut underruns from 12.5 to 5 per round on busy Wi-Fi and from 8.5 to
  0.8 at 2% random loss, and audible drops from 4.1 to 2.9 per minute and from 5.7 to 5.1, for about
  50 ms more mouth-to-ear delay (166 against 115 ms, 177 against 127 ms). In a two-browser call
  through one relay on one machine (arrival delay spread 80 to 200 ms), a 20 ms floor underran 6.5
  times a minute and trimmed 3 s in 15 minutes; `minJitterTargetUs: 80_000` underran 0.5 times a
  minute and trimmed 0.5 s while holding about 40 ms more. Side by side on two other paths, a 60 ms
  floor underran about 15% more often than 80 ms and held 15 to 20 ms less.
- **Reorder window (`reorderWindowUs`).** Compared against none (the default, late drop 40 ms): at
  2% random loss, a 60 ms window with `lateDropUs: 60_000` had 8.4 audible drops a minute at 195 ms
  mouth-to-ear against 5.5 at 129 ms with defaults (21 underruns per round against 8, 108 ms final
  buffer target against 38 ms, recovering only 25 of 272 discarded frames). On busy Wi-Fi, 60 ms
  recovered swaps (12 frames discarded against 91, 4.1 drops a minute against 4.9) at 157 ms against
  119 ms. On a clean, distant path it went from 0.1 to 1.0 drops a minute. In a separate run, 15 and
  20 ms windows (40 ms late drop) had 4.4 and 6.4 drops a minute at 141 and 146 ms on busy Wi-Fi
  (against 4.1 at 115 ms), and 7.1 and 7.6 at 154 and 157 ms at 2% loss (against 5.7 at 127 ms). On
  a low-loss path (20-minute two-browser call through one relay on one machine), no window dropped
  1.9% of audio frames as behind (nearly all within 5 ms) and synthesized 22 s of audio;
  `reorderWindowUs: 60_000` dropped 0.01% and synthesized under 1 s.

## Stored tracks and FETCH on 0.17.9

What moq-relay asks of a publisher serving a [stored track](behavior.md#stored-tracks), and what it
serves from its cache, measured on relay.mux.global on 2026-10-30 (UTC) with the TypeScript SDK's
`examples/vod` and Switchboard tokens (account `moq-tools`). From the measuring host the name
resolved to `phx.relay.mux.global`, `oci1.phx.relay.mux.global` (144.24.8.249), the OCI fleet's
moq-relay 0.17.9, which identified itself in SETUP as `moq-lite-rs` and selected `moqt-22`. The
content was 25 s of the Python Video.js streaming example's test pattern recorded with `vod.mjs
record` (catalog: 2 groups; video: 24 groups of 30 objects, Largest Object {23, 29}; audio: 1248
one-object groups; timeline: 25 groups), then served with `vod.mjs serve`, whose `--log` records every
request the relay sent, in order. The upstream behaviour matches the relay's source
(`rs/moq-net/src/ietf/subscriber.rs` at tag `moq-relay-v0.17.9`: `subscribe_join`, `run_group_fetch`,
`recv_fill`).

| question | moq-relay 0.17.9 | effect for a stored track |
| --- | --- | --- |
| What does the relay send upstream when a viewer first asks for a track? | One SUBSCRIBE per track, the same as for a live track: Forward 1, subscriber priority 255, Next Object, GROUP_ORDER Descending, and FILL_PARAMETERS with Relative Start 1 (the current group). It came for the first FETCH, the first HTTP GET and the first SUBSCRIBE alike | a viewer's first request costs one SUBSCRIBE and one fill before its own group |
| Does it accept a SUBSCRIBE_OK whose LARGEST_OBJECT is far in the past, from a publisher that sends no live object? | yes. LARGEST_OBJECT {23, 29} was accepted on every track, recorded minutes before | a recording is served as a track whose live edge never moves |
| What does it do with the fill when the publisher has history? | it takes it: the publisher served Largest Object's group whole on a fill fetch stream, and the relay did not FETCH that group again for video. For the catalog a downstream FETCH of that group arrived while the fill was in flight, and the relay FETCHed it upstream as well, 20 ms later | each track's last group is read once by the fill, now and then twice |
| What finishes that group? | the End of Track object the publisher sends after Largest Object on the subscription. A viewer that subscribed with Relative Start 1 got the last group complete, then END_OF_TRACK at {Largest.Group + 1, 0} and PUBLISH_DONE 2 `track ended`. Without it (`endOfTrack: false`) the relay left the group open: a viewer received no complete group in 8 s, and a FETCH of the last group (catalog group 1, video group 23) got no answer within the subscriber's 10 s request timeout, while every other group was served | `endOfTrack` defaults to true; a stored track that cannot say its last object leaves its last group unreadable through this relay |
| How does it fill a cache miss? | one FETCH per group: Absolute Start {g, 0}, Group End with EndGroupDelta 0, Ascending, subscriber priority 128, several in flight. Each group was asked for once (1296 FETCHes for 1296 distinct groups). The publisher read each group 1-2 ms after the request; the 1248 audio groups came back through the relay in 6.5 s at 8 downstream FETCHes in flight | a FETCH client asks for one group per FETCH, as the relay [serves](#voice-delivery-on-0175-deadlines-fetch-and-group-order) |
| Is a group the relay already fetched served from its cache? | yes, while its upstream subscription lives: two more rounds over all 1299 groups and 11 HTTP GETs reached the publisher with no request at all | repeat viewers cost the publisher nothing inside that window |
| How long does the cache hold? | as long as the upstream subscription, which the relay ends about 30 s after its last downstream consumer (FIN on the request stream: catalog subscribed 00:28:30.6, ended 00:29:00.7; audio 00:28:42.2, ended 00:29:12.5). A FETCH 70 s after the last one made the relay SUBSCRIBE again and FETCH every group again | a stored track is re-read after each idle half-minute |
| What happens after the publisher disconnects? | a clean close retracts the namespace, and at once every downstream FETCH, of cached groups too, got REQUEST_ERROR 16 `unroutable`, and HTTP `/fetch` answered 504 after its 30 s wait for a route. A publisher restarted on the same namespace was asked for every group again | the publisher must stay connected for as long as the recording is on offer |
| Are the bytes the same? | every payload of all 1299 groups came back byte-identical over FETCH, and 14 groups over HTTP `GET /fetch/<broadcast>/<track>?group=N` (11 cached, 3 cold, the cold ones in 260-520 ms) | |
| What about object properties? | a downstream FETCH from the relay carries none, as on [0.17.5](#voice-delivery-on-0175-deadlines-fetch-and-group-order): the LOC Timestamp the recording holds is not forwarded. FETCH_OK said End Of Track for each track's last group | a player of a fetched recording cannot time frames from their properties |
| What does a viewer get for a group the recording lacks? | with video group 10 left out of the recording (`readObjects` answers `undefined`), the relay's FETCH of that one group got REQUEST_ERROR `INTERNAL_ERROR` from the publisher (its End Location is unknown). A downstream FETCH then got REQUEST_ERROR 0, and HTTP `/fetch` a 500. The relay cached no failure: the HTTP GET a second later reached the publisher again | a hole in a recording fails only its own group |
| Anything else? | right after SETUP the relay sends the publisher a PUBLISH_NAMESPACE as well as its SUBSCRIBE_NAMESPACE; the publisher answers it `NOT_SUPPORTED` as before | none |

These are facts about 0.17.9 and this measurement, not about moq-relay in general. To re-measure,
record any LOC/MSF broadcast and serve it, as [examples/vod](../ts/examples/vod/README.md) describes,
with `--log` on the serving side; `vod.mjs fetch --rounds 2 --http 3` FETCHes every group twice and
GETs three per track, and exits nonzero on any difference.

## Served namespaces on 0.17.9

Whether moq-relay routes a request for a namespace nobody announced to the publisher that announced a
namespace covering it, which is what a [served namespace](behavior.md#served-namespaces) relies on.
Measured on relay.mux.global on 2026-10-30 (UTC) with Switchboard tokens (account `moq-tools`, token
root `moq-tools/moq-ws-relay-sdks`). From the measuring host relay.mux.global resolved to
`oci1.phx.relay.mux.global` (144.24.8.249); the cross-region runs used `oci1.fra.relay.mux.global`
(141.147.3.24). Both are the OCI fleet's moq-relay 0.17.9.

**Prefix routing.** The publisher (the core's publish session) announced `<run>/pfx` and held a stored
track at `<run>/pfx/f1` only; the relay never heard `<run>/pfx/f1` announced.

| request from the subscriber | same region (phx, phx) | publisher phx, subscriber fra | publisher fra, subscriber phx |
| --- | --- | --- | --- |
| SUBSCRIBE `<run>/pfx/f1` `video` | reaches the publisher; SUBSCRIBE_OK, the fill (newest group), End of Track, PUBLISH_DONE 2 | the same (616 ms to done) | the same (442-471 ms) |
| FETCH group 0 of it, afterwards | served (41-45 ms) | request error 0 `dropped`; no FETCH reached the publisher | the same |
| SUBSCRIBE `<run>/pfx/f2` (nothing there) | reaches the publisher, which refuses `DOES_NOT_EXIST`; the subscriber gets 16 `not found` | the same | the same |
| FETCH `<run>/pfx/f3` as the first request | the relay SUBSCRIBEs upstream first; 16 `not found` | the same | the same |
| SUBSCRIBE `<run>/other` (outside the prefix) | the relay refuses at once: 16 `unroutable` | the same | the same |
| TRACK_STATUS `<run>/pfx/f1` | the relay answers itself: 3 `TRACK_STATUS is not supported` | the same | the same |

The same cross-region FETCH failed for a track at exactly the announced namespace (`<run>/pfx`):
request error 0 `dropped` or `remote error: code=0`, while its newest group crossed on the
subscription's fill. So across regions 0.17.9 forwards subscriptions to an announcer but not FETCHes
of older groups, for registered and found tracks alike; that is a relay limit, not one of prefix
routing. Within one region every FETCH was served.

Namespace fields carrying `@`, `=`, `-` and `.` (the mapper's `name.mp4@m=<mtimeMs>-<size>`) were
routed unchanged.

## The folder mapper at scale on 0.17.9

What the relays do with one mapper serving a folder of 100,000 files to 50 subscribers, measured on
relay.mux.global on 2026-11-02 (UTC): the mapper through relay.mux.global (resolved to oci1.phx), 25
subscribers through oci1.phx and 25 through oci1.fra, five runs. The load driver and the raw output
stay on branch `zzdb31-folder-mapper-scale-full` (relay-sdks #411).

- **One route.** HTTP `/announced/<token root>/<run>?jwt=` on relay.mux.global, oci1.phx and oci1.fra
  listed the served prefix alone before, during and after 2,000 files were served and 10,000 missing
  names refused; nothing per file was ever announced or listed.
- **Each stored-track subscription holds a request stream for 30 s.** The relay SUBSCRIBEs to every
  track it is asked for (with a fill of the newest group) and ends that subscription, FINing its request
  stream, 30.1 s after opening it (20 of 20 measured, one request each). A publisher therefore holds one
  bidirectional stream per track asked for in the last 30 s. At QUIC's usual credit of 100 the mapper
  stalled after about 100 tracks: new requests hung, and a subscriber saw no error until its request
  timeout. So a served namespace raises the connection's credit as the relay's held requests add up
  ([behavior](behavior.md#served-namespaces)); with no option set, a mapper first-touching 30 files a
  second then held up to 3,099 such streams at once (30.5 s each, p50) without a stall.
- **The cache lives with the subscription.** Asked again after more than 30 s, the relay asked the mapper
  again, and after a mapper restart it fetched every group from the new mapper.
- **A restart.** From the publisher's close until its replacement's announce (0.7-1.9 s), and about
  0.1-0.5 s after, requests got 16 `unroutable`; the relay then routed to the new session.

## Fills: FETCH

How the relays answer the ways to ask for missed groups, and why a `fill()` ([behavior.md](behavior.md#subscribing))
sends one standalone FETCH per group. Read in source on 2026-10-30 at the tag `moq-relay-v0.17.9` (`30fd9d450`), at
moq-dev main `6298cbcdf` (2026-10-26, the main relay-dev's voice benchmark ran its FETCH stage on) and at main
`1c5493d17` (2026-10-29), under `rs/moq-net/src/ietf/`, and the FETCH row again at the tag `moq-relay-v0.17.11` on
2026-11-05; nothing here was measured except where a row says so and the 0.17.18 run below.

| request | moq-relay through 0.17.18 | moq-dev main |
| --- | --- | --- |
| standalone FETCH (draft-22 §3.2), the SDK's only way | one group per FETCH, on purpose: `publisher.rs` says "a range costs a serial upstream fetch per missing group, all buffered until FETCH_OK". A longer range is refused with REQUEST_ERROR 3 `FETCH spanning several groups not supported` (measured on 0.17.5, [above](#voice-delivery-on-0175-deadlines-fetch-and-group-order)); the subscription is untouched | ranges served ([moq-dev/moq#6724](https://github.com/moq-dev/moq/pull/6724)), with timestamps (measured on a Sprite for relay-dev's voice benchmark, finding C-FETCH). A cached group with a gap in its objects is not fetchable: a range skips it, a single-group FETCH is refused `unsupported` (`publisher.rs` `read_fetch`) |
| REQUEST_UPDATE with FILL_PARAMETERS (§9.5.1), not used by the SDK | 0.17.9 refuses: `request_stream.rs` marks any update carrying a fill (or a filter, a timeout, a token, `FORWARD` 0) unsupported, and the relay answers REQUEST_ERROR `REQUEST_UPDATE parameters not supported` and ends the subscription with PUBLISH_DONE `UPDATE_FAILED`. **The live subscription ends** | at `6298cbcdf`: refused the same way, ending the subscription. From [moq-dev/moq#6815](https://github.com/moq-dev/moq/pull/6815) (`f23b4107ba`, 2026-10-27; in `1c5493d17`): served on draft-22, on a fill fetch stream keyed by the update's Request ID, answered REQUEST_OK with LARGEST_OBJECT; groups it cannot serve are skipped, and a fill it cannot serve at all is a reset fill stream (`publisher.rs` `apply_subscription_update`, `run_fill`). A fill update waits for the subscription's previous fill to finish |
| SUBSCRIBE with FILL_PARAMETERS (§3.5, a join at a past group), not used by the SDK | one group only: a fill across groups opens a fill stream and resets it (a failed fill; the subscription is untouched) | ranges served |

moq-relay 0.17.0 and earlier end a subscription on any REQUEST_UPDATE
([deviation 4](behavior.md#relay-interop-deviations)). No released moq-relay serves a range FETCH or a fill on a live
subscription, so the SDK asks for one group per FETCH, ascending, with at most `maxInFlight` open (default 8) so a long
gap does not become a burst of fetches the relay serves beside the live subscription. Asking with FILL_PARAMETERS would
end the live subscription on 0.17.9, which is why it is not used. A relay that serves ranges could get one range request
with a per-group fallback as an internal strategy, with no change to the API.

A fill's priority is the SUBSCRIBER_PRIORITY of its FETCHes, 255 by default so live goes first. That helps only on a
relay that ranks FETCH streams against live ones by subscriber priority, which [moq-dev/moq#5470](https://github.com/moq-dev/moq/pull/5470)
does and no release carries, so on 0.17.11 the priority probably has no effect and a fill's FETCHes compete with the
live objects.

Measured on 2026-12-02 through `relay.mux.global` on moq-relay 0.17.18, with Switchboard tokens, Node over native
QUIC, three runs: a publisher wrote 40 one-object groups 20 ms apart with LOC track properties and a LOC Timestamp on
every object, and a live subscription saw them all, each with its Timestamp (`0x10`). A `fill()` of 10 of those
groups, one FETCH each, ended `complete` with all 10 objects, and none of them carried a property: fetched objects
still arrive with no Timestamp, as on 0.17.5. A FETCH of two groups was refused with REQUEST_ERROR 3 `FETCH spanning
several groups not supported`, as on 0.17.5.

In the voice benchmark's FETCH stage (relay-dev, run `run-20261029-100256-525ae3`, moq-dev main `6298cbcdf`), 182 of
580 back-fill FETCHes were refused `unsupported`, all of them single groups, and 162 of them the group just below the
first group of a replacement subscription after the benchmark agent's break-before-make catch-up (finding A-17): with
no subscriber left the relay dropped its own subscription upstream, the publisher reset the group in flight, and the
relay held that group as not fetchable. A local reproduction with the catch-up made before the break refused none.
The supervised subscriber's `catchUp`, which cancelled first the same way, is make-before-break since then
([behavior.md](behavior.md#supervised-subscriber)).

## Subscriber max age (MAX_AGE)

moq-dev main enforces one per-subscriber latency budget on SUBSCRIBE: MAX_AGE (`0x915C6`), the subscriber
max age of the MoQ Timestamp extension (`drafts/draft-lcurley-moq-timestamp.md` in moq-dev's tree, "Subscriber
Max Age"; not in the published -00 or -01). The draft-22 delivery timeouts are not that budget on any relay
named here. Read at moq-dev commit `6298cbcdf` (2026-10-26), in `rs/moq-net/src/`:

- **Encoding.** An even type, so the value is a bare varint of milliseconds; at most 2^53-1, a larger value
  fails to decode (`ietf/max_age.rs:6-7`, `:17-22`; `ietf/parameters.rs:334-343`). On draft-16 and later it
  sits in the delta-typed parameter list like any other (`ietf/parameters.rs:504-560`); its type is the
  highest, so it is last.
- **Negotiation.** The Setup Option MAX_AGE (`0x915C4`, value reserved, sent as 1) declares support
  (`ietf/max_age.rs:5`, `:9-15`). The relay always sends it (`ietf/session.rs:845`). The extension says an
  endpoint MUST NOT send the parameter to a peer that did not declare the option; the relay itself does not
  check that a subscriber declared it before reading the parameter.
- **Versions.** Decoded on SUBSCRIBE for every draft the relay speaks (`ietf/subscribe.rs:89` for draft 14,
  `:131` for the rest, with no version gate) and on REQUEST_UPDATE (`ietf/request_stream.rs:414`, `:455`). Main
  speaks moq-00 (draft 14) and moqt-15 to moqt-18 and moqt-22, not moqt-20 (`ietf/version.rs:6-13`,
  `version.rs:45-50`), so both SDKs negotiate moqt-22 with it. Not decoded on FETCH or TRACK_STATUS.
- **What the relay does with it.** The SUBSCRIBE's value becomes that downstream subscription's `max_delay`
  (`ietf/publisher.rs:2029-2031`); a REQUEST_UPDATE replaces it (`:2316-2320`). The budget is per
  subscription: a relay asks upstream for its most tolerant subscriber's budget, and only from a peer that
  declared the option (`ietf/subscriber.rs:3225-3229`), so one subscriber's short budget never tightens
  another's. A group goes stale for that subscriber once a newer group supersedes it and either its
  successor arrived at this relay at least `max_delay` ago or, on a timed track (TIMESCALE, as both SDKs'
  media tracks are), its media time trails the live edge by that much; the newest group never goes stale
  (`model/subscription.rs:56-75`). The budget is capped by the publisher's MAX_CACHE_DURATION and the
  relay's cache duration (`model/track.rs:1138-1145`, `:3644-3649`). A stale group the relay has not begun is
  skipped (no stream: a missing group ID), and a group stream still being written or not yet acknowledged
  when it goes stale is reset (`ietf/publisher.rs:5468-5476`, `:5862-5868`); the reset arrives as code 1.
- **The delivery timeouts.** OBJECT_DELIVERY_TIMEOUT (`0x02`) and SUBGROUP_DELIVERY_TIMEOUT (`0x06`) are
  decoded into unused bindings (`ietf/subscribe.rs:113`, `:118`), as on moq-relay 0.17.9 (tag commit
  `30fd9d450`). moq-relay 0.17.x has no MAX_AGE: it does not declare the option, and on moqt-20 and moqt-22
  a SUBSCRIBE carrying the parameter fails to decode (an unlisted type; `ietf/subscribe.rs:86-101` at
  `30fd9d450`). The SDKs therefore send `maxAge` / `max_age` only when the relay declared the option
  ([behavior.md](behavior.md#subscribing)).

Measured on a Sprite on 2026-10-29 in moq-netbench's local two-namespace rig (relay-dev, relay-3cnp.416):
moq-relay built from `6298cbcdf`, one TypeScript talker (90 s, one 80-byte object per 20 ms group, LOC
timestamps) beside the relay, and two TypeScript subscribers over native QUIC behind one shaped access link,
one asking 500 ms and one 5 s, each its own connection. The relay logged both values as decoded
(`max_age: Some(500)`, `Some(5000)`). "Missing" frames are ones the talker sent that never reached that
subscriber; lateness is arrival minus the frame's capture time (one host clock). The control asks
OBJECT_DELIVERY_TIMEOUT and SUBGROUP_DELIVERY_TIMEOUT 500 ms and 5 s instead.

| link (runs) | asked | frames delivered | missing | late p50 | late max | over 500 ms | over 1 s |
| --- | --- | --- | --- | --- | --- | --- | --- |
| narrow (2/1 Mbps, 30 ms added RTT, 500 ms FIFO) with one CUBIC download, 419-428 ms of queueing (3) | max age 500 ms | 13,487 of 13,500 | 13 | 405-427 ms | 526-538 ms | 1,212 | 0 |
| | max age 5 s | 13,500 of 13,500 | 0 | 405-427 ms | 1,009-1,578 ms | 1,213 | 8 |
| | delivery timeouts 500 ms | 13,500 of 13,500 | 0 | 394-427 ms | 513-1,100 ms | 1,115 | 8 |
| | delivery timeouts 5 s | 13,500 of 13,500 | 0 | 393-427 ms | 513-1,087 ms | 1,120 | 5 |
| loss-burst-10 (100% loss 2% of the time, in bursts of 200 ms mean) (5) | max age 500 ms | 22,444 of 22,500 | 56 | 27 ms | 339-538 ms | 15 | 0 |
| | max age 5 s | 22,500 of 22,500 | 0 | 27 ms | 339-918 ms | 76 | 0 |
| | delivery timeouts 500 ms | 22,500 of 22,500 | 0 | 27 ms | 477-817 ms | 37 | 0 |
| | delivery timeouts 5 s | 22,500 of 22,500 | 0 | 27 ms | 477-817 ms | 37 | 0 |
| narrow with a download (2) | max age 200 ms | 8,992 of 9,000 | 8 | 428-429 ms | 534-552 ms | 800 | 0 |
| | max age 5 s | 9,000 of 9,000 | 0 | 427-429 ms | 1,052-1,065 ms | 796 | 3 |

- **Per subscriber, at the relay.** Every frame the 500 ms subscriber lacked, the 5 s subscriber on the same
  link received, 557 to 918 ms after capture under loss bursts and 504 to 1,065 ms on the narrow link. The
  relay's log shows it began serving every one of those groups to the 500 ms subscriber: it gave up
  resending them when they went stale (lost on that connection, then reset), and skipped none outright. The
  5 s subscriber got every frame. Loss bursts that resend within about 500 ms drop nothing (2 of the 5 loss
  runs).
- **Only what the relay still holds.** On the narrow link the delay is the downstream FIFO's: the relay sends
  each frame at once and it waits in the queue. A 200 ms or 500 ms budget leaves that delay as it is (p50
  about 428 ms against 427 ms for 5 s); it cuts only resends, so it caps the worst case (about 550 ms against
  1 to 1.6 s) at the price of a frame in about a thousand. A budget below the path's own queueing delay does
  not make audio fresher.
- **Resets are not a reliable trace.** The subscribers saw 10 subgroup resets on the narrow link, where 21
  frames were lost this way, and none under loss bursts, where 56 were: a reset for a stream whose first
  packet never arrived reaches no handler.
  A missing group ID is the trace, as for any [subgroup reset](#subgroup-resets).
- **The control.** Delivery timeouts changed nothing: nothing was dropped, the two control subscribers'
  lateness matched (p50 to 0.1 ms, the worst frame within 16 ms) in every run, and the relay logged
  `max_age: None` for them.

## Draft-22 deviations

The relay behavior behind the [relay interop deviations](behavior.md#relay-interop-deviations).
The constraints came into this repository with the Video.js core extraction
([`UPSTREAM.json`](../ts/packages/moq-core/UPSTREAM.json)) as findings against moq-lite-rs, without
a recorded relay version. On 2026-09-28 they were checked by reading the moq-relay source (crate
`rs/moq-net`) at tags `moq-relay-v0.14.17` (commit `b2f26b92`), `moq-relay-v0.15.1` and
`moq-relay-v0.15.8`. The PUBLISH_DONE row was also measured live the same day, below. Close codes
for 0.14.17 are moq-net's own `Error::to_code` values; from 0.15.1 a session close carries the
draft-22 Section 12.2 code.

| SDK choice | relay behavior by version | where | effect |
| --- | --- | --- | --- |
| PUBLISH_DONE, then FIN | 0.14.17 to 0.15.3: after SUBSCRIBE_OK the relay waits for the request stream to close, and `Reader::closed` returns a decode error if any byte arrives first. 0.15.4 and later (upstream `a342004d9`, #4083): `read_publish_done` expects PUBLISH_DONE, `Error::ProtocolViolation` on a FIN without one, then waits for Stream Count data streams or a grace period; only status `TRACK_ENDED` is a clean end | `ietf/subscriber.rs` `run_subscribe`, `read_publish_done`; `coding/reader.rs` `closed`; `ietf/publish.rs` `PublishDone::end` | up to 0.15.3: a bare FIN finishes the relay's track, and a PUBLISH_DONE, or any other byte, aborts it for every downstream viewer. From 0.15.4: the reverse |
| no GOAWAY | 0.14.17: a GOAWAY on the client's control stream is decoded and answered with `Error::Unsupported`. 0.15.1 and 0.15.8: it is decoded, logged and recorded, and the relay keeps reading the stream; a second GOAWAY is `Error::ProtocolViolation` | `ietf/session.rs` `run_goaway`; from 0.15.1 also `goaway.rs` `record` | 0.14.17: the session closes with code 17. 0.15.1 and later: the session stays open |
| alias = request ID | the same at 0.14.17, 0.15.1 and 0.15.8: an alias already active for another request ID is `Error::Duplicate` when the two name different tracks, and `Error::Unsupported` for the new subscription when they name the same track | `ietf/subscriber.rs` `insert_track_alias`, `register_alias` | different tracks: the session closes (code 12 on 0.14.17; PROTOCOL_VIOLATION, 0x3, from 0.15.1); same track: that subscription is cancelled |
| `update()` sends REQUEST_UPDATE | the same at 0.14.17, 0.15.1 and 0.15.8: after SUBSCRIBE_OK the relay only polls the request stream for closure, and `Reader::poll_closed` counts any inbound byte as a close; it never sends REQUEST_OK or REQUEST_ERROR, and the poll ending takes the normal end path with `TRACK_ENDED` | `ietf/publisher.rs` subscribe serve loop (`poll_closed`, then `PublishDone`); `coding/reader.rs` `poll_closed` | any update ends the subscription: the viewer gets PUBLISH_DONE status 2 `track ended` and no further objects, and the relay drops its upstream demand; the session stays open |

Live check of the REQUEST_UPDATE row against production 0.15.8 on 2026-09-28 (Python, 4 of 4
runs): with `subscriber_priority=10`, `forward=0` or an empty update, the relay sent PUBLISH_DONE
status 2 `track ended`, stream count 2, within 50 ms and stopped delivering; the publisher's later
writes timed out waiting for demand; the session stayed open and a new subscribe on the same
connection worked. The SDK's `ended` settled only when the connection closed, as after any done.

Re-check on production 0.17.0 on 2026-10-05, live: a track writer's close still reached viewers as
PUBLISH_DONE status 2 (Python 24 of 24, TypeScript 20 of 20); a client GOAWAY still left the session
open, and a second one still closed it with PROTOCOL_VIOLATION (0x3); and any REQUEST_UPDATE still
ended the subscription with PUBLISH_DONE status 2 within about 50 ms (19 of 19). The alias row was
not re-checked. New on 0.17.0: a SUBSCRIBE with `FORWARD` = 0 is refused per request with
REQUEST_ERROR 3 (`NOT_SUPPORTED`) `FORWARD=0 not supported`, and the session stays open; 0.15.8
closed the session (upstream `9e2b77d08`, "decode every legal request and refuse per request").

The alias row refines what the core headers said before 0.15, that any alias bound to two live
request IDs closes the session. That holds only for two different tracks, which draft-22 Section
3.1.3 makes fatal anyway; for one track the relay cancels the newer subscription, because it cannot
demultiplex subscriptions with identical filters. Unique aliases avoid both.

Live check of the PUBLISH_DONE row on 2026-09-28: a publisher wrote three objects, then closed the
track writer or the publisher, and a subscriber on the same relay recorded what reached it. Both
SDKs gave the same results (Python over aioquic, TypeScript in Chromium 147). "Bare FIN" is the
previous behavior, reproduced by making the core's PUBLISH_DONE encode to nothing.

| relay | publisher sends | the viewer receives |
| --- | --- | --- |
| local `moqdev/moq-relay:0.15.8` | PUBLISH_DONE, then FIN | an end-of-track object, then PUBLISH_DONE status 2 `track ended`, stream count 4 |
| local `moqdev/moq-relay:0.15.8` | bare FIN | PUBLISH_DONE status 0 `internal error` |
| local `moqdev/moq-relay:0.15.1` | PUBLISH_DONE, then FIN | PUBLISH_DONE status 0 `internal error` |
| local `moqdev/moq-relay:0.15.1` | bare FIN | PUBLISH_DONE status 2 `track ended` |
| `sjc.relay.mux.global` (0.15.1) | PUBLISH_DONE, then FIN | PUBLISH_DONE status 0 `internal error` |
| `sjc.relay.mux.global` (0.15.1) | bare FIN | status 2 after a writer close; status 0 after a publisher close |

The production publisher-close row matches earlier runs: with a bare FIN the relay wrote status
2 on some runs and 0 on others. From the subscriber's side, what may follow SUBSCRIBE_OK on a
request stream is the REQUEST_UPDATE row: against this relay, nothing that should keep the
subscription.
Both cores' publish-session tests pin the three choices against in-process raw peers: every end
path writes PUBLISH_DONE with its status and stream count after the data streams close, then FINs,
an orderly close puts SETUP and nothing else on the control stream, and SUBSCRIBE_OK carries the
request ID as the alias. Both cores' session tests pin the same control stream contents for a
subscriber connection's close.

To re-test after a relay upgrade, run the local relay below at the new version and, for each
choice, make the one-line change in a scratch build of either core:

- for PUBLISH_DONE, close a track writer and check that a subscriber receives every object, then an
  end-of-track object and a done notification with status 2, rather than status 0 or a reset;
- GOAWAY is not sent because the SDK has no drain behavior, not because of the relay alone, so
  dropping this deviation means adding a drain. Against 0.14.17 any client GOAWAY closes the
  session; from 0.15.1, write GOAWAY (timeout 0, empty URI) on the publisher's control stream
  before NAMESPACE_DONE, and on a subscriber connection's control stream before its transport
  close, then check that each connection's closure carries no error;
- REQUEST_UPDATE needs no core change: subscribe, call `update()` with `forward` 1 once objects
  arrive, and check for an update acknowledgement and continued delivery rather than a done
  notification; only then can the READMEs recommend `update()` against moq-relay;
- the alias choice needs no re-test while the SDK serves one subscription per track
  ([ADR-0001](../docs/adr/0001-one-relay-subscription-per-track.md)); if that changes, check whether
  the relay accepts one alias shared by two subscriptions to the same track.

A change that passes can drop its deviation from [behavior.md](behavior.md#relay-interop-deviations)
in the same pull request that changes both cores.

## Keep-alive (PADDING streams)

Chrome's own QUIC keep-alive does not fire before its 9 s idle timeout, so after a network or
address change on a receive-only WebTransport session, moq-relay 0.17.x never learns the client's
new address. The session dies at 9 s and a supervised subscriber reconnects about 0.4 s later (gaps
of 9.4-9.6 s in voice benchmark R-45-01; a client with data to send migrates in about 48 ms).

The TypeScript SDK sends unidirectional MoQT PADDING streams (`0x132B3E28`, draft-22 §11.5.1) when
idle. moq-relay 0.17.9 and 0.17.10 read a padding stream to its end and drop it. The SDK never sends
PADDING datagrams because moq-relay 0.17.x ends the session on any datagram that is not an OBJECT.

## Browser QUIC limits

These are limits of the browser's QUIC stack, not of moq-relay, recorded here with the other
transport findings. The
[browser transport limits](../docs/guides/errors-and-recovery.md#browser-transport-limits) guide gives the application-facing
rules.

### Chromium 147 (2026-09)

Observed in Chromium 147 (2026-09); they may change between versions, and other browsers are
untested for these limits.

- **Handshake idle timeout, about 4 s.** The effective connect deadline is the smaller of
  `connectTimeoutMs` and about 4 s of silence, so a longer `connectTimeoutMs` never fires on a
  silent path.
- **Blackhole detection, about 5 s.** A connection with data outstanding that hears nothing for
  about 5 s is closed even if the path has come back. Chromium logs `Network blackhole detected`
  (QUIC error 85); the page's `WebTransportError` carries no QUIC code.
- **1250-byte Initial datagrams.** Chromium's QUIC Initial packets are 1250 bytes, so a path that
  carries only the 1200-byte minimum from RFC 9000 section 14 never connects. A cap applied after
  the connection is up does not end it.

The Python SDK's aioquic transport behaves differently: it survives outages until the relay's idle
timeout (10 s from moq-relay 0.17.0, 30 s before), waits out the full connect deadline, and sends
1200-byte Initials.

### Mac Safari 27.2 (2026-12-09)

- **Frozen incoming unidirectional stream limit (`MAX_STREAMS`).** A tester on Mac Safari 27.2 saw a
  WebTransport subscriber stop receiving after about 2,800 streams (about 61 s with one group per
  AAC frame), with the connection staying open and no error, close, or restart; WebSocket never
  stalled.
- **Bench reproduction.** Reproduced on Mac Safari 27.2 with no relay and no SDK, using a bare
  `aioquic` WebTransport server opening 350-byte unidirectional streams on a timer and a page
  accepting them:
  - Safari grants 100 incoming unidirectional streams initially (`initial_max_streams_uni = 100`),
    raises its `MAX_STREAMS` limit only while roughly the 50th to 100th streams of the connection
    close, and never raises it again for the life of the connection.
  - Across runs at 1, 10, 47, and 200 streams/s, the limit froze between 6,080 and 7,444 streams
    (7,393 in orderly runs at 1, 10, and 47 streams/s; 7,384–7,386 at 200 streams/s): a lifetime
    stream count, not a rate or duration limit.
  - Server-reset streams and streams held open among the first 100 lowered the frozen limit (down to
    6,080 when 1 in 10 streams was reset).
  - Once the limit is spent, the server blocks on stream credit while the page's `WebTransport`
    stays `ready` with no error; watched blocked for two minutes without recovering.
  - Client-side stream handling did not move the limit: reading every stream to completion,
    cancelling every stream, and never reading them all froze at 7,393. There is no client-side
    workaround on WebTransport and no API exposing the limit.
- **Effect on MoQ subscriptions.** moq-relay sends each group on its own unidirectional stream, so
  the budget is spent per group across every track on the connection:

  | Streams per second | Lasts, at 2,800 | Lasts, at 7,400 |
  | --- | --- | --- |
  | 47 (one group per AAC frame, `grouping: 'frame'`) | about 1 min | about 2.6 min |
  | 10 (100 ms audio groups, `grouping: 'duration'`, the audio default) | about 4.7 min | about 12 min |
  | 1 (1 s audio groups, audio only) | about 47 min | about 2 h |

  Longer groups postpone the stall without removing it, and the publisher chooses the grouping, not
  the subscriber. Because WebTransport connects and completes SETUP before stalling,
  `withWebSocketFallback()` keeps it; Safari applications must pass `createWebSocketTransport()`
  directly ([Safari](../docs/guides/connecting.md#safari)).
- **Limits of the evidence.** Only Mac Safari 27.2 was measured; iOS Safari and other Safari
  versions were not tested. The bench never froze as low as the tester's 2,800; that relay traffic
  at join freezes the limit lower is an inference, not measured against a relay. No Apple or WebKit
  bug has been filed yet, so there is no bug link to cite.

## QMux over WebSocket

Both fleets serve MOQT over QMux over WebSocket on TCP 443, beside QUIC on UDP 443, through
moq-relay's `[web]` listener (`--web-https-listen`, with `--web-ws` on by default;
`rs/moq-relay/src/websocket.rs`). The TypeScript SDK reaches it through `@caprid/relay-websocket`
([behavior](behavior.md#transport-fallback)). What differs from QUIC, measured on 2026-10-17 against a
local moq-relay 0.17.5 (the OCI fleet's version at the time) built from tag `moq-relay-v0.17.5`, with QUIC and the
WebSocket listener on the same port, unless a row says it is read from the source:

| Behaviour | QUIC (WebTransport, native QUIC) | QMux over WebSocket |
| --- | --- | --- |
| Version negotiation | ALPN / `WT-Available-Protocols`: `moqt-22`, `moqt-20` | `Sec-WebSocket-Protocol`: `qmux-01.moqt-22`, `qmux-01.moqt-20`. The relay pairs `moqt-18` and newer only with `qmux-01` (`QMUX01_ONLY_ALPNS`); an offer with none of its own, a bare `moqt-22` included, fails the upgrade with 400. A bare `qmux-01` or `webtransport` would let it pick moq-lite in SETUP, so the SDK never offers one. |
| Path and token | WebTransport: the CONNECT URL. Native QUIC: PATH in SETUP | The upgrade request's path and query, as on WebTransport (the relay's `Binding::Uri`); no PATH or AUTHORITY in SETUP |
| A refused token at connect | the session is closed with code 0x2 `unauthorized`, which the SDK reports as `UNAUTHORIZED` in phase `connecting` | the relay asks its auth source before it upgrades, and answers a refusal with HTTP 401 (`serve_ws`). A WebSocket client sees only a failed handshake, so the SDK reports `TRANSPORT_ERROR` in phase `connecting`: a token that is bad and a relay that is unreachable look the same. Measured with an `--auth-url` server refusing everything but one token: a bad and an empty token each failed in about 0.1 s with `TRANSPORT_ERROR`, and the auth server logged the refusal with `"transport":"websocket"` |
| A grant's expiry on a live session | closed with 0x2 `unauthorized`: `UNAUTHORIZED` in phase `connection` | the same: a QMux application close with 0x2, `UNAUTHORIZED` in phase `connection`, about 3 s after a grant that expired 3 s on (publisher and subscriber, Node) |
| A publisher's process is killed | silent until the relay's QUIC idle timeout: viewers get done(0) `internal error` 13.0–13.1 s later (6 of 6) | the kernel closes the TCP connection, and viewers get done(0) `internal error` 10–17 ms later (3 of 3) |
| A publisher's process is stopped (SIGSTOP) | the same 13 s (3 of 3) | the kernel still acknowledges TCP, so only the relay's WebSocket keep-alive notices (a ping every 5 s, 30 s without a frame): done(0) 29.96 s later (3 of 3) |
| Subgroup reset codes | native QUIC: in the HTTP/3 encoding ([subgroup resets](#subgroup-resets), TA-27) | as they are: a forwarded reset arrives as code 1, whichever transport the publisher used (3 of 3, publisher over WebSocket and over native QUIC); QMux does not map codes (qmux 0.5.2) |
| Stream multiplexing | independent QUIC streams | one TCP connection: a lost packet holds up every stream behind it (head-of-line blocking); a send stream's close resolves at hand-over to the socket (TA-15) |
| Datagrams | negotiated by QUIC | unavailable to the SDK: QMux can carry them, but the adapter offers none |

The crash rows had the subscriber on WebSocket in every run; only the publisher's transport changed.
A dial that falls back to WebSocket costs the time the WebTransport attempt took: in Chromium 147
against the local relay, a connect took 8–14 ms over WebTransport, 48–60 ms straight over WebSocket,
64–72 ms through `withWebSocketFallback` when UDP to the port was rejected (ICMP port unreachable),
and 4.05–4.08 s when it was silently dropped, the then-default 4 s handshake timeout plus the
WebSocket connect (3 of 3 each, UDP filtered with nftables on the relay host). Since #392 the
WebSocket dial races WebTransport after a 250 ms head start, so a silently dropped UDP path should
cost about 250 ms plus the WebSocket connect; that has not been measured yet.

The live scenario ([behavior](behavior.md#live-smoke-test)) passed over WebSocket in Node 24,
Chromium 147, Firefox 148 and Playwright's WebKit (Safari 26.4's engine, on Linux), and through the
fallback in Chromium, against the same relay. That says nothing about Safari on macOS or iOS, and the
fleets themselves could not be reached from where this was measured.

## Reproduce against a local relay

Requires Docker, OpenSSL, the repository's installed dependencies, and Playwright Chromium
(`cd ts && pnpm exec playwright install chromium`). Run from the repository root. These commands
create an anonymous `moqdev/moq-relay:0.17.18` test relay (the fleet's version as of 2026-12-08;
it has the `LOCATION_FILTER` framing fix from 0.17.3 and the [duplicate-announce](#duplicate-announce)
preference from 0.17.16) on loopback and a short-lived ECDSA certificate trusted explicitly by the
test clients. The certificate is copied into the container rather than bind-mounted, so the recipe
also works when the Docker daemon cannot see the local filesystem.

```sh
interop_dir=$(mktemp -d)
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -keyout "$interop_dir/key.pem" -out "$interop_dir/cert.pem" -days 7 \
  -subj /CN=localhost -addext subjectAltName=DNS:localhost,IP:127.0.0.1

docker create --name relay-sdk-interop -p 127.0.0.1:4443:4443/udp moqdev/moq-relay:0.17.18 \
  --listen '[::]:4443' --listen-tls-cert /tls/cert.pem --listen-tls-key /tls/key.pem \
  --auth-public '**'
docker cp "$interop_dir/." relay-sdk-interop:/tls
docker start relay-sdk-interop

export RELAY_ANONYMOUS=1 RELAY_URL=https://127.0.0.1:4443
unset RELAY_TOKEN
export RELAY_CA_FILE="$interop_dir/cert.pem"
export RELAY_CERTIFICATE_HASH=$(openssl x509 -in "$interop_dir/cert.pem" -outform DER | openssl dgst -sha256 -r | cut -d ' ' -f 1)
mise run python:test:relay
mise run ts:test:relay

docker rm -f relay-sdk-interop
rm -r "$interop_dir"
unset RELAY_ANONYMOUS RELAY_URL RELAY_CA_FILE RELAY_CERTIFICATE_HASH
```

The relay URL is an IPv4 literal because the port is published on `127.0.0.1` only. Where
`localhost` resolves to `::1` first, nothing listens there: the Node run falls back to the next
address and passes, but Chromium and aioquic do not, so the TypeScript summary reads `DIVERGED`. The
certificate carries `IP:127.0.0.1` for Python's `RELAY_CA_FILE` hostname check, and keeps
`DNS:localhost` for hosts where `localhost` is IPv4.

If the Docker daemon runs in another network namespace, such as a sidecar or a VM whose published
ports do not reach this machine's loopback, replace `-p 127.0.0.1:4443:4443/udp` with
`--network host`; the relay listens on `[::]`, so `127.0.0.1` still reaches it. On 2026-10-01 the
recipe passed for Python, Node and Chromium both as written and with `--network host`, on a host
where `localhost` resolves to `::1` first; on 2026-10-05 it was verified with the then-pinned 0.17.0
image.

Both tests publish binary, text, and empty payloads, then connect a second subscriber
**after** the relay has received content. They require `SUBSCRIBE_OK` to contain
`LARGEST_OBJECT` and verify that the late subscriber receives the next live object.
This exercises the relay's encoder independently of the SDK codecs and in-process hubs.
Successful output includes `lateSubscriberLargestObject`.

Current SDK builds need moq-relay 0.15.4 or later to end a track cleanly (see the PUBLISH_DONE row
above), so the image tag should not go below that. The flags are those of 0.15.x and 0.17.x:
moq-relay 0.14.17 took `--server-bind`, `--tls-cert`, `--tls-key` and `--web-http-listen` instead,
and `--auth-public ''` for an anonymous relay, which 0.15.8 rejects. The PUBLISH_DONE table above
was measured against local 0.15.x images; to reproduce it, use those tags.

`RELAY_ANONYMOUS=1` skips the token prompt; if `RELAY_TOKEN` is set, it is still used.
`RELAY_CA_FILE` adds the local certificate as a Python trust root.
`RELAY_CERTIFICATE_HASH` pins its SHA-256 DER hash for browser WebTransport and for the TypeScript
smoke test's Node run over native QUIC. That Node run uses `RELAY_CA_FILE` as its `ca` only when no
hash is set, and only with a CA-signed leaf: the self-signed certificate above is not accepted as its
own trust anchor. These are smoke-test options; normal SDK TLS verification remains unchanged.

### Over WebSocket

The recipe above publishes only the relay's UDP port, so it reaches QUIC alone. To run the WebSocket
runtimes as well, add the relay's WebSocket listener on the same port and publish its TCP side:
`-p 127.0.0.1:4443:4443/tcp` beside the UDP mapping, and
`--web-https-listen '[::]:4443' --web-https-cert /tls/cert.pem --web-https-key /tls/key.pem` beside
the other flags (those of 0.17.x). Then trust the certificate in Node, which reads extra roots only
as it starts, and pick the runtimes:

```sh
export NODE_EXTRA_CA_CERTS="$interop_dir/cert.pem"
RELAY_RUNTIME=node-websocket,chromium-websocket,webkit-websocket,firefox-websocket,chromium-fallback \
  mise run ts:test:relay
unset NODE_EXTRA_CA_CERTS
```

The browsers ignore certificate errors on their WebSockets whenever `RELAY_CERTIFICATE_HASH` or
`RELAY_CA_FILE` is set, since a page cannot pin a WebSocket's certificate. `chromium-fallback` dials
WebTransport without the hash, so against this relay its WebTransport handshake fails and it falls
back; each fallback is reported as a `fallback` phase. WebKit and Firefox need Playwright's builds
(`pnpm exec playwright install webkit firefox`). The table in
[QMux over WebSocket](#qmux-over-websocket) was measured this way with a moq-relay 0.17.5 binary
built from source rather than the image.
