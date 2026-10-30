---
status: proposed
date: 2026-10-30
---

# Stored tracks serve FETCH and fills from an application reader

Until now an SDK publisher retained no objects. It answered every FETCH with REQUEST_ERROR
`NOT_SUPPORTED` and failed every nonempty fill on purpose (spec/behavior.md, "Draft-22 protocol
boundaries"). That is right for a live track, whose objects are gone once written, but it leaves no
way to offer video on demand over MoQ: a client that holds a recording cannot let viewers pull its
past groups through the relay. moq-relay is ready for it. When a viewer asks for a track the relay
does not hold, it SUBSCRIBEs upstream with a fill of the current group, and fills each cache miss
with one FETCH per group ([#395](https://github.com/muxinc/relay-sdks/issues/395)). We decided:

- **A stored track is registered on its own, with `publisher.registerStoredTrack`.** The application
  gives the track's properties, its Largest Object, whether that is the track's last object
  (`endOfTrack`, default true), and `readObjects`, an async reader that returns one group's objects
  for a range. It gets back a `RelayStoredTrack` with no writer.
- **The SDK owns the protocol; the application owns the bytes.** The core resolves each range with
  the draft's fetch rules, sends FETCH_OK with End Location and End Of Track, writes the fetch stream
  in group and Object ID order, marks or resets for gaps of unknown status, and handles cancellation.
  The reader only reads a group. Nothing is cached in the SDK: the relay caches, and the application
  can cache inside its reader.
- **A stored track's subscription carries one End of Track object and nothing else.** History comes
  by FETCH and by the fill the relay asks for. The End of Track object after Largest Object is what
  lets moq-relay 0.17.9 finish the group its fill delivered; without it the relay never finishes the
  track's last group (measured, spec/relay-interop.md, "Stored tracks and FETCH on 0.17.9").
- **The core carries the same thing one level down** (`RegisterTrackOptions.storedObjects`), so an
  embedder of `@caprid/moq-core` serves stored tracks without the product package.
- **TypeScript first.** Python follows once this design settles; until then the vocabulary marks it
  TypeScript only.

## Considered options

- **A separate `registerStoredTrack` with a reader (chosen).** A stored track shares the connection,
  the announce and the track name space with written tracks, and nothing else: it has no write slot,
  no demand to wait for and no settling groups, so its own call and result type say so.
- **An option on `registerTrack`.** One call, but its writer would have to refuse every write on a
  stored track, and its demand would mean nothing.
- **Retain written objects in the SDK and serve FETCH from that.** Covers the recent past of a live
  track as well, but the SDK would decide retention for every application and hold media in memory;
  the relay already caches recent groups for viewers. A recording on disk needs no copy in memory.
- **The application answers FETCH itself through raw protocol callbacks.** The most general, but
  every application would reimplement range resolution, End Location, gap marking and cancellation,
  which are the parts that are easy to get wrong.
- **Serve stored objects on the subscription too (a replay).** Not needed for FETCH-based VOD, and
  pacing a replay is an application policy; left for later.

## Consequences

- A publisher that serves stored tracks has to stay connected for as long as the content is offered:
  moq-relay 0.17.9 serves nothing for a namespace whose publisher has gone, and drops what it fetched
  about 30 s after its last consumer.
- FETCH answers from moq-relay 0.17.9 carry no object properties, so a fetched LOC frame has no
  timestamp of its own; a player times fetched frames from the catalog and the payload.
- Python's publisher keeps answering FETCH with `NOT_SUPPORTED` until it gains the same call.
