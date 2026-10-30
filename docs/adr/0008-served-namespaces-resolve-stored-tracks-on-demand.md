---
status: proposed
date: 2026-10-30
---

# Served namespaces resolve stored tracks on demand

[ADR 0007](0007-stored-tracks-serve-fetch-from-an-application-reader.md) lets a publisher serve a
recording it holds, but only a track it has registered: the publish session looked up the exact
namespace and track name of every SUBSCRIBE, FETCH and TRACK_STATUS and refused everything else with
`DOES_NOT_EXIST`. That rules out a mapper: a process next to a large store of recordings (a folder now,
an object store bucket later, possibly millions of files) that makes them readable over MoQ without
uploading them and without announcing or registering anything per file. Registering every file up
front costs memory and startup per file, and tells every relay the whole inventory.

moq-relay already routes the alternative. An announcement there is a route for a prefix ("a route
claims capability, not inventory", `rs/moq-net/src/model/origin.rs` at `moq-relay-v0.17.9`), and a
request for a namespace nobody announced falls back to the announced namespace that covers it. We
measured it on relay.mux.global on 2026-10-30: a SUBSCRIBE for a never-announced namespace beneath an
announced one reaches the announcer, in one region and across regions
([relay-interop.md](../../spec/relay-interop.md#served-namespaces-on-0179)). We decided ([#406](https://github.com/muxinc/relay-sdks/issues/406)):

- **`publisher.serveNamespace({ prefix, resolve })` answers requests beneath a prefix on demand.**
  A request no registered track answers, beneath the publisher's namespace and the prefix, is passed to
  `resolve({ path, track, kind, signal })`, which answers a stored-track definition, the shape
  `registerStoredTrack` takes less the name, or `null`. A found track is served exactly as a registered
  stored track; `null` is `DOES_NOT_EXIST`; a throw is `INTERNAL_ERROR` for that request and never ends
  the connection.
- **One `resolve` per track at a time, and found tracks are kept.** Requests for one track that arrive
  together share a pending call: the relay's first access sends a SUBSCRIBE and FETCHes at once. A found
  track is kept while requests use it, and afterwards for an idle timeout, within a size bound, because
  the relay sends one FETCH per group a viewer misses and each would otherwise resolve again. A `null`
  answer or a failure is not kept, so a file that appears is served on the next request.
- **Registered tracks take precedence and do not change.** A registered track answers its own name, even
  once closed, so an application that registers tracks sees no difference.
- **The core carries it one level down** (`MoqtPublishSession.serveNamespace`), as it carries stored
  tracks, so an embedder of `@caprid/moq-core` can serve a namespace without the product package.
- **TypeScript first**, as for stored tracks.

The `vod-folder` example is the mapper: `serve-dir <dir> --prefix <p>` serves every MP4 under a folder,
or behind an HTTP server that answers Range requests, at the address
`<prefix>/<relative path>@m=<mtimeMs>-<size>`, with `catalog`, `video`, `audio` (Opus only) and `index`
tracks per file, reading every byte by range through a Mediabunny custom source.

## Considered options

- **A served namespace with a per-track resolver (chosen).** The application decides only what a name
  means; the SDK keeps range resolution, fills, End of Track and cancellation, as ADR 0007 put them.
- **One registered broadcast per mapper, with the file named inside the track name.** Needs no prefix
  routing, and works with `registerStoredTrack` alone if the reader parses the track name, but every
  name must still be registered up front or the session would refuse it, and a relay token can no longer
  be scoped to one file: token scopes are namespace prefixes, and every file shares one namespace.
- **Register every file at startup.** Costs memory and time per file, needs a rescan to see a new
  file, and lists the whole store to every relay that asks.
- **A per-path resolver answering every track of a file at once.** Matches a file's natural unit, and a
  mapper wants one header read per file, but the request names one track, a file's track set depends on
  its codecs, and a mapper can share its file parse across tracks itself (the example does).
- **A raw request callback.** The most general, but every application would reimplement the stored-track
  serving that ADR 0007 put in the SDK.

## Consequences

- The publisher must stay connected while its namespace is on offer, as for stored tracks.
- Any name beneath the prefix reaches `resolve`, including names nobody ever published, so a resolver
  must treat the path as untrusted input (the example accepts only version-suffixed relative paths that
  stay inside its folder).
- moq-relay 0.17.9 answers a viewer's TRACK_STATUS itself and does not forward it, so in practice
  `resolve` sees SUBSCRIBEs first and FETCHes after; TRACK_STATUS goes through it all the same.
- Across regions, moq-relay 0.17.9 forwards the SUBSCRIBE and its fill (the newest group) but answers a
  FETCH of any other group with request error 0 `dropped`, for a registered stored track as much as for
  a found one ([measured](../../spec/relay-interop.md#served-namespaces-on-0179)). History is readable
  only through the region the publisher is connected to until the relay changes.
- Python keeps refusing unregistered tracks until it gains stored tracks and this.
