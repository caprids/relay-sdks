# Receipt: served namespaces and the folder mapper on moq-relay 0.17.9

Measured 2026-10-30 (UTC) from the Sprite `moq-ws-relay-sdks` for job relay-zzdb.29
([#406](https://github.com/muxinc/relay-sdks/issues/406)). The findings are summarised in
[spec/relay-interop.md](../../spec/relay-interop.md#served-namespaces-on-0179); this file keeps what they rest on:
the harnesses, the commands, the test media and the raw output. No token appears here.

## Environment

- Relay: relay.mux.global, which resolved to `oci1.phx.relay.mux.global` (144.24.8.249); cross-region runs also used
  `oci1.fra.relay.mux.global` (141.147.3.24). moq-relay 0.17.9 (OCI fleet), `moqt-22`.
- Credentials: Switchboard client token from the Sprites connector (account `moq-tools`, `POST /v1/tokens`, kid
  `moq-tools_tools`, path `moq-ws-relay-sdks`), root `moq-tools/moq-ws-relay-sdks`, publish and subscribe `""`. Every
  run used a fresh namespace beneath it, so no relay cache was warm.
- SDK: branch `served-namespaces` (stacked on `stored-tracks-fetch`), Node 24.18, `@caprid/relay-quic` built from the
  tree (cargo 1.90), Mediabunny 1.58.1.

## Step 1: does the relay route a never-announced namespace beneath an announced one?

The smallest harness that answers it: the core's publish session (`createMoqtPublishSession` over
`nativeQuicTransport`) announces `[run, 'pfx']` and holds stored tracks at `[run, 'pfx']`, `[run, 'pfx', 'f1']` and
`[run, 'pfx', 'f4']` (registered at the deeper namespaces directly, which the core allows; only `[run, 'pfx']` is
ever announced). A tap logs every request the relay sends the publisher. A subscriber (`connectRelaySubscriber`) then
asks for those and for names nothing holds.

```js
// Step 1 (relay-zzdb.29): does moq-relay route a request for a never-announced namespace under an announced prefix?
// Publisher: core session, announces N = [run, 'pfx'], registers a stored track at N + ['f1'] (never announced).
// Subscriber: SUBSCRIBE, FETCH, TRACK_STATUS for N+['f1'] 'video' (registered) and N+['f2'] 'video' (not registered),
// plus a control: [run, 'other'] 'video' (outside the prefix). Every request the relay sends the publisher is logged.
import { createMoqtPublishSession, SETUP_OPTION } from '@caprid/moq-core';
import { ControlMessageDeframer, decodeControlMessage } from '@caprid/moq-core/wire';
import { connectRelaySubscriber } from '@caprid/relay/node';
import { nativeQuicTransport } from '@caprid/relay-quic';

const token = process.env.RELAY_TOKEN;
const ROOM = 'moq-tools/moq-ws-relay-sdks';
const [pubHost, subHost] = [process.argv[2] ?? 'relay.mux.global', process.argv[3] ?? 'relay.mux.global'];
const run = `zzdb29-s1-${Date.now().toString(36)}`;
const N = [run, 'pfx'];
const t0 = performance.now();
const log = (event, f = {}) => console.log(JSON.stringify({ ms: Math.round(performance.now() - t0), event, ...f }));
const enc = new TextEncoder();

async function publisher() {
  const url = new URL(`https://${pubHost}/${ROOM}`);
  const created = nativeQuicTransport()(url.href, ['moqt-22', 'moqt-20']);
  await created.ready;
  const transport = created.transport;
  const tap = (stream) => {
    const deframer = new ControlMessageDeframer();
    let first = true;
    const readable = stream.readable.pipeThrough(new TransformStream({
      transform(chunk, c) {
        try {
          for (const frame of deframer.push(chunk)) {
            const m = decodeControlMessage(frame, transport.protocol);
            const r = m.request ?? m;
            if (first || m.kind !== 'goaway') log('publisher got', { kind: m.kind, ns: r.trackNamespace ?? r.trackNamespacePrefix, track: r.trackName, filter: r.parameters?.locationFilter });
            first = false;
          }
        } catch (e) { log('undecoded', { e: String(e) }); }
        c.enqueue(chunk);
      },
    }));
    return { readable, writable: stream.writable };
  };
  const incoming = transport.incomingBidirectionalStreams.pipeThrough(new TransformStream({ transform: (s, c) => c.enqueue(tap(s)) }));
  const proxy = new Proxy(transport, { get(t, k) { if (k === 'incomingBidirectionalStreams') return incoming; const v = Reflect.get(t, k, t); return typeof v === 'function' ? v.bind(t) : v; } });
  const session = createMoqtPublishSession(proxy, {
    setupOptions: [
      { type: SETUP_OPTION.PATH, value: enc.encode(`${url.pathname}?jwt=${token}`) },
      { type: SETUP_OPTION.AUTHORITY, value: enc.encode(url.host) },
    ],
    callbacks: { onAnnounced: ({ namespace }) => log('announced', { namespace }), onClosed: (i) => log('pub closed', { e: String(i.error ?? '') }) },
  });
  await session.ready;
  session.announce(N);
  for (const ns of [N, [...N, 'f1'], [...N, 'f4']]) session.registerTrack({
    trackNamespace: ns, trackName: 'video', getLargestObject: () => ({ group: 1, object: 2 }),
    storedObjects: { endOfTrack: true, readObjects: async (req) => {
      log('readObjects', { group: req.group, start: req.startObject, end: req.endObject });
      return [0, 1, 2].filter((o) => o >= req.startObject && (req.endObject === undefined || o <= req.endObject)).map((o) => ({ objectId: o, payload: enc.encode(`g${req.group}o${o}`) }));
    } },
  });
  return session;
}

const pub = await publisher();
await new Promise((r) => setTimeout(r, 1500));
const sub = await connectRelaySubscriber({ url: `https://${subHost}/${ROOM}`, getToken: () => token });
const src = sub.trackSource;
const dec = new TextDecoder();
function subscribe(ns, track) {
  return new Promise((resolve) => {
    const objs = []; const s0 = performance.now();
    const done = (r) => { clearTimeout(timer); try { s.cancel(); } catch {} resolve({ ...r, objs, ms: Math.round(performance.now() - s0) }); };
    const timer = setTimeout(() => done({ timeout: true }), 8000);
    const s = src.subscribe({ trackNamespace: ns, trackName: track, parameters: { locationFilter: { type: 'relative-group', groupsBeforeNext: 1 } } }, {
      onOk: (ok) => log('sub ok', { ns, largest: ok.parameters.largestObject }),
      onError: (e) => done({ error: `${e.errorCode} ${e.reason}` }),
      onObject: (o) => { objs.push(`${o.groupId}/${o.objectId}:${o.status ?? ''}:${dec.decode(o.payload)}`); },
      onDone: (d) => done({ done: d }),
    });
  });
}
function fetchGroup(ns, track, group) {
  return new Promise((resolve) => {
    const objs = []; const s0 = performance.now();
    const timer = setTimeout(() => resolve({ timeout: true, objs }), 8000);
    const fin = (r) => { clearTimeout(timer); resolve({ ...r, objs, ms: Math.round(performance.now() - s0) }); };
    src.fetch({ trackNamespace: ns, trackName: track, parameters: { locationFilter: { type: 'absolute', start: { group, object: 0 }, endGroupDelta: 0 } } }, {
      onEntry: (e) => { if (e.kind === 'object') objs.push(`${e.groupId}/${e.objectId}:${dec.decode(e.payload)}`); },
      onEnd: () => fin({ end: true }), onReset: ({ error }) => fin({ reset: String(error?.message ?? error) }),
      onError: (e) => fin({ error: `${e.errorCode} ${e.reason}` }),
    });
  });
}
function status(ns, track) {
  return new Promise((resolve) => {
    const timer = setTimeout(() => resolve({ timeout: true }), 8000);
    src.trackStatus({ trackNamespace: ns, trackName: track }, {
      onOk: (s) => { clearTimeout(timer); resolve({ ok: true, largest: s.parameters.largestObject }); },
      onError: (e) => { clearTimeout(timer); resolve({ error: `${e.errorCode} ${e.reason}` }); },
    });
  });
}
log('config', { pubHost, subHost, run });
log('result', { what: 'TRACK_STATUS f1', r: await status([...N, 'f1'], 'video') });
log('result', { what: 'SUBSCRIBE f1', r: await subscribe([...N, 'f1'], 'video') });
log('result', { what: 'FETCH f1 g0', r: await fetchGroup([...N, 'f1'], 'video', 0) });
log('result', { what: 'SUBSCRIBE f2 (unregistered under prefix)', r: await subscribe([...N, 'f2'], 'video') });
log('result', { what: 'FETCH f3 g0 (unregistered, first request is FETCH)', r: await fetchGroup([...N, 'f3'], 'video', 0) });
log('result', { what: 'CONTROL exact N: FETCH g0 first access', r: await fetchGroup(N, 'video', 0) });
log('result', { what: 'CONTROL exact N: SUBSCRIBE', r: await subscribe(N, 'video') });
log('result', { what: 'CONTROL exact N: FETCH g0 after subscribe', r: await fetchGroup(N, 'video', 0) });
log('result', { what: 'f4: FETCH g1 first access (newest group)', r: await fetchGroup([...N, 'f4'], 'video', 1) });
log('result', { what: 'f4: FETCH g0 first access', r: await fetchGroup([...N, 'f4'], 'video', 0) });
log('result', { what: 'SUBSCRIBE outside prefix', r: await subscribe([run, 'other'], 'video') });
pub.close();
await sub.close?.();
setTimeout(() => process.exit(0), 3000);

```

Run as `RELAY_TOKEN=... node step1.mjs <publisher host> <subscriber host>` from `ts/`, for
`relay.mux.global relay.mux.global`, `oci1.phx… oci1.fra…`, `oci1.fra… oci1.phx…` and `oci1.phx… oci1.phx…`.

### Same region (relay.mux.global, both ends)

```jsonl
{"ms":617,"event":"publisher got","kind":"subscribe-namespace","ns":[]}
{"ms":2221,"event":"config","pubHost":"relay.mux.global","subHost":"relay.mux.global","run":"zzdb29-s1-mvvg3l54"}
{"ms":2241,"event":"result","what":"TRACK_STATUS f1","r":{"error":"3 TRACK_STATUS is not supported"}}
{"ms":2262,"event":"publisher got","kind":"subscribe","ns":["zzdb29-s1-mvvg3l54","pfx","f1"],"track":"video","filter":{"type":"next-object"}}
{"ms":2331,"event":"result","what":"SUBSCRIBE f1","r":{"done":{"kind":"publish-done","statusCode":2,"streamCount":2,"reason":"track ended"},"objs":["1/0:normal:g1o0","1/1:normal:g1o1","1/2:normal:g1o2","2/0:end-of-track:"],"ms":89}}
{"ms":2351,"event":"publisher got","kind":"fetch","ns":["zzdb29-s1-mvvg3l54","pfx","f1"],"track":"video","filter":{"type":"absolute","start":{"group":0,"object":0},"endGroupDelta":0}}
{"ms":2375,"event":"result","what":"FETCH f1 g0","r":{"end":true,"objs":["0/0:g0o0","0/1:g0o1","0/2:g0o2"],"ms":43}}
{"ms":2396,"event":"publisher got","kind":"subscribe","ns":["zzdb29-s1-mvvg3l54","pfx","f2"],"track":"video","filter":{"type":"next-object"}}
{"ms":2417,"event":"result","what":"SUBSCRIBE f2 (unregistered under prefix)","r":{"error":"16 not found","objs":[],"ms":42}}
{"ms":2436,"event":"publisher got","kind":"subscribe","ns":["zzdb29-s1-mvvg3l54","pfx","f3"],"track":"video","filter":{"type":"next-object"}}
{"ms":2456,"event":"result","what":"FETCH f3 g0 (unregistered, first request is FETCH)","r":{"error":"16 not found","objs":[],"ms":39}}
{"ms":2475,"event":"result","what":"SUBSCRIBE outside prefix","r":{"error":"16 unroutable","objs":[],"ms":19}}
```

### Across regions, with the exact-namespace control

```jsonl
{"ms":273,"event":"publisher got","kind":"subscribe-namespace","ns":[]}
{"ms":2264,"event":"config","pubHost":"oci1.phx.relay.mux.global","subHost":"oci1.fra.relay.mux.global","run":"zzdb29-s1-mvvg4oup"}
{"ms":2407,"event":"result","what":"TRACK_STATUS f1","r":{"error":"3 TRACK_STATUS is not supported"}}
{"ms":2561,"event":"publisher got","kind":"subscribe","ns":["zzdb29-s1-mvvg4oup","pfx","f1"],"track":"video","filter":{"type":"next-object"}}
{"ms":3029,"event":"result","what":"SUBSCRIBE f1","r":{"done":{"kind":"publish-done","statusCode":2,"streamCount":2,"reason":"track ended"},"objs":["1/0:normal:g1o0","1/1:normal:g1o1","1/2:normal:g1o2","2/0:end-of-track:"],"ms":621}}
{"ms":3172,"event":"result","what":"FETCH f1 g0","r":{"error":"0 dropped","objs":[],"ms":143}}
{"ms":3325,"event":"publisher got","kind":"subscribe","ns":["zzdb29-s1-mvvg4oup","pfx","f2"],"track":"video","filter":{"type":"next-object"}}
{"ms":3479,"event":"result","what":"SUBSCRIBE f2 (unregistered under prefix)","r":{"error":"16 not found","objs":[],"ms":307}}
{"ms":3631,"event":"publisher got","kind":"subscribe","ns":["zzdb29-s1-mvvg4oup","pfx","f3"],"track":"video","filter":{"type":"next-object"}}
{"ms":3783,"event":"result","what":"FETCH f3 g0 (unregistered, first request is FETCH)","r":{"error":"16 not found","objs":[],"ms":304}}
{"ms":3935,"event":"publisher got","kind":"subscribe","ns":["zzdb29-s1-mvvg4oup","pfx"],"track":"video","filter":{"type":"next-object"}}
{"ms":4096,"event":"publisher got","kind":"fetch","ns":["zzdb29-s1-mvvg4oup","pfx"],"track":"video","filter":{"type":"absolute","start":{"group":0,"object":0},"endGroupDelta":0}}
{"ms":4217,"event":"result","what":"CONTROL exact N: FETCH g0 first access","r":{"error":"0 remote error: code=0","objs":[],"ms":434}}
{"ms":4669,"event":"result","what":"CONTROL exact N: SUBSCRIBE","r":{"done":{"kind":"publish-done","statusCode":2,"streamCount":2,"reason":"track ended"},"objs":["1/0:normal:g1o0","1/1:normal:g1o1","1/2:normal:g1o2","2/0:end-of-track:"],"ms":452}}
{"ms":4812,"event":"result","what":"CONTROL exact N: FETCH g0 after subscribe","r":{"error":"0 dropped","objs":[],"ms":142}}
{"ms":4963,"event":"publisher got","kind":"subscribe","ns":["zzdb29-s1-mvvg4oup","pfx","f4"],"track":"video","filter":{"type":"next-object"}}
{"ms":5119,"event":"result","what":"f4: FETCH g1 first access (newest group)","r":{"end":true,"objs":["1/0:g1o0","1/1:g1o1","1/2:g1o2"],"ms":307}}
{"ms":5318,"event":"result","what":"f4: FETCH g0 first access","r":{"error":"0 dropped","objs":[],"ms":199}}
{"ms":5461,"event":"result","what":"SUBSCRIBE outside prefix","r":{"error":"16 unroutable","objs":[],"ms":143}}
{"ms":111,"event":"publisher got","kind":"subscribe-namespace","ns":[]}
{"ms":1711,"event":"config","pubHost":"oci1.phx.relay.mux.global","subHost":"oci1.phx.relay.mux.global","run":"zzdb29-s1-mvvg4vg6"}
{"ms":1732,"event":"result","what":"TRACK_STATUS f1","r":{"error":"3 TRACK_STATUS is not supported"}}
{"ms":1753,"event":"publisher got","kind":"subscribe","ns":["zzdb29-s1-mvvg4vg6","pfx","f1"],"track":"video","filter":{"type":"next-object"}}
{"ms":1841,"event":"result","what":"SUBSCRIBE f1","r":{"done":{"kind":"publish-done","statusCode":2,"streamCount":2,"reason":"track ended"},"objs":["1/0:normal:g1o0","1/1:normal:g1o1","1/2:normal:g1o2","2/0:end-of-track:"],"ms":109}}
{"ms":1863,"event":"publisher got","kind":"fetch","ns":["zzdb29-s1-mvvg4vg6","pfx","f1"],"track":"video","filter":{"type":"absolute","start":{"group":0,"object":0},"endGroupDelta":0}}
{"ms":1886,"event":"result","what":"FETCH f1 g0","r":{"end":true,"objs":["0/0:g0o0","0/1:g0o1","0/2:g0o2"],"ms":45}}
{"ms":1907,"event":"publisher got","kind":"subscribe","ns":["zzdb29-s1-mvvg4vg6","pfx","f2"],"track":"video","filter":{"type":"next-object"}}
{"ms":1927,"event":"result","what":"SUBSCRIBE f2 (unregistered under prefix)","r":{"error":"16 not found","objs":[],"ms":41}}
{"ms":1947,"event":"publisher got","kind":"subscribe","ns":["zzdb29-s1-mvvg4vg6","pfx","f3"],"track":"video","filter":{"type":"next-object"}}
{"ms":1966,"event":"result","what":"FETCH f3 g0 (unregistered, first request is FETCH)","r":{"error":"16 not found","objs":[],"ms":38}}
{"ms":1986,"event":"publisher got","kind":"subscribe","ns":["zzdb29-s1-mvvg4vg6","pfx"],"track":"video","filter":{"type":"next-object"}}
{"ms":2006,"event":"publisher got","kind":"fetch","ns":["zzdb29-s1-mvvg4vg6","pfx"],"track":"video","filter":{"type":"absolute","start":{"group":0,"object":0},"endGroupDelta":0}}
{"ms":2026,"event":"result","what":"CONTROL exact N: FETCH g0 first access","r":{"end":true,"objs":["0/0:g0o0","0/1:g0o1","0/2:g0o2"],"ms":61}}
{"ms":2083,"event":"result","what":"CONTROL exact N: SUBSCRIBE","r":{"done":{"kind":"publish-done","statusCode":2,"streamCount":2,"reason":"track ended"},"objs":["1/0:normal:g1o0","1/1:normal:g1o1","1/2:normal:g1o2","2/0:end-of-track:"],"ms":56}}
{"ms":2103,"event":"result","what":"CONTROL exact N: FETCH g0 after subscribe","r":{"end":true,"objs":["0/0:g0o0","0/1:g0o1","0/2:g0o2"],"ms":20}}
{"ms":2124,"event":"publisher got","kind":"subscribe","ns":["zzdb29-s1-mvvg4vg6","pfx","f4"],"track":"video","filter":{"type":"next-object"}}
{"ms":2144,"event":"publisher got","kind":"fetch","ns":["zzdb29-s1-mvvg4vg6","pfx","f4"],"track":"video","filter":{"type":"absolute","start":{"group":1,"object":0},"endGroupDelta":0}}
{"ms":2145,"event":"result","what":"f4: FETCH g1 first access (newest group)","r":{"end":true,"objs":["1/0:g1o0","1/1:g1o1","1/2:g1o2"],"ms":40}}
{"ms":2164,"event":"publisher got","kind":"fetch","ns":["zzdb29-s1-mvvg4vg6","pfx","f4"],"track":"video","filter":{"type":"absolute","start":{"group":0,"object":0},"endGroupDelta":0}}
{"ms":2183,"event":"result","what":"f4: FETCH g0 first access","r":{"end":true,"objs":["0/0:g0o0","0/1:g0o1","0/2:g0o2"],"ms":38}}
{"ms":2204,"event":"result","what":"SUBSCRIBE outside prefix","r":{"error":"16 unroutable","objs":[],"ms":21}}
{"ms":596,"event":"publisher got","kind":"subscribe-namespace","ns":[]}
{"ms":2407,"event":"config","pubHost":"oci1.fra.relay.mux.global","subHost":"oci1.phx.relay.mux.global","run":"zzdb29-s1-mvvg5823"}
{"ms":2434,"event":"result","what":"TRACK_STATUS f1","r":{"error":"3 TRACK_STATUS is not supported"}}
{"ms":2590,"event":"publisher got","kind":"subscribe","ns":["zzdb29-s1-mvvg5823","pfx","f1"],"track":"video","filter":{"type":"next-object"}}
{"ms":2906,"event":"result","what":"SUBSCRIBE f1","r":{"done":{"kind":"publish-done","statusCode":2,"streamCount":2,"reason":"track ended"},"objs":["1/0:normal:g1o0","1/1:normal:g1o1","1/2:normal:g1o2","2/0:end-of-track:"],"ms":471}}
{"ms":2925,"event":"result","what":"FETCH f1 g0","r":{"error":"0 dropped","objs":[],"ms":19}}
{"ms":3077,"event":"publisher got","kind":"subscribe","ns":["zzdb29-s1-mvvg5823","pfx","f2"],"track":"video","filter":{"type":"next-object"}}
{"ms":3228,"event":"result","what":"SUBSCRIBE f2 (unregistered under prefix)","r":{"error":"16 not found","objs":[],"ms":302}}
{"ms":3379,"event":"publisher got","kind":"subscribe","ns":["zzdb29-s1-mvvg5823","pfx","f3"],"track":"video","filter":{"type":"next-object"}}
{"ms":3529,"event":"result","what":"FETCH f3 g0 (unregistered, first request is FETCH)","r":{"error":"16 not found","objs":[],"ms":301}}
{"ms":3680,"event":"publisher got","kind":"subscribe","ns":["zzdb29-s1-mvvg5823","pfx"],"track":"video","filter":{"type":"next-object"}}
{"ms":3963,"event":"publisher got","kind":"fetch","ns":["zzdb29-s1-mvvg5823","pfx"],"track":"video","filter":{"type":"absolute","start":{"group":0,"object":0},"endGroupDelta":0}}
{"ms":3997,"event":"result","what":"CONTROL exact N: FETCH g0 first access","r":{"error":"0 dropped","objs":[],"ms":468}}
{"ms":4078,"event":"result","what":"CONTROL exact N: SUBSCRIBE","r":{"done":{"kind":"publish-done","statusCode":2,"streamCount":2,"reason":"track ended"},"objs":["1/0:normal:g1o0","1/1:normal:g1o1","1/2:normal:g1o2","2/0:end-of-track:"],"ms":81}}
{"ms":4097,"event":"result","what":"CONTROL exact N: FETCH g0 after subscribe","r":{"error":"0 dropped","objs":[],"ms":19}}
{"ms":4249,"event":"publisher got","kind":"subscribe","ns":["zzdb29-s1-mvvg5823","pfx","f4"],"track":"video","filter":{"type":"next-object"}}
{"ms":4403,"event":"result","what":"f4: FETCH g1 first access (newest group)","r":{"end":true,"objs":["1/0:g1o0","1/1:g1o1","1/2:g1o2"],"ms":306}}
{"ms":4554,"event":"publisher got","kind":"fetch","ns":["zzdb29-s1-mvvg5823","pfx","f4"],"track":"video","filter":{"type":"absolute","start":{"group":0,"object":0},"endGroupDelta":0}}
{"ms":4567,"event":"result","what":"f4: FETCH g0 first access","r":{"error":"0 dropped","objs":[],"ms":164}}
{"ms":4586,"event":"result","what":"SUBSCRIBE outside prefix","r":{"error":"16 unroutable","objs":[],"ms":19}}
```

## Step 4: the folder mapper on first access

### Test media

Generated on the measuring host with ffmpeg 8.0.1 (Ubuntu) and libx264 (not downloaded):

```sh
#!/bin/bash
# Test media for relay-zzdb.29: libx264 with B-frames (bframes=2), 2 s GOP at 30 fps (keyint 60, no scenecut).
set -e
cd "$(dirname "$0")"
X264="-c:v libx264 -preset veryfast -profile:v high -pix_fmt yuv420p -x264-params bframes=2:keyint=60:min-keyint=60:scenecut=0"
SRC720="-f lavfi -i testsrc2=size=1280x720:rate=30 -f lavfi -i sine=frequency=440:sample_rate=48000"
# 1. header at the start (faststart), Opus audio
ffmpeg -y -hide_banner -loglevel error $SRC720 -t 60 $X264 -b:v 2M -c:a libopus -b:a 96k -movflags +faststart header-start.mp4
# 2. header at the end (ffmpeg's default), AAC audio
ffmpeg -y -hide_banner -loglevel error $SRC720 -t 60 $X264 -b:v 2M -c:a aac -b:a 128k header-end.mp4
# 3. fragmented, one fragment per keyframe, with mfra (written by default)
ffmpeg -y -hide_banner -loglevel error $SRC720 -t 60 $X264 -b:v 2M -c:a aac -b:a 128k -movflags +frag_keyframe+empty_moov+default_base_moof frag-mfra.mp4
# 4. fragmented without mfra
ffmpeg -y -hide_banner -loglevel error $SRC720 -t 60 $X264 -b:v 2M -c:a aac -b:a 128k -movflags +frag_keyframe+empty_moov+default_base_moof+skip_trailer frag-nomfra.mp4
echo short-done
# 5. one hour, 1080p30, header at the start, Opus audio
ffmpeg -y -hide_banner -loglevel error -f lavfi -i testsrc2=size=1920x1080:rate=30 -f lavfi -i sine=frequency=440:sample_rate=48000 -t 3600 \
  -c:v libx264 -preset ultrafast -profile:v high -pix_fmt yuv420p -x264-params bframes=2:keyint=60:min-keyint=60:scenecut=0 -b:v 3M \
  -c:a libopus -b:a 64k -movflags +faststart hour-1080p.mp4
echo hour-done
```

| file | size | layout |
| --- | --- | --- |
| header-start.mp4 | 16 012 698 B | `moov` first (faststart), Opus |
| header-end.mp4 | 16 061 977 B | `moov` last, AAC |
| frag-mfra.mp4 | 16 031 855 B | fragmented per keyframe, `mfra` at the end, AAC |
| frag-nomfra.mp4 | 16 030 643 B | fragmented per keyframe, no `mfra`, AAC |
| hour-1080p.mp4 | 1 395 194 585 B | one hour 1920x1080, `moov` first, Opus |

### Commands

From `ts/`, after `pnpm build && pnpm --filter @caprid/relay-quic build:native`, with `MEDIA` the folder above:

```sh
F=header-start.mp4,header-end.mp4,frag-mfra.mp4,frag-nomfra.mp4,hour-1080p.mp4
RELAY_TOKEN=... node --expose-gc examples/vod-folder/measure.mjs $MEDIA --room moq-tools/moq-ws-relay-sdks \
  --files $F --concurrent --failures --memory hour-1080p.mp4          # local, run 1 (run 2 without --memory)
RELAY_TOKEN=... node examples/vod-folder/measure.mjs $MEDIA --room moq-tools/moq-ws-relay-sdks \
  --files $F --concurrent --failures --http-latency-ms 20             # and 50; two runs each
```

Each run starts with a warm-up (two video groups of a throwaway copy) so the first file measured does not pay for the
QUIC connections' congestion windows alone; without it the first file's middle group took 415-472 ms to its first
object instead of 100-170 ms.

### What changed during the measurements

- Mediabunny's prefetch profiles read far more than the header: on a fragmented file `fileSystem` read 6.0 MB and
  `network` all 16 MB during the header pass. The mapper now reads with prefetch `none` and widens only group reads.
- The first concurrent run over HTTP +50 ms timed out 8 of 10 requests: four read-ahead windows thrashed under ten
  group reads in flight (a 533 kB read per frame, 248 MB in all). Windows are now kept least recently used first up to
  16 MB per file and dropped after 5 s idle; the same test then finished in 918-1061 ms with 26 reads.
- Audio group 0 of the Opus files failed every time: the Opus pre-skip makes the first timestamp -6.5 ms, and a LOC
  timestamp cannot be negative. Every track of such a file is now shifted by one offset, which the index summary
  states as `offsetUs`.

### Raw output

### local, run 1

```jsonl
{"event":"memory per opened file","file":"hour-1080p.mp4","sizeBytes":1395194585,"groups":1800,"videoFrames":108000,"audioFrames":180001,"header":{"reads":5,"bytes":3478967,"ms":1004.343267},"summaryBytes":103510,"catalogBytes":653,"ptsArrayBytes":2304008,"perFileHeapMB":22.36,"perFileExternalMB":9.34,"perFileRssMB":77.89,"gcExposed":true}
{"event":"first access","source":"local","file":"header-start.mp4","sizeBytes":16012698,"catalog":{"firstMs":83.7,"totalMs":83.9,"audioListed":true},"header":{"reads":5,"bytes":60867,"ms":20.6},"headerOpens":1,"index":{"firstMs":82.7,"bytes":1825,"groups":30},"middleVideo":{"group":15,"firstMs":100.4,"totalMs":156,"objects":60,"read":{"reads":2,"bytes":1067514,"payloadBytes":529229}},"newestGroupFill":{"group":29,"reads":1,"bytes":531460,"payloadBytes":499548},"relayRequestsForVideo":["subscribe+fill next-object","fetch g15"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audio":{"objects":100,"firstMs":97.8,"identical":true}}
{"event":"first access","source":"local","file":"header-end.mp4","sizeBytes":16061977,"catalog":{"firstMs":74.3,"totalMs":74.5,"audioListed":false},"header":{"reads":7,"bytes":64670,"ms":11.4},"headerOpens":1,"index":{"firstMs":83.7,"bytes":964,"groups":30},"middleVideo":{"group":15,"firstMs":108.3,"totalMs":135.4,"objects":60,"read":{"reads":2,"bytes":1070800,"payloadBytes":529229}},"newestGroupFill":{"group":29,"reads":1,"bytes":535400,"payloadBytes":499548},"relayRequestsForVideo":["subscribe+fill next-object","fetch g15"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audioLeftOut":"mp4a.40.2: The audio adapter currently supports Opus"}
{"event":"first access","source":"local","file":"frag-mfra.mp4","sizeBytes":16031855,"catalog":{"firstMs":87.9,"totalMs":88,"audioListed":false},"header":{"reads":98,"bytes":34780,"ms":25.2},"headerOpens":1,"index":{"firstMs":81.8,"bytes":968,"groups":30},"middleVideo":{"group":15,"firstMs":114.3,"totalMs":141.6,"objects":60,"read":{"reads":1,"bytes":534396,"payloadBytes":529229}},"newestGroupFill":{"group":29,"reads":1,"bytes":533851,"payloadBytes":499548},"relayRequestsForVideo":["subscribe+fill next-object","fetch g15"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audioLeftOut":"mp4a.40.2: The audio adapter currently supports Opus"}
{"event":"first access","source":"local","file":"frag-nomfra.mp4","sizeBytes":16030643,"catalog":{"firstMs":91.3,"totalMs":91.5,"audioListed":false},"header":{"reads":96,"bytes":33572,"ms":27.7},"headerOpens":1,"index":{"firstMs":81.7,"bytes":968,"groups":30},"middleVideo":{"group":15,"firstMs":102.7,"totalMs":129.3,"objects":60,"read":{"reads":1,"bytes":534355,"payloadBytes":529229}},"newestGroupFill":{"group":29,"reads":1,"bytes":532639,"payloadBytes":499548},"relayRequestsForVideo":["subscribe+fill next-object","fetch g15"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audioLeftOut":"mp4a.40.2: The audio adapter currently supports Opus"}
{"event":"first access","source":"local","file":"hour-1080p.mp4","sizeBytes":1395194585,"catalog":{"firstMs":1117.9,"totalMs":1118,"audioListed":true},"header":{"reads":5,"bytes":3478967,"ms":1052},"headerOpens":1,"index":{"firstMs":89.9,"bytes":103510,"groups":1800},"middleVideo":{"group":900,"firstMs":100.7,"totalMs":138.6,"objects":60,"read":{"reads":1,"bytes":775109,"payloadBytes":664272}},"newestGroupFill":{"group":1799,"reads":1,"bytes":773005,"payloadBytes":750172},"relayRequestsForVideo":["subscribe+fill next-object","fetch g900"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audio":{"objects":100,"firstMs":107.4,"identical":true}}
{"event":"ten simultaneous first requests","requests":["catalog g0","index g0","video g0","video g1","video g2","video g3","video g4","video g5","audio g0","audio g1"],"ok":10,"errors":[],"mapperErrors":[],"headerOpens":1,"header":{"reads":5,"bytes":60867,"ms":17.21760499999982},"slowestMs":306,"relayRequests":["subscribe catalog","subscribe video","subscribe index","subscribe audio","fetch catalog","fetch video","fetch video","fetch video","fetch video","fetch video","fetch video","fetch audio","fetch audio","fetch index"]}
{"event":"failures","movedBeforeRequest":{"error":"16 not found","ms":63.2},"changedBeforeRequest":{"error":"16 not found","ms":63},"movedAfterOpen":{"before":"ok","after":"0 remote error: code=0","ms":62.1},"outsidePrefix":{"error":"16 unroutable","ms":41.3},"notAnAddress":{"error":"16 not found","ms":61.2}}
{"summary":{"url":"https://relay.mux.global/moq-tools/moq-ws-relay-sdks","run":"zzdb29-m-mvvhc66v","relayRequests":62}}
```

### local, run 2

```jsonl
{"event":"first access","source":"local","file":"header-start.mp4","sizeBytes":16012698,"catalog":{"firstMs":112,"totalMs":112.2,"audioListed":true},"header":{"reads":5,"bytes":60867,"ms":21.7},"headerOpens":1,"index":{"firstMs":131.2,"bytes":1825,"groups":30},"middleVideo":{"group":15,"firstMs":167.4,"totalMs":192,"objects":60,"read":{"reads":2,"bytes":1067514,"payloadBytes":529229}},"newestGroupFill":{"group":29,"reads":1,"bytes":531460,"payloadBytes":499548},"relayRequestsForVideo":["subscribe+fill next-object","fetch g15"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audio":{"objects":100,"firstMs":140.2,"identical":true}}
{"event":"first access","source":"local","file":"header-end.mp4","sizeBytes":16061977,"catalog":{"firstMs":103.7,"totalMs":103.8,"audioListed":false},"header":{"reads":7,"bytes":64670,"ms":11.2},"headerOpens":1,"index":{"firstMs":132.8,"bytes":964,"groups":30},"middleVideo":{"group":15,"firstMs":155.9,"totalMs":181.7,"objects":60,"read":{"reads":2,"bytes":1070800,"payloadBytes":529229}},"newestGroupFill":{"group":29,"reads":1,"bytes":535400,"payloadBytes":499548},"relayRequestsForVideo":["subscribe+fill next-object","fetch g15"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audioLeftOut":"mp4a.40.2: The audio adapter currently supports Opus"}
{"event":"first access","source":"local","file":"frag-mfra.mp4","sizeBytes":16031855,"catalog":{"firstMs":124.3,"totalMs":124.5,"audioListed":false},"header":{"reads":98,"bytes":34780,"ms":34.2},"headerOpens":1,"index":{"firstMs":130.8,"bytes":968,"groups":30},"middleVideo":{"group":15,"firstMs":152.3,"totalMs":181.1,"objects":60,"read":{"reads":1,"bytes":534396,"payloadBytes":529229}},"newestGroupFill":{"group":29,"reads":1,"bytes":533851,"payloadBytes":499548},"relayRequestsForVideo":["subscribe+fill next-object","fetch g15"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audioLeftOut":"mp4a.40.2: The audio adapter currently supports Opus"}
{"event":"first access","source":"local","file":"frag-nomfra.mp4","sizeBytes":16030643,"catalog":{"firstMs":111.7,"totalMs":111.9,"audioListed":false},"header":{"reads":96,"bytes":33572,"ms":21.6},"headerOpens":1,"index":{"firstMs":130.5,"bytes":968,"groups":30},"middleVideo":{"group":15,"firstMs":156.1,"totalMs":192.3,"objects":60,"read":{"reads":1,"bytes":534355,"payloadBytes":529229}},"newestGroupFill":{"group":29,"reads":1,"bytes":532639,"payloadBytes":499548},"relayRequestsForVideo":["subscribe+fill next-object","fetch g15"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audioLeftOut":"mp4a.40.2: The audio adapter currently supports Opus"}
{"event":"first access","source":"local","file":"hour-1080p.mp4","sizeBytes":1395194585,"catalog":{"firstMs":1099.7,"totalMs":1099.9,"audioListed":true},"header":{"reads":5,"bytes":3478967,"ms":1004.2},"headerOpens":1,"index":{"firstMs":136.2,"bytes":103510,"groups":1800},"middleVideo":{"group":900,"firstMs":147.2,"totalMs":186.1,"objects":60,"read":{"reads":1,"bytes":775109,"payloadBytes":664272}},"newestGroupFill":{"group":1799,"reads":1,"bytes":773005,"payloadBytes":750172},"relayRequestsForVideo":["subscribe+fill next-object","fetch g900"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audio":{"objects":100,"firstMs":137.6,"identical":true}}
{"event":"ten simultaneous first requests","requests":["catalog g0","index g0","video g0","video g1","video g2","video g3","video g4","video g5","audio g0","audio g1"],"ok":10,"errors":[],"mapperErrors":[],"headerOpens":1,"header":{"reads":5,"bytes":60867,"ms":16.130293000000165},"slowestMs":353.5,"relayRequests":["subscribe catalog","subscribe index","subscribe video","subscribe audio","fetch video","fetch video","fetch video","fetch video","fetch video","fetch video","fetch catalog","fetch audio","fetch audio","fetch index"]}
{"event":"failures","movedBeforeRequest":{"error":"16 not found","ms":89.4},"changedBeforeRequest":{"error":"16 not found","ms":89.9},"movedAfterOpen":{"before":"ok","after":"0 remote error: code=0","ms":89.2},"outsidePrefix":{"error":"16 unroutable","ms":46.6},"notAnAddress":{"error":"16 not found","ms":88.3}}
{"summary":{"url":"https://relay.mux.global/moq-tools/moq-ws-relay-sdks","run":"zzdb29-m-mvvhd44c","relayRequests":62}}
```

### http20, run 1

```jsonl
{"event":"first access","source":"http +20 ms/request","file":"header-start.mp4","sizeBytes":16012698,"catalog":{"firstMs":253.3,"totalMs":253.6,"audioListed":true},"header":{"reads":5,"bytes":60867,"ms":163.2},"headerOpens":1,"index":{"firstMs":129.2,"bytes":1825,"groups":30},"middleVideo":{"group":15,"firstMs":213.2,"totalMs":240.1,"objects":60,"read":{"reads":2,"bytes":1067514,"payloadBytes":529229}},"newestGroupFill":{"group":29,"reads":1,"bytes":531460,"payloadBytes":499548},"relayRequestsForVideo":["subscribe+fill next-object","fetch g15"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audio":{"objects":100,"firstMs":137.4,"identical":true}}
{"event":"first access","source":"http +20 ms/request","file":"header-end.mp4","sizeBytes":16061977,"catalog":{"firstMs":289.4,"totalMs":289.6,"audioListed":false},"header":{"reads":7,"bytes":64670,"ms":199.4},"headerOpens":1,"index":{"firstMs":129.3,"bytes":964,"groups":30},"middleVideo":{"group":15,"firstMs":214.1,"totalMs":238,"objects":60,"read":{"reads":2,"bytes":1070800,"payloadBytes":529229}},"newestGroupFill":{"group":29,"reads":1,"bytes":535400,"payloadBytes":499548},"relayRequestsForVideo":["subscribe+fill next-object","fetch g15"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audioLeftOut":"mp4a.40.2: The audio adapter currently supports Opus"}
{"event":"first access","source":"http +20 ms/request","file":"frag-mfra.mp4","sizeBytes":16031855,"catalog":{"firstMs":2429,"totalMs":2429.1,"audioListed":false},"header":{"reads":98,"bytes":34780,"ms":2337.5},"headerOpens":1,"index":{"firstMs":130.9,"bytes":968,"groups":30},"middleVideo":{"group":15,"firstMs":187.7,"totalMs":215,"objects":60,"read":{"reads":1,"bytes":534396,"payloadBytes":529229}},"newestGroupFill":{"group":29,"reads":1,"bytes":533851,"payloadBytes":499548},"relayRequestsForVideo":["subscribe+fill next-object","fetch g15"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audioLeftOut":"mp4a.40.2: The audio adapter currently supports Opus"}
{"event":"first access","source":"http +20 ms/request","file":"frag-nomfra.mp4","sizeBytes":16030643,"catalog":{"firstMs":2376.9,"totalMs":2377.1,"audioListed":false},"header":{"reads":96,"bytes":33572,"ms":2282.8},"headerOpens":1,"index":{"firstMs":135,"bytes":968,"groups":30},"middleVideo":{"group":15,"firstMs":182.4,"totalMs":205,"objects":60,"read":{"reads":1,"bytes":534355,"payloadBytes":529229}},"newestGroupFill":{"group":29,"reads":1,"bytes":532639,"payloadBytes":499548},"relayRequestsForVideo":["subscribe+fill next-object","fetch g15"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audioLeftOut":"mp4a.40.2: The audio adapter currently supports Opus"}
{"event":"first access","source":"http +20 ms/request","file":"hour-1080p.mp4","sizeBytes":1395194585,"catalog":{"firstMs":1253.9,"totalMs":1254.2,"audioListed":true},"header":{"reads":5,"bytes":3478967,"ms":1164.4},"headerOpens":1,"index":{"firstMs":137,"bytes":103510,"groups":1800},"middleVideo":{"group":900,"firstMs":182,"totalMs":216.7,"objects":60,"read":{"reads":1,"bytes":775109,"payloadBytes":664272}},"newestGroupFill":{"group":1799,"reads":1,"bytes":773005,"payloadBytes":750172},"relayRequestsForVideo":["subscribe+fill next-object","fetch g900"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audio":{"objects":100,"firstMs":139.8,"identical":true}}
{"event":"ten simultaneous first requests","requests":["catalog g0","index g0","video g0","video g1","video g2","video g3","video g4","video g5","audio g0","audio g1"],"ok":10,"errors":[],"mapperErrors":[],"headerOpens":1,"header":{"reads":5,"bytes":60867,"ms":156.9150210000007},"slowestMs":588.2,"relayRequests":["subscribe video","subscribe catalog","subscribe index","subscribe audio","fetch video","fetch video","fetch video","fetch video","fetch video","fetch video","fetch index","fetch audio","fetch audio","fetch catalog"]}
{"event":"failures","movedBeforeRequest":{"error":"16 not found","ms":110.7},"changedBeforeRequest":{"error":"16 not found","ms":110.5},"movedAfterOpen":{"before":"ok","after":"0 remote error: code=0","ms":111.3},"outsidePrefix":{"error":"16 unroutable","ms":46.4},"notAnAddress":{"error":"16 not found","ms":87.2}}
{"summary":{"url":"https://relay.mux.global/moq-tools/moq-ws-relay-sdks","run":"zzdb29-m-mvvhcbe2","rangeServer":{"requests":278,"ranges":257,"bytes":19821993},"relayRequests":62}}
```

### http20, run 2

```jsonl
{"event":"first access","source":"http +20 ms/request","file":"header-start.mp4","sizeBytes":16012698,"catalog":{"firstMs":257.8,"totalMs":258,"audioListed":true},"header":{"reads":5,"bytes":60867,"ms":167.6},"headerOpens":1,"index":{"firstMs":135.2,"bytes":1825,"groups":30},"middleVideo":{"group":15,"firstMs":226.5,"totalMs":250.3,"objects":60,"read":{"reads":2,"bytes":1067514,"payloadBytes":529229}},"newestGroupFill":{"group":29,"reads":1,"bytes":531460,"payloadBytes":499548},"relayRequestsForVideo":["subscribe+fill next-object","fetch g15"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audio":{"objects":100,"firstMs":142.6,"identical":true}}
{"event":"first access","source":"http +20 ms/request","file":"header-end.mp4","sizeBytes":16061977,"catalog":{"firstMs":285.5,"totalMs":285.8,"audioListed":false},"header":{"reads":7,"bytes":64670,"ms":196.6},"headerOpens":1,"index":{"firstMs":135.3,"bytes":964,"groups":30},"middleVideo":{"group":15,"firstMs":224.2,"totalMs":251.7,"objects":60,"read":{"reads":2,"bytes":1070800,"payloadBytes":529229}},"newestGroupFill":{"group":29,"reads":1,"bytes":535400,"payloadBytes":499548},"relayRequestsForVideo":["subscribe+fill next-object","fetch g15"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audioLeftOut":"mp4a.40.2: The audio adapter currently supports Opus"}
{"event":"first access","source":"http +20 ms/request","file":"frag-mfra.mp4","sizeBytes":16031855,"catalog":{"firstMs":2425.1,"totalMs":2425.5,"audioListed":false},"header":{"reads":98,"bytes":34780,"ms":2335},"headerOpens":1,"index":{"firstMs":135.5,"bytes":968,"groups":30},"middleVideo":{"group":15,"firstMs":187.8,"totalMs":216.2,"objects":60,"read":{"reads":1,"bytes":534396,"payloadBytes":529229}},"newestGroupFill":{"group":29,"reads":1,"bytes":533851,"payloadBytes":499548},"relayRequestsForVideo":["subscribe+fill next-object","fetch g15"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audioLeftOut":"mp4a.40.2: The audio adapter currently supports Opus"}
{"event":"first access","source":"http +20 ms/request","file":"frag-nomfra.mp4","sizeBytes":16030643,"catalog":{"firstMs":2391.2,"totalMs":2391.5,"audioListed":false},"header":{"reads":96,"bytes":33572,"ms":2302},"headerOpens":1,"index":{"firstMs":135,"bytes":968,"groups":30},"middleVideo":{"group":15,"firstMs":192.8,"totalMs":217,"objects":60,"read":{"reads":1,"bytes":534355,"payloadBytes":529229}},"newestGroupFill":{"group":29,"reads":1,"bytes":532639,"payloadBytes":499548},"relayRequestsForVideo":["subscribe+fill next-object","fetch g15"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audioLeftOut":"mp4a.40.2: The audio adapter currently supports Opus"}
{"event":"first access","source":"http +20 ms/request","file":"hour-1080p.mp4","sizeBytes":1395194585,"catalog":{"firstMs":1344.3,"totalMs":1344.4,"audioListed":true},"header":{"reads":5,"bytes":3478967,"ms":1250.9},"headerOpens":1,"index":{"firstMs":144,"bytes":103510,"groups":1800},"middleVideo":{"group":900,"firstMs":182.9,"totalMs":217.6,"objects":60,"read":{"reads":1,"bytes":775109,"payloadBytes":664272}},"newestGroupFill":{"group":1799,"reads":1,"bytes":773005,"payloadBytes":750172},"relayRequestsForVideo":["subscribe+fill next-object","fetch g900"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audio":{"objects":100,"firstMs":149.7,"identical":true}}
{"event":"ten simultaneous first requests","requests":["catalog g0","index g0","video g0","video g1","video g2","video g3","video g4","video g5","audio g0","audio g1"],"ok":10,"errors":[],"mapperErrors":[],"headerOpens":1,"header":{"reads":5,"bytes":60867,"ms":163.6286970000001},"slowestMs":639.1,"relayRequests":["subscribe catalog","subscribe index","subscribe audio","subscribe video","fetch catalog","fetch index","fetch audio","fetch video","fetch audio","fetch video","fetch video","fetch video","fetch video","fetch video"]}
{"event":"failures","movedBeforeRequest":{"error":"16 not found","ms":111.1},"changedBeforeRequest":{"error":"16 not found","ms":110.9},"movedAfterOpen":{"before":"ok","after":"0 remote error: code=0","ms":113.8},"outsidePrefix":{"error":"16 unroutable","ms":41.3},"notAnAddress":{"error":"16 not found","ms":88.5}}
{"summary":{"url":"https://relay.mux.global/moq-tools/moq-ws-relay-sdks","run":"zzdb29-m-mvvhda9w","rangeServer":{"requests":279,"ranges":258,"bytes":20309439},"relayRequests":62}}
```

### http50, run 1

```jsonl
{"event":"first access","source":"http +50 ms/request","file":"header-start.mp4","sizeBytes":16012698,"catalog":{"firstMs":436.7,"totalMs":436.8,"audioListed":true},"header":{"reads":5,"bytes":60867,"ms":346.3},"headerOpens":1,"index":{"firstMs":130.7,"bytes":1825,"groups":30},"middleVideo":{"group":15,"firstMs":280,"totalMs":302.5,"objects":60,"read":{"reads":2,"bytes":1067514,"payloadBytes":529229}},"newestGroupFill":{"group":29,"reads":2,"bytes":1065217,"payloadBytes":499548},"relayRequestsForVideo":["subscribe+fill next-object","fetch g15"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audio":{"objects":100,"firstMs":139.1,"identical":true}}
{"event":"first access","source":"http +50 ms/request","file":"header-end.mp4","sizeBytes":16061977,"catalog":{"firstMs":528,"totalMs":528.3,"audioListed":false},"header":{"reads":7,"bytes":64670,"ms":438.5},"headerOpens":1,"index":{"firstMs":128.9,"bytes":964,"groups":30},"middleVideo":{"group":15,"firstMs":283.3,"totalMs":306.2,"objects":60,"read":{"reads":2,"bytes":1070800,"payloadBytes":529229}},"newestGroupFill":{"group":29,"reads":2,"bytes":1070800,"payloadBytes":499548},"relayRequestsForVideo":["subscribe+fill next-object","fetch g15"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audioLeftOut":"mp4a.40.2: The audio adapter currently supports Opus"}
{"event":"first access","source":"http +50 ms/request","file":"frag-mfra.mp4","sizeBytes":16031855,"catalog":{"firstMs":5401.6,"totalMs":5401.8,"audioListed":false},"header":{"reads":98,"bytes":34780,"ms":5312},"headerOpens":1,"index":{"firstMs":129.7,"bytes":968,"groups":30},"middleVideo":{"group":15,"firstMs":217,"totalMs":242.2,"objects":60,"read":{"reads":1,"bytes":534396,"payloadBytes":529229}},"newestGroupFill":{"group":29,"reads":2,"bytes":1068247,"payloadBytes":499548},"relayRequestsForVideo":["subscribe+fill next-object","fetch g15"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audioLeftOut":"mp4a.40.2: The audio adapter currently supports Opus"}
{"event":"first access","source":"http +50 ms/request","file":"frag-nomfra.mp4","sizeBytes":16030643,"catalog":{"firstMs":5288.1,"totalMs":5288.3,"audioListed":false},"header":{"reads":96,"bytes":33572,"ms":5198.9},"headerOpens":1,"index":{"firstMs":129.9,"bytes":968,"groups":30},"middleVideo":{"group":15,"firstMs":221.1,"totalMs":246.7,"objects":60,"read":{"reads":1,"bytes":534355,"payloadBytes":529229}},"newestGroupFill":{"group":29,"reads":2,"bytes":1066994,"payloadBytes":499548},"relayRequestsForVideo":["subscribe+fill next-object","fetch g15"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audioLeftOut":"mp4a.40.2: The audio adapter currently supports Opus"}
{"event":"first access","source":"http +50 ms/request","file":"hour-1080p.mp4","sizeBytes":1395194585,"catalog":{"firstMs":1461.2,"totalMs":1461.4,"audioListed":true},"header":{"reads":5,"bytes":3478967,"ms":1371.2},"headerOpens":1,"index":{"firstMs":135.9,"bytes":103510,"groups":1800},"middleVideo":{"group":900,"firstMs":212.7,"totalMs":247.8,"objects":60,"read":{"reads":1,"bytes":775109,"payloadBytes":664272}},"newestGroupFill":{"group":1799,"reads":2,"bytes":1548114,"payloadBytes":750172},"relayRequestsForVideo":["subscribe+fill next-object","fetch g900"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audio":{"objects":100,"firstMs":138,"identical":true}}
{"event":"ten simultaneous first requests","requests":["catalog g0","index g0","video g0","video g1","video g2","video g3","video g4","video g5","audio g0","audio g1"],"ok":10,"errors":[],"mapperErrors":[],"headerOpens":1,"header":{"reads":5,"bytes":60867,"ms":343.09064699999726},"slowestMs":1060.7,"relayRequests":["subscribe index","subscribe catalog","subscribe audio","subscribe video","fetch index","fetch catalog","fetch audio","fetch audio","fetch video","fetch video","fetch video","fetch video","fetch video","fetch video"]}
{"event":"failures","movedBeforeRequest":{"error":"16 not found","ms":142.9},"changedBeforeRequest":{"error":"16 not found","ms":143.8},"movedAfterOpen":{"before":"ok","after":"0 remote error: code=0","ms":145.4},"outsidePrefix":{"error":"16 unroutable","ms":46.5},"notAnAddress":{"error":"16 not found","ms":87.2}}
{"summary":{"url":"https://relay.mux.global/moq-tools/moq-ws-relay-sdks","run":"zzdb29-m-mvvhcmgb","rangeServer":{"requests":280,"ranges":259,"bytes":20843196},"relayRequests":62}}
```

### http50, run 2

```jsonl
{"event":"first access","source":"http +50 ms/request","file":"header-start.mp4","sizeBytes":16012698,"catalog":{"firstMs":440.4,"totalMs":440.5,"audioListed":true},"header":{"reads":5,"bytes":60867,"ms":348.8},"headerOpens":1,"index":{"firstMs":131.7,"bytes":1825,"groups":30},"middleVideo":{"group":15,"firstMs":289.4,"totalMs":316.6,"objects":60,"read":{"reads":2,"bytes":1067514,"payloadBytes":529229}},"newestGroupFill":{"group":29,"reads":2,"bytes":1065217,"payloadBytes":499548},"relayRequestsForVideo":["subscribe+fill next-object","fetch g15"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audio":{"objects":100,"firstMs":142.2,"identical":true}}
{"event":"first access","source":"http +50 ms/request","file":"header-end.mp4","sizeBytes":16061977,"catalog":{"firstMs":537.4,"totalMs":537.6,"audioListed":false},"header":{"reads":7,"bytes":64670,"ms":446.7},"headerOpens":1,"index":{"firstMs":130.5,"bytes":964,"groups":30},"middleVideo":{"group":15,"firstMs":279.7,"totalMs":300.9,"objects":60,"read":{"reads":2,"bytes":1070800,"payloadBytes":529229}},"newestGroupFill":{"group":29,"reads":2,"bytes":1070800,"payloadBytes":499548},"relayRequestsForVideo":["subscribe+fill next-object","fetch g15"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audioLeftOut":"mp4a.40.2: The audio adapter currently supports Opus"}
{"event":"first access","source":"http +50 ms/request","file":"frag-mfra.mp4","sizeBytes":16031855,"catalog":{"firstMs":5399.5,"totalMs":5399.6,"audioListed":false},"header":{"reads":98,"bytes":34780,"ms":5309.2},"headerOpens":1,"index":{"firstMs":133.8,"bytes":968,"groups":30},"middleVideo":{"group":15,"firstMs":229.9,"totalMs":254,"objects":60,"read":{"reads":1,"bytes":534396,"payloadBytes":529229}},"newestGroupFill":{"group":29,"reads":2,"bytes":1068247,"payloadBytes":499548},"relayRequestsForVideo":["subscribe+fill next-object","fetch g15"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audioLeftOut":"mp4a.40.2: The audio adapter currently supports Opus"}
{"event":"first access","source":"http +50 ms/request","file":"frag-nomfra.mp4","sizeBytes":16030643,"catalog":{"firstMs":5318.3,"totalMs":5318.4,"audioListed":false},"header":{"reads":96,"bytes":33572,"ms":5227.1},"headerOpens":1,"index":{"firstMs":130.6,"bytes":968,"groups":30},"middleVideo":{"group":15,"firstMs":230.8,"totalMs":256,"objects":60,"read":{"reads":1,"bytes":534355,"payloadBytes":529229}},"newestGroupFill":{"group":29,"reads":2,"bytes":1066994,"payloadBytes":499548},"relayRequestsForVideo":["subscribe+fill next-object","fetch g15"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audioLeftOut":"mp4a.40.2: The audio adapter currently supports Opus"}
{"event":"first access","source":"http +50 ms/request","file":"hour-1080p.mp4","sizeBytes":1395194585,"catalog":{"firstMs":1655.1,"totalMs":1655.2,"audioListed":true},"header":{"reads":5,"bytes":3478967,"ms":1557.9},"headerOpens":1,"index":{"firstMs":140.1,"bytes":103510,"groups":1800},"middleVideo":{"group":900,"firstMs":211.9,"totalMs":242.1,"objects":60,"read":{"reads":1,"bytes":775109,"payloadBytes":664272}},"newestGroupFill":{"group":1799,"reads":2,"bytes":1548114,"payloadBytes":750172},"relayRequestsForVideo":["subscribe+fill next-object","fetch g900"],"identicalToFilePackets":true,"indexPtsMatchFile":true,"audio":{"objects":100,"firstMs":142.8,"identical":true}}
{"event":"ten simultaneous first requests","requests":["catalog g0","index g0","video g0","video g1","video g2","video g3","video g4","video g5","audio g0","audio g1"],"ok":10,"errors":[],"mapperErrors":[],"headerOpens":1,"header":{"reads":5,"bytes":60867,"ms":339.2128320000011},"slowestMs":918.5,"relayRequests":["subscribe index","subscribe video","subscribe catalog","subscribe audio","fetch index","fetch video","fetch video","fetch video","fetch video","fetch video","fetch video","fetch audio","fetch audio","fetch catalog"]}
{"event":"failures","movedBeforeRequest":{"error":"16 not found","ms":142.4},"changedBeforeRequest":{"error":"16 not found","ms":143},"movedAfterOpen":{"before":"ok","after":"0 remote error: code=0","ms":144.6},"outsidePrefix":{"error":"16 unroutable","ms":47.2},"notAnAddress":{"error":"16 not found","ms":88.5}}
{"summary":{"url":"https://relay.mux.global/moq-tools/moq-ws-relay-sdks","run":"zzdb29-m-mvvhdlgl","rangeServer":{"requests":278,"ranges":257,"bytes":19821993},"relayRequests":62}}
```
