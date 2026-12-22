# Publishing and subscribing

Relay routes arbitrary byte payloads grouped into **tracks** under **namespaces**. You do not need a media catalog, codec, or player to send data.

## Publish and subscribe with supervised connections

A supervised publisher registers tracks whose writers survive reconnects and token rotations. A supervised subscriber registers named **wants** (`want()`) that automatically retry transient `unroutable` rejections, resubscribe across reconnects, and follow publisher generations.

<!-- tabs -->
<!-- tab: TypeScript -->

```ts
import {
  connectSupervisedPublisher,
  connectSupervisedSubscriber,
  readJSON,
} from '@caprid/relay'; // or '@caprid/relay/node'

const namespace = ['room', 'demo', 'sensor-1'];

// Publisher: register tracks once; writers outlive individual connections.
const publisher = await connectSupervisedPublisher({ namespace, getToken });
const readings = publisher.registerTrack({ track: 'readings' });

// Subscriber: want() follows the publisher's generations automatically.
const subscriber = await connectSupervisedSubscriber({ getToken });
subscriber.want(
  'sensor-1',
  { namespace, track: 'readings', generations: true },
  {
    onObject: (object) => console.log('reading:', readJSON(object)),
    onSubscribed: (info, { namespace: gen }) => console.log('subscribed to', gen),
    onRestarted: ({ reason }) => console.log('restarted:', reason),
    onError: (err) => console.error('permanent error:', err),
  },
);

await readings.writeJSON({ tempC: 21.4, at: Date.now() });

// Later:
subscriber.unwant('sensor-1');
subscriber.close();
await publisher.close();
```

<!-- tab: Python -->

```python
import time
from caprid_relay import (
    WantHandlers,
    connect_supervised_publisher,
    connect_supervised_subscriber,
    read_json,
)

namespace = ["room", "demo", "sensor-1"]

# Publisher: register tracks once; writers outlive individual connections.
publisher = await connect_supervised_publisher(namespace=namespace, get_token=get_token)
readings = publisher.register_track("readings")

# Subscriber: want() follows the publisher's generations automatically.
subscriber = await connect_supervised_subscriber(get_token=get_token)
subscriber.want(
    "sensor-1",
    namespace,
    "readings",
    WantHandlers(
        on_object=lambda obj: print("reading:", read_json(obj)),
        on_subscribed=lambda info, gen: print("subscribed to", gen),
        on_restarted=lambda reason, gen: print("restarted:", reason),
        on_error=lambda err: print("permanent error:", err),
    ),
    generations=True,
)

await readings.write_json({"tempC": 21.4, "at": time.time()})

# Later:
subscriber.unwant("sensor-1")
subscriber.close()
await publisher.close()
```

<!-- /tabs -->

In Node and current Chromium and Firefox, TypeScript connections, supervisors, and event views also support `await using` (matching Python's `async with`) to call `close()` automatically when the block exits—see [Closing and process lifetime](connecting.md#closing-and-process-lifetime).

**By default, a new subscription first receives the relay's cached latest group**, on every track, and that group can be stale. A subscriber can therefore get data it already has, for example from a snapshot or from before a reconnect. If your messages append to state, such as points on a stroke, make them safe to apply twice, for example by giving each batch its start index. On short-lived tracks such as cursors and reactions, put a timestamp in the payload so readers can drop old messages.

### Why `generations: true` matters

A supervised publisher announces each connection as `[...namespace, generation]`. Setting `generations: true` / `generations=True` on `want()` tells the subscriber to discover the publisher's latest generation under `namespace` and seamlessly cut over whenever the publisher reconnects or rotates its token. Omit `generations` only when subscribing to an unsupervised publisher that announces `namespace` directly.

## Publish and subscribe on one connection

A participant in a room or two-way app can publish any number of namespaces and subscribe to others over a single connection and token with `connectSupervisedRelay` / `connect_supervised_relay`:

<!-- tabs -->
<!-- tab: TypeScript -->

```ts
import { connectSupervisedRelay } from '@caprid/relay';

const relay = await connectSupervisedRelay({ getToken });
const me = relay.publish(['room', roomId, myId]); // served as room/<roomId>/<myId>/<generation>
const chat = me.registerTrack({ track: 'chat' });

relay.want('peer-chat', { namespace: ['room', roomId, peerId], track: 'chat', generations: true }, {
  onObject: (object) => console.log(object),
});

await chat.writeText('hello');
await relay.close();
```

<!-- tab: Python -->

```python
from caprid_relay import WantHandlers, connect_supervised_relay

relay = await connect_supervised_relay(get_token=get_token)
me = relay.publish(["room", room_id, my_id])  # served as room/<room_id>/<my_id>/<generation>
chat = me.register_track("chat")

relay.want(
    "peer-chat",
    ["room", room_id, peer_id],
    "chat",
    WantHandlers(on_object=lambda obj: print(obj)),
    generations=True,
)

await chat.write_text("hello")
await relay.close()
```

<!-- /tabs -->

The relay never routes a connection's own announcements back to it, so discovery on `relay` excludes your own roots and subscribing to your own track on the same connection is rejected with request error 16.

## Text, JSON, and raw bytes

Track and group writers support three payload helpers:

- `write(bytes)` — copies any `ArrayBufferView` (TS) or buffer-protocol object such as `bytes`/`memoryview` (Python) and sends one independent group holding one object (up to 16 MiB).
- `writeText(str)` / `write_text(str)` and `readText(obj)` / `read_text(obj)` — strict UTF-8 text. Empty strings are valid.
- `writeJSON(value)` / `write_json(value)` and `readJSON(obj)` / `read_json(obj)` — UTF-8 JSON without schema validation. Empty payloads and `NaN`/`Infinity` are rejected, and so are a `Map` or `Set` (TS) and a `set` (Python). Catch parse errors inside `onObject` to ignore malformed payloads.

Await each `write()` before starting the next. A concurrent write on the same track fails immediately with `WRITE_PENDING` instead of growing an unbounded queue.

Each `write()` creates its own group on its own stream, so separate writes can arrive out of order (for example, a small object overtaking a larger one written just before it). If order matters, sort by `groupId` / `objectId` (`group_id` / `object_id`) rather than arrival order, or put objects that must stay in order into one group with `openGroup()` / `open_group()`.

## Typed tracks

Pair a track name with a `PayloadCodec` once using `defineTrack` / `define_track`, and pass that typed track to both publishers and subscribers so the value type flows end to end. `jsonCodec(parse)` / `json_codec(parse)` wraps any schema validator or parse function:

<!-- tabs -->
<!-- tab: TypeScript -->

```ts
import { defineTrack, jsonCodec } from '@caprid/relay';

interface Reading {
  tempC: number;
  at: number;
}

const Readings = defineTrack(
  'readings',
  jsonCodec<Reading>((value) => {
    const { tempC, at } = value as Partial<Reading>;
    if (typeof tempC !== 'number' || typeof at !== 'number') throw new TypeError('invalid reading');
    return { tempC, at };
  }),
);

// Publisher: registerTrack returns a TypedTrackWriter<Reading>
const writer = publisher.registerTrack({ track: Readings });
await writer.writeValue({ tempC: 21.4, at: Date.now() });

// Subscriber: onValue receives decoded values; malformed payloads go to onDecodeError
subscriber.want(
  'sensor-1',
  { namespace, track: Readings, generations: true },
  {
    onValue: (reading) => console.log('temp:', reading.tempC),
    onDecodeError: (error) => console.warn('bad payload:', error),
  },
);
```

<!-- tab: Python -->

```python
import time
from dataclasses import dataclass
from caprid_relay import TypedWantHandlers, define_track, json_codec


@dataclass(frozen=True)
class Reading:
    temp_c: float
    at: float


def parse_reading(raw: object) -> Reading:
    if not isinstance(raw, dict):
        raise ValueError("expected object")
    return Reading(temp_c=float(raw["temp_c"]), at=float(raw["at"]))


READINGS = define_track("readings", json_codec(parse_reading))

# Publisher: register_track returns a TypedTrackWriter[Reading]
writer = publisher.register_track(READINGS)
await writer.write_value(Reading(temp_c=21.4, at=time.time()))

# Subscriber: on_value receives decoded values; malformed payloads go to on_decode_error
subscriber.want(
    "sensor-1",
    namespace,
    READINGS,
    TypedWantHandlers(
        on_value=lambda reading, _obj: print("temp:", reading.temp_c),
        on_decode_error=lambda err, _obj: print("bad payload:", err),
    ),
    generations=True,
)
```

<!-- /tabs -->

Status-only objects are never passed to the codec, and objects whose decoder throws are skipped. Use `Readings.read(object)` / `READINGS.read(obj)` when decoding manually (for example in `subscribeEvents`).

## Relay demand

Relay follows an announce-and-serve model:

1. `registerTrack()` / `register_track()` registers the track locally. The first registered track triggers the namespace announcement.
2. `write()` waits until the relay has an upstream subscription for the track (**demand**) before sending bytes. By default `writeTimeoutMs` / `write_timeout` is 10 s and covers both waiting for demand and the transport write.
3. If no subscriber appears before the deadline, `write()` fails with `RelayError` code `WRITE_TIMEOUT` and `phase: 'waiting-for-demand'`, meaning **no bytes were sent**. If the relay's solicitations exclude your namespace, it fails with `NAMESPACE_NOT_SOLICITED`. If the token grants no publishing at all (a `get` claim and no `put` claim, such as a viewer's token), the relay never solicits anything, so `write()` and `announced` fail with `NAMESPACE_NOT_SOLICITED` at once instead of waiting.

Check `track.hasDemand` / `track.has_demand` or iterate `track.demandChanges()` / `track.demand_changes()` to send state only when the relay is subscribed (for example, re-sending a catalog or snapshot on each new relay subscription):

<!-- tabs -->
<!-- tab: TypeScript -->

```ts
for await (const demanded of catalog.demandChanges()) {
  if (demanded) await catalog.write(catalogBytes);
}
```

<!-- tab: Python -->

```python
async for demanded in catalog.demand_changes():
    if demanded:
        await catalog.write(catalog_bytes)
```

<!-- /tabs -->

Demand is the relay's single upstream subscription, not a viewer count: a second viewer on the same relay is served from cache and produces no new `true`. When the first viewer is on another relay (or a `moq-lite` viewer), demand briefly toggles `true → false → true` while the relay inspects the track ([relay demand](../../spec/relay-interop.md#relay-demand)).

## Multi-object groups

Use `openGroup()` / `open_group()` when multiple objects belong together on a single QUIC stream (such as a video GOP starting with a keyframe). Pass the first object to `openGroup` so its delivery timeout covers the stream open:

<!-- tabs -->
<!-- tab: TypeScript -->

```ts
const group = await video.openGroup({ payload: keyframeBytes, properties: keyframeProps });
try {
  for (const delta of deltas) {
    await group.write(delta.bytes, { properties: delta.properties });
  }
  await group.close();
} catch (error) {
  group.abort(error);
  throw error;
}
```

<!-- tab: Python -->

```python
group = await video.open_group(keyframe_bytes, properties=keyframe_props)
try:
    for delta in deltas:
        await group.write(delta.bytes, properties=delta.properties)
    await group.close()
except BaseException:
    group.abort()
    raise
```

<!-- /tabs -->

For encoded video and audio, prefer the higher-level `createFrameWriter` / `FrameWriter`, which handles demand skipping, backlog dropping, and keyframe recovery automatically. See [Browser audio & video](browser-media.md) or [Python media & bots](python-media.md).

### Serializing writes on one track

Because a track allows only one pending `write()` or open group at a time (`WRITE_PENDING`), an app that sends multi-step protocols (such as opening a group, writing several objects, closing it, and queueing a follow-up message) should serialize operations on that track:

<!-- tabs -->
<!-- tab: TypeScript -->

```ts
let tail: Promise<void> = Promise.resolve();
let queued = 0;
const MAX_QUEUED = 32;

function enqueue<T>(op: () => Promise<T>): Promise<T> {
  if (queued >= MAX_QUEUED) return Promise.reject(new Error('write queue full'));
  queued++;
  const run = tail.then(async () => {
    try {
      return await op();
    } finally {
      queued--;
    }
  });
  tail = run.then(() => {}, () => {});
  return run;
}

await enqueue(() => ops.writeJSON({ kind: 'clear' }));
```

<!-- tab: Python -->

```python
import asyncio

lock = asyncio.Lock()
queued = 0
MAX_QUEUED = 32

async def enqueue(op):
    global queued
    if queued >= MAX_QUEUED:
        raise RuntimeError("write queue full")
    queued += 1
    try:
        async with lock:
            return await op()
    finally:
        queued -= 1

await enqueue(lambda: ops.write_json({"kind": "clear"}))
```

<!-- /tabs -->

Keep any application write queue bounded (just as `createFrameWriter` / `FrameWriter` bounds waiting frames with `maxBacklog` / `max_backlog`) if producers can outpace delivery.

## Ending a track

Call `close()` when a track finishes normally: viewers receive status `2` (`track ended`) in `onPublisherDone` / `on_publisher_done`. If publishing fails part-way (the source disconnected, a transcode errored), call `abort(error)` instead so viewers know the track is incomplete. They receive status `0` (`internal error`), just as when a publisher drops its connection.

The relay forwards only that failed status, not your error. Locally, `abort()` fails any in-flight write or open group with `error` (or a `CLOSED` `RelayError` if omitted) and resets its stream. Only the first call to `close()` or `abort()` takes effect.

<!-- tabs -->
<!-- tab: TypeScript -->

```ts
try {
  for await (const chunk of source) await track.write(chunk);
  track.close();
} catch (error) {
  track.abort(error);
  throw error;
}
```

<!-- tab: Python -->

```python
try:
    async for chunk in source:
        await track.write(chunk)
    track.close()
except BaseException as error:
    track.abort(error)
    raise
```

<!-- /tabs -->

## Location filters, properties, and delivery timeouts

- **Location filters**: Without a `locationFilter`, subscriptions start at the beginning of the relay's cached latest group. To fetch older cached groups from the relay, pass `parameters: { locationFilter: { type: 'relative-group', groupsBeforeNext: N } }` (TS) or `MessageParameters(location_filter=RelativeGroupFilter(groups_before_next=N))` (Python, with `RelativeGroupFilter` from `moq_core`), where `1` starts at the current group, or an `absolute` start. See [late subscribers](../../spec/relay-interop.md#late-subscribers-and-location-filters).
- **Staleness**: Set `staleAfterMs` / `stale_after` on `want()` to automatically resubscribe a track that goes silent for that duration (triggers `onRestarted` with reason `'stale'`). Use it only for continuously active tracks, not sparse event tracks.
- **Properties & delivery timeouts**: Pass `trackProperties` / `track_properties` on `registerTrack()` and `properties` on `write()`. Properties `0x02` (`OBJECT_DELIVERY_TIMEOUT`) and `0x06` (`SUBGROUP_DELIVERY_TIMEOUT`) bound object age and FIN acknowledgement in milliseconds on the publisher's link. The relay strips most object properties other than Timestamp (`0x10`, scaled by Timescale `0x08`); keep application metadata that must survive intact inside the payload. See [Relay property handling](../../spec/behavior.md#relay-property-handling) and [Delivery timeouts](../../spec/behavior.md#delivery-timeouts).
