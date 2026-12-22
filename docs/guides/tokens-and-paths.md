# Tokens and paths

Client tokens control which namespaces a connection can publish to and subscribe to. The rules are small, but token `root`, relay URL paths, relative namespaces, prefix grants, and publisher generations interact. This guide puts the model and common layouts in one place.

For connection setup, transports, and proactive token rotation, see [Connecting and authentication](connecting.md).

## The path model

A Client token is a JWT with three path claims:

- **`root`**: the base path the token is anchored at, starting with your Caprid Namespace (for example `"acme"` or `"acme/games"`).
- **`put`**: an array of path prefixes under `root` that the holder may publish to.
- **`get`**: an array of path prefixes under `root` that the holder may subscribe to and discover.

Every connection dials an HTTPS relay URL. The URL's path acts as a prefix for every namespace the connection passes to the SDK:

- **Omit `url` (recommended).** The SDK reads the token's `root` claim and dials `https://relay.mux.global/<root>`. Every namespace you pass is relative to `root`.
- **Pass a room-rooted `url`.** Use `roomEndpoint` / `room_endpoint` (see [Choosing an endpoint](connecting.md#choosing-an-endpoint)) to dial a specific regional relay, a Self-hosted relay, or a sub-path under `root`. Namespaces are relative to the URL's path.
- **Dial the bare host (`https://relay.mux.global`).** Namespaces are absolute and must include the `root` segments.

The SDK sends namespace fields verbatim without splitting or joining on `/`. A connection cannot escape its URL path: a `..` field is treated as a literal segment, and dialing a URL path outside the token's grant fails at connect with `RelayError` code `UNAUTHORIZED` over WebTransport and native QUIC (over WebSocket, the relay refuses the upgrade and it surfaces as `TRANSPORT_ERROR` while connecting).

### Prefix matching rules

`put` and `get` match **whole path segments** under `root`, not raw character prefixes:

- `[""]` grants everything under `root`.
- `[]` (or omitting the claim) grants nothing for that role.
- Each entry is `/`-separated relative to `root`. A prefix matches that exact namespace and every namespace beneath it.

Assuming `root: "acme"` on a token-rooted connection (`https://relay.mux.global/acme`):

| Claim (`get` or `put`) | Namespace | Allowed | Why |
| --- | --- | --- | --- |
| `[""]` | `['any', 'path']` | Yes | `""` grants everything under `root` |
| `["live"]` | `['live']` | Yes | Exact match |
| `["live"]` | `['live', 'cam1']` | Yes | Whole-segment prefix match |
| `["live"]` | `['lively']` | No | Prefixes match whole segments, not substrings |
| `["games/42"]` | `['games', '42', 'state']` | Yes | Multi-segment prefix covers deeper paths |
| `["games/42"]` | `['games', '43']` | No | Different segment |
| `[]` or omitted | `['live']` | No | Empty or omitted claim grants nothing |

## Worked recipes

### One room per game or session

A backend manages many games under `acme/games/<gameId>` and publishes shared state on a document track. Each browser only reads its own game.

The two sides can use different roots and still address the exact same broadcast (`acme/games/42`):

- **Backend token** (one token covers every game):

```json
{
  "root": "acme",
  "put": ["games"]
}
```

- **Browser token** (scoped to game `42`):

```json
{
  "root": "acme/games",
  "get": ["42"]
}
```

Both sides omit `url`. The backend dials `https://relay.mux.global/acme` and publishes `['games', gameId]`. The browser dials `https://relay.mux.global/acme/games` and subscribes to `[gameId]`.

<!-- tabs -->
<!-- tab: TypeScript -->

```ts
// Backend (Node 24+): root is "acme", namespace is ['games', gameId]
import { connectSupervisedPublisher } from '@caprid/relay/node';
import { createDocumentService } from '@caprid/relay/media';

const publisher = await connectSupervisedPublisher({
  namespace: ['games', gameId],
  getToken: getBackendToken,
});
const encode = (value: unknown) => new TextEncoder().encode(JSON.stringify(value));
const state = createDocumentService(publisher.registerTrack({ track: 'state' }), encode(initialState));
void state.serve();

// Later, when game state changes:
state.update(encode(nextState));
```

```ts
// Browser: root is "acme/games", namespace is [gameId]
import { connectSupervisedSubscriber, readJSON } from '@caprid/relay';

const subscriber = await connectSupervisedSubscriber({ getToken: getPlayerToken });
subscriber.want(
  'state',
  { namespace: [gameId], track: 'state', generations: true },
  {
    onObject: (object) => renderGame(readJSON(object)),
  },
);
```

<!-- tab: Python -->

```python
# Backend: root is "acme", namespace is ["games", game_id]
import asyncio
import json
from caprid_relay import connect_supervised_publisher
from caprid_relay.media import DocumentService

publisher = await connect_supervised_publisher(
    namespace=["games", game_id],
    get_token=get_backend_token,
)
state = DocumentService(
    publisher.register_track("state"),
    json.dumps(initial_state).encode(),
)
serve_task = asyncio.create_task(state.serve())

# Later, when game state changes:
state.update(json.dumps(next_state).encode())
```

```python
# Reader: root is "acme/games", namespace is [game_id]
from caprid_relay import WantHandlers, connect_supervised_subscriber, read_json

subscriber = await connect_supervised_subscriber(get_token=get_player_token)
subscriber.want(
    "state",
    [game_id],
    "state",
    WantHandlers(on_object=lambda obj: render_game(read_json(obj))),
    generations=True,
)
```

<!-- /tabs -->

`put: ["games"]` covers `['games', '42', '<generation>']` because prefix matching applies to whole segments beneath `games`. For the same reason, `get: ["42"]` under `root: "acme/games"` allows discovering and subscribing to every generation under `['42']`.

### One publisher per user

In a multi-user room, each participant should only be able to publish under their own path while subscribing to everyone else in the room.

- **Participant token** for user `ada` in room `42`:

```json
{
  "root": "acme/games",
  "put": ["42/cams/ada"],
  "get": ["42"]
}
```

Use `connectSupervisedRelay` / `connect_supervised_relay` to publish and subscribe on one connection (see [Discovery and presence](discovery-presence.md) for presence heartbeats and roster details):

<!-- tabs -->
<!-- tab: TypeScript -->

```ts
import { connectSupervisedRelay } from '@caprid/relay';

const relay = await connectSupervisedRelay({ getToken: getParticipantToken });

// Publish only under this user's granted prefix.
// Served as 42/cams/ada/<generation>, covered by put: ["42/cams/ada"].
const me = relay.publish([roomId, 'cams', userId]);
const video = me.registerTrack({ track: 'video' });

// Discover and subscribe to every peer in the room.
// A combined relay connection never echoes its own announcements.
relay.publishingRoots(
  { prefix: [roomId, 'cams'] },
  {
    onChanged({ added, removed }) {
      for (const root of added) {
        relay.want(
          `video/${root.id}`,
          { namespace: root.namespace, track: 'video', generations: true },
          { onObject: (object) => showFrame(root.id, object) },
        );
      }
      for (const root of removed) {
        relay.unwant(`video/${root.id}`);
      }
    },
  },
);
```

<!-- tab: Python -->

```python
from caprid_relay import (
    PublishingRootsChange,
    PublishingRootsHandlers,
    WantHandlers,
    connect_supervised_relay,
)

relay = await connect_supervised_relay(get_token=get_participant_token)

# Publish only under this user's granted prefix.
# Served as 42/cams/ada/<generation>, covered by put: ["42/cams/ada"].
me = relay.publish([room_id, "cams", user_id])
video = me.register_track("video")


def on_changed(change: PublishingRootsChange) -> None:
    for root in change.added:
        relay.want(
            f"video/{root.id}",
            root.namespace,
            "video",
            WantHandlers(on_object=lambda obj, rid=root.id: show_frame(rid, obj)),
            generations=True,
        )
    for root in change.removed:
        relay.unwant(f"video/{root.id}")


# Discover and subscribe to every peer in the room.
# A combined relay connection never echoes its own announcements.
relay.publishing_roots([room_id, "cams"], PublishingRootsHandlers(on_changed=on_changed))
```

<!-- /tabs -->

Because `put` is `["42/cams/ada"]`, publishing under `[roomId, 'cams', 'bob']` is never solicited by the relay and its writes fail with `NAMESPACE_NOT_SOLICITED`. Meanwhile `get: ["42"]` lets `ada` read both the shared game state (`[roomId]`) and every participant's camera (`[roomId, 'cams', peerId]`).

### Read-only viewers

A read-only viewer receives a token with `get` and no `put` claim (or `"put": []`):

```json
{
  "root": "acme/games/42",
  "get": [""]
}
```

With `root: "acme/games/42"`, namespaces on the viewer are relative to the room itself. Pass `[]` / `()` to `publishingRoots` / `publishing_roots` to discover every root directly under `acme/games/42`, or `['cams']` to discover cameras under `acme/games/42/cams`.

<!-- tabs -->
<!-- tab: TypeScript -->

```ts
import { connectSupervisedSubscriber } from '@caprid/relay';

const subscriber = await connectSupervisedSubscriber({ getToken: getViewerToken });
subscriber.want(
  'ada-video',
  { namespace: ['cams', 'ada'], track: 'video', generations: true },
  { onObject: (object) => showFrame('ada', object) },
);
```

<!-- tab: Python -->

```python
from caprid_relay import WantHandlers, connect_supervised_subscriber

subscriber = await connect_supervised_subscriber(get_token=get_viewer_token)
subscriber.want(
    "ada-video",
    ["cams", "ada"],
    "video",
    WantHandlers(on_object=lambda obj: show_frame("ada", obj)),
    generations=True,
)
```

<!-- /tabs -->

**What fails fast (and what does not):**

- **Publishing with a `get`-only token fails fast.** Connecting and `registerTrack()` / `register_track()` still succeed, because the token is valid for the connection. As soon as you write (or await `announced` on a low-level publisher), the SDK sees that the JWT has `get` and no `put` and fails with `RelayError` code `NAMESPACE_NOT_SOLICITED` instead of waiting out the 10 s write deadline. On a supervised publisher, writes fail with `NAMESPACE_NOT_SOLICITED` rather than `RECONNECTING`, and the supervisor does not enter a reconnect loop.
- **Publishing outside a non-empty `put` prefix fails at the write deadline.** The SDK does not match `put` prefixes locally. If `put` grants `["42/cams/ada"]` and you publish `['42', 'cams', 'bob']`, the relay solicits only `42/cams/ada` and writes to `bob` fail with `NAMESPACE_NOT_SOLICITED` when the write timeout expires.
- **Discovering outside `get` stays silent.** `publishingRoots()` / `publishing_roots()` on a prefix outside `get` is accepted by the relay and reports an empty list with no error.
- **Subscribing outside `get` depends on `generations`.** A direct `subscribe()` or a `want()` without `generations` gets a request error through `onError` / `on_error`. A `want()` with `generations: true` / `generations=True` discovers a generation before subscribing; because discovery outside `get` stays empty, no subscription is made and the want waits silently with no error.
- **Dialing a URL path outside the token fails at connect.** Over WebTransport and native QUIC, connecting fails with `RelayError` code `UNAUTHORIZED`. Over WebSocket, the relay refuses the upgrade and connecting fails with `TRANSPORT_ERROR`.

### Supervised publishers, generations, and catalogs

By default, a supervised publisher (`connectSupervisedPublisher` / `connect_supervised_publisher` or `relay.publish(...)`) appends one **generation** segment to the namespace you pass:

```text
application namespace:  ['ch', 'main']
served on connection 1: ['ch', 'main', '00m4k9x2a7q1p']
served on connection 2: ['ch', 'main', '00m4k9z8b3r2w']
```

The generation segment is a fixed-width base-36 timestamp plus four random characters, so newer generations sort after older ones as strings.

**What `put` must cover.** Grant the publisher's root namespace (or an ancestor of it), never a single generation segment:

```json
{
  "root": "acme",
  "put": ["ch/main"]
}
```

Whole-segment prefix matching covers `['ch', 'main', '<generation>']` for every reconnect and token rotation.

**What viewers must pass.** Give the viewer a `get` grant that covers the same root (`"get": ["ch/main"]`), and pass the root namespace (without any generation segment) plus `generations: true` / `generations=True` to `want()`:

<!-- tabs -->
<!-- tab: TypeScript -->

```ts
subscriber.want(
  'video',
  { namespace: ['ch', 'main'], track: 'video', generations: true },
  { onObject: (object) => handleVideo(object) },
);
```

<!-- tab: Python -->

```python
subscriber.want(
    "video",
    ["ch", "main"],
    "video",
    WantHandlers(on_object=handle_video),
    generations=True,
)
```

<!-- /tabs -->

For more on how generations cut over make-before-break, see [Publishing and subscribing](pub-sub.md#why-generations-true-matters). If you need non-SDK MOQT viewers to subscribe directly to `['ch', 'main']` with no generation segment, pass `generations: false` / `generations=False` to `connectSupervisedPublisher` / `relay.publish()`, and omit `generations` on `want()`.

#### Which namespace a supervised publisher's catalog names

An MSF catalog built with `buildMsfCatalog` / `build_msf_catalog` writes the `namespace` you pass literally into every track entry, and `parseMsfCatalog` / `parse_msf_catalog` keeps explicit namespaces as written. Because a supervised publisher re-registers tracks on each generation without replaying writes, register the `catalog` track once and keep `createCatalogService(...).serve()` / `CatalogService(...).serve()` running to re-serve the catalog on each generation's demand. Pass the publisher's **root** namespace (`['ch', 'main']`) to the catalog builder, not a single generation's namespace.

Catalog namespaces are relative to the publisher's URL path and are not translated between connections. If viewers dial a different URL path than the publisher (for example, a backend rooted at `acme` publishing `['games', '42']` to browsers rooted at `acme/games`), either give publisher and viewers the same root/URL path or translate the catalog's namespaces into the viewer's scope before subscribing.

On the viewer, subscribe to the catalog track with `generations: true` / `generations=True`, parse it, and pass each track's `namespace` back into `want()` with `generations: true` / `generations=True`:

<!-- tabs -->
<!-- tab: TypeScript -->

```ts
import { CATALOG_TRACK, parseMsfCatalog } from '@caprid/moq-media';

const root = ['ch', 'main'];
let catalogNamespace = root;

subscriber.want(
  'catalog',
  { namespace: root, track: CATALOG_TRACK, generations: true },
  {
    onSubscribed: (_info, target) => {
      catalogNamespace = target.namespace;
    },
    onSwitched: (info) => {
      catalogNamespace = info.to.namespace;
    },
    onObject: (object) => {
      if (object.status !== 'normal') return; // an empty end-of-group or end-of-track marker
      const { tracks } = parseMsfCatalog(object.payload, { catalogNamespace });
      for (const track of tracks) {
        if (track.kind !== 'video') continue;
        // Track entries name the root ['ch', 'main']; follow generations on it.
        const target =
          track.namespace.length === root.length + 1 &&
          root.every((field, i) => track.namespace[i] === field)
            ? root
            : track.namespace;
        subscriber.want(
          track.name,
          { namespace: target, track: track.name, generations: true },
          { onObject: (frame) => handleVideo(frame) },
        );
      }
    },
  },
);
```

<!-- tab: Python -->

```python
from caprid_relay import WantHandlers
from moq_media import CATALOG_TRACK, parse_msf_catalog

root = ["ch", "main"]
catalog_ns: list[tuple[str, ...]] = [tuple(root)]


def on_catalog(obj) -> None:
    if obj.status != "normal":  # an empty end-of-group or end-of-track marker
        return
    catalog = parse_msf_catalog(obj.payload, catalog_namespace=catalog_ns[0])
    for track in catalog.tracks:
        if track.kind != "video":
            continue
        # Track entries name the root ["ch", "main"]; follow generations on it.
        target = (
            root
            if len(track.namespace) == len(root) + 1 and list(track.namespace[: len(root)]) == root
            else list(track.namespace)
        )
        subscriber.want(
            track.name,
            target,
            track.name,
            WantHandlers(on_object=handle_video),
            generations=True,
        )


subscriber.want(
    "catalog",
    root,
    CATALOG_TRACK,
    WantHandlers(
        on_subscribed=lambda _info, ns: catalog_ns.__setitem__(0, ns),
        on_switched=lambda info: catalog_ns.__setitem__(0, info.to_namespace),
        on_object=on_catalog,
    ),
    generations=True,
)
```

<!-- /tabs -->

If the catalog names the root (`['ch', 'main']`) and the publisher serves only generation children (`['ch', 'main', '<generation>']`), a `want()` without `generations: true` / `generations=True` never finds a publisher and keeps retrying internally. Pass `generations: true` / `generations=True` so the want discovers and follows the live generation, and normalize any catalog entry that names a specific generation back to `root`.

## Minting tokens

The Relay SDKs consume Client tokens; they do not mint them. You have two options:

- **Sign tokens in your backend (recommended for production).** Create a Signing key with Caprid's Switchboard API (`POST /v1/namespaces/{namespace}/keys`), or fetch an existing key such as `<namespace>_default` (`GET /v1/namespaces/{namespace}/keys/{kid}`), to get its JWK (`kid` and `k`). Sign standard HS256 JWTs in your backend with `kid` in the JWT header and the base64url-decoded `k` as the HMAC secret. Include your Caprid Namespace at the start of `root` (for example `"acme/rooms/42"`). A Signing key can only sign tokens within its own scope, which relays enforce on every connection (see [Credentials](https://www.caprid.com/docs/guides/credentials/)). Signing locally avoids a network round trip per viewer and keeps working if Switchboard is unreachable.
- **Mint through Caprid's Switchboard API.** For testing or low-volume backends, call `POST /v1/namespaces/{namespace}/tokens` with your API key. Switchboard prepends your Namespace to `path` to build `root` and signs the JWT for you.

Keep Client tokens short-lived (for example, one hour) and return a fresh token from `getToken` / `get_token` so supervised connections rotate seamlessly before `exp` (see [Token expiry and proactive rotation](connecting.md#token-expiry-and-proactive-rotation)).

### Worked example: one token per room

Prefer minting one narrow token per room and caller over reusing a single Namespace-wide token. A room-scoped token limits the blast radius if a token leaks (for example, in browser logs or a compromised client) and prevents a bug in one session from publishing to or reading another room. Only include `put` when the caller needs to publish; omit `put` for read-only viewers.

Store the Signing key JWK in a server-side environment variable (`CAPRID_SIGNING_KEY`, never in a browser or mobile client). Validate `roomId` and `userId` (no `/` or `..`) before placing them in `root` or `put`, and check that the authenticated user is allowed in that room before minting:

<!-- tabs -->
<!-- tab: TypeScript -->

```ts
// Backend token endpoint helper using `jose` (npm install jose)
import { base64url, SignJWT } from 'jose';

interface SigningKey {
  kid: string;
  k: string;
}

const SEGMENT = /^[A-Za-z0-9_-]+$/;
const key: SigningKey = JSON.parse(process.env.CAPRID_SIGNING_KEY!); // JWK with kid and k
const secret = base64url.decode(key.k);

export function mintRoomToken(roomId: string, userId?: string): Promise<string> {
  if (!SEGMENT.test(roomId) || (userId !== undefined && !SEGMENT.test(userId))) {
    throw new TypeError('invalid roomId or userId');
  }
  const claims: Record<string, unknown> = {
    root: `acme/rooms/${roomId}`, // include your Caprid Namespace
    get: [''], // subscribe to anything in this room
  };
  if (userId !== undefined) {
    claims.put = [userId]; // publish only under this user's path; omit put for read-only viewers
  }
  return new SignJWT(claims)
    .setProtectedHeader({ alg: 'HS256', typ: 'JWT', kid: key.kid })
    .setIssuedAt()
    .setExpirationTime('1h')
    .sign(secret);
}
```

<!-- tab: Python -->

```python
# Backend token endpoint helper using PyJWT (pip install PyJWT)
import base64
import json
import os
import re
import time
import jwt

SEGMENT = re.compile(r"^[A-Za-z0-9_-]+$")
KEY = json.loads(os.environ["CAPRID_SIGNING_KEY"])  # JWK with "kid" and "k"
SECRET = base64.urlsafe_b64decode(KEY["k"] + "=" * (-len(KEY["k"]) % 4))


def mint_room_token(room_id: str, user_id: str | None = None, *, ttl_seconds: int = 3600) -> str:
    if not SEGMENT.fullmatch(room_id) or (user_id is not None and not SEGMENT.fullmatch(user_id)):
        raise ValueError("invalid room_id or user_id")
    now = int(time.time())
    claims: dict[str, object] = {
        "root": f"acme/rooms/{room_id}",  # include your Caprid Namespace
        "get": [""],  # subscribe to anything in this room
        "iat": now,
        "exp": now + ttl_seconds,
    }
    if user_id is not None:
        claims["put"] = [user_id]  # publish only under this user's path; omit put for read-only viewers
    return jwt.encode(
        claims,
        SECRET,
        algorithm="HS256",
        headers={"kid": KEY["kid"]},
    )
```

<!-- /tabs -->

Clients connect without passing `url`: the SDK reads `root` from the JWT and dials `https://relay.mux.global/acme/rooms/<roomId>`. Because `put` is `[userId]` (not `[""]`), each participant can publish only at `[userId]` while subscribing to every participant in the room.

See [Credentials](https://www.caprid.com/docs/guides/credentials/) for creating Signing keys, API request examples, token verification, and key rotation.
