"""A supervised publisher's documents and groups name the generation they go out on.

spec/media-layer.md, "Browser broadcasts" → "Generations": a catalog built per relay subscription names that
subscription's generation however far a rotation has got, and a frame outcome says which generation's namespace
its group went out on.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import Any

import pytest
from core_helpers.waiting import settle, wait_for
from relay_helpers.fake_track_writer import FakeTrackWriter
from relay_helpers.relay_hub import create_relay_hub
from relay_helpers.supervision_fakes import FakePublisher, until

from caprid_relay import (
    CancellationToken,
    ConnectingTransport,
    RelayError,
    RelaySubscriptionHandlers,
    SupervisionBackoff,
    connect_relay_subscriber,
    connect_supervised_publisher,
)
from caprid_relay.media import CatalogService, DocumentService, FrameWriter
from caprid_relay.supervised_publisher import _supervise_relay_publisher
from moq_core import KeyValuePair, MoqtObject

FAST = SupervisionBackoff(initial_delay=0, max_delay=0)
URL = "https://relay.example.com/moq"


@pytest.fixture
async def cleanup() -> AsyncIterator[list[Callable[[], object]]]:
    closers: list[Callable[[], object]] = []
    yield closers
    for close in reversed(closers):
        result = close()
        if isinstance(result, Awaitable):
            await result


@dataclass(frozen=True, slots=True)
class _Frame:
    payload: bytes
    key: bool = False
    properties: tuple[KeyValuePair, ...] = ()
    discontinuity: bool = False


def named(namespace: tuple[str, ...]) -> bytes:
    """A catalog stand-in that names the namespace it was built for."""
    return json.dumps(list(namespace)).encode()


def read(payload: bytes) -> tuple[str, ...]:
    return tuple(json.loads(payload))


async def serving(service: CatalogService | DocumentService, cleanup: list[Callable[[], object]]) -> None:
    task = asyncio.create_task(service.serve())

    async def stop() -> None:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    cleanup.append(stop)


# ------------------------------------------------------------------ the builder on one track


async def test_each_subscription_gets_the_document_built_for_its_groups_namespace(
    cleanup: list[Callable[[], object]],
) -> None:
    track = FakeTrackWriter(demand=False)
    seen: list[tuple[str, ...]] = []

    def build(namespace: tuple[str, ...]) -> bytes:
        seen.append(namespace)
        return named(namespace)

    service = CatalogService(track, build)
    await serving(service, cleanup)
    await settle()
    assert seen == []

    track.bind(True)
    await wait_for(lambda: service.sends == 1)
    track.bind(True)
    await wait_for(lambda: service.sends == 2)
    assert seen == [("test",), ("test",)]
    assert [(group.payloads, group.finished) for group in track.groups] == [([named(("test",))], True)] * 2
    assert track.writes == []


async def test_update_takes_a_builder_or_bytes_and_document_is_none_for_a_builder(
    cleanup: list[Callable[[], object]],
) -> None:
    track = FakeTrackWriter()
    service = DocumentService(track, lambda namespace: named(("built", *namespace)))
    assert service.document is None
    await serving(service, cleanup)
    await wait_for(lambda: service.sends == 1)

    service.update(b"A")
    await wait_for(lambda: service.sends == 2)
    assert service.document == b"A"

    service.update(lambda namespace: named(("again", *namespace)))
    await wait_for(lambda: service.sends == 3)
    assert service.document is None
    assert [group.payloads for group in track.groups] == [[named(("built", "test"))], [named(("again", "test"))]]
    assert track.writes == [b"A"]


async def test_a_builder_that_raises_or_returns_no_bytes_ends_serve_and_resets_its_group() -> None:
    failure = RuntimeError("cannot build")

    def raising(namespace: tuple[str, ...]) -> bytes:
        raise failure

    track = FakeTrackWriter()
    with pytest.raises(RuntimeError) as raised:
        await asyncio.wait_for(CatalogService(track, raising).serve(), 1)
    assert raised.value is failure
    assert [len(group.aborts) for group in track.groups] == [1]
    assert not track.closed

    relay_failure = RelayError("not a transport failure", code="RECONNECTING")

    def raising_relay_error(namespace: tuple[str, ...]) -> bytes:
        raise relay_failure

    relay_track = FakeTrackWriter()
    relay_built = CatalogService(relay_track, raising_relay_error, retry_delay=0)
    with pytest.raises(RelayError) as relay_raised:
        await asyncio.wait_for(relay_built.serve(), 1)
    assert relay_raised.value is relay_failure
    assert (relay_built.failures, len(relay_track.groups)) == (0, 1)

    wrong = FakeTrackWriter()
    no_bytes: Any = lambda namespace: "catalog"  # noqa: E731
    with pytest.raises(TypeError):
        await asyncio.wait_for(CatalogService(wrong, no_bytes).serve(), 1)
    assert [len(group.aborts) for group in wrong.groups] == [1]


# ------------------------------------------------------------------ across a rotation, with scripted connections


class _Publishers:
    def __init__(self) -> None:
        self.connections: list[FakePublisher] = []

    async def connect(self, namespace: tuple[str, ...], _attempt: CancellationToken) -> Any:
        fake = FakePublisher(namespace)
        self.connections.append(fake)
        return fake


async def _start(cleanup: list[Callable[[], object]]) -> tuple[Any, _Publishers]:
    p = _Publishers()
    publisher = await _supervise_relay_publisher(p.connect, ["room", "alice"], reconnect=FAST)
    cleanup.append(publisher.close)
    return publisher, p


async def test_each_generations_subscriptions_get_a_catalog_naming_it_while_the_old_one_serves(
    cleanup: list[Callable[[], object]],
) -> None:
    publisher, p = await _start(cleanup)
    catalog = CatalogService(publisher.register_track("catalog"), named)
    video = publisher.register_track("video")
    await serving(catalog, cleanup)
    first = p.connections[0]
    first.tracks["catalog"].set_demand(True)
    first.tracks["video"].set_demand(True)
    await until(lambda: len(first.tracks["catalog"].groups) == 1, "the first generation's catalog")

    publisher.rotate()
    await until(lambda: len(p.connections) == 2 and "catalog" in p.connections[1].tracks, "registered on the next")
    following = p.connections[1]
    # The relay subscribes to the next generation's catalog while the video track still serves the old one.
    following.tracks["catalog"].set_demand(True)
    await until(lambda: len(following.tracks["catalog"].groups) == 1, "the next generation's catalog")
    assert video.has_demand
    assert first.close_calls == 0

    assert [read(group.objects[0]) for group in first.tracks["catalog"].groups] == [first.namespace]
    assert [read(group.objects[0]) for group in following.tracks["catalog"].groups] == [following.namespace]
    assert following.namespace != first.namespace


async def test_a_frame_outcome_names_the_generation_its_group_went_out_on(
    cleanup: list[Callable[[], object]],
) -> None:
    publisher, p = await _start(cleanup)
    writer: FrameWriter[_Frame] = FrameWriter(publisher.register_track("video"))
    p.connections[0].tracks["video"].set_demand(True)
    await until(lambda: p.connections[0].tracks["video"].writer.has_demand, "demand on the first generation")
    opened = await writer.write(_Frame(b"\x65\x01", key=True))
    appended = await writer.write(_Frame(b"\x41\x02"))
    assert (opened.kind, opened.namespace) == ("sent", p.connections[0].namespace)
    assert (appended.kind, appended.namespace) == ("sent", None)

    publisher.rotate()
    await until(lambda: len(p.connections) == 2 and "video" in p.connections[1].tracks, "registered on the next")
    p.connections[1].tracks["video"].set_demand(True)
    await until(lambda: p.connections[1].tracks["video"].writer.has_demand, "demand on the next generation")
    # The track moves at its next operation, since the next generation has demand.
    moved = await writer.write(_Frame(b"\x65\x03", key=True))
    assert (moved.kind, moved.namespace) == ("sent", p.connections[1].namespace)


# ------------------------------------------------------------------ through the in-memory relay


async def test_each_generation_gets_its_catalog_through_the_relay_and_frame_outcomes_follow(
    cleanup: list[Callable[[], object]],
) -> None:
    hub = create_relay_hub()
    cleanup.append(hub.destroy)
    generations: list[tuple[str, ...]] = []

    def create_transport(url: str, protocols: Sequence[str]) -> ConnectingTransport:
        return hub.connect_publisher(url, protocols)

    publisher = await connect_supervised_publisher(
        URL,
        namespace=["room", "alice"],
        create_transport=create_transport,
        reconnect=FAST,
        on_generation=lambda info: generations.append(info.namespace),
    )
    cleanup.append(publisher.close)
    catalog = CatalogService(publisher.register_track("catalog"), named)
    await serving(catalog, cleanup)
    video = publisher.register_track("video")
    frames: FrameWriter[_Frame] = FrameWriter(video)

    viewer = await connect_relay_subscriber(URL, create_transport=hub.connect_subscriber)
    cleanup.append(viewer.close)
    # The hub routes by track name, so one viewer subscription sees what every generation's connection sends.
    catalogs: list[tuple[str, ...]] = []

    def on_catalog(obj: MoqtObject) -> None:
        catalogs.append(read(obj.payload))

    subscription = viewer.subscribe(["room", "alice"], "catalog", RelaySubscriptionHandlers(on_object=on_catalog))
    await subscription.subscribed
    viewer.subscribe(["room", "alice"], "video", RelaySubscriptionHandlers())
    await until(lambda: catalogs == generations[:1] and len(generations) == 1, "the first generation's catalog")
    await until(lambda: video.has_demand, "demand on the video track")
    assert (await frames.write(_Frame(b"\x65\x01", key=True))).namespace == generations[0]

    publisher.rotate()
    await until(lambda: len(generations) == 2, "the next generation")
    assert generations[1] != generations[0]
    # The next generation's connection gets its own relay subscription, and its own catalog.
    await until(lambda: catalogs == generations, "the next generation's catalog")

    async def next_keyframe_on_the_next_generation() -> None:
        for n in range(2, 100):
            if (await frames.write(_Frame(bytes([0x65, n]), key=True))).namespace == generations[1]:
                return
            await asyncio.sleep(0.01)
        raise AssertionError("no keyframe went out on the next generation")

    await asyncio.wait_for(next_keyframe_on_the_next_generation(), 2)
    assert publisher.generation is not None and publisher.generation.namespace == generations[1]
