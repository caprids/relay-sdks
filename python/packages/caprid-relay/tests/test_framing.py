"""Which transport a connection runs on: ``framing`` on the three plain connections, fixed for the connection's life,
and on the three supervised ones, following the connection that serves (spec/behavior.md, "Supervised connections").

Mirrors ``ts/tests/framing.test.ts``. The default factory's ``"native-quic"`` is checked over real QUIC in
``test_quic.py``; Python has no WebSocket transport, so no fallback.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from typing import Any, Protocol

import pytest
from core_helpers.transport_pair import create_transport_pair
from relay_helpers.supervision_fakes import FakePublisher, FakeSession, FakeSubscriber, until
from test_relay_session import scripted_relay

from caprid_relay import (
    CancellationToken,
    ConnectingTransport,
    Framing,
    RelayError,
    RelayTransportFactory,
    SupervisedStatus,
    SupervisionBackoff,
    connect_relay,
    connect_relay_publisher,
    connect_relay_subscriber,
)
from caprid_relay.supervised_publisher import _supervise_relay_publisher
from caprid_relay.supervised_relay import _supervise_relay
from caprid_relay.supervised_subscriber import _supervise_relay_subscriber

URL = "https://relay.example.com/moq"
FAST = SupervisionBackoff(initial_delay=0, max_delay=0)


@pytest.fixture
async def cleanup() -> AsyncIterator[list[Callable[[], object]]]:
    closers: list[Callable[[], object]] = []
    yield closers
    for close in closers:
        result = close()
        if isinstance(result, Awaitable):
            await result


def answering(framing: Framing | None = None) -> RelayTransportFactory:
    """A factory over a transport pair whose relay answers SETUP at once, naming ``framing`` (or leaving it out)."""

    def create(_url: str, _protocols: object) -> ConnectingTransport:
        pair = create_transport_pair()
        scripted_relay(pair.server)
        ready: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        ready.set_result(None)
        if framing is None:
            return ConnectingTransport(transport=pair.client, ready=ready)
        return ConnectingTransport(transport=pair.client, ready=ready, framing=framing)

    return create


async def test_is_what_the_factory_named_on_each_kind_of_connection(cleanup: list[Callable[[], object]]) -> None:
    subscriber = await connect_relay_subscriber(URL, create_transport=answering("native-quic"))
    cleanup.append(subscriber.close)
    publisher = await connect_relay_publisher(URL, namespace=["room"], create_transport=answering("websocket"))
    cleanup.append(publisher.close)
    session = await connect_relay(URL, create_transport=answering("webtransport"))
    cleanup.append(session.close)

    assert (subscriber.framing, publisher.framing, session.framing) == ("native-quic", "websocket", "webtransport")


async def test_is_webtransport_for_a_factory_that_leaves_it_out(cleanup: list[Callable[[], object]]) -> None:
    subscriber = await connect_relay_subscriber(URL, create_transport=answering())
    cleanup.append(subscriber.close)
    publisher = await connect_relay_publisher(URL, namespace=["room"], create_transport=answering())
    cleanup.append(publisher.close)

    assert (subscriber.framing, publisher.framing) == ("webtransport", "webtransport")


class _Supervised(Protocol):
    @property
    def framing(self) -> Framing | None: ...
    @property
    def status(self) -> SupervisedStatus: ...
    def rotate(self) -> None: ...
    def close(self) -> Awaitable[None] | None: ...


@dataclass
class _Opened:
    supervised: _Supervised
    connections: list[Any]


Opener = Callable[[list[Framing], Callable[[str], None]], Awaitable[_Opened]]


async def _open_publisher(framings: list[Framing], record: Callable[[str], None]) -> _Opened:
    connections: list[FakePublisher] = []

    async def connect(namespace: tuple[str, ...], _attempt: CancellationToken) -> Any:
        fake = FakePublisher(namespace, framing=framings[len(connections)])
        connections.append(fake)
        return fake

    publisher = await _supervise_relay_publisher(
        connect,
        ["room"],
        reconnect=FAST,
        on_status=lambda status, _error: record(status),
        on_generation=lambda _info: record("generation"),
    )
    return _Opened(publisher, connections)


async def _open_subscriber(framings: list[Framing], record: Callable[[str], None]) -> _Opened:
    connections: list[FakeSubscriber] = []

    async def connect(_attempt: CancellationToken) -> Any:
        fake = FakeSubscriber(framing=framings[len(connections)])
        connections.append(fake)
        return fake

    subscriber = await _supervise_relay_subscriber(
        connect, reconnect=FAST, on_status=lambda status, _error: record(status)
    )
    return _Opened(subscriber, connections)


async def _open_relay(framings: list[Framing], record: Callable[[str], None]) -> _Opened:
    connections: list[FakeSession] = []

    async def connect(_attempt: CancellationToken) -> Any:
        fake = FakeSession(framing=framings[len(connections)])
        connections.append(fake)
        return fake

    relay = await _supervise_relay(
        connect,
        reconnect=FAST,
        on_status=lambda status, _error: record(status),
        on_generation=lambda _generation: record("generation"),
    )
    return _Opened(relay, connections)


@pytest.mark.parametrize(
    ("kind", "opener"),
    [("publisher", _open_publisher), ("subscriber", _open_subscriber), ("relay", _open_relay)],
)
async def test_a_supervised_connection_follows_the_connection_that_serves(
    kind: str, opener: Opener, cleanup: list[Callable[[], object]]
) -> None:
    seen: list[tuple[str, Framing | None]] = []
    holder: list[_Supervised] = []

    def record(what: str) -> None:
        seen.append((what, holder[0].framing if holder else None))

    opened = await opener(["native-quic", "websocket", "webtransport"], record)
    supervised = opened.supervised
    holder.append(supervised)
    cleanup.append(supervised.close)
    assert supervised.framing == "native-quic"

    opened.connections[-1].end(RelayError("lost", code="TRANSPORT_ERROR", phase="connection"))
    await until(lambda: len(opened.connections) == 2 and supervised.status == "live", "reconnect")
    assert supervised.framing == "websocket"

    supervised.rotate()
    await until(lambda: len(opened.connections) == 3 and supervised.framing == "webtransport", "rotation")
    assert supervised.status == "live"

    closing = supervised.close()
    if closing is not None:
        await closing
    assert supervised.framing is None

    assert [entry for entry in seen if entry[0] != "generation"] == [
        # The connect call has not returned the handle yet when the first ``live`` is reported.
        ("live", None),
        ("reconnecting", None),
        ("live", "websocket"),
        ("closed", None),
    ]
    # A generation is reported once its connection serves, the replacement's framing already in place. A supervised
    # subscriber has none.
    generations = [entry for entry in seen if entry[0] == "generation"]
    if kind == "subscriber":
        assert generations == []
    else:
        assert generations == [("generation", None), ("generation", "websocket"), ("generation", "webtransport")]
