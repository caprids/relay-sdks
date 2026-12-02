"""A publisher whose token grants no publishing fails ``announced`` and demand waits at once (#489)."""

from __future__ import annotations

import asyncio
import base64
import gc
import json
import time
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager
from typing import Any

import pytest
from core_helpers.raw_peer import solicit_namespace
from core_helpers.transport_pair import create_transport_pair, with_server_request_ids
from core_helpers.waiting import wait_for

from caprid_relay import (
    ConnectingTransport,
    RelayError,
    RelayPublisher,
    RelayTrackWriter,
    SupervisionBackoff,
    connect_relay,
    connect_relay_publisher,
    connect_supervised_publisher,
)
from moq_core import MoqtObject, SubscriptionHandlers
from moq_core.session import MoqtSession, MoqtSessionConfig, MoqtSubscribeOptions, create_moqt_session

URL = "https://relay.example.com/room"
NAMESPACE = ["live", "example"]


def _base64url(text: str) -> str:
    return base64.urlsafe_b64encode(text.encode()).decode().rstrip("=")


def jwt(claims: dict[str, object]) -> str:
    return f"{_base64url(json.dumps({'alg': 'HS256', 'typ': 'JWT'}))}.{_base64url(json.dumps(claims))}.sig"


GET_ONLY = jwt({"root": "room", "get": [""], "exp": 4_102_444_800})


class _Relay:
    """A transport factory that pairs each dial with a relay-side session, which answers SETUP."""

    def __init__(self) -> None:
        self.servers: list[Any] = []
        self.sessions: list[MoqtSession] = []

    def __call__(self, url: str, protocols: Sequence[str]) -> ConnectingTransport:
        pair = create_transport_pair()
        self.servers.append(pair.server)
        self.sessions.append(create_moqt_session(with_server_request_ids(pair.server), MoqtSessionConfig()))
        ready: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        ready.set_result(None)
        return ConnectingTransport(transport=pair.client, ready=ready)

    def destroy(self) -> None:
        for session in self.sessions:
            session.destroy()


@asynccontextmanager
async def _publisher(
    token: str | None, write_timeout: float = 0.1
) -> AsyncIterator[tuple[RelayPublisher, RelayTrackWriter, _Relay]]:
    relay = _Relay()
    get_token: Callable[[], str] | None = None if token is None else (lambda: token)
    publisher = await connect_relay_publisher(URL, namespace=NAMESPACE, get_token=get_token, create_transport=relay)
    try:
        yield publisher, publisher.register_track("events", write_timeout=write_timeout), relay
    finally:
        await publisher.close()
        relay.destroy()


async def _settles_now(awaitable: Any) -> bool:
    task = asyncio.ensure_future(awaitable)
    await asyncio.sleep(0.02)
    done = task.done()
    if done:
        task.exception() if not task.cancelled() else None
    else:
        task.cancel()
    return done


async def test_get_only_token_fails_announced_and_demand_waits_at_once() -> None:
    # A write deadline far beyond the test's: a failure can only come from the token check.
    async with _publisher(GET_ONLY, write_timeout=60) as (publisher, track, _):
        started = time.monotonic()
        with pytest.raises(RelayError) as announced:
            await publisher.announced
        assert announced.value.code == "NAMESPACE_NOT_SOLICITED"
        assert announced.value.phase == "connection"
        assert "grants no publishing" in str(announced.value)

        with pytest.raises(RelayError) as written:
            await track.write(b"x")
        assert (written.value.code, written.value.phase) == ("NAMESPACE_NOT_SOLICITED", "waiting-for-demand")
        with pytest.raises(RelayError) as opened:
            await track.open_group()
        assert opened.value.code == "NAMESPACE_NOT_SOLICITED"
        assert time.monotonic() - started < 1

        # The connection and the track stay open, as for any namespace no solicitation covers.
        assert not track.closed
        assert not await _settles_now(publisher.closed)
        publisher.register_track("another")


async def test_get_only_token_on_the_url_without_a_provider() -> None:
    relay = _Relay()
    publisher = await connect_relay_publisher(f"{URL}?jwt={GET_ONLY}", namespace=NAMESPACE, create_transport=relay)
    try:
        with pytest.raises(RelayError) as failure:
            await publisher.announced
        assert failure.value.code == "NAMESPACE_NOT_SOLICITED"
    finally:
        await publisher.close()
        relay.destroy()


async def test_unawaited_rejected_announced_is_not_reported_as_never_retrieved() -> None:
    loop = asyncio.get_running_loop()
    reported: list[dict[str, Any]] = []
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: reported.append(context))
    try:
        async with _publisher(GET_ONLY):
            await asyncio.sleep(0.02)
        gc.collect()
        await asyncio.sleep(0)
    finally:
        loop.set_exception_handler(previous)
    assert reported == []


async def test_get_only_token_still_serves_demand_that_reached_it() -> None:
    # Nothing stops a relay from subscribing anyway: the check only refuses to wait for demand that cannot come.
    async with _publisher(GET_ONLY) as (_, track, relay):
        request = await solicit_namespace(relay.servers[0], ["live"], 101)
        await wait_for(lambda: "namespace" in request.kinds())
        objects: list[MoqtObject] = []
        relay.sessions[0].subscribe(
            MoqtSubscribeOptions(track_namespace=NAMESPACE, track_name="events"),
            SubscriptionHandlers(on_object=objects.append),
        )
        await wait_for(lambda: track.has_demand)
        await track.write(b"x")
        await wait_for(lambda: len(objects) == 1)


async def test_connect_relay_publication_fails_at_once() -> None:
    relay = _Relay()
    session = await connect_relay(URL, get_token=lambda: GET_ONLY, create_transport=relay)
    try:
        publication = session.publish(NAMESPACE)
        track = publication.register_track("events", write_timeout=60)
        with pytest.raises(RelayError) as announced:
            await publication.announced
        assert announced.value.code == "NAMESPACE_NOT_SOLICITED"
        with pytest.raises(RelayError) as written:
            await track.write(b"x")
        assert written.value.code == "NAMESPACE_NOT_SOLICITED"
        assert not await _settles_now(publication.closed)
    finally:
        await session.close()
        relay.destroy()


@pytest.mark.parametrize(
    "token",
    [
        pytest.param(jwt({"root": "room", "put": ["live"], "get": [""]}), id="put as a list"),
        pytest.param(jwt({"root": "room", "put": "live", "get": ""}), id="put as a string"),
        pytest.param(jwt({"put": "", "get": [""]}), id="put as the empty prefix"),
        pytest.param(jwt({"put": ["elsewhere"], "get": [""]}), id="put for another namespace"),
        pytest.param(jwt({"root": "room", "exp": 4_102_444_800}), id="neither claim"),
        pytest.param(jwt({"put": [""]}), id="put only"),
        pytest.param(jwt({"get": []}), id="an empty get"),
        pytest.param(jwt({"get": 7}), id="a get of the wrong type"),
        pytest.param(jwt({"put": 7, "get": [""]}), id="a put of the wrong type"),
        pytest.param(jwt({"put": None, "get": [""]}), id="a put of null"),
        pytest.param(jwt({"put": [7], "get": [""]}), id="a put list holding a non-string"),
        pytest.param(jwt({"subscribe": ["**"], "get": [""]}), id="pattern claims"),
        pytest.param("opaque-token", id="not a JWT"),
        pytest.param("", id="no token"),
        pytest.param(None, id="no provider"),
    ],
)
async def test_tokens_the_check_skips_wait_for_demand_as_before(token: str | None) -> None:
    async with _publisher(token) as (publisher, track, _):
        with pytest.raises(RelayError) as failure:
            await track.write(b"x")
        assert (failure.value.code, failure.value.phase) == ("WRITE_TIMEOUT", "waiting-for-demand")
        assert not await _settles_now(publisher.announced)


async def test_an_empty_put_list_is_no_publishing_grant() -> None:
    async with _publisher(jwt({"put": [], "get": ["viewers"]})) as (publisher, _, _relay):
        with pytest.raises(RelayError) as failure:
            await publisher.announced
        assert failure.value.code == "NAMESPACE_NOT_SOLICITED"


async def test_a_token_with_put_settles_announced_once_solicited() -> None:
    async with _publisher(jwt({"put": ["live"], "get": [""]})) as (publisher, _, relay):
        await solicit_namespace(relay.servers[0], ["live"], 101)
        assert await asyncio.wait_for(publisher.announced, 1) is None


async def test_supervised_publisher_checks_each_generation_and_does_not_reconnect() -> None:
    tokens = [GET_ONLY, jwt({"put": [""], "get": [""]})]
    issued: list[str] = []

    def get_token() -> str:
        token = tokens.pop(0) if tokens else GET_ONLY
        issued.append(token)
        return token

    relay = _Relay()
    supervised = await connect_supervised_publisher(
        URL,
        namespace=["live"],
        get_token=get_token,
        create_transport=relay,
        reconnect=SupervisionBackoff(initial_delay=0, max_delay=0),
    )
    try:
        writer = supervised.register_track("events", write_timeout=60)
        with pytest.raises(RelayError) as failure:
            await writer.write(b"x")
        assert failure.value.code == "NAMESPACE_NOT_SOLICITED"
        # The generation stays up: no reconnect loop on a token that cannot publish.
        await asyncio.sleep(0.05)
        assert len(relay.servers) == 1
        assert supervised.status == "live"

        # A rotation asks for a new token, and the generation it brings up is checked with that one.
        first = supervised.generation
        supervised.rotate()
        await wait_for(lambda: len(relay.servers) == 2 and len(issued) == 2)
        await wait_for(lambda: supervised.generation is not None and supervised.generation != first)
        # Longer than the closure grace a failed write on a generation waits through: the new one waits for demand.
        write = asyncio.ensure_future(writer.write(b"y"))
        await asyncio.sleep(0.4)
        assert not write.done()
        write.cancel()
    finally:
        await supervised.close()
        relay.destroy()
