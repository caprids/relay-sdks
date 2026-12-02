"""The supervisors' internal GOAWAY hook on a connection (``connect_session._SessionHooks``): a GOAWAY on a
connection that is up goes to the hook and the connection keeps serving. Without the hook, and during setup, a
GOAWAY still ends the connection, as the primitives document.

Mirrors ``ts/tests/session-goaway.test.ts``.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from typing import Any, TypeVar

import pytest
from core_helpers.fake_transport import create_fake_transport
from core_helpers.raw_peer import solicit_namespace
from core_helpers.transport_pair import PairTransport, create_transport_pair
from core_helpers.waiting import wait_for

from caprid_relay import (
    ConnectingTransport,
    RelayError,
    RelaySubscriber,
    RelaySubscriptionHandlers,
    connect_relay,
    connect_relay_publisher,
    connect_relay_subscriber,
)
from caprid_relay.connect_session import (
    _SESSION_HOOKS,
    ConnectRelayOptions,
    LifetimeCallbacks,
    _SessionHooks,
    open_relay_session,
)
from moq_core import Goaway
from moq_core.control_messages import (
    SETUP_OPTION,
    KeyValuePair,
    encode_control_message,
    encode_goaway,
    encode_request_error,
    encode_setup,
)

URL = "https://relay.example.com/moq"
T = TypeVar("T")
Cleanup = list[Callable[[], object]]


@pytest.fixture
async def cleanup() -> AsyncIterator[Cleanup]:
    closers: Cleanup = []
    yield closers
    for close in reversed(closers):
        result = close()
        if isinstance(result, Awaitable):
            await result


def completed() -> asyncio.Future[None]:
    future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
    future.set_result(None)
    return future


def connect_with(hooks: _SessionHooks | None, connecting: Callable[[], Awaitable[T]]) -> asyncio.Task[T]:
    """Start ``connecting`` with ``hooks`` set, as a supervisor sets them around its connect callback.

    The task takes a copy of the context, so the hooks are reset here and stay with the task.
    """
    marker = _SESSION_HOOKS.set(hooks)
    try:
        return asyncio.ensure_future(connecting())
    finally:
        _SESSION_HOOKS.reset(marker)


async def settled(future: Awaitable[object], seconds: float = 0.02) -> bool:
    """Whether ``future`` finished within a short wait."""
    done = asyncio.ensure_future(future)
    await asyncio.wait({done}, timeout=seconds)
    finished = done.done()
    done.cancel()
    return finished


async def relay_control(server: PairTransport, options: Sequence[KeyValuePair] = ()) -> Any:
    """A relay end on a transport pair: its control stream, written by the test."""
    control = await server.create_unidirectional_stream()
    await control.write(encode_setup(list(options)))
    return control


class TestAGoawayWithTheSupervisorHook:
    async def test_keeps_a_subscriber_connection_serving_and_hands_the_hook_the_uri_and_timeout(
        self, cleanup: Cleanup
    ) -> None:
        fake = create_fake_transport()
        control = fake.open_controlled_data_stream()
        heard: list[Goaway] = []
        connecting = connect_with(
            _SessionHooks(on_goaway=heard.append),
            lambda: connect_relay_subscriber(
                URL, create_transport=lambda _url, _protocols: ConnectingTransport(fake, completed())
            ),
        )
        await control.write(encode_setup([]))
        connection = await connecting
        cleanup.append(connection.close)

        await control.write(
            encode_control_message(Goaway(new_session_uri="https://relay.example.com/next", timeout=5000))
        )
        await wait_for(lambda: len(heard) == 1)
        assert heard == [Goaway(new_session_uri="https://relay.example.com/next", timeout=5000)]
        assert not await settled(connection.closed)
        # Still serving: a subscription can be made on it.
        subscription = connection.subscribe(["live"], "video", RelaySubscriptionHandlers())
        await (await fake.next_request_stream()).first_message
        subscription.cancel()

    @pytest.mark.parametrize("on", ["control stream", "solicitation"])
    async def test_keeps_a_duplex_connection_serving(self, cleanup: Cleanup, on: str) -> None:
        pair = create_transport_pair()
        heard: list[Goaway] = []
        connecting = connect_with(
            _SessionHooks(on_goaway=heard.append),
            lambda: connect_relay(
                URL, create_transport=lambda _url, _protocols: ConnectingTransport(pair.client, completed())
            ),
        )
        control = await relay_control(pair.server, [KeyValuePair(SETUP_OPTION.SOLICIT, 1)])
        session = await connecting
        cleanup.append(session.close)

        # A duplex connection hears GOAWAY on its subscribing half's control stream or on the relay's solicitation.
        if on == "control stream":
            await control.write(encode_goaway(10_000))
        else:
            session.publish(["room", "alice"]).register_track("video")
            solicitation = await solicit_namespace(pair.server, [], 1)
            await solicitation.send(encode_goaway(10_000))
        await wait_for(lambda: len(heard) >= 1)
        assert heard[0] == Goaway(new_session_uri="", timeout=10_000)
        assert not await settled(session.closed)
        session.publish(["room", "bob"])

    async def test_keeps_a_publisher_connection_serving(self, cleanup: Cleanup) -> None:
        pair = create_transport_pair()
        heard: list[Goaway] = []
        connecting = connect_with(
            _SessionHooks(on_goaway=heard.append),
            lambda: connect_relay_publisher(
                URL,
                namespace=["room", "alice"],
                create_transport=lambda _url, _protocols: ConnectingTransport(pair.client, completed()),
            ),
        )
        control = await relay_control(pair.server)
        publisher = await connecting
        cleanup.append(publisher.close)

        await control.write(encode_goaway(0))
        await wait_for(lambda: len(heard) == 1)
        assert not await settled(publisher.closed)
        publisher.register_track("video")

    async def test_still_ends_a_publisher_connection_whose_namespace_the_relay_stops_soliciting_after_the_goaway(
        self, cleanup: Cleanup
    ) -> None:
        pair = create_transport_pair()
        heard: list[Goaway] = []
        connecting = connect_with(
            _SessionHooks(on_goaway=heard.append),
            lambda: connect_relay_publisher(
                URL,
                namespace=["room", "alice"],
                create_transport=lambda _url, _protocols: ConnectingTransport(pair.client, completed()),
            ),
        )
        control = await relay_control(pair.server)
        publisher = await connecting
        cleanup.append(publisher.close)
        publisher.register_track("video")
        solicitation = await solicit_namespace(pair.server, [], 1)
        await publisher.announced

        await solicitation.send(encode_goaway(10_000))
        await wait_for(lambda: bool(heard))
        # Serving on after the GOAWAY, the namespace is lost when its solicitation ends: the supervisor must hear it.
        solicitation.reset()
        error = (await asyncio.wait_for(publisher.closed, 1)).error
        assert isinstance(error, RelayError)
        assert error.code == "NAMESPACE_ENDED"
        del control

    async def test_still_ends_a_duplex_publication_whose_namespace_the_relay_stops_soliciting_after_the_goaway(
        self, cleanup: Cleanup
    ) -> None:
        pair = create_transport_pair()
        heard: list[Goaway] = []
        connecting = connect_with(
            _SessionHooks(on_goaway=heard.append),
            lambda: connect_relay(
                URL, create_transport=lambda _url, _protocols: ConnectingTransport(pair.client, completed())
            ),
        )
        control = await relay_control(pair.server)
        session = await connecting
        cleanup.append(session.close)
        publication = session.publish(["room", "alice"])
        publication.register_track("video")
        solicitation = await solicit_namespace(pair.server, [], 1)
        await publication.announced

        await control.write(encode_goaway(10_000))
        await wait_for(lambda: bool(heard))
        solicitation.reset()
        error = (await asyncio.wait_for(publication.closed, 1)).error
        assert isinstance(error, RelayError)
        assert error.code == "NAMESPACE_ENDED"
        assert not await settled(session.closed)

    async def test_still_fails_the_attempt_on_a_goaway_during_setup(self) -> None:
        fake = create_fake_transport()
        heard: list[Goaway] = []
        given: list[LifetimeCallbacks] = []

        class NeverReady:
            """A session whose SETUP never completes: the GOAWAY comes while the connection is still being set up."""

            def __init__(self) -> None:
                self.ready: asyncio.Future[None] = asyncio.get_running_loop().create_future()

            def destroy(self, error: BaseException | None = None) -> None:
                pass

        def create_session(_transport: object, callbacks: LifetimeCallbacks, _options: object) -> NeverReady:
            given.append(callbacks)
            return NeverReady()

        opening = connect_with(
            _SessionHooks(on_goaway=heard.append),
            lambda: open_relay_session(
                ConnectRelayOptions(
                    url=URL, create_transport=lambda _url, _protocols: ConnectingTransport(fake, completed())
                ),
                create_session,
            ),
        )
        await wait_for(lambda: bool(given))
        given[0].on_goaway(Goaway())
        with pytest.raises(RelayError) as failure:
            await opening
        assert (failure.value.code, failure.value.phase) == ("GOAWAY", "connecting")
        assert heard == []

    async def test_hands_the_hook_a_goaway_read_with_the_setup_and_the_attempt_succeeds(self) -> None:
        fake = create_fake_transport()
        heard: list[Goaway] = []
        given: list[LifetimeCallbacks] = []

        class ScriptedSession:
            """A session whose SETUP arrives with a GOAWAY right behind it, before the connect call resumes."""

            def __init__(self) -> None:
                self.ready: asyncio.Future[None] = asyncio.get_running_loop().create_future()

            def destroy(self, error: BaseException | None = None) -> None:
                pass

        sessions: list[ScriptedSession] = []

        def create_session(_transport: object, callbacks: LifetimeCallbacks, _options: object) -> ScriptedSession:
            given.append(callbacks)
            sessions.append(ScriptedSession())
            return sessions[-1]

        opening = connect_with(
            _SessionHooks(on_goaway=heard.append),
            lambda: open_relay_session(
                ConnectRelayOptions(
                    url=URL, create_transport=lambda _url, _protocols: ConnectingTransport(fake, completed())
                ),
                create_session,
            ),
        )
        await wait_for(lambda: bool(given))
        # In one turn, as the session's reader does: SETUP settles `ready`, then the GOAWAY behind it is read.
        sessions[0].ready.set_result(None)
        given[0].on_goaway(Goaway(timeout=10_000))
        lifetime = await opening
        assert heard == [Goaway(timeout=10_000)]
        assert not await settled(lifetime.closed)
        lifetime.close()

    async def test_keeps_the_hooks_from_a_connection_opened_by_the_connection_s_own_tasks(
        self, cleanup: Cleanup
    ) -> None:
        fake = create_fake_transport()
        control = fake.open_controlled_data_stream()
        seen: list[_SessionHooks | None] = []

        async def opening() -> RelaySubscriber:
            connection = await connect_relay_subscriber(
                URL, create_transport=lambda _url, _protocols: ConnectingTransport(fake, completed())
            )
            # What the rest of the connect call, and anything it goes on to open, sees.
            seen.append(_SESSION_HOOKS.get())
            return connection

        connecting = connect_with(_SessionHooks(on_goaway=lambda _goaway: None), opening)
        await control.write(encode_setup([]))
        connection = await connecting
        cleanup.append(connection.close)
        assert seen == [None]

        # A callback the session runs from its own reader task, as an application's would.
        heard: list[_SessionHooks | None] = []
        connection.subscribe(
            ["live"],
            "video",
            RelaySubscriptionHandlers(on_error=lambda _error: heard.append(_SESSION_HOOKS.get())),
        )
        request = await fake.next_request_stream()
        await request.first_message
        await request.send(encode_request_error(0x10, "unroutable"))
        await wait_for(lambda: bool(heard))
        assert heard == [None]


class TestAGoawayWithoutTheHook:
    async def test_still_ends_a_publisher_connection_with_goaway(self, cleanup: Cleanup) -> None:
        pair = create_transport_pair()
        connecting = asyncio.ensure_future(
            connect_relay_publisher(
                URL,
                namespace=["room", "alice"],
                create_transport=lambda _url, _protocols: ConnectingTransport(pair.client, completed()),
            )
        )
        control = await relay_control(pair.server)
        publisher = await connecting
        cleanup.append(publisher.close)
        await control.write(encode_goaway(0))
        error = (await asyncio.wait_for(publisher.closed, 1)).error
        assert isinstance(error, RelayError)
        assert (error.code, error.phase) == ("GOAWAY", "connection")
