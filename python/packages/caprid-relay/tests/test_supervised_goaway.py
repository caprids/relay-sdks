"""A relay's GOAWAY on a supervised connection: the connection keeps serving, and the supervisor replaces it
make-before-break through its rotation (``spec/behavior.md``, "Rotation").

Mirrors ``ts/tests/supervised-goaway.test.ts``. Scripted connections stand in for the relay, and read the hooks a
supervisor passes in ``_SESSION_HOOKS`` as ``open_relay_session`` does.
"""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import Mock

import pytest
from relay_helpers.supervision_fakes import FakePublisher, FakeSubscriber, until

from caprid_relay import (
    CancellationToken,
    Framing,
    RelayCredential,
    SupervisedPublisher,
    SupervisedSubscriber,
    SupervisionBackoff,
    WantHandlers,
    _supervision,
)
from caprid_relay._supervision import GOAWAY_SPREAD, _Backoff, goaway_pacer, goaway_spread_delay
from caprid_relay._supervisor import _session_uri
from caprid_relay.connect_session import _SESSION_HOOKS
from caprid_relay.supervised_publisher import _supervise_relay_publisher
from caprid_relay.supervised_subscriber import _supervise_relay_subscriber
from moq_core import Goaway

FAST = SupervisionBackoff(initial_delay=0, max_delay=0)
URL = "https://relay.example.com/moq"
Cleanup = list[Callable[[], object]]


@pytest.fixture
async def cleanup() -> AsyncIterator[Cleanup]:
    closers: Cleanup = []
    yield closers
    for close in closers:
        result = close()
        if isinstance(result, Awaitable):
            await result


def goaway(new_session_uri: str = "", timeout: int = 10) -> Goaway:
    """A GOAWAY whose timeout keeps the spread before the replacement dial under a millisecond."""
    return Goaway(new_session_uri=new_session_uri, timeout=timeout)


def later(seconds: float) -> datetime:
    return datetime.now(UTC) + timedelta(seconds=seconds)


async def tick(seconds: float = 0.02) -> None:
    await asyncio.sleep(seconds)


@dataclass
class Attempt:
    """What one scripted attempt was given, and the hook its connection reports a GOAWAY through."""

    url: str | None
    """The URL the attempt dialed: a GOAWAY's New Session URI, or the configured one."""
    token: str | RelayCredential | None
    send_goaway: Callable[[Goaway | None], None]

    def goaway(self, message: Goaway | None = None) -> None:
        self.send_goaway(message if message is not None else goaway())


@dataclass
class Script:
    """The scripted connect every case drives: the token provider, the expiry each attempt reports, and a gate."""

    get_token: Callable[[], object] | None = None
    expiry: Callable[[int], datetime | None] | None = None
    before: Callable[[int], Awaitable[None] | None] | None = None
    """Run before each attempt connects; a raise fails it."""
    url: str = URL
    """The configured endpoint, which an attempt dials when the supervisor gave it no other."""
    attempts: list[Attempt] = field(default_factory=list)

    async def dial(self) -> datetime | None:
        """Open a connection as the primitives do: call the token provider, report the endpoint, and take the
        credential's expiry as the connection's."""
        index = len(self.attempts)
        if self.before is not None:
            blocked = self.before(index)
            if inspect.isawaitable(blocked):
                await blocked
        hooks = _SESSION_HOOKS.get()
        assert hooks is not None
        token: str | RelayCredential | None = None
        if self.get_token is not None:
            if hooks.token is not None:
                token = hooks.token[0]
            else:
                resolved = self.get_token()
                if inspect.isawaitable(resolved):
                    resolved = await resolved
                token = cast(str | RelayCredential | None, resolved)
            if hooks.on_token is not None:
                hooks.on_token(token)
        expires_at = self.expiry(index) if self.expiry is not None else None
        if expires_at is None and isinstance(token, RelayCredential):
            expires_at = token.expires_at
        on_goaway = hooks.on_goaway

        def send(message: Goaway | None) -> None:
            if on_goaway is not None and message is not None:
                on_goaway(message)

        self.attempts.append(Attempt(hooks.url, token, send))
        if hooks.on_endpoint is not None:
            hooks.on_endpoint(hooks.url or self.url)
        return expires_at


class Publishers(Script):
    def __init__(self, *, framings: Sequence[Framing] = (), **options: Any) -> None:
        super().__init__(**options)
        self.framings = framings
        """Each connection's framing, by attempt; WebTransport past the end."""
        self.connections: list[FakePublisher] = []
        self.statuses: list[str] = []
        self.generations: list[tuple[str, ...]] = []
        self.handle: SupervisedPublisher | None = None
        """Set once the connect call returns: the first generation is reported before that."""
        self.generation_framings: list[Framing | None] = []

    def on_generation(self, namespace: tuple[str, ...]) -> None:
        self.generations.append(namespace)
        self.generation_framings.append(None if self.handle is None else self.handle.framing)

    async def connect(self, namespace: tuple[str, ...], _attempt: CancellationToken) -> Any:
        index = len(self.attempts)
        framing = self.framings[index] if index < len(self.framings) else "webtransport"
        expires_at = await self.dial()
        fake = FakePublisher(namespace, expires_at, framing)
        self.connections.append(fake)
        return fake


async def publishers(
    cleanup: Cleanup,
    *,
    reconnect: SupervisionBackoff = FAST,
    allow_goaway_host_change: bool | None = None,
    generations: bool | None = None,
    **options: Any,
) -> tuple[SupervisedPublisher, Publishers]:
    p = Publishers(**options)
    extra: dict[str, Any] = (
        {} if allow_goaway_host_change is None else {"allow_goaway_host_change": allow_goaway_host_change}
    )
    if generations is not None:
        extra["generations"] = generations
    publisher = await _supervise_relay_publisher(
        p.connect,
        ["room"],
        reconnect=reconnect,
        on_status=lambda status, _error: p.statuses.append(status),
        on_generation=lambda info: p.on_generation(info.namespace),
        **extra,
    )
    p.handle = publisher
    cleanup.append(publisher.close)
    return publisher, p


async def test_a_kept_root_announces_the_same_namespace_on_the_replacement_then_closes_the_old_connection(
    cleanup: Cleanup,
) -> None:
    publisher, p = await publishers(cleanup, generations=False)
    writer = publisher.register_track("video")
    old = p.connections[0]
    assert old.namespace == ("room",)
    old.tracks["video"].set_demand(True)
    await until(lambda: writer.has_demand, "demand on the first connection")

    p.attempts[0].goaway()
    await until(lambda: len(p.connections) == 2 and "video" in p.connections[1].tracks, "replacement registered")
    # draft-22 section 7.6.1: the replacement announces the same namespace; both serve during the overlap.
    assert p.connections[1].namespace == ("room",)
    assert p.generations == [("room",), ("room",)]
    assert publisher.generation is not None
    assert publisher.generation.namespace == ("room",)
    await writer.write(b"\x01")
    assert old.tracks["video"].writes == [b"\x01"]
    assert old.close_calls == 0

    # The relay sends new subscriptions to the newest publisher: demand there moves the track, and the old one closes.
    p.connections[1].tracks["video"].set_demand(True)
    await writer.write(b"\x02")
    assert p.connections[1].tracks["video"].writes == [b"\x02"]
    await until(lambda: old.close_calls == 1, "old connection closed once the track moved")
    assert p.statuses == ["live"]


async def test_rotates_make_before_break_with_no_reconnecting(cleanup: Cleanup) -> None:
    publisher, p = await publishers(cleanup)
    writer = publisher.register_track("video")
    old = p.connections[0]
    old.tracks["video"].set_demand(True)
    await until(lambda: writer.has_demand, "demand on the first generation")

    p.attempts[0].goaway()
    await until(lambda: len(p.connections) == 2 and "video" in p.connections[1].tracks, "next generation registered")
    assert len(p.generations) == 2
    # The old generation still has the viewers: writes stay on it until the track has demand on the new one.
    await writer.write(b"\x01")
    assert old.tracks["video"].writes == [b"\x01"]
    assert old.close_calls == 0

    p.connections[1].tracks["video"].set_demand(True)
    await writer.write(b"\x02")
    assert p.connections[1].tracks["video"].writes == [b"\x02"]
    await until(lambda: old.close_calls == 1, "old generation closed once the track moved")
    assert p.statuses == ["live"]
    assert publisher.status == "live"
    assert len(p.connections) == 2


async def test_takes_the_replacement_even_when_its_credential_expires_no_later_than_the_live_one(
    cleanup: Cleanup,
) -> None:
    # The trap: an automatic rotation discards such a replacement; a draining connection must be replaced anyway.
    expires_at = later(3600)
    publisher, p = await publishers(cleanup, expiry=lambda _index: expires_at)
    p.attempts[0].goaway()
    await until(lambda: p.connections[0].close_calls == 1, "old generation closed")
    assert p.connections[1].close_calls == 0
    assert publisher.generation is not None
    assert publisher.generation.namespace == p.connections[1].namespace
    assert publisher.generation.generation == p.generations[1][-1]


async def test_changes_framing_to_the_replacements_with_its_generation_before_on_generation_runs(
    cleanup: Cleanup,
) -> None:
    publisher, p = await publishers(cleanup, framings=["native-quic", "websocket"])
    assert publisher.framing == "native-quic"
    p.attempts[0].goaway()
    await until(lambda: p.connections[0].close_calls == 1, "old generation closed")
    assert publisher.framing == "websocket"
    # The first generation is reported before the connect call returns the handle.
    assert p.generation_framings == [None, "websocket"]
    assert p.statuses == ["live"]


async def test_rotates_once_for_a_goaway_told_twice_as_a_duplex_connection_tells_it(cleanup: Cleanup) -> None:
    _, p = await publishers(cleanup)
    p.attempts[0].goaway()
    p.attempts[0].goaway()
    await until(lambda: p.connections[0].close_calls == 1, "rotated")
    await tick()
    assert len(p.connections) == 2


async def test_rotates_a_replacement_that_heard_goaway_before_it_was_current_once_it_is(cleanup: Cleanup) -> None:
    replacement_up = asyncio.Event()

    async def before(attempt: int) -> None:
        if attempt == 1:
            await replacement_up.wait()

    publisher, p = await publishers(cleanup, before=before)
    publisher.rotate()
    await tick(0.005)
    replacement_up.set()
    # The replacement's GOAWAY lands while the old connection's tracks are still moving to it.
    await until(lambda: len(p.attempts) == 2, "replacement dialed")
    p.attempts[1].goaway()
    await until(lambda: len(p.connections) == 3, "the replacement rotated in turn")
    await until(lambda: p.connections[1].close_calls == 1, "the replacement closed")
    assert p.connections[2].close_calls == 0
    assert publisher.generation is not None
    assert publisher.generation.namespace == p.connections[2].namespace


async def test_rotates_a_replacement_that_heard_goaway_during_the_overlap_once_the_overlap_is_over(
    cleanup: Cleanup,
) -> None:
    publisher, p = await publishers(cleanup)
    writer = publisher.register_track("video")
    p.connections[0].tracks["video"].set_demand(True)
    await until(lambda: writer.has_demand, "demand on the first generation")
    publisher.rotate()
    await until(lambda: len(p.connections) == 2 and "video" in p.connections[1].tracks, "next generation registered")
    # The old generation's viewers hold the overlap open while the replacement, now current, hears GOAWAY.
    p.attempts[1].goaway()
    await tick()
    assert len(p.connections) == 2
    p.connections[1].tracks["video"].set_demand(True)
    await writer.write(b"\x01")
    await until(lambda: len(p.connections) == 3 and "video" in p.connections[2].tracks, "replacement rotated in turn")
    p.connections[2].tracks["video"].set_demand(True)
    await writer.write(b"\x02")
    await until(lambda: p.connections[1].close_calls == 1, "the replacement closed")
    assert p.connections[2].tracks["video"].writes == [b"\x02"]
    assert publisher.generation is not None
    assert publisher.generation.namespace == p.connections[2].namespace


async def test_rotates_a_goaway_that_arrives_before_the_connection_is_held(cleanup: Cleanup) -> None:
    early = True
    connections: list[FakePublisher] = []

    async def connect(namespace: tuple[str, ...], _attempt: CancellationToken) -> Any:
        nonlocal early
        fake = FakePublisher(namespace)
        connections.append(fake)
        hooks = _SESSION_HOOKS.get()
        assert hooks is not None and hooks.on_goaway is not None
        # The relay's GOAWAY comes in the turn the connection is up, before the supervisor holds it.
        if early:
            early = False
            hooks.on_goaway(goaway())
        return fake

    publisher = await _supervise_relay_publisher(connect, ["room"], reconnect=FAST)
    cleanup.append(publisher.close)
    await until(lambda: connections[0].close_calls == 1, "rotated")
    assert len(connections) == 2
    assert publisher.status == "live"


async def test_ignores_a_goaway_once_closed(cleanup: Cleanup) -> None:
    publisher, p = await publishers(cleanup)
    await publisher.close()
    p.attempts[0].goaway()
    await tick()
    assert len(p.connections) == 1


async def test_reconnects_as_after_any_ending_when_the_old_connection_ends_before_its_replacement_is_up(
    cleanup: Cleanup,
) -> None:
    blocked = asyncio.Event()

    async def before(attempt: int) -> None:
        if attempt == 1:
            await blocked.wait()

    _, p = await publishers(cleanup, before=before)
    p.attempts[0].goaway()
    await tick(0.005)
    p.connections[0].end()
    await until(lambda: "reconnecting" in p.statuses, "reconnecting")
    blocked.set()
    await until(lambda: p.statuses[-1] == "live" and len(p.connections) >= 2, "back")


async def test_passes_the_hooks_only_around_the_connect_callback(cleanup: Cleanup) -> None:
    _, p = await publishers(cleanup)
    assert _SESSION_HOOKS.get() is None
    assert len(p.attempts) == 1


# ------------------------------------------------------------------ pacing


async def test_the_pacer_rotates_the_first_two_of_a_streak_at_once_and_waits_out_the_backoff_from_the_third() -> None:
    loop = asyncio.get_running_loop()
    pace = goaway_pacer(_Backoff(0.06, 0.2))
    lifetime = CancellationToken()
    rotated: list[int] = []
    # A connection up for longer than the longest delay starts a streak; replacements up for less continue it.
    pace(loop.time() - 1.0, lambda: rotated.append(1), lifetime)
    pace(loop.time(), lambda: rotated.append(2), lifetime)
    assert rotated == [1, 2]
    third = loop.time()
    at = 0.0

    def rotate_third() -> None:
        nonlocal at
        at = loop.time()
        rotated.append(3)

    pace(loop.time(), rotate_third, lifetime)
    assert rotated == [1, 2]
    await until(lambda: len(rotated) == 3, "third rotated after the backoff")
    assert at - third >= 0.025
    # A GOAWAY on a connection that stayed up starts over.
    pace(loop.time() - 1.0, lambda: rotated.append(4), lifetime)
    assert rotated == [1, 2, 3, 4]


async def test_the_pacer_never_rotates_a_paced_goaway_after_the_lifetime_is_cancelled() -> None:
    loop = asyncio.get_running_loop()
    pace = goaway_pacer(_Backoff(0.05, 0.2))
    lifetime = CancellationToken()
    rotated = Mock()
    for _ in range(3):
        pace(loop.time(), rotated, lifetime)
    assert rotated.call_count == 2
    lifetime.cancel()
    await tick(0.08)
    assert rotated.call_count == 2


async def test_does_not_redial_a_draining_relay_in_a_loop_while_the_connection_still_serves(
    cleanup: Cleanup,
) -> None:
    loop = asyncio.get_running_loop()
    _, p = await publishers(cleanup, reconnect=SupervisionBackoff(initial_delay=0.15, max_delay=0.3))
    p.attempts[0].goaway()
    await until(lambda: len(p.attempts) == 2, "first replacement")
    p.attempts[1].goaway()
    await until(lambda: len(p.attempts) == 3, "second replacement, at once")
    third = loop.time()
    p.attempts[2].goaway()
    await tick(0.04)
    # The third in the streak waits out the backoff, from 75 ms: the connection it has serves meanwhile.
    assert len(p.attempts) == 3
    await until(lambda: len(p.attempts) == 4, "third replacement after the backoff")
    assert loop.time() - third >= 0.07
    assert p.connections[3].close_calls == 0


async def test_leaves_the_streak_alone_for_a_goaway_on_a_connection_a_rotation_already_replaced(
    cleanup: Cleanup,
) -> None:
    loop = asyncio.get_running_loop()
    publisher, p = await publishers(cleanup, reconnect=SupervisionBackoff(initial_delay=0.15, max_delay=0.3))
    writer = publisher.register_track("video")
    p.connections[0].tracks["video"].set_demand(True)
    await until(lambda: writer.has_demand, "demand on the first generation")
    publisher.rotate()
    await until(lambda: len(p.connections) == 2 and "video" in p.connections[1].tracks, "next generation")
    # The replaced connection, still draining its viewers, hears GOAWAY: it counts toward nothing.
    p.attempts[0].goaway()
    p.connections[1].tracks["video"].set_demand(True)
    await writer.write(b"\x01")
    await until(lambda: p.connections[0].close_calls == 1, "old generation closed")
    p.attempts[1].goaway()
    await until(lambda: len(p.connections) == 3 and "video" in p.connections[2].tracks, "first in the streak, at once")
    p.connections[2].tracks["video"].set_demand(True)
    await writer.write(b"\x02")
    await until(lambda: p.connections[1].close_calls == 1, "second generation closed")
    # The second in the streak still rotates at once: had the replaced connection's GOAWAY counted, it would wait.
    second = loop.time()
    p.attempts[2].goaway()
    await until(lambda: len(p.attempts) == 4, "second in the streak")
    assert loop.time() - second < 0.06


# ------------------------------------------------------------------ the token


async def test_reuses_the_live_token_while_more_than_the_overlap_is_left_of_it(cleanup: Cleanup) -> None:
    credential = RelayCredential("first", later(3600))
    get_token = Mock(return_value=credential)
    _, p = await publishers(cleanup, get_token=get_token)
    assert get_token.call_count == 1
    p.attempts[0].goaway()
    await until(lambda: p.connections[0].close_calls == 1, "rotated")
    assert get_token.call_count == 1
    assert p.attempts[1].token is credential
    # Reused again on the next GOAWAY, and still not discarded for its expiry.
    p.attempts[1].goaway()
    await until(lambda: p.connections[1].close_calls == 1, "rotated again")
    assert get_token.call_count == 1


async def test_reuses_a_token_whose_expiry_is_unknown(cleanup: Cleanup) -> None:
    get_token = Mock(return_value="opaque")
    _, p = await publishers(cleanup, get_token=get_token)
    p.attempts[0].goaway()
    await until(lambda: p.connections[0].close_calls == 1, "rotated")
    assert get_token.call_count == 1
    assert p.attempts[1].token == "opaque"


async def test_calls_the_provider_when_the_live_token_is_close_to_its_expiry(cleanup: Cleanup) -> None:
    issued = 0

    def get_token() -> RelayCredential:
        nonlocal issued
        issued += 1
        return RelayCredential(f"t{issued - 1}", later(5 if issued == 1 else 3600))

    provider = Mock(side_effect=get_token)
    _, p = await publishers(cleanup, get_token=provider)
    p.attempts[0].goaway()
    await until(lambda: p.connections[0].close_calls == 1, "rotated")
    assert provider.call_count == 2
    second = p.attempts[1].token
    assert isinstance(second, RelayCredential) and second.token == "t1"


async def test_calls_the_provider_again_after_the_reused_token_failed_to_connect(cleanup: Cleanup) -> None:
    get_token = Mock(return_value=RelayCredential("tok", later(3600)))
    failed = False

    def before(attempt: int) -> None:
        nonlocal failed
        if attempt == 1 and not failed:
            failed = True
            raise RuntimeError("refused")

    _, p = await publishers(cleanup, get_token=get_token, before=before)
    p.attempts[0].goaway()
    await until(lambda: p.connections[0].close_calls == 1, "rotated")
    assert get_token.call_count == 2


async def test_rotates_again_with_a_fresh_token_for_a_rotate_made_while_a_reused_token_was_dialing(
    cleanup: Cleanup,
) -> None:
    get_token = Mock(return_value=RelayCredential("tok", later(3600)))
    dialing: asyncio.Future[None] = asyncio.get_running_loop().create_future()

    async def before(attempt: int) -> None:
        if attempt == 1:
            await dialing

    publisher, p = await publishers(cleanup, get_token=get_token, before=before)
    p.attempts[0].goaway()
    await tick(0.01)
    # The application revokes its token while the replacement dials with it.
    publisher.rotate()
    dialing.set_result(None)
    await until(lambda: len(p.connections) == 3, "rotated again for the rotate()")
    assert get_token.call_count == 2
    await until(lambda: p.connections[1].close_calls == 1, "the reused-token connection closed")


async def test_calls_the_provider_for_rotate_which_asks_for_a_fresh_token(cleanup: Cleanup) -> None:
    get_token = Mock(return_value=RelayCredential("tok", later(3600)))
    publisher, p = await publishers(cleanup, get_token=get_token)
    publisher.rotate()
    await until(lambda: p.connections[0].close_calls == 1, "rotated")
    assert get_token.call_count == 2


# ------------------------------------------------------------------ the spread


def test_the_spread_waits_at_most_a_second_or_a_tenth_of_the_timeout() -> None:
    for _ in range(200):
        assert 0 <= goaway_spread_delay(0) < GOAWAY_SPREAD
        assert goaway_spread_delay(2_000) < 0.2
        assert goaway_spread_delay(60_000) < GOAWAY_SPREAD


async def test_dials_the_replacement_after_the_spread_while_the_old_connection_serves(
    cleanup: Cleanup, monkeypatch: pytest.MonkeyPatch
) -> None:
    loop = asyncio.get_running_loop()
    _, p = await publishers(cleanup)
    monkeypatch.setattr(_supervision, "random", SimpleNamespace(random=lambda: 0.5))
    at = loop.time()
    # A tenth of 1.6 s is 160 ms; half of it is 80 ms.
    p.attempts[0].goaway(goaway("", 1_600))
    await tick(0.04)
    assert len(p.attempts) == 1
    await until(lambda: len(p.attempts) == 2, "replacement dialed")
    assert loop.time() - at >= 0.075
    await until(lambda: p.connections[0].close_calls == 1, "rotated")


# ------------------------------------------------------------------ the New Session URI


async def test_dials_a_uri_on_the_same_host_and_ignores_one_on_another_host(cleanup: Cleanup) -> None:
    _, same = await publishers(cleanup)
    same.attempts[0].goaway(goaway("https://relay.example.com/moq2"))
    await until(lambda: same.connections[0].close_calls == 1, "rotated")
    assert same.attempts[1].url == "https://relay.example.com/moq2"

    _, other = await publishers(cleanup)
    other.attempts[0].goaway(goaway("https://elsewhere.example.net/moq"))
    await until(lambda: other.connections[0].close_calls == 1, "rotated")
    assert other.attempts[1].url is None


async def test_dials_the_configured_endpoint_after_the_new_session_uri_failed(cleanup: Cleanup) -> None:
    failed = False

    def before(attempt: int) -> None:
        nonlocal failed
        if attempt == 1 and not failed:
            failed = True
            raise RuntimeError("the URI does not answer")

    _, p = await publishers(cleanup, before=before)
    # The failed attempt raises before it is recorded: the next recorded attempt is the retry.
    p.attempts[0].goaway(goaway("https://relay.example.com/gone"))
    await until(lambda: p.connections[0].close_calls == 1, "rotated")
    assert p.attempts[1].url is None


async def test_dials_a_uri_on_another_host_with_allow_goaway_host_change(cleanup: Cleanup) -> None:
    _, p = await publishers(cleanup, allow_goaway_host_change=True)
    p.attempts[0].goaway(goaway("https://elsewhere.example.net/moq"))
    await until(lambda: p.connections[0].close_calls == 1, "rotated")
    assert p.attempts[1].url == "https://elsewhere.example.net/moq"
    # Only the replacement dials it: a reconnect after its end goes back to the configured endpoint.
    p.connections[1].end()
    await until(lambda: len(p.attempts) == 3, "reconnected")
    assert p.attempts[2].url is None


async def test_calls_the_provider_for_a_uri_on_another_host_instead_of_reusing_the_live_token(
    cleanup: Cleanup,
) -> None:
    get_token = Mock(return_value=RelayCredential("tok", later(3600)))
    _, p = await publishers(cleanup, get_token=get_token, allow_goaway_host_change=True)
    p.attempts[0].goaway(goaway("https://elsewhere.example.net/moq"))
    await until(lambda: p.connections[0].close_calls == 1, "rotated")
    assert p.attempts[1].url == "https://elsewhere.example.net/moq"
    assert get_token.call_count == 2


async def test_calls_the_provider_when_an_empty_uri_sends_a_connection_on_another_host_back_to_the_endpoint(
    cleanup: Cleanup,
) -> None:
    issued: list[RelayCredential] = []

    def get_token() -> RelayCredential:
        issued.append(RelayCredential(f"tok-{len(issued)}", later(3600)))
        return issued[-1]

    _, p = await publishers(cleanup, get_token=get_token, allow_goaway_host_change=True)
    p.attempts[0].goaway(goaway("https://elsewhere.example.net/moq"))
    await until(lambda: p.connections[0].close_calls == 1, "moved to the other host")
    # The other host drains in turn: its empty URI dials the configured endpoint, which its token was not issued for.
    p.attempts[1].goaway()
    await until(lambda: p.connections[1].close_calls == 1, "moved back")
    assert p.attempts[2].url is None
    assert len(issued) == 3
    assert p.attempts[2].token is not p.attempts[1].token


async def test_reuses_the_live_token_for_a_uri_on_the_same_host(cleanup: Cleanup) -> None:
    get_token = Mock(return_value=RelayCredential("tok", later(3600)))
    _, p = await publishers(cleanup, get_token=get_token, allow_goaway_host_change=True)
    p.attempts[0].goaway(goaway("https://relay.example.com/moq2"))
    await until(lambda: p.connections[0].close_calls == 1, "rotated")
    assert p.attempts[1].url == "https://relay.example.com/moq2"
    assert get_token.call_count == 1


@pytest.mark.parametrize("value", ["yes", 1])
async def test_allow_goaway_host_change_is_checked_at_once(value: object) -> None:
    p = Publishers()
    with pytest.raises(TypeError):
        await _supervise_relay_publisher(p.connect, ["room"], allow_goaway_host_change=cast(bool, value))
    with pytest.raises(TypeError):
        await _supervise_relay_subscriber(Subscribers().connect, allow_goaway_host_change=cast(bool, value))


def test_picks_the_uri_to_dial() -> None:
    source = "https://relay.example.com:4443/moq"
    assert _session_uri("", source, False) is None
    assert _session_uri("https://relay.example.com:4443/other", source, False) == "https://relay.example.com:4443/other"
    assert _session_uri("https://RELAY.example.com:4443/other", source, False) == "https://relay.example.com:4443/other"
    # Another port is another host.
    assert _session_uri("https://relay.example.com/other", source, False) is None
    assert _session_uri("https://relay.example.com/other", source, True) == "https://relay.example.com/other"
    # With no endpoint to compare with, only any host dials it.
    assert _session_uri("https://relay.example.com/other", None, False) is None
    assert _session_uri("https://relay.example.com/other", None, True) == "https://relay.example.com/other"
    # Not a relay endpoint: ignored, whatever the option.
    for bad in ("not a url", "http://relay.example.com:4443/x", "https://relay.example.com:4443/x#f", "/relative"):
        assert _session_uri(bad, source, True) is None
    # The endpoint's own jwt goes with it to the same host and path, unless the URI carries one.
    with_jwt = "https://relay.example.com/a?jwt=abc"
    assert _session_uri("https://relay.example.com/a?x=1", with_jwt, False) == "https://relay.example.com/a?x=1&jwt=abc"
    # A path with dot segments is the path the relay is sent, without them.
    assert _session_uri("https://relay.example.com/b/../a", with_jwt, False) == "https://relay.example.com/a?jwt=abc"
    assert _session_uri("https://relay.example.com/a/../b", with_jwt, False) == "https://relay.example.com/b"
    # Never to another path, which the token may not grant, nor to another host.
    assert _session_uri("https://relay.example.com/b", with_jwt, False) == "https://relay.example.com/b"
    assert _session_uri("https://elsewhere.example.net/a", with_jwt, True) == "https://elsewhere.example.net/a"
    assert _session_uri("https://relay.example.com/b?jwt=new", with_jwt, False) == "https://relay.example.com/b?jwt=new"


# ------------------------------------------------------------------ a subscriber


class Subscribers(Script):
    def __init__(self, **options: Any) -> None:
        super().__init__(**options)
        self.connections: list[FakeSubscriber] = []
        self.statuses: list[str] = []

    async def connect(self, _attempt: CancellationToken) -> Any:
        expires_at = await self.dial()
        fake = FakeSubscriber(expires_at)
        self.connections.append(fake)
        return fake


async def start_subscriber(cleanup: Cleanup) -> tuple[SupervisedSubscriber, Subscribers]:
    s = Subscribers()
    subscriber = await _supervise_relay_subscriber(
        s.connect, reconnect=FAST, on_status=lambda status, _error: s.statuses.append(status)
    )
    cleanup.append(subscriber.close)
    return subscriber, s


async def test_a_supervised_subscriber_moves_its_wants_make_before_break_with_no_reconnecting(
    cleanup: Cleanup,
) -> None:
    subscriber, s = await start_subscriber(cleanup)
    seen: list[str] = []
    subscriber.want(
        "video",
        ["room"],
        "video",
        WantHandlers(
            on_object=lambda obj: seen.append(f"object {obj.group_id}"),
            on_restarted=lambda reason, _namespace: seen.append(f"restarted {reason}"),
        ),
        retry=FAST,
    )
    await until(lambda: len(s.connections[0].subscriptions) == 1, "subscribe")
    old = s.connections[0].subscriptions[0]
    old.accept()
    old.send_object(1)

    s.attempts[0].goaway()
    await until(lambda: len(s.connections) == 2 and len(s.connections[1].subscriptions) == 1, "resubscribed")
    replacement = s.connections[1].subscriptions[0]
    replacement.accept()
    old.send_object(2)
    replacement.send_object(2)
    replacement.send_object(3)
    assert old.cancelled
    assert seen == ["object 1", "object 2", "object 3"]
    assert s.statuses == ["live"]
