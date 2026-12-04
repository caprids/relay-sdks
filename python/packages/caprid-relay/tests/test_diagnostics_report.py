"""What the SDK reports into a ``diagnostics`` option: the supervised connections, their wants, the frame writer, the
frame reader and the transport.

Mirrors ``ts/tests/diagnostics-report.test.ts``: the same events, sections, field names and thresholds.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from typing import Any, cast

import pytest
from core_helpers.transport_pair import create_transport_pair
from core_helpers.waiting import wait_for
from relay_helpers.fake_track_writer import FakeTrackWriter
from relay_helpers.supervision_fakes import FakeSession, FakeSubscriber, until
from test_relay_session import scripted_relay

from caprid_relay import (
    CancellationToken,
    ConnectingTransport,
    Framing,
    KeyValuePair,
    MoqtObject,
    MoqtTransport,
    RelayError,
    SupervisionBackoff,
    WantHandlers,
    connect_supervised_relay,
)
from caprid_relay import _diagnostics_report as report
from caprid_relay._diagnostics_report import (
    DIAL_REPORT,
    DelaySpread,
    DialReport,
    GapJudge,
    InputGaps,
    ReorderCount,
    counters,
    describe_failure,
    dial_outcome,
    endpoint_host,
    failure_code,
    media_time_ms,
    transport_stats,
)
from caprid_relay.connect import connect_relay_subscriber
from caprid_relay.diagnostics import DiagnosticEvent, Diagnostics, create_diagnostics
from caprid_relay.media import FrameReader, FrameWriter, Grouping
from caprid_relay.supervised_publisher import _supervise_relay_publisher
from caprid_relay.supervised_relay import _supervise_relay
from caprid_relay.supervised_subscriber import WantSwitchedInfo, _supervise_relay_subscriber
from moq_core import SubgroupReset, SubscribeOk

FAST = SupervisionBackoff(initial_delay=0, max_delay=0)
TOKEN = "eyJhbGciOiJIUzI1NiJ9.eyJyb290IjoiaHVkZGxlIn0.c2lnbmF0dXJl"
URL = f"https://relay.example:4443/huddle?jwt={TOKEN}"


@pytest.fixture
async def cleanup() -> AsyncIterator[list[Callable[[], object]]]:
    closers: list[Callable[[], object]] = []
    yield closers
    for close in closers:
        result = close()
        if isinstance(result, Awaitable):
            await result


def recorded(diagnostics: Diagnostics, *kinds: str) -> list[DiagnosticEvent]:
    """The events after the start event, of the given kinds, or of every kind."""
    return [event for event in diagnostics.events(1) if not kinds or event["kind"] in kinds]


def brief(events: list[DiagnosticEvent], *names: str) -> list[tuple[object, ...]]:
    return [(event.get("source"), event["kind"], *(event.get(name) for name in names)) for event in events]


class Clock:
    """The reporting's monotonic clock, in milliseconds, moved by the test."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, start: float = 1_000.0) -> None:
        self.now = start
        monkeypatch.setattr(report, "monotonic_ms", lambda: self.now)
        monkeypatch.setattr("caprid_relay.media.monotonic_ms", lambda: self.now)
        monkeypatch.setattr("caprid_relay.supervised_subscriber.monotonic_ms", lambda: self.now)
        monkeypatch.setattr("caprid_relay._supervisor.monotonic_ms", lambda: self.now)

    def advance(self, ms: float) -> None:
        self.now += ms


# ---------------------------------------------------------------------------------------------- the helpers


def test_describe_failure_names_a_relay_error_by_code_and_phase_any_other_by_class_and_redacts_tokens() -> None:
    assert describe_failure(RelayError("denied", code="UNAUTHORIZED", phase="connecting")) == (
        "UNAUTHORIZED (connecting): denied"
    )
    assert describe_failure(TypeError("dial wss://r/x?jwt=secret&a=1 with eyJhbGci.eyJzdWIi.c2ln")) == (
        "TypeError: dial wss://r/x?jwt=[redacted]&a=1 with [jwt]"
    )
    assert len(describe_failure("x" * 400)) == 300


def test_failure_code_gives_a_relay_errors_code_else_the_class_name_never_the_message() -> None:
    assert failure_code(RelayError("denied eyJa.eyJb.sig", code="UNAUTHORIZED", phase="connecting")) == "UNAUTHORIZED"
    assert failure_code(TypeError("fetch https://r/?jwt=secret")) == "TypeError"
    assert failure_code("lost") == "error"
    odd = type('Bad "name" with spaces', (Exception,), {})
    assert failure_code(odd("x")) == "Badnamewithspaces"
    assert failure_code(type("é" * 70, (Exception,), {})("x")) == "error"
    assert len(failure_code(type("A" * 70, (Exception,), {})("x"))) == 64


def test_endpoint_host_keeps_the_host_and_port_never_the_path_or_a_token() -> None:
    assert (
        endpoint_host("https://oci1.ord.relay.mux.global:4443/room?jwt=abc.def.ghi") == "oci1.ord.relay.mux.global:4443"
    )
    # The scheme's default port is left out, as a URL's `host` reads.
    assert endpoint_host("https://oci1.iad.relay.mux.global:443/") == "oci1.iad.relay.mux.global"
    assert endpoint_host("https://[::1]:4443/") == "[::1]:4443"
    assert endpoint_host("not a url") is None


def test_dial_outcome_reads_a_timeout_and_a_refusal() -> None:
    assert dial_outcome(RelayError("t", code="CONNECTION_TIMEOUT")) == "timeout"
    assert dial_outcome(RelayError("u", code="UNAUTHORIZED")) == "refused"
    assert dial_outcome(OSError("down")) == "error"


def test_transport_stats_keeps_only_finite_numbers_and_the_send_capacity_flag_under_unit_names() -> None:
    assert transport_stats(
        {
            "smoothedRtt": 31.26,
            "rttVariation": 4.44,
            "minRtt": 20,
            "bytesSent": 1_000.4,
            "packetsLost": 2,
            "estimatedSendRate": 2_500_000,
            "bytesReceived": float("nan"),
            "packetsSent": None,
            "bytesLost": True,
            "atSendCapacity": False,
            "datagrams": 9,
        }
    ) == {
        "rttMs": 31.3,
        "rttVarMs": 4.4,
        "minRttMs": 20,
        "sentBytes": 1_000,
        "lostPackets": 2,
        "sendRateKbps": 2_500,
        "atSendCapacity": False,
    }
    assert transport_stats(None) == {}


def test_media_time_reads_the_loc_timestamp_in_its_timescale() -> None:
    assert media_time_ms([KeyValuePair(0x10, 2_000_000)]) == 2_000
    assert media_time_ms([KeyValuePair(0x10, 90_000), KeyValuePair(0x08, 90_000)]) == 1_000
    assert media_time_ms([KeyValuePair(0x10, 48_000)], [KeyValuePair(0x08, 48_000)]) == 1_000
    assert media_time_ms([KeyValuePair(0x08, 1_000)]) is None
    assert media_time_ms(None) is None


def test_the_gap_judge_learns_the_cadence_then_judges_against_eight_intervals_and_250_ms() -> None:
    judge = GapJudge()
    assert [judge(500) for _ in range(4)] == [False] * 4
    assert judge(3_900) is False
    learned = GapJudge()
    for _ in range(4):
        learned(500)
    assert learned(4_100) is True
    fast = GapJudge()
    for _ in range(4):
        fast(20)
    assert fast(240) is False and fast(260) is True


def test_counters_reads_a_sequencers_stats_under_the_typescript_names() -> None:
    from moq_media import FrameSequencerStats

    assert counters(FrameSequencerStats(delivered=3, skipped_groups=2)) == {
        "delivered": 3,
        "late": 0,
        "behind": 0,
        "skippedGroups": 2,
        "resyncs": 0,
        "untimed": 0,
    }
    assert counters({"late_frames": 1}) == {"lateFrames": 1}
    assert counters(None) is None


# ---------------------------------------------------------------------------------------------- the supervisors


class Sessions:
    def __init__(self) -> None:
        self.connections: list[FakeSession] = []
        self.failures: list[BaseException] = []

    async def connect(self, _attempt: CancellationToken) -> Any:
        if self.failures:
            raise self.failures.pop(0)
        session = FakeSession()
        self.connections.append(session)
        return session


async def test_an_attempt_that_comes_up_after_stop_reports_no_dial_and_leaves_the_link_alone(
    cleanup: list[Callable[[], object]],
) -> None:
    diagnostics = create_diagnostics()
    gate = asyncio.Event()
    attempts: list[int] = []

    async def connect(_attempt: CancellationToken) -> Any:
        attempts.append(len(attempts))
        report_of = DIAL_REPORT.get()
        assert report_of is not None
        report_of.framing = "native-quic"
        report_of.endpoint = f"https://relay{len(attempts)}.example:4443/"
        if len(attempts) > 1:
            # The second attempt comes back only after stop() cut it.
            await gate.wait()
        return FakeSession()

    relay = await _supervise_relay(connect, reconnect=FAST, diagnostics=diagnostics)
    cleanup.append(relay.close)
    relay.rotate()
    await until(lambda: len(attempts) == 2, "the second attempt")
    closing = asyncio.ensure_future(relay.close())
    await asyncio.sleep(0)
    gate.set()
    await closing
    # One dial, the first: the attempt stop() cut is no dial, whatever it brought back.
    assert [event["outcome"] for event in recorded(diagnostics, "dial")] == ["ok"]
    assert all(event.get("relay") != "relay2.example:4443" for event in recorded(diagnostics))
    # Closed, the link names no connection: neither the one close() closed nor the one it cut.
    link = diagnostics.snapshot()["relay.link"]
    assert (link["status"], "framing" in link, "relay" in link) == ("closed", False, False)


async def test_the_link_shows_the_connection_serving_now_none_while_reconnecting_the_replacement_after_a_rotation(
    cleanup: list[Callable[[], object]],
) -> None:
    diagnostics = create_diagnostics()
    framings: list[Framing] = ["native-quic", "websocket", "webtransport"]
    gates: list[asyncio.Event] = []
    connections: list[FakeSession] = []

    async def connect(_attempt: CancellationToken) -> Any:
        attempt = len(connections) + len(gates)
        report_of = DIAL_REPORT.get()
        assert report_of is not None
        if attempt > 0:
            gate = asyncio.Event()
            gates.append(gate)
            await gate.wait()
        report_of.framing = framings[attempt]
        report_of.endpoint = f"https://relay{attempt + 1}.example:4443/"
        session = FakeSession(framing=framings[attempt])
        connections.append(session)
        return session

    relay = await _supervise_relay(connect, reconnect=FAST, diagnostics=diagnostics)
    cleanup.append(relay.close)

    def link() -> dict[str, Any]:
        return cast(dict[str, Any], diagnostics.snapshot()["relay.link"])

    def serving() -> tuple[object, ...]:
        return (link()["status"], link().get("framing"), link().get("relay"))

    assert serving() == ("live", "native-quic", "relay1.example:4443")

    connections[0].end(RelayError("lost", code="TRANSPORT_ERROR", phase="connection"))
    await until(lambda: len(gates) == 1, "the reconnect attempt")
    assert relay.status == "reconnecting"
    assert serving() == ("reconnecting", None, None)
    gates.pop(0).set()
    await until(lambda: relay.status == "live", "reconnect")
    assert serving() == ("live", "websocket", "relay2.example:4443")

    relay.rotate()
    await until(lambda: len(gates) == 1, "the rotation attempt")
    # The replacement is still connecting: the link is the connection serving.
    assert serving() == ("live", "websocket", "relay2.example:4443")
    gates.pop(0).set()
    await until(lambda: len(connections) == 3 and relay.framing == "webtransport", "rotation")
    assert serving() == ("live", "webtransport", "relay3.example:4443")


async def test_a_supervised_relay_reports_its_link_dials_generations_publications_and_wants(
    cleanup: list[Callable[[], object]],
) -> None:
    diagnostics = create_diagnostics()
    s = Sessions()
    relay = await _supervise_relay(s.connect, reconnect=FAST, diagnostics=diagnostics)
    cleanup.append(relay.close)
    first = relay.generation
    publication = relay.publish(["diag", "huddle", "r1", "c7"])
    relay.want("p2/audio", ["rooms", "r1", "p", "p2"], "audio", retry=FAST)
    await until(lambda: len(s.connections[0].subscriptions) == 1, "subscribe")
    s.connections[0].subscriptions[0].accept()
    s.connections[0].subscriptions[0].send_object(1)
    # The connection is lost; the next attempt times out; the one after comes up.
    s.failures.append(RelayError("Relay connection timed out", code="CONNECTION_TIMEOUT", phase="connecting"))
    s.connections[0].end(RelayError("gone", code="TRANSPORT_ERROR"))
    await until(lambda: len(s.connections) == 2 and relay.status == "live", "reconnected")
    second = relay.generation
    await publication.close()

    assert brief(recorded(diagnostics), "status", "outcome", "what", "generation") == [
        ("relay", "dial", None, "ok", None, None),
        ("relay", "link", "live", None, None, None),
        ("relay", "generation", None, None, None, first),
        ("relay", "publication", None, None, "published", None),
        ("relay", "want", None, None, "subscribed", None),
        ("relay", "want", None, None, "first-object", None),
        # The want hears its subscription end in the turn the connection closes, before the loop reports it.
        ("relay", "want", None, None, "restarted", None),
        ("relay", "link", "reconnecting", None, None, None),
        ("relay", "dial", None, "timeout", None, None),
        ("relay", "link", "reconnecting", None, None, None),
        ("relay", "dial", None, "ok", None, None),
        ("relay", "link", "live", None, None, None),
        ("relay", "generation", None, None, None, second),
        ("relay", "publication", None, None, "closed", None),
    ]
    events = recorded(diagnostics)
    assert events[4]["namespace"] == "rooms/r1/p/p2" and events[4]["track"] == "audio"
    assert events[3]["namespace"] == "diag/huddle/r1/c7"
    assert events[6]["reason"] == "connection"
    assert events[7]["error"] == "TRANSPORT_ERROR (connection): gone"
    # The code beside the error, for CMCD's `ec`.
    assert events[7]["code"] == "TRANSPORT_ERROR"
    # A scripted connection reaches no endpoint and no transport: those fields are absent, not empty.
    assert set(events[8]) == {"t", "seq", "kind", "source", "attempt", "ms", "outcome", "error"}
    assert events[8]["attempt"] == 2
    link = diagnostics.snapshot()["relay.link"]
    assert link == {"status": "live", "connects": 2, "generation": second}
    assert diagnostics.snapshot()["relay.wants"]["p2/audio"]["objects"] == 1
    await relay.close()
    assert brief(recorded(diagnostics, "link")[-1:], "status") == [("relay", "link", "closed")]
    # Every want leaves the section when the relay closes.
    assert diagnostics.snapshot()["relay.wants"] == {}


async def test_a_supervised_publisher_reports_under_publisher_and_a_subscriber_under_subscriber(
    cleanup: list[Callable[[], object]],
) -> None:
    diagnostics = create_diagnostics()

    async def publish(namespace: tuple[str, ...], _attempt: CancellationToken) -> Any:
        from relay_helpers.supervision_fakes import FakePublisher

        return FakePublisher(namespace)

    publisher = await _supervise_relay_publisher(publish, ["room", "alice"], reconnect=FAST, diagnostics=diagnostics)
    cleanup.append(publisher.close)

    async def subscribe(_attempt: CancellationToken) -> Any:
        return FakeSubscriber()

    subscriber = await _supervise_relay_subscriber(subscribe, reconnect=FAST, diagnostics=diagnostics.scope("roster"))
    cleanup.append(subscriber.close)
    assert brief(recorded(diagnostics), "status", "what") == [
        ("publisher", "publication", None, "published"),
        ("publisher", "dial", None, None),
        ("publisher", "link", "live", None),
        ("publisher", "generation", None, None),
        # A subscriber's connections serve no namespace: no generation event.
        ("roster/subscriber", "dial", None, None),
        ("roster/subscriber", "link", "live", None),
    ]
    assert set(diagnostics.snapshot()) == {"publisher.link", "roster/subscriber.link", "roster/subscriber.wants"}


async def test_refuses_a_diagnostics_option_that_is_not_a_recorder() -> None:
    with pytest.raises(TypeError):
        await _supervise_relay(Sessions().connect, diagnostics=object())  # ty: ignore[invalid-argument-type]
    with pytest.raises(TypeError):
        FrameWriter(FakeTrackWriter(), diagnostics={})  # ty: ignore[invalid-argument-type]
    with pytest.raises(TypeError):
        FrameReader(Sequencer(), diagnostics="yes")  # ty: ignore[invalid-argument-type]


# ---------------------------------------------------------------------------------------------- wants


async def subscriber_with_diagnostics(
    cleanup: list[Callable[[], object]],
) -> tuple[Any, list[FakeSubscriber], Diagnostics]:
    connections: list[FakeSubscriber] = []

    async def connect(_attempt: CancellationToken) -> Any:
        fake = FakeSubscriber()
        connections.append(fake)
        return fake

    diagnostics = create_diagnostics()
    subscriber = await _supervise_relay_subscriber(connect, reconnect=FAST, diagnostics=diagnostics)
    cleanup.append(subscriber.close)
    return subscriber, connections, diagnostics


async def test_reports_a_wants_life_and_still_calls_the_applications_handlers(
    cleanup: list[Callable[[], object]], monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Clock(monkeypatch)
    subscriber, connections, diagnostics = await subscriber_with_diagnostics(cleanup)
    seen: list[str] = []
    subscriber.want(
        "video",
        ["room", "alice"],
        "video",
        WantHandlers(
            on_subscribed=lambda _info, ns, track: seen.append(f"subscribed {'/'.join(ns)} {track}"),
            on_object=lambda obj: seen.append(f"object {obj.group_id}"),
            on_publisher_done=lambda _done: seen.append("done"),
            on_restarted=lambda reason, _ns: seen.append(f"restarted {reason}"),
            on_switched=lambda _info: seen.append("switched"),
            on_error=lambda _error: seen.append("error"),
        ),
        retry=FAST,
    )
    await until(lambda: len(connections[0].subscriptions) == 1, "subscribe")
    clock.advance(120)
    first = connections[0].subscriptions[0]
    first.accept()
    first.send_object(1)
    first.send_object(2)
    first.done()
    await until(lambda: len(connections[0].subscriptions) == 2, "resubscribe")
    second = connections[0].subscriptions[1]
    second.accept()
    second.send_object(3)
    # Wanted again with another track: a move, make-before-break, which cuts over at the replacement's first object.
    subscriber.want(
        "video", ["room", "alice"], "video-low", WantHandlers(on_switched=lambda _info: seen.append("moved"))
    )
    await until(lambda: len(connections[0].subscriptions) == 3, "the move's replacement")
    third = connections[0].subscriptions[2]
    clock.advance(45)
    third.accept()
    third.send_object(4)
    # A rejection no wait fixes ends the want.
    subscriber.want("bad", ["room", "bob"], "video")
    await until(lambda: len(connections[0].subscriptions) == 4, "the bad want")
    connections[0].subscriptions[3].reject(0x1, "unauthorized")
    await until(lambda: recorded(diagnostics, "want")[-1]["what"] == "error", "the want's error")

    assert seen == [
        "subscribed room/alice video",
        "object 1",
        "object 2",
        "done",
        "restarted publisher-done",
        "subscribed room/alice video",
        "object 3",
        "moved",
    ]
    assert brief(recorded(diagnostics, "want"), "want", "what") == [
        ("subscriber", "want", "video", "subscribed"),
        ("subscriber", "want", "video", "first-object"),
        ("subscriber", "want", "video", "publisher-done"),
        ("subscriber", "want", "video", "restarted"),
        ("subscriber", "want", "video", "subscribed"),
        ("subscriber", "want", "video", "switched"),
        ("subscriber", "want", "bad", "error"),
    ]
    wants = recorded(diagnostics, "want")
    assert wants[1]["firstObjectMs"] == 120
    assert wants[2]["statusCode"] == 2
    assert wants[3]["reason"] == "publisher-done"
    assert (wants[5]["from"], wants[5]["to"], wants[5]["firstObjectMs"]) == (
        "room/alice/video",
        "room/alice/video-low",
        45,
    )
    assert wants[6]["error"] == "SUBSCRIPTION_REQUEST_FAILED (subscription): unauthorized"
    assert wants[6]["code"] == "SUBSCRIPTION_REQUEST_FAILED"
    section = diagnostics.snapshot()["subscriber.wants"]
    # A want that failed for good leaves the section.
    assert list(section) == ["video"]
    assert section["video"] == {
        "track": "video-low",
        "subscribed": True,
        "objects": 4,
        "restarts": 1,
        "lastRestart": "publisher-done",
        "firstObjectMs": 120,
        "groupResets": 0,
        "deliveryTimeouts": 0,
    }
    subscriber.unwant("video")
    assert diagnostics.snapshot()["subscriber.wants"] == {}


@dataclass
class _Reset(Exception):
    stream_error_code: int


async def test_says_how_far_behind_a_want_was_at_a_catch_up_and_counts_its_reset_groups(
    cleanup: list[Callable[[], object]], monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Clock(monkeypatch, start=50_000)
    subscriber, connections, diagnostics = await subscriber_with_diagnostics(cleanup)
    subscriber.want("audio", ["room", "alice"], "audio", retry=FAST)
    await until(lambda: len(connections[0].subscriptions) == 1, "subscribe")
    subscription = connections[0].subscriptions[0]
    subscription.accept()
    on_object = subscription.handlers.on_object
    on_reset = subscription.handlers.on_subgroup_reset
    assert on_object is not None and on_reset is not None
    # 20 ms frames arriving on time, then each a little later: 300 ms behind its best by the catch-up.
    for group in range(10):
        on_object(
            MoqtObject(
                group_id=group, subgroup_id=0, object_id=0, payload=b"", properties=[KeyValuePair(0x10, group * 20_000)]
            )
        )
        clock.advance(20 if group < 5 else 80)
    on_reset(SubgroupReset(group_id=10, error=_Reset(0x2)))
    on_reset(SubgroupReset(group_id=11, error=_Reset(0x0)))
    subscriber.catch_up("audio")
    await until(lambda: len(recorded(diagnostics, "want")) == 3, "the restart")
    restarted = recorded(diagnostics, "want")[2]
    assert (restarted["what"], restarted["reason"], restarted["behindMs"]) == ("restarted", "catch-up", 240)
    state = diagnostics.snapshot()["subscriber.wants"]["audio"]
    assert (state["groupResets"], state["deliveryTimeouts"], state["lastRestart"]) == (2, 1, "catch-up")


async def test_a_frame_reader_counts_no_arrival_gap_between_one_want_and_a_later_one_and_still_one_within_a_want(
    cleanup: list[Callable[[], object]], monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = Clock(monkeypatch)
    subscriber, connections, diagnostics = await subscriber_with_diagnostics(cleanup)
    # One reader per media kind, handed to each want in turn, as Huddle keeps it.
    reader = FrameReader(Sequencer(), diagnostics=diagnostics.scope("p2/video"))
    subscriber.want("p2/video", ["room", "p2"], "video", reader.want_handlers(), retry=FAST)
    await until(lambda: len(connections[0].subscriptions) == 1, "subscribe")
    first = connections[0].subscriptions[0]
    first.accept()
    for group in range(10):
        first.send_object(group)
        clock.advance(33)
    # The viewer's layer goes to none, and comes back four minutes later: that time no want held the track.
    subscriber.unwant("p2/video")
    clock.advance(240_000)
    subscriber.want("p2/video", ["room", "p2"], "video", reader.want_handlers(), retry=FAST)
    await until(lambda: len(connections[0].subscriptions) == 2, "subscribe again")
    second = connections[0].subscriptions[1]
    clock.advance(130)
    second.accept()
    for group in range(10):
        second.send_object(group)
        clock.advance(33)
    assert recorded(diagnostics, "arrival-gap") == []
    # A stall within the want is still a gap.
    clock.advance(1_000)
    second.send_object(10)
    assert brief(recorded(diagnostics, "arrival-gap"), "ms") == [("p2/video", "arrival-gap", 1_033)]
    receive = diagnostics.snapshot()["p2/video.receive"]
    assert (receive["objects"], receive["arrivalGaps"], receive["longestGapMs"]) == (21, 1, 1_033)
    reader.close()


# ---------------------------------------------------------------------------------------------- a real connection


class WithStats:
    """A transport that also answers ``get_stats()``, as the aioquic one does."""

    def __init__(self, transport: Any, stats: list[dict[str, float] | None]) -> None:
        self._transport = transport
        self._stats = stats

    def get_stats(self) -> dict[str, float] | None:
        return self._stats[0] if self._stats else None

    def __getattr__(self, name: str) -> Any:
        return getattr(self._transport, name)


async def test_hears_from_a_real_connection_what_it_dialed_and_reads_its_transport_stats(
    cleanup: list[Callable[[], object]], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(report, "_TRANSPORT_STATS_INTERVAL", 0.01)
    pairs = []
    stats: list[dict[str, float] | None] = [None]

    def create_transport(_url: str, _protocols: Sequence[str]) -> ConnectingTransport:
        pair = create_transport_pair()
        pairs.append(pair)
        scripted_relay(pair.server)
        ready: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        ready.set_result(None)
        transport = cast(MoqtTransport, WithStats(pair.client, stats))
        return ConnectingTransport(transport=transport, ready=ready, framing="native-quic")

    diagnostics = create_diagnostics()
    relay = await connect_supervised_relay(URL, create_transport=create_transport, diagnostics=diagnostics)
    cleanup.append(relay.close)
    dial, live = recorded(diagnostics, "dial", "link")
    assert (dial["attempt"], dial["framing"], dial["relay"], dial["outcome"]) == (
        1,
        "native-quic",
        "relay.example:4443",
        "ok",
    )
    assert (live["status"], live["framing"], live["relay"]) == ("live", "native-quic", "relay.example:4443")
    # The token is in no event and no section.
    assert TOKEN not in repr(diagnostics.events()) + repr(diagnostics.snapshot())
    # No section while a read gives none of its fields, then the fields it gives, then none once it ends.
    await asyncio.sleep(0.03)
    assert "relay.transport" not in diagnostics.snapshot()
    stats[0] = {"smoothedRtt": 12.34, "minRtt": 10.0, "bytesSent": 5_000, "packetsLost": 1}
    await wait_for(lambda: "relay.transport" in diagnostics.snapshot())
    assert diagnostics.snapshot()["relay.transport"] == {
        "rttMs": 12.3,
        "minRttMs": 10,
        "sentBytes": 5_000,
        "lostPackets": 1,
    }
    stats[0] = {"datagrams": 3}
    await wait_for(lambda: "relay.transport" not in diagnostics.snapshot())
    stats[0] = {"smoothedRtt": 1.0}
    await wait_for(lambda: "relay.transport" in diagnostics.snapshot())
    pairs[0].server.close()
    await wait_for(lambda: relay.status != "live" or len(pairs) > 1)
    await wait_for(lambda: len(pairs) > 1 and relay.status == "live")
    assert len(recorded(diagnostics, "dial")) == 2


async def test_the_dial_report_names_the_endpoint_without_its_token_and_the_framing_on_a_timeout() -> None:
    dialed = DialReport()
    reporting = DIAL_REPORT.set(dialed)
    never: asyncio.Future[None] = asyncio.get_running_loop().create_future()
    pair = create_transport_pair()
    try:
        with pytest.raises(RelayError) as failure:
            await connect_relay_subscriber(
                URL,
                connect_timeout=0.05,
                create_transport=lambda _url, _protocols: ConnectingTransport(
                    transport=pair.client, ready=never, framing="websocket"
                ),
            )
    finally:
        DIAL_REPORT.reset(reporting)
    assert failure.value.code == "CONNECTION_TIMEOUT"
    assert dialed.endpoint is not None and endpoint_host(dialed.endpoint) == "relay.example:4443"
    assert dialed.framing == "websocket" and dialed.transport is None


# ---------------------------------------------------------------------------------------------- the frame writer


@dataclass(frozen=True)
class Frame:
    payload: bytes
    key: bool = True
    properties: Sequence[KeyValuePair] = ()
    discontinuity: bool = False
    timestamp_us: int | None = None


async def test_the_frame_writer_reports_demand_objects_groups_backlog_and_each_outcome_until_it_closes() -> None:
    diagnostics = create_diagnostics()
    track = FakeTrackWriter(demand=False)
    writer = FrameWriter(track, grouping="frame", diagnostics=diagnostics.scope("audio"))
    assert (await writer.write(Frame(b"\x01\x02"))).kind == "skipped"
    track.bind(True)
    assert (await writer.write(Frame(b"\x01\x02\x03"))).kind == "sent"
    assert diagnostics.snapshot()["audio.send"] == {
        "demand": True,
        "objects": 1,
        "bytes": 3,
        "groups": 1,
        "backlog": 0,
        "outcomes": {"sent": 1, "skipped": 1, "stale": 0, "dropped": 0, "interrupted": 0, "ended": 0},
        "slowWrites": 0,
        "keyframeRequests": 0,
        "inputGaps": 0,
        "longestInputGapMs": 0,
    }
    await writer.close()
    assert diagnostics.snapshot() == {}


async def test_the_frame_writer_counts_a_slow_write() -> None:
    diagnostics = create_diagnostics()
    block = asyncio.Event()
    writer = FrameWriter(FakeTrackWriter(block=block), grouping="frame", diagnostics=diagnostics)
    writing = asyncio.ensure_future(writer.write(Frame(b"\x01")))
    await asyncio.sleep(0.12)
    block.set()
    assert (await writing).kind == "sent"
    assert diagnostics.snapshot()["send"]["slowWrites"] == 1
    await writer.close()


async def test_the_frame_writer_reports_a_gap_in_the_media_timestamps_handed_to_it() -> None:
    diagnostics = create_diagnostics()
    writer = FrameWriter(FakeTrackWriter(), grouping="frame", diagnostics=diagnostics.scope("audio"))
    # 20 ms frames, then 800 ms of frames lost before the writer, then 20 ms frames again.
    for i in range(10):
        await writer.write(Frame(b"\x01\x02\x03", timestamp_us=i * 20_000))
    await writer.write(Frame(b"\x01\x02\x03"))
    for i in range(5):
        await writer.write(Frame(b"\x01\x02\x03", timestamp_us=980_000 + i * 20_000))
    # Without timestamp_us, the LOC Timestamp in the frame's properties, here in milliseconds.
    for ms in (1_060, 3_060):
        await writer.write(Frame(b"\x01", properties=(KeyValuePair(0x10, ms), KeyValuePair(0x08, 1_000))))
    assert brief(recorded(diagnostics), "ms") == [("audio", "input-gap", 800), ("audio", "input-gap", 2_000)]
    send = diagnostics.snapshot()["audio.send"]
    assert (send["objects"], send["bytes"], send["inputGaps"], send["longestInputGapMs"]) == (18, 50, 2, 2_000)
    await writer.close()


@pytest.mark.parametrize("timestamp_us", [10**400, -(10**400)], ids=["huge", "huge-negative"])
async def test_the_frame_writer_sends_a_frame_whose_timestamp_us_is_too_large_for_a_float(timestamp_us: int) -> None:
    diagnostics = create_diagnostics()
    writer = FrameWriter(FakeTrackWriter(), grouping="frame", diagnostics=diagnostics)

    async def at(ms: int) -> str:
        properties = (KeyValuePair(0x10, ms), KeyValuePair(0x08, 1_000))
        return (await writer.write(Frame(b"\x01", properties=properties, timestamp_us=timestamp_us))).kind

    # Gap counting never stops a frame: it falls back to the LOC Timestamp, as for a timestamp_us that is not finite.
    assert [await at(ms) for ms in range(0, 181, 20)] == ["sent"] * 10
    assert await at(980) == "sent"
    assert brief(recorded(diagnostics), "ms") == [(None, "input-gap", 800)]
    await writer.close()


async def test_the_frame_writer_measures_input_gaps_from_the_latest_media_time_so_b_frames_are_no_gap() -> None:
    diagnostics = create_diagnostics()
    writer = FrameWriter(FakeTrackWriter(), grouping="frame", diagnostics=diagnostics)

    async def at(ms: int) -> None:
        await writer.write(Frame(b"\x01", timestamp_us=ms * 1000))

    # 40 ms frames in order, then decode order: a P-frame 320 ms on, then its B-frames back to front.
    for ms in range(0, 361, 40):
        await at(ms)
    for p in (680, 1_000):
        await at(p)
        for b in range(p - 40, p - 320, -40):
            await at(b)
    # Measured from the last B-frame, the next P-frame would be 600 ms on: past eight usual intervals.
    assert recorded(diagnostics) == []
    # A real gap after B-frames still counts.
    await at(4_000)
    # A step back of over a second is a new timeline, followed from there.
    for ms in range(0, 121, 40):
        await at(ms)
    await at(2_120)
    assert brief(recorded(diagnostics), "ms") == [(None, "input-gap", 3_000), (None, "input-gap", 2_000)]
    await writer.close()


@pytest.mark.parametrize("grouping", ["frame", "keyframe"])
async def test_the_frame_writer_counts_no_input_gap_across_a_time_without_demand(grouping: Grouping) -> None:
    diagnostics = create_diagnostics()
    track = FakeTrackWriter()
    writer = FrameWriter(track, grouping=grouping, diagnostics=diagnostics.scope("video-hi"))

    async def at(ms: int) -> None:
        await writer.write(Frame(b"\x01", timestamp_us=ms * 1000))

    for ms in range(0, 401, 40):
        await at(ms)
    # Nobody wants the layer, so the encoder idles it; minutes later a viewer wants it again, before its next frame.
    track.bind(False)
    await asyncio.sleep(0.01)
    track.bind(True)
    await asyncio.sleep(0.01)
    for ms in range(729_316, 729_717, 40):
        await at(ms)
    # Frames handed over while nobody wants the track are not measured either, nor the jump to the next wanted one.
    track.bind(False)
    await asyncio.sleep(0.01)
    await at(731_000)
    await at(735_000)
    track.bind(True)
    await asyncio.sleep(0.01)
    await at(800_000)
    await at(800_040)
    assert recorded(diagnostics) == []
    # A jump while the track is wanted is still frames lost before the writer.
    await at(802_040)
    assert brief(recorded(diagnostics), "ms") == [("video-hi", "input-gap", 2_000)]
    send = diagnostics.snapshot()["video-hi.send"]
    assert (send["inputGaps"], send["longestInputGapMs"]) == (1, 2_000)
    await writer.close()


async def test_the_frame_writer_counts_each_time_it_asks_for_a_keyframe_after_its_start() -> None:
    diagnostics = create_diagnostics()
    track = FakeTrackWriter()
    asked: list[None] = []
    writer = FrameWriter(track, diagnostics=diagnostics, on_keyframe_needed=lambda: asked.append(None))
    await writer.write(Frame(b"\x01"))
    # A replacement relay subscription ends the open group: the new one needs a keyframe.
    track.bind(True)
    await asyncio.sleep(0.01)
    await writer.write(Frame(b"\x01"))
    track.bind(True)
    await asyncio.sleep(0.01)
    assert len(asked) == 2
    assert diagnostics.snapshot()["send"]["keyframeRequests"] == 2
    await writer.close()


# ---------------------------------------------------------------------------------------------- the frame reader


@dataclass
class Sequencer:
    """A sequencer that delivers nothing and keeps the counters a ``FrameSequencer`` does."""

    track_properties: Sequence[KeyValuePair] = ()
    stats: Any = field(default_factory=lambda: {"delivered": 0, "late": 3})

    def object(self, obj: MoqtObject) -> None:
        pass

    def group_ended(self, group_id: int) -> None:
        pass

    def group_reset(self, group_id: int) -> None:
        pass

    def restart(self) -> None:
        pass

    def poll(self, max_frames: int | None = None) -> Any:
        return type("Poll", (), {"frames": [], "wait_us": None})()


def obj(group: int, timestamp_us: int | None = None, size: int = 0) -> MoqtObject:
    properties = [] if timestamp_us is None else [KeyValuePair(0x10, timestamp_us)]
    return MoqtObject(group_id=group, subgroup_id=0, object_id=0, payload=bytes(size), properties=properties)


def test_the_frame_reader_counts_objects_reports_a_gap_and_shows_the_sequencers_stats(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = Clock(monkeypatch)
    diagnostics = create_diagnostics()
    reader = FrameReader(Sequencer(), diagnostics=diagnostics.scope("p2/audio"))
    handlers = reader.want_handlers()
    assert handlers.on_object is not None and handlers.on_restarted is not None
    for group in range(20):
        handlers.on_object(obj(group))
        clock.advance(20)
    clock.advance(400)
    handlers.on_object(obj(20))
    # A replaced subscription's silence is not a gap.
    handlers.on_restarted("connection", ("room",))
    clock.advance(2_000)
    handlers.on_object(obj(0))
    assert brief(recorded(diagnostics), "ms") == [("p2/audio", "arrival-gap", 420)]
    assert diagnostics.snapshot()["p2/audio.receive"] == {
        "objects": 22,
        "bytes": 0,
        "arrivalGaps": 1,
        "longestGapMs": 420,
        "reordered": 0,
        "longestReorderWaitMs": 0,
        "sinceObjectMs": 0,
        "sequencer": {"delivered": 0, "late": 3},
    }
    clock.advance(1_500)
    assert diagnostics.snapshot()["p2/audio.receive"]["sinceObjectMs"] == 1_500
    reader.close()
    assert diagnostics.snapshot() == {}


def test_the_frame_reader_names_what_it_reads_from_a_wants_acceptance_and_again_after_a_move() -> None:
    diagnostics = create_diagnostics()
    seen: list[object] = []
    reader = FrameReader(Sequencer(), diagnostics=diagnostics)
    handlers = reader.want_handlers(on_subscribed=lambda _info, ns, track: seen.append((ns, track)))
    assert handlers.on_subscribed is not None and handlers.on_switched is not None
    assert "track" not in diagnostics.snapshot()["receive"]
    accepted = SubscribeOk(track_alias=0)
    # As a want calls it: with the track, which a two-argument callback would not be given.
    target = ("rooms", "r1", "p", "p2", "g1")
    handlers.on_subscribed(accepted, target, "video")  # ty: ignore[too-many-positional-arguments]
    receive = diagnostics.snapshot()["receive"]
    assert (receive["namespace"], receive["track"]) == ("rooms/r1/p/p2/g1", "video")
    # The application's own callback gets the track too, since it takes one.
    assert seen == [(("rooms", "r1", "p", "p2", "g1"), "video")]
    handlers.on_switched(
        WantSwitchedInfo(
            from_namespace=("rooms", "r1", "p", "p2", "g1"),
            from_track="video",
            to_namespace=("rooms", "r1", "p", "p2", "g2"),
            to_track="video-low",
            subscribed=accepted,
        )
    )
    receive = diagnostics.snapshot()["receive"]
    assert (receive["namespace"], receive["track"]) == ("rooms/r1/p/p2/g2", "video-low")
    reader.close()


def test_the_frame_reader_allows_a_slow_track_its_own_interval(monkeypatch: pytest.MonkeyPatch) -> None:
    clock = Clock(monkeypatch)
    diagnostics = create_diagnostics()
    handlers = FrameReader(Sequencer(), diagnostics=diagnostics).subscription_handlers()
    assert handlers.on_object is not None
    for group in range(30):
        handlers.on_object(obj(group))
        clock.advance(200)
    clock.advance(1_000)
    handlers.on_object(obj(30))
    assert recorded(diagnostics) == []


def test_the_frame_reader_counts_objects_that_arrive_after_a_later_one_and_the_longest_wait(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = Clock(monkeypatch)
    diagnostics = create_diagnostics()
    handlers = FrameReader(Sequencer(stats=None), diagnostics=diagnostics).want_handlers()
    assert handlers.on_object is not None and handlers.on_switched is not None
    for group in (0, 1, 3, 4):
        handlers.on_object(obj(group, group * 20_000, 10))
        clock.advance(20)
    # Group 2 arrives 40 ms after group 3 overtook it.
    handlers.on_object(obj(2, 40_000, 10))
    receive = diagnostics.snapshot()["receive"]
    assert (receive["objects"], receive["bytes"], receive["reordered"], receive["longestReorderWaitMs"]) == (
        5,
        50,
        1,
        40,
    )
    assert "sequencer" not in receive


def test_the_frame_reader_reports_the_spread_of_arrival_delays_over_the_last_five_seconds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = Clock(monkeypatch, start=0)
    diagnostics = create_diagnostics()
    handlers = FrameReader(Sequencer(), diagnostics=diagnostics).subscription_handlers()
    assert handlers.on_object is not None
    # A clock 10 s ahead of the publisher's: only the spread counts. Eighteen on time, then 80 and 120 ms late.
    late = {18: 80, 19: 120}
    for i in range(20):
        clock.now = 10_000 + i * 20 + late.get(i, 0)
        handlers.on_object(obj(i, i * 20_000))
    assert diagnostics.snapshot()["receive"]["delaySpreadMs"] == {"p50": 0, "p95": 80, "max": 120}
    clock.advance(5_100)
    assert "delaySpreadMs" not in diagnostics.snapshot()["receive"]


def test_the_delay_spread_reorder_count_and_input_gaps_hold_their_rules() -> None:
    spread = DelaySpread()
    assert spread.read(0) is None
    count = ReorderCount()
    count.arrived(5, 0, 0)
    count.arrived(5, 0, 1)
    assert count.reordered == 0
    gaps = InputGaps()
    assert [gaps.frame(ms) for ms in (0, 20, 40, 60, 80)] == [None] * 5
    assert gaps.frame(1_000) == 920 and gaps.gaps == 1
