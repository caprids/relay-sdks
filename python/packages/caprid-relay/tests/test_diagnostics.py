"""Client diagnostics: the recorder, ``publish_diagnostics`` and ``follow_diagnostics``.

Mirrors ``ts/tests/diagnostics.test.ts``; the cases under "spec/vectors/diagnostics.json" run in both SDKs, so the
wire cannot drift between them.
"""

from __future__ import annotations

import asyncio
import json
import math
import platform
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from importlib import metadata
from pathlib import Path
from typing import Any

import pytest
from core_helpers.waiting import wait_for
from relay_helpers.fake_track_writer import FakeTrackWriter
from relay_helpers.supervision_fakes import FakeSession, until

from caprid_relay import (
    CancellationToken,
    KeyValuePair,
    MessageParameters,
    MoqtObject,
    SupervisionBackoff,
    WantHandlers,
)
from caprid_relay import diagnostics as diagnostics_module
from caprid_relay.diagnostics import (
    DIAGNOSTICS_TRACKS,
    DiagnosticEvent,
    Diagnostics,
    DiagnosticsApp,
    DiagnosticsStatsObject,
    FollowDiagnosticsHandlers,
    create_diagnostics,
    follow_diagnostics,
    publish_diagnostics,
)
from caprid_relay.supervised_relay import _supervise_relay

REPO = Path(__file__).resolve().parents[4]
VECTORS = json.loads((REPO / "spec" / "vectors" / "diagnostics.json").read_text())
FAST = SupervisionBackoff(initial_delay=0, max_delay=0)


@pytest.fixture
async def cleanup() -> AsyncIterator[list[Callable[[], object]]]:
    closers: list[Callable[[], object]] = []
    yield closers
    for close in closers:
        result = close()
        if isinstance(result, Awaitable):
            await result


class FakePublisher:
    """A publisher whose tracks are fake track writers, by name, with the properties they were registered with."""

    def __init__(self, *, demand: bool = True, block: asyncio.Event | None = None) -> None:
        self.demand = demand
        self.block = block
        self.tracks: dict[str, FakeTrackWriter] = {}
        self.registered: dict[str, list[KeyValuePair]] = {}

    def register_track(self, track: str, *, track_properties: Sequence[KeyValuePair] | None = None) -> FakeTrackWriter:
        writer = FakeTrackWriter(demand=self.demand, block=self.block)
        self.tracks[track] = writer
        self.registered[track] = list(track_properties or [])
        return writer

    def sent(self, track: str) -> list[Any]:
        """The objects of every group the writer finished, decoded."""
        groups = self.tracks[track].groups
        return [json.loads(payload) for group in groups if group.finished for payload in group.payloads]


class FakeSubscriber:
    """A subscriber that records wants and lets a test deliver objects to them."""

    def __init__(self) -> None:
        self.wants: dict[str, dict[str, Any]] = {}

    def want(
        self,
        key: str,
        namespace: Sequence[str],
        track: str,
        handlers: WantHandlers | None = None,
        *,
        parameters: MessageParameters | None = None,
        generations: bool = False,
    ) -> None:
        self.wants[key] = {
            "namespace": tuple(namespace),
            "track": track,
            "handlers": handlers,
            "parameters": parameters,
            "generations": generations,
        }

    def unwant(self, key: str) -> None:
        self.wants.pop(key, None)

    def deliver(self, key: str, body: object) -> None:
        payload = body.encode() if isinstance(body, str) else json.dumps(body).encode()
        handlers = self.wants[key]["handlers"]
        assert handlers.on_object is not None
        handlers.on_object(MoqtObject(group_id=0, subgroup_id=0, object_id=0, payload=payload))


def clock(monkeypatch: pytest.MonkeyPatch, start: int) -> Callable[[int], None]:
    """Pin the recorder's wall clock; returns the function that moves it."""
    now = [start]
    monkeypatch.setattr(diagnostics_module, "_now_ms", lambda: now[0])

    def set_to(value: int) -> None:
        now[0] = value

    return set_to


# ---------------------------------------------------------------------------------------------- the recorder


def test_numbers_events_from_0_stamps_them_and_keeps_the_recorders_own_fields(monkeypatch: pytest.MonkeyPatch) -> None:
    set_time = clock(monkeypatch, 1_000)
    diagnostics = create_diagnostics()
    [start] = diagnostics.events()
    first = diagnostics.event("link", {"link": "publisher", "status": "live"})
    set_time(1_500)
    second = diagnostics.event("app.joined", {"t": 0, "seq": 99, "kind": "forged", "who": "p1"})
    assert start["t"] == 1_000 and start["seq"] == 0 and start["kind"] == "start"
    assert first == {"t": 1_000, "seq": 1, "kind": "link", "link": "publisher", "status": "live"}
    assert second == {"t": 1_500, "seq": 2, "kind": "app.joined", "who": "p1"}
    assert diagnostics.events() == [start, first, second]
    assert diagnostics.events(2) == [second]
    # An int too large for a float is still a number to compare, not an OverflowError.
    assert diagnostics.events(10**400) == []
    assert diagnostics.events(-(10**400)) == [start, first, second]
    assert len(diagnostics.instance) == 12 and diagnostics.instance.isalnum()


def test_holds_at_most_keep_events_and_nothing_older_than_keep(monkeypatch: pytest.MonkeyPatch) -> None:
    set_time = clock(monkeypatch, 0)
    diagnostics = create_diagnostics(keep=1.0, keep_events=3)
    for _ in range(5):
        diagnostics.event("tick")
    assert [event["seq"] for event in diagnostics.events()] == [0, 3, 4, 5]
    set_time(1_500)
    diagnostics.event("late")
    # The start event is held for the recorder's life, outside both bounds.
    assert [event["seq"] for event in diagnostics.events()] == [0, 6]


def test_tells_listeners_survives_one_that_raises_and_stops_one_that_unlistens(
    caplog: pytest.LogCaptureFixture,
) -> None:
    diagnostics = create_diagnostics()
    heard: list[str] = []

    def broken(event: DiagnosticEvent) -> None:
        raise RuntimeError("listener")

    diagnostics.listen(broken)
    stop = diagnostics.listen(lambda event: heard.append(event["kind"]))
    diagnostics.event("a")
    stop()
    diagnostics.event("b")
    assert heard == ["a"]
    assert "listener raised" in caplog.text


def test_snapshots_every_section_a_replaced_section_stays_a_raising_one_reads_its_error() -> None:
    diagnostics = create_diagnostics()
    remove_old = diagnostics.section("counter", lambda: {"n": 1})
    diagnostics.section("counter", lambda: {"n": 2})
    remove_old()

    def broken() -> object:
        raise RuntimeError("boom")

    diagnostics.section("broken", broken)
    assert diagnostics.snapshot() == {"counter": {"n": 2}, "broken": {"error": "boom"}}


def test_scopes_events_and_sections_under_a_name_sharing_one_sequence_and_one_snapshot() -> None:
    diagnostics = create_diagnostics()
    audio = diagnostics.scope("p2").scope("audio")
    event = audio.event("arrival-gap", {"ms": 300, "source": "forged"})
    remove = audio.section("receive", lambda: {"objects": 3})
    assert event["source"] == "p2/audio" and event["seq"] == 1
    assert audio.instance == diagnostics.instance
    assert diagnostics.snapshot() == {"p2/audio.receive": {"objects": 3}}
    assert diagnostics.events()[-1] is event
    remove()
    assert audio.snapshot() == {}
    # The recorder itself keeps a source an application gives.
    assert diagnostics.event("app.x", {"source": "mine"})["source"] == "mine"


def test_checks_its_arguments() -> None:
    with pytest.raises(ValueError):
        create_diagnostics(keep=0)
    with pytest.raises(TypeError):
        create_diagnostics(keep="1")  # ty: ignore[invalid-argument-type]
    # NaN, infinity and an int too large for a float are out of range, not an OverflowError.
    for keep in (math.nan, math.inf, 10**400, -(10**400)):
        with pytest.raises(ValueError):
            create_diagnostics(keep=keep)
    with pytest.raises(ValueError):
        create_diagnostics(keep_events=0)
    with pytest.raises(TypeError):
        create_diagnostics(keep_events=True)
    diagnostics = create_diagnostics()
    with pytest.raises(ValueError):
        diagnostics.event("")
    with pytest.raises(TypeError):
        diagnostics.event("x", [("a", 1)])  # ty: ignore[invalid-argument-type]
    with pytest.raises(TypeError):
        diagnostics.section("x", 1)  # ty: ignore[invalid-argument-type]
    with pytest.raises(ValueError):
        diagnostics.scope("")
    with pytest.raises(TypeError):
        diagnostics.listen(None)  # ty: ignore[invalid-argument-type]
    with pytest.raises(TypeError):
        diagnostics.events("0")  # ty: ignore[invalid-argument-type]


def test_the_start_event_names_the_sdk_the_app_and_its_build_and_the_interpreter() -> None:
    [start] = create_diagnostics(app=DiagnosticsApp("huddle", "abc123")).events()
    assert start == {
        "t": start["t"],
        "seq": 0,
        "kind": "start",
        "sdk": metadata.version("caprid-relay"),
        "app": "huddle",
        "build": "abc123",
        "python": platform.python_version(),
        "implementation": platform.python_implementation(),
        "platform": platform.platform(terse=True),
    }
    [bare] = create_diagnostics().events()
    assert "app" not in bare and "build" not in bare


def test_the_start_event_is_held_for_the_recorders_life_and_its_app_checked() -> None:
    diagnostics = create_diagnostics(keep_events=1)
    for _ in range(3):
        diagnostics.event("tick")
    assert [event["kind"] for event in diagnostics.events()] == ["start", "tick"]
    # A later `start` is an ordinary event.
    diagnostics.event("start")
    assert [event["seq"] for event in diagnostics.events()] == [0, 4]
    with pytest.raises(ValueError):
        create_diagnostics(app=DiagnosticsApp(""))
    with pytest.raises(TypeError):
        create_diagnostics(app=DiagnosticsApp("huddle", 7))  # ty: ignore[invalid-argument-type]
    with pytest.raises(TypeError):
        create_diagnostics(app={"name": "huddle"})  # ty: ignore[invalid-argument-type]


# ---------------------------------------------------------------------------------------------- publishing


def kinds(bodies: list[Any]) -> list[tuple[bool, list[str]]]:
    return [(body.get("backlog", False), [event["kind"] for event in body["events"]]) for body in bodies]


async def test_sends_nothing_without_demand_then_the_held_events_first_and_each_new_event_live() -> None:
    publisher = FakePublisher(demand=False)
    diagnostics = create_diagnostics()
    diagnostics.event("before")
    publication = publish_diagnostics(diagnostics, publisher)
    events = publisher.tracks[DIAGNOSTICS_TRACKS.events]
    diagnostics.event("unwatched")
    await asyncio.sleep(0.01)
    assert events.groups == []

    events.bind(True)
    await wait_for(lambda: len(events.groups) == 1)
    diagnostics.event("live", {"n": 1})
    await wait_for(lambda: len(events.groups) == 2)
    sent = publisher.sent(DIAGNOSTICS_TRACKS.events)
    assert kinds(sent) == [(True, ["start", "before", "unwatched"]), (False, ["live"])]
    assert all(body["instance"] == diagnostics.instance for body in sent)
    await publication.close()


async def test_replays_again_for_a_replacement_relay_subscription_in_chunks_of_200() -> None:
    publisher = FakePublisher()
    diagnostics = create_diagnostics()
    for _ in range(250):
        diagnostics.event("tick")
    publication = publish_diagnostics(diagnostics, publisher)
    events = publisher.tracks[DIAGNOSTICS_TRACKS.events]
    await wait_for(lambda: len(events.groups) == 2)
    events.bind(True)
    await wait_for(lambda: len(events.groups) == 4)
    assert [len(body["events"]) for body in publisher.sent(DIAGNOSTICS_TRACKS.events)] == [200, 51, 200, 51]
    await publication.close()


async def test_holds_back_an_event_recorded_as_demand_arrives_so_the_replay_carries_it_first() -> None:
    publisher = FakePublisher(demand=False)
    diagnostics = create_diagnostics()
    diagnostics.event("before")
    publication = publish_diagnostics(diagnostics, publisher)
    events = publisher.tracks[DIAGNOSTICS_TRACKS.events]
    await asyncio.sleep(0)
    events.bind(True)
    # Before the publisher has seen the new demand: the track already has it, the replay has not gone out.
    diagnostics.event("racing")
    await wait_for(lambda: len(events.groups) == 1)
    diagnostics.event("after")
    await wait_for(lambda: len(events.groups) == 2)
    assert kinds(publisher.sent(DIAGNOSTICS_TRACKS.events)) == [
        (True, ["start", "before", "racing"]),
        (False, ["after"]),
    ]
    await publication.close()


async def test_replays_a_large_hold_in_at_most_32_objects_starting_from_the_oldest_event() -> None:
    publisher = FakePublisher()
    diagnostics = create_diagnostics(keep_events=20_000)
    for _ in range(20_000):
        diagnostics.event("tick")
    publication = publish_diagnostics(diagnostics, publisher)
    events = publisher.tracks[DIAGNOSTICS_TRACKS.events]
    await wait_for(lambda: sum(len(body["events"]) for body in publisher.sent(DIAGNOSTICS_TRACKS.events)) == 20_001)
    sent = publisher.sent(DIAGNOSTICS_TRACKS.events)
    assert len(sent) <= 32
    assert sent[0]["events"][0]["kind"] == "start"
    assert sent[0]["events"][1]["seq"] == 1
    assert len(events.groups) == len(sent)
    await publication.close()


async def test_sends_a_snapshot_of_every_section_each_interval_while_diag_stats_has_demand(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock(monkeypatch, 5_000)
    publisher = FakePublisher()
    diagnostics = create_diagnostics()
    n = 0

    def counter() -> dict[str, int]:
        nonlocal n
        n += 1
        return {"n": n}

    diagnostics.section("counter", counter)
    publication = publish_diagnostics(diagnostics, publisher, stats_interval=0.02)
    stats = publisher.tracks[DIAGNOSTICS_TRACKS.stats]
    await wait_for(lambda: len(stats.groups) >= 2)
    stats.bind(False)
    count = len(stats.groups)
    await asyncio.sleep(0.08)
    assert len(stats.groups) == count
    sent = publisher.sent(DIAGNOSTICS_TRACKS.stats)
    assert sent[:2] == [
        {"instance": diagnostics.instance, "t": 5_000, "stats": {"counter": {"n": 1}}},
        {"instance": diagnostics.instance, "t": 5_000, "stats": {"counter": {"n": 2}}},
    ]
    await publication.close()


async def test_stops_on_close_no_more_objects_and_both_tracks_closed() -> None:
    publisher = FakePublisher()
    diagnostics = create_diagnostics()
    publication = publish_diagnostics(diagnostics, publisher)
    events = publisher.tracks[DIAGNOSTICS_TRACKS.events]
    await wait_for(lambda: len(events.groups) == 1)
    await publication.close()
    await publication.close()
    diagnostics.event("after")
    await asyncio.sleep(0.01)
    assert len(events.groups) == 1
    assert events.closed and publisher.tracks[DIAGNOSTICS_TRACKS.stats].closed


async def test_registers_both_tracks_behind_media_and_gives_stats_a_delivery_timeout_of_two_intervals() -> None:
    publisher = FakePublisher()
    publication = publish_diagnostics(create_diagnostics(), publisher)
    assert publisher.registered[DIAGNOSTICS_TRACKS.events] == [KeyValuePair(0x0E, 224)]
    assert publisher.registered[DIAGNOSTICS_TRACKS.stats] == [KeyValuePair(0x0E, 240), KeyValuePair(0x02, 2_000)]
    await publication.close()

    custom = FakePublisher()
    other = publish_diagnostics(
        create_diagnostics(), custom, stats_interval=5.0, events_priority=128, stats_priority=255
    )
    assert custom.registered[DIAGNOSTICS_TRACKS.events] == [KeyValuePair(0x0E, 128)]
    assert custom.registered[DIAGNOSTICS_TRACKS.stats] == [KeyValuePair(0x0E, 255), KeyValuePair(0x02, 10_000)]
    await other.close()


@pytest.mark.parametrize(
    ("options", "error"),
    [
        ({"events_priority": 256}, ValueError),
        ({"stats_priority": -1}, ValueError),
        ({"stats_priority": 1.5}, TypeError),
        ({"events_priority": "1"}, TypeError),
        ({"events_priority": True}, TypeError),
        ({"stats_interval": 0}, ValueError),
        ({"stats_interval": "1"}, TypeError),
    ],
)
async def test_checks_its_options(options: dict[str, Any], error: type[Exception]) -> None:
    with pytest.raises(error):
        publish_diagnostics(create_diagnostics(), FakePublisher(), **options)


async def test_refuses_a_recorder_it_did_not_make() -> None:
    with pytest.raises(TypeError):
        publish_diagnostics(object(), FakePublisher())  # ty: ignore[invalid-argument-type]


async def test_drops_a_snapshot_the_transport_has_not_taken_within_two_intervals_and_sends_the_next() -> None:
    block = asyncio.Event()
    publisher = FakePublisher(block=block)
    diagnostics = create_diagnostics()
    n = 0

    def counter() -> dict[str, int]:
        nonlocal n
        n += 1
        return {"n": n}

    diagnostics.section("counter", counter)
    publication = publish_diagnostics(diagnostics, publisher, stats_interval=0.02)
    stats = publisher.tracks[DIAGNOSTICS_TRACKS.stats]
    # Snapshot 1 waits for its stream; only the newest snapshot waits behind it, and each is judged by its own age.
    await wait_for(lambda: stats.blocked.is_set())
    await asyncio.sleep(0.15)
    block.set()
    await wait_for(lambda: len(publisher.sent(DIAGNOSTICS_TRACKS.stats)) >= 1)
    sent = [body["stats"]["counter"]["n"] for body in publisher.sent(DIAGNOSTICS_TRACKS.stats)]
    assert 1 not in sent
    assert len(stats.groups[0].aborts) == 1, "the stale first snapshot's group was reset"
    await publication.close()


async def test_replaces_an_event_or_a_section_json_cannot_encode_and_keeps_publishing() -> None:
    publisher = FakePublisher()
    diagnostics = create_diagnostics()
    diagnostics.section("good", lambda: {"n": 1})
    diagnostics.section("bad", lambda: {"n": {1, 2}})
    diagnostics.section("odd", lambda: {"n": math.nan, "m": (1, 2)})
    publication = publish_diagnostics(diagnostics, publisher, stats_interval=0.01)
    events = publisher.tracks[DIAGNOSTICS_TRACKS.events]
    await wait_for(lambda: len(events.groups) == 1)
    cycle: list[object] = []
    cycle.append(cycle)
    diagnostics.event("app.bad", {"n": object()})
    diagnostics.event("app.cycle", {"n": cycle})
    diagnostics.event("app.good", {"n": 2})
    await wait_for(lambda: len(events.groups) == 4)
    sent = [event for body in publisher.sent(DIAGNOSTICS_TRACKS.events) for event in body["events"]]
    assert [{key: event.get(key) for key in ("seq", "kind", "error", "n")} for event in sent] == [
        {"seq": 0, "kind": "start", "error": None, "n": None},
        {"seq": 1, "kind": "app.bad", "error": "not encodable as JSON", "n": None},
        {"seq": 2, "kind": "app.cycle", "error": "not encodable as JSON", "n": None},
        {"seq": 3, "kind": "app.good", "error": None, "n": 2},
    ]
    await wait_for(lambda: len(publisher.sent(DIAGNOSTICS_TRACKS.stats)) > 0)
    [snapshot, *_] = publisher.sent(DIAGNOSTICS_TRACKS.stats)
    # A float JSON has no number for reads null, as JSON.stringify writes it.
    assert snapshot["stats"] == {
        "good": {"n": 1},
        "bad": {"error": "not encodable as JSON"},
        "odd": {"n": None, "m": [1, 2]},
    }
    await publication.close()


async def test_drops_a_source_json_cannot_encode_from_the_stand_in_and_keeps_replaying() -> None:
    publisher = FakePublisher()
    diagnostics = create_diagnostics()
    # The root recorder keeps a `source` the application gives, whatever its type.
    diagnostics.event("app.bad", {"source": object()})
    publication = publish_diagnostics(diagnostics, publisher)
    events = publisher.tracks[DIAGNOSTICS_TRACKS.events]
    await wait_for(lambda: len(events.groups) == 1)
    diagnostics.event("app.bad", {"source": {1, 2}, "n": 1})
    diagnostics.event("app.good")
    await wait_for(lambda: len(events.groups) == 3)
    events.bind(True)
    await wait_for(lambda: len(events.groups) == 4)
    sent = [body["events"] for body in publisher.sent(DIAGNOSTICS_TRACKS.events)]
    stand_in = {"kind": "app.bad", "error": "not encodable as JSON"}
    assert [{key: event[key] for key in ("kind", "error") if key in event} for event in sent[0]][1] == stand_in
    assert "source" not in sent[1][0] and sent[1][0]["error"] == "not encodable as JSON"
    assert sent[2][0]["kind"] == "app.good"
    # The replay for the replacement subscription carries all four.
    assert [event["seq"] for event in sent[3]] == [0, 1, 2, 3]
    await publication.close()


# ---------------------------------------------------------------------------------------------- following


def tick(seq: int, kind: str = "tick") -> DiagnosticEvent:
    return {"t": 1_000 + seq, "seq": seq, "kind": kind}


def test_wants_both_tracks_under_the_key_following_generations_with_the_events_parameters() -> None:
    subscriber = FakeSubscriber()
    parameters = MessageParameters(subscriber_priority=200)
    follow_diagnostics(
        subscriber, ["room", "p1"], FollowDiagnosticsHandlers(), generations=True, events_parameters=parameters
    )
    assert list(subscriber.wants) == ["room/p1/diag.events", "room/p1/diag.stats"]
    events, stats = subscriber.wants["room/p1/diag.events"], subscriber.wants["room/p1/diag.stats"]
    assert (events["namespace"], events["track"], events["generations"], events["parameters"]) == (
        ("room", "p1"),
        "diag.events",
        True,
        parameters,
    )
    assert (stats["namespace"], stats["track"], stats["generations"], stats["parameters"]) == (
        ("room", "p1"),
        "diag.stats",
        True,
        None,
    )


def test_delivers_each_event_once_per_recorder_across_replays_and_skips_what_does_not_parse() -> None:
    subscriber = FakeSubscriber()
    delivered: list[tuple[str, bool, list[int]]] = []
    follow_diagnostics(
        subscriber,
        ["p1"],
        FollowDiagnosticsHandlers(
            on_events=lambda events, instance, backlog: delivered.append(
                (instance, backlog, [event["seq"] for event in events])
            )
        ),
        key="p1",
    )
    subscriber.deliver("p1/diag.events", {"instance": "a", "events": [tick(2)]})
    subscriber.deliver("p1/diag.events", {"instance": "a", "backlog": True, "events": [tick(0), tick(1), tick(2)]})
    subscriber.deliver("p1/diag.events", {"instance": "a", "events": [tick(2)]})
    subscriber.deliver("p1/diag.events", {"instance": "b", "events": [tick(0)]})
    subscriber.deliver("p1/diag.events", "not json")
    subscriber.deliver("p1/diag.events", {"instance": "a", "events": [{"seq": "x"}]})
    assert delivered == [("a", False, [2]), ("a", True, [0, 1]), ("b", False, [0])]


def test_delivers_stats_objects_and_unwants_both_tracks_when_unfollowed() -> None:
    subscriber = FakeSubscriber()
    stats: list[DiagnosticsStatsObject] = []
    errors: list[BaseException] = []
    unfollow = follow_diagnostics(
        subscriber, ["p1"], FollowDiagnosticsHandlers(on_stats=stats.append, on_error=errors.append)
    )
    body = {"instance": "a", "t": 7, "stats": {"send": {"objects": 1}}}
    subscriber.deliver("p1/diag.stats", body)
    subscriber.deliver("p1/diag.stats", {"instance": "a"})
    assert stats == [body]
    failure = RuntimeError("refused")
    subscriber.wants["p1/diag.events"]["handlers"].on_error(failure)
    assert errors == [failure]
    unfollow()
    assert subscriber.wants == {}


def test_skips_json_nested_too_deeply_to_parse() -> None:
    subscriber = FakeSubscriber()
    got: list[object] = []
    follow_diagnostics(
        subscriber,
        ["p1"],
        FollowDiagnosticsHandlers(on_events=lambda events, *_: got.append(events), on_stats=got.append),
    )
    deep = "[" * 100_000 + "]" * 100_000
    subscriber.deliver("p1/diag.events", deep)
    subscriber.deliver("p1/diag.stats", deep)
    assert got == []


def test_forgets_the_oldest_half_of_what_it_delivered_past_20000_sequence_numbers() -> None:
    subscriber = FakeSubscriber()
    delivered: list[int] = []
    follow_diagnostics(
        subscriber,
        ["p1"],
        FollowDiagnosticsHandlers(on_events=lambda events, *_: delivered.extend(event["seq"] for event in events)),
    )
    subscriber.deliver("p1/diag.events", {"instance": "a", "events": [tick(seq) for seq in range(20_001)]})
    subscriber.deliver("p1/diag.events", {"instance": "a", "events": [tick(0), tick(20_000)]})
    assert delivered[20_001:] == [0]


def test_checks_its_arguments_when_following() -> None:
    with pytest.raises(TypeError):
        follow_diagnostics(FakeSubscriber(), ["p1"], {})  # ty: ignore[invalid-argument-type]
    with pytest.raises(TypeError):
        follow_diagnostics(FakeSubscriber(), "p1", FollowDiagnosticsHandlers())  # ty: ignore[invalid-argument-type]
    with pytest.raises(TypeError):
        follow_diagnostics(FakeSubscriber(), ["p1"], FollowDiagnosticsHandlers(), key=7)  # ty: ignore[invalid-argument-type]


async def test_reads_what_publish_diagnostics_writes() -> None:
    publisher = FakePublisher()
    diagnostics = create_diagnostics()
    diagnostics.event("link", {"link": "subscriber", "status": "live"})
    publication = publish_diagnostics(diagnostics, publisher)
    events = publisher.tracks[DIAGNOSTICS_TRACKS.events]
    await wait_for(lambda: len(events.groups) == 1)
    diagnostics.event("want", {"want": "p2/audio", "what": "subscribed"})
    await wait_for(lambda: len(events.groups) == 2)
    subscriber = FakeSubscriber()
    seen: list[str] = []
    follow_diagnostics(
        subscriber,
        ["p1"],
        FollowDiagnosticsHandlers(on_events=lambda got, *_: seen.extend(event["kind"] for event in got)),
    )
    for group in events.groups:
        for payload in group.payloads:
            subscriber.deliver("p1/diag.events", payload.decode())
    assert seen == ["start", "link", "want"]
    await publication.close()


async def test_publishes_on_a_supervised_relays_publication_and_follows_on_another_supervised_relay(
    cleanup: list[Callable[[], object]],
) -> None:
    async def relay() -> tuple[Any, list[FakeSession]]:
        connections: list[FakeSession] = []

        async def connect(_attempt: CancellationToken) -> Any:
            session = FakeSession()
            connections.append(session)
            return session

        supervised = await _supervise_relay(connect, reconnect=FAST)
        cleanup.append(supervised.close)
        return supervised, connections

    (alice, alice_connections), (bob, bob_connections) = await relay(), await relay()
    diagnostics = create_diagnostics(app=DiagnosticsApp("huddle", "test"))
    diagnostics.event("link", {"link": "relay", "status": "live"})
    diag_path = ("diag", "huddle", "r1", "c7k2")
    publication = publish_diagnostics(diagnostics, alice.publish(diag_path))
    cleanup.insert(0, publication.close)
    generation = alice.generation
    served = alice_connections[0].publications[f"{'/'.join(diag_path)}/{generation}"]
    # Only the two diag tracks are published: no media.
    assert list(served.tracks) == [DIAGNOSTICS_TRACKS.events, DIAGNOSTICS_TRACKS.stats]
    events_track = served.tracks[DIAGNOSTICS_TRACKS.events]
    events_track.set_demand(True)
    await until(lambda: len(events_track.groups) == 1, "the replay")
    diagnostics.event("want", {"want": "p/bob/audio", "what": "subscribed"})
    await until(lambda: len(events_track.groups) == 2, "the live event")

    seen: list[DiagnosticEvent] = []
    unfollow = follow_diagnostics(
        bob, diag_path, FollowDiagnosticsHandlers(on_events=lambda got, *_: seen.extend(got)), generations=True
    )
    # generations=True discovers the newest generation under the root before it subscribes.
    await until(lambda: len(bob_connections[0].discoveries) > 0, "discovery")
    for discovery in bob_connections[0].discoveries:
        discovery.push("announced", (*diag_path, generation))
    await until(lambda: len(bob_connections[0].subscriptions) == 2, "both tracks wanted")
    [subscription] = [sub for sub in bob_connections[0].subscriptions if sub.track == DIAGNOSTICS_TRACKS.events]
    assert subscription.namespace == (*diag_path, generation)
    subscription.accept()
    # What alice wrote, twice, as a replacement subscription's replay would bring it: each event arrives once.
    payloads = [object_ for group in events_track.groups for object_ in group.objects]
    on_object = subscription.handlers.on_object
    assert on_object is not None
    for group_id, payload in enumerate([*payloads, *payloads]):
        on_object(MoqtObject(group_id=group_id, subgroup_id=0, object_id=0, payload=payload))
    assert [event["kind"] for event in seen] == ["start", "link", "want"]
    assert seen[0]["app"] == "huddle" and seen[0]["build"] == "test"
    unfollow()


# ---------------------------------------------------------------------------------------------- the shared vectors


def native(value: object) -> object:
    """A vector's "$unencodable" placeholder, as a value Python's JSON refuses."""
    if value == "$unencodable":
        return object()
    if isinstance(value, dict):
        return {name: native(item) for name, item in value.items()}
    return value


async def test_vector_names_the_tracks_and_gives_them_their_properties() -> None:
    assert DIAGNOSTICS_TRACKS._asdict() == VECTORS["tracks"]
    publisher = FakePublisher()
    publication = publish_diagnostics(create_diagnostics(), publisher)
    for track, properties in VECTORS["trackProperties"].items():
        assert publisher.registered[track] == [KeyValuePair(item["type"], item["value"]) for item in properties]
    await publication.close()


@pytest.mark.parametrize("case", VECTORS["replay"]["cases"], ids=lambda case: f"{case['held']} held")
async def test_vector_replays_what_is_held_in_objects_of_200_or_more(case: dict[str, Any]) -> None:
    publisher = FakePublisher()
    diagnostics = create_diagnostics(keep_events=case["held"])
    for _ in range(case["held"] - 1):
        diagnostics.event("tick")
    publication = publish_diagnostics(diagnostics, publisher)
    events = publisher.tracks[DIAGNOSTICS_TRACKS.events]
    await wait_for(lambda: len(events.groups) >= len(case["objects"]))
    await asyncio.sleep(0.01)
    sent = publisher.sent(DIAGNOSTICS_TRACKS.events)
    assert [len(body["events"]) for body in sent] == case["objects"]
    assert all(body["backlog"] is True for body in sent)
    await publication.close()


def test_vector_starts_with_the_fields_its_runtime_gives_and_the_app() -> None:
    app = VECTORS["start"]["app"]
    [start] = create_diagnostics(app=DiagnosticsApp(app["name"], app["build"])).events()
    own = sorted(name for name in start if name not in ("t", "seq", "kind", "app", "build"))
    assert own == sorted(VECTORS["start"]["python"])
    assert (start["seq"], start["kind"], start["app"], start["build"]) == (0, "start", app["name"], app["build"])
    example = json.loads(VECTORS["start"]["pythonEvent"])
    assert sorted(set(example) - {"t", "seq", "kind", "app", "build"}) == sorted(VECTORS["start"]["python"])


async def test_vector_stands_an_error_in_for_an_event_or_a_section_json_cannot_encode() -> None:
    vector = VECTORS["unencodable"]
    publisher = FakePublisher()
    diagnostics = create_diagnostics()
    for name, value in vector["sections"].items():
        diagnostics.section(name, lambda value=value: native(value))
    publication = publish_diagnostics(diagnostics, publisher, stats_interval=0.01)
    events = publisher.tracks[DIAGNOSTICS_TRACKS.events]
    await wait_for(lambda: len(events.groups) == 1)
    fields = native(vector["event"]["fields"])
    assert isinstance(fields, dict)
    diagnostics.scope(vector["event"]["scope"]).event(vector["event"]["kind"], fields)
    root_fields = native(vector["rootEvent"]["fields"])
    assert isinstance(root_fields, dict)
    diagnostics.event(vector["rootEvent"]["kind"], root_fields)
    await wait_for(lambda: len(events.groups) == 3)
    [sent] = publisher.sent(DIAGNOSTICS_TRACKS.events)[1]["events"]
    assert sent == {"t": sent["t"], "seq": 1, **vector["sent"]}
    [sent] = publisher.sent(DIAGNOSTICS_TRACKS.events)[2]["events"]
    assert sent == {"t": sent["t"], "seq": 2, **vector["rootSent"]}
    await wait_for(lambda: len(publisher.sent(DIAGNOSTICS_TRACKS.stats)) > 0)
    assert publisher.sent(DIAGNOSTICS_TRACKS.stats)[0]["stats"] == vector["stats"]
    await publication.close()


def test_vector_reads_the_example_objects_and_each_event_of_a_recorder_once() -> None:
    subscriber = FakeSubscriber()
    delivered: list[dict[str, Any]] = []
    stats: list[DiagnosticsStatsObject] = []
    follow_diagnostics(
        subscriber,
        ["p1"],
        FollowDiagnosticsHandlers(
            on_events=lambda events, instance, backlog: delivered.append(
                {"instance": instance, "backlog": backlog, "seqs": [event["seq"] for event in events]}
            ),
            on_stats=stats.append,
        ),
    )
    for payload in VECTORS["follow"]["objects"]:
        subscriber.deliver("p1/diag.events", payload)
    assert delivered == VECTORS["follow"]["delivered"]

    delivered.clear()
    objects = VECTORS["objects"]
    for payload in (objects["eventsWithBacklog"], objects["eventsLive"]):
        subscriber.deliver("p1/diag.events", payload)
    typescript_start = json.loads(objects["eventsWithBacklog"])["events"][0]
    assert "node" in typescript_start
    subscriber.deliver("p1/diag.events", {"instance": "py", "backlog": True, "events": [typescript_start]})
    assert delivered == [
        {"instance": "k3v9x0q2m7ab", "backlog": True, "seqs": [0, 1, 2]},
        {"instance": "k3v9x0q2m7ab", "backlog": False, "seqs": [3]},
        {"instance": "py", "backlog": True, "seqs": [0]},
    ]
    subscriber.deliver("p1/diag.stats", objects["stats"])
    assert stats == [json.loads(objects["stats"])]


@pytest.mark.parametrize("track", list(VECTORS["malformed"]))
def test_vector_skips_what_is_not_an_object_of_the_track(track: str) -> None:
    subscriber = FakeSubscriber()
    got: list[object] = []
    follow_diagnostics(
        subscriber,
        ["p1"],
        FollowDiagnosticsHandlers(on_events=lambda events, *_: got.append(events), on_stats=got.append),
    )
    for payload in VECTORS["malformed"][track]:
        subscriber.deliver(f"p1/{track}", payload)
    assert got == []


def test_the_recorder_type_is_what_create_diagnostics_returns() -> None:
    assert isinstance(create_diagnostics(), Diagnostics)
