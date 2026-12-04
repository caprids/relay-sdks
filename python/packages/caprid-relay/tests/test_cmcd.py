"""CMCD v2 records on ``diag.cmcd``: ``publish_cmcd`` and ``follow_diagnostics`` with ``on_cmcd``.

Mirrors ``ts/tests/cmcd.test.ts`` case for case, with Python's names and seconds; the cases under
"spec/vectors/cmcd.json" run in both SDKs, so the records cannot drift between them.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from relay_helpers.fake_track_writer import FakeTrackWriter

from caprid_relay import KeyValuePair, MessageParameters, MoqtObject, WantHandlers
from caprid_relay import _cmcd as cmcd
from caprid_relay import _diagnostics_report as report
from caprid_relay import diagnostics as diagnostics_module
from caprid_relay.diagnostics import (
    DIAGNOSTICS_TRACKS,
    CmcdRecord,
    CmcdTrack,
    Diagnostics,
    DiagnosticsPublication,
    FollowDiagnosticsHandlers,
    create_diagnostics,
    follow_diagnostics,
    publish_cmcd,
)
from caprid_relay.media import FrameReader
from caprid_relay.supervised_subscriber import WantSwitchedInfo
from moq_core import SubscribeOk

REPO = Path(__file__).resolve().parents[4]
VECTORS = json.loads((REPO / "spec" / "vectors" / "cmcd.json").read_text())


# ---------------------------------------------------------------------------------------------- helpers


@dataclass
class _Timer:
    due: float
    seq: int
    period: float | None
    run: Callable[[], None]
    alive: bool = True


class Timers:
    """``vi.useFakeTimers`` for ``publish_cmcd``: its timers, the monotonic clock and the wall clock, all from 0 and
    moved only by :meth:`advance`."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.now = 0.0
        self._seq = 0
        self._timers: list[_Timer] = []
        monkeypatch.setattr(report, "monotonic_ms", lambda: self.now)
        monkeypatch.setattr(diagnostics_module, "_now_ms", lambda: round(self.now))
        monkeypatch.setattr(cmcd, "_every", lambda period, tick: self._add(period, tick, period))
        monkeypatch.setattr(cmcd, "_later", lambda delay, run: self._add(delay, run, None))

    def _add(self, delay: float, run: Callable[[], None], period: float | None) -> Callable[[], None]:
        timer = _Timer(self.now + delay, self._seq, period, run)
        self._seq += 1
        self._timers.append(timer)

        def stop() -> None:
            timer.alive = False

        return stop

    async def advance(self, ms: float) -> None:
        """Run every timer due within ``ms``, in order (setInterval's first at a tie), letting the loop settle after
        each, then move the clocks to the end."""
        end = self.now + ms
        while True:
            self._timers = [timer for timer in self._timers if timer.alive]
            due = [timer for timer in self._timers if timer.due <= end]
            if not due:
                break
            timer = min(due, key=lambda timer: (timer.due, timer.seq))
            self.now = timer.due
            if timer.period is None:
                timer.alive = False
            else:
                timer.due += timer.period
            timer.run()
            await settle()
        self.now = end
        await asyncio.sleep(0)


async def settle() -> None:
    """Let deferred triggers and the frame writer's tasks run."""
    for _ in range(30):
        await asyncio.sleep(0)


class FakePublisher:
    """A publisher whose tracks are fake track writers, by name, with the properties they were registered with."""

    def __init__(self, *, demand: bool = True) -> None:
        self.demand = demand
        self.tracks: dict[str, FakeTrackWriter] = {}
        self.registered: dict[str, list[KeyValuePair]] = {}

    def register_track(self, track: str, *, track_properties: Sequence[KeyValuePair] | None = None) -> FakeTrackWriter:
        writer = FakeTrackWriter(demand=self.demand)
        self.tracks[track] = writer
        self.registered[track] = list(track_properties or [])
        return writer


def payloads(track: FakeTrackWriter) -> list[list[CmcdRecord]]:
    """Each group's payload: an MSF Event Timeline array of records."""
    return [json.loads(group.payloads[0]) for group in track.groups]


def records(track: FakeTrackWriter) -> list[CmcdRecord]:
    return [record for payload in payloads(track) for record in payload]


def datas(track: FakeTrackWriter) -> list[dict[str, Any]]:
    return [record["data"] for record in records(track)]


@dataclass
class Sequencer:
    """A sequencer that delivers nothing and keeps the counters a ``FrameSequencer`` has."""

    track_properties: Sequence[KeyValuePair] = ()
    stats: dict[str, int] = field(default_factory=lambda: {"delivered": 0, "late": 0, "behind": 0})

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


ACCEPTED = SubscribeOk(track_alias=0)


class RemoteTrack:
    """A frame reader reading a want, under its own scope, with :meth:`objects` to deliver objects."""

    def __init__(self, diagnostics: Diagnostics, scope: str, namespace: Sequence[str], track: str) -> None:
        self.sequencer = Sequencer()
        self.reader = FrameReader(self.sequencer, diagnostics=diagnostics.scope(scope))
        self.handlers = self.reader.want_handlers()
        assert self.handlers.on_subscribed is not None
        self.handlers.on_subscribed(ACCEPTED, tuple(namespace), track)  # ty: ignore[too-many-positional-arguments]
        self._group = 0

    def objects(self, count: int, size: int) -> None:
        assert self.handlers.on_object is not None
        for _ in range(count):
            self.handlers.on_object(MoqtObject(group_id=self._group, subgroup_id=0, object_id=0, payload=bytes(size)))
            self._group += 1

    def move(self, namespace: Sequence[str], track: str, to_namespace: Sequence[str], to_track: str) -> None:
        assert self.handlers.on_switched is not None
        self.handlers.on_switched(
            WantSwitchedInfo(
                from_namespace=tuple(namespace),
                from_track=track,
                to_namespace=tuple(to_namespace),
                to_track=to_track,
                subscribed=ACCEPTED,
            )
        )


@dataclass
class Flow:
    to: RemoteTrack
    per_second: int
    size: int


async def flow(timers: Timers, seconds: int, flows: Sequence[Flow]) -> None:
    """Deliver objects for ``seconds``, each flow's spread evenly over every second, so a reader's gap judge sees an
    even cadence, letting the timers run."""
    for ms in range(0, seconds * 1000, 10):
        for each in flows:
            if ms % (1000 / each.per_second) == 0:
                each.to.objects(1, each.size)
        await timers.advance(10)


def audio_section(diagnostics: Diagnostics, scope: str) -> dict[str, Any]:
    """An ``audio`` section in the shape TypeScript's ``watchAudioInput`` reports, under the reader's scope: in Python
    only an application records one."""
    stats: dict[str, Any] = {"playing": False, "playStarts": 0, "bufferedUs": 0, "jitterTargetUs": 0, "underruns": 0}
    diagnostics.scope(scope).section("audio", lambda: dict(stats))
    return stats


@dataclass
class Started:
    diagnostics: Diagnostics
    publisher: FakePublisher
    publication: DiagnosticsPublication
    track: FakeTrackWriter


def start(demand: bool = True, diagnostics: Diagnostics | None = None, **options: Any) -> Started:
    """Start a publication, with demand already there unless ``demand`` is false."""
    diagnostics = diagnostics or create_diagnostics()
    publisher = FakePublisher(demand=demand)
    publication = publish_cmcd(diagnostics, publisher, **options)
    return Started(diagnostics, publisher, publication, publisher.tracks[DIAGNOSTICS_TRACKS.cmcd])


# ---------------------------------------------------------------------------------------------- publish_cmcd


async def test_registers_diag_cmcd_at_priority_232_and_sends_nothing_without_demand(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    timers = Timers(monkeypatch)
    s = start(demand=False, events=["t", "b"])
    RemoteTrack(s.diagnostics, "p2/video", ["rooms", "r1", "p", "p2"], "video").objects(30, 1000)
    s.diagnostics.event("page", {"what": "hidden"})
    await timers.advance(65_000)
    assert s.track.groups == []
    assert s.publisher.registered[DIAGNOSTICS_TRACKS.cmcd] == [KeyValuePair(0x0E, 232)]

    s.track.bind(True)
    await timers.advance(30_000)
    assert [data["e"] for data in datas(s.track)] == ["t"]
    await s.publication.close()


async def test_writes_one_record_per_group_as_an_event_timeline_array_keys_in_order_v_2_and_sn_counting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    timers = Timers(monkeypatch)
    s = start(events=["t"])
    RemoteTrack(s.diagnostics, "p2/video", ["rooms", "r1", "p", "p2"], "video")
    await timers.advance(60_000)
    assert [group.group_id for group in s.track.groups] == [0, 1]
    assert [len(payload) for payload in payloads(s.track)] == [1, 1]
    first, second = records(s.track)
    assert (first["T"], second["T"]) == (30_000, 60_000)
    # Nothing arrived: a measured throughput of 0, no encoded bitrate.
    assert first["data"] == {
        "cid": "rooms/r1/p/p2/video",
        "dfa": 0,
        "e": "t",
        "mtp": "(0;v)",
        "sid": s.diagnostics.instance,
        "sn": 0,
        "st": "ll",
        "sta": "s",
        "v": 2,
    }
    assert list(first["data"]) == sorted(first["data"])
    assert second["data"]["sn"] == 1
    # The wire: compact JSON, `T` then `data`, as TypeScript's JSON.stringify writes it.
    assert s.track.groups[0].payloads[0].startswith(b'[{"T":30000,"data":{"cid":"rooms/r1/p/p2/video","dfa":0,')
    await s.publication.close()


async def test_coerces_an_interval_below_5_s_up_to_5_s(monkeypatch: pytest.MonkeyPatch) -> None:
    timers = Timers(monkeypatch)
    s = start(events=["t"], interval=1.0)
    await timers.advance(10_000)
    assert [record["T"] for record in records(s.track)] == [5_000, 10_000]
    await s.publication.close()


async def test_sends_one_record_for_the_session_while_it_reads_no_remote_track(monkeypatch: pytest.MonkeyPatch) -> None:
    timers = Timers(monkeypatch)
    s = start(events=["t"], sid="session-1")
    await timers.advance(30_000)
    assert datas(s.track) == [{"e": "t", "sid": "session-1", "sn": 0, "st": "ll", "v": 2}]
    await s.publication.close()


async def test_keeps_to_the_allowlist_with_v_and_e_in_every_record(monkeypatch: pytest.MonkeyPatch) -> None:
    timers = Timers(monkeypatch)
    s = start(events=["t"], enabled_keys=["cid", "br"])
    video = RemoteTrack(s.diagnostics, "v", ["b"], "video")
    await flow(timers, 30, [Flow(video, 10, 1250)])
    assert datas(s.track) == [{"br": "(100;v)", "cid": "b/video", "e": "t", "v": 2}]
    await s.publication.close()


async def test_refuses_a_banned_key_an_event_it_cannot_see_and_options_of_the_wrong_shape() -> None:
    diagnostics = create_diagnostics()
    publisher = FakePublisher()

    def publish(**options: Any) -> None:
        publish_cmcd(diagnostics, publisher, **options)

    with pytest.raises(ValueError, match="bans: ot, url"):
        publish(enabled_keys=["sid", "ot", "url"])
    for banned in VECTORS["bannedKeys"]:
        with pytest.raises(ValueError, match="bans"):
            publish(enabled_keys=[banned])
    with pytest.raises(ValueError, match="cannot see m"):
        publish(events=["m"])
    with pytest.raises(ValueError):
        publish(events=[])
    with pytest.raises(TypeError):
        publish(events="t")
    with pytest.raises(ValueError):
        publish(interval=0)
    with pytest.raises(TypeError):
        publish(interval=True)
    with pytest.raises(ValueError):
        publish(sid="")
    with pytest.raises(ValueError):
        publish(sid="x" * 65)
    with pytest.raises(TypeError):
        publish(sid=7)
    with pytest.raises(ValueError):
        publish(batch_count=0)
    with pytest.raises(TypeError):
        publish(batch_count=1.5)
    with pytest.raises(ValueError):
        publish(batch_interval=-1)
    # NaN, infinity and an int too large for a float are out of range, not an OverflowError.
    for seconds in (float("nan"), float("inf"), 10**400, -(10**400)):
        with pytest.raises(ValueError):
            publish(interval=seconds)
        with pytest.raises(ValueError):
            publish(batch_interval=seconds)
    with pytest.raises(ValueError):
        publish(priority=256)
    with pytest.raises(TypeError):
        publish(keys="nope")
    with pytest.raises(TypeError):
        publish(enabled_keys=[1])
    with pytest.raises(TypeError):
        publish_cmcd(object(), publisher)  # ty: ignore[invalid-argument-type]


async def test_writes_one_record_per_remote_track_at_each_trigger_its_cid_the_namespace_and_the_track(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    timers = Timers(monkeypatch)
    s = start(events=["t"], enabled_keys=["cid"])
    RemoteTrack(s.diagnostics, "p2/audio", ["rooms", "r1", "p", "p2"], "audio")
    audio_section(s.diagnostics, "p2/audio")
    RemoteTrack(s.diagnostics, "p2/video", ["rooms", "r1", "p", "p2"], "video")
    RemoteTrack(s.diagnostics, "p3/video", ["rooms", "r1", "p", "p3", "g7"], "video")
    # A reader on a plain subscription says nothing of what it reads, so it has no cid and no record.
    FrameReader(Sequencer(), diagnostics=s.diagnostics.scope("plain")).subscription_handlers()
    await timers.advance(30_000)
    assert [data["cid"] for data in datas(s.track)] == [
        "rooms/r1/p/p2/audio",
        "rooms/r1/p/p2/video",
        "rooms/r1/p/p3/g7/video",
    ]
    await s.publication.close()


async def test_gathers_records_into_groups_of_batch_count(monkeypatch: pytest.MonkeyPatch) -> None:
    timers = Timers(monkeypatch)
    s = start(events=["t"], enabled_keys=["cid"], batch_count=2)
    for peer in ("p1", "p2", "p3"):
        RemoteTrack(s.diagnostics, peer, ["rooms", peer], "video")
    await timers.advance(60_000)
    assert [[record["data"]["cid"] for record in payload] for payload in payloads(s.track)] == [
        ["rooms/p1/video", "rooms/p2/video"],
        ["rooms/p3/video", "rooms/p1/video"],
        ["rooms/p2/video", "rooms/p3/video"],
    ]
    await s.publication.close()


async def test_writes_a_batch_batch_interval_after_its_first_record_or_at_batch_count_if_that_comes_first(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    timers = Timers(monkeypatch)
    s = start(events=["t"], enabled_keys=["cid"], batch_interval=20.0, batch_count=3)
    RemoteTrack(s.diagnostics, "p1", ["rooms", "p1"], "video")
    await timers.advance(30_000)
    assert s.track.groups == []
    await timers.advance(20_000)
    assert [len(payload) for payload in payloads(s.track)] == [1]
    RemoteTrack(s.diagnostics, "p2", ["rooms", "p2"], "video")
    RemoteTrack(s.diagnostics, "p3", ["rooms", "p3"], "video")
    # The trigger at 60 s makes three records: batch_count writes them at once.
    await timers.advance(10_000)
    assert [len(payload) for payload in payloads(s.track)] == [1, 3]
    await s.publication.close()


async def test_drops_a_gathering_batch_when_demand_goes(monkeypatch: pytest.MonkeyPatch) -> None:
    timers = Timers(monkeypatch)
    s = start(events=["t"], batch_interval=20.0)
    RemoteTrack(s.diagnostics, "p1", ["rooms", "p1"], "video")
    await timers.advance(30_000)
    s.track.bind(False)
    await timers.advance(30_000)
    s.track.bind(True)
    await timers.advance(10_000)
    assert s.track.groups == []
    await s.publication.close()


async def test_derives_br_per_track_and_mtp_summed_by_type_from_the_bytes_that_arrived(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    timers = Timers(monkeypatch)
    s = start(events=["t"], enabled_keys=["cid", "br", "mtp"])
    video = RemoteTrack(s.diagnostics, "p2/video", ["p2"], "video")
    screen = RemoteTrack(s.diagnostics, "p2/screen", ["p2"], "screen")
    audio = RemoteTrack(s.diagnostics, "p2/audio", ["p2"], "audio")
    audio_section(s.diagnostics, "p2/audio")
    # 1,200 kbps, 450 kbps and 48 kbps: bytes per second times 8, over 1000.
    await flow(timers, 30, [Flow(video, 25, 6_000), Flow(screen, 10, 5_625), Flow(audio, 50, 120)])
    assert datas(s.track) == [
        {"br": "(1200;v)", "cid": "p2/video", "e": "t", "mtp": "(1700;v 0;a)", "v": 2},
        {"br": "(450;v)", "cid": "p2/screen", "e": "t", "mtp": "(1700;v 0;a)", "v": 2},
        {"br": "(48;a)", "cid": "p2/audio", "e": "t", "mtp": "(1700;v 0;a)", "v": 2},
    ]
    await s.publication.close()


async def test_derives_bl_and_tbl_from_an_audio_section_rounded_to_100_ms_and_dfa_from_a_video_sequencer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    timers = Timers(monkeypatch)
    s = start(events=["t"], enabled_keys=["bl", "tbl", "dfa", "cid"])
    RemoteTrack(s.diagnostics, "p2/audio", ["p2"], "audio")
    audio_section(s.diagnostics, "p2/audio").update(bufferedUs=160_000, jitterTargetUs=140_000)
    video = RemoteTrack(s.diagnostics, "p2/video", ["p2"], "video")
    video.sequencer.stats.update(late=4, behind=3)
    await timers.advance(30_000)
    assert datas(s.track) == [
        {"bl": "(200;a)", "cid": "p2/audio", "e": "t", "tbl": "(100;a)", "v": 2},
        {"cid": "p2/video", "dfa": 7, "e": "t", "v": 2},
    ]
    await s.publication.close()


async def test_counts_audio_dropouts_and_video_arrival_gaps_as_starvation_each_duration_reported_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    timers = Timers(monkeypatch)
    s = start(events=["t"], enabled_keys=["cid", "bs", "bsa", "bsd", "bsda"])
    audio = RemoteTrack(s.diagnostics, "p2/audio", ["p2"], "audio")
    audio_section(s.diagnostics, "p2/audio").update(playing=True, playStarts=1)
    video = RemoteTrack(s.diagnostics, "p2/video", ["p2"], "video")
    s.diagnostics.scope("p2/audio").event("audio-dropout", {"ms": 320})
    s.diagnostics.scope("p2/audio").event("audio-dropout", {"ms": 410})
    # An audio reader's own arrival gap is not its starvation: the player conceals it, and reports dropouts.
    s.diagnostics.scope("p2/audio").event("arrival-gap", {"ms": 900})
    s.diagnostics.scope("p2/video").event("arrival-gap", {"ms": 600})
    await flow(timers, 30, [Flow(audio, 50, 100), Flow(video, 25, 100)])
    s.diagnostics.scope("p2/video").event("arrival-gap", {"ms": 300})
    await timers.advance(30_000)
    assert datas(s.track) == [
        {"bs": True, "bsa": "(2;a)", "bsd": "(320;a 410;a)", "bsda": "(730;a)", "cid": "p2/audio", "e": "t", "v": 2},
        {"bs": True, "bsa": "(1;v)", "bsd": "(600;v)", "bsda": "(600;v)", "cid": "p2/video", "e": "t", "v": 2},
        # Nothing new for audio: the absolute counts only. The video has stopped too, so it is rebuffering.
        {"bsa": "(2;a)", "bsda": "(730;a)", "cid": "p2/audio", "e": "t", "v": 2},
        {"bs": True, "bsa": "(2;v)", "bsd": "(300;v)", "bsda": "(900;v)", "cid": "p2/video", "e": "t", "v": 2},
    ]
    await s.publication.close()


async def test_sends_a_ps_record_for_the_track_whose_state_changed_with_sta_even_when_it_is_not_enabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    timers = Timers(monkeypatch)
    s = start(events=["ps"], enabled_keys=["cid"])
    audio = RemoteTrack(s.diagnostics, "p2/audio", ["p2"], "audio")
    stats = audio_section(s.diagnostics, "p2/audio")
    video = RemoteTrack(s.diagnostics, "p2/video", ["p2"], "video")
    # The first look learns each state without a record.
    await timers.advance(1_000)
    assert s.track.groups == []
    stats.update(playing=True, playStarts=1)
    video.objects(1, 100)
    audio.objects(1, 100)
    await timers.advance(1_000)
    stats["playing"] = False
    await timers.advance(1_000)
    assert [(record["T"], record["data"]) for record in records(s.track)] == [
        (2_000, {"cid": "p2/audio", "e": "ps", "sta": "p", "v": 2}),
        (2_000, {"cid": "p2/video", "e": "ps", "sta": "p", "v": 2}),
        (3_000, {"cid": "p2/audio", "e": "ps", "sta": "r", "v": 2}),
        (3_000, {"cid": "p2/video", "e": "ps", "sta": "r", "v": 2}),
    ]
    await s.publication.close()


async def test_sends_an_e_record_at_once_for_a_failed_want_with_its_code_and_marks_the_track_fatal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    timers = Timers(monkeypatch)
    s = start(events=["e"], enabled_keys=["cid", "sta"])
    RemoteTrack(s.diagnostics, "p2/video", ["rooms", "p2"], "video")
    relay = s.diagnostics.scope("relay")
    relay.event("want", {"want": "p2-video", "what": "subscribed", "namespace": "rooms/p2", "track": "video"})
    await timers.advance(1_000)
    relay.event(
        "want", {"want": "p2-video", "what": "error", "error": "UNAUTHORIZED (subscribe): no", "code": "UNAUTHORIZED"}
    )
    await settle()
    assert datas(s.track) == [{"cid": "rooms/p2/video", "e": "e", "ec": '("UNAUTHORIZED")', "sta": "f", "v": 2}]
    await s.publication.close()


async def test_holds_error_codes_for_the_next_record_when_e_is_not_an_event_the_connections_for_every_track(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    timers = Timers(monkeypatch)
    s = start(events=["t"], enabled_keys=["cid", "ec"])
    RemoteTrack(s.diagnostics, "p2/audio", ["p2"], "audio")
    RemoteTrack(s.diagnostics, "p2/video", ["p2"], "video")
    relay = s.diagnostics.scope("relay")
    relay.event("link", {"status": "reconnecting", "error": "x", "code": "TRANSPORT_ERROR"})
    relay.event("want", {"want": "v", "what": "subscribed", "namespace": "p2", "track": "video"})
    relay.event("want", {"want": "v", "what": "error", "error": "x", "code": "NOT_FOUND"})
    await timers.advance(60_000)
    assert datas(s.track) == [
        {"cid": "p2/audio", "e": "t", "ec": '("TRANSPORT_ERROR")', "v": 2},
        {"cid": "p2/video", "e": "t", "ec": '("TRANSPORT_ERROR" "NOT_FOUND")', "v": 2},
        {"cid": "p2/audio", "e": "t", "v": 2},
        {"cid": "p2/video", "e": "t", "v": 2},
    ]
    await s.publication.close()


async def test_sends_a_b_record_on_a_page_event_and_bg_while_a_page_section_reads_hidden(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    Timers(monkeypatch)
    s = start(events=["b"], enabled_keys=["cid", "bg"])
    RemoteTrack(s.diagnostics, "p2/video", ["p2"], "video")
    # Python records no page; an application that has one records what TypeScript's watchPage would.
    page = {"visibility": "visible"}
    s.diagnostics.section("page", lambda: dict(page))
    page["visibility"] = "hidden"
    s.diagnostics.event("page", {"what": "hidden"})
    await settle()
    page["visibility"] = "visible"
    s.diagnostics.event("page", {"what": "visible"})
    await settle()
    assert datas(s.track) == [
        {"bg": True, "cid": "p2/video", "e": "b", "v": 2},
        {"cid": "p2/video", "e": "b", "v": 2},
    ]
    await s.publication.close()


async def test_sends_msd_once_per_session_the_first_wants_time_to_its_first_object(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    timers = Timers(monkeypatch)
    s = start(events=["t"], enabled_keys=["msd"])
    RemoteTrack(s.diagnostics, "p2/video", ["p2"], "video")
    RemoteTrack(s.diagnostics, "p2/audio", ["p2"], "audio")
    s.diagnostics.scope("relay").event("want", {"want": "v", "what": "first-object", "firstObjectMs": 840})
    s.diagnostics.scope("relay").event("want", {"want": "a", "what": "first-object", "firstObjectMs": 910})
    await timers.advance(60_000)
    # On the first record only, not on every track's record of the same trigger.
    assert datas(s.track) == [
        {"e": "t", "msd": 840, "v": 2},
        {"e": "t", "v": 2},
        {"e": "t", "v": 2},
        {"e": "t", "v": 2},
    ]
    await s.publication.close()


async def test_lets_the_application_add_and_override_keys_per_track_within_the_allowlist_never_a_banned_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    timers = Timers(monkeypatch)
    seen: list[CmcdTrack] = []

    def keys(remote: CmcdTrack) -> Mapping[str, Any]:
        seen.append(remote)
        return {
            "dfa": 12,
            "bs": None,
            "com.example-freezes": "3",
            "v": 9,
            "e": "x",
            "sn": 99,
            "ot": "v",
            "pt": float("nan"),
            "br": 10**400,
            "com.example-long": "x" * 65,
        }

    s = start(events=["t"], enabled_keys=["cid", "dfa", "bs", "com.example-freezes", "pt", "br"], keys=keys)
    RemoteTrack(s.diagnostics, "p2/video", ["rooms", "p2"], "video")
    s.diagnostics.scope("p2/video").event("arrival-gap", {"ms": 600})
    await timers.advance(30_000)
    assert seen == [
        CmcdTrack(cid="rooms/p2/video", namespace="rooms/p2", track="video", type="v", scope="p2/video", event="t")
    ]
    assert datas(s.track) == [{"cid": "rooms/p2/video", "com.example-freezes": "3", "dfa": 12, "e": "t", "v": 2}]
    await s.publication.close()


async def test_a_keys_callback_that_raises_is_logged_and_the_record_goes_without_its_keys(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    timers = Timers(monkeypatch)

    def keys(_remote: CmcdTrack) -> Mapping[str, Any]:
        raise RuntimeError("boom")

    s = start(events=["t"], enabled_keys=["cid"], keys=keys)
    RemoteTrack(s.diagnostics, "p2/video", ["p2"], "video")
    with caplog.at_level(logging.ERROR, logger="caprid_relay"):
        await timers.advance(30_000)
    assert datas(s.track) == [{"cid": "p2/video", "e": "t", "v": 2}]
    assert "CMCD keys callback raised" in caplog.text
    await s.publication.close()


async def test_carries_the_readers_target_across_a_move(monkeypatch: pytest.MonkeyPatch) -> None:
    timers = Timers(monkeypatch)
    s = start(events=["t"], enabled_keys=["cid"])
    video = RemoteTrack(s.diagnostics, "p2/video", ["rooms", "p2"], "video")
    video.move(["rooms", "p2"], "video", ["rooms", "p2"], "video-low")
    await timers.advance(30_000)
    assert [data["cid"] for data in datas(s.track)] == ["rooms/p2/video-low"]
    await s.publication.close()


async def test_sends_ps_for_a_change_another_trigger_saw_first(monkeypatch: pytest.MonkeyPatch) -> None:
    timers = Timers(monkeypatch)
    s = start(events=["ps", "b"], enabled_keys=["cid"])
    video = RemoteTrack(s.diagnostics, "p2/video", ["p2"], "video")
    await timers.advance(1_500)
    # The b record's look is the first to see the video playing.
    video.objects(1, 100)
    s.diagnostics.event("page", {"what": "hidden"})
    await settle()
    await timers.advance(1_000)
    assert [(record["T"], record["data"]) for record in records(s.track)] == [
        (1_500, {"cid": "p2/video", "e": "b", "v": 2}),
        (1_500, {"cid": "p2/video", "e": "ps", "sta": "p", "v": 2}),
    ]
    await s.publication.close()


async def test_measures_br_and_video_sta_from_after_a_demand_gap_not_across_it(monkeypatch: pytest.MonkeyPatch) -> None:
    timers = Timers(monkeypatch)
    s = start(events=["t"], enabled_keys=["cid", "br", "sta"])
    video = RemoteTrack(s.diagnostics, "p2/video", ["p2"], "video")
    await flow(timers, 30, [Flow(video, 10, 1250)])
    s.track.bind(False)
    # Unwatched: 400 kbps for 30 s, then the video stops for good.
    await flow(timers, 30, [Flow(video, 40, 1250)])
    await timers.advance(29_500)
    s.track.bind(True)
    await timers.advance(500)
    assert datas(s.track) == [
        {"br": "(100;v)", "cid": "p2/video", "e": "t", "sta": "p", "v": 2},
        # Nothing has arrived for 30 s: no bitrate, and rebuffering.
        {"cid": "p2/video", "e": "t", "sta": "r", "v": 2},
    ]
    await s.publication.close()


async def test_lets_the_application_override_sta_on_a_ps_record_and_ec_on_an_e_record(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    timers = Timers(monkeypatch)
    s = start(
        events=["ps", "e"],
        enabled_keys=["cid", "sta", "ec"],
        keys=lambda remote: {"sta": "a"} if remote.event == "ps" else {"ec": '("app.stopped")'},
    )
    video = RemoteTrack(s.diagnostics, "p2/video", ["p2"], "video")
    await timers.advance(1_000)
    video.objects(1, 100)
    await timers.advance(1_000)
    s.diagnostics.scope("relay").event("link", {"status": "reconnecting", "error": "x", "code": "TRANSPORT_ERROR"})
    await settle()
    assert datas(s.track) == [
        {"cid": "p2/video", "e": "ps", "sta": "a", "v": 2},
        # The application's ec stands; it gave no sta for an e record, so the SDK's goes.
        {"cid": "p2/video", "e": "e", "ec": '("app.stopped")', "sta": "p", "v": 2},
    ]
    await s.publication.close()


async def test_restarts_the_batch_interval_for_records_left_over_after_a_batch_count_write(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    timers = Timers(monkeypatch)
    s = start(events=["b"], enabled_keys=["cid"], batch_count=2, batch_interval=20.0)
    RemoteTrack(s.diagnostics, "p1", ["rooms", "p1"], "video")
    await timers.advance(30_000)
    # One record at 30 s starts a group due at 50 s.
    s.diagnostics.event("page", {"what": "hidden"})
    await settle()
    await timers.advance(5_000)
    RemoteTrack(s.diagnostics, "p2", ["rooms", "p2"], "video")
    await timers.advance(5_000)
    # Two more at 40 s: two go at once, and the third starts a group of its own, due at 60 s.
    s.diagnostics.event("page", {"what": "visible"})
    await settle()
    assert [len(payload) for payload in payloads(s.track)] == [2]
    await timers.advance(15_000)
    assert [len(payload) for payload in payloads(s.track)] == [2]
    await timers.advance(5_000)
    assert [len(payload) for payload in payloads(s.track)] == [2, 1]
    await s.publication.close()


async def test_keeps_a_connection_error_for_each_track_until_that_tracks_own_record(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    timers = Timers(monkeypatch)
    s = start(events=["ps", "t"], enabled_keys=["cid", "ec"])
    RemoteTrack(s.diagnostics, "p2/audio", ["p2"], "audio")
    stats = audio_section(s.diagnostics, "p2/audio")
    RemoteTrack(s.diagnostics, "p2/video", ["p2"], "video")
    await timers.advance(1_500)
    s.diagnostics.scope("relay").event("link", {"status": "reconnecting", "error": "x", "code": "TRANSPORT_ERROR"})
    # Only the audio changes state, so only it has a ps record.
    stats.update(playing=True, playStarts=1)
    await timers.advance(28_500)
    assert datas(s.track) == [
        {"cid": "p2/audio", "e": "ps", "ec": '("TRANSPORT_ERROR")', "sta": "p", "v": 2},
        {"cid": "p2/audio", "e": "t", "v": 2},
        {"cid": "p2/video", "e": "t", "ec": '("TRANSPORT_ERROR")', "v": 2},
    ]
    await s.publication.close()


async def test_keeps_a_tracks_connection_error_across_a_move(monkeypatch: pytest.MonkeyPatch) -> None:
    timers = Timers(monkeypatch)
    s = start(events=["t"], enabled_keys=["cid", "ec"])
    video = RemoteTrack(s.diagnostics, "p2/video", ["rooms", "p2"], "video")
    await timers.advance(1_000)
    s.diagnostics.scope("relay").event("link", {"status": "reconnecting", "error": "x", "code": "TRANSPORT_ERROR"})
    video.move(["rooms", "p2"], "video", ["rooms", "p2"], "video-low")
    await timers.advance(29_000)
    assert datas(s.track) == [{"cid": "rooms/p2/video-low", "e": "t", "ec": '("TRANSPORT_ERROR")', "v": 2}]
    await s.publication.close()


async def test_gives_a_connection_error_from_before_any_track_to_the_tracks_that_come_next_and_not_to_later_ones(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    timers = Timers(monkeypatch)
    s = start(events=["ps", "t"], enabled_keys=["cid", "ec"])
    s.diagnostics.scope("relay").event("link", {"status": "reconnecting", "error": "x", "code": "TRANSPORT_ERROR"})
    RemoteTrack(s.diagnostics, "p2/audio", ["p2"], "audio")
    stats = audio_section(s.diagnostics, "p2/audio")
    RemoteTrack(s.diagnostics, "p2/video", ["p2"], "video")
    await timers.advance(1_000)
    # Only the audio has a ps record; then a third track arrives.
    stats.update(playing=True, playStarts=1)
    await timers.advance(1_000)
    RemoteTrack(s.diagnostics, "p3/video", ["p3"], "video")
    await timers.advance(28_000)
    assert datas(s.track) == [
        {"cid": "p2/audio", "e": "ps", "ec": '("TRANSPORT_ERROR")', "sta": "p", "v": 2},
        {"cid": "p3/video", "e": "ps", "sta": "s", "v": 2},
        {"cid": "p2/audio", "e": "t", "v": 2},
        {"cid": "p2/video", "e": "t", "ec": '("TRANSPORT_ERROR")', "v": 2},
        {"cid": "p3/video", "e": "t", "v": 2},
    ]
    await s.publication.close()


async def test_says_f_for_a_failed_want_whose_reader_closed_before_its_e_record(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    timers = Timers(monkeypatch)
    s = start(events=["e"], enabled_keys=["cid", "sta", "ec"])
    video = RemoteTrack(s.diagnostics, "p2/video", ["rooms", "p2"], "video")
    relay = s.diagnostics.scope("relay")
    relay.event("want", {"want": "v", "what": "subscribed", "namespace": "rooms/p2", "track": "video"})
    await timers.advance(1_000)
    # As an application does in on_error: the reader goes with the want.
    relay.event("want", {"want": "v", "what": "error", "error": "x", "code": "NOT_FOUND"})
    video.reader.close()
    await settle()
    assert datas(s.track) == [{"cid": "rooms/p2/video", "e": "e", "ec": '("NOT_FOUND")', "sta": "f", "v": 2}]
    await s.publication.close()


async def test_clears_f_when_another_want_moves_onto_the_failed_track(monkeypatch: pytest.MonkeyPatch) -> None:
    timers = Timers(monkeypatch)
    s = start(events=["t"], enabled_keys=["cid", "sta"])
    RemoteTrack(s.diagnostics, "p2/video", ["rooms", "p2"], "video")
    relay = s.diagnostics.scope("relay")
    relay.event("want", {"want": "a", "what": "subscribed", "namespace": "rooms/p2", "track": "video"})
    relay.event("want", {"want": "a", "what": "error", "error": "x", "code": "NOT_FOUND"})
    relay.event("want", {"want": "b", "what": "subscribed", "namespace": "rooms/p2", "track": "video-low"})
    relay.event("want", {"want": "b", "what": "switched", "from": "rooms/p2/video-low", "to": "rooms/p2/video"})
    await timers.advance(30_000)
    assert datas(s.track) == [{"cid": "rooms/p2/video", "e": "t", "sta": "s", "v": 2}]
    await s.publication.close()


async def test_stops_on_close(monkeypatch: pytest.MonkeyPatch) -> None:
    timers = Timers(monkeypatch)
    s = start(events=["t", "b"])
    await s.publication.close()
    s.diagnostics.event("page", {"what": "hidden"})
    await timers.advance(60_000)
    assert s.track.groups == []
    assert s.track.closed


# ---------------------------------------------------------------------------------------------- follow_diagnostics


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
            "generations": generations,
        }

    def unwant(self, key: str) -> None:
        self.wants.pop(key, None)

    def deliver(self, key: str, body: object) -> None:
        payload = body.encode() if isinstance(body, str) else json.dumps(body).encode()
        handlers = self.wants[key]["handlers"]
        assert handlers.on_object is not None
        handlers.on_object(MoqtObject(group_id=0, subgroup_id=0, object_id=0, payload=payload))


def test_follow_wants_diag_cmcd_only_with_on_cmcd_and_delivers_each_objects_records() -> None:
    plain = FakeSubscriber()
    follow_diagnostics(plain, ["diag", "p1"], FollowDiagnosticsHandlers(on_events=lambda *_: None))
    assert list(plain.wants) == ["diag/p1/diag.events", "diag/p1/diag.stats"]

    subscriber = FakeSubscriber()
    delivered: list[list[CmcdRecord]] = []
    unfollow = follow_diagnostics(
        subscriber, ["diag", "p1"], FollowDiagnosticsHandlers(on_cmcd=delivered.append), generations=True
    )
    assert subscriber.wants["diag/p1/diag.cmcd"] == {
        "namespace": ("diag", "p1"),
        "track": "diag.cmcd",
        "handlers": subscriber.wants["diag/p1/diag.cmcd"]["handlers"],
        "generations": True,
    }
    record = {"T": 1, "data": {"e": "t", "v": 2}}
    subscriber.deliver("diag/p1/diag.cmcd", [record, record])
    subscriber.deliver("diag/p1/diag.cmcd", "not json")
    subscriber.deliver("diag/p1/diag.cmcd", [{"T": 1, "data": {"v": 1}}])
    subscriber.deliver("diag/p1/diag.cmcd", [])
    assert delivered == [[record, record]]
    unfollow()
    assert subscriber.wants == {}


# ---------------------------------------------------------------------------------------------- the shared vectors


def _options(case: Mapping[str, Any]) -> dict[str, Any]:
    """A vector case's options, under Python's names: ``null`` in ``keys`` is ``None``, a key left out."""
    names = {"events": "events", "enabledKeys": "enabled_keys", "sid": "sid", "batchCount": "batch_count"}
    options = {names[name]: value for name, value in case["options"].items() if name != "keys"}
    if "keys" in case["options"]:
        added = case["options"]["keys"]
        options["keys"] = lambda _remote: added
    return options


@pytest.mark.parametrize("case", VECTORS["cases"], ids=lambda case: case["name"])
async def test_vector_writes_the_groups_the_vector_holds(monkeypatch: pytest.MonkeyPatch, case: dict[str, Any]) -> None:
    timers = Timers(monkeypatch)
    s = start(**_options(case))
    for reader in case["readers"]:
        remote = RemoteTrack(s.diagnostics, reader["scope"], reader["namespace"], reader["track"])
        remote.sequencer.stats.update(reader.get("sequencer", {}))
    for event in case.get("events", []):
        s.diagnostics.scope(event["scope"]).event(event["kind"], event["fields"])
    await timers.advance(case["advanceMs"])
    assert [group.payloads[0].decode() for group in s.track.groups] == case["groups"]
    await s.publication.close()


async def test_vector_registers_the_track_with_its_properties() -> None:
    s = start()
    assert DIAGNOSTICS_TRACKS.cmcd == VECTORS["track"]
    assert [
        {"type": prop.type, "value": prop.value} for prop in s.publisher.registered[DIAGNOSTICS_TRACKS.cmcd]
    ] == VECTORS["trackProperties"]
    await s.publication.close()


@pytest.mark.parametrize("payload", VECTORS["malformed"])
def test_vector_skips_a_malformed_object(payload: object) -> None:
    subscriber = FakeSubscriber()
    delivered: list[list[CmcdRecord]] = []
    follow_diagnostics(subscriber, ["diag", "p1"], FollowDiagnosticsHandlers(on_cmcd=delivered.append))
    subscriber.deliver("diag/p1/diag.cmcd", json.dumps(payload))
    assert delivered == []


# ---------------------------------------------------------------------------------------------- the timer


async def test_the_interval_timer_skips_the_ticks_a_late_loop_missed_rather_than_firing_twice() -> None:
    loop = asyncio.get_running_loop()
    ticks: list[float] = []

    def tick() -> None:
        ticks.append(loop.time())
        if len(ticks) == 1:
            # Hold the loop for two and a half periods: the next tick runs late, once.
            time.sleep(0.25)

    stop = cmcd._every(100, tick)
    try:
        while len(ticks) < 3:
            await asyncio.sleep(0.005)
    finally:
        stop()
    # The late tick runs when the loop is free (at about 0.35 s), and the next keeps the timer's phase (0.4 s), not
    # at once.
    assert ticks[2] - ticks[1] > 0.03
