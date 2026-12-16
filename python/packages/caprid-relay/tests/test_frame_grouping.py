"""Duration grouping, the frame writer's mapping for audio, the warning about frame grouping at a media rate, and the
shared vectors in "spec/vectors/frame-grouping.json" that both SDKs run, so neither can drift between them."""

from __future__ import annotations

import asyncio
import json
import math
import warnings
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from relay_helpers.fake_track_writer import FakeTrackWriter, closed_error, timeout_error

from caprid_relay import media
from caprid_relay.media import DEFAULT_GROUP_DURATION_US, FrameOutcome, FrameWriter, _UnwarnedFrameWriter
from moq_core import KeyValuePair

REPO = Path(__file__).resolve().parents[4]
VECTORS = json.loads((REPO / "spec" / "vectors" / "frame-grouping.json").read_text())

LOC_TIMESTAMP = 0x10
LOC_TIMESCALE = 0x08


@dataclass(frozen=True, slots=True)
class Audio:
    """An audio frame the way ``moq_media`` hands one over: ``timestamp_us`` beside its properties."""

    payload: bytes
    timestamp_us: Any = None
    properties: Sequence[KeyValuePair] = field(default_factory=tuple)
    key: bool = True
    discontinuity: bool = False


_sequence = 0


def audio(timestamp_us: Any, **extra: Any) -> Audio:
    global _sequence
    _sequence += 1
    return Audio(bytes([0x4F, _sequence % 256]), timestamp_us, **extra)


@pytest.mark.parametrize("case", VECTORS["cases"], ids=[case["name"] for case in VECTORS["cases"]])
async def test_vector(case: dict[str, Any]) -> None:
    track = FakeTrackWriter()
    duration = case.get("groupDurationUs")
    writer: FrameWriter[Audio] = (
        FrameWriter(track, grouping="duration")
        if duration is None
        else FrameWriter(track, grouping="duration", group_duration_us=int(duration))
    )
    sent: list[int] = []
    refused: list[int] = []

    for index, vector in enumerate(case["frames"]):
        properties: tuple[KeyValuePair, ...] = ()
        if "loc" in vector:
            properties = (KeyValuePair(LOC_TIMESTAMP, int(vector["loc"][0])),)
            if len(vector["loc"]) > 1:
                properties += (KeyValuePair(LOC_TIMESCALE, int(vector["loc"][1])),)
        timestamp = int(vector["timestampUs"]) if "timestampUs" in vector else None
        frame = Audio(bytes([index]), timestamp, properties, discontinuity=bool(vector.get("discontinuity")))

        try:
            outcome = await writer.write(frame)
        except TypeError:
            refused.append(index)
            continue

        assert outcome.kind == "sent"
        sent.append(index)

    assert refused == case.get("refused", [])
    assert [
        {"frames": [payload[0] for payload in group.payloads], "finished": group.finished} for group in track.groups
    ] == case["groups"]
    assert (writer.groups, writer.objects) == (len(case["groups"]), len(sent))

    await writer.close()
    assert all(group.finished for group in track.groups)


def test_the_default_is_100_ms() -> None:
    assert DEFAULT_GROUP_DURATION_US == 100_000


async def test_group_duration_is_checked_and_taken_under_auto_and_duration_grouping_only() -> None:
    track = FakeTrackWriter()

    for bad in (0, -1):
        with pytest.raises(ValueError, match="group_duration_us"):
            FrameWriter(track, grouping="duration", group_duration_us=bad)

    for wrong in (1.5, "100000", True):
        with pytest.raises(TypeError, match="group_duration_us"):
            FrameWriter(track, grouping="duration", group_duration_us=wrong)  # ty: ignore[invalid-argument-type]

    with pytest.raises(ValueError, match="duration"):
        FrameWriter(track, grouping="frame", group_duration_us=100_000)
    with pytest.raises(ValueError, match="duration"):
        FrameWriter(track, grouping="keyframe", group_duration_us=100_000)

    FrameWriter(track, grouping="duration", group_duration_us=1)


async def test_no_keyframe_is_ever_needed_and_frames_without_demand_are_skipped() -> None:
    called: list[None] = []
    track = FakeTrackWriter(demand=False)
    writer: FrameWriter[Audio] = FrameWriter(track, grouping="duration", on_keyframe_needed=lambda: called.append(None))

    assert not writer.keyframe_needed
    assert await writer.write(audio(0, key=False)) == FrameOutcome("skipped")
    track.bind(True)
    assert await writer.write(audio(20_000, key=False)) == FrameOutcome("sent", group_id=0, namespace=("test",))
    assert not writer.keyframe_needed
    assert called == []


async def test_the_next_frame_opens_a_new_group_after_a_demand_change() -> None:
    track = FakeTrackWriter()
    writer: FrameWriter[Audio] = FrameWriter(track, grouping="duration")

    await writer.write(audio(0))
    await writer.write(audio(20_000))
    track.bind(True)

    # The frame that opens a group says which namespace it went out on; one that joins it does not.
    assert await writer.write(audio(40_000)) == FrameOutcome("sent", group_id=1, namespace=("test",))
    assert await writer.write(audio(60_000)) == FrameOutcome("sent", group_id=1)
    assert [len(group.objects) for group in track.groups] == [2, 2]


async def test_a_stale_frame_is_dropped_and_the_open_group_kept() -> None:
    track = FakeTrackWriter()
    writer: FrameWriter[Audio] = FrameWriter(
        track, grouping="duration", stale=lambda frame: frame.timestamp_us == 20_000
    )

    kinds = [(await writer.write(audio(timestamp))).kind for timestamp in (0, 20_000, 40_000)]

    assert kinds == ["sent", "stale", "sent"]
    assert [(len(group.objects), group.aborts) for group in track.groups] == [(2, [])]


async def test_an_interruption_is_reported_and_the_next_frame_opens_a_new_group() -> None:
    track = FakeTrackWriter()
    error = timeout_error()
    track.fail("group-write", error, on=1)
    writer: FrameWriter[Audio] = FrameWriter(track, grouping="duration")

    assert await writer.write(audio(0)) == FrameOutcome("sent", group_id=0, namespace=("test",))
    assert await writer.write(audio(20_000)) == FrameOutcome("interrupted", error=error, group_id=0)
    assert await writer.write(audio(40_000)) == FrameOutcome("sent", group_id=1, namespace=("test",))
    assert not writer.keyframe_needed


async def test_a_retirement_ends_the_writer() -> None:
    track = FakeTrackWriter()
    error = closed_error()
    track.fail("group-write", error, on=1, retire=True)
    writer: FrameWriter[Audio] = FrameWriter(track, grouping="duration")

    await writer.write(audio(0))
    assert (await writer.write(audio(20_000))).kind == "ended"
    assert await writer.write(audio(40_000)) == FrameOutcome("ended", error=error)
    assert writer.closed


async def test_a_frame_without_a_timestamp_is_refused_and_the_open_group_left_alone() -> None:
    track = FakeTrackWriter()
    writer: FrameWriter[Audio] = FrameWriter(track, grouping="duration")

    await writer.write(audio(0))

    for missing in (None, math.nan, math.inf, True, "20000"):
        with pytest.raises(TypeError, match="timestamp"):
            await writer.write(audio(missing))

    assert await writer.write(audio(20_000)) == FrameOutcome("sent", group_id=0)


async def test_no_default_backlog_bound_and_a_set_one_drops_the_oldest() -> None:
    gate = asyncio.Event()
    track = FakeTrackWriter()
    writer: FrameWriter[Audio] = FrameWriter(track, grouping="duration", max_backlog=2)

    # The first frame opens the group; the second is held inside its write.
    first = asyncio.ensure_future(writer.write(audio(0)))
    await first
    track.block = gate
    second = asyncio.ensure_future(writer.write(audio(20_000)))
    await track.blocked.wait()
    rest = [asyncio.ensure_future(writer.write(audio(timestamp))) for timestamp in (40_000, 60_000, 80_000)]
    await asyncio.sleep(0)
    gate.set()

    outcomes = [outcome.kind for outcome in await asyncio.gather(first, second, *rest)]

    assert outcomes == ["sent", "sent", "dropped", "sent", "sent"]
    # The step from 20 ms to 60 ms makes the 60 ms frame reach the span, so it FINs the group.
    assert [len(group.objects) for group in track.groups] == [3, 1]

    unbounded = FakeTrackWriter(block=asyncio.Event())
    many: FrameWriter[Audio] = FrameWriter(unbounded, grouping="duration")
    pending = [asyncio.ensure_future(many.write(audio(index * 20_000))) for index in range(50)]
    await unbounded.blocked.wait()
    await asyncio.sleep(0)
    assert many.backlog == 49
    assert unbounded.block is not None
    unbounded.block.set()
    assert all(outcome.kind == "sent" for outcome in await asyncio.gather(*pending))
    assert len(unbounded.groups) == 10


async def test_close_fins_the_open_group() -> None:
    track = FakeTrackWriter()
    writer: FrameWriter[Audio] = FrameWriter(track, grouping="duration")

    await writer.write(audio(0))
    assert not track.groups[0].finished
    await writer.close()
    assert track.groups[0].finished


async def test_a_frame_stale_once_its_group_opened_names_the_reset_group_and_its_namespace() -> None:
    track = FakeTrackWriter()
    answers = iter([False, True])
    writer: FrameWriter[Audio] = FrameWriter(track, grouping="duration", stale=lambda _: next(answers, False))

    assert await writer.write(audio(0)) == FrameOutcome("stale", group_id=0, namespace=("test",))
    assert track.groups[0].aborts == [None]
    assert await writer.write(audio(20_000)) == FrameOutcome("sent", group_id=1, namespace=("test",))


KEYFRAME_CASES = [(grouping, case) for case in VECTORS["keyframeCases"] for grouping in case["groupings"]]


@pytest.mark.parametrize(
    ("grouping", "case"), KEYFRAME_CASES, ids=[f"{grouping}: {case['name']}" for grouping, case in KEYFRAME_CASES]
)
async def test_keyframe_vector(grouping: Any, case: dict[str, Any]) -> None:
    gate = asyncio.Event()
    unawaited = case.get("unawaited", False)
    track = FakeTrackWriter(block=gate) if unawaited else FakeTrackWriter()
    options: dict[str, Any] = {} if grouping == "auto" else {"grouping": grouping}

    if "groupDurationUs" in case:
        options["group_duration_us"] = int(case["groupDurationUs"])

    # Left out for "auto", so the cases hold for the default.
    writer: FrameWriter[Audio] = FrameWriter(
        track, stale=lambda frame: case["frames"][frame.payload[0]].get("stale", False), **options
    )
    writes: list[asyncio.Future[FrameOutcome]] = []

    for index, vector in enumerate(case["frames"]):
        timestamp = int(vector["timestampUs"]) if "timestampUs" in vector else None
        frame = Audio(
            bytes([index]),
            timestamp,
            key=vector.get("key", True),
            discontinuity=vector.get("discontinuity", False),
        )

        writes.append(asyncio.ensure_future(writer.write(frame)))

        if not unawaited:
            await writes[-1]

    if unawaited:
        await track.blocked.wait()
        assert writer.backlog == len(writes) - 1
        gate.set()

    unsent = [index for index, outcome in enumerate(await asyncio.gather(*writes)) if outcome.kind != "sent"]

    assert [
        {
            "frames": [payload[0] for payload in group.payloads],
            "end": "reset" if group.aborts else "fin" if group.finished else "open",
        }
        for group in track.groups
    ] == case["groups"]
    assert unsent == case.get("unsent", [])


async def test_auto_has_no_backlog_bound_for_audio() -> None:
    gate = asyncio.Event()
    track = FakeTrackWriter(block=gate)
    writer: FrameWriter[Audio] = FrameWriter(track)

    pending = [asyncio.ensure_future(writer.write(audio(index * 20_000))) for index in range(50)]
    await track.blocked.wait()
    await asyncio.sleep(0)
    assert writer.backlog == 49
    gate.set()

    assert all(outcome.kind == "sent" for outcome in await asyncio.gather(*pending))
    assert [len(group.objects) for group in track.groups] == [5] * 10


async def test_auto_drops_the_oldest_waiting_audio_frame_at_a_given_bound_and_keeps_the_open_group() -> None:
    gate = asyncio.Event()
    track = FakeTrackWriter()
    writer: FrameWriter[Audio] = FrameWriter(track, max_backlog=2)

    await writer.write(audio(0))
    track.block = gate
    pending = [asyncio.ensure_future(writer.write(audio(time))) for time in (20_000, 40_000, 60_000, 80_000)]
    await track.blocked.wait()
    await asyncio.sleep(0)
    gate.set()

    assert [outcome.kind for outcome in await asyncio.gather(*pending)] == ["sent", "dropped", "sent", "sent"]
    assert [(len(group.objects), group.aborts) for group in track.groups] == [(4, [])]


async def test_auto_has_the_keyframe_bound_with_its_drop_from_the_first_delta() -> None:
    gate = asyncio.Event()
    track = FakeTrackWriter(block=gate)
    called: list[None] = []
    writer: FrameWriter[Audio] = FrameWriter(track, on_keyframe_needed=lambda: called.append(None))

    pending = [asyncio.ensure_future(writer.write(audio(0)))]
    await track.blocked.wait()
    pending += [asyncio.ensure_future(writer.write(audio(index * 33_333, key=False))) for index in range(1, 10)]
    await asyncio.sleep(0)
    gate.set()

    assert [outcome.kind for outcome in await asyncio.gather(*pending)] == ["dropped"] * 10
    assert called == [None]


async def test_auto_opens_a_group_with_the_next_audio_frame_after_a_demand_change() -> None:
    track = FakeTrackWriter()
    writer: FrameWriter[Audio] = FrameWriter(track)

    await writer.write(audio(0))
    track.bind(True)

    assert await writer.write(audio(20_000)) == FrameOutcome("sent", group_id=1, namespace=("test",))
    assert await writer.write(audio(40_000)) == FrameOutcome("sent", group_id=1)
    assert not writer.keyframe_needed


async def test_auto_keeps_a_group_of_keyframes_when_a_waiting_audio_frame_is_cancelled() -> None:
    gate = asyncio.Event()
    track = FakeTrackWriter()
    writer: FrameWriter[Audio] = FrameWriter(track)

    await writer.write(audio(0))
    track.block = gate
    first, second, third = (asyncio.ensure_future(writer.write(audio(time))) for time in (20_000, 40_000, 60_000))
    await track.blocked.wait()
    await asyncio.sleep(0)
    second.cancel()
    await asyncio.sleep(0)
    gate.set()

    assert [(await first).kind, (await third).kind] == ["sent", "sent"]
    assert [(len(group.objects), group.aborts) for group in track.groups] == [(3, [])]


async def test_a_cancelled_delta_ends_the_group_as_under_keyframe_grouping() -> None:
    gate = asyncio.Event()
    track = FakeTrackWriter(block=gate)
    writer: FrameWriter[Audio] = FrameWriter(track)

    first = asyncio.ensure_future(writer.write(audio(0)))
    await track.blocked.wait()
    second, third, fourth = (
        asyncio.ensure_future(writer.write(audio(time, key=key)))
        for time, key in ((20_000, False), (40_000, True), (60_000, False))
    )
    await asyncio.sleep(0)
    second.cancel()
    await asyncio.sleep(0)
    gate.set()

    assert [outcome.kind for outcome in await asyncio.gather(first, third, fourth)] == ["sent"] * 3
    assert [len(group.objects) for group in track.groups] == [1, 2]


EVERY_20_MS = [index * 20 for index in range(500)]
CODE = "CAPRID_RELAY_FRAME_GROUPING_RATE"


async def drive(
    monkeypatch: pytest.MonkeyPatch,
    writer: FrameWriter[Audio],
    times: Sequence[int],
    key_every: int = 1,
    media_times: bool = True,
) -> list[tuple[int, warnings.WarningMessage]]:
    """Write frames at the given times, and return each warning with the index of the frame it came with."""
    now = 0.0
    monkeypatch.setattr(media, "monotonic_ms", lambda: now)
    warned: list[tuple[int, warnings.WarningMessage]] = []

    for index, time in enumerate(times):
        now = float(time)

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            await writer.write(audio(time * 1000 if media_times else None, key=index % key_every == 0))

        warned += [(index, warning) for warning in caught]

    return warned


@pytest.mark.parametrize("case", VECTORS["frameRates"], ids=[case["name"] for case in VECTORS["frameRates"]])
async def test_frame_rate_vector(case: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> None:
    track = FakeTrackWriter()
    times = [
        int(run["startMs"]) + index * int(run["everyMs"]) for run in case["runs"] for index in range(int(run["count"]))
    ]

    grouping = case.get("grouping", "frame")
    duration = int(case["groupDurationUs"]) if "groupDurationUs" in case else None
    writer: FrameWriter[Audio] = FrameWriter(track, grouping=grouping, group_duration_us=duration)
    warned = await drive(monkeypatch, writer, times, case.get("keyEvery", 1), case.get("mediaTimes", True))

    expected = case["warning"]
    assert [index for index, _ in warned] == ([] if expected is None else [expected["frame"]])
    assert writer.objects == len(times)

    if expected is not None:
        warning = warned[0][1]
        message = str(warning.message)
        assert warning.category is RuntimeWarning
        # The code opens the message, so a warnings filter can match it.
        assert message.startswith(f"{CODE}: ")
        assert f"{expected['groupsPerSecond']} groups a second" in message
        assert f'grouping="{grouping}"' in message
        assert 'grouping="duration"' in message
        # It points at the application's write call.
        assert warning.filename == __file__


async def test_each_writer_gives_the_rate_warning_once(monkeypatch: pytest.MonkeyPatch) -> None:
    for _ in range(2):
        warned = await drive(monkeypatch, FrameWriter(FakeTrackWriter(), grouping="frame"), EVERY_20_MS)
        assert [index for index, _ in warned] == [150]


async def test_the_rate_warning_counts_only_groups_opened(monkeypatch: pytest.MonkeyPatch) -> None:
    writer: FrameWriter[Audio] = FrameWriter(FakeTrackWriter(demand=False), grouping="frame")

    assert await drive(monkeypatch, writer, EVERY_20_MS) == []


async def test_the_sdks_own_writers_never_give_the_rate_warning(monkeypatch: pytest.MonkeyPatch) -> None:
    writer: FrameWriter[Audio] = _UnwarnedFrameWriter(FakeTrackWriter())

    assert await drive(monkeypatch, writer, EVERY_20_MS) == []
    assert writer.groups == len(EVERY_20_MS)


async def test_a_filter_that_makes_the_rate_warning_an_error_does_not_stop_media(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = 0.0
    monkeypatch.setattr(media, "monotonic_ms", lambda: now)
    reported: list[dict[str, Any]] = []
    asyncio.get_running_loop().set_exception_handler(lambda _, context: reported.append(context))
    track = FakeTrackWriter()
    writer: FrameWriter[Audio] = FrameWriter(track, grouping="frame")

    with warnings.catch_warnings():
        warnings.simplefilter("error")

        for time in EVERY_20_MS:
            now = float(time)
            assert (await writer.write(audio(None))).kind == "sent"

    assert [type(context["exception"]) for context in reported] == [RuntimeWarning]
    assert all(group.finished for group in track.groups)


async def test_a_rate_warning_hook_that_raises_does_not_touch_the_frame(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = 0.0
    late = False
    finished: list[bool] = []
    track = FakeTrackWriter()

    def broken(*_: object, **__: object) -> None:
        nonlocal late
        late = True
        finished.append(track.groups[-1].finished)
        raise OSError("broken warning hook")

    monkeypatch.setattr(media, "monotonic_ms", lambda: now)
    reported: list[dict[str, Any]] = []
    asyncio.get_running_loop().set_exception_handler(lambda _, context: reported.append(context))
    writer: FrameWriter[Audio] = FrameWriter(track, grouping="frame", stale=lambda _: late)

    with warnings.catch_warnings():
        warnings.simplefilter("always")
        monkeypatch.setattr(warnings, "showwarning", broken)

        for time in EVERY_20_MS[:151]:
            now = float(time)
            assert (await writer.write(audio(None))).kind == "sent"

    assert finished == [True]
    assert [type(context["exception"]) for context in reported] == [OSError]
