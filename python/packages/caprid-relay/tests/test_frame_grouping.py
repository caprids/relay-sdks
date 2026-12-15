"""Duration grouping, the frame writer's mapping for audio, and the shared vectors in
"spec/vectors/frame-grouping.json" that both SDKs run, so the group boundaries cannot drift between them."""

from __future__ import annotations

import asyncio
import json
import math
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from relay_helpers.fake_track_writer import FakeTrackWriter, closed_error, timeout_error

from caprid_relay.media import DEFAULT_GROUP_DURATION_US, FrameOutcome, FrameWriter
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


async def test_group_duration_is_checked_and_taken_under_duration_grouping_only() -> None:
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
        FrameWriter(track, group_duration_us=100_000)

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
