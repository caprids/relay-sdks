"""The frame reader over a real sequencer: events in, frames out in decode order, polled again when a wait ends."""

import asyncio
import inspect
from collections.abc import AsyncIterator, Coroutine
from dataclasses import dataclass, field, replace
from unittest.mock import patch

import pytest
from core_helpers.waiting import wait_for
from relay_helpers.relay_hub import RelayHub, create_relay_hub

from caprid_relay import (
    RelayGroupWriter,
    RelaySubscriber,
    RelaySubscriptionHandlers,
    RelayTrackWriter,
    connect_relay_publisher,
    connect_relay_subscriber,
)
from caprid_relay.media import FrameReader
from caprid_relay.supervised_subscriber import WantSwitchedInfo
from moq_core import KeyValuePair, MoqtObject, SubgroupEnd, SubgroupReset, SubscribeOk
from moq_media import LOC_TIMESCALE, LOC_TIMESTAMP, FrameSequencer, PlayoutClock, SequencedFrame


def obj(group: int, object_id: int, timestamp_us: int) -> MoqtObject:
    return MoqtObject(
        group_id=group,
        object_id=object_id,
        subgroup_id=0,
        properties=[KeyValuePair(LOC_TIMESTAMP, timestamp_us)],
        payload=bytes([group % 256, object_id % 256]),
    )


def ids(frames: list[SequencedFrame]) -> list[tuple[int, int, str | None]]:
    return [(f.group_id, f.object_id, f.discontinuity) for f in frames]


def ok(track_properties: list[KeyValuePair]) -> SubscribeOk:
    return SubscribeOk(track_alias=1, track_properties=track_properties)


async def take(reader: FrameReader[SequencedFrame], count: int) -> list[SequencedFrame]:
    out: list[SequencedFrame] = []
    async for frame in reader:
        out.append(frame)
        if len(out) == count:
            break
    return out


class Clock:
    """A clock whose time is the event loop's, so a reader's timer and the playout position agree."""

    def __call__(self) -> int:
        return round(asyncio.get_running_loop().time() * 1_000_000)


async def test_delivers_interleaved_groups_in_decode_order() -> None:
    clock = PlayoutClock(now_us=Clock())
    clock.due(0)
    reader = FrameReader(FrameSequencer(clock))
    handlers = reader.subscription_handlers()
    assert handlers.on_object is not None and handlers.on_subgroup_end is not None
    handlers.on_object(obj(0, 0, 0))
    handlers.on_object(obj(1, 0, 1_000_000))
    handlers.on_object(obj(0, 1, 33_333))
    handlers.on_subgroup_end(SubgroupEnd(group_id=0, subgroup_id=0, end_of_group=True))
    assert ids(await take(reader, 3)) == [(0, 0, None), (0, 1, None), (1, 0, None)]


async def test_polls_again_when_a_wait_ends() -> None:
    clock = PlayoutClock(now_us=Clock(), target_latency_us=50_000)
    clock.due(0)
    reader = FrameReader(FrameSequencer(clock))
    handlers = reader.subscription_handlers()
    assert handlers.on_object is not None
    handlers.on_object(obj(0, 0, 0))
    # Lead 40_000 µs is below the 50_000 µs target, so the cursor's gap-wait deadline fires before resync forward
    # would, exercising the frame reader's poll-again-on-a-timer path.
    handlers.on_object(obj(1, 0, 40_000))
    frames = await asyncio.wait_for(take(reader, 2), 1)
    assert ids(frames) == [(0, 0, None), (1, 0, "gap")]


async def test_resyncs_forward_through_a_mid_group_hole_when_a_newer_keyframe_is_more_than_target_ahead() -> None:
    # A fixed clock: the keyframe's lead over the position must not shrink while the event loop schedules the poll.
    clock = PlayoutClock(now_us=lambda: 0, target_latency_us=50_000)
    clock.due(0)
    reader = FrameReader(FrameSequencer(clock))
    handlers = reader.subscription_handlers()
    assert handlers.on_object is not None
    handlers.on_object(obj(0, 0, 0))
    # A mid-group hole (object 1 of group 0 is missing) with a newer group's keyframe 60_000 µs ahead of the
    # position—10_000 µs beyond the 50_000 µs target—resyncs forward; the keyframe is delivered in a poll of its
    # own marked `resync`, so the stall does not become lasting latency.
    handlers.on_object(obj(1, 0, 60_000))
    frames = await asyncio.wait_for(take(reader, 2), 1)
    assert ids(frames) == [(0, 0, None), (1, 0, "resync")]


async def test_reads_timestamps_through_the_track_properties() -> None:
    reader = FrameReader(FrameSequencer(PlayoutClock()))
    handlers = reader.subscription_handlers()
    assert handlers.on_subscribed is not None and handlers.on_object is not None
    handlers.on_subscribed(ok([KeyValuePair(LOC_TIMESCALE, 1000)]))
    handlers.on_object(obj(0, 0, 5))
    assert (await take(reader, 1))[0].timestamp_us == 5000


async def test_a_restart_and_a_move_start_over_and_reach_the_application() -> None:
    seen: list[str] = []
    reader = FrameReader(FrameSequencer(PlayoutClock()))
    handlers = reader.want_handlers(
        on_restarted=lambda reason, _namespace: seen.append(reason), on_switched=lambda _info: seen.append("moved")
    )
    assert handlers.on_object is not None and handlers.on_restarted is not None and handlers.on_switched is not None
    handlers.on_object(obj(7, 0, 0))
    frames = await take(reader, 1)
    handlers.on_restarted("stale", ("a",))
    handlers.on_object(obj(2, 0, 100))
    frames += await take(reader, 1)
    handlers.on_switched(WantSwitchedInfo(("a",), "video", ("b",), "video", ok([KeyValuePair(LOC_TIMESCALE, 1000)])))
    handlers.on_object(obj(0, 0, 1))
    frames += await take(reader, 1)
    assert ids(frames) == [(7, 0, None), (2, 0, "restart"), (0, 0, "restart")]
    assert frames[2].timestamp_us == 1000
    assert seen == ["stale", "moved"]


async def test_a_later_subscription_after_reading_one_starts_over_so_the_new_track_is_not_judged_behind() -> None:
    # A want handed the same reader again, for another track (one simulcast layer, then another): group IDs count per
    # track, so the new one's may sit far below the old one's.
    sequencer = FrameSequencer(PlayoutClock())
    reader = FrameReader(sequencer)
    handlers = reader.want_handlers()
    assert handlers.on_subscribed is not None and handlers.on_object is not None
    assert handlers.on_subgroup_end is not None

    def read_groups(groups: list[int], start_us: int) -> None:
        assert handlers.on_object is not None and handlers.on_subgroup_end is not None
        for index, group in enumerate(groups):
            handlers.on_object(obj(group, 0, start_us + index * 1_000_000))
            handlers.on_object(obj(group, 1, start_us + index * 1_000_000 + 33_333))
            handlers.on_subgroup_end(SubgroupEnd(group_id=group, subgroup_id=0, end_of_group=True))

    handlers.on_subscribed(ok([]), ("a",), "video-mid")  # ty: ignore[too-many-positional-arguments]
    read_groups([300, 301], 0)
    assert len(await asyncio.wait_for(take(reader, 4), 1)) == 4
    handlers.on_subscribed(ok([]), ("a",), "video-hi")  # ty: ignore[too-many-positional-arguments]
    read_groups([140, 141, 142], 600_000_000)
    assert sequencer.stats.behind == 0
    assert ids(await asyncio.wait_for(take(reader, 6), 1)) == [
        (140, 0, "restart"),
        (140, 1, None),
        (141, 0, None),
        (141, 1, None),
        (142, 0, None),
        (142, 1, None),
    ]


def test_does_not_start_over_at_the_first_subscription_or_at_one_right_after_a_restart() -> None:
    sequencer = FrameSequencer(PlayoutClock())
    reader = FrameReader(sequencer)
    handlers = reader.want_handlers()
    assert handlers.on_subscribed is not None and handlers.on_object is not None
    assert handlers.on_restarted is not None
    with patch.object(sequencer, "restart", wraps=sequencer.restart) as restart:
        handlers.on_subscribed(ok([]), ("a",), "video")  # ty: ignore[too-many-positional-arguments]
        assert restart.call_count == 0
        handlers.on_object(obj(0, 0, 0))
        handlers.on_restarted("stale", ("a",))
        handlers.on_subscribed(ok([]), ("a",), "video")  # ty: ignore[too-many-positional-arguments]
        assert restart.call_count == 1
        handlers.on_object(obj(5, 0, 0))
        handlers.on_subscribed(ok([]), ("a",), "video")
        assert restart.call_count == 2


@pytest.mark.parametrize(
    ("name", "args"),
    [
        ("on_subscribed", (ok([]), ("a",), "video")),
        ("on_restarted", ("stale", ("a",))),
        ("on_switched", (WantSwitchedInfo(("a",), "video", ("b",), "video", ok([])),)),
    ],
)
def test_a_wants_wrapped_callbacks_are_held_to_the_synchronous_callback_policy(
    name: str, args: tuple[object, ...]
) -> None:
    # The want's own guard sees only the reader's wrapper, so the reader guards the application's callback itself.
    reader = FrameReader(FrameSequencer(PlayoutClock()))

    async def declared_async(*_args: object) -> None:
        pass

    with pytest.raises(TypeError, match=f"{name} must be synchronous"):
        reader.want_handlers(**{name: declared_async})  # ty: ignore[invalid-argument-type]
    returned: list[Coroutine[object, object, None]] = []

    def returns_awaitable(*args: object) -> Coroutine[object, object, None]:
        returned.append(declared_async(*args))
        return returned[-1]

    wrapped = getattr(reader.want_handlers(**{name: returns_awaitable}), name)  # ty: ignore[invalid-argument-type]
    assert wrapped is not None
    with pytest.warns(RuntimeWarning, match=f"{name} returned an awaitable"):
        wrapped(*args)
    # Closed, never left to warn that it was not awaited.
    assert len(returned) == 1 and inspect.getcoroutinestate(returned[0]) == inspect.CORO_CLOSED


async def test_a_reset_group_is_passed_over() -> None:
    clock = PlayoutClock(now_us=Clock())
    clock.due(0)
    reader = FrameReader(FrameSequencer(clock))
    handlers = reader.subscription_handlers()
    assert handlers.on_object is not None and handlers.on_subgroup_reset is not None
    handlers.on_object(obj(0, 0, 0))
    handlers.on_object(obj(1, 0, 1_000_000))
    handlers.on_subgroup_reset(SubgroupReset(group_id=0, error=ConnectionResetError()))
    assert ids(await take(reader, 2)) == [(0, 0, None), (1, 0, "gap")]


async def test_close_ends_iteration_and_ignores_later_events() -> None:
    clock = PlayoutClock(now_us=Clock())
    clock.due(0)
    reader = FrameReader(FrameSequencer(clock))
    handlers = reader.subscription_handlers()
    assert handlers.on_object is not None
    handlers.on_object(obj(0, 0, 0))
    handlers.on_object(obj(1, 0, 1_000_000))
    pending = asyncio.ensure_future(take(reader, 5))
    await asyncio.sleep(0)
    reader.close()
    handlers.on_object(obj(0, 1, 33_333))
    assert ids(await asyncio.wait_for(pending, 1)) == [(0, 0, None)]
    assert reader.closed


async def test_releases_held_frames_once_the_clock_anchors_with_no_further_event() -> None:
    clock = PlayoutClock(now_us=Clock(), target_latency_us=50_000)
    reader = FrameReader(FrameSequencer(clock))
    handlers = reader.subscription_handlers()
    assert handlers.on_object is not None
    handlers.on_object(obj(0, 0, 0))
    handlers.on_object(obj(1, 0, 60_000))
    assert ids(await take(reader, 1)) == [(0, 0, None)]
    pending = asyncio.ensure_future(take(reader, 1))
    await asyncio.sleep(0.01)  # the read is waiting, with the clock still idle
    clock.due(0)  # the player shows the first frame: the clock anchors, and no further event comes
    assert ids(await asyncio.wait_for(pending, 1)) == [(1, 0, "gap")]


async def test_notices_another_track_resetting_the_shared_clock_before_its_own_wait_ends() -> None:
    clock = PlayoutClock(now_us=Clock())
    clock.due(5_000_000)
    reader = FrameReader(FrameSequencer(clock))
    handlers = reader.subscription_handlers()
    assert handlers.on_object is not None
    handlers.on_object(obj(1, 0, 2_000_000))  # 3 s late: held as a resync candidate, with a 2 s wait
    pending = asyncio.ensure_future(take(reader, 1))
    await asyncio.sleep(0.01)  # the read is waiting on that wait
    clock.reset()  # the other track resyncs; no further event reaches this reader
    assert ids(await asyncio.wait_for(pending, 0.5)) == [(1, 0, None)]


async def test_a_slow_reader_gets_fresh_audio_rather_than_a_backlog() -> None:
    now = [0]
    clock = PlayoutClock(now_us=lambda: now[0])
    clock.report_audio(0)
    reader = FrameReader(FrameSequencer(clock, grouping="frame"))
    handlers = reader.subscription_handlers()
    assert handlers.on_object is not None
    # On time as they arrive, while the application is not reading.
    for index in range(100):
        now[0] = index * 20_000
        handlers.on_object(obj(index, 0, index * 20_000 + 100_000))
    now[0] = 5_000_000
    clock.report_audio(5_000_000)
    handlers.on_object(obj(100, 0, 5_100_000))
    assert ids(await take(reader, 1)) == [(100, 0, None)]


@pytest.mark.parametrize("name", ["subscription_handlers", "want_handlers"])
def test_handlers_need_no_running_loop_until_an_event(name: str) -> None:
    reader = FrameReader(FrameSequencer(PlayoutClock()))
    assert getattr(reader, name)() is not None


async def test_a_restart_drops_what_was_not_read_yet() -> None:
    reader = FrameReader(FrameSequencer(PlayoutClock()))
    handlers = reader.want_handlers()
    assert handlers.on_object is not None and handlers.on_restarted is not None
    for object_id in range(3):
        handlers.on_object(obj(4, object_id, object_id * 33_333))
    assert ids(await take(reader, 1)) == [(4, 0, None)]
    handlers.on_restarted("stale", ("a",))
    handlers.on_object(obj(0, 0, 1_000_000))
    assert ids(await take(reader, 1)) == [(0, 0, "restart")]


async def test_a_partly_read_burst_is_judged_when_read() -> None:
    now = [0]
    clock = PlayoutClock(now_us=lambda: now[0])
    clock.report_audio(0)
    reader = FrameReader(FrameSequencer(clock, grouping="frame"))
    handlers = reader.subscription_handlers()
    assert handlers.on_object is not None
    handlers.on_object(obj(0, 0, 100_000))
    handlers.on_object(obj(1, 0, 120_000))
    assert ids(await take(reader, 1)) == [(0, 0, None)]
    now[0] = 5_000_000
    clock.report_audio(5_000_000)
    handlers.on_object(obj(2, 0, 5_100_000))
    assert ids(await take(reader, 1)) == [(2, 0, "gap")]


HUB_URL = "https://relay.example.com/moq"
HUB_NAMESPACE = ["testing", "video"]


@pytest.fixture
async def hub_connection() -> AsyncIterator[tuple[RelayHub, RelayTrackWriter, RelaySubscriber]]:
    hub = create_relay_hub()
    publisher = await connect_relay_publisher(HUB_URL, namespace=HUB_NAMESPACE, create_transport=hub.connect_publisher)
    subscriber = await connect_relay_subscriber(HUB_URL, create_transport=hub.connect_subscriber)
    try:
        yield hub, publisher.register_track("video"), subscriber
    finally:
        subscriber.close()
        await publisher.close()
        hub.destroy()


@dataclass
class HubReading:
    sequencer: FrameSequencer
    reader: FrameReader[SequencedFrame]
    ends: list[int] = field(default_factory=list)
    resets: list[int] = field(default_factory=list)


def read_through_hub(subscriber: RelaySubscriber) -> HubReading:
    """Subscribe through a frame reader, recording the group ends and resets it was handed."""
    sequencer = FrameSequencer(PlayoutClock())
    reading = HubReading(sequencer, FrameReader(sequencer))
    handlers = reading.reader.subscription_handlers()
    on_end, on_reset = handlers.on_subgroup_end, handlers.on_subgroup_reset
    assert on_end is not None and on_reset is not None

    def ended(info: SubgroupEnd) -> None:
        reading.ends.append(info.group_id)
        on_end(info)

    def reset(info: SubgroupReset) -> None:
        reading.resets.append(info.group_id)
        on_reset(info)

    subscriber.subscribe(HUB_NAMESPACE, "video", replace(handlers, on_subgroup_end=ended, on_subgroup_reset=reset))
    return reading


async def write_group(track: RelayTrackWriter, count: int) -> RelayGroupWriter:
    group = await track.open_group()
    for object_id in range(count):
        await group.write(bytes([object_id]), properties=[KeyValuePair(LOC_TIMESTAMP, object_id * 33_333)])
    return group


async def test_reads_every_frame_of_a_keyframe_group_the_hub_forwards_on_one_stream_ended_once(
    hub_connection: tuple[RelayHub, RelayTrackWriter, RelaySubscriber],
) -> None:
    # #339: the hub forwarded each object on a subgroup stream of its own and FINed it, so the reader took the group
    # as ended after its keyframe and dropped every later frame as behind.
    _, track, subscriber = hub_connection
    reading = read_through_hub(subscriber)
    group = await write_group(track, 10)
    await group.close()
    frames = await asyncio.wait_for(take(reading.reader, 10), 5)
    await wait_for(lambda: reading.ends == [0])
    assert [frame.object_id for frame in frames] == list(range(10))
    assert reading.sequencer.stats.late == 0
    assert reading.resets == []


async def test_resets_the_group_stream_when_the_publisher_resets_the_group(
    hub_connection: tuple[RelayHub, RelayTrackWriter, RelaySubscriber],
) -> None:
    _, track, subscriber = hub_connection
    reading = read_through_hub(subscriber)
    group = await write_group(track, 3)
    await asyncio.wait_for(take(reading.reader, 3), 5)
    group.abort()
    await wait_for(lambda: reading.resets == [0])
    assert reading.ends == []


async def test_replays_an_ended_group_and_its_end_to_a_later_subscriber(
    hub_connection: tuple[RelayHub, RelayTrackWriter, RelaySubscriber],
) -> None:
    hub, track, subscriber = hub_connection
    hub.subscribe_upstream("video")
    group = await write_group(track, 10)
    await group.close()
    await wait_for(lambda: hub.object_count("video") == 10)
    reading = read_through_hub(subscriber)
    frames = await asyncio.wait_for(take(reading.reader, 10), 5)
    await wait_for(lambda: reading.ends == [0])
    assert [frame.object_id for frame in frames] == list(range(10))


async def test_reads_a_later_subscription_of_another_track_numbered_below_the_first_on_the_same_reader() -> None:
    # A reader kept across subscriptions (a want for one simulcast layer, then another) relies on each subscription's
    # objects following its on_subscribed: the session holds a data stream that outraces SUBSCRIBE_OK until it is
    # accepted. Here the second subscription's group arrives replayed from the relay's cache, at its acceptance.
    hub = create_relay_hub()
    publisher = await connect_relay_publisher(HUB_URL, namespace=HUB_NAMESPACE, create_transport=hub.connect_publisher)
    subscriber = await connect_relay_subscriber(HUB_URL, create_transport=hub.connect_subscriber)
    try:
        mid, hi = publisher.register_track("video-mid"), publisher.register_track("video-hi")
        sequencer = FrameSequencer(PlayoutClock())
        reader: FrameReader[SequencedFrame] = FrameReader(sequencer)
        order: list[str] = []
        base = reader.subscription_handlers()
        assert base.on_subscribed is not None and base.on_object is not None
        on_subscribed, on_object = base.on_subscribed, base.on_object

        def handlers(track: str) -> RelaySubscriptionHandlers:
            def subscribed(info: SubscribeOk) -> None:
                order.append(f"{track} subscribed")
                on_subscribed(info)

            def arrived(obj: MoqtObject) -> None:
                order.append(f"{track} object")
                on_object(obj)

            return replace(base, on_subscribed=subscribed, on_object=arrived)

        first = subscriber.subscribe(HUB_NAMESPACE, "video-mid", handlers("mid"))
        await first.subscribed
        for _ in range(3):
            await (await write_group(mid, 2)).close()
        frames = await asyncio.wait_for(take(reader, 6), 5)
        assert [frame.group_id for frame in frames] == [0, 0, 1, 1, 2, 2]
        first.cancel()

        hub.subscribe_upstream("video-hi")
        await (await write_group(hi, 2)).close()
        await wait_for(lambda: hub.object_count("video-hi") == 2)
        subscriber.subscribe(HUB_NAMESPACE, "video-hi", handlers("hi"))
        frames = await asyncio.wait_for(take(reader, 2), 5)
        assert [event for event in order if event.startswith("hi")] == ["hi subscribed", "hi object", "hi object"]
        assert sequencer.stats.behind == 0
        assert ids(frames) == [(0, 0, "restart"), (0, 1, None)]
    finally:
        subscriber.close()
        await publisher.close()
        hub.destroy()
