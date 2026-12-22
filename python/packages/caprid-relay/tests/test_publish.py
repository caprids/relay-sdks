"""``connect_relay_publisher`` behavior against the in-memory relay hub, ported from the TypeScript SDK tests."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from typing import Any

import pytest
from core_helpers.raw_peer import open_raw_request
from core_helpers.transport_pair import create_transport_pair, with_server_request_ids
from core_helpers.waiting import wait_for
from relay_helpers.relay_hub import (
    ObservedNamespaceDone,
    ObservedSubscribeFin,
    RelayHub,
    create_relay_hub,
    read_control_frame,
)

from caprid_relay import (
    CancellationToken,
    Closed,
    ConnectingTransport,
    RelayError,
    RelayGroupWriter,
    RelayPublisher,
    RelaySubscriber,
    RelaySubscriptionHandlers,
    connect_relay_publisher,
    connect_relay_subscriber,
    read_json,
    read_text,
)
from caprid_relay._validation import MAX_RELAY_OBJECT_PROPERTIES_LENGTH
from moq_core import KeyValuePair, MoqtObject
from moq_core.bytes import StreamReader
from moq_core.control_messages import (
    MOQT_PROTOCOL_IDS,
    Location,
    MessageParameters,
    MoqtProtocolId,
    Publish,
    RequestError,
    RequestOk,
    TrackStatus,
    encode_publish,
    encode_track_status,
)

NAMESPACE = ["testing", "data"]
URL = "https://relay.example.com/moq"

Cleanup = list[Callable[[], Awaitable[None] | None]]


@pytest.fixture
async def cleanup() -> AsyncIterator[Cleanup]:
    steps: Cleanup = []
    yield steps

    for dispose in reversed(steps):
        result = dispose()

        if result is not None:
            await result


def completed() -> asyncio.Future[None]:
    future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
    future.set_result(None)
    return future


async def connect_hub(cleanup: Cleanup) -> tuple[RelayHub, RelayPublisher, RelaySubscriber]:
    hub = create_relay_hub()
    cleanup.append(hub.destroy)
    publisher = await connect_relay_publisher(URL, namespace=NAMESPACE, create_transport=hub.connect_publisher)
    subscriber = await connect_relay_subscriber(URL, create_transport=hub.connect_subscriber)
    cleanup.append(subscriber.close)
    cleanup.append(publisher.close)
    return hub, publisher, subscriber


class Received:
    def __init__(self, subscriber: RelaySubscriber, track: str) -> None:
        self.objects: list[MoqtObject] = []
        self.done: list[Any] = []
        self.subscription = subscriber.subscribe(
            NAMESPACE,
            track,
            RelaySubscriptionHandlers(on_object=self.objects.append, on_publisher_done=self.done.append),
        )


class TestConnectRelayPublisher:
    @pytest.mark.parametrize(
        "values",
        [
            (-1, 0),
            (1.5, 0),
            (True, b"x"),
            (2**64, 0),
            (2, -1),
            (2, 1.5),
            (2, True),
            (2, 2**64),
            (2, b"x"),
            (3, "abc"),
            (3, [1, 2]),
            (3, 3),
        ],
    )
    async def test_rejects_invalid_properties_before_registering_or_taking_the_write_slot(
        self, cleanup: Cleanup, values: tuple[Any, Any]
    ) -> None:
        prop = KeyValuePair(*values)
        _, publisher, subscriber = await connect_hub(cleanup)
        with pytest.raises(TypeError, match="Property 0"):
            publisher.register_track("events", track_properties=[prop])
        events = publisher.register_track("events")
        received = Received(subscriber, "events")
        await wait_for(lambda: events.has_demand)
        with pytest.raises(TypeError, match="Property 0"):
            await events.write(b"bad", properties=[prop])
        assert not events.closed
        group = await events.open_group()
        with pytest.raises(TypeError, match="Property 0"):
            await group.write(b"bad", properties=[prop])
        assert not group.closed
        await group.write(b"good", properties=[KeyValuePair(2, 2**64 - 1)])
        await group.close()
        await events.write(b"after")
        await wait_for(lambda: len(received.objects) == 2)
        assert [obj.payload for obj in received.objects] == [b"good", b"after"]

    async def test_copies_only_the_property_buffer_view_and_keeps_numeric_boundaries(self, cleanup: Cleanup) -> None:
        _, publisher, subscriber = await connect_hub(cleanup)
        events = publisher.register_track("events")
        backing = bytearray(b"abcd")
        view: Any = memoryview(backing)[1:3]
        writing = asyncio.create_task(events.write(b"data", properties=[KeyValuePair(2**64 - 1, view)]))
        await asyncio.sleep(0)
        backing[:] = b"xxxx"
        received = Received(subscriber, "events")
        await writing
        await wait_for(lambda: len(received.objects) == 1)
        assert received.objects[0].properties == [KeyValuePair(2**64 - 1, b"bc")]

    async def test_publishes_raw_binary_data_through_a_soliciting_relay_into_the_sdk_subscriber(
        self, cleanup: Cleanup
    ) -> None:
        hub, publisher, subscriber = await connect_hub(cleanup)
        events = publisher.register_track("events")
        received = Received(subscriber, "events")
        payload = bytes([0xFF, 0, 0x80, 1])

        await events.write(payload)
        await wait_for(lambda: len(received.objects) == 1)
        obj = received.objects[0]
        assert (obj.group_id, obj.object_id, obj.properties, obj.payload) == (0, 0, [], payload)
        assert hub.subscribes == ["events"]
        assert hub.publisher_connections() == 1

    async def test_publishes_sequential_objects_and_an_empty_payload_with_explicit_object_properties(
        self, cleanup: Cleanup
    ) -> None:
        _, publisher, subscriber = await connect_hub(cleanup)
        events = publisher.register_track("events")
        received = Received(subscriber, "events")
        properties = [KeyValuePair(2, 7), KeyValuePair(3, bytes([0xFF, 2]))]

        await events.write(bytes([1]), properties=properties)
        await events.write(bytes([2]))
        await events.write(b"")
        await wait_for(lambda: len(received.objects) == 3)
        assert sorted(obj.group_id for obj in received.objects) == [0, 1, 2]
        assert next(obj for obj in received.objects if obj.group_id == 0).properties == properties
        assert next(obj for obj in received.objects if obj.group_id == 2).payload == b""

    async def test_copies_payload_and_property_bytes_while_a_write_waits_for_relay_demand(
        self, cleanup: Cleanup
    ) -> None:
        _, publisher, subscriber = await connect_hub(cleanup)
        events = publisher.register_track("events")
        payload = bytearray([7])
        prop = bytearray([8])
        writing = asyncio.ensure_future(events.write(bytes(payload), properties=[KeyValuePair(3, bytes(prop))]))
        await asyncio.sleep(0)

        payload[0] = 0
        prop[0] = 0
        received = Received(subscriber, "events")
        await writing
        await wait_for(lambda: len(received.objects) == 1)
        assert received.objects[0].payload == bytes([7])
        assert received.objects[0].properties == [KeyValuePair(3, bytes([8]))]

    async def test_ends_one_track_with_a_clean_fin_while_another_published_track_keeps_working(
        self, cleanup: Cleanup
    ) -> None:
        hub, publisher, subscriber = await connect_hub(cleanup)
        one = publisher.register_track("one")
        two = publisher.register_track("two")
        received_one = Received(subscriber, "one")
        received_two = Received(subscriber, "two")

        await one.write(bytes([1]))
        await two.write(bytes([2]))
        one.close()
        one.close()
        await wait_for(lambda: len(received_one.done) == 1)
        await two.write(bytes([3]))
        await wait_for(lambda: len(received_two.objects) == 2)
        assert ObservedSubscribeFin("one") in hub.track_ends

        with pytest.raises(RelayError) as failure:
            await one.write(bytes([4]))
        assert failure.value.code == "CLOSED"
        assert failure.value.phase == "waiting-for-demand"

    async def test_aborts_one_track_as_failed_failing_its_open_group_while_another_track_keeps_working(
        self, cleanup: Cleanup
    ) -> None:
        hub, publisher, subscriber = await connect_hub(cleanup)
        one = publisher.register_track("one")
        two = publisher.register_track("two")
        received_one = Received(subscriber, "one")
        received_two = Received(subscriber, "two")

        await one.write(bytes([1]))
        await two.write(bytes([2]))
        await wait_for(lambda: len(received_one.objects) == 1)
        group = await one.open_group()
        failure = RuntimeError("source failed mid-range")
        one.abort(failure)
        one.abort()
        # A close after the abort does not turn the failure into a clean end.
        one.close()
        assert one.closed
        assert not one.has_demand
        assert group.closed

        with pytest.raises(RuntimeError) as raised:
            await group.write(bytes([9]))
        assert raised.value is failure

        await wait_for(lambda: len(received_one.done) == 1)
        assert received_one.done[0].status_code == 0x0
        assert ObservedSubscribeFin("one") in hub.track_ends

        with pytest.raises(RelayError) as closed:
            await one.write(bytes([4]))
        assert closed.value.code == "CLOSED"
        assert closed.value.phase == "waiting-for-demand"

        await two.write(bytes([3]))
        await wait_for(lambda: len(received_two.objects) == 2)
        two.close()
        await wait_for(lambda: len(received_two.done) == 1)
        assert received_two.done[0].status_code == 0x2

    async def test_ignores_abort_after_close_because_the_track_already_ended_cleanly(self, cleanup: Cleanup) -> None:
        _, publisher, subscriber = await connect_hub(cleanup)
        track = publisher.register_track("one")
        received = Received(subscriber, "one")

        await track.write(bytes([1]))
        track.close()
        track.abort(RuntimeError("too late"))
        await wait_for(lambda: len(received.done) == 1)
        assert received.done[0].status_code == 0x2

    async def test_bounds_a_write_waiting_for_demand_and_can_publish_a_later_write_after_the_timeout(
        self, cleanup: Cleanup
    ) -> None:
        _, publisher, subscriber = await connect_hub(cleanup)
        events = publisher.register_track("events", write_timeout=0.05)

        with pytest.raises(RelayError) as failure:
            await events.write(bytes([1]))
        assert failure.value.code == "WRITE_TIMEOUT"
        assert failure.value.phase == "waiting-for-demand"

        # Nothing was bound, so the track is still live and the next write can wait for demand again.
        assert not events.closed
        received = Received(subscriber, "events")
        await events.write(bytes([2]))
        await wait_for(lambda: len(received.objects) == 1)
        assert received.objects[0].payload == bytes([2])

    async def test_rejects_concurrent_writes_instead_of_accumulating_an_unbounded_queue(self, cleanup: Cleanup) -> None:
        _, publisher, _ = await connect_hub(cleanup)
        events = publisher.register_track("events")
        writing = asyncio.ensure_future(events.write(bytes([1])))
        await asyncio.sleep(0)

        with pytest.raises(RelayError) as failure:
            await events.write(bytes([2]))
        assert failure.value.code == "WRITE_PENDING"
        assert failure.value.phase == "writing"

        events.close()

        with pytest.raises(RelayError, match="closed") as failure:
            await writing
        assert failure.value.code == "CLOSED"

    async def test_cancels_pending_writes_and_retracts_the_namespace_when_the_publisher_closes(
        self, cleanup: Cleanup
    ) -> None:
        hub, publisher, subscriber = await connect_hub(cleanup)
        live = publisher.register_track("live")
        Received(subscriber, "live")
        await live.write(bytes([1]))
        pending = asyncio.ensure_future(publisher.register_track("pending").write(bytes([2])))
        await asyncio.sleep(0)

        await publisher.close()

        with pytest.raises(RelayError, match="closed") as failure:
            await pending
        assert failure.value.code == "CLOSED"

        await publisher.close()
        assert ObservedNamespaceDone(NAMESPACE) in hub.track_ends
        assert await publisher.closed == Closed()

        with pytest.raises(RelayError, match="closed") as failure:
            publisher.register_track("late")
        assert failure.value.code == "CLOSED"

    async def test_does_not_re_register_a_track_name_or_silently_restart_its_group_numbering(
        self, cleanup: Cleanup
    ) -> None:
        _, publisher, _ = await connect_hub(cleanup)
        events = publisher.register_track("events")

        with pytest.raises(ValueError, match="already registered"):
            publisher.register_track("events")

        events.close()

        with pytest.raises(ValueError, match="already registered"):
            publisher.register_track("events")

    async def test_cancels_a_pending_write_when_the_owning_token_is_cancelled(self, cleanup: Cleanup) -> None:
        hub = create_relay_hub()
        owner = CancellationToken()
        cleanup.append(hub.destroy)
        publisher = await connect_relay_publisher(
            URL, namespace=NAMESPACE, cancellation=owner, create_transport=hub.connect_publisher
        )
        cleanup.append(publisher.close)
        writing = asyncio.ensure_future(publisher.register_track("events").write(bytes([1])))
        await asyncio.sleep(0)
        error = RuntimeError("owner cancelled")

        owner.cancel(error)

        with pytest.raises(RuntimeError) as raised:
            await writing

        assert raised.value is error
        assert await publisher.closed == Closed(error)

    async def test_authenticates_the_publisher_independently_from_subscriber_credentials(
        self, cleanup: Cleanup
    ) -> None:
        hub = create_relay_hub()
        cleanup.append(hub.destroy)
        calls: list[tuple[str, list[str]]] = []

        def create_transport(url: str, protocols: Sequence[str]) -> ConnectingTransport:
            calls.append((url, list(protocols)))
            return hub.connect_publisher(url, protocols)

        publisher = await connect_relay_publisher(
            URL, namespace=NAMESPACE, get_token=lambda: "publish-token", create_transport=create_transport
        )
        cleanup.append(publisher.close)

        assert calls == [(f"{URL}?jwt=publish-token", ["moqt-22", "moqt-20"])]

    async def test_preserves_explicit_track_properties_and_defaults_other_tracks_to_no_timescale(
        self, cleanup: Cleanup
    ) -> None:
        pair = create_transport_pair()
        publisher, subscriber = await asyncio.gather(
            connect_relay_publisher(
                URL,
                namespace=NAMESPACE,
                create_transport=lambda url, protocols: ConnectingTransport(transport=pair.client, ready=completed()),
            ),
            connect_relay_subscriber(
                URL,
                create_transport=lambda url, protocols: ConnectingTransport(
                    transport=with_server_request_ids(pair.server), ready=completed()
                ),
            ),
        )
        cleanup.append(subscriber.close)
        cleanup.append(publisher.close)
        track_properties = [KeyValuePair(2, 90_000)]
        publisher.register_track("timed", track_properties=track_properties)
        publisher.register_track("raw")
        on_timed: list[Any] = []
        on_raw: list[Any] = []
        subscriber.subscribe(NAMESPACE, "timed", RelaySubscriptionHandlers(on_subscribed=on_timed.append))
        subscriber.subscribe(NAMESPACE, "raw", RelaySubscriptionHandlers(on_subscribed=on_raw.append))

        await wait_for(lambda: len(on_raw) == 1 and len(on_timed) == 1)
        assert on_timed[0].track_properties == track_properties
        assert on_raw[0].track_properties == []

    async def test_closes_ahead_of_an_sdk_subscriber_without_waiting_out_the_end_ack_bound(
        self, cleanup: Cleanup
    ) -> None:
        pair = create_transport_pair()
        publisher, subscriber = await asyncio.gather(
            connect_relay_publisher(
                URL,
                namespace=NAMESPACE,
                create_transport=lambda url, protocols: ConnectingTransport(transport=pair.client, ready=completed()),
            ),
            connect_relay_subscriber(
                URL,
                create_transport=lambda url, protocols: ConnectingTransport(
                    transport=with_server_request_ids(pair.server), ready=completed()
                ),
            ),
        )
        cleanup.append(subscriber.close)
        publisher.register_track("events")
        on_subscribed: list[Any] = []
        on_publisher_done: list[Any] = []
        subscriber.subscribe(
            NAMESPACE,
            "events",
            RelaySubscriptionHandlers(on_subscribed=on_subscribed.append, on_publisher_done=on_publisher_done.append),
        )
        await wait_for(lambda: len(on_subscribed) == 1)

        # The subscriber FINs back once the publisher's FIN follows PUBLISH_DONE, which is what the
        # publisher's close waits for (bounded by CLOSE_END_ACK_TIMEOUT, 2 s).
        started = asyncio.get_running_loop().time()
        await publisher.close()

        assert asyncio.get_running_loop().time() - started < 0.5
        assert len(on_publisher_done) == 1

    async def test_rejects_oversized_objects_before_waiting_for_demand(self, cleanup: Cleanup) -> None:
        _, publisher, _ = await connect_hub(cleanup)
        track = publisher.register_track("events")

        with pytest.raises(ValueError, match="16 MiB"):
            await track.write(bytes(16 * 1024 * 1024 + 1))

    async def test_rejects_oversized_namespace_before_token_or_transport(self) -> None:
        def forbidden(*args: Any) -> Any:
            pytest.fail("oversized namespace must fail before token or transport")

        with pytest.raises(ValueError, match="at most 32"):
            await connect_relay_publisher(
                URL, namespace=["field"] * 33, get_token=forbidden, create_transport=forbidden
            )

    async def test_rejects_an_empty_jwt_before_token_or_transport(self) -> None:
        def forbidden(*args: Any) -> Any:
            pytest.fail("an empty jwt must fail before token or transport")

        with pytest.raises(ValueError, match="empty jwt query parameter"):
            await connect_relay_publisher(
                f"{URL}?jwt=", namespace=["room"], get_token=forbidden, create_transport=forbidden
            )

    async def test_publishes_32_fields_after_invalid_track_names(self, cleanup: Cleanup) -> None:
        hub = create_relay_hub()
        cleanup.append(hub.destroy)
        namespace = [f"field-{index}" for index in range(32)]
        publisher = await connect_relay_publisher(URL, namespace=namespace, create_transport=hub.connect_publisher)
        cleanup.append(publisher.close)
        invalid: Any = 7
        with pytest.raises(TypeError, match="non-empty string"):
            publisher.register_track(invalid)
        with pytest.raises(TypeError, match="non-empty string"):
            publisher.register_track("")
        events = publisher.register_track("events")
        subscriber = await connect_relay_subscriber(URL, create_transport=hub.connect_subscriber)
        cleanup.append(subscriber.close)
        objects: list[MoqtObject] = []
        subscriber.subscribe(namespace, "events", RelaySubscriptionHandlers(on_object=objects.append))
        await events.write(bytes([1]))
        await wait_for(lambda: len(objects) == 1)

    async def test_rejects_an_empty_namespace_and_track_name(self, cleanup: Cleanup) -> None:
        hub = create_relay_hub()
        cleanup.append(hub.destroy)

        with pytest.raises(TypeError, match="non-empty"):
            await connect_relay_publisher(URL, namespace=[], create_transport=hub.connect_publisher)

        publisher = await connect_relay_publisher(URL, namespace=NAMESPACE, create_transport=hub.connect_publisher)
        cleanup.append(publisher.close)

        with pytest.raises(TypeError, match="non-empty"):
            publisher.register_track("")

        with pytest.raises(ValueError, match=r"write_timeout must be between 0 \(exclusive\) and 2147483.647 seconds"):
            publisher.register_track("events", write_timeout=0)

        with pytest.raises(ValueError, match="write_timeout"):
            publisher.register_track("events", write_timeout=2_147_483.648)

        not_a_number: Any = "10"
        with pytest.raises(TypeError, match="write_timeout must be a number of seconds"):
            publisher.register_track("events", write_timeout=not_a_number)

    async def test_announced_settles_once_the_first_registered_track_puts_the_announce_on_the_wire(
        self, cleanup: Cleanup
    ) -> None:
        _, publisher, _ = await connect_hub(cleanup)
        await asyncio.sleep(0)
        # The hub solicited at connect time, but an announce invites subscribes, so it waits for a track.
        assert not publisher.announced.done()

        publisher.register_track("events")

        assert await asyncio.wait_for(publisher.announced, 1) is None
        assert publisher.announced.result() is None
        publisher.register_track("status")
        await asyncio.sleep(0)
        assert await publisher.announced is None

    async def test_announced_is_terminated_by_a_clean_close_that_comes_first(self, cleanup: Cleanup) -> None:
        _, publisher, _ = await connect_hub(cleanup)

        await publisher.close()

        with pytest.raises(RelayError, match="closed before its namespace was announced") as failure:
            await publisher.announced
        assert failure.value.code == "CLOSED"
        assert publisher.announced.exception() is failure.value

    async def test_announced_raises_the_closure_error_when_the_connection_fails_first(self, cleanup: Cleanup) -> None:
        hub = create_relay_hub()
        cleanup.append(hub.destroy)
        owner = CancellationToken()
        publisher = await connect_relay_publisher(
            URL, namespace=NAMESPACE, cancellation=owner, create_transport=hub.connect_publisher
        )
        cleanup.append(publisher.close)
        reason = RuntimeError("operator stopped the stream")

        owner.cancel(reason)

        with pytest.raises(RuntimeError) as failure:
            await publisher.announced
        assert failure.value is reason
        assert (await publisher.closed).error is reason

    async def test_a_timed_out_waiter_on_closed_leaves_the_result_for_every_later_waiter(
        self, cleanup: Cleanup
    ) -> None:
        """Issue #101: ``closed`` used to be the shared future itself, which ``wait_for`` cancelled on timeout."""
        _, publisher, subscriber = await connect_hub(cleanup)

        for connection in (publisher, subscriber):
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(connection.closed, 0.01)
            assert not connection.closed.done()

        with pytest.raises(TimeoutError):
            await asyncio.wait_for(publisher.announced, 0.01)
        assert not publisher.announced.done()

        await publisher.close()
        subscriber.close()

        assert (await publisher.closed).error is None
        assert (await subscriber.closed).error is None

    async def test_is_an_async_context_manager_that_closes_on_exit(self, cleanup: Cleanup) -> None:
        hub = create_relay_hub()
        cleanup.append(hub.destroy)
        publisher = await connect_relay_publisher(URL, namespace=NAMESPACE, create_transport=hub.connect_publisher)

        async with publisher:
            publisher.register_track("events")

        assert await publisher.closed == Closed()


async def test_text_and_json_round_trip_on_tracks_and_groups(cleanup: Cleanup) -> None:
    _, publisher, subscriber = await connect_hub(cleanup)
    track = publisher.register_track("helpers")
    received = Received(subscriber, "helpers")
    text = "\ufeffHello, 世界 🌍\n\0"
    value = {"text": text, "nested": [None, True, 42, {"empty": ""}]}
    properties = [KeyValuePair(2, 7)]
    await track.write_text(text, properties=properties)
    await track.write_json(value, properties=properties)
    group = await track.open_group()
    await group.write_text("")
    await group.write_json(value, properties=properties)
    await group.write_json(None)
    await group.write_text("", status="end-of-group")
    assert group.object_count == 4
    await group.close()
    # The relay fixture consumes the end-of-group marker instead of forwarding it.
    await wait_for(lambda: len(received.objects) == 5)
    objects = sorted(received.objects, key=lambda obj: (obj.group_id, obj.object_id))
    assert read_text(objects[0]) == text
    assert read_json(objects[1]) == value
    assert read_text(objects[2]) == ""
    assert read_json(objects[3]) == value
    assert read_json(objects[4]) is None
    assert [(obj.group_id, obj.object_id) for obj in objects] == [(0, 0), (1, 0), (2, 0), (2, 1), (2, 2)]
    assert all(objects[index].properties == properties for index in (0, 1, 3))


async def test_encoding_errors_leave_writers_usable(cleanup: Cleanup) -> None:
    _, publisher, subscriber = await connect_hub(cleanup)
    track = publisher.register_track("helpers")
    received = Received(subscriber, "helpers")
    circular: list[object] = []
    circular.append(circular)
    for grouped in (False, True):
        writer = await track.open_group() if grouped else track
        for value in (object(), circular, float("nan"), {"v": [float("inf")]}, {"v": {1}}):
            with pytest.raises((TypeError, ValueError)):
                await writer.write_json(value)
        invalid: Any = 42
        with pytest.raises(TypeError, match="string"):
            await writer.write_text(invalid)
        with pytest.raises(ValueError, match="16 MiB"):
            await writer.write_text("é" * (8 * 1024 * 1024 + 1))
        await writer.write_json(False)
        assert not writer.closed
        if isinstance(writer, RelayGroupWriter):
            await writer.close()
    await track.write_text("after")
    await wait_for(lambda: len(received.objects) == 3)
    assert [read_text(obj) for obj in received.objects] == ["false", "false", "after"]


async def test_object_properties_past_the_relay_limit_fail_the_write_and_leave_writers_usable(cleanup: Cleanup) -> None:
    # moq-relay drops an object whose property block is over 64 KiB with no error to either side (#247).
    _, publisher, subscriber = await connect_hub(cleanup)
    limit = [KeyValuePair(1, bytes(MAX_RELAY_OBJECT_PROPERTIES_LENGTH - 4))]  # type and length take 4 bytes
    over = [KeyValuePair(1, bytes(MAX_RELAY_OBJECT_PROPERTIES_LENGTH - 3))]
    track = publisher.register_track("big")
    received = Received(subscriber, "big")
    for grouped in (False, True):
        writer = await track.open_group() if grouped else track
        with pytest.raises(ValueError, match="encode to 65537 bytes, over the relay's 65536-byte limit"):
            await writer.write(b"over", properties=over)
        await writer.write(b"limit", properties=limit)
        assert not writer.closed
        if isinstance(writer, RelayGroupWriter):
            await writer.close()
    await wait_for(lambda: len(received.objects) == 2)
    assert [(obj.payload, obj.properties) for obj in received.objects] == [(b"limit", limit)] * 2


async def test_helpers_keep_deadlines_concurrency_and_task_cancellation(cleanup: Cleanup) -> None:
    _, publisher, subscriber = await connect_hub(cleanup)
    track = publisher.register_track("helpers", write_timeout=0.05)
    with pytest.raises(RelayError) as failure:
        await track.write_text("no demand")
    assert failure.value.code == "WRITE_TIMEOUT"
    writing = asyncio.create_task(track.write_json({"waiting": True}))
    await asyncio.sleep(0)
    with pytest.raises(RelayError) as failure:
        await track.write_text("concurrent")
    assert failure.value.code == "WRITE_PENDING"
    writing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await writing
    received = Received(subscriber, "helpers")
    await track.write_json(0)
    await wait_for(lambda: len(received.objects) == 1)
    assert read_json(received.objects[0]) == 0


async def test_the_hub_declines_a_proactive_publish_with_not_supported_like_moq_relay_0_15_8(cleanup: Cleanup) -> None:
    hub = create_relay_hub()
    cleanup.append(hub.destroy)
    transport = hub.connect_publisher().transport
    stream = await transport.create_bidirectional_stream()
    await stream.writable.write(
        encode_publish(Publish(request_id=0, track_namespace=NAMESPACE, track_name="video", track_alias=1))
    )

    reader = StreamReader(stream.readable)
    message = await read_control_frame(reader, await reader.read_varint())

    assert message == RequestError(error_code=0x3, reason="PUBLISH is not supported")


@pytest.mark.parametrize("protocol", MOQT_PROTOCOL_IDS)
async def test_answers_the_relays_track_status_with_the_largest_object_written(
    cleanup: Cleanup, protocol: MoqtProtocolId
) -> None:
    # The hub stands in for the relay but never sends TRACK_STATUS, so the test serves the hub from its
    # own transport pair and speaks for the relay on the pair's server side.
    hub = create_relay_hub()
    cleanup.append(hub.destroy)
    pair = create_transport_pair(protocol)
    hub.serve_publisher(pair.server)
    publisher = await connect_relay_publisher(
        URL,
        namespace=NAMESPACE,
        create_transport=lambda url, protocols: ConnectingTransport(transport=pair.client, ready=completed()),
    )
    cleanup.append(publisher.close)
    events = publisher.register_track("events")
    hub.subscribe_upstream("events")

    async def track_status(request_id: int) -> Any:
        status = await open_raw_request(
            pair.server,
            encode_track_status(
                TrackStatus(request_id=request_id, track_namespace=NAMESPACE, track_name="events"), protocol
            ),
        )
        await wait_for(lambda: status.ended())
        assert status.failure() is None
        return status.received

    # Nothing written yet: no LARGEST_OBJECT.
    assert await track_status(101) == [RequestOk()]

    # Two single writes (groups 0 and 1), then a group of three objects (group 2), then its FIN.
    await events.write(b"one")
    await events.write(b"two")
    group = await events.open_group()
    assert group.group_id == 2
    await group.write(b"a")
    await group.write(b"b")
    await group.write(b"c")
    await group.close()

    assert await track_status(103) == [RequestOk(parameters=MessageParameters(largest_object=Location(2, 2)))]
