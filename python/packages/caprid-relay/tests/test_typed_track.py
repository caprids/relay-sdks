"""Typed tracks: one definition carries the payload type from ``register_track`` to ``on_value``.

The ``assert_type`` calls and each ``ty: ignore`` are the type tests: ``ty check`` runs over this file, and
``unused-ignore-comment`` is an error, so it fails once a refused call type-checks again.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from typing import Any, assert_type, cast

import pytest
from core_helpers.waiting import wait_for
from relay_helpers.fake_track_writer import FakeTrackWriter
from relay_helpers.relay_hub import create_relay_hub
from relay_helpers.supervision_fakes import FakeSubscriber, until

from caprid_relay import (
    CancellationToken,
    PayloadCodec,
    RelayGroupWriter,
    RelayPublisher,
    RelaySubscriber,
    RelaySubscriptionHandlers,
    RelayTrackWriter,
    SupervisionBackoff,
    TypedGroupWriter,
    TypedSubscriptionHandlers,
    TypedSwitchableHandlers,
    TypedTrack,
    TypedTrackWriter,
    TypedWantHandlers,
    WantHandlers,
    connect_relay_publisher,
    connect_relay_subscriber,
    connect_supervised_publisher,
    define_track,
    json_codec,
)
from caprid_relay.media import LatestValueReader, LatestValueStats, TypedDocumentService
from caprid_relay.supervised_subscriber import _supervise_relay_subscriber
from caprid_relay.typed_track import _typed_name, _value_delivery
from moq_core import MoqtObject

NAMESPACE = ["testing", "typed"]
URL = "https://relay.example.com/moq"

Cleanup = list[Callable[[], Awaitable[None] | None]]


@dataclass(frozen=True)
class Chat:
    text: str
    sender: str

    @classmethod
    def parse(cls, value: Any) -> Chat:
        if not isinstance(value, dict) or not isinstance(value.get("text"), str):
            raise ValueError("not a chat message")
        return cls(value["text"], value["sender"])


class ChatCodec:
    """A codec of its own, not JSON's: ``text|sender``."""

    def encode(self, value: Chat, /) -> bytes:
        return f"{value.text}|{value.sender}".encode()

    def decode(self, payload: bytes, /) -> Chat:
        text, sender = payload.decode().split("|")
        return Chat(text, sender)


ChatTrack = define_track("chat", json_codec(Chat.parse))
Raw = define_track("raw", json_codec())


@pytest.fixture
async def cleanup() -> AsyncIterator[Cleanup]:
    steps: Cleanup = []
    yield steps
    for dispose in reversed(steps):
        result = dispose()
        if result is not None:
            await result


async def connect_hub(cleanup: Cleanup) -> tuple[RelayPublisher, RelaySubscriber]:
    hub = create_relay_hub()
    cleanup.append(hub.destroy)
    publisher = await connect_relay_publisher(URL, namespace=NAMESPACE, create_transport=hub.connect_publisher)
    subscriber = await connect_relay_subscriber(URL, create_transport=hub.connect_subscriber)
    cleanup.append(publisher.close)
    cleanup.append(subscriber.close)
    return publisher, subscriber


def normal(payload: bytes, group: int = 0, object_id: int = 0) -> MoqtObject:
    return MoqtObject(group_id=group, subgroup_id=0, object_id=object_id, payload=payload)


def chat_json(text: str, sender: str = "ada") -> bytes:
    return json.dumps({"text": text, "sender": sender}).encode()


class TestDefinitions:
    def test_infers_the_value_type_from_the_codec(self) -> None:
        assert_type(ChatTrack, TypedTrack[Chat])
        assert_type(Raw, TypedTrack[Any])
        assert_type(define_track("chat", ChatCodec()), TypedTrack[Chat])
        assert_type(json_codec(Chat.parse), PayloadCodec[Chat])

    def test_json_codec_round_trips_as_write_json_and_read_json_do(self) -> None:
        codec = json_codec(Chat.parse)
        payload = codec.encode(Chat("hi 🌍", "ada"))
        assert payload == '{"text":"hi 🌍","sender":"ada"}'.encode()
        assert codec.decode(payload) == Chat("hi 🌍", "ada")
        with pytest.raises(ValueError):
            json_codec().encode(float("nan"))
        with pytest.raises(TypeError):
            json_codec().encode({"v": {1}})
        with pytest.raises(ValueError):
            json_codec().decode(b"NaN")
        with pytest.raises(ValueError, match="not a chat message"):
            codec.decode(b"[]")

    def test_json_codec_encodes_a_model_by_its_json_mode_dump(self) -> None:
        """The pydantic shape, no dependency: ``model_validate`` parses, ``model_dump(mode="json")`` encodes."""

        class Model:
            def __init__(self, text: str) -> None:
                self.text = text

            @classmethod
            def model_validate(cls, value: Any) -> Model:
                return cls(value["text"])

            def model_dump(self, *, mode: str) -> dict[str, object]:
                assert mode == "json"
                return {"text": self.text}

        codec = json_codec(Model.model_validate)
        assert_type(codec, PayloadCodec[Model])
        assert codec.encode(Model("hi")) == b'{"text":"hi"}'
        assert codec.decode(b'{"text":"hi"}').text == "hi"
        with pytest.raises(TypeError, match="not JSON serializable"):
            json_codec().encode(object())

    def test_read_decodes_a_normal_object_and_refuses_a_status_object(self) -> None:
        assert ChatTrack.read(normal(chat_json("hi"))) == Chat("hi", "ada")
        with pytest.raises(TypeError, match="status-only"):
            ChatTrack.read(MoqtObject(group_id=0, subgroup_id=0, object_id=1, status="end-of-group"))

    def test_checks_the_name_and_the_codec(self) -> None:
        with pytest.raises(TypeError, match="track name"):
            define_track("", json_codec())
        with pytest.raises(TypeError, match="encode and decode"):
            define_track("chat", object())  # ty: ignore[invalid-argument-type]
        with pytest.raises(TypeError, match="parse must be callable"):
            json_codec("nope")  # ty: ignore[invalid-argument-type]
        with pytest.raises(TypeError, match="track name"):
            define_track(1, json_codec())  # ty: ignore[invalid-argument-type]


class TestTypedNameValidation:
    """A directly constructed ``TypedTrack`` is rechecked at every entry point (issue #633's gap).

    ``TypedTrack`` is a public frozen dataclass, so a hand-built one with an invalid name must be rejected by
    ``register_track`` (both publishers) and ``want`` the same way a plain invalid name is, rather than registered
    as a dead track or swallowed into a silent ``RECONNECTING``.
    """

    def test_typed_name_rechecks_a_typed_tracks_name(self) -> None:
        assert _typed_name("chat") == ("chat", None)
        track = TypedTrack(name="chat", codec=json_codec())
        name, typed = _typed_name(track)
        assert name == "chat" and typed is track
        for invalid in ("", 1, None, ["events"]):
            with pytest.raises(TypeError, match="track name"):
                _typed_name(TypedTrack(name=invalid, codec=json_codec()))  # ty: ignore[invalid-argument-type]
            with pytest.raises(TypeError, match="track name"):
                _typed_name(invalid)

    async def test_register_track_rejects_an_empty_name_typed_track(self, cleanup: Cleanup) -> None:
        publisher, _ = await connect_hub(cleanup)
        with pytest.raises(TypeError, match="track name"):
            publisher.register_track(TypedTrack(name="", codec=json_codec()))
        # A non-string name carries the same rule: the plain path raises, the typed path must too.
        with pytest.raises(TypeError, match="track name"):
            publisher.register_track(TypedTrack(name=123, codec=json_codec()))  # ty: ignore[invalid-argument-type]
        # The publisher is still usable, and a valid typed track registers as before (no regression).
        assert publisher.register_track(ChatTrack).name == "chat"

    async def test_supervised_register_track_rejects_an_invalid_name_typed_track(self, cleanup: Cleanup) -> None:
        hub = create_relay_hub()
        cleanup.append(hub.destroy)
        publisher = await connect_supervised_publisher(
            URL, namespace=NAMESPACE, generations=False, create_transport=hub.connect_publisher
        )
        cleanup.append(publisher.close)
        # On the supervised path an unvalidated name used to be swallowed into a dead writer that raised
        # RECONNECTING forever; it is now a synchronous TypeError, before any generation is touched.
        with pytest.raises(TypeError, match="track name"):
            publisher.register_track(TypedTrack(name="", codec=json_codec()))
        with pytest.raises(TypeError, match="track name"):
            publisher.register_track(TypedTrack(name=123, codec=json_codec()))  # ty: ignore[invalid-argument-type]
        assert publisher.register_track(ChatTrack).name == "chat"

    async def test_want_rejects_an_invalid_name_typed_track_synchronously(self) -> None:
        connections: list[FakeSubscriber] = []

        async def connect(_attempt: CancellationToken) -> Any:
            fake = FakeSubscriber()
            connections.append(fake)
            return fake

        subscriber = await _supervise_relay_subscriber(
            connect, reconnect=SupervisionBackoff(initial_delay=0, max_delay=0)
        )
        try:
            # The argument check is synchronous, before the want loop runs: an invalid name never reaches the wire.
            with pytest.raises(TypeError, match="track name"):
                subscriber.want(  # ty: ignore[no-matching-overload]
                    "chat", ["room"], TypedTrack(name="", codec=json_codec()), WantHandlers()
                )
            # A non-string name is rejected the same way, synchronously.
            bad = TypedTrack(name=123, codec=json_codec())  # ty: ignore[invalid-argument-type]
            with pytest.raises(TypeError, match="track name"):
                subscriber.want("chat", ["room"], bad, WantHandlers())  # ty: ignore[no-matching-overload]
            # No subscribe was attempted: the want never registered nor ran.
            assert connections[0].subscriptions == []
        finally:
            subscriber.close()

    async def test_subscriber_entry_points_still_reject_an_invalid_name_typed_track(self, cleanup: Cleanup) -> None:
        # The subscribe side was already safe (``_admit`` rechecks the resolved name); the fix keeps it so.
        _, subscriber = await connect_hub(cleanup)
        with pytest.raises(TypeError, match="track name"):
            subscriber.subscribe(NAMESPACE, TypedTrack(name="", codec=json_codec()))
        with pytest.raises(TypeError, match="track name"):
            subscriber.subscribe(NAMESPACE, TypedTrack(name=123, codec=json_codec()))  # ty: ignore[invalid-argument-type]
        # A valid typed track still subscribes (no regression in the recheck).
        subscriber.subscribe(NAMESPACE, ChatTrack)


class TestPublishAndSubscribe:
    async def test_values_written_with_write_value_arrive_decoded_in_on_value(self, cleanup: Cleanup) -> None:
        publisher, subscriber = await connect_hub(cleanup)
        writer = publisher.register_track(ChatTrack)
        assert_type(writer, TypedTrackWriter[Chat])
        assert writer.name == "chat" and writer.track is ChatTrack
        values: list[tuple[Chat, int]] = []
        objects: list[MoqtObject] = []
        subscriber.subscribe(
            NAMESPACE,
            ChatTrack,
            TypedSubscriptionHandlers(
                on_value=lambda value, obj: values.append((value, obj.group_id)), on_object=objects.append
            ),
        )
        await writer.write_value(Chat("hi", "ada"))
        group = await writer.open_group()
        assert_type(group, TypedGroupWriter[Chat])
        await group.write_value(Chat("one", "bob"))
        await group.write_value(Chat("two", "bob"))
        await group.close()
        await wait_for(lambda: len(values) == 3)
        assert [value for value, _ in values] == [Chat("hi", "ada"), Chat("one", "bob"), Chat("two", "bob")]
        assert len(objects) == 3

    async def test_an_encoding_error_raises_before_writing_and_leaves_the_writer_usable(self, cleanup: Cleanup) -> None:
        publisher, subscriber = await connect_hub(cleanup)
        writer = publisher.register_track(Raw)
        received: list[object] = []
        subscriber.subscribe(
            NAMESPACE, Raw, TypedSubscriptionHandlers(on_value=lambda value, _obj: received.append(value))
        )
        with pytest.raises(ValueError):
            await writer.write_value(float("inf"))
        await writer.write_value({"ok": True})
        await wait_for(lambda: received == [{"ok": True}])

    async def test_a_plain_handlers_object_with_a_typed_track_gets_its_objects(self, cleanup: Cleanup) -> None:
        publisher, subscriber = await connect_hub(cleanup)
        writer = publisher.register_track(ChatTrack)
        objects: list[MoqtObject] = []
        subscriber.subscribe(NAMESPACE, ChatTrack, RelaySubscriptionHandlers(on_object=objects.append))  # ty: ignore[no-matching-overload]
        await writer.write_value(Chat("hi", "ada"))
        await wait_for(lambda: len(objects) == 1)
        assert ChatTrack.read(objects[0]) == Chat("hi", "ada")

    async def test_typed_handlers_with_a_track_name_are_refused(self, cleanup: Cleanup) -> None:
        _, subscriber = await connect_hub(cleanup)
        with pytest.raises(TypeError, match="on_value and on_decode_error need a TypedTrack"):
            subscriber.subscribe(NAMESPACE, "chat", TypedSubscriptionHandlers(on_value=lambda _v, _o: None))
        with pytest.raises(TypeError, match="on_value and on_decode_error need a TypedTrack"):
            subscriber.subscribe_switchable(
                NAMESPACE, "chat", TypedSwitchableHandlers(on_value=lambda _v, _o, _t: None)
            )

    async def test_typed_handlers_without_value_callbacks_go_with_a_track_name(self, cleanup: Cleanup) -> None:
        publisher, subscriber = await connect_hub(cleanup)
        writer = publisher.register_track(ChatTrack)
        objects: list[MoqtObject] = []
        subscriber.subscribe(NAMESPACE, "chat", TypedSubscriptionHandlers(on_object=objects.append))
        await writer.write_value(Chat("hi", "ada"))
        await wait_for(lambda: len(objects) == 1)

    async def test_a_latest_value_reader_reads_a_typed_track(self, cleanup: Cleanup) -> None:
        publisher, subscriber = await connect_hub(cleanup)
        writer = publisher.register_track(ChatTrack)
        values: list[Chat] = []
        reader = LatestValueReader(lambda value, _obj: values.append(value), codec=ChatTrack.codec)
        # The reader's handlers compose with the typed track, no type: ignore needed.
        subscriber.subscribe(NAMESPACE, ChatTrack, reader.subscription_handlers())
        await writer.write_value(Chat("hi", "ada"))
        await wait_for(lambda: values == [Chat("hi", "ada")])

    async def test_async_and_uncallable_value_callbacks_are_refused_at_the_call(self, cleanup: Cleanup) -> None:
        _, subscriber = await connect_hub(cleanup)

        async def on_value(_value: Chat, _obj: MoqtObject) -> None:
            pass

        with pytest.raises(TypeError, match="on_value must be synchronous"):
            subscriber.subscribe(NAMESPACE, ChatTrack, TypedSubscriptionHandlers(on_value=on_value))  # ty: ignore[invalid-argument-type]
        with pytest.raises(TypeError, match="on_decode_error must be callable"):
            subscriber.subscribe(NAMESPACE, ChatTrack, TypedSubscriptionHandlers(on_decode_error=3))  # ty: ignore[invalid-argument-type]

    async def test_the_switchable_decodes_every_track_with_the_codec_and_passes_the_track(
        self, cleanup: Cleanup
    ) -> None:
        publisher, subscriber = await connect_hub(cleanup)
        first = publisher.register_track(ChatTrack)
        second = publisher.register_track(define_track("chat-hd", ChatTrack.codec))
        values: list[tuple[Chat, str]] = []
        switchable = subscriber.subscribe_switchable(
            NAMESPACE,
            ChatTrack,
            TypedSwitchableHandlers(on_value=lambda value, _obj, track: values.append((value, track))),
        )
        await first.write_value(Chat("a", "x"))
        await wait_for(lambda: len(values) == 1)
        switching = asyncio.ensure_future(switchable.switch_to("chat-hd"))
        await wait_for(lambda: second.has_demand)
        await second.write_value(Chat("b", "y"))
        await switching
        await wait_for(lambda: len(values) == 2)
        assert values == [(Chat("a", "x"), "chat"), (Chat("b", "y"), "chat-hd")]
        switchable.cancel()


class TestSubscribeEvents:
    async def test_subscribes_by_the_typed_track_name_and_reads_objects_with_read(self, cleanup: Cleanup) -> None:
        publisher, subscriber = await connect_hub(cleanup)
        writer = publisher.register_track(ChatTrack)
        async with subscriber.subscribe_events(NAMESPACE, ChatTrack) as events:
            await writer.write_value(Chat("hi", "ada"))
            async for event in events:
                if event.type != "object":
                    continue
                assert_type(ChatTrack.read(event.value), Chat)
                assert ChatTrack.read(event.value) == Chat("hi", "ada")
                break


class TestDecodeRules:
    def deliver(self, handlers: RelaySubscriptionHandlers, obj: MoqtObject) -> None:
        on_object = handlers.on_object
        assert on_object is not None
        on_object(obj)

    async def plain(self, cleanup: Cleanup, handlers: TypedSubscriptionHandlers[Chat]) -> RelaySubscriptionHandlers:
        """The handlers the subscription is given, as the subscriber folded them."""
        _, subscriber = await connect_hub(cleanup)
        from caprid_relay.connect import _plain_handlers

        folded = _plain_handlers(handlers, ChatTrack)
        assert folded is not None and type(folded) is RelaySubscriptionHandlers
        del subscriber
        return folded

    async def test_status_objects_reach_on_object_but_never_the_codec(self, cleanup: Cleanup) -> None:
        objects: list[MoqtObject] = []
        values: list[Chat] = []
        errors: list[Exception] = []
        handlers = await self.plain(
            cleanup,
            TypedSubscriptionHandlers(
                on_object=objects.append,
                on_value=lambda value, _obj: values.append(value),
                on_decode_error=lambda error, _obj: errors.append(error),
            ),
        )
        self.deliver(handlers, MoqtObject(group_id=0, subgroup_id=0, object_id=1, status="end-of-group"))
        self.deliver(handlers, MoqtObject(group_id=0, subgroup_id=0, object_id=2, status="end-of-track"))
        assert len(objects) == 2 and values == [] and errors == []

    async def test_on_objects_error_wins_over_on_values(self, cleanup: Cleanup) -> None:
        def on_object(_obj: MoqtObject) -> None:
            raise KeyError("first")

        def on_value(_value: Chat, _obj: MoqtObject) -> None:
            raise ValueError("second")

        on = _value_delivery(ChatTrack, on_object, on_value, None)
        assert on is not None
        with pytest.raises(KeyError, match="first"):
            on(normal(chat_json("hi"), group=1))

    async def test_a_cancellation_in_on_object_propagates_without_delivery(self, cleanup: Cleanup) -> None:
        values: list[Chat] = []

        def on_object(_obj: MoqtObject) -> None:
            raise asyncio.CancelledError

        on = _value_delivery(ChatTrack, on_object, lambda value, _obj: values.append(value), None)
        assert on is not None
        with pytest.raises(asyncio.CancelledError):
            on(normal(chat_json("hi"), group=1))
        assert values == []

    async def test_a_decode_error_goes_to_on_decode_error_and_the_next_object_still_decodes(
        self, cleanup: Cleanup
    ) -> None:
        values: list[Chat] = []
        errors: list[tuple[Exception, int]] = []
        handlers = await self.plain(
            cleanup,
            TypedSubscriptionHandlers(
                on_value=lambda value, _obj: values.append(value),
                on_decode_error=lambda error, obj: errors.append((error, obj.group_id)),
            ),
        )
        self.deliver(handlers, normal(b"[]", group=1))
        self.deliver(handlers, normal(chat_json("hi"), group=2))
        assert values == [Chat("hi", "ada")]
        assert [group for _, group in errors] == [1] and isinstance(errors[0][0], ValueError)

    async def test_without_on_decode_error_a_decode_error_is_logged_and_skipped(
        self, cleanup: Cleanup, caplog: pytest.LogCaptureFixture
    ) -> None:
        values: list[Chat] = []
        handlers = await self.plain(
            cleanup, TypedSubscriptionHandlers(on_value=lambda value, _obj: values.append(value))
        )
        with caplog.at_level(logging.WARNING, logger="caprid_relay"):
            self.deliver(handlers, normal(b"not json", group=4))
        self.deliver(handlers, normal(chat_json("hi"), group=5))
        assert values == [Chat("hi", "ada")]
        assert any(
            "did not decode" in record.getMessage() and "'chat'" in record.getMessage() for record in caplog.records
        )


class TestWant:
    async def test_a_want_of_a_typed_track_subscribes_by_its_name_and_delivers_values(self) -> None:
        connections: list[FakeSubscriber] = []

        async def connect(_attempt: CancellationToken) -> Any:
            fake = FakeSubscriber()
            connections.append(fake)
            return fake

        subscriber = await _supervise_relay_subscriber(
            connect, reconnect=SupervisionBackoff(initial_delay=0, max_delay=0)
        )
        try:
            values: list[Chat] = []
            errors: list[Exception] = []
            subscriber.want(
                "chat",
                ["room"],
                ChatTrack,
                TypedWantHandlers(
                    on_value=lambda value, _obj: values.append(value),
                    on_decode_error=lambda error, _obj: errors.append(error),
                ),
            )
            await until(lambda: len(connections[0].subscriptions) == 1, "subscribe")
            subscription = connections[0].latest
            assert subscription.track == "chat"
            subscription.accept()
            on_object = subscription.handlers.on_object
            assert on_object is not None
            on_object(normal(chat_json("hi"), group=1))
            on_object(normal(b"{}", group=2))
            on_object(MoqtObject(group_id=2, subgroup_id=0, object_id=1, status="end-of-group"))
            assert values == [Chat("hi", "ada")]
            assert len(errors) == 1

            with pytest.raises(TypeError, match="on_value and on_decode_error need a TypedTrack"):
                subscriber.want("other", ["room"], "chat", TypedWantHandlers(on_value=lambda _v, _o: None))
            # A plain handlers object is still a want's, for a typed track too.
            subscriber.want("plain", ["room"], ChatTrack, WantHandlers())  # ty: ignore[no-matching-overload]
        finally:
            subscriber.close()


class TestLatestValueReader:
    def test_with_a_codec_on_value_and_late_receive_the_decoded_value(self) -> None:
        values: list[Chat] = []
        reader = LatestValueReader(
            lambda value, _obj: values.append(value),
            codec=ChatTrack.codec,
            late=lambda value, _obj: value.text == "late",
        )
        on_object = reader.subscription_handlers().on_object
        assert on_object is not None
        on_object(normal(chat_json("a"), group=1))
        on_object(normal(chat_json("late"), group=2))
        on_object(normal(chat_json("b"), group=3))
        assert values == [Chat("a", "ada"), Chat("b", "ada")]
        assert reader.stats == LatestValueStats(delivered=2, late=1, catch_ups=1)

    def test_an_undecodable_object_is_judged_counted_and_reported(self) -> None:
        values: list[Chat] = []
        errors: list[int] = []
        reader = LatestValueReader(
            lambda value, _obj: values.append(value),
            codec=ChatTrack.codec,
            on_decode_error=lambda _error, obj: errors.append(obj.group_id),
        )
        on_object = reader.subscription_handlers().on_object
        assert on_object is not None
        on_object(normal(chat_json("a"), group=1))
        on_object(normal(b"oops", group=3))
        # Group 2 is older than the undecodable group 3, which was judged, so it is superseded.
        on_object(normal(chat_json("b"), group=2))
        on_object(normal(chat_json("c"), group=4))
        assert values == [Chat("a", "ada"), Chat("c", "ada")]
        assert errors == [3]
        assert reader.stats == LatestValueStats(delivered=2, superseded=1, undecodable=1)

    def test_without_on_decode_error_an_undecodable_object_is_logged(self, caplog: pytest.LogCaptureFixture) -> None:
        reader = LatestValueReader(lambda _value, _obj: None, codec=ChatTrack.codec)
        on_object = reader.subscription_handlers().on_object
        assert on_object is not None
        with caplog.at_level(logging.WARNING, logger="caprid_relay"):
            on_object(normal(b"oops", group=1))
        assert reader.stats.undecodable == 1
        assert any("did not decode" in record.getMessage() for record in caplog.records)

    def test_an_async_on_decode_error_is_refused(self) -> None:
        async def on_decode_error(_error: Exception, _obj: MoqtObject) -> None:
            pass

        with pytest.raises(TypeError, match="on_decode_error must be synchronous"):
            LatestValueReader(lambda _v, _o: None, codec=ChatTrack.codec, on_decode_error=on_decode_error)  # ty: ignore[invalid-argument-type]

    def test_its_want_handlers_go_with_a_typed_track(self) -> None:
        reader = LatestValueReader(lambda _v, _o: None, codec=ChatTrack.codec)
        assert_type(reader.want_handlers(), TypedWantHandlers[Any])

    def test_on_decode_error_needs_a_codec(self) -> None:
        with pytest.raises(TypeError, match="needs a codec"):
            LatestValueReader(lambda _obj: None, on_decode_error=lambda _e, _o: None)  # ty: ignore[no-matching-overload]
        with pytest.raises(TypeError, match="encode and decode"):
            LatestValueReader(lambda _v, _o: None, codec=object())  # ty: ignore[no-matching-overload]


class TestTypedGroupWriter:
    def test_carries_a_supervised_groups_rotation_marker(self) -> None:
        class Group:
            _moved_off = True

        group = TypedGroupWriter(cast(RelayGroupWriter, Group()), ChatTrack)
        assert group._moved_off is True
        assert TypedGroupWriter(cast(RelayGroupWriter, object()), ChatTrack)._moved_off is False


class TestTypedDocumentService:
    async def test_sends_each_value_encoded_with_the_writers_codec(self) -> None:
        fake = FakeTrackWriter()
        writer = TypedTrackWriter(cast(RelayTrackWriter, fake), define_track("chat", ChatCodec()))
        service = TypedDocumentService(writer, Chat("a", "x"))
        assert_type(service, TypedDocumentService[Chat])
        serving = asyncio.create_task(service.serve())
        try:
            await wait_for(lambda: fake.writes == [b"a|x"])
            service.update(Chat("b", "y"))
            await wait_for(lambda: fake.writes == [b"a|x", b"b|y"])
            assert service.value == Chat("b", "y") and service.document == b"b|y"
            assert (service.sends, service.failures) == (2, 0)
        finally:
            serving.cancel()
            await asyncio.gather(serving, return_exceptions=True)

    async def test_an_encoding_error_raises_at_update_and_keeps_the_value(self) -> None:
        writer = TypedTrackWriter(cast(RelayTrackWriter, FakeTrackWriter(demand=False)), Raw)
        service = TypedDocumentService(writer)
        assert service.value is None and service.document is None
        service.update([1])
        with pytest.raises(ValueError):
            service.update(float("nan"))
        assert service.value == [1] and service.document == b"[1]"

    async def test_an_initial_none_is_a_document(self) -> None:
        fake = FakeTrackWriter()
        service = TypedDocumentService(TypedTrackWriter(cast(RelayTrackWriter, fake), Raw), None)
        assert service.document == b"null"
        serving = asyncio.create_task(service.serve())
        try:
            await wait_for(lambda: fake.writes == [b"null"])
        finally:
            serving.cancel()
            await asyncio.gather(serving, return_exceptions=True)

    def test_refuses_a_writer_that_is_not_typed(self) -> None:
        with pytest.raises(TypeError, match="TypedTrack"):
            TypedDocumentService(cast(Any, FakeTrackWriter()))


def test_type_errors_the_checker_catches() -> None:
    """Never run: each call is refused by ``ty check`` (the ignore is the assertion)."""

    async def calls(publisher: RelayPublisher, subscriber: RelaySubscriber) -> None:
        writer = publisher.register_track(ChatTrack)
        await writer.write_value("hi")  # ty: ignore[invalid-argument-type]

        def wrong(value: int, obj: MoqtObject) -> None:
            pass

        subscriber.subscribe(NAMESPACE, ChatTrack, TypedSubscriptionHandlers(on_value=wrong))  # ty: ignore[no-matching-overload]
        subscriber.subscribe(NAMESPACE, ChatTrack, on_value=wrong)  # ty: ignore[no-matching-overload]
        LatestValueReader(wrong, codec=ChatTrack.codec)  # ty: ignore[no-matching-overload]
        TypedDocumentService(writer).update(3)  # ty: ignore[invalid-argument-type]

    assert calls is not None
