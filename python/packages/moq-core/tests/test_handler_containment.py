"""The core contains every application handler it calls (#575).

A raise is logged on the ``moq_core`` logger at error level, and is never read as a stream reset, a protocol violation
or a reason to cancel the request. Delivery carries on, to the same handler as to the rest.
"""

import asyncio
import logging
from typing import Any

import pytest
from core_helpers.fake_transport import FakeTransport, create_fake_transport
from core_helpers.raw_peer import raw_subscribe
from core_helpers.transport_pair import create_transport_pair, with_server_request_ids
from core_helpers.waiting import settle, wait_for

from moq_core.bytes import ByteWriter
from moq_core.control_messages import (
    PUBLISH_DONE_STATUS,
    REQUEST_ERROR_CODE,
    Location,
    MessageParameters,
    RelativeGroupFilter,
    encode_fetch_ok,
    encode_goaway,
    encode_publish_done,
    encode_publish_state_notify,
    encode_request_error,
    encode_request_ok,
    encode_request_update,
    encode_setup,
    encode_subscribe_ok,
)
from moq_core.errors import MoqtProtocolError
from moq_core.object_stream import FetchStreamEntry, MoqtObject
from moq_core.publish_session import (
    MoqtPublishSessionCallbacks,
    MoqtPublishSessionConfig,
    RegisterTrackOptions,
    TrackBinding,
    create_moqt_publish_session,
)
from moq_core.session import (
    Closed,
    FetchHandlers,
    MoqtSessionCallbacks,
    MoqtSessionConfig,
    MoqtSubscribeOptions,
    SubgroupEnd,
    SubgroupReset,
    SubscriptionHandlers,
    TrackStatusHandlers,
    _call,
    create_moqt_session,
)

NAMESPACE = ["live", "abc123"]
CURRENT_GROUP = RelativeGroupFilter(groups_before_next=1)


def _options(track: str, parameters: MessageParameters | None = None) -> MoqtSubscribeOptions:
    return MoqtSubscribeOptions(track_namespace=["live"], track_name=track, parameters=parameters)


def _objects(track_alias: int, group_id: int, payloads: list[bytes]) -> bytes:
    """One subgroup stream of ``payloads`` as objects 0, 1, ... (type 0x38: subgroup 0, end of group)."""
    writer = ByteWriter()
    writer.write_varint(0x38)
    writer.write_varint(track_alias)
    writer.write_varint(group_id)
    for payload in payloads:
        writer.write_varint(0)  # object 0, then each a delta of 0 from the one before
        writer.write_varint(len(payload))
        writer.write_bytes(payload)
    return writer.to_bytes()


def _fetch_entries(request_id: int, payloads: list[bytes]) -> bytes:
    """A fetch stream for ``request_id`` carrying ``payloads`` as objects 0, 1, ... of group 41."""
    writer = ByteWriter()
    writer.write_varint(0x05)
    writer.write_varint(request_id)
    for index, payload in enumerate(payloads):
        if index == 0:
            writer.write_varint(0x1C)  # group delta + object delta + priority present
            writer.write_varint(41)
            writer.write_varint(0)
            writer.write_uint8(128)
        else:
            writer.write_varint(0x00)  # same group, next object, prior priority
        writer.write_varint(len(payload))
        writer.write_bytes(payload)
    return writer.to_bytes()


def _raised(caplog: pytest.LogCaptureFixture) -> list[BaseException | None]:
    """What each error record the core logged carries as its exception."""
    return [
        record.exc_info[1] if record.exc_info else None
        for record in caplog.records
        if record.name.startswith("moq_core") and record.levelno == logging.ERROR
    ]


def _raises(error: BaseException, log: list[Any] | None = None) -> Any:
    def handler(*args: Any) -> None:
        if log is not None:
            log.append(args)
        raise error

    return handler


class _Accepted:
    def __init__(self, handlers: SubscriptionHandlers, callbacks: MoqtSessionCallbacks | None = None) -> None:
        self.closed: list[Closed] = []
        self.fake: FakeTransport = create_fake_transport()
        callbacks = callbacks or MoqtSessionCallbacks()
        callbacks.on_closed = self.closed.append
        self.session = create_moqt_session(self.fake, MoqtSessionConfig(callbacks=callbacks, unknown_alias_timeout=0.2))
        self.fake.send_server_setup()
        self.subscription = self.session.subscribe(_options("video"), handlers)

    async def accept(self) -> Any:
        request = await self.fake.next_request_stream()
        await request.first_message
        await request.send(encode_subscribe_ok(11))
        return request


@pytest.fixture
def caplog_errors(caplog: pytest.LogCaptureFixture) -> pytest.LogCaptureFixture:
    caplog.set_level(logging.ERROR, logger="moq_core")
    return caplog


class TestSubscription:
    async def test_delivers_the_rest_of_a_subgroup_after_on_object_raises(
        self, caplog_errors: pytest.LogCaptureFixture
    ) -> None:
        failure = RuntimeError("app")
        payloads: list[bytes] = []
        ends: list[SubgroupEnd] = []
        resets: list[SubgroupReset] = []

        def on_object(obj: MoqtObject) -> None:
            payloads.append(obj.payload)
            if len(payloads) == 1:
                raise failure

        harness = _Accepted(
            SubscriptionHandlers(on_object=on_object, on_subgroup_end=ends.append, on_subgroup_reset=resets.append)
        )
        await harness.accept()
        harness.fake.open_data_stream(_objects(11, 4, [b"a", b"b"]))

        await wait_for(lambda: ends == [SubgroupEnd(group_id=4, subgroup_id=0, end_of_group=True)])
        assert payloads == [b"a", b"b"]
        assert resets == []
        assert harness.closed == []
        assert _raised(caplog_errors) == [failure]
        harness.session.destroy()

    async def test_reports_no_reset_when_on_subgroup_end_raises(self, caplog_errors: pytest.LogCaptureFixture) -> None:
        failure = RuntimeError("app")
        ends: list[Any] = []
        resets: list[SubgroupReset] = []
        harness = _Accepted(
            SubscriptionHandlers(on_subgroup_end=_raises(failure, ends), on_subgroup_reset=resets.append)
        )
        await harness.accept()
        harness.fake.open_data_stream(_objects(11, 4, [b"a"]))

        await wait_for(lambda: len(ends) == 1)
        await settle()
        assert resets == []
        assert _raised(caplog_errors) == [failure]
        harness.session.destroy()

    async def test_does_not_read_a_handlers_protocol_error_as_the_peers(
        self, caplog_errors: pytest.LogCaptureFixture
    ) -> None:
        failure = MoqtProtocolError("app")
        payloads: list[bytes] = []
        goaways: list[Any] = []

        def on_object(obj: MoqtObject) -> None:
            payloads.append(obj.payload)
            if len(payloads) == 1:
                raise failure

        harness = _Accepted(
            SubscriptionHandlers(on_object=on_object, on_done=_raises(failure), on_goaway=goaways.append)
        )
        request = await harness.accept()
        harness.fake.open_data_stream(_objects(11, 4, [b"a", b"b"]))
        await wait_for(lambda: payloads == [b"a", b"b"])
        await request.send(encode_publish_done(PUBLISH_DONE_STATUS.TRACK_ENDED, 1, "ended"))
        await request.send(encode_goaway())

        await wait_for(lambda: len(goaways) == 1)
        assert harness.closed == []
        assert harness.fake.close_info is None
        assert _raised(caplog_errors) == [failure, failure]
        harness.session.destroy()

    async def test_keeps_the_request_open_and_delivering_after_a_control_handler_raises(
        self, caplog_errors: pytest.LogCaptureFixture
    ) -> None:
        raised: list[str] = []
        errors: list[Any] = []

        def fail(name: str) -> Any:
            def handler(*_args: Any) -> None:
                raised.append(name)
                raise RuntimeError(name)

            return handler

        def on_error(error: Any) -> None:
            errors.append(error)
            raise RuntimeError("on_error")

        harness = _Accepted(
            SubscriptionHandlers(
                on_ok=fail("on_ok"),
                on_done=fail("on_done"),
                on_state_notify=fail("on_state_notify"),
                on_goaway=fail("on_goaway"),
                on_update_ok=fail("on_update_ok"),
                on_error=on_error,
            )
        )
        request = await harness.accept()
        await wait_for(lambda: raised == ["on_ok"])
        await request.send(encode_publish_state_notify(MessageParameters(forward=0)))
        await request.send(encode_publish_done(PUBLISH_DONE_STATUS.TRACK_ENDED, 1, "ended"))
        await request.send(encode_goaway())
        harness.subscription.update(MessageParameters(forward=1))
        await wait_for(lambda: len(request.messages) == 2)
        await request.send(encode_request_ok())
        await wait_for(lambda: raised == ["on_ok", "on_state_notify", "on_done", "on_goaway", "on_update_ok"])
        # No raise cancelled the request on the wire.
        assert not request.client_end.done()
        await request.send(encode_request_error(REQUEST_ERROR_CODE.INTERNAL_ERROR, "gone"))

        await wait_for(lambda: len(errors) == 1)
        assert errors[0].reason == "gone"
        assert harness.closed == []
        assert [str(error) for error in _raised(caplog_errors)] == [*raised, "on_error"]
        harness.session.destroy()


class TestFetch:
    async def test_delivers_the_rest_of_a_fetch_after_on_entry_raises(
        self, caplog_errors: pytest.LogCaptureFixture
    ) -> None:
        failure = RuntimeError("app")
        entries: list[FetchStreamEntry] = []
        ends: list[Any] = []
        resets: list[Any] = []
        oks: list[Any] = []

        def on_entry(entry: FetchStreamEntry) -> None:
            entries.append(entry)
            if len(entries) == 1:
                raise failure

        fake = create_fake_transport()
        session = create_moqt_session(fake, MoqtSessionConfig(unknown_alias_timeout=0.2))
        fake.send_server_setup()
        session.fetch(
            _options("catalog", MessageParameters(location_filter=CURRENT_GROUP)),
            FetchHandlers(
                on_ok=_raises(failure, oks),
                on_entry=on_entry,
                on_end=lambda: ends.append(True),
                on_reset=resets.append,
            ),
        )
        request = await fake.next_request_stream()
        await request.first_message
        await request.send(encode_fetch_ok(False, Location(group=41, object=1)))
        await wait_for(lambda: len(oks) == 1)
        fake.open_data_stream(_fetch_entries(0, [b"a", b"b"]))

        await wait_for(lambda: ends == [True])
        assert len(entries) == 2
        assert resets == []
        assert not (request.client_end.done() and request.client_end.result() == "reset")
        assert _raised(caplog_errors) == [failure, failure]
        session.destroy()

    async def test_reports_no_reset_when_on_end_raises(self, caplog_errors: pytest.LogCaptureFixture) -> None:
        failure = RuntimeError("app")
        ends: list[Any] = []
        resets: list[Any] = []
        fake = create_fake_transport()
        session = create_moqt_session(fake, MoqtSessionConfig(unknown_alias_timeout=0.2))
        fake.send_server_setup()
        session.fetch(
            _options("catalog", MessageParameters(location_filter=CURRENT_GROUP)),
            FetchHandlers(on_end=_raises(failure, ends), on_reset=resets.append),
        )
        await (await fake.next_request_stream()).first_message
        fake.open_data_stream(_fetch_entries(0, [b"a"]))

        await wait_for(lambda: len(ends) == 1)
        await settle()
        assert resets == []
        assert _raised(caplog_errors) == [failure]
        session.destroy()


class TestSessionCallbacks:
    async def test_logs_a_track_status_on_ok_that_raises_and_keeps_the_session(
        self, caplog_errors: pytest.LogCaptureFixture
    ) -> None:
        failure = MoqtProtocolError("app")
        oks: list[Any] = []
        closed: list[Closed] = []
        fake = create_fake_transport()
        session = create_moqt_session(fake, MoqtSessionConfig(callbacks=MoqtSessionCallbacks(on_closed=closed.append)))
        fake.send_server_setup()
        session.track_status(_options("video"), TrackStatusHandlers(on_ok=_raises(failure, oks)))
        request = await fake.next_request_stream()
        await request.first_message
        await request.send(encode_request_ok())

        await wait_for(lambda: len(oks) == 1)
        await settle()
        assert closed == []
        assert _raised(caplog_errors) == [failure]
        session.destroy()

    async def test_keeps_the_session_when_on_ready_or_a_control_stream_on_goaway_raises(
        self, caplog_errors: pytest.LogCaptureFixture
    ) -> None:
        failure = MoqtProtocolError("app")
        goaways: list[Any] = []
        closed: list[Closed] = []
        fake = create_fake_transport()
        session = create_moqt_session(
            fake,
            MoqtSessionConfig(
                callbacks=MoqtSessionCallbacks(
                    on_ready=_raises(failure), on_goaway=_raises(failure, goaways), on_closed=closed.append
                )
            ),
        )
        control = fake.open_controlled_data_stream()
        await control.write(encode_setup([]) + encode_goaway())
        await session.ready

        await wait_for(lambda: len(goaways) == 1)
        await settle()
        assert closed == []
        assert _raised(caplog_errors) == [failure, failure]
        session.destroy()

    async def test_finishes_teardown_when_a_pending_request_or_on_closed_raises(
        self, caplog_errors: pytest.LogCaptureFixture
    ) -> None:
        closed: list[Closed] = []
        second: list[Any] = []
        fake = create_fake_transport()
        session = create_moqt_session(
            fake,
            MoqtSessionConfig(callbacks=MoqtSessionCallbacks(on_closed=_raises(RuntimeError("on_closed"), closed))),
        )
        fake.send_server_setup()
        session.subscribe(_options("video"), SubscriptionHandlers(on_error=_raises(RuntimeError("first"))))
        session.subscribe(_options("audio"), SubscriptionHandlers(on_error=second.append))
        await (await fake.next_request_stream()).first_message
        await (await fake.next_request_stream()).first_message
        fake.drop_transport()

        await wait_for(lambda: len(closed) == 1)
        assert len(second) == 1
        assert [str(error) for error in _raised(caplog_errors)] == ["first", "on_closed"]

    def test_lets_a_cancellation_from_a_handler_through(self, caplog_errors: pytest.LogCaptureFixture) -> None:
        # Containment is for the application's exceptions: a cancellation still ends what it cancels.
        with pytest.raises(asyncio.CancelledError):
            _call(_raises(asyncio.CancelledError()))
        assert _raised(caplog_errors) == []


class TestPublishSession:
    async def test_serves_a_subscription_its_update_and_its_end_whatever_its_callbacks_raise(
        self, caplog_errors: pytest.LogCaptureFixture
    ) -> None:
        raised: list[str] = []
        bindings: list[TrackBinding] = []
        closed: list[Closed] = []

        def fail(name: str) -> Any:
            def handler(*args: Any) -> None:
                raised.append(name)
                if name == "on_track_binding":
                    bindings.append(args[0])
                raise MoqtProtocolError(name)

            return handler

        pair = create_transport_pair()
        subscriber = create_moqt_session(
            with_server_request_ids(pair.server), MoqtSessionConfig(unknown_alias_timeout=0.5)
        )
        session = create_moqt_publish_session(
            pair.client,
            MoqtPublishSessionConfig(
                callbacks=MoqtPublishSessionCallbacks(
                    on_subscribe=fail("on_subscribe"),
                    on_track_binding=fail("on_track_binding"),
                    on_request_update=fail("on_request_update"),
                    on_subscribe_end=fail("on_subscribe_end"),
                    on_closed=closed.append,
                )
            ),
        )
        await session.ready
        track = session.register_track(RegisterTrackOptions(track_namespace=NAMESPACE, track_name="video"))
        sub = await raw_subscribe(pair.server, NAMESPACE, "video", 111)

        await wait_for(lambda: [binding.track_alias for binding in bindings] == [111])
        await sub.send(encode_request_update(113, MessageParameters(subgroup_delivery_timeout=40)))
        await wait_for(lambda: sub.kinds() == ["subscribe-ok", "request-ok"])
        track.end()
        await wait_for(lambda: sub.ended())

        assert sub.failure() is None
        assert sub.kinds() == ["subscribe-ok", "request-ok", "publish-done"]
        assert bindings[0].track_alias == 111
        assert bindings[-1].track_alias is None
        assert {"on_subscribe", "on_request_update", "on_subscribe_end"} <= set(raised)
        assert closed == []
        assert [str(error) for error in _raised(caplog_errors)] == raised
        session.destroy()
        subscriber.destroy()
