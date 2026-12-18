"""The negotiated MOQT version: the SDK offers moqt-22, then moqt-20, and speaks what the relay selects.

The connecting layer fails a connection whose transport negotiated none or an unoffered protocol before
CLIENT_SETUP is sent (spec/transport-adapter.md TA-7, TA-8), mirroring the TypeScript SDK's
``assertNegotiatedProtocol``.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Sequence

import pytest
from core_helpers.fake_transport import create_fake_transport
from core_helpers.streams import Pipe, PushChannel
from core_helpers.waiting import wait_for
from relay_helpers.relay_hub import RelayHub

from caprid_relay import (
    ConnectingTransport,
    RelayError,
    RelaySubscriptionHandlers,
    RelayTransportFactory,
    connect_relay_publisher,
    connect_relay_subscriber,
)
from moq_core import MoqtObject
from moq_core.control_messages import (
    MESSAGE_TYPE,
    MessageParameters,
    MoqtProtocolId,
    NextObjectFilter,
    RelativeGroupFilter,
)
from moq_core.transport import BidirectionalStream, ReceiveStream, SendStream

NAMESPACE = ["testing", "negotiated"]
URL = "https://relay.example.com/moq"


def _completed() -> asyncio.Future[None]:
    future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
    future.set_result(None)
    return future


# ---------------------------------------------------------------------------
# TA-8: a custom factory that hands back a transport which negotiated nothing or an
# unoffered identifier fails the connect before CLIENT_SETUP, and closes the transport once.
# ---------------------------------------------------------------------------


class _RecordingTransport:
    """A minimal :class:`MoqtTransport` that records stream creation and close.

    Its ``protocol_id`` may be an unoffered value, an empty string, or absent, so a custom factory
    can hand back a transport that negotiated nothing or an unoffered identifier — the case TA-7 leaves
    to the core's TA-8 check.
    """

    def __init__(self, protocol_id: str = "moqt-lite-03", *, report_protocol_id: bool = True) -> None:
        self._incoming_uni: PushChannel[ReceiveStream] = PushChannel()
        self._incoming_bidi: PushChannel[BidirectionalStream] = PushChannel()
        self._closed: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self.close_calls = 0
        self.created_uni_streams = 0
        self.created_bidi_streams = 0
        self._protocol_id = protocol_id
        self._reports_protocol_id = report_protocol_id

    @property
    def protocol_id(self) -> str:
        if not self._reports_protocol_id:
            raise AttributeError("protocol_id")
        return self._protocol_id

    def incoming_unidirectional_streams(self) -> AsyncIterator[ReceiveStream]:
        return self._incoming_uni

    def incoming_bidirectional_streams(self) -> AsyncIterator[BidirectionalStream]:
        return self._incoming_bidi

    async def create_unidirectional_stream(self) -> SendStream:
        self.created_uni_streams += 1
        return Pipe()

    async def create_bidirectional_stream(self) -> BidirectionalStream:
        self.created_bidi_streams += 1
        return BidirectionalStream(readable=Pipe(), writable=Pipe())

    def close(self, close_code: int = 0, reason: str = "") -> None:
        self.close_calls += 1
        if not self._closed.done():
            self._closed.set_result(None)
        self._incoming_uni.close()
        self._incoming_bidi.close()

    async def wait_closed(self) -> None:
        await self._closed


def _recording_factory(transport: _RecordingTransport) -> RelayTransportFactory:
    def create(_url: str, _protocols: Sequence[str]) -> ConnectingTransport:
        return ConnectingTransport(transport=transport, ready=_completed())

    return create


@pytest.mark.parametrize("role", ["subscriber", "publisher"])
@pytest.mark.parametrize(
    ("protocol_id", "report", "received"),
    [
        pytest.param("moq-lite-03", True, '"moq-lite-03"', id="unoffered"),
        pytest.param("", True, "none", id="empty"),
        pytest.param("moq-lite-03", False, "none", id="missing"),
    ],
)
async def test_fails_before_client_setup_when_transport_negotiated_no_offered_protocol(
    role: str, protocol_id: str, report: bool, received: str
) -> None:
    transport = _RecordingTransport(protocol_id, report_protocol_id=report)

    with pytest.raises(RelayError) as exc_info:
        if role == "subscriber":
            await connect_relay_subscriber(URL, create_transport=_recording_factory(transport))
        else:
            await connect_relay_publisher(URL, namespace=["room"], create_transport=_recording_factory(transport))

    error = exc_info.value
    assert error.code == "TRANSPORT_ERROR"
    assert error.phase == "connecting"
    assert received in str(error)
    assert '"moqt-22", "moqt-20"' in str(error)
    # CLIENT_SETUP is never sent: no control stream (unidirectional) or request stream was opened.
    assert transport.created_uni_streams == 0
    assert transport.created_bidi_streams == 0
    # The connecting layer closes the transport exactly once, as the TypeScript SDK does.
    assert transport.close_calls == 1


@pytest.mark.parametrize("protocol", ["moqt-22", "moqt-20"])
@pytest.mark.parametrize("role", ["subscriber", "publisher"])
async def test_sends_client_setup_when_transport_negotiated_an_offered_protocol(
    role: str, protocol: MoqtProtocolId
) -> None:
    fake = create_fake_transport(protocol)
    create_transport = lambda _url, _protocols: ConnectingTransport(transport=fake, ready=_completed())  # noqa: E731

    if role == "subscriber":
        connecting = asyncio.ensure_future(connect_relay_subscriber(URL, create_transport=create_transport))
    else:
        connecting = asyncio.ensure_future(
            connect_relay_publisher(URL, namespace=["room"], create_transport=create_transport)
        )
    fake.send_server_setup()
    connection = await connecting

    try:
        # The client opened its control stream and sent CLIENT_SETUP (type SETUP).
        control = await fake.client_control_stream()
        assert await control.read_varint() == MESSAGE_TYPE.SETUP
    finally:
        closing = connection.close()
        if asyncio.iscoroutine(closing):
            await closing


# ---------------------------------------------------------------------------
# End to end: a subscription's location filter reaches the relay in the negotiated draft.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("relay_protocols", "negotiated"),
    [(("moqt-22", "moqt-20"), "moqt-22"), (("moqt-20",), "moqt-20"), (("moqt-20", "moqt-22"), "moqt-20")],
)
async def test_a_subscription_filter_reaches_the_relay_in_the_negotiated_draft(
    relay_protocols: tuple[MoqtProtocolId, ...], negotiated: MoqtProtocolId
) -> None:
    hub = RelayHub(relay_protocols)
    publisher = await connect_relay_publisher(URL, namespace=NAMESPACE, create_transport=hub.connect_publisher)
    subscriber = await connect_relay_subscriber(URL, create_transport=hub.connect_subscriber)

    try:
        track = publisher.register_track("events")
        objects: list[MoqtObject] = []
        subscribed: list[object] = []
        parameters = MessageParameters(
            location_filter=NextObjectFilter(),
            fill_parameters=MessageParameters(location_filter=RelativeGroupFilter(groups_before_next=1)),
        )
        subscriber.subscribe(
            NAMESPACE,
            "events",
            RelaySubscriptionHandlers(on_subscribed=subscribed.append, on_object=objects.append),
            parameters=parameters,
        )
        await wait_for(lambda: len(subscribed) == 1)

        # The hub decodes each connection in the draft that connection negotiated, so the filter it
        # read is the one the subscriber sent only if both sides agreed on the framing.
        assert [subscribe.parameters for subscribe in hub.downstream_subscribes] == [parameters]
        assert hub.negotiated == [negotiated, negotiated]

        await track.write(b"after the filter")
        await wait_for(lambda: len(objects) == 1)
        assert objects[0].payload == b"after the filter"
    finally:
        subscriber.close()
        await publisher.close()
        hub.destroy()
