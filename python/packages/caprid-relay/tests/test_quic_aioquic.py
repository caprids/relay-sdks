"""Pins the aioquic internals the adapter reaches into, so a dependency bump fails here first.

``TestAioquicInternals`` asserts the private members by name and behaviour; ``TestAioquicFunctions`` checks
each function of ``caprid_relay.quic._aioquic``, the one module that names those members, against
real aioquic objects one state transition at a time.
"""

import asyncio

from aioquic.asyncio.protocol import QuicConnectionProtocol
from aioquic.quic.configuration import QuicConfiguration
from aioquic.quic.connection import QuicConnection
from aioquic.quic.packet_builder import QuicDeliveryState
from aioquic.quic.rangeset import RangeSet
from aioquic.quic.stream import QuicStream, QuicStreamReceiver, QuicStreamSender
from relay_helpers.quic_pair import QuicPair

from caprid_relay.quic._aioquic import (
    acknowledged,
    allow_incoming_unidirectional_streams,
    connection_stats,
    count_losses,
    live_stream,
    packets_sent,
    reset_code,
    reset_pending,
    serve_resets_first,
    stream_credit_left,
    transmitted,
)
from caprid_relay.quic._protocol import QuicProtocol


class TestAioquicInternals:
    """Pins the aioquic internals the adapter reaches into.

    The send half's backpressure, the close drain and stream pruning depend on state aioquic's public
    API does not expose. A rename in a later aioquic 1.x would otherwise fail silently and only under
    load (a write that never settles), so a dependency bump has to fail here first. Behaviour is
    asserted alongside the names, since the adapter relies on both.
    """

    async def test_the_private_aioquic_members_the_adapter_relies_on_still_exist(self) -> None:
        # Verified on aioquic 1.7.1, 1.7.2, 1.8.0, 1.9.0, 1.9.1 and 1.9.2 (the locked version): every release in the
        # range the package requires.
        # Revisit this list, and the members below, with any aioquic bump.

        # QuicStreamSender: what write() queues, what a transmit consumes (settling a write), what an
        # ACK finishes (pruning the stream), and how a reset shows.
        sender = QuicStreamSender(stream_id=2, writable=True)
        assert isinstance(sender._pending, RangeSet)
        assert len(sender._pending) == 0  # `len`, never truthiness: RangeSet.__bool__ is not implemented
        assert isinstance(sender._buffer, bytearray)
        assert sender._pending_eof is False
        assert sender._acked_fin is False
        assert sender._buffer_fin is None
        assert sender._reset_error_code is None
        assert sender.buffer_is_empty is True
        assert sender.is_finished is False

        sender.write(b"abc", end_stream=True)
        assert len(sender._pending) == 1
        assert sender._pending_eof is True
        assert sender._buffer_fin == 3
        assert sender.buffer_is_empty is False

        frame = sender.get_frame(1024)
        assert frame is not None and frame.fin and frame.data == b"abc"
        assert len(sender._pending) == 0 and sender._pending_eof is False  # transmitted

        sender.on_data_delivery(QuicDeliveryState.ACKED, 0, 3, True)
        assert sender._acked_fin is True
        assert len(sender._buffer) == 0
        assert sender.is_finished is True

        # A reset: the code `reset_code` reads, and the flag resets served first (#160) reads beside the
        # receiver's `stop_pending`.
        reset = QuicStreamSender(stream_id=6, writable=True)
        reset.write(b"abc")
        reset.reset(error_code=0)
        assert reset._reset_error_code == 0
        assert reset.reset_pending is True

        # QuicStreamReceiver: the half of a stream this end opened unidirectional is finished from the start,
        # so the acknowledged FIN or reset alone lets aioquic discard the stream and the settle path prune it.
        assert QuicStreamReceiver(stream_id=2, readable=False).is_finished is True
        assert QuicStreamReceiver(stream_id=0, readable=True).is_finished is False
        assert QuicStreamReceiver(stream_id=0, readable=True).stop_pending is False

        # The mirror image, which the adapter relies on and does not set: the unused send half of a
        # peer-initiated unidirectional stream is finished from the start, so the FIN alone lets
        # aioquic discard the stream and the settle path prune a received group's entries.
        assert QuicStreamSender(stream_id=3, writable=False).is_finished is True

        # QuicConnection / QuicStream: the live stream table the settle and drain paths read.
        connection = QuicConnection(configuration=QuicConfiguration(is_client=True))
        stream_id = connection.get_next_available_stream_id(is_unidirectional=True)
        connection.send_stream_data(stream_id, b"x")
        assert isinstance(connection._streams, dict)
        stream = connection._streams[stream_id]
        assert isinstance(stream, QuicStream)
        assert isinstance(stream.sender, QuicStreamSender)
        assert isinstance(stream.receiver, QuicStreamReceiver)
        # The per-packet stream service order.
        assert stream in connection._streams_queue
        pair = QuicPair()
        pair.open_streams(1, 10, fin=True)
        pair.send_unpaced()
        packets = [packet for space in pair.client._loss.spaces for packet in space.sent_packets.values()]
        assert packets

        # QuicConnection._packet_number: the keepalive's send clock, one per packet built.
        assert connection._packet_number == 0

        # QuicConnection._remote_max_streams_uni / _bidi: the peer's MAX_STREAMS, which the session's
        # creates check before opening a stream aioquic would otherwise hold blocked (TA-21).
        assert connection._remote_max_streams_uni == 0
        assert connection._remote_max_streams_bidi == 0

        # QuicConnection._local_max_streams_uni: the MAX_STREAMS this end grants, which the dial raises.
        granted = connection._local_max_streams_uni
        assert (granted.value, granted.sent, granted.used) == (128, 128, 0)

        # QuicConnection._loss's RTT estimate, congestion window and loss hook, and each network path's bytes_sent:
        # what client diagnostics report as the transport section (`connection_stats`, `count_losses`).
        loss = connection._loss
        assert loss._rtt_initialized is False
        assert (loss._rtt_smoothed, loss._rtt_variance, loss._rtt_min) == (0.0, 0.0, float("inf"))
        assert isinstance(loss.congestion_window, int) and loss.congestion_window > 0
        assert callable(loss._on_packets_lost)
        assert isinstance(connection._network_paths, list)
        assert pair.client._network_paths[0].bytes_sent > 0
        assert all(isinstance(packet.sent_bytes, int) for packet in packets)

        # QuicConnectionProtocol: the asyncio glue the adapter drives transmits through.
        protocol = QuicConnectionProtocol(connection)
        assert protocol._quic is connection
        assert callable(protocol._transmit_soon)
        assert callable(protocol._process_events)  # the batched receive feeds datagrams without its transmit
        assert protocol._connected_waiter is None
        assert protocol._transport is None
        assert protocol._loop is asyncio.get_running_loop()


class TestAioquicFunctions:
    """Each named question ``_aioquic`` answers, over real aioquic objects."""

    @staticmethod
    def _connection() -> QuicConnection:
        return QuicConnection(configuration=QuicConfiguration(is_client=True))

    def _stream_with(self, quic: QuicConnection, data: bytes, *, fin: bool = False) -> QuicStream:
        stream_id = quic.get_next_available_stream_id(is_unidirectional=True)
        quic.send_stream_data(stream_id, data, end_stream=fin)
        stream = live_stream(quic, stream_id)
        assert stream is not None
        return stream

    def test_live_stream_is_none_for_a_stream_aioquic_does_not_hold(self) -> None:
        quic = self._connection()
        assert live_stream(quic, 998) is None
        stream = self._stream_with(quic, b"x")
        stream_id = stream.stream_id
        assert stream_id is not None
        assert live_stream(quic, stream_id) is stream

    def test_transmitted_once_nothing_queued_remains(self) -> None:
        stream = self._stream_with(self._connection(), b"abc")
        assert not transmitted(stream)

        assert stream.sender.get_frame(1024) is not None

        assert transmitted(stream)
        assert not acknowledged(stream)  # on the wire, not yet acknowledged

    def test_a_queued_fin_counts_as_untransmitted(self) -> None:
        stream = self._stream_with(self._connection(), b"abc")
        assert stream.sender.get_frame(1024) is not None
        assert transmitted(stream)

        stream.sender.write(b"", end_stream=True)

        assert not transmitted(stream)
        assert stream.sender.get_frame(1024) is not None
        assert transmitted(stream)

    def test_acknowledged_once_data_and_fin_are_acked(self) -> None:
        stream = self._stream_with(self._connection(), b"abc", fin=True)
        frame = stream.sender.get_frame(1024)
        assert frame is not None and frame.fin
        assert not acknowledged(stream)

        stream.sender.on_data_delivery(QuicDeliveryState.ACKED, 0, 3, True)

        assert acknowledged(stream)
        assert stream.sender.is_finished

    def test_a_stream_without_a_fin_is_acknowledged_once_its_bytes_are(self) -> None:
        stream = self._stream_with(self._connection(), b"abc")
        assert stream.sender.get_frame(1024) is not None

        stream.sender.on_data_delivery(QuicDeliveryState.ACKED, 0, 3, False)

        assert acknowledged(stream)
        assert not stream.sender.is_finished  # more can still be written

    def test_reset_pending_until_the_reset_is_acknowledged(self) -> None:
        stream = self._stream_with(self._connection(), b"abc")
        assert not reset_pending(stream)

        stream.sender.reset(error_code=5)

        assert reset_pending(stream)
        assert not acknowledged(stream)

        stream.sender.on_reset_delivery(QuicDeliveryState.ACKED)

        assert not reset_pending(stream)
        assert acknowledged(stream)

    def test_reset_code_is_the_code_of_a_reset_from_either_end(self) -> None:
        pair = QuicPair()
        stream_id = pair.client.get_next_available_stream_id()
        pair.client.send_stream_data(stream_id, b"abc")
        pair.deliver()
        ours = pair.client._streams[stream_id]
        assert pair.server is not None
        theirs = pair.server._streams[stream_id]
        assert reset_code(ours) is None

        # The peer's STOP_SENDING: aioquic answers with a reset carrying the peer's code (RFC 9000 §3.5).
        pair.server.stop_stream(stream_id, 7)
        pair.deliver()
        pair.deliver()

        assert reset_code(ours) == 7
        assert reset_code(theirs) is None

        pair.server.send_stream_data(stream_id, b"x")
        pair.server.reset_stream(stream_id, 9)

        assert reset_code(theirs) == 9

    def test_a_peer_stop_after_the_fin_shows_as_a_reset_on_the_sender(self) -> None:
        # What `_settle_stream` relies on to hear of it (TA-15): from aioquic 1.9.0 there is no
        # StopSendingReceived once the application ended the sending part, only the reset on the sender.
        pair = QuicPair()
        stream_id = pair.client.get_next_available_stream_id()
        pair.client.send_stream_data(stream_id, b"abc", end_stream=True)
        pair.client._loss._pacer.packet_time = None
        held = pair.client.datagrams_to_send(pair.now)  # the FIN is on the wire, and lost
        assert held
        while pair.client.next_event() is not None:
            pass
        assert pair.server is not None
        pair.server._get_or_create_stream(0, stream_id)  # the server knows the stream without having its data
        pair.server.stop_stream(stream_id, 7)
        pair.deliver()

        assert reset_code(pair.client._streams[stream_id]) == 7

    def test_a_fin_that_does_not_fit_in_a_packet_leaves_in_a_later_one(self) -> None:
        # aioquic before 1.7.1 consumed a FIN-only frame it had no room for and never sent it, so the peer
        # never saw the stream end. The adapter carried a retry for that until its floor moved past it.
        pair = QuicPair()
        pair.open_streams(40, 1000)  # more than the congestion window, so every packet is full
        fin_only = pair.client.get_next_available_stream_id(is_unidirectional=True)
        pair.client.send_stream_data(fin_only, b"", end_stream=True)

        for _ in range(100):
            pair.deliver(step=0.05)

        assert live_stream(pair.client, fin_only) is None  # acknowledged and discarded

    def test_a_reset_behind_queued_data_holds_a_transmit_to_one_packet_until_served_first(self) -> None:
        # What aioquic does, 1.9.2 included (#160): the RESET_STREAM's `start_frame` raises QuicPacketBuilderStop
        # in a full packet, which ends the whole transmit. If this starts sending more, aioquic fixed it.
        stalled = QuicPair()
        stream_ids = stalled.open_streams(40, 1000)
        stalled.client.reset_stream(stream_ids[-1], 0)

        assert stalled.send_unpaced() == 1

        # Served first, the same transmit fills the congestion window.
        served = QuicPair()
        stream_ids = served.open_streams(40, 1000)
        served.client.reset_stream(stream_ids[-1], 0)

        serve_resets_first(served.client)

        assert served.client._streams_queue[0].stream_id == stream_ids[-1]
        assert served.send_unpaced() > 5
        assert served.client._loss.congestion_window - served.client._loss.bytes_in_flight < 1200

    def test_a_stop_sending_is_served_first_too(self) -> None:
        pair = QuicPair()
        pair.open_streams(40, 1000)
        stream_id = pair.client.get_next_available_stream_id()
        pair.client.send_stream_data(stream_id, b"")
        pair.client.stop_stream(stream_id, 0)

        serve_resets_first(pair.client)

        assert pair.client._streams_queue[0].stream_id == stream_id
        assert pair.send_unpaced() > 5

    def test_serve_resets_first_keeps_the_order_when_nothing_is_urgent(self) -> None:
        pair = QuicPair()
        pair.open_streams(3, 10)
        before = list(pair.client._streams_queue)

        serve_resets_first(pair.client)

        assert pair.client._streams_queue == before

    def test_allow_incoming_unidirectional_streams_sets_the_limit_the_peer_is_granted(self) -> None:
        pair = QuicPair(prepare=lambda quic: allow_incoming_unidirectional_streams(quic, 300))

        assert pair.server is not None
        assert pair.server._remote_max_streams_uni == 300
        assert pair.server._remote_max_streams_bidi == 128  # the other kind keeps aioquic's own

    def test_packets_sent_counts_every_packet_built(self) -> None:
        quic = self._connection()
        assert packets_sent(quic) == 0
        quic.connect(("127.0.0.1", 4433), now=0.0)
        datagrams = quic.datagrams_to_send(now=0.0)
        assert datagrams and packets_sent(quic) >= len(datagrams)
        before = packets_sent(quic)
        assert quic.datagrams_to_send(now=0.0) == []
        assert packets_sent(quic) == before  # nothing built, nothing counted

    def test_connection_stats_reads_the_rtts_bytes_packets_and_send_rate_under_webtransport_names(self) -> None:
        unmeasured = QuicConnection(configuration=QuicConfiguration(is_client=True))
        # Before any RTT sample: no RTT and no rate, only counters.
        assert connection_stats(unmeasured) == {"bytesSent": 0, "packetsSent": 0}

        pair = QuicPair()
        loss = pair.client._loss
        stats = connection_stats(pair.client)
        assert loss._rtt_initialized is True
        assert stats["smoothedRtt"] == loss._rtt_smoothed * 1000 > 0
        assert stats["rttVariation"] == loss._rtt_variance * 1000
        assert stats["minRtt"] == loss._rtt_min * 1000 > 0
        assert stats["estimatedSendRate"] == loss.congestion_window * 8 / loss._rtt_smoothed
        assert stats["bytesSent"] == sum(path.bytes_sent for path in pair.client._network_paths) > 1200
        assert stats["packetsSent"] == pair.client._packet_number > 0

    def test_count_losses_counts_the_packets_aioquic_declares_lost_and_their_bytes(self) -> None:
        pair = QuicPair()
        lost = count_losses(pair.client)
        assert (lost.packets, lost.bytes) == (0, 0)
        # A flight that never arrives, then later packets that do: their acknowledgement declares the first lost
        # (RFC 9002's packet threshold of 3).
        pair.open_streams(4, 1000)
        pair.client._loss._pacer.packet_time = None  # one flight, unpaced
        dropped = pair.client.datagrams_to_send(pair.now)
        assert len(dropped) >= 4
        for _ in range(6):
            pair.open_streams(1, 1000)
            pair.deliver()
        assert lost.packets == len(dropped)
        assert lost.bytes == sum(len(datagram) for datagram, _address in dropped)

    def test_stream_credit_left_follows_the_peer_max_streams(self) -> None:
        pair = QuicPair()
        quic = pair.client
        uni = quic._remote_max_streams_uni
        bidi = quic._remote_max_streams_bidi
        assert uni > 0 and bidi > 0  # the transport parameters granted some

        for _ in range(uni):
            assert stream_credit_left(quic, unidirectional=True)
            quic.send_stream_data(quic.get_next_available_stream_id(is_unidirectional=True), b"", False)

        assert not stream_credit_left(quic, unidirectional=True)
        assert stream_credit_left(quic, unidirectional=False)  # each kind has its own limit
        quic._remote_max_streams_uni += 1  # what a MAX_STREAMS frame does
        assert stream_credit_left(quic, unidirectional=True)


class _Transport:
    def __init__(self) -> None:
        self.sent: list[bytes] = []

    def sendto(self, data: bytes, address: object) -> None:
        self.sent.append(data)


class TestProtocolTransmit:
    async def test_every_transmit_serves_a_queued_reset_first(self) -> None:
        # The live symptom (#160): a write's deadline resets its stream while a backlog is queued, and
        # without the reorder each transmit sends one packet, so the backlog drains one packet per ACK.
        pair = QuicPair()
        stream_ids = pair.open_streams(40, 1000)
        pair.client.reset_stream(stream_ids[-1], 0)
        transport = _Transport()
        protocol = QuicProtocol(pair.client)
        protocol.connection_made(transport)  # ty: ignore[invalid-argument-type]
        pair.client._loss._pacer.packet_time = None  # count what the congestion window allows

        protocol.transmit()

        assert len(transport.sent) > 5
        assert not pair.client._streams[stream_ids[-1]].sender.reset_pending  # the RESET_STREAM went out
