"""What aioquic does not expose: every private member the adapter reads or writes, each behind one name.

The send half's backpressure, the close drain, stream pruning, resets served first, the keepalive, the
stream-credit check, the incoming stream limit and client diagnostics depend on state aioquic's public API
does not expose: ``QuicStreamSender._pending``, ``_pending_eof``, ``_buffer``, ``_buffer_fin``, ``_acked_fin``
and ``_reset_error_code`` (with the public ``buffer_is_empty``, ``is_finished`` and ``reset_pending``),
``QuicStreamReceiver.stop_pending``, ``QuicConnection._streams``, ``_streams_queue``, ``_packet_number``,
``_remote_max_streams_uni``, ``_remote_max_streams_bidi``, ``_local_max_streams_uni`` (its ``value`` and
``sent``), ``_network_paths`` (each path's ``bytes_sent``) and ``_loss`` (for client diagnostics its
``_rtt_initialized``, ``_rtt_smoothed``, ``_rtt_variance``, ``_rtt_min``, the public ``congestion_window``, and
``_on_packets_lost``, which :func:`count_losses` wraps). This module is the only place that names them, so a
rename in a later aioquic fails in ``tests/test_quic_aioquic.py`` (which pins every member and the behaviour
of every function here) before it can fail silently under load, as a write that never settles.

The package requires ``aioquic>=1.7.1,<1.10``. The floor is the first release that sends a FIN which did not
fit in the packet being built; the adapter carried a retry for that until then. The ceiling is there because
these members are private, and aioquic has renamed or removed some of them between minor versions. Widen the
range after re-running that test module, and the rest of the suite, against the new minor.

The asyncio glue our own :class:`~._protocol.QuicProtocol` subclass reaches on its base class (``_quic``,
``_loop``, ``_transport``, ``_transmit_soon``, ``_process_events``, ``_connected_waiter``) stays in
``_protocol``; the pin test covers those names too.
"""

from __future__ import annotations

import math
from collections.abc import Iterable
from typing import Any

from aioquic.quic.connection import QuicConnection
from aioquic.quic.stream import QuicStream


def live_stream(quic: QuicConnection, stream_id: int) -> QuicStream | None:
    """The stream as aioquic still holds it, or ``None`` once aioquic discarded it (both halves done, all acked)."""
    return quic._streams.get(stream_id)


def transmitted(stream: QuicStream) -> bool:
    """Nothing queued on this stream still waits to be sent: every write and the FIN have been handed to the wire."""
    sender = stream.sender
    # `len`, never truthiness: RangeSet.__bool__ is not implemented.
    return len(sender._pending) == 0 and not sender._pending_eof


def acknowledged(stream: QuicStream) -> bool:
    """The peer acknowledged everything sent on this stream: no data, FIN or reset is outstanding."""
    sender = stream.sender

    if sender.is_finished:
        return True

    if sender._reset_error_code is not None:
        return False

    return not (sender._buffer or sender._pending_eof or (sender._buffer_fin is not None and not sender._acked_fin))


def reset_pending(stream: QuicStream) -> bool:
    """A reset was queued on this stream and the peer has not acknowledged it yet."""
    sender = stream.sender
    return sender._reset_error_code is not None and not sender.is_finished


def reset_code(stream: QuicStream) -> int | None:
    """The error code of the reset on this stream's sending part, or ``None`` if it was never reset.

    Either this end reset it, or aioquic did, answering the peer's STOP_SENDING with the peer's code
    (RFC 9000 §3.5).
    """
    return stream.sender._reset_error_code


def serve_resets_first(quic: QuicConnection) -> None:
    """Move the streams with a RESET_STREAM or STOP_SENDING to send to the front of aioquic's service order.

    ``_write_application`` writes those frames with ``start_frame``, which raises ``QuicPacketBuilderStop``
    when the packet has no room left, and that ends the whole ``datagrams_to_send`` call, not just the
    packet. Queued behind streams with data to send, the packet is always full by the time the loop reaches
    such a stream, so every transmit sends one packet, one per ACK, until the data ahead of it drains
    (#160). At the front the frame goes first into a fresh packet, and the rest of the call is unaffected.
    Still so in aioquic 1.9.2. It has no upstream issue yet: #569 holds the report to file, and this
    function waits on it.
    """
    queue = quic._streams_queue

    def urgent(stream: QuicStream) -> bool:
        return stream.sender.reset_pending or stream.receiver.stop_pending

    if not any(urgent(stream) for stream in queue):
        return

    first = [stream for stream in queue if urgent(stream)]
    quic._streams_queue = first + [stream for stream in queue if not urgent(stream)]


def allow_incoming_unidirectional_streams(quic: QuicConnection, count: int) -> None:
    """Let the peer keep ``count`` unidirectional streams open to this connection at once (RFC 9000 §4.6).

    aioquic starts every connection at 128 and has no option for it. It returns credit as the peer's streams
    close, so the number bounds how many are open at once. Call this before ``connect()``: the value leaves
    in the transport parameters. An option upstream would replace this: #569 holds the request to file.
    """
    limit = quic._local_max_streams_uni
    limit.value = limit.sent = count


def stream_credit_left(quic: QuicConnection, unidirectional: bool) -> bool:
    """Whether the peer's MAX_STREAMS lets this end open one more stream of the kind now (RFC 9000 §4.6).

    aioquic opens a stream past the limit anyway and holds it, blocked, until the peer raises the limit,
    so a create would hang instead of failing; the session checks first (TA-21).
    """
    stream_id = quic.get_next_available_stream_id(is_unidirectional=unidirectional)
    limit = quic._remote_max_streams_uni if unidirectional else quic._remote_max_streams_bidi
    return stream_id // 4 < limit


def packets_sent(quic: QuicConnection) -> int:
    """How many QUIC packets the connection has built so far, ACK-only ones included.

    The number grows by one for every packet ``datagrams_to_send`` returns, so a change across a
    transmit means something left for the peer. The keepalive measures send silence with it.
    """
    return quic._packet_number


def connection_stats(quic: QuicConnection) -> dict[str, float]:
    """What aioquic knows of the connection, under WebTransportConnectionStats' names and units, for client diagnostics.

    The three RTTs in milliseconds, once a first RTT sample has arrived (``smoothedRtt``, ``rttVariation``,
    ``minRtt``); the UDP payload bytes sent on every path the connection still holds (``bytesSent``); the packets it
    has built, ACK-only ones included (``packetsSent``); and ``estimatedSendRate``, in bits per second: the rate
    aioquic paces at, its congestion window over the smoothed RTT. aioquic counts no bytes received once a path is
    validated and no lost packets; :class:`~._protocol.QuicProtocol` and :func:`count_losses` count those.
    """
    loss = quic._loss
    stats: dict[str, float] = {}

    if loss._rtt_initialized:
        stats["smoothedRtt"] = loss._rtt_smoothed * 1000
        stats["rttVariation"] = loss._rtt_variance * 1000

        if math.isfinite(loss._rtt_min):
            stats["minRtt"] = loss._rtt_min * 1000

        if loss._rtt_smoothed > 0:
            stats["estimatedSendRate"] = loss.congestion_window * 8 / loss._rtt_smoothed

    stats["bytesSent"] = sum(path.bytes_sent for path in quic._network_paths)
    stats["packetsSent"] = quic._packet_number
    return stats


class LossCount:
    """The packets aioquic declared lost on one connection, and their bytes."""

    __slots__ = ("bytes", "packets")

    def __init__(self) -> None:
        self.packets = 0
        self.bytes = 0


def count_losses(quic: QuicConnection) -> LossCount:
    """Count every packet aioquic's loss detection declares lost on ``quic``, by wrapping its ``_on_packets_lost``.

    Loss detection and a PTO's probe both end there, once per lost packet, so the count is aioquic's own.
    """
    loss = quic._loss
    original = loss._on_packets_lost
    count = LossCount()

    def on_packets_lost(*, packets: Iterable[Any], **rest: Any) -> None:
        lost = list(packets)
        count.packets += len(lost)
        count.bytes += sum(packet.sent_bytes for packet in lost)
        original(packets=lost, **rest)

    loss._on_packets_lost = on_packets_lost  # ty: ignore[invalid-assignment]
    return count
