"""What aioquic's HTTP/3 layer does not expose: the ``H3Connection`` private members the accepting end uses.

``H3Connection._stream`` and ``_peer_control_stream_id``, each behind one name, the way
``caprid_relay.quic._aioquic`` names the QUIC layer's. ``tests/test_webtransport_accepting_end.py`` pins them,
so a rename in a later aioquic 1.x fails there rather than in the TypeScript suite's Chromium target.
"""

from __future__ import annotations

from aioquic.h3.connection import H3Connection


def forget_h3_stream(h3: H3Connection, stream_id: int) -> None:
    """Drop the HTTP/3 record of a stream aioquic discarded.

    aioquic's HTTP/3 layer forgets a stream once both halves ended, which it never learns for a
    WebTransport stream that was reset or stopped: those events go to the stream's session, not to it.
    """
    h3._stream.pop(stream_id, None)


def peer_control_stream_id(h3: H3Connection) -> int | None:
    """The peer's HTTP/3 control stream, once its stream type has been read; ``None`` before that.

    The protocol needs it to recognise the peer ending that stream (see ``protocol.WebTransportProtocol``),
    which aioquic otherwise turns into a connection close before later events in the same flight.
    """
    return h3._peer_control_stream_id
