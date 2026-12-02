"""Transports whose control stream the test can stop, for the §6.3 control-stream watchers.

Both session drivers watch the control stream they open, through ``wait_acknowledged``. The in-memory
transports report no acknowledgement, so these wrap one and stand in for a transport that does.
"""

from __future__ import annotations

import asyncio
from typing import Any

from moq_core.transport import MoqtTransport, SendStream


class StreamStopped(Exception):
    """A peer STOP_SENDING / RESET_STREAM against a send stream (TA-20)."""

    source = "stream"

    def __init__(self, code: int = 2) -> None:
        super().__init__("peer stopped the stream")
        self.stream_error_code = code


class StopableControlStream:
    """A session's outbound control stream, with a peer stop the test triggers.

    Models a production send half (e.g. ``caprid_relay``'s ``_SendHalf``): ``wait_acknowledged``
    hangs while the stream is healthy -- which the control stream always is after SETUP, never
    closed for the session's lifetime -- and settles with the peer's STOP_SENDING / RESET error the
    moment the peer stops it. The session's §6.3 control-stream watcher awaits this; ``peer_stop``
    ends the session immediately, even though the control stream itself is idle and the transport
    stays open.
    """

    def __init__(self, inner: SendStream) -> None:
        self._inner = inner
        self._delivery: asyncio.Future[None] = asyncio.get_running_loop().create_future()

    async def write(self, data: bytes) -> None:
        await self._inner.write(data)

    async def close(self) -> None:
        await self._inner.close()

    def abort(self, reason: object = None) -> None:
        self._inner.abort(reason)

    async def wait_acknowledged(self) -> None:
        await self._delivery

    def peer_stop(self, error: BaseException) -> None:
        """The peer sent STOP_SENDING / RESET_STREAM against the control stream (TA-20)."""
        if not self._delivery.done():
            self._delivery.set_exception(error)
            self._delivery.exception()  # consume, to avoid "never retrieved"


class ControlStreamTransport:
    """A transport whose first unidirectional stream (the session's control stream) is stoppable.

    Wraps a real transport so the session's control stream (the first uni stream it opens) is a
    :class:`StopableControlStream`; every later uni stream is the underlying stream untouched, so
    data streams behave as before.
    """

    def __init__(self, inner: MoqtTransport) -> None:
        self._inner = inner
        self.control: StopableControlStream | None = None

    def incoming_unidirectional_streams(self) -> Any:
        return self._inner.incoming_unidirectional_streams()

    def incoming_bidirectional_streams(self) -> Any:
        return self._inner.incoming_bidirectional_streams()

    async def create_unidirectional_stream(self) -> SendStream:
        stream = await self._inner.create_unidirectional_stream()
        if self.control is None:
            self.control = StopableControlStream(stream)
            return self.control
        return stream

    async def create_bidirectional_stream(self) -> Any:
        return await self._inner.create_bidirectional_stream()

    def close(self, close_code: int = 0, reason: str = "") -> None:
        self._inner.close(close_code, reason)

    async def wait_closed(self) -> None:
        await self._inner.wait_closed()


class SessionEnded(Exception):
    """An operation failed because the session ended (TA-23), carrying the peer's close code (TA-24)."""

    source = "session"

    def __init__(self, close_code: int = 0) -> None:
        super().__init__(f"peer closed the session (code 0x{close_code:x})")
        self.close_code = close_code


class EndingControlStreamTransport(ControlStreamTransport):
    """A transport that ends the way the native one does: its streams fail before ``wait_closed`` settles.

    :meth:`end` fails the control stream in the turn the session ends. ``wait_closed`` settles only
    at :meth:`release`, as the native transport's does once its UDP socket is released, and then
    returns or raises ``closure``. ``end_aware`` chooses whether the optional ``ended`` property
    reports the end; ``closes`` records what the session passed to ``close``.
    """

    def __init__(self, inner: MoqtTransport, *, end_aware: bool, closure: BaseException | None = None) -> None:
        super().__init__(inner)
        self._end_aware = end_aware
        self._closure = closure
        self._session_ended = False
        self._released: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self.closes: list[tuple[int, str]] = []

    @property
    def ended(self) -> bool:
        return self._end_aware and self._session_ended

    def end(self, stream_error: BaseException) -> None:
        """The session ended: the control stream fails with ``stream_error`` in the same turn."""
        assert self.control is not None
        self._session_ended = True
        self.control.peer_stop(stream_error)

    def release(self) -> None:
        self._released.set_result(None)

    def close(self, close_code: int = 0, reason: str = "") -> None:
        self.closes.append((close_code, reason))

    async def wait_closed(self) -> None:
        await self._released
        if self._closure is not None:
            raise self._closure
