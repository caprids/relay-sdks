"""The latest-value reader: a subscription's or a want's handlers that deliver only the newest value of a latest-wins
track, such as telemetry or a control. See the "Latest-value reading" section of ``spec/behavior.md``.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, TypeVar, overload

from moq_core import MoqtObject, PublishDone, RequestError, SubscribeOk

from ._subscription import synchronous_callback
from .connect import TypedSubscriptionHandlers
from .supervised_subscriber import RestartReason, TypedWantHandlers, WantSwitchedInfo, _with_track
from .typed_track import PayloadCodec

_log = logging.getLogger("caprid_relay")

T = TypeVar("T")


@dataclass(frozen=True, slots=True)
class LatestValueStats:
    """What a :class:`LatestValueReader` dropped and delivered, cumulative across restarts."""

    delivered: int = 0
    """Values passed to ``on_value``."""
    superseded: int = 0
    """Objects dropped because a newer one had already been judged."""
    late: int = 0
    """Newer values dropped because ``late`` returned true."""
    catch_ups: int = 0
    """Times the reader called ``on_catch_up``."""
    undecodable: int = 0
    """Newer objects dropped because the ``codec`` raised on them; each still supersedes older ones."""


class LatestValueReader:
    """Read a latest-wins track: drop each object whose location (group, then object) is not after every one judged
    since the start or the last restart (a want's Restart or Move, or a later accepted subscription), and each one the
    ``late`` predicate rejects.

    ``on_value`` receives each value newer than every one judged before it. ``late`` is the application's test that a
    newer value still arrived too late to act on, such as a capture time in the payload against the viewer's clock; a
    late value is dropped and still supersedes older ones. ``on_catch_up`` runs on the first late value since the start
    or since a delivered value, and not again until a value is delivered; a restart does not re-arm it. Its usual body
    is ``SupervisedSubscriber.catch_up(key)``, whose restart restarts the reader. An exception from any of the three
    is logged on the ``caprid_relay`` logger and the reader carries on; a ``late`` that raises counts as false.

    With ``codec`` (a typed track's, such as ``Telemetry.codec``), ``on_value`` and ``late`` receive the decoded value
    and the object. The location check runs first, then the codec, then ``late``. An object the codec raises on is
    still judged, so it supersedes older ones, but it is neither delivered nor late: it counts in ``undecodable`` and
    goes to ``on_decode_error``, or without one is logged as a warning.

    Pass :meth:`subscription_handlers` to ``RelaySubscriber.subscribe`` or :meth:`want_handlers` to
    ``SupervisedSubscriber.want``. A want read through a reader keeps ``drain`` at 0, the default: a drained old
    subscription's groups would arrive after the Move, numbered against the old one.

    A later accepted subscription, after the reader judged a value since the start or the last restart (one reader
    handed to a new want or subscription), starts the reader over as a Restart does: its group IDs are its own
    track's, and judged against the old track's newest group every value would be dropped as superseded until it
    passed it. That relies on a subscription's objects following its ``on_subscribed``, as a subscription and a want
    deliver them.
    """

    @overload
    def __init__(
        self,
        on_value: Callable[[MoqtObject], None],
        *,
        codec: None = None,
        late: Callable[[MoqtObject], bool] | None = None,
        on_catch_up: Callable[[], None] | None = None,
    ) -> None: ...
    @overload
    def __init__(
        self,
        on_value: Callable[[T, MoqtObject], None],
        *,
        codec: PayloadCodec[T],
        late: Callable[[T, MoqtObject], bool] | None = None,
        on_catch_up: Callable[[], None] | None = None,
        on_decode_error: Callable[[Exception, MoqtObject], None] | None = None,
    ) -> None: ...
    def __init__(
        self,
        on_value: Callable[..., None],
        *,
        codec: PayloadCodec[Any] | None = None,
        late: Callable[..., bool] | None = None,
        on_catch_up: Callable[[], None] | None = None,
        on_decode_error: Callable[[Exception, MoqtObject], None] | None = None,
    ) -> None:
        if not callable(on_value):
            raise TypeError("on_value must be callable")
        if late is not None and not callable(late):
            raise TypeError("late must be callable")
        if on_catch_up is not None and not callable(on_catch_up):
            raise TypeError("on_catch_up must be callable")
        if codec is not None and (
            not callable(getattr(codec, "encode", None)) or not callable(getattr(codec, "decode", None))
        ):
            raise TypeError("codec must have callable encode and decode")
        if on_decode_error is not None and not callable(on_decode_error):
            raise TypeError("on_decode_error must be callable")
        if on_decode_error is not None and codec is None:
            raise TypeError("on_decode_error needs a codec")
        self._on_value = on_value
        self._codec = codec
        self._late = late
        self._on_catch_up = on_catch_up
        # Held to the synchronous callback policy, as a typed subscription's is: an async one is refused here.
        self._on_decode_error = (
            None if on_decode_error is None else synchronous_callback("on_decode_error", on_decode_error)
        )
        self._newest: tuple[int, int] | None = None
        self._catch_up_signalled = False
        self._delivered = 0
        self._superseded = 0
        self._late_count = 0
        self._catch_ups = 0
        self._undecodable = 0

    @property
    def stats(self) -> LatestValueStats:
        """A snapshot of the counters."""
        return LatestValueStats(self._delivered, self._superseded, self._late_count, self._catch_ups, self._undecodable)

    # --- handlers

    def subscription_handlers(
        self,
        *,
        on_error: Callable[[RequestError], None] | None = None,
        on_publisher_done: Callable[[PublishDone], None] | None = None,
    ) -> TypedSubscriptionHandlers[Any]:
        """Handlers for one subscription, with the application's own error and completion callbacks. Typed handlers
        with no value callbacks, so they go with a track name or with any typed track."""
        return TypedSubscriptionHandlers(
            on_subscribed=self._subscribed,
            on_error=on_error,
            on_object=self._object,
            on_publisher_done=on_publisher_done,
        )

    def want_handlers(
        self,
        *,
        on_subscribed: (
            Callable[[SubscribeOk, tuple[str, ...]], None] | Callable[[SubscribeOk, tuple[str, ...], str], None] | None
        ) = None,
        on_publisher_done: Callable[[PublishDone], None] | None = None,
        on_restarted: Callable[[RestartReason, tuple[str, ...]], None] | None = None,
        on_switched: Callable[[WantSwitchedInfo], None] | None = None,
        on_error: Callable[[BaseException], None] | None = None,
    ) -> TypedWantHandlers[Any]:
        """Handlers for a want. A Restart and a Move start the reader over, since the new subscription numbers its
        groups afresh; so does a later accepted subscription after the reader judged a value (a new want handed the
        same reader). The application's callbacks run after. ``on_subscribed`` gets the track as its third argument
        when it takes one, as a want's own does."""
        # Guarded here, since the want's own guard sees only the wrappers: an async callback is refused, a returned
        # awaitable observed.
        application_subscribed = (
            None
            if on_subscribed is None
            else _with_track(on_subscribed, synchronous_callback("on_subscribed", on_subscribed))
        )
        application_restarted = None if on_restarted is None else synchronous_callback("on_restarted", on_restarted)
        application_switched = None if on_switched is None else synchronous_callback("on_switched", on_switched)

        def subscribed(info: SubscribeOk, namespace: tuple[str, ...], track: str | None = None) -> None:
            self._subscribed(info)
            if application_subscribed is not None:
                application_subscribed(info, namespace, "" if track is None else track)

        def restarted(reason: RestartReason, namespace: tuple[str, ...]) -> None:
            self._restart()
            if application_restarted is not None:
                application_restarted(reason, namespace)

        def switched(info: WantSwitchedInfo) -> None:
            self._restart()
            if application_switched is not None:
                application_switched(info)

        return TypedWantHandlers(
            on_subscribed=subscribed,
            on_object=self._object,
            on_publisher_done=on_publisher_done,
            on_restarted=restarted,
            on_switched=switched,
            on_error=on_error,
        )

    # --- judging

    def _restart(self) -> None:
        # A restart does not re-arm the catch-up: a replacement late from its first value is still behind the old
        # subscription's bytes on the viewer's link, and catching up again would only repeat the gap.
        self._newest = None

    def _subscribed(self, _info: SubscribeOk) -> None:
        # Nothing judged since the start or the last restart leaves nothing to forget, so the first subscription and
        # one right after a Restart (a want's retry) change nothing; a later one starts the reader over.
        self._restart()

    def _object(self, obj: MoqtObject) -> None:
        # A status object (an end of group or track) carries no value.
        if obj.status != "normal":
            return
        location = (obj.group_id, obj.object_id)
        if self._newest is not None and location <= self._newest:
            self._superseded += 1
            return
        self._newest = location
        # With a codec, the value is what `late` and `on_value` judge; one that does not decode is judged and dropped.
        args: tuple[Any, ...] = (obj,)
        if self._codec is not None:
            try:
                args = (self._codec.decode(obj.payload), obj)
            except Exception as error:
                self._undecodable += 1
                self._decode_failed(error, obj)
                return
        if self._is_late(args):
            self._late_count += 1
            if self._catch_up_signalled:
                return
            self._catch_up_signalled = True
            self._catch_ups += 1
            if self._on_catch_up is not None:
                try:
                    self._on_catch_up()
                except Exception:
                    _log.exception("on_catch_up raised; the latest-value reader carries on")
            return
        self._catch_up_signalled = False
        self._delivered += 1
        try:
            self._on_value(*args)
        except Exception:
            _log.exception("on_value raised; the latest-value reader carries on")

    def _decode_failed(self, error: Exception, obj: MoqtObject) -> None:
        if self._on_decode_error is None:
            _log.warning(
                "An object did not decode (group %d, object %d); the latest-value reader skips it",
                obj.group_id,
                obj.object_id,
                exc_info=error,
            )
            return
        try:
            self._on_decode_error(error, obj)
        except Exception:
            _log.exception("on_decode_error raised; the latest-value reader carries on")

    def _is_late(self, args: tuple[Any, ...]) -> bool:
        if self._late is None:
            return False
        try:
            return self._late(*args) is True
        except Exception:
            _log.exception("late raised; the latest-value reader delivers the value")
            return False
