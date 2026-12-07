"""The frame reader: a subscription's or a want's handlers that read its track as frames in decode order.

It drives a sequencer it is given (``moq_media.FrameSequencer`` qualifies), which owns the ordering, the deadlines
and the LOC format, so this package stays free of the format package. See the "Media subscribing" section of
``spec/behavior.md``.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Generic, Protocol, TypeVar

from moq_core import KeyValuePair, MoqtObject, PublishDone, RequestError, SubgroupEnd, SubgroupReset, SubscribeOk

from ._diagnostics_report import ArrivalReport, diagnostics_option
from ._subscription import synchronous_callback
from .connect import RelaySubscriptionHandlers
from .supervised_subscriber import RestartReason, WantHandlers, WantSwitchedInfo, _with_track

if TYPE_CHECKING:
    from .diagnostics import Diagnostics

F = TypeVar("F")
F_co = TypeVar("F_co", covariant=True)

# Poll at least this often while a wait runs: another track may reset or re-anchor the shared clock meanwhile.
_CLOCK_RECHECK_US = 50_000


class FrameReaderPoll(Protocol[F_co]):
    """What a sequencer's ``poll()`` returns: the frames ready now, and when to poll again in microseconds."""

    @property
    def frames(self) -> Sequence[F_co]: ...

    @property
    def wait_us(self) -> int | None: ...


class FrameReaderSequencer(Protocol[F_co]):
    """What a :class:`FrameReader` drives: ``moq_media.FrameSequencer`` qualifies."""

    track_properties: Sequence[KeyValuePair]

    def object(self, obj: MoqtObject) -> None: ...

    def group_ended(self, group_id: int) -> None: ...

    def group_reset(self, group_id: int) -> None: ...

    def restart(self) -> None: ...

    def poll(self, max_frames: int | None = None) -> FrameReaderPoll[F_co]: ...


class FrameReader(Generic[F]):
    """Read a track as frames: feed the sequencer every event, and poll it as the application reads, or when a wait it
    reports ends (at most 50 ms on, since another track may move a shared clock). Iterate it for the frames, in decode
    order; :meth:`close` ends the iteration.

    Pass :meth:`subscription_handlers` to ``RelaySubscriber.subscribe`` or :meth:`want_handlers` to
    ``SupervisedSubscriber.want``. Each group is one subgroup, as the frame writer sends it, so a subgroup's end is its
    group's. A want read through a reader keeps ``drain`` at 0, the default: a drained old subscription's groups would
    arrive after the Move, indistinguishable from the new one's. Frames wait in the sequencer until they are read, and
    lateness is judged then, so a slow reader gets fresh frames rather than a backlog.

    ``diagnostics`` is a scope from :mod:`caprid_relay.diagnostics` (spec/behavior.md, "Client diagnostics"), such as
    ``diagnostics.scope("p2/audio")``. The reader reports a ``receive`` section with what it reads (the ``namespace``
    and ``track`` of a want's current subscription), the objects it read and their payload bytes, how long since the
    latest (``sinceObjectMs``), its arrival gaps and the longest, the objects that arrived after a later one and the
    longest such wait, the spread of arrival delays over the last five seconds, and the sequencer's counters
    (``sequencer``, under the TypeScript SDK's names), and an ``arrival-gap`` event when objects stop for longer than
    250 ms, or eight times their usual interval if that is longer. A gap counts only within one subscription: the
    silence before an accepted subscription's first object (a later want handed the same reader) and around a Restart
    or a Move is not one. Give each reader its own scope.
    """

    def __init__(self, sequencer: FrameReaderSequencer[F], *, diagnostics: Diagnostics | None = None) -> None:
        reporting = diagnostics_option(diagnostics)
        self._sequencer = sequencer
        self._changed: asyncio.Event | None = None
        self._closed = False
        # An object arrived since the sequencer last started over: a subscription accepted now is a later one on this
        # reader (an application reuses it for a new want, or a want's next track), whose group IDs are its own.
        self._read = False
        self._arrivals = None if reporting is None else ArrivalReport(reporting, sequencer)

    @property
    def closed(self) -> bool:
        """Whether :meth:`close` was called."""
        return self._closed

    def close(self) -> None:
        """Stop delivering and drop frames not yet read. Later events are ignored."""
        self._closed = True
        if self._arrivals is not None:
            self._arrivals.close()
        self._wake()

    def __aiter__(self) -> FrameReader[F]:
        return self

    async def __anext__(self) -> F:
        while not self._closed:
            # One frame per read: whatever waits stays in the sequencer, judged late when it is taken.
            result = self._sequencer.poll(1)
            if result.frames:
                return result.frames[0]
            changed = self._changed = self._changed or asyncio.Event()
            changed.clear()
            timeout = None if result.wait_us is None else min(result.wait_us, _CLOCK_RECHECK_US) / 1_000_000
            try:
                await asyncio.wait_for(changed.wait(), timeout)
            except TimeoutError:
                pass
        raise StopAsyncIteration

    # --- handlers

    def subscription_handlers(
        self,
        *,
        on_error: Callable[[RequestError], None] | None = None,
        on_publisher_done: Callable[[PublishDone], None] | None = None,
    ) -> RelaySubscriptionHandlers:
        """Handlers for one subscription, with the application's own error and completion callbacks."""
        return RelaySubscriptionHandlers(
            on_subscribed=self._subscribed,
            on_error=on_error,
            on_object=self._object,
            on_subgroup_end=self._subgroup_end,
            on_subgroup_reset=self._subgroup_reset,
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
    ) -> WantHandlers:
        """Handlers for a want. A Restart and a Move start the sequencer over; the application's callbacks run after. So
        does a later subscription accepted after the reader read objects (a new want handed the same reader), since its
        group IDs are its own track's.
        ``on_subscribed`` gets the track as its third argument when it takes one, as a want's own does."""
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
            if track is not None and self._arrivals is not None and not self._closed:
                self._arrivals.target(namespace, track)
            if application_subscribed is not None:
                application_subscribed(info, namespace, "" if track is None else track)

        def restarted(reason: RestartReason, namespace: tuple[str, ...]) -> None:
            if self._arrivals is not None:
                self._arrivals.restarted()
            self._restart(self._sequencer.restart)
            if application_restarted is not None:
                application_restarted(reason, namespace)

        def switched(info: WantSwitchedInfo) -> None:
            def move() -> None:
                self._sequencer.restart()
                self._sequencer.track_properties = info.subscribed.track_properties

            if self._arrivals is not None:
                self._arrivals.restarted()
                self._arrivals.target(info.to_namespace, info.to_track)
            self._restart(move)
            if application_switched is not None:
                application_switched(info)

        return WantHandlers(
            on_subscribed=subscribed,
            on_object=self._object,
            on_subgroup_end=self._subgroup_end,
            on_subgroup_reset=self._subgroup_reset,
            on_publisher_done=on_publisher_done,
            on_restarted=restarted,
            on_switched=switched,
            on_error=on_error,
        )

    def _subscribed(self, info: SubscribeOk) -> None:
        if self._closed:
            return
        if self._read:
            # A later subscription on a reader that already read one: start over, as at a Restart, so its frames are
            # not judged behind the old track's groups. The first, and one right after a Restart (a want's retry), need
            # not.
            def resubscribe() -> None:
                self._sequencer.restart()
                self._sequencer.track_properties = info.track_properties

            if self._arrivals is not None:
                self._arrivals.restarted()
            self._restart(resubscribe)
        else:
            self._sequencer.track_properties = info.track_properties
            if self._arrivals is not None:
                self._arrivals.subscribed()

    def _object(self, obj: MoqtObject) -> None:
        if not self._closed:
            self._read = True
            if self._arrivals is not None:
                self._arrivals.arrived(obj)
        self._event(lambda: self._sequencer.object(obj))

    def _subgroup_end(self, end: SubgroupEnd) -> None:
        self._event(lambda: self._sequencer.group_ended(end.group_id))

    def _subgroup_reset(self, reset: SubgroupReset) -> None:
        self._event(lambda: self._sequencer.group_reset(reset.group_id))

    # --- delivery

    def _restart(self, apply: Callable[[], None]) -> None:
        """Start the sequencer over: what arrives next is a new subscription's."""
        if not self._closed:
            self._read = False
        self._event(apply)

    def _event(self, apply: Callable[[], None]) -> None:
        if self._closed:
            return
        apply()
        self._wake()

    def _wake(self) -> None:
        if self._changed is not None:
            self._changed.set()
