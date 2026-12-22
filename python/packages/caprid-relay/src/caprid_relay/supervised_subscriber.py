"""The supervised subscriber: one subscriber connection at a time, replaced with backoff whenever it
ends, and one supervisor per wanted track that keeps a subscription to it open across connections,
publisher restarts and generations.

Each want retries the announce race, resubscribes at once after a publisher's done on a fixed
namespace that had made progress, backs off after any other done or a rejection (cut short when its
namespace is announced again), resubscribes a subscription that went stale, and follows a
supervised publisher's newest generation through namespace discovery. Objects are never fetched to
fill a gap: a replacement subscription starts live, and ``on_restarted`` tells the application to
drop state that assumed continuity. A move to a newer generation, or to another track or parameters
on a re-want, is made before the break instead, as ``switch_to`` makes one (issue #282): the
replacement opens while the current subscription keeps delivering, and ``on_switched`` marks the
cutover. Before the connection's credential expires, the supervisor rotates to a new connection the
same way (issue #261): every want's subscription moves to it make-before-break, and a want that
keeps its target sees no break and no repeat. Publishing-roots views (:mod:`caprid_relay.publishing_roots`)
follow the roots publishing under a prefix from the same per-connection discovery. It is a view over
the one supervision loop (``_supervisor.py``) whose connections each subscribe. See
``spec/behavior.md``, "Supervised connections". The counterpart of ``ts/src/supervised-subscriber.ts``.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
from collections.abc import Awaitable, Callable, Sequence
from copy import deepcopy
from dataclasses import dataclass, field, fields, replace
from types import TracebackType
from typing import TYPE_CHECKING, Any, Generic, Literal, Self, TypeAlias, TypeVar, overload

from moq_core import (
    PUBLISH_DONE_STATUS,
    Closed,
    MessageParameters,
    MoqtObject,
    PublishDone,
    RequestError,
    SubgroupEnd,
    SubgroupReset,
    SubscribeOk,
)

from ._awaitable import RelayAwaitable
from ._diagnostics_report import WantReport, diagnostics_option, js_round, monotonic_ms
from ._discovery import (
    DISCOVERY_LINGER,
    DiscoveryIndex,
    DiscoveryWatchHandlers,
    discovery_ending,
    refused_for_good,
)
from ._subscription import (
    ObjectEvent,
    RelaySubscription,
    SubgroupEndEvent,
    SubgroupResetEvent,
    SubscriptionEnd,
    SubscriptionRequestError,
    synchronous_callback,
)
from ._supervision import (
    RECONNECT_BACKOFF,
    RESUBSCRIBE_BACKOFF,
    SupervisedStatus,
    SupervisionBackoff,
    _Backoff,
    backoff_delay,
    backoff_options,
    goaway_host_option,
    is_fresh_namespace_rejection,
    is_permanent_request_error,
    on_cancel,
    rotate_before_option,
    wait_any,
)
from ._supervisor import SupervisedConnection, Supervisor, _Connection
from ._validation import Namespace, namespace_fields, prefix_fields, track_name
from ._write_slot import _observe
from .cancellation import CancellationToken
from .connect import RelaySubscriber, RelaySubscriptionHandlers, connect_relay_subscriber
from .connect_session import (
    DEFAULT_CONNECT_TIMEOUT,
    DEFAULT_REQUEST_TIMEOUT,
    Framing,
    RelayTransportFactory,
    TokenProvider,
    validate_timeout,
)
from .publishing_roots import PublishingRoots, PublishingRootsHandlers
from .switchable import Until, _check_drain, _held_after, _HeldEvent, _hold, _until_predicate
from .typed_track import TypedTrack, _value_delivery

T = TypeVar("T")

_log = logging.getLogger("caprid_relay")

RestartReason: TypeAlias = Literal["publisher-done", "stale", "generation", "connection", "terminated", "catch-up"]
"""Why a want replaced its subscription.

``publisher-done``: the relay sent PUBLISH_DONE. ``stale``: no object arrived for ``stale_after``.
``generation``: the current generation was withdrawn with none newer, or a move to a newer one
could not be made before the break. ``connection``:
the subscriber connection ended and was replaced. ``terminated``: the relay ended the subscription
with REQUEST_ERROR after accepting it. ``catch-up``: the application called ``catch_up(key)`` because the
subscription delivered too late to use.
"""

if TYPE_CHECKING:
    from .diagnostics import Diagnostics


@dataclass(frozen=True, slots=True)
class WantSwitchedInfo:
    """What ``on_switched`` receives at a want's cutover."""

    from_namespace: tuple[str, ...]
    """The namespace the want delivered from before the cutover: the generation's, when following one."""
    from_track: str
    """The track the want delivered from before the cutover."""
    to_namespace: tuple[str, ...]
    """The namespace it delivers from now."""
    to_track: str
    """The track it delivers from now."""
    subscribed: SubscribeOk
    """The new subscription's acceptance info."""


@dataclass(slots=True, kw_only=True)
class WantHandlers:
    """The callbacks a want delivers to. Like :class:`RelaySubscriptionHandlers`, they must be synchronous."""

    on_subscribed: (
        Callable[[SubscribeOk, tuple[str, ...]], None] | Callable[[SubscribeOk, tuple[str, ...], str], None] | None
    ) = None
    """A subscription was accepted. The second argument is the namespace it was made on: the
    generation's, when following one. A callback that takes a third positional argument also gets
    the track it was made on. A move's replacement reports its acceptance in ``on_switched``
    instead."""
    on_object: Callable[[MoqtObject], None] | None = None
    """One object, from whichever subscription is current."""
    on_subgroup_end: Callable[[SubgroupEnd], None] | None = None
    """A subgroup stream ended cleanly."""
    on_subgroup_reset: Callable[[SubgroupReset], None] | None = None
    """A subgroup stream was reset."""
    on_publisher_done: Callable[[PublishDone], None] | None = None
    """The relay sent PUBLISH_DONE on the current subscription.

    With ``generations=True``, TRACK_ENDED waits for a newer generation of this track. Trailing streams
    may still deliver objects for up to one second before ``on_restarted``. Other statuses
    retry after backoff or when a new generation appears.

    On a fixed namespace the want retries immediately after progress to pick up a replacement publisher,
    otherwise after backoff or a fresh announcement. The relay may replay the cached last group and
    end-of-track. To identify repeats, compare group and object IDs within the same publication.
    A new publisher can reuse those IDs.
    """
    on_restarted: Callable[[RestartReason, tuple[str, ...]], None] | None = None
    """An accepted subscription ended and the want will replace it: drop decoder state that assumed
    continuity. Receives the reason and the namespace the ended subscription was made on. Called
    before any object of the replacement; the gap is never filled."""
    on_switched: Callable[[WantSwitchedInfo], None] | None = None
    """A move's cutover: the want now delivers from the ``to_`` subscription, and the ``from_`` one
    was cancelled or drains its in-flight groups. Runs before the replacement's first object, the one
    that passed ``until``. Decoders drop state that assumed continuity here; no ``on_restarted`` or
    ``on_subscribed`` runs for a move."""
    on_error: Callable[[BaseException], None] | None = None
    """A failure the want does not retry, after which it stops and is removed: a REQUEST_ERROR no
    wait fixes (credentials, an unsupported or malformed request) as a
    :class:`SubscriptionRequestError`, or discovery refusing the root."""


@dataclass(slots=True, kw_only=True)
class TypedWantHandlers(WantHandlers, Generic[T]):
    """:class:`WantHandlers` for a :class:`~caprid_relay.TypedTrack`, plus its decoded values.

    Pass it with the typed track to ``want``; with a plain track name it is a ``TypeError``. ``on_object`` still sees
    every object, and runs first. Status-only objects never reach the codec or ``on_value``.
    """

    on_value: Callable[[T, MoqtObject], None] | None = None
    """One normal object's payload, from whichever subscription is current, decoded by the track's codec."""
    on_decode_error: Callable[[Exception, MoqtObject], None] | None = None
    """The codec raised on a normal object, which is skipped; the want carries on. Without this callback the failure
    is logged as a warning on the ``caprid_relay`` logger."""


def _plain_want_handlers(handlers: WantHandlers, typed: TypedTrack[Any] | None) -> WantHandlers:
    """Typed handlers folded into plain ones whose ``on_object`` also decodes; other handlers as they are."""
    if not isinstance(handlers, TypedWantHandlers):
        return handlers
    if handlers.on_value is None and handlers.on_decode_error is None:
        # No value callbacks: as plain handlers, with a track name too (a latest-value reader's handlers are typed).
        return handlers
    if typed is None:
        raise TypeError("on_value and on_decode_error need a TypedTrack, not a track name")
    plain = {handler_field.name: getattr(handlers, handler_field.name) for handler_field in fields(WantHandlers)}
    plain["on_object"] = _value_delivery(typed, handlers.on_object, handlers.on_value, handlers.on_decode_error)
    return WantHandlers(**plain)


@dataclass(frozen=True, slots=True)
class _WantOptions:
    namespace: tuple[str, ...]
    track: str
    generations: bool
    stale_after: float | None
    parameters: MessageParameters | None


@dataclass(slots=True, eq=False)
class _Want:
    """One want as the supervisor holds it."""

    options: _WantOptions
    handlers: dict[str, Callable[..., None]]
    retry: _Backoff
    until: Callable[[MoqtObject], bool]
    drain: float
    changes: list[Callable[[], None]] = field(default_factory=list)
    """Told when a re-want changes the want in place, by whichever attempt or backoff is running."""
    controller: CancellationToken = field(default_factory=CancellationToken)
    namespace: tuple[str, ...] = ()
    """The namespace the latest subscription was made on: the generation's when following one."""
    generation: str | None = None
    """The generation the latest subscription was made on, when following one."""
    ended_tracks: dict[str, str] = field(default_factory=dict)
    """Last finished generation per track, kept across re-wants and subscriber reconnects."""
    connection: _Connection | None = None
    """The connection the latest subscription was made on: a rotation moves it to the new one."""
    deferred: BaseException | None = None
    settled_target: tuple[str, MessageParameters | None] | None = None
    """The track and parameters when the latest attempt settled: a later re-want supersedes its outcome."""
    """A discovery failure no wait fixes, seen while backing off, for the loop to surface."""
    done_status: int | None = None
    """The PUBLISH_DONE status that ended the running attempt's subscription, if one did."""
    wake: tuple[_Connection, _NamespaceWake, Callable[[], None]] | None = None
    """A fixed namespace's watch the want holds from its first wait until a subscription is accepted, so an
    announcement between two attempts is heard (spec/behavior.md, "Supervised connections")."""
    wake_mark: tuple[_NamespaceWake, int] | None = None
    """The watch's count of changes when the latest attempt started: only an announcement after it wakes a wait."""
    catch_up: Callable[[], None] | None = None
    """Ends the running attempt for a catch-up; set while an attempt runs."""
    switch_ms: int | None = None
    """How long the move that cut over last took, from its replacement's SUBSCRIBE to the object that cut over."""

    def call(self, name: str, *args: object) -> None:
        """Deliver to one handler; nothing reaches a want after it was cancelled, except its own ``on_error``."""
        if self.controller.cancelled and name != "on_error":
            return
        callback = self.handlers.get(name)
        if callback is not None:
            callback(*args)

    def finished(self, track: str, generation: str | None) -> bool:
        """Neither discovery nor an in-flight replacement may take us back to a finished generation."""
        ended = self.ended_tracks.get(track)
        return ended is not None and generation is not None and generation <= ended

    def changed(self) -> None:
        for listener in list(self.changes):
            listener()


def _guarded(handlers: WantHandlers | PublishingRootsHandlers) -> dict[str, Callable[..., None]]:
    """The primitive's guard on every handler: a declared-async callback is refused, a returned awaitable observed.
    ``on_subscribed`` is called with the track too, which goes on only to a callback that takes it."""
    guarded: dict[str, Callable[..., None]] = {}
    for handler_field in fields(handlers):
        callback = getattr(handlers, handler_field.name)
        if callback is None:
            continue
        if not callable(callback):
            raise TypeError(f"{handler_field.name} must be callable")
        safe = synchronous_callback(handler_field.name, callback)
        guarded[handler_field.name] = _with_track(callback, safe) if handler_field.name == "on_subscribed" else safe
    return guarded


def _takes_track(callback: Callable[..., object]) -> bool:
    """Whether an ``on_subscribed`` callback takes a third positional argument, the track."""
    try:
        inspect.signature(callback).bind(None, None, None)
    except (TypeError, ValueError):
        return False
    return True


def _with_track(
    callback: Callable[..., object], call: Callable[..., None] | None = None
) -> Callable[[SubscribeOk, tuple[str, ...], str], None]:
    """``on_subscribed`` as a want calls it, with the track: ``call`` (by default ``callback`` itself) gets the track
    when ``callback`` takes a third positional argument, and only the info and namespace otherwise."""
    target: Callable[..., object] = callback if call is None else call
    takes_track = _takes_track(callback)

    def subscribed(info: SubscribeOk, namespace: tuple[str, ...], track: str) -> None:
        if takes_track:
            target(info, namespace, track)
        else:
            target(info, namespace)

    return subscribed


class _WantSurface:
    """The wants and publishing-roots views a supervisor's connections carry.

    Each moves with a rotation and comes back on the next connection. The supervisor's stop cancels them all.
    """

    __slots__ = ("_report", "_supervisor", "_views", "_wants")

    def __init__(self, supervisor: Supervisor) -> None:
        self._supervisor = supervisor
        self._wants: dict[str, _Want] = {}
        self._views: set[PublishingRoots] = set()
        # Each want's life reported into the supervisor's diagnostics scope, when it has one.
        self._report = None if supervisor.diagnostics is None else WantReport(supervisor.diagnostics)
        supervisor.on_stop(self._cancel_all)

    def want(
        self,
        key: str,
        namespace: Namespace,
        track: str | TypedTrack[Any],
        handlers: WantHandlers | None = None,
        *,
        parameters: MessageParameters | None = None,
        generations: bool = False,
        stale_after: float | None = None,
        retry: SupervisionBackoff | None = None,
        until: Until = "first-object",
        drain: float = 0.0,
    ) -> None:
        if not isinstance(key, str):
            raise TypeError("want key must be a string")
        if handlers is None:
            handlers = WantHandlers()
        if not isinstance(handlers, WantHandlers):
            raise TypeError("want handlers must be WantHandlers")
        typed = track if isinstance(track, TypedTrack) else None
        safe_handlers = _guarded(_plain_want_handlers(handlers, typed))
        fields_ = namespace_fields(namespace)
        if not isinstance(generations, bool):
            raise TypeError("generations must be a bool")
        if generations:
            namespace_fields((*fields_, "x"))
        name = track_name(track) if typed is None else track_name(typed.name)
        if parameters is not None and not isinstance(parameters, MessageParameters):
            raise TypeError("parameters must be MessageParameters")
        if stale_after is not None:
            validate_timeout("stale_after", stale_after)
        retry_backoff = backoff_options("retry", retry, RESUBSCRIBE_BACKOFF)
        predicate = _until_predicate(until)
        _check_drain(drain)
        supervisor = self._supervisor
        if supervisor.stopped:
            raise supervisor.closed_error()

        # A snapshot, so the caller's later changes to the parameters neither reach the wire nor the identity.
        options = _WantOptions(fields_, name, generations, stale_after, deepcopy(parameters))
        existing = self._wants.get(key)
        if existing is not None and (existing.options.namespace, existing.options.generations) == (
            fields_,
            generations,
        ):
            existing.handlers = self._observe(key, name, safe_handlers, existing)
            existing.retry = retry_backoff
            existing.until = predicate
            existing.drain = float(drain)
            if existing.options == options:
                return
            existing.options = replace(
                existing.options, track=name, parameters=options.parameters, stale_after=stale_after
            )
            existing.changed()
            return
        if existing is not None:
            self._forget(key, existing)
        want = _Want(options, safe_handlers, retry_backoff, predicate, float(drain))
        want.handlers = self._observe(key, name, safe_handlers, want)
        self._wants[key] = want
        task = asyncio.ensure_future(
            _run_want(want, supervisor.live_connection, lambda: supervisor.current, lambda: self._forget(key, want))
        )
        _observe(task)

    def unwant(self, key: str) -> None:
        want = self._wants.get(key)
        if want is not None:
            self._forget(key, want)

    def catch_up(self, key: str) -> None:
        if not isinstance(key, str):
            raise TypeError("want key must be a string")
        want = self._wants.get(key)
        if want is not None and want.catch_up is not None:
            want.catch_up()

    def publishing_roots(self, prefix: Namespace, handlers: PublishingRootsHandlers) -> PublishingRoots:
        if not isinstance(handlers, PublishingRootsHandlers):
            raise TypeError("publishing_roots handlers must be PublishingRootsHandlers")
        guarded = _guarded(handlers)
        on_changed = guarded.get("on_changed")
        if on_changed is None:
            raise TypeError("on_changed must be callable")
        fields_ = prefix_fields(prefix)
        namespace_fields((*fields_, "x", "x"))
        supervisor = self._supervisor
        if supervisor.stopped:
            raise supervisor.closed_error()
        view = PublishingRoots(
            fields_,
            on_changed,
            guarded.get("on_error"),
            live_connection=supervisor.live_connection,
            current=lambda: supervisor.current,
            on_closed=lambda: self._views.discard(view),
            hides=supervisor.owns_namespace,
        )
        self._views.add(view)
        return view

    def _observe(
        self, key: str, track: str, handlers: dict[str, Callable[..., None]], want: _Want
    ) -> dict[str, Callable[..., None]]:
        report = self._report
        if report is None:
            return handlers
        return report.observe(key, track, handlers, lambda: want.switch_ms)

    def _forget(self, key: str, want: _Want) -> None:
        want.controller.cancel()
        if self._wants.get(key) is want:
            del self._wants[key]
            if self._report is not None:
                self._report.forget(key)

    def _cancel_all(self) -> None:
        wants = list(self._wants.values())
        self._wants.clear()
        if self._report is not None:
            self._report.forget_all()
        for want in wants:
            want.controller.cancel()
        for view in list(self._views):
            view.close()


class SupervisedSubscriber:
    """A subscriber that reconnects and keeps wanted tracks subscribed. Create one with
    :func:`connect_supervised_subscriber`."""

    __slots__ = ("_closed", "_supervisor", "_wants")

    def __init__(self, supervisor: Supervisor) -> None:
        self._supervisor = supervisor
        self._wants = _WantSurface(supervisor)
        self._closed = RelayAwaitable(supervisor.closed)

    @property
    def status(self) -> SupervisedStatus:
        """Where the supervisor stands; see :data:`SupervisedStatus`."""
        return self._supervisor.status

    @property
    def framing(self) -> Framing | None:
        """Which transport the live connection runs on, as its :attr:`RelaySubscriber.framing` says.

        ``None`` while no connection serves: before the first one, while reconnecting, and from :meth:`close` on. It
        already holds the new connection's value when ``on_status("live")`` is called, and it is ``None`` again before
        ``on_status`` reports ``reconnecting``. A rotation keeps the status ``live`` and changes this in the turn the
        replacement takes over, with no callback, since a supervised subscriber has no generation: read it when it
        matters, not once per ``live``.
        """
        return self._supervisor.framing

    @property
    def closed(self) -> RelayAwaitable[Closed]:
        """Resolves once the supervisor stops, with the failure that stopped it or the cancellation's
        reason as ``error`` (``None`` after :meth:`close`). Never raises."""
        return self._closed

    @overload
    def want(
        self,
        key: str,
        namespace: Namespace,
        track: str,
        handlers: WantHandlers | None = None,
        *,
        parameters: MessageParameters | None = None,
        generations: bool = False,
        stale_after: float | None = None,
        retry: SupervisionBackoff | None = None,
        until: Until = "first-object",
        drain: float = 0.0,
    ) -> None: ...
    @overload
    def want(
        self,
        key: str,
        namespace: Namespace,
        track: TypedTrack[T],
        handlers: TypedWantHandlers[T] | None = None,
        *,
        parameters: MessageParameters | None = None,
        generations: bool = False,
        stale_after: float | None = None,
        retry: SupervisionBackoff | None = None,
        until: Until = "first-object",
        drain: float = 0.0,
    ) -> None: ...
    def want(
        self,
        key: str,
        namespace: Namespace,
        track: str | TypedTrack[Any],
        handlers: WantHandlers | None = None,
        *,
        parameters: MessageParameters | None = None,
        generations: bool = False,
        stale_after: float | None = None,
        retry: SupervisionBackoff | None = None,
        until: Until = "first-object",
        drain: float = 0.0,
    ) -> None:
        """Keep a subscription to a track open until ``unwant(key)``.

        ``generations=True`` makes ``namespace`` a supervised publisher's root: the want follows the
        newest generation announced one field below it, and the subscriber's token must allow
        discovering the root. After TRACK_ENDED the want waits for a strictly newer generation,
        without a retry timer, even across reconnects.

        ``stale_after`` (seconds) resubscribes when no object arrived for that
        long, for tracks that are never silent while live. ``parameters`` is sent on every SUBSCRIBE;
        ``retry`` is the backoff between resubscriptions (from 0.25 s, doubling up to 8 s).

        A move (a newer generation, or a re-want with another track or parameters) is made before the
        break, as ``switch_to`` makes one: the current subscription keeps delivering until an object
        of the replacement passes ``until`` (``"first-object"``, the default, or a synchronous
        predicate), and ``on_switched`` reports the cutover. Compare the object's own timeline with
        what was delivered, never group IDs: each generation and track numbers its own groups.
        ``drain`` (seconds, default 0) keeps the old subscription delivering its in-flight groups
        that long after the cutover.

        Wanting a key again with the same namespace and ``generations`` updates the want in place:
        the handlers, ``retry``, ``stale_after``, ``until`` and ``drain`` are swapped, and another
        track or parameters moves the subscription. Another namespace or ``generations`` replaces the
        want. Arguments are checked at once.

        With a :class:`~caprid_relay.TypedTrack`, :class:`TypedWantHandlers` also receive each normal object's
        decoded value in ``on_value``.
        """
        self._wants.want(
            key,
            namespace,
            track,
            handlers,
            parameters=parameters,
            generations=generations,
            stale_after=stale_after,
            retry=retry,
            until=until,
            drain=drain,
        )

    def unwant(self, key: str) -> None:
        """Cancel a want's subscription and forget it. Unknown keys are ignored."""
        self._wants.unwant(key)

    def catch_up(self, key: str) -> None:
        """Replace a want's accepted subscription at once, break-before-make, because it delivers too late to use.

        It cancels the subscription, which makes the relay drop what it still holds queued for it, and subscribes
        again with the same options, so a want without a location filter starts at the newest group.
        ``on_restarted`` reports ``"catch-up"``. A latest-value reader's ``on_catch_up`` is the usual caller. The new
        subscription opens without delay when the old one had moved past its first group, and otherwise after the
        want's ``retry`` backoff, so a link too slow for the track cannot make it spin. Ignored for an unknown key and
        while no subscription is accepted.
        """
        self._wants.catch_up(key)

    def rotate(self) -> None:
        """Replace the connection make-before-break, as happens on its own ``rotate_before`` before the
        credential expires.

        A new connection opens, with a fresh token, and every want moves its subscription to it as a
        move would, keeping the old one delivering until the cutover. A want whose target is unchanged
        cuts over on the replacement's first object, with no callback, and an object the old one
        delivered is not delivered again: nothing is lost or repeated. The old connection closes once
        every want has moved, after 10 seconds at most. A no-op while no connection is up.
        """
        self._supervisor.rotate()

    def publishing_roots(self, prefix: Namespace, handlers: PublishingRootsHandlers) -> PublishingRoots:
        """Follow the roots that are publishing now under ``prefix``, across reconnects and rotations, with no
        roster server.

        Publishing means announced, not necessarily sending objects. A root is the namespace one field below
        the prefix, publishing while it or a namespace one field below it is announced, and removed once
        its last namespace has been withdrawn for 0.1 s (soon after a clean close, at the relay's idle
        timeout after a crash). The layout is a contract: a namespace one field below a root, two below the
        prefix, is read as that root's generation, so a supervised publisher's generations count as one
        root, and anything deeper is ignored. The prefix follows the namespace rules with room for the two
        fields under it (0 to 30 fields): ``()`` follows the roots directly under the connection's scope,
        such as every participant directly under a room-rooted endpoint. The subscriber's token must allow
        discovering it. Shares the
        connection's discovery with every want and view under the same prefix tree. Arguments are checked
        at once; handlers run from a later turn on. Raises :class:`RelayError` with code ``CLOSED`` when the
        subscriber is already closed. See ``spec/behavior.md``, "Publishing roots".
        """
        return self._wants.publishing_roots(prefix, handlers)

    def close(self) -> None:
        """Stop reconnecting, cancel every want, close every publishing-roots view without calling its handlers,
        and close the connection. Idempotent."""
        self._supervisor.stop()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        self.close()


async def connect_supervised_subscriber(
    url: str | None = None,
    *,
    get_token: TokenProvider | None = None,
    cancellation: CancellationToken | None = None,
    connect_timeout: float = DEFAULT_CONNECT_TIMEOUT,
    request_timeout: float = DEFAULT_REQUEST_TIMEOUT,
    create_transport: RelayTransportFactory | None = None,
    reconnect: SupervisionBackoff | None = None,
    rotate_before: float | None = None,
    allow_goaway_host_change: bool = False,
    on_status: Callable[[SupervisedStatus, BaseException | None], None] | None = None,
    diagnostics: Diagnostics | None = None,
) -> SupervisedSubscriber:
    """Open a subscriber that reconnects and keeps every wanted track subscribed across connections,
    publisher restarts and generations.

    Returns once the first connection is up. A first attempt that fails on its arguments, or because
    the relay refused the credentials (``UNAUTHORIZED``), raises that failure; any other failure is
    retried with backoff (``reconnect``, from 0.5 s doubling up to 10 s), bounded only by
    ``cancellation``, whose reason is raised. ``on_status`` runs on every status change, with what
    ended the previous connection or failed the last attempt. ``rotate_before`` (seconds, default 60)
    is how long before the connection's credential expires (:attr:`RelaySubscriber.expires_at`) a
    replacement connection is opened, make-before-break; never earlier than halfway through the time
    left. With no ``url``, every connection dials the endpoint the first one rooted at its token's
    root. When the relay sends GOAWAY the connection keeps serving and a replacement is brought up
    make-before-break, with the same token while it lasts. ``allow_goaway_host_change`` lets a GOAWAY's
    New Session URI move the connection to another host; by default only a URI on the live connection's
    host is dialed, and an empty one dials the same endpoint again. See ``spec/behavior.md``,
    "Supervised connections"; :func:`connect_relay_subscriber` never reconnects or resubscribes.
    ``diagnostics`` is a recorder, or a scope of one, from :mod:`caprid_relay.diagnostics`. The connections
    report into its scope ``subscriber`` (spec/behavior.md, "Client diagnostics"): a ``link`` event on each
    status change and a ``link`` section, a ``dial`` event per connection attempt, and while a connection is
    live a ``transport`` section with what its transport's ``get_stats()`` gives. Each want reports a ``want``
    event at each turn of its life and a row of the ``wants`` section.
    """

    async def connect(attempt: CancellationToken) -> RelaySubscriber:
        nonlocal url
        subscriber = await connect_relay_subscriber(
            url,
            get_token=get_token,
            cancellation=attempt,
            connect_timeout=connect_timeout,
            request_timeout=request_timeout,
            create_transport=create_transport,
        )
        if url is None:
            url = subscriber._lifetime.endpoint
        return subscriber

    return await _supervise_relay_subscriber(
        connect,
        cancellation=cancellation,
        reconnect=reconnect,
        rotate_before=rotate_before,
        allow_goaway_host_change=allow_goaway_host_change,
        on_status=on_status,
        diagnostics=diagnostics,
    )


ConnectSubscriber = Callable[[CancellationToken], Awaitable[RelaySubscriber]]
"""How a supervisor opens one subscriber connection, given the attempt's cancellation."""


async def _supervise_relay_subscriber(
    connect: ConnectSubscriber,
    *,
    cancellation: CancellationToken | None = None,
    reconnect: SupervisionBackoff | None = None,
    rotate_before: float | None = None,
    allow_goaway_host_change: bool = False,
    on_status: Callable[[SupervisedStatus, BaseException | None], None] | None = None,
    diagnostics: Diagnostics | None = None,
) -> SupervisedSubscriber:
    """Open a supervised subscriber with ``connect``; the tests drive it with scripted connections."""
    reporting = diagnostics_option(diagnostics)
    backoff = backoff_options("reconnect", reconnect, RECONNECT_BACKOFF)
    rotate_margin = rotate_before_option(rotate_before)
    allow_host_change = goaway_host_option(allow_goaway_host_change)
    if cancellation is not None:
        cancellation.throw_if_cancelled()

    async def connect_once(attempt: CancellationToken, _generation: str) -> SupervisedConnection:
        subscriber = await connect(attempt)
        return SupervisedConnection(
            closed=subscriber.closed,
            expires_at=subscriber.expires_at,
            framing=subscriber.framing,
            close=subscriber.close,
            subscriber=subscriber,
        )

    supervisor = Supervisor(
        connect_once,
        name="subscriber",
        backoff=backoff,
        rotate_before=rotate_margin,
        cancellation=cancellation,
        on_status=on_status,
        allow_goaway_host_change=allow_host_change,
        diagnostics=None if reporting is None else reporting.scope("subscriber"),
    )
    subscriber = SupervisedSubscriber(supervisor)
    await supervisor.start()
    return subscriber


@dataclass(frozen=True, slots=True)
class _Outcome:
    """What ended one attempt, and what the want does next.

    ``cancelled``: the want or the supervisor was cancelled. ``connection``: the connection ended;
    move to the next one without delay. ``moved``: the followed generation was withdrawn with none
    newer, or the want moved before its subscription was accepted; resubscribe without delay.
    ``fatal``: a failure no wait fixes; surface it and stop. ``retry``: anything else; resubscribe
    after the backoff.
    """

    kind: Literal["cancelled", "connection", "moved", "fatal", "retry"]
    accepted: bool = False
    progressed: bool = False
    reason: RestartReason | None = None
    error: BaseException | None = None


_CANCELLED = _Outcome("cancelled")


async def _run_want(
    want: _Want,
    live_connection: Callable[[CancellationToken], Awaitable[_Connection | None]],
    next_connection: Callable[[], _Connection | None],
    forget: Callable[[], None],
) -> None:
    """Supervise ``want``; a failure the loop did not expect forgets it rather than leave it registered but dead."""
    try:
        await _supervise_want(want, live_connection, next_connection, forget)
    except Exception:
        forget()
        _log.exception("a want stopped on an unexpected failure and was forgotten")


async def _supervise_want(
    want: _Want,
    live_connection: Callable[[CancellationToken], Awaitable[_Connection | None]],
    next_connection: Callable[[], _Connection | None],
    forget: Callable[[], None],
) -> None:
    """Keep ``want`` subscribed until it is cancelled or fails for good."""
    scope = want.controller
    failures = 0

    def rewanted() -> None:
        # A re-want asks for something new: its first failure waits the shortest delay again.
        nonlocal failures
        failures = 0

    want.changes.append(rewanted)
    try:
        while not scope.cancelled:
            if want.deferred is not None:
                # A discovery refusal seen while backing off is reported as one seen during an attempt would be.
                forget()
                want.call("on_error", want.deferred)
                return
            started = await live_connection(scope)
            if started is None or scope.cancelled:
                return
            want.settled_target = None
            want.connection = started
            want.done_status = None
            # What the namespace's watch has seen by now, whether this want holds it or another want on the
            # connection does: only what comes later is news to this attempt. A watch opened later saw nothing before.
            existing = (
                want.wake[1]
                if want.wake is not None
                else None
                if want.options.generations
                else started.wakes.get(want.options.namespace)
            )
            want.wake_mark = (existing, existing.seen()) if existing is not None and not existing.failed() else None
            outcome = await _attempt(want, started, next_connection)
            # A rotation may have moved the attempt to another connection: what follows waits on the one it ended on.
            connection = want.connection or started
            asked = want.settled_target or (want.options.track, want.options.parameters)
            if scope.cancelled or outcome.kind == "cancelled":
                return
            # A re-want that came after the attempt settled asks for another track or parameters: the old
            # target's failure is not the new one's, so try the new one at once. A subscription the failed
            # move cancelled was a restart.
            superseded = (want.options.track, want.options.parameters) != asked
            if outcome.kind == "fatal" and superseded:
                outcome = _Outcome("retry", accepted=outcome.accepted, reason=outcome.reason or "terminated")
            if outcome.kind == "fatal":
                forget()
                assert outcome.error is not None
                want.call("on_error", outcome.error)
                return
            reason: RestartReason | None = outcome.reason
            if outcome.kind == "connection":
                reason = "connection"
            elif outcome.kind == "moved":
                reason = "generation"
            if outcome.accepted and reason is not None:
                try:
                    want.call("on_restarted", reason, want.namespace)
                except Exception:
                    # A delivery callback's failure is the application's; the want keeps its track subscribed.
                    _log.exception("on_restarted raised; the want resubscribes regardless")
            if outcome.kind == "connection":
                # The request can see the end before the connection reports it; wait for that rather than spin on it.
                await wait_any([connection.ended, scope], limit=1.0)
                continue
            # on_restarted is application code: it may have wanted another target.
            if outcome.kind != "retry" or (want.options.track, want.options.parameters) != asked:
                continue
            # A catch-up replaces a subscription that was delivering: the replacement is wanted now, not after a
            # backoff.
            if outcome.reason == "catch-up" and outcome.progressed:
                failures = 0
                continue
            # Cached objects followed by a done are not progress: only a later group resets the backoff.
            if outcome.progressed:
                failures = 0
            # A publisher that ended a subscription which was making progress, on a fixed namespace, is most often
            # one replaced by another on the same namespace (a handover, or a relay retiring its route), which
            # serves a new subscription at once: resubscribe now. Once per progress: a replay of the cached last
            # group and another done is no progress, so it waits out the backoff, and so does a refusal (the
            # namespace withdrawn), which the namespace being announced again wakes early.
            if outcome.reason == "publisher-done" and outcome.progressed and not want.options.generations:
                continue
            track_ended = outcome.reason == "publisher-done" and want.done_status == PUBLISH_DONE_STATUS.TRACK_ENDED
            if track_ended and want.options.generations:
                # Discovery waits for a newer generation instead of polling the publisher's cached last group.
                failures = 0
                continue
            delay = backoff_delay(failures, want.retry)
            failures += 1
            # A fixed namespace can remain announced after TRACK_ENDED. Only a withdrawal and reannouncement
            # wake that wait early. A new publisher's announce race starts with the shortest delay.
            if await _backoff(want, connection, delay, track_ended):
                failures = 0
    finally:
        want.changes.remove(rewanted)
        _release_wake(want)


async def _backoff(want: _Want, connection: _Connection, delay: float, track_ended: bool = False) -> bool:
    """Wait out a retry delay, cut short when a fresh attempt can do better at once: the connection
    ended, (following generations) a generation other than the last one tried became the newest, or
    (on a fixed namespace) the namespace was announced after the latest attempt started, which returns
    ``True``. After TRACK_ENDED (``track_ended``) only an announcement this watch saw follow a withdrawal
    counts: one already announced may be the publisher that ended the track."""
    wake = CancellationToken()
    announced = False
    watched = None if want.options.generations else _hold_wake(want, connection)
    mark = want.wake_mark[1] if watched is not None and want.wake_mark and want.wake_mark[0] is watched else 0

    def heard() -> None:
        nonlocal announced
        if watched is None or watched.failed():
            return
        if (watched.returned_at() if track_ended else watched.announced_at()) <= mark:
            return
        announced = True
        wake.cancel()

    unheard = watched.on_change(heard) if watched is not None else None
    held: tuple[_RootWatch, Callable[[], None]] | None = None
    if want.options.generations and not connection.ended.cancelled:
        with contextlib.suppress(Exception):
            # The attempt itself reports a discovery it cannot open.
            held = _root_watch(connection, want.options.namespace)
    remove_release = on_cancel([want.controller], held[1]) if held is not None else None

    def changed() -> None:
        if held is None:
            return
        watch = held[0]
        failure = watch.failure()
        if failure is not None:
            # Only a failure no wait fixes is kept, for the loop to surface; any other waits out the delay.
            outcome = _discovery_failed(failure[0], CancellationToken(), lambda _accepted: _CANCELLED, accepted=False)
            if outcome.kind == "fatal":
                want.deferred = failure[0]
                wake.cancel()
            return
        # A fresh discovery starts empty; no generation yet is not a newer one.
        newest = watch.current()
        if newest is not None and newest != want.generation and not want.finished(want.options.track, newest):
            wake.cancel()

    unwatch = held[0].on_change(changed) if held is not None else None
    # A re-want asks for something the failed attempt did not: try it at once.
    want.changes.append(wake.cancel)
    try:
        changed()
        heard()
        # A rotation replacing the connection wakes it too: the want's next attempt belongs on the new one.
        await wait_any([want.controller, connection.ended, connection.retiring, wake], limit=delay)
    finally:
        want.changes.remove(wake.cancel)
        if unwatch is not None:
            unwatch()
        if unheard is not None:
            unheard()
        if remove_release is not None:
            remove_release()
        if held is not None:
            held[1]()
    return announced and not want.controller.cancelled


def _hold_wake(want: _Want, connection: _Connection) -> _NamespaceWake | None:
    """The want's watch of its fixed namespace on ``connection``, held until a subscription is accepted or the want
    ends; one held on an earlier connection is released. ``None`` when none can open: the backoff alone applies then."""
    if want.wake is not None and want.wake[0] is connection and not want.wake[1].failed():
        return want.wake[1]
    _release_wake(want)
    if connection.ended.cancelled or want.controller.cancelled:
        return None
    try:
        watch, release = _namespace_wake(connection, want.options.namespace)
    except Exception:
        # The connection is closing, or its discovery cannot open a request.
        return None
    want.wake = (connection, watch, release)
    return watch


def _release_wake(want: _Want) -> None:
    """Release the want's watch of its fixed namespace, if it holds one."""
    held = want.wake
    want.wake = None
    if held is not None:
        held[2]()


async def _attempt(want: _Want, connection: _Connection, next_connection: Callable[[], _Connection | None]) -> _Outcome:
    """One attempt for ``want`` on ``connection``: its discovery, if it follows generations, and its subscriptions."""
    options = want.options
    scope = [want.controller, connection.ended]

    def cancelled_or_connection(accepted: bool) -> _Outcome:
        return _CANCELLED if want.controller.cancelled else _Outcome("connection", accepted=accepted)

    namespace = options.namespace
    watch: _RootWatch | None = None
    release: Callable[[], None] = _nothing
    remove_release: Callable[[], None] = _nothing
    if options.generations:
        try:
            watch, release = _root_watch(connection, options.namespace)
        except Exception as error:
            # As for a subscribe: a connection ending under the call refuses the request with its own error.
            if any(token.cancelled for token in scope) or not refused_for_good(error):
                return cancelled_or_connection(False)
            return _Outcome("fatal", error=error)
        remove_release = on_cancel(scope, release)
    try:
        generation: str | None = None
        if watch is not None:
            found = await watch.newest(want, [*scope, connection.retiring])
            if isinstance(found, _Failed):
                return _discovery_failed(found.error, _any_cancelled(scope), cancelled_or_connection, accepted=False)
            # Rotated away before a generation was found: start over on the new connection at once.
            if found is None and connection.retiring.cancelled and not any(token.cancelled for token in scope):
                return _Outcome("moved")
            if found is None:
                return cancelled_or_connection(False)
            generation = found
            namespace = (*options.namespace, generation)
        want.namespace = namespace
        want.generation = generation
        # The want's own cancellation, not the connection's: a rotation moves the attempt to the next connection.
        return await _follow(
            want,
            connection,
            namespace,
            generation,
            [want.controller],
            watch,
            cancelled_or_connection,
            next_connection,
        )
    finally:
        remove_release()
        release()


def _nothing() -> None:
    pass


def _any_cancelled(tokens: Sequence[CancellationToken]) -> CancellationToken:
    """A token already cancelled when any of ``tokens`` is, for the classifiers' one check."""
    token = CancellationToken()
    if any(item.cancelled for item in tokens):
        token.cancel()
    return token


_REMEMBERED_ENDS = 256
"""How many subgroup ends a slot remembers reporting: far more than a replacement repeats from the latest group."""

_RENUMBERED_AFTER = 1.0
"""How long after a cutover, in seconds, a replacement's objects at or before what the old subscription delivered
may still be repeats. A replacement repeats the relay's latest group at once, and a relay further behind only by its
lag on the mesh: objects that still come in order below that line after this long are a publisher that numbers its
groups lower than the one before, restarted on the same namespace, and skipping them would stall the want until its
Group IDs caught up with the old ones."""


@dataclass(slots=True, eq=False)
class _Slot:
    """One subscription an attempt holds: the active one, a move's pending replacement, or an old one draining."""

    namespace: tuple[str, ...]
    """The namespace it was made on: the generation's when following one."""
    generation: str | None
    track: str
    parameters: MessageParameters | None
    connection: _Connection
    """The connection it was made on: a rotation's replacement is on the next one."""
    subscription: RelaySubscription | None = None
    accepted: SubscribeOk | None = None
    first_group: int | None = None
    largest_group: int | None = None
    latest: tuple[int, int] | None = None
    """The latest object it delivered, by location: a rotation's replacement skips what is at or before it."""
    skip_through: tuple[int, int] | None = None
    """After a rotation's silent cutover, the latest object its predecessors delivered: the replacement repeats
    the latest group from its start, and an earlier object arriving late on another stream was delivered
    already. Both are skipped."""
    repeats_since: float | None = None
    """After a cutover on an object its predecessors had delivered, while it has delivered nothing new: when the
    cutover was, on the loop's clock. Repeats that keep moving on past ``_RENUMBERED_AFTER`` are not repeats but a
    publisher that numbers lower than the one before it, restarted on the same namespace."""
    repeats_latest: tuple[int, int] | None = None
    """The latest of the repeats it skipped since ``repeats_since``."""
    closed_streams: int = 0
    """Completed streams on this subscription only, including resets and repeats hidden at cutover."""
    ends: dict[tuple[int, int], None] = field(default_factory=dict)
    """The subgroup ends it reported, as (group, subgroup), newest last. A rotation's replacement takes them
    over and does not report them again."""
    progressed: bool = False
    """Whether it delivered an object from a later group than its first."""
    drain_through: int | None = None
    """While draining after a cutover: the largest group it had delivered, through which its events
    still reach the handlers."""
    ended: RestartReason | None = None
    """Why the active subscription ended while a move was pending; the move carries on without it."""
    held: list[_HeldEvent] = field(default_factory=list)
    """While pending: its events held until the cutover, as a switchable holds them."""
    opened_at: float = field(default_factory=lambda: monotonic_ms())
    """When its SUBSCRIBE was made, in milliseconds, for how long a move waited for the object that cut over."""

    def made_with(self, namespace: tuple[str, ...], track: str, parameters: MessageParameters | None) -> bool:
        return (self.namespace, self.track, self.parameters) == (namespace, track, parameters)

    def same_target(self, other: _Slot) -> bool:
        return self.made_with(other.namespace, other.track, other.parameters)

    def cancel(self) -> None:
        if self.subscription is not None:
            self.subscription.cancel()

    def delivered(self, obj: MoqtObject) -> None:
        """Record ``obj`` as the latest this slot delivered, if it is later than what it had."""
        if not _at_or_before(obj, self.latest):
            self.latest = (obj.group_id, obj.object_id)

    def reports_end(self, info: SubgroupEnd) -> bool:
        """Whether to report this subgroup end: not one already reported. Records it."""
        key = (info.group_id, info.subgroup_id)
        if key in self.ends:
            return False
        self.ends[key] = None
        if len(self.ends) > _REMEMBERED_ENDS:
            del self.ends[next(iter(self.ends))]
        return True


def _is_progress(obj: MoqtObject, first_group: int | None) -> bool:
    """Whether ``obj`` shows the track moving on: an object with a payload in a group after ``first_group``. A status
    object is not, so the end-of-track marker a relay replays after the cached last group never resets the backoff."""
    return obj.status == "normal" and first_group is not None and obj.group_id > first_group


def _later(a: tuple[int, int] | None, b: tuple[int, int] | None) -> tuple[int, int] | None:
    """The later of two locations, either of which may be unknown."""
    if a is None:
        return b
    if b is None:
        return a
    return max(a, b)


def _at_or_before(obj: MoqtObject, latest: tuple[int, int] | None) -> bool:
    """Whether ``obj`` is at or before ``latest``, by group and then object ID."""
    return latest is not None and (obj.group_id, obj.object_id) <= latest


@dataclass(slots=True, eq=False)
class _RotationTo:
    """A rotation under way: the connection the subscriptions move to, and its discovery of the root."""

    connection: _Connection
    watch: _RootWatch | None
    release: Callable[[], None]


async def _follow(
    want: _Want,
    connection: _Connection,
    namespace: tuple[str, ...],
    generation: str | None,
    scope: list[CancellationToken],
    initial_watch: _RootWatch | None,
    cancelled_or_connection: Callable[[bool], _Outcome],
    next_connection: Callable[[], _Connection | None],
) -> _Outcome:
    """The want's subscriptions from the first SUBSCRIBE on ``connection`` to whatever ends the attempt.

    A move (a newer generation, or a re-want with another track or parameters) is made before the
    break: the replacement opens pending while the active subscription keeps delivering, and takes
    over once one of its objects passes ``until``. A rotation is a move to the next connection: with
    the target unchanged, the replacement takes over at its first object, or at its acceptance when the
    active one has delivered nothing. It delivers only what the active one had not, and no callback
    marks it.
    """
    loop = asyncio.get_running_loop()
    # The followed root's discovery on the active subscription's connection.
    watch = initial_watch
    settled = CancellationToken()
    outcome: _Outcome | None = None
    pending: _Slot | None = None
    # Old subscriptions draining after a cutover, each with the timer that cancels it.
    draining: dict[_Slot, asyncio.TimerHandle] = {}
    # A move whose replacement failed, retried after the backoff unless the want asks for something else first.
    retry_move: tuple[_Slot, asyncio.TimerHandle, Callable[[], None]] | None = None
    move_failures = 0
    # The target of the latest move, whose failures ``move_failures`` counts.
    move_target: tuple[tuple[str, ...], str, MessageParameters | None] | None = None
    last_object_at = 0.0
    # A rotation under way: the connection the subscriptions move to, and its discovery of the root.
    rotation_to: _RotationTo | None = None
    # The discovery a rotation swapped in, released when the attempt ends; the first is the attempt's to release.
    release_watch: Callable[[], None] = _nothing
    unwatch: Callable[[], None] | None = None
    unwatch_next: Callable[[], None] | None = None
    # The connections a subscription of this attempt is on, each held so a rotation closes it only once none are.
    holds: dict[_Connection, Callable[[], None]] = {}
    # How to stop observing each connection the attempt observes; dropped with its hold.
    observed: dict[_Connection, Callable[[], None]] = {}
    # The targets a pending replacement heard PUBLISH_DONE on, until the next cutover: a restarted publisher
    # numbers its groups from 0, so a rotation's replacement for that target no longer skips what the active
    # subscription delivered. Another target's publisher ending says nothing about the active one's.
    ended_targets: list[tuple[tuple[str, ...], str, MessageParameters | None]] = []

    def target_ended(slot: _Slot) -> bool:
        return any(slot.made_with(*target) for target in ended_targets)

    def observe(on: _Connection) -> None:
        if on in observed:
            return

        def on_retiring(_: object = None) -> None:
            # Runs inside the supervisor's cancel(): a failure here is this want's, never the supervisor's.
            try:
                rotate(on)
            except Exception:
                _log.exception("a want's rotation failed; it restarts as after a connection's end")
                settle(cancelled_or_connection(accepted()))

        if on.retiring.cancelled:
            observed[on] = _nothing
            loop.call_soon(on_retiring)
            return
        on.retiring.add_callback(on_retiring)
        observed[on] = lambda: on.retiring.remove_callback(on_retiring)

    def hold_on(on: _Connection) -> None:
        if on in holds:
            return
        holds[on] = on.hold()
        observe(on)

    def release_unused() -> None:
        for on, release in list(holds.items()):
            used = (
                active.connection is on
                or (pending is not None and pending.connection is on)
                or (rotation_to is not None and rotation_to.connection is on)
                or any(slot.connection is on for slot in draining)
            )
            if used:
                continue
            del holds[on]
            release()
            stop_observing = observed.pop(on, None)
            if stop_observing is not None:
                stop_observing()

    def rotating(slot: _Slot) -> bool:
        """Whether ``slot`` replaces the active subscription on the next connection, with the same target."""
        return slot.connection is not active.connection and slot.same_target(active)

    def settle(next_outcome: _Outcome) -> None:
        nonlocal outcome

        if outcome is None:
            # A failure no wait fixes still ends an accepted subscription, which a superseding re-want
            # reports as a restart.
            if next_outcome.kind == "fatal":
                next_outcome = replace(next_outcome, accepted=accepted(), reason=active.ended)
            outcome = next_outcome
            want.settled_target = (want.options.track, want.options.parameters)
            settled.cancel()

    # PUBLISH_DONE can overtake the last data streams. Only the active subscription's data callbacks
    # may run during this final drain, never a pending rotation, catch-up or stale retry.
    final_drain: asyncio.TimerHandle | None = None
    final_count: int | None = None

    def over(data_from: _Slot | None = None) -> bool:
        return (
            outcome is not None
            or any(token.cancelled for token in scope)
            or (final_drain is not None and data_from is not active)
        )

    def accepted() -> bool:
        return active.accepted is not None

    def clear_retry() -> None:
        nonlocal retry_move
        if retry_move is not None:
            retry_move[1].cancel()
            retry_move[2]()
            retry_move = None

    def stop_drain(slot: _Slot) -> None:
        timer = draining.pop(slot, None)
        if timer is not None:
            timer.cancel()
        slot.cancel()
        release_unused()

    def reaches(slot: _Slot, group_id: int) -> bool:
        """Whether a subgroup event of ``slot`` reaches the handlers."""
        if slot is active:
            return slot.ended is None
        return slot in draining and slot.drain_through is not None and group_id <= slot.drain_through

    def active_ended(reason: RestartReason) -> None:
        """A pending move can carry on, unless it would replay the track that just ended."""
        if pending is not None:
            active.ended = reason
            active.cancel()
            return
        settle(_Outcome("retry", accepted=accepted(), progressed=active.progressed, reason=reason))

    def finish_drain() -> None:
        settle(_Outcome("retry", accepted=accepted(), progressed=active.progressed, reason="publisher-done"))

    def pending_failed(slot: _Slot, end: SubscriptionEnd | None) -> None:
        """A move's replacement ended before its cutover."""
        nonlocal pending, retry_move, move_failures
        pending = None
        slot.cancel()
        # The connection's end reaches the active subscription and the attempt's scope as well.
        if end is not None and end.cause == "connection-closed":
            settle(cancelled_or_connection(accepted()))
            return
        failed = _classify(end, False, False, cancelled_or_connection) if end is not None else None
        if failed is not None and failed.kind == "fatal":
            settle(failed)
            return
        if active.ended is not None:
            # Report the old restart, but back off the replacement that actually failed. Its announcement is not new.
            if slot.generation is not None:
                want.generation = slot.generation
                want.done_status = None
            settle(_Outcome("retry", accepted=True, progressed=active.progressed, reason=active.ended))
            return
        # The active subscription keeps delivering; the move is retried after the backoff.

        def retry_now() -> None:
            if retry_move is not None and retry_move[0] is slot:
                clear_retry()
                reconcile()

        on = slot.connection

        # The connection the move is to be retried on closing leaves nothing to retry on: restart now, not after
        # the delay.
        def closed(_: object = None) -> None:
            if retry_move is None or retry_move[0] is not slot or over():
                return
            clear_retry()
            settle(cancelled_or_connection(accepted()))

        delay = backoff_delay(move_failures, want.retry)
        move_failures += 1
        on.ended.add_callback(closed)
        retry_move = (slot, loop.call_later(delay, retry_now), lambda: on.ended.remove_callback(closed))
        if on.ended.cancelled:
            closed()

    def cutover(slot: _Slot, obj: MoqtObject | None = None, repeated: bool = False) -> None:
        """``slot`` takes over at ``obj``, which is delivered unless the old subscription delivered it
        (``repeated``). A rotation's replacement for a track that has delivered nothing takes over at its
        acceptance, with no object."""
        nonlocal active, pending, move_failures, last_object_at, watch, release_watch, rotation_to, unwatch
        nonlocal unwatch_next
        previous = active
        # A rotation that keeps the target continues the same stream: nothing to mark, and no drain to repeat objects.
        silent = rotating(slot)
        # Same stream, same numbering: what the old subscription delivered stays delivered, even arriving late here.
        if silent and not target_ended(slot) and previous.ended != "publisher-done":
            slot.skip_through = _later(previous.latest, previous.skip_through)
            slot.ends = previous.ends
        ended_targets.clear()
        pending = None
        clear_retry()
        move_failures = 0
        active = slot
        want.namespace = slot.namespace
        want.generation = slot.generation
        want.connection = slot.connection
        if rotation_to is not None and rotation_to.connection is slot.connection:
            # The followed root's discovery moves to the new connection with the subscription.
            if unwatch is not None:
                unwatch()
            if unwatch_next is not None:
                unwatch_next()
                unwatch_next = None
            watch = rotation_to.watch
            release_watch = rotation_to.release
            rotation_to = None
            unwatch = watch.on_change(reconcile) if watch is not None else None
        if not silent and previous.ended is None and want.drain > 0 and previous.largest_group is not None:
            previous.drain_through = previous.largest_group
            draining[previous] = loop.call_later(want.drain, stop_drain, previous)
        else:
            previous.cancel()
        release_unused()
        if obj is not None:
            slot.first_group = obj.group_id
            # A replacement that starts behind the old subscription still drains through what that one delivered.
            slot.largest_group = max(obj.group_id, slot.skip_through[0] if slot.skip_through else obj.group_id)
        last_object_at = loop.time()
        # Cut over on a repeat: watch the repeats for a publisher that numbers lower than the old one.
        if obj is not None and repeated and slot.skip_through is not None:
            slot.repeats_since = last_object_at
            slot.repeats_latest = (obj.group_id, obj.object_id)
        else:
            slot.repeats_since = slot.repeats_latest = None
        if not silent:
            want.switch_ms = js_round(monotonic_ms() - slot.opened_at)
            # A subscription that delivered an object was accepted.
            assert slot.accepted is not None
            info = WantSwitchedInfo(previous.namespace, previous.track, slot.namespace, slot.track, slot.accepted)
            try:
                want.call("on_switched", info)
            except Exception:
                # A delivery callback's failure is the application's; the want keeps delivering.
                _log.exception("on_switched raised; the want delivers regardless")
        # Later groups that reached the replacement early, out of order, follow the object that cut over.
        # Each delivery is isolated, so one raising callback loses neither the rest nor the held events.
        replay = _held_after(slot.held, obj) if obj is not None else slot.held
        slot.held = []

        def deliver(name: str, value: object) -> None:
            try:
                want.call(name, value)
            except Exception:
                _log.exception("%s raised at a cutover; the want delivers regardless", name)

        # A handler may have moved the want again or cancelled it; the object still belongs to this cutover.
        if obj is not None and not repeated:
            slot.delivered(obj)
            if not over() and active is slot:
                deliver("on_object", obj)
        for held in replay:
            if over() or active is not slot:
                break
            if isinstance(held, ObjectEvent):
                slot.delivered(held.value)
                if _is_progress(held.value, slot.first_group):
                    slot.progressed = True
                slot.largest_group = max(slot.largest_group or held.value.group_id, held.value.group_id)
                deliver("on_object", held.value)
            elif isinstance(held, SubgroupEndEvent):
                if slot.reports_end(held.value):
                    deliver("on_subgroup_end", held.value)
            else:
                deliver("on_subgroup_reset", held.value)

    def on_object(slot: _Slot, obj: MoqtObject) -> None:
        nonlocal last_object_at
        if over(slot):
            return
        if slot is active:
            if slot.ended is not None:
                return
            if _at_or_before(obj, slot.skip_through):
                if not renumbered(slot, obj):
                    return
                restart_numbering(slot, obj)
                if over(slot) or active is not slot:
                    return
            # Something new: what is skipped from here on is an earlier object arriving late.
            slot.repeats_since = slot.repeats_latest = None
            last_object_at = loop.time()
            if slot.first_group is None:
                slot.first_group = obj.group_id
            elif _is_progress(obj, slot.first_group):
                slot.progressed = True
            if slot.largest_group is None or obj.group_id > slot.largest_group:
                slot.largest_group = obj.group_id
            slot.delivered(obj)
            want.call("on_object", obj)
            return
        if slot in draining:
            through = slot.drain_through
            if through is not None and obj.group_id <= through and not _at_or_before(obj, slot.skip_through):
                want.call("on_object", obj)
            return
        if slot is not pending:
            return
        last_object_at = loop.time()
        # The active subscription's ending reaches on_ended a turn later; one already recorded counts now.
        if active.ended is None and active.subscription is not None and active.subscription.ended.done():
            on_ended(active, active.subscription.ended.result())
            if over() or pending is not slot:
                return
        # A rotation's replacement starts at the latest group, which the active subscription may have delivered.
        # Its first object shows the same stream flowing on the new connection, so it cuts over there, and a
        # repeated object is not delivered again. Waiting for a new object instead would hold the old connection
        # for as long as it delivers each one first. Not once the publisher ended or the subscription was ended
        # by it: a restarted publisher numbers from 0 again.
        rotation = rotating(slot)
        # Only PUBLISH_DONE says the publisher may number from 0 again; a stale, terminated or disconnected
        # subscription does not.
        continues = not target_ended(slot) and active.ended != "publisher-done"
        if rotation and continues and _at_or_before(obj, _later(active.latest, active.skip_through)):
            cutover(slot, obj, repeated=True)
            return
        # With the active subscription gone there is nothing left to compare with: the next object cuts over. A
        # rotation's replacement continues the same stream, so its first object does too.
        passed = True
        if active.ended is None and not rotation:
            try:
                passed = want.until(obj)
            except Exception:
                _log.exception("until raised; the want cuts over on this object")
        # The predicate is application code: it may have moved the want again or cancelled it.
        if not passed:
            _hold(slot.held, ObjectEvent(obj))
        elif not over() and pending is slot:
            cutover(slot, obj)

    def renumbered(slot: _Slot, obj: MoqtObject) -> bool:
        """Whether ``obj``, at or before what ``slot``'s predecessors delivered, shows a publisher numbering lower
        than the one before it: past ``_RENUMBERED_AFTER`` since the cutover, the repeats still move on, in order.
        An object from before the latest repeat is one arriving late, as a repeat may."""
        if slot.repeats_since is None or _at_or_before(obj, slot.repeats_latest):
            return False
        slot.repeats_latest = (obj.group_id, obj.object_id)
        return loop.time() - slot.repeats_since >= _RENUMBERED_AFTER

    def restart_numbering(slot: _Slot, obj: MoqtObject) -> None:
        """The active subscription's publisher numbers lower than the one before it: a publisher restarted on the
        same namespace, with no PUBLISH_DONE seen. Nothing is skipped any more, and the want restarts there, as
        after any restart: ``on_restarted`` with ``publisher-done``, then ``on_subscribed``, then ``obj`` and what
        follows it."""
        slot.skip_through = None
        slot.repeats_since = slot.repeats_latest = None
        slot.latest = None
        slot.ends = {}
        slot.first_group = obj.group_id
        slot.largest_group = obj.group_id
        slot.progressed = False
        # During the final drain, deliver the trailing object but let TRACK_ENDED report the only restart.
        if final_drain is not None:
            return
        try:
            want.call("on_restarted", "publisher-done", slot.namespace)
        except Exception:
            _log.exception("on_restarted raised; the want delivers regardless")
        if over() or active is not slot:
            return
        assert slot.accepted is not None
        try:
            want.call("on_subscribed", slot.accepted, slot.namespace, slot.track)
        except Exception:
            _log.exception("on_subscribed raised; the want delivers regardless")

    def on_subscribed(slot: _Slot, info: SubscribeOk) -> None:
        nonlocal last_object_at
        if over():
            return
        slot.accepted = info
        # A rotation's replacement for a track that has delivered nothing has no first object to wait for, and
        # waiting would hold the old connection for the whole overlap. It takes over once accepted: the relay
        # sends the track's first object on both subscriptions (measured on ord, #524).
        if slot is pending and rotating(slot) and active.latest is None and active.skip_through is None:
            cutover(slot)
            return
        if slot is not active:
            return
        # Accepted: the watch that waited for the namespace to be announced again is done with.
        _release_wake(want)
        last_object_at = loop.time()
        want.call("on_subscribed", info, slot.namespace, slot.track)

    def on_subgroup_event(slot: _Slot, event: SubgroupEndEvent | SubgroupResetEvent) -> None:
        if over(slot):
            return
        try:
            if slot is pending:
                _hold(slot.held, event)
            elif reaches(slot, event.value.group_id):
                if isinstance(event, SubgroupResetEvent):
                    want.call("on_subgroup_reset", event.value)
                elif slot.reports_end(event.value):
                    want.call("on_subgroup_end", event.value)
        finally:
            slot.closed_streams += 1
            if slot is active and final_count is not None and slot.closed_streams >= final_count:
                finish_drain()

    def on_publisher_done(slot: _Slot, info: PublishDone) -> None:
        nonlocal pending, final_count, final_drain
        if over():
            return
        # Heard on the replacement: the publisher behind both ended. An old subscription a move left behind
        # hearing its own publisher end says nothing about the current one.
        if slot is pending:
            ended_targets.append((slot.namespace, slot.track, slot.parameters))
            pending_failed(slot, None)
        elif slot is active and slot.ended is None:
            want.done_status = info.status_code
            if info.status_code == PUBLISH_DONE_STATUS.TRACK_ENDED and slot.generation is not None:
                want.ended_tracks[slot.track] = slot.generation
                if pending is not None and want.finished(pending.track, pending.generation):
                    pending.cancel()
                    pending = None
                if pending is None and (info.stream_count is None or slot.closed_streams < info.stream_count):
                    final_count = info.stream_count
                    final_drain = loop.call_later(1, finish_drain)
            if final_drain is None:
                active_ended("publisher-done")
            want.call("on_publisher_done", info)

    def on_ended(slot: _Slot, end: SubscriptionEnd) -> None:
        if final_drain is not None and slot is active:
            finish_drain()
            return
        if over():
            return
        if slot in draining:
            stop_drain(slot)
        elif slot is pending:
            pending_failed(slot, end)
        elif slot is active and slot.ended is None:
            # The retiring connection closed under the active subscription: the rotation's replacement carries
            # on, or is tried again on the next connection after its backoff.
            if end.cause == "connection-closed":
                if pending is not None and pending.connection is not slot.connection:
                    active_ended("connection")
                    return
                elsewhere = (retry_move is not None and retry_move[0].connection is not slot.connection) or (
                    rotation_to is not None and rotation_to.connection is not slot.connection
                )
                if pending is None and elsewhere:
                    slot.ended = "connection"
                    slot.cancel()
                    return
            ended = _classify(end, accepted(), slot.progressed, cancelled_or_connection)
            if ended.kind == "retry" and ended.reason is not None:
                active_ended(ended.reason)
            else:
                settle(ended)

    def open_slot(target: tuple[str, ...], target_generation: str | None, on: _Connection) -> _Slot:
        options = want.options
        slot = _Slot(target, target_generation, options.track, options.parameters, on)
        subscription = on.subscriber.subscribe(
            target,
            options.track,
            RelaySubscriptionHandlers(
                on_subscribed=lambda info: on_subscribed(slot, info),
                on_object=lambda obj: on_object(slot, obj),
                on_subgroup_end=lambda info: on_subgroup_event(slot, SubgroupEndEvent(info)),
                on_subgroup_reset=lambda info: on_subgroup_event(slot, SubgroupResetEvent(info)),
                on_publisher_done=lambda info: on_publisher_done(slot, info),
            ),
            parameters=deepcopy(options.parameters),
        )
        slot.subscription = subscription
        hold_on(on)
        subscription.ended.add_done_callback(lambda _: on_ended(slot, subscription.ended.result()))
        return slot

    def still_wanted(slot: _Slot) -> bool:
        return slot.made_with(slot.namespace, want.options.track, want.options.parameters)

    def reconcile() -> None:
        """Bring the subscriptions in line with what the want asks for now: its options and the newest generation."""
        nonlocal pending, move_failures, move_target
        if over():
            return
        # During a rotation the subscription belongs on the next connection, following that connection's discovery.
        on = rotation_to.connection if rotation_to is not None else active.connection
        discovery = rotation_to.watch if rotation_to is not None else watch
        target = want.options.namespace
        target_generation: str | None = None
        if discovery is not None:
            failure = discovery.failure()
            if failure is not None:
                settle(
                    _discovery_failed(failure[0], _any_cancelled(scope), cancelled_or_connection, accepted=accepted())
                )
                return
            target_generation = discovery.current()
            # An empty snapshot says nothing yet, even about a move already in progress.
            if rotation_to is not None and target_generation is None:
                return
            if target_generation is None or want.finished(want.options.track, target_generation):
                # Rotation can rediscover a finished generation before the live one. Keep delivering while the
                # snapshot catches up, but never let a re-want inherit an obsolete subscription.
                if rotation_to is not None and still_wanted(active) and (pending is None or still_wanted(pending)):
                    return
                settle(_Outcome("moved", accepted=accepted()))
                return
            target = (*target, target_generation)
        track, parameters = want.options.track, want.options.parameters
        if active.made_with(target, track, parameters) and on is active.connection:
            # Asked for what is active again: a pending move is no longer wanted.
            clear_retry()
            move_target = None
            if pending is not None:
                pending.cancel()
                pending = None
            if active.ended is not None:
                settle(_Outcome("retry", accepted=True, progressed=active.progressed, reason=active.ended))
            return
        if pending is not None and pending.made_with(target, track, parameters) and pending.connection is on:
            return
        if (
            retry_move is not None
            and retry_move[0].made_with(target, track, parameters)
            and retry_move[0].connection is on
        ):
            return
        clear_retry()
        # An unanswered subscription delivers nothing to overlap: replace it at once.
        if not accepted():
            settle(_Outcome("moved"))
            return
        if pending is not None:
            pending.cancel()
            pending = None
        # A new target starts its own backoff; a retry of the same one keeps counting.
        if move_target != (target, track, parameters):
            move_failures = 0
        move_target = (target, track, parameters)
        try:
            pending = open_slot(target, target_generation, on)
        except Exception as error:
            if any(token.cancelled for token in scope) or not refused_for_good(error):
                settle(cancelled_or_connection(True))
            else:
                settle(_Outcome("fatal", error=error))

    try:
        active = open_slot(namespace, generation, connection)
    except Exception as error:
        want.settled_target = (want.options.track, want.options.parameters)
        # An argument the relay can never take is the want's fault; anything else is the connection ending
        # under the call.
        if any(token.cancelled for token in scope) or not refused_for_good(error):
            return cancelled_or_connection(False)
        return _Outcome("fatal", error=error)

    def rotate(from_: _Connection) -> None:
        """A rotation replaced the active subscription's connection: move the subscription to the next one."""
        nonlocal rotation_to, unwatch_next

        def current_from() -> bool:
            # The active subscription's connection, or the one a rotation is already moving to, if that one
            # retires in turn.
            return rotation_to.connection is from_ if rotation_to is not None else active.connection is from_

        if over() or not current_from():
            return
        nxt = next_connection()
        if nxt is None or nxt is from_ or nxt.ended.cancelled:
            return
        # Nothing accepted yet to overlap: start over on the new connection at once.
        if not accepted():
            settle(_Outcome("moved"))
            return
        hold_on(nxt)
        next_watch: _RootWatch | None = None
        release: Callable[[], None] = _nothing
        if watch is not None:
            try:
                next_watch, release = _root_watch(nxt, want.options.namespace)
            except Exception:
                # Discovery the new connection refuses cannot follow there: restart on it as after a connection's end.
                release_unused()
                settle(cancelled_or_connection(accepted()))
                return
        # Recorded at once, before the new connection's discovery has found the generation: reconcile waits for it,
        # and the rotation is in flight meanwhile, so the old connection closing or this one retiring in turn keeps
        # continuity. A rotation to a connection that retired in turn gives way to this one.
        if unwatch_next is not None:
            unwatch_next()
        if rotation_to is not None:
            rotation_to.release()
        rotation_to = _RotationTo(nxt, next_watch, release)
        # A move waiting to be retried on a connection being rotated away is the rotation's to make now, on the
        # next one: left in place, its connection closing would restart the want.
        if retry_move is not None and retry_move[0].connection is not nxt:
            clear_retry()
        unwatch_next = next_watch.on_change(reconcile) if next_watch is not None else None
        reconcile()
        release_unused()

    stale_task: asyncio.Future[None] | None = None

    def watch_stale() -> None:
        nonlocal stale_task
        if stale_task is not None:
            stale_task.cancel()
            stale_task = None
        stale_after = want.options.stale_after
        if stale_after is None:
            return
        interval = max(0.01, min(1.0, stale_after / 4))

        async def check() -> None:
            nonlocal last_object_at
            while True:
                await asyncio.sleep(interval)
                if over() or not accepted() or loop.time() - last_object_at < stale_after:
                    continue
                # During a move only the old subscription went stale: the replacement gets a window of its own.
                if pending is not None and active.ended is None:
                    active_ended("stale")
                    last_object_at = loop.time()
                else:
                    settle(_Outcome("retry", accepted=True, progressed=active.progressed, reason="stale"))
                    return

        stale_task = asyncio.ensure_future(check())

    def changed() -> None:
        if final_drain is not None and not still_wanted(active):
            finish_drain()
        watch_stale()
        reconcile()

    def catch_up() -> None:
        if over() or not accepted():
            return
        settle(_Outcome("retry", accepted=True, progressed=active.progressed, reason="catch-up"))

    want.catch_up = catch_up
    watch_stale()
    want.changes.append(changed)
    unwatch = watch.on_change(reconcile) if watch is not None else None
    observe(connection)
    # A change that landed between choosing the subscription and attaching the listeners is not lost.
    reconcile()
    try:
        await wait_any([*scope, settled])
        return outcome if outcome is not None else cancelled_or_connection(accepted())
    finally:
        # Settles the attempt, so nothing reaches the handlers from here on.
        settle(_CANCELLED)
        if want.catch_up is catch_up:
            want.catch_up = None
        if final_drain is not None:
            final_drain.cancel()
        if stale_task is not None:
            stale_task.cancel()
        clear_retry()
        if unwatch is not None:
            unwatch()
        if unwatch_next is not None:
            unwatch_next()
        for stop_observing in observed.values():
            stop_observing()
        observed.clear()
        want.changes.remove(changed)
        for slot in list(draining):
            stop_drain(slot)
        if pending is not None:
            pending.cancel()
        active.cancel()
        if rotation_to is not None:
            rotation_to.release()
            rotation_to = None
        release_watch()
        for release_hold in holds.values():
            release_hold()
        holds.clear()


def _discovery_failed(
    error: BaseException | None,
    scope: CancellationToken,
    cancelled_or_connection: Callable[[bool], _Outcome],
    *,
    accepted: bool,
) -> _Outcome:
    """What a root's discovery ending means for the want: the connection's end moves it on, the relay
    ending the request or a REQUEST_ERROR a wait may fix is retried with backoff on a fresh request,
    and anything else is surfaced."""
    if scope.cancelled:
        return cancelled_or_connection(accepted)
    ending = discovery_ending(error)
    if ending == "connection":
        return cancelled_or_connection(accepted)
    if ending == "retry":
        return _Outcome("retry", accepted=accepted, reason="generation")
    return _Outcome("fatal", error=error)


def _classify(
    end: SubscriptionEnd, accepted: bool, progressed: bool, cancelled_or_connection: Callable[[bool], _Outcome]
) -> _Outcome:
    """What a subscription's own ending means for the want."""
    if end.cause in ("connection-closed", "cancelled"):
        return cancelled_or_connection(accepted)
    request_error = end.error
    if not end.accepted:
        if isinstance(request_error, RequestError):
            if is_fresh_namespace_rejection(request_error):
                return _Outcome("retry")
            if is_permanent_request_error(request_error):
                return _Outcome("fatal", error=SubscriptionRequestError(request_error))
        return _Outcome("retry")
    return _Outcome("retry", accepted=accepted, progressed=progressed, reason="terminated")


@dataclass(frozen=True, slots=True)
class _Failed:
    error: BaseException | None


class _RootWatch:
    """A want's view of the generations announced one field below its root, from the connection's discovery."""

    __slots__ = ("_generations", "_listeners", "_root", "_watch")

    def __init__(self, discovery: DiscoveryIndex, root: tuple[str, ...]) -> None:
        self._root = root
        self._generations: set[str] = set()
        self._listeners: list[Callable[[], None]] = []
        self._watch = discovery.watch(
            root,
            DiscoveryWatchHandlers(
                on_announced=self._announced,
                on_unannounced=self._unannounced,
                on_ended=lambda _error: self._notify(),
            ),
        )
        for namespace in self._watch.namespaces():
            generation = self._generation_of(namespace)
            if generation is not None:
                self._generations.add(generation)

    def _generation_of(self, namespace: tuple[str, ...]) -> str | None:
        # Only one field below the root is a generation; anything deeper belongs to someone else.
        return namespace[-1] if len(namespace) == len(self._root) + 1 else None

    def _announced(self, namespace: tuple[str, ...]) -> None:
        generation = self._generation_of(namespace)
        if generation is not None:
            self._generations.add(generation)
            self._notify()

    def _unannounced(self, namespace: tuple[str, ...]) -> None:
        generation = self._generation_of(namespace)
        if generation is not None:
            self._generations.discard(generation)
            self._notify()

    def _notify(self) -> None:
        for listener in list(self._listeners):
            listener()

    def current(self) -> str | None:
        """The newest generation announced now, or ``None``."""
        return max(self._generations, default=None)

    def failure(self) -> tuple[BaseException | None] | None:
        """How discovery ended, once it has: the error, ``None`` inside when the relay ended it cleanly."""
        ended = self._watch.ended
        return None if ended is None else (ended.error,)

    def on_change(self, listener: Callable[[], None]) -> Callable[[], None]:
        """Observe every change, discovery's end included; returns the removal."""
        self._listeners.append(listener)

        def remove() -> None:
            if listener in self._listeners:
                self._listeners.remove(listener)

        return remove

    async def newest(self, want: _Want, scope: Sequence[CancellationToken]) -> str | _Failed | None:
        """Wait for an eligible generation or a change of track; ``None`` once ``scope`` is cancelled."""
        while True:
            failure = self.failure()
            if failure is not None:
                return _Failed(failure[0])
            found = self.current()
            if found is not None and not want.finished(want.options.track, found):
                return found
            if any(token.cancelled for token in scope):
                return None
            changed = CancellationToken()
            remove = self.on_change(changed.cancel)
            want.changes.append(changed.cancel)
            try:
                await wait_any([*scope, changed])
            finally:
                want.changes.remove(changed.cancel)
                remove()


def _root_watch(connection: _Connection, root: tuple[str, ...]) -> tuple[_RootWatch, Callable[[], None]]:
    """A want's watch of ``root`` on the connection's shared discovery, and its release."""
    watch = _RootWatch(connection.discovery, root)
    return watch, watch._watch.release


class _NamespaceWake:
    """One fixed namespace's announcement, watched on the connection's shared discovery, so a followed root or
    publishing-roots view over the namespace serves it. Each change of the namespace is counted, so a waiter compares
    what came after the moment it marked with :meth:`seen`."""

    __slots__ = (
        "_announced_at",
        "_ended",
        "_listeners",
        "_namespace",
        "_on_end",
        "_returned_at",
        "_seen",
        "_watch",
        "_withdrawn",
        "linger",
        "users",
    )

    def __init__(self, discovery: DiscoveryIndex, namespace: tuple[str, ...], on_end: Callable[[], None]) -> None:
        self._namespace = namespace
        self._on_end = on_end
        self._listeners: list[Callable[[], None]] = []
        self._seen = 0
        self._announced_at = 0
        self._returned_at = 0
        self._withdrawn = False
        self._ended = False
        self.users = 0
        self.linger: asyncio.TimerHandle | None = None
        # Raises when the connection's discovery is closed or cannot open a request.
        self._watch = discovery.watch(
            namespace,
            DiscoveryWatchHandlers(
                on_announced=self._announced, on_unannounced=self._unannounced, on_ended=self._request_ended
            ),
        )
        # A request already open over the namespace shows it without an event: count that as a fresh request's first.
        if any(len(shown) == len(namespace) for shown in self._watch.namespaces()):
            self._seen = 1
            self._announced_at = 1

    def _announced(self, namespace: tuple[str, ...]) -> None:
        # Only the namespace itself; a deeper one is another publisher's.
        if len(namespace) != len(self._namespace):
            return
        self._seen += 1
        self._announced_at = self._seen
        if self._withdrawn:
            self._returned_at = self._seen
        self._notify()

    def _unannounced(self, namespace: tuple[str, ...]) -> None:
        if len(namespace) != len(self._namespace):
            return
        self._seen += 1
        self._announced_at = 0
        self._returned_at = 0
        self._withdrawn = True
        self._notify()

    def _request_ended(self, _error: BaseException | None) -> None:
        # Refused or ended with the connection: the wants waiting on it back off.
        self._ended = True
        self._on_end()
        self._notify()

    def _notify(self) -> None:
        for listener in list(self._listeners):
            listener()

    def seen(self) -> int:
        """How many changes of the namespace the watch has reported."""
        return self._seen

    def announced_at(self) -> int:
        """The count at the latest ``announced``, while the namespace is announced; 0 when it is not."""
        return self._announced_at

    def returned_at(self) -> int:
        """As :meth:`announced_at`, but only for an ``announced`` that followed a withdrawal this watch reported."""
        return self._returned_at

    def failed(self) -> bool:
        """Whether the watch ended: the relay refused or ended its request, or the connection closed."""
        return self._ended

    def on_change(self, listener: Callable[[], None]) -> Callable[[], None]:
        """Observe every change, the watch's end included; returns the removal."""
        self._listeners.append(listener)

        def remove() -> None:
            if listener in self._listeners:
                self._listeners.remove(listener)

        return remove

    def close(self) -> None:
        self._ended = True
        self._watch.release()


def _namespace_wake(connection: _Connection, namespace: tuple[str, ...]) -> tuple[_NamespaceWake, Callable[[], None]]:
    """The connection's watch for the fixed ``namespace``, opened on first use and closed a moment after its last
    user leaves. It is served by the connection's discovery, so a root's discovery or a publishing-roots view serves it
    too."""
    entry = connection.wakes.get(namespace)
    if entry is None:
        created: list[_NamespaceWake] = []

        def forget_ended() -> None:
            if created and connection.wakes.get(namespace) is created[0]:
                del connection.wakes[namespace]

        entry = _NamespaceWake(connection.discovery, namespace, forget_ended)
        created.append(entry)
        connection.wakes[namespace] = entry
    watch = entry
    # Used again: a keep-alive started by an earlier release no longer applies.
    if watch.linger is not None:
        watch.linger.cancel()
        watch.linger = None
    watch.users += 1
    released = False

    def release() -> None:
        nonlocal released
        if released:
            return
        released = True
        watch.users -= 1
        if watch.users == 0:

            def linger_over() -> None:
                # Kept a moment, as a root's discovery is, so the next done finds what it already saw.
                watch.linger = None
                if watch.users == 0 and connection.wakes.get(namespace) is watch:
                    del connection.wakes[namespace]
                    watch.close()

            watch.linger = asyncio.get_running_loop().call_later(DISCOVERY_LINGER, linger_over)

    return watch, release


__all__ = [
    "RestartReason",
    "SupervisedSubscriber",
    "TypedWantHandlers",
    "WantHandlers",
    "WantSwitchedInfo",
    "connect_supervised_subscriber",
]
