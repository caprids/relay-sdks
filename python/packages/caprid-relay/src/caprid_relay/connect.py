"""Connect to Relay for subscribing to tracks. The caller owns connection shutdown."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Sequence
from dataclasses import dataclass, fields, replace
from datetime import datetime
from types import TracebackType
from typing import Any, Generic, Self, TypeVar, overload

from moq_core import (
    Closed,
    FetchHandle,
    FetchHandlers,
    Goaway,
    KeyValuePair,
    MessageParameters,
    MoqtObject,
    MoqTrackSource,
    MoqtSession,
    MoqtSessionCallbacks,
    MoqtSessionConfig,
    MoqtSubscribeOptions,
    MoqtTransport,
    PublishDone,
    RequestError,
    SubgroupEnd,
    SubgroupReset,
    SubscribeOk,
    Subscription,
    SubscriptionHandlers,
    TrackStatusHandlers,
    create_moqt_session,
)
from moq_core.control_messages import SETUP_OPTION

from ._awaitable import RelayAwaitable
from ._subscription import (
    RelaySubscription,
    SubscriptionConsumer,
    SubscriptionDependencies,
    SubscriptionEnd,
    SubscriptionEvent,
    UpdateOkEvent,
    synchronous_callback,
)
from ._validation import Namespace, namespace_fields, prefix_fields, track_name
from .cancellation import CancellationToken
from .connect_session import (
    DEFAULT_CONNECT_TIMEOUT,
    DEFAULT_REQUEST_TIMEOUT,
    ConnectRelayOptions,
    Framing,
    LifetimeCallbacks,
    RelaySessionLifetime,
    RelayTransportFactory,
    TokenProvider,
    open_relay_session,
    validate_timeout,
)
from .namespace_events import NamespaceEvents, NamespaceRequestDependencies
from .subscription_events import SubscriptionEvents
from .switchable import (
    SwitchableHandlers,
    SwitchableSubscription,
    TypedSwitchableHandlers,
    plain_switchable_handlers,
    snapshot_switchable_handlers,
)
from .typed_track import TypedTrack, _typed_name, _value_delivery

T = TypeVar("T")

IMPLEMENTATION_NAME = "caprid-relay (Python)"

SUBSCRIBER_SETUP_OPTIONS = (KeyValuePair(SETUP_OPTION.SOLICIT, 1), KeyValuePair(SETUP_OPTION.ACTIVE_COUNT, 1))
"""The setup options a subscriber connection adds to the endpoint's.

Namespaces arrive only on a namespace_events request, never pushed unasked, and a relay with MoQ Active
Count marks where each request's snapshot ends (spec/behavior.md, "Discovery").
"""

SESSION_SETUP_OPTIONS = (KeyValuePair(SETUP_OPTION.SOLICIT, 1),)
"""The setup options a connection that publishes and subscribes adds to the endpoint's, which is SOLICIT alone.

It leaves out ACTIVE_COUNT, which would oblige its publishing side to count the NAMESPACE entries it answers the
relay's solicitations with. The publish session does not count them.
"""


@dataclass(slots=True, kw_only=True)
class RelaySubscriptionHandlers:
    """Callbacks for one subscription made through :meth:`RelaySubscriber.subscribe`.

    Each is optional and runs synchronously as the protocol layer delivers the event; the SDK adds
    no queue. The names say what happened between this connection and the relay. The borrowed
    :attr:`RelaySubscriber.track_source` keeps the core's protocol names (``on_ok``, ``on_done``).
    """

    on_subscribed: Callable[[SubscribeOk], None] | None = None
    """The relay accepted the subscription (SUBSCRIBE_OK) and will forward objects.

    ``info`` carries the track alias, the relay's parameters (``largest_object`` when the track
    already has content), and the track properties as the relay sends them, which can differ from
    what the publisher declared.
    """
    on_error: Callable[[RequestError], None] | None = None
    """The relay answered the request with REQUEST_ERROR.

    It rejected the subscription, or the request failed before acceptance (request timeout, or the
    request stream failing). A REQUEST_ERROR can also arrive after acceptance, for example when the
    relay refuses an ``update()``, and it ends the subscription then too (issue #94). Connection
    shutdown and GOAWAY never arrive here: a pending subscription ends through ``subscribed`` and
    ``ended``, and an accepted one surfaces them as subgroup resets and connection closure.
    """
    on_object: Callable[[MoqtObject], None] | None = None
    """One object arrived. Payloads are uninterpreted bytes. Objects can arrive after ``on_publisher_done``."""
    on_subgroup_end: Callable[[SubgroupEnd], None] | None = None
    """A subgroup stream finished cleanly (FIN)."""
    on_subgroup_reset: Callable[[SubgroupReset], None] | None = None
    """A subgroup stream was reset; objects from it may be missing.

    Called for every reset the relay forwards. The relay may drop a reset for a subgroup it had not
    begun forwarding, so an abandoned group can arrive as nothing at all, only a gap in group IDs.
    """
    on_publisher_done: Callable[[PublishDone], None] | None = None
    """The publisher finished with the track (PUBLISH_DONE).

    A control notification, not the end of the subscription: objects still in transit can arrive
    after it, and the request stays open until ``cancel()`` or connection shutdown. The SDK does not
    resubscribe, and resubscribing cannot bring back a finished track: against moq-relay, a subscribe
    after the publisher has gone is refused (request error 16 ``unroutable``), and one while its
    namespace stays announced replays the track's cached last group and another done one round trip
    later. Back off, and do not resubscribe to a track the publisher ended. A done that follows this
    subscription's own ``update()`` is different: moq-relay ends the subscription on any update, the
    track is still live, and resubscribing is how to apply the change. After a publisher crash the
    done arrives only at the relay's QUIC idle timeout, as status 0 about 11 s later (10.8-13.1 s
    through relay.mux.global, moq-relay 0.17.9); a clean close arrives as status 2 within about
    0.1 s. To follow a publisher that restarts, use the supervised subscriber's ``want()``. See
    spec/relay-interop.md, "Publisher restarts".
    """
    on_update_ok: Callable[[], None] | None = None
    """The relay acknowledged an ``update()`` on this subscription (REQUEST_OK).

    moq-relay never does: it ends the subscription with PUBLISH_DONE on any update (spec/behavior.md,
    relay interop deviation 4).
    """
    on_state_notify: Callable[[MessageParameters], None] | None = None
    """The publisher changed the subscription's state on its own (PUBLISH_STATE_NOTIFY).

    The parameters carry only what changed. Informational.
    """
    on_goaway: Callable[[Goaway], None] | None = None
    """GOAWAY on this request stream: the relay wants this request re-issued, possibly elsewhere.

    A GOAWAY on the connection itself ends the connection instead; observe ``closed`` for that.
    """


@dataclass(slots=True, kw_only=True)
class TypedSubscriptionHandlers(RelaySubscriptionHandlers, Generic[T]):
    """:class:`RelaySubscriptionHandlers` for a :class:`~caprid_relay.TypedTrack`, plus its decoded values.

    Pass it with the typed track to :meth:`RelaySubscriber.subscribe`; with a plain track name it is a ``TypeError``.
    ``on_object`` still sees every object, and runs first. Status-only objects (an end of group or track) never reach
    the codec or ``on_value``.
    """

    on_value: Callable[[T, MoqtObject], None] | None = None
    """One normal object's payload, decoded by the track's codec, with the object."""
    on_decode_error: Callable[[Exception, MoqtObject], None] | None = None
    """The codec raised on a normal object, which is skipped; the subscription carries on. Without this callback the
    failure is logged as a warning on the ``caprid_relay`` logger."""


def _plain_handlers(
    handlers: RelaySubscriptionHandlers | None, typed: TypedTrack[Any] | None
) -> RelaySubscriptionHandlers | None:
    """The handlers a subscription delivers to: typed ones folded into plain ones whose ``on_object`` also decodes."""
    if not isinstance(handlers, TypedSubscriptionHandlers):
        return handlers
    if handlers.on_value is None and handlers.on_decode_error is None:
        # No value callbacks: as plain handlers, with a track name too (a latest-value reader's handlers are typed).
        return handlers
    if typed is None:
        raise TypeError("on_value and on_decode_error need a TypedTrack, not a track name")
    plain = {
        handler_field.name: getattr(handlers, handler_field.name) for handler_field in fields(RelaySubscriptionHandlers)
    }
    plain["on_object"] = _value_delivery(typed, handlers.on_object, handlers.on_value, handlers.on_decode_error)
    return RelaySubscriptionHandlers(**plain)


_EVENT_HANDLERS: dict[str, str] = {
    "subscribed": "on_subscribed",
    "object": "on_object",
    "publisher_done": "on_publisher_done",
    "subgroup_end": "on_subgroup_end",
    "subgroup_reset": "on_subgroup_reset",
    "state_notify": "on_state_notify",
    "goaway": "on_goaway",
    "update_ok": "on_update_ok",
}
"""Which product handler each product event reaches."""


class _HandlersConsumer:
    """The callback form as one consumer of a subscription.

    Snapshots the product callbacks at subscribe time, holds them to the synchronous callback policy,
    and dispatches each product event to the handler of the same meaning. A REQUEST_ERROR ending
    reaches ``on_error``; closure and cancellation reach no callback, only ``subscribed`` and ``ended``.
    """

    __slots__ = ("_callbacks",)

    def __init__(self, handlers: RelaySubscriptionHandlers) -> None:
        self._callbacks: dict[str, Callable[..., None]] = {}
        for handler_field in fields(handlers):
            callback = getattr(handlers, handler_field.name)
            if callback is not None:
                self._callbacks[handler_field.name] = synchronous_callback(handler_field.name, callback)

    def event(self, event: SubscriptionEvent) -> None:
        callback = self._callbacks.get(_EVENT_HANDLERS[event.type])
        if callback is None:
            return
        if isinstance(event, UpdateOkEvent):
            callback()
        else:
            callback(event.value)

    def ended(self, end: SubscriptionEnd) -> None:
        if end.cause == "request-error":
            callback = self._callbacks.get("on_error")
            if callback is not None:
                callback(end.error)


class _BorrowedTrackSource:
    """This connection seen through the generic :class:`moq_core.MoqTrackSource` contract.

    Track requests in protocol terms plus closure observation. No connection shutdown operation and
    no dependency on Relay resource identifiers.
    """

    __slots__ = ("_closed", "_lifetime")

    def __init__(self, lifetime: RelaySessionLifetime[MoqtSession]) -> None:
        self._lifetime = lifetime
        self._closed = lifetime.closed

    @property
    def closed(self) -> asyncio.Future[Closed]:
        return self._closed

    def subscribe(self, options: MoqtSubscribeOptions, handlers: SubscriptionHandlers | None = None) -> Subscription:
        # Arguments before connection state, as on the product entry points.
        admitted = replace(
            options,
            track_namespace=namespace_fields(options.track_namespace),
            track_name=track_name(options.track_name),
        )
        self._lifetime.assert_open()
        return self._lifetime.session.subscribe(admitted, handlers)

    def fetch(self, options: MoqtSubscribeOptions, handlers: FetchHandlers | None = None) -> FetchHandle:
        self._lifetime.assert_open()
        return self._lifetime.session.fetch(options, handlers)

    def track_status(self, options: MoqtSubscribeOptions, handlers: TrackStatusHandlers | None = None) -> None:
        self._lifetime.assert_open()
        self._lifetime.session.track_status(options, handlers)


class _Subscribing:
    """What every connection that subscribes offers, over its subscribe driver ``lifetime.session``.

    :class:`RelaySubscriber` and :class:`RelaySession` share it, and each adds its own ``close()``.
    """

    __slots__ = ("_closed", "_lifetime", "_prefixes", "_track_source")

    def __init__(self, lifetime: RelaySessionLifetime[MoqtSession]) -> None:
        self._lifetime = lifetime
        # Prefixes with a namespace request open on this connection (namespace_events.py, `_claim_prefix`).
        self._prefixes: set[tuple[str, ...]] = set()
        self._track_source = _BorrowedTrackSource(lifetime)
        self._closed: RelayAwaitable[Closed] = RelayAwaitable(lifetime.closed)

    @property
    def closed(self) -> RelayAwaitable[Closed]:
        """Resolves once for local shutdown, peer closure, or failure. It never raises.

        Every waiter is isolated: a timed-out ``asyncio.wait_for`` or a cancelled task leaves the
        result intact for every other waiter.
        """
        return self._closed

    @property
    def expires_at(self) -> datetime | None:
        """When the relay will end this connection for its credential's expiry, as an aware UTC datetime.

        The :class:`RelayCredential`'s ``expires_at``, or the JWT's ``exp`` claim, read without
        verifying it; ``None`` when neither is known. The relay closes the session then with
        ``UNAUTHORIZED`` in phase ``connection``; open a replacement before it. Supervised connections do.
        """
        return self._lifetime.expires_at

    @property
    def framing(self) -> Framing:
        """Which transport this connection runs on: ``"webtransport"``, ``"native-quic"`` or ``"websocket"``.

        It is the transport factory's ``framing``, read once the transport was ready: ``"native-quic"`` with the
        default factory, :func:`caprid_relay.quic.connect_quic`. A :class:`ConnectingTransport` that leaves it out is
        ``"webtransport"``, as the connection's SETUP takes it. Fixed for the connection's life.
        """
        return self._lifetime.framing

    @property
    def max_age_supported(self) -> bool:
        """Whether the relay's SETUP declared subscriber max age (the MoQ Timestamp extension's MAX_AGE, 0x915C4).

        When it did, a ``parameters.max_age`` on ``subscribe``, ``subscribe_switchable``, ``subscribe_events``,
        ``update()`` or ``track_source.subscribe`` reaches it. While ``False`` the SDK leaves ``max_age`` off every
        request, as the extension requires. moq-dev main declares it; moq-relay 0.17.x does not. Fixed for the
        connection's life.
        """
        # The relay's SETUP arrived before the connection was returned, so this never changes.
        return self._lifetime.session.max_age_supported

    @property
    def track_source(self) -> MoqTrackSource:
        """This connection seen through the generic ``MoqTrackSource`` contract, for integrations such as players.

        ``subscribe``, ``fetch``, and ``track_status`` in protocol terms, plus ``closed``. It lists no
        tracks and cannot close the connection; the application that opened the connection owns shutdown.
        """
        return self._track_source

    def _admit(
        self, namespace: Sequence[str], track: str, parameters: MessageParameters | None
    ) -> MoqtSubscribeOptions:
        """Admit the arguments of one public call: checked and copied first, then the connection state.

        Both entry points do this synchronously, before anything (an iterator, a subscription) exists.
        """
        options = MoqtSubscribeOptions(
            track_namespace=namespace_fields(namespace), track_name=track_name(track), parameters=parameters
        )
        self._lifetime.assert_open()
        return options

    def _subscription(
        self, options: MoqtSubscribeOptions, consumers: Sequence[SubscriptionConsumer]
    ) -> RelaySubscription:
        """One product subscription per public call; both entry points bind the core the same way."""
        session = self._lifetime.session
        return RelaySubscription(
            SubscriptionDependencies(
                subscribe=lambda handlers: session.subscribe(options, handlers),
                observe_closed=self._lifetime.observe_closed,
                transport_ended=self._lifetime.transport_ended,
                protocol=self._lifetime.protocol,
            ),
            consumers,
        )

    @overload
    def subscribe(
        self,
        namespace: Namespace,
        track: str,
        handlers: RelaySubscriptionHandlers | None = None,
        *,
        parameters: MessageParameters | None = None,
    ) -> RelaySubscription: ...
    @overload
    def subscribe(
        self,
        namespace: Namespace,
        track: TypedTrack[T],
        handlers: TypedSubscriptionHandlers[T] | None = None,
        *,
        parameters: MessageParameters | None = None,
    ) -> RelaySubscription: ...
    def subscribe(
        self,
        namespace: Namespace,
        track: str | TypedTrack[Any],
        handlers: RelaySubscriptionHandlers | None = None,
        *,
        parameters: MessageParameters | None = None,
    ) -> RelaySubscription:
        """Ask the relay for a track's objects, in any payload format, without discovering or loading a catalog.

        Returns at once with a cancellable handle whose ``subscribed`` settles when the relay answers
        and whose ``ended`` settles once the subscription can no longer deliver;
        ``handlers.on_subscribed`` and ``handlers.on_error`` report the same answer as callbacks.
        ``namespace`` fields are sent verbatim, without splitting or joining on slashes.
        ``parameters`` carries protocol subscription controls such as the location filter and priority.
        With a :class:`~caprid_relay.TypedTrack`, :class:`TypedSubscriptionHandlers` also receive each normal object's
        decoded value in ``on_value``; see :mod:`caprid_relay.typed_track`.
        """
        name, typed = _typed_name(track)
        handlers = _plain_handlers(handlers, typed)
        consumers = [_HandlersConsumer(handlers)] if handlers is not None else []
        return self._subscription(self._admit(namespace, name, parameters), consumers)

    @overload
    def subscribe_switchable(
        self,
        namespace: Namespace,
        track: str,
        handlers: SwitchableHandlers | None = None,
        *,
        parameters: MessageParameters | None = None,
    ) -> SwitchableSubscription: ...
    @overload
    def subscribe_switchable(
        self,
        namespace: Namespace,
        track: TypedTrack[T],
        handlers: TypedSwitchableHandlers[T] | None = None,
        *,
        parameters: MessageParameters | None = None,
    ) -> SwitchableSubscription: ...
    def subscribe_switchable(
        self,
        namespace: Namespace,
        track: str | TypedTrack[Any],
        handlers: SwitchableHandlers | None = None,
        *,
        parameters: MessageParameters | None = None,
    ) -> SwitchableSubscription:
        """Subscribe to a track through a handle that can move to another track in the same namespace make-before-break.

        :meth:`SwitchableSubscription.switch_to` opens the new subscription while this one keeps
        delivering, and cuts over once the new one's object passes ``until``. Use it to change layers
        (simulcast, ABR), or to change a subscription's filter or priority, which ``update()`` cannot
        do against moq-relay. Handlers see only the active subscription, with its track name.
        """
        # Every argument (the handlers' shape included) before connection state.
        name, typed = _typed_name(track)
        callbacks = snapshot_switchable_handlers(plain_switchable_handlers(handlers, typed))
        admitted = self._admit(namespace, name, parameters)
        fields_ = admitted.track_namespace

        def open_subscription(
            name: str, params: MessageParameters | None, consumer: SubscriptionConsumer
        ) -> RelaySubscription:
            return self._subscription(self._admit(fields_, name, params), [consumer])

        return SwitchableSubscription(open_subscription, admitted.track_name, parameters, callbacks)

    def subscribe_events(
        self,
        namespace: Namespace,
        track: str | TypedTrack[Any],
        *,
        parameters: MessageParameters | None = None,
        capacity: int = 64,
        cancellation: CancellationToken | None = None,
    ) -> SubscriptionEvents:
        """Create a bounded event iterator. Use ``async with`` around ``async for``.

        Owns only this request. ``publisher_done`` permits trailing objects; it is not EOF. A
        :class:`~caprid_relay.TypedTrack` subscribes by its name; decode its objects with ``track.read(obj)``.
        """
        # Admit before building the iterator: an already-cancelled token never runs its callback.
        options = self._admit(namespace, _typed_name(track)[0], parameters)
        return SubscriptionEvents(
            lambda consumer: self._subscription(options, [consumer]), capacity=capacity, cancellation=cancellation
        )

    def namespace_events(
        self,
        prefix: Namespace,
        *,
        capacity: int = 64,
        cancellation: CancellationToken | None = None,
    ) -> NamespaceEvents:
        """Discover which namespaces under ``prefix`` are announced, as a bounded event iterator.

        Same ownership rules as :meth:`subscribe_events`: the iterator owns one SUBSCRIBE_NAMESPACE
        request, and ``close()``, leaving ``async with`` or ``cancellation`` cancels it. It first yields
        ``announced`` for each namespace already announced, then ``loaded`` once, then one event per
        announce and withdrawal. A relay that negotiated MoQ Active Count marks where its snapshot
        ends; against one that did not, ``loaded`` is the SDK's estimate (see :data:`SNAPSHOT_QUIET`
        and :data:`SNAPSHOT_LIMIT`), so an announce that lands meanwhile can come before it. Only changes
        after ``loaded`` take ``capacity``: the snapshot, ``loaded`` and a clean end's withdrawals can
        arrive in one read, faster than any reader, so they take none. A relay
        rejection ends it with :class:`SubscriptionRequestError`, the connection ending with
        :class:`SubscriptionConnectionClosedError`, a full queue with
        :class:`SubscriptionOverflowError`, with no withdrawals; a relay that finishes the request ends
        it cleanly, after the queued events and an ``unannounced`` for each namespace still announced. See
        spec/behavior.md, "Discovery", for the timing. ``prefix`` follows the namespace rules, except that
        it may be empty: ``()`` discovers the connection's whole scope, which on a room-rooted endpoint is
        every namespace in the room, and a namespace equal to the prefix is reported as the prefix itself.
        A prefix that equals, contains or falls under a prefix this connection is already discovering
        raises a ``RelayError`` with code ``PREFIX_OVERLAP`` before anything is sent; ``()`` overlaps every
        other prefix.
        """
        # Arguments before connection state, as on the other entry points.
        fields = prefix_fields(prefix)
        self._lifetime.assert_open()
        session = self._lifetime.session
        return NamespaceEvents(
            NamespaceRequestDependencies(
                subscribe_namespace=session.subscribe_namespace,
                observe_closed=self._lifetime.observe_closed,
                transport_ended=self._lifetime.transport_ended,
                prefixes=self._prefixes,
            ),
            fields,
            capacity=capacity,
            cancellation=cancellation,
        )

    async def __aenter__(self) -> Self:
        return self


class RelaySubscriber(_Subscribing):
    """A connection that can only subscribe. Create one with :func:`connect_relay_subscriber`.

    Publishing uses a separate connection and token; see :func:`connect_relay_publisher`.
    :func:`connect_relay` opens one connection that does both.
    """

    __slots__ = ()

    def close(self) -> None:
        """Close this connection and all requests on it. Idempotent."""
        self._lifetime.close()

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        self.close()


async def connect_relay_subscriber(
    url: str | None = None,
    *,
    get_token: TokenProvider | None = None,
    cancellation: CancellationToken | None = None,
    connect_timeout: float = DEFAULT_CONNECT_TIMEOUT,
    request_timeout: float = DEFAULT_REQUEST_TIMEOUT,
    create_transport: RelayTransportFactory | None = None,
) -> RelaySubscriber:
    """Open a Relay connection for subscribing to tracks.

    One deadline (``connect_timeout``) covers token resolution and both handshakes. ``cancellation``
    controls the connection's entire lifetime. An explicit ``jwt`` query parameter on ``url`` takes
    precedence over ``get_token``, matching the Relay authentication convention; an empty one is a
    ``ValueError``. With no ``url``, the connection dials ``DEFAULT_ENDPOINT`` rooted at the token's
    ``root`` claim, which ``get_token`` must then supply. Publishing uses a separate connection; see
    :func:`connect_relay_publisher`, or :func:`connect_relay` for one connection that does both.
    """
    # The request deadline is subscriber-only, so the subscriber checks it; the shared opener checks
    # the rest before anything connects.
    validate_timeout("request_timeout", request_timeout)
    options = ConnectRelayOptions(
        url=url,
        get_token=get_token,
        cancellation=cancellation,
        connect_timeout=connect_timeout,
        create_transport=create_transport,
    )

    def create_session(
        transport: MoqtTransport, callbacks: LifetimeCallbacks, setup_options: Sequence[KeyValuePair]
    ) -> MoqtSession:
        return create_moqt_session(
            transport,
            MoqtSessionConfig(
                implementation_name=IMPLEMENTATION_NAME,
                setup_options=[*setup_options, *SUBSCRIBER_SETUP_OPTIONS],
                request_timeout=request_timeout,
                callbacks=MoqtSessionCallbacks(on_closed=callbacks.on_closed, on_goaway=callbacks.on_goaway),
            ),
        )

    lifetime = await open_relay_session(options, create_session)
    return RelaySubscriber(lifetime)


__all__ = ["RelaySubscriber", "RelaySubscriptionHandlers", "TypedSubscriptionHandlers", "connect_relay_subscriber"]
