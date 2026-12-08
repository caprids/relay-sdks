"""Publish-capable MOQT session (moq-transport draft-22).

The publish-side sibling of the subscribe-only driver in ``session``.

Owns the protocol mechanics over an established transport: the SETUP exchange on paired
unidirectional control streams (§6.3), and the announce-and-serve ingest flow. The peer's
SUBSCRIBE_NAMESPACE solicitation is answered with REQUEST_OK and a NAMESPACE entry for each announced
namespace it covers (§9.15, §9.16), then the per-track SUBSCRIBEs the peer routes back are served
(answered with SUBSCRIBE_OK carrying a publisher-assigned track alias, §9.7) for as long as each
subscription's request stream stays open. A TRACK_STATUS for a registered track is answered as its SUBSCRIBE would
be, with TRACK_STATUS_OK and no subscription (§9.13); every other request is refused.

Flow choice: the publisher initiates no request streams at all. moq-relay 0.14.7 removed
PUBLISH-based ingest (every PUBLISH is answered with a request error), and it solicits namespaces
itself: one SUBSCRIBE_NAMESPACE per authorized prefix, sent immediately after SETUP. Announcing rides
the solicitation stream as NAMESPACE entries (suffix-relative, parameterless; the relay treats even
an empty parameter count as malformed); data flows only on aliases bound by our own SUBSCRIBE_OKs,
per subscription.

Teardown follows draft-22: every end of an Established subscription the publisher chooses resets
the subscription's still-open data streams, then writes PUBLISH_DONE (status, the number of data
streams opened for it, reason) and FINs the request stream (§6.4.2.2, §9.9). moq-relay 0.15.4 and
later require that PUBLISH_DONE, and treat a bare FIN as a failed request; 0.15.1 to 0.15.3 abort
the track on any byte after SUBSCRIBE_OK, PUBLISH_DONE included, so this core needs a relay at
0.15.4 or later for a clean end. An orderly ``close()`` holds the transport open, bounded, until
the peer closes its side of each ended request stream, which moq-relay does only after it has read
the PUBLISH_DONE and finished the track. The publisher sends no GOAWAY: 0.14.17 closes the session
on a client GOAWAY (code 17), 0.15.1 and later record it and keep the session. Aliases are the peer's
own request IDs, unique by construction: moq-relay 0.15.x closes the session (PROTOCOL_VIOLATION)
when one alias names two different tracks, and cancels the newer subscription when two live
subscriptions to one track share an alias.

Deliberately callback-shaped, mirroring the subscribe driver. Must be created inside a running
asyncio event loop.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from typing import TypeAlias

from ._tasks import observe, spawn
from .bytes import StreamReader, utf8_encode
from .control_messages import (
    MAX_CONTROL_MESSAGE_LENGTH,
    MESSAGE_TYPE,
    PUBLISH_DONE_STATUS,
    REQUEST_ERROR_CODE,
    SETUP_OPTION,
    STREAM_RESET_CODE,
    ControlMessage,
    ControlMessageFrame,
    Fetch,
    Goaway,
    KeyValuePair,
    Location,
    MessageParameters,
    MoqtProtocolId,
    Publish,
    PublishNamespace,
    RequestUpdate,
    Setup,
    Subscribe,
    SubscribeNamespace,
    SubscribeTracks,
    TrackNamespace,
    TrackStatus,
    compare_locations,
    decode_control_message,
    encode_namespace,
    encode_namespace_done,
    encode_publish_done,
    encode_request_error,
    encode_request_ok,
    encode_setup,
    encode_subscribe_ok,
    resolve_moqt_protocol,
)
from .errors import SESSION_ERROR, MoqtProtocolError, is_moqt_protocol_error
from .object_stream import STREAM_TYPE, is_subgroup_header_type
from .session import Closed, _call, _describe
from .transport import (
    BidirectionalStream,
    MoqtTransport,
    ReceiveStream,
    SendStream,
    is_session_error,
    transport_ended,
    wait_acknowledged,
)

# =============================================================================
# Driver types
# =============================================================================


@dataclass(frozen=True, slots=True, kw_only=True)
class AnnounceEnded:
    """What ``on_announce_ended`` receives when no solicitation stream carries an announced namespace any more.

    ``error`` is a :class:`MoqtProtocolError` whose ``__cause__`` is the stream failure, if any, that
    ended the last carrier.
    """

    namespace: TrackNamespace
    error: BaseException | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class TrackBinding:
    """A track's effective alias binding changed.

    The most recent live subscription wins the binding (a replaced one ends with PUBLISH_DONE
    ``TRACK_ENDED``, a clean end for that request, covering the peer's resubscribe races), and only
    while its Forward State permits data (``forward=0`` subscribes without authorizing it;
    REQUEST_UPDATE toggles it). ``None`` means no live forwarding subscription, so no data streams
    may be opened for the track.

    The two delivery timeouts are that subscription's values in milliseconds (draft-22 §5.2, §9.20.3,
    §9.20.4): SUBSCRIBE's parameters as updated by every REQUEST_UPDATE since, ``None`` where the
    subscriber never sent one, and always ``None`` without a binding. A REQUEST_UPDATE that changes
    either is reported as a binding with the same alias.
    """

    track_namespace: TrackNamespace
    track_name: str
    track_alias: int | None
    object_delivery_timeout: int | None = None
    subgroup_delivery_timeout: int | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class IncomingRequestUpdate:
    """REQUEST_UPDATE on an inbound request stream.

    ``request_id`` is the request being updated (the stream's SUBSCRIBE or SUBSCRIBE_NAMESPACE);
    ``update_request_id`` is the update's own, freshly consumed Request ID (§6.4.2.1).
    """

    request_id: int
    update_request_id: int
    parameters: MessageParameters


@dataclass(frozen=True, slots=True, kw_only=True)
class SubscribeFailed:
    """What ``on_subscribe_failed`` receives: the session could not build its SUBSCRIBE_OK.

    The peer was answered REQUEST_ERROR ``INTERNAL_ERROR`` instead. The track stays registered and the
    session stays up, but a cause that lies in the track (its properties) fails every subscription
    to it. ``error`` is the encoder's failure.
    """

    request_id: int
    track_namespace: TrackNamespace
    track_name: str
    error: BaseException


@dataclass(slots=True, kw_only=True)
class MoqtPublishSessionCallbacks:
    """Synchronous callbacks a publish session calls as its state changes. Every one is optional.

    A callback that raises is logged on the ``moq_core`` logger, and the session carries on.
    """

    on_ready: Callable[[list[KeyValuePair]], None] | None = None
    """The server's SETUP arrived; the session is fully established."""
    on_goaway: Callable[[Goaway], None] | None = None
    """GOAWAY (control stream or a request stream): stop initiating, migrate."""
    on_announced: Callable[[TrackNamespace], None] | None = None
    """An announced namespace first reached the wire on an accepted SUBSCRIBE_NAMESPACE solicitation.

    The peer can now route SUBSCRIBEs to it. NAMESPACE entries have no acknowledgement of their own;
    this is the strongest "announced" fact the transport draft offers. It runs once per namespace per
    ``announce()``.
    """
    on_announce_ended: Callable[[AnnounceEnded], None] | None = None
    """The last solicitation stream carrying an announced namespace ended while the session was still live.

    The peer rejected the announce (unauthorized suffix) or withdrew its namespace interest. Either
    way that namespace's ingest path is gone. It does not run for a namespace that ``withdraw()`` removed.
    """
    on_subscribe: Callable[[Subscribe], None] | None = None
    """The peer subscribed to a registered track (already answered SUBSCRIBE_OK)."""
    on_subscribe_end: Callable[[int], None] | None = None
    """A subscription ended (the peer's FIN or reset, or our PUBLISH_DONE); the argument is its request id."""
    on_subscribe_failed: Callable[[SubscribeFailed], None] | None = None
    """A SUBSCRIBE to a registered track could not be answered; see :class:`SubscribeFailed`."""
    on_track_binding: Callable[[TrackBinding], None] | None = None
    """A registered track's effective alias binding changed; see :class:`TrackBinding`."""
    on_request_update: Callable[[IncomingRequestUpdate], None] | None = None
    """The peer sent REQUEST_UPDATE on one of its requests; see :class:`IncomingRequestUpdate`."""
    on_closed: Callable[[Closed], None] | None = None
    """The session ended: transport closed, or a fatal protocol error.

    It is the last callback. From ``close()`` or ``destroy()`` until it runs, the session takes no new work and reports
    only ends (``on_subscribe_end``, an ``on_track_binding`` with no alias): SUBSCRIBE, TRACK_STATUS and
    SUBSCRIBE_NAMESPACE are refused with GOING_AWAY, and a GOAWAY, an update or an announce is not reported.
    """


DEFAULT_IMPLEMENTATION_NAME = "moq-core (Python) publisher"

CLOSE_FLUSH_TIMEOUT = 0.25
"""Seconds ``close()`` waits for the PUBLISH_DONE + FIN / NAMESPACE_DONE writes to drain.

After that the transport closes out from under them.
"""

CLOSE_END_ACK_TIMEOUT = 2.0
"""Seconds ``close()`` then waits for the peer to close each ended subscription's request stream.

A write reaching the wire does not mean the peer has read it: moq-relay reads PUBLISH_DONE, waits
for Stream Count data streams (or a 1 s grace when it cannot count them), finishes the track and
only then FINs its side. A transport closed before that aborts the track, which viewers see as
PUBLISH_DONE status 0 ``internal error``. The bound covers the relay's grace plus a round trip, so
a peer that never closes its side costs at most this much.
"""


MAX_TRACK_PROPERTIES_LENGTH = MAX_CONTROL_MESSAGE_LENGTH - 9 - 1
"""The largest encoded track property block every SUBSCRIBE_OK this session sends can carry.

The properties ride in SUBSCRIBE_OK, a control message whose length field is 16 bits (§9). The
rest of its body is the track alias, a varint of up to 9 bytes (it is the peer's request ID, so
it is unknown until a subscription arrives), and the count of message parameters, of which this
session sends none (1 byte). A longer block registers but can never answer a subscription.
"""


@dataclass(slots=True, kw_only=True)
class MoqtPublishSessionConfig:
    """How :func:`create_moqt_publish_session` sets up a publish session."""

    setup_options: Sequence[KeyValuePair] = ()
    """Extra Setup Options to send (an implementation identifier is added automatically)."""
    implementation_name: str = DEFAULT_IMPLEMENTATION_NAME
    """Identifies this implementation in SETUP (§9.1.5)."""
    peer_request_ids: set[int] | None = None
    """The peer's consumed Request IDs (§6.4.2.1). With ``None``, the session keeps a set of its own.

    Sessions that share one transport pass the same set, so an ID one of them consumed is a reuse to the
    other. :func:`moq_core.create_moqt_duplex_session` passes one.
    """
    callbacks: MoqtPublishSessionCallbacks = field(default_factory=MoqtPublishSessionCallbacks)
    serves_after_goaway: bool = False
    """Whether the application keeps this session serving after a GOAWAY, as a supervisor that moves to a new
    session make-before-break does. A namespace whose announce carrier ends after the GOAWAY is then still
    reported through ``on_announce_ended``: the session serves on, and the namespace is lost there. Default
    ``False``: after a GOAWAY the peer's streams ending is the orderly drain, and is not reported."""


@dataclass(frozen=True, slots=True, kw_only=True)
class RegisterTrackOptions:
    """The track :meth:`MoqtPublishSession.register_track` makes servable."""

    track_namespace: Sequence[str]
    track_name: str
    track_properties: Sequence[KeyValuePair] = ()
    """Track metadata is explicit; raw tracks have no implied timestamp unit."""


class RegisteredTrack:
    """One servable track.

    ``end()`` ends every live subscription (its data streams closed, then PUBLISH_DONE
    ``TRACK_ENDED`` and a FIN on its request stream) and refuses future SUBSCRIBEs and TRACK_STATUS
    requests with DOES_NOT_EXIST. ``abort()`` does the same with PUBLISH_DONE ``INTERNAL_ERROR``.
    Only the first of them applies.
    """

    __slots__ = ("_abort", "_end", "_object_published", "track_name")

    def __init__(
        self,
        track_name: str,
        end: Callable[[], None],
        object_published: Callable[[Location], None] | None = None,
        abort: Callable[[], None] | None = None,
    ) -> None:
        self.track_name = track_name
        self._end = end
        self._abort = abort if abort is not None else end
        self._object_published = object_published

    def end(self) -> None:
        """End every live subscription on the track and refuse later SUBSCRIBEs. Idempotent.

        Only the first end applies: ``end()`` after :meth:`abort` changes nothing.
        """
        self._end()

    def abort(self) -> None:
        """End the track because its publisher failed: as :meth:`end`, with PUBLISH_DONE ``INTERNAL_ERROR``.

        Every live subscription ends with ``INTERNAL_ERROR`` instead of ``TRACK_ENDED``, so a peer can
        tell a track that failed from one that completed. Later SUBSCRIBEs and TRACK_STATUS requests
        are refused with DOES_NOT_EXIST, as after ``end()``. Only the first end applies: ``abort()``
        after ``end()`` changes nothing.
        """
        self._abort()

    def object_published(self, location: Location) -> None:
        """Record that the object at ``location`` was handed to the transport.

        The session keeps the largest location recorded (group first, then object) and answers
        TRACK_STATUS with it as LARGEST_OBJECT (draft-22 §9.20.17); before the first record the
        answer has none. The session does not see the data streams' contents, so whoever writes them
        reports here. SUBSCRIBE_OK does not carry it.
        """
        if self._object_published is not None:
            self._object_published(location)


# =============================================================================
# Internal records
# =============================================================================


@dataclass(slots=True, kw_only=True)
class _SubscriberStream:
    """One inbound subscription's stream-side plumbing."""

    request_id: int
    track_alias: int
    writer: SendStream
    reader: StreamReader
    accepted: bool = False
    """SUBSCRIBE_OK reached the wire; only accepted subscriptions may carry the binding."""
    reported: bool = False
    """``on_subscribe`` fired; ``on_subscribe_end`` pairs on this, keeping counts balanced."""
    forwarding: bool = True
    """Forward State (SUBSCRIBE ``forward``, togglable via REQUEST_UPDATE); data flows only while true."""
    object_delivery_timeout: int | None = None
    """OBJECT_DELIVERY_TIMEOUT (§9.20.4) from SUBSCRIBE, as updated by REQUEST_UPDATE; ``None`` if never sent."""
    subgroup_delivery_timeout: int | None = None
    """SUBGROUP_DELIVERY_TIMEOUT (§9.20.3) from SUBSCRIBE, as updated by REQUEST_UPDATE; ``None`` if never sent."""
    finished: bool = False
    """The subscription is ending or over; no new data stream may open on its alias."""
    writer_closed: bool = False
    """The transport took our direction's FIN, after PUBLISH_DONE; it is never reset afterwards."""
    stream_count: int = 0
    """Data streams opened for this subscription: PUBLISH_DONE's Stream Count (§9.9)."""
    data_streams: set[_DataStream] = field(default_factory=set)
    """Data streams opened for this subscription that the caller has not closed yet."""
    opening: set[asyncio.Future[None]] = field(default_factory=set)
    """Data-stream opens in flight; PUBLISH_DONE waits for them to settle (§9.9)."""
    request_ended: asyncio.Future[None] = field(default_factory=lambda: asyncio.get_running_loop().create_future())
    """Settles once the peer's direction of the request stream ends (FIN or reset) or the session tears it down.

    ``close()`` waits on it, bounded, before closing the transport: the peer ends its side only
    after it has consumed our PUBLISH_DONE.
    """

    def settle_request(self) -> None:
        if not self.request_ended.done():
            self.request_ended.set_result(None)

    def reset_data_streams(self) -> None:
        for data_stream in list(self.data_streams):
            data_stream.abort(_DataStreamReset())

    def cancel(self) -> None:
        self.finished = True
        self.reset_data_streams()

        # A request stream whose PUBLISH_DONE and FIN were handed over is complete: resetting it now
        # (a send stream's abort resets until the FIN is acknowledged) would destroy that end.
        if not self.writer_closed:
            self.writer.abort()

        self.reader.cancel()
        self.settle_request()


class _DataStreamReset(Exception):
    """The reason handed to a data stream the session resets when its subscription ends.

    Transports read ``stream_error_code`` from it (§12.5 CANCELLED).
    """

    stream_error_code = STREAM_RESET_CODE.CANCELLED

    def __init__(self) -> None:
        super().__init__("the subscription ended")


class _DataStream:
    """A data stream as handed to the caller: it leaves its subscription's open set once closed or reset."""

    __slots__ = ("_stream", "_subscriber")

    def __init__(self, stream: SendStream, subscriber: _SubscriberStream) -> None:
        self._stream = stream
        self._subscriber = subscriber

    def _settle(self) -> None:
        self._subscriber.data_streams.discard(self)

    async def write(self, data: bytes) -> None:
        await self._stream.write(data)

    async def close(self) -> None:
        # The FIN is issued now as far as PUBLISH_DONE's ordering goes: it queues behind the
        # accepted writes on this stream, and no later write can join it.
        self._settle()
        await self._stream.close()

    def abort(self, reason: object = None) -> None:
        self._settle()
        self._stream.abort(reason)

    async def wait_acknowledged(self) -> None:
        await wait_acknowledged(self._stream)


_NamespaceKey: TypeAlias = tuple[str, ...]
"""A namespace as a dict key. A tuple of its fields keeps the fields apart whatever characters they hold."""

_TrackKey: TypeAlias = tuple[_NamespaceKey, str]
"""A track as a key: its namespace and its name."""


@dataclass(slots=True, kw_only=True)
class _TrackRecord:
    track_properties: list[KeyValuePair]
    namespace: _NamespaceKey
    track_name: str
    subscribers: list[_SubscriberStream] = field(default_factory=list)
    done: bool = False
    pending_ends: list[asyncio.Task[None]] = field(default_factory=list)
    """Subscription ends (PUBLISH_DONE + FIN) still in flight, from any end path (pruned as they settle).

    ``_end_track`` folds them into ``done_flushed``, which ``close()`` drains. An ended subscription
    is already ``finished``, and one whose peer closed its request stream has left ``subscribers``,
    so without this list its queued end would be skipped and discarded by the transport close,
    turning a clean end into an abrupt one.
    """
    done_flushed: asyncio.Task[None] | None = None
    """Settles when the ends queued by ``end()`` land."""
    largest_object: Location | None = None
    """The largest object location ``object_published`` recorded: TRACK_STATUS_OK's LARGEST_OBJECT."""


@dataclass(slots=True, kw_only=True)
class _NamespaceStream:
    """One accepted inbound SUBSCRIBE_NAMESPACE: the announce carrier."""

    prefix: TrackNamespace
    writer: SendStream
    announced: list[_NamespaceKey] = field(default_factory=list)
    """Suffixes announced on this stream (for NAMESPACE_DONE at withdrawal and close)."""


@dataclass(slots=True)
class _AnnounceRecord:
    """One namespace the session announces."""

    namespace: _NamespaceKey
    fired: bool = False
    """Whether ``on_announced`` has run for this announce."""


def _is_namespace_prefix(prefix: Sequence[str], namespace: Sequence[str]) -> bool:
    return len(prefix) <= len(namespace) and all(part == namespace[i] for i, part in enumerate(prefix))


async def _swallow(awaitable: Awaitable[object]) -> None:
    """Await a best-effort write, dropping its failure."""
    try:
        await awaitable
    except Exception:  # the peer is gone or the stream is already over
        pass


async def _refuse(writer: SendStream, reader: StreamReader, code: int, reason: str) -> None:
    """Answer a request with REQUEST_ERROR and close it both ways."""
    try:
        await writer.write(encode_request_error(code, reason))
        await writer.close()
    except Exception:  # peer cancelled
        pass

    reader.cancel()


# =============================================================================
# Session driver
# =============================================================================


class MoqtPublishSession:
    """The publish-side session driver. Create one with :func:`create_moqt_publish_session`."""

    def __init__(self, transport: MoqtTransport, config: MoqtPublishSessionConfig | None = None) -> None:
        self._transport = transport
        # The negotiated draft, which selects the parameter codec: the adapter's ``protocol_id``
        # (spec/transport-adapter.md TA-8), or the default for a transport that reports none.
        self._protocol: MoqtProtocolId = resolve_moqt_protocol(getattr(transport, "protocol_id", None))
        self._config = config or MoqtPublishSessionConfig()
        self._callbacks = self._config.callbacks

        self._tracks: dict[_TrackKey, _TrackRecord] = {}
        self._namespace_streams: list[_NamespaceStream] = []
        # Prefixes whose solicitation is mid-acceptance. Request handlers run concurrently and
        # registration happens only after the REQUEST_OK write settles, so an overlapping solicitation
        # racing that await must be refused off this reservation, not just off the registered set.
        self._pending_namespace_prefixes: list[TrackNamespace] = []
        # Every inbound request ID ever seen. Reuse closes the session with INVALID_REQUEST_ID (§6.4.2.1), and because
        # aliases ARE the peer's request IDs, a reused ID would hand two subscriptions the same alias
        # and make their subgroup streams indistinguishable: session-fatal, per the draft.
        self._peer_request_ids: set[int] = (
            self._config.peer_request_ids if self._config.peer_request_ids is not None else set()
        )
        self._announces: dict[_NamespaceKey, _AnnounceRecord] = {}
        """The namespaces to announce."""
        self._pending_withdrawals: set[asyncio.Task[None]] = set()
        """NAMESPACE_DONE writes that ``withdraw()`` started.

        An orderly close waits for them with its own retractions.
        """
        self._track_namespaces: set[_NamespaceKey] = set()
        """Namespaces with at least one registered track. A namespace's announce waits for its first track."""
        self._received_namespace_solicitation = False

        loop = asyncio.get_running_loop()
        self.ready: asyncio.Future[None] = loop.create_future()
        """Resolves when the server's SETUP has been received; fails if the session ends first."""
        observe(self.ready)

        self._control_writer: SendStream | None = None
        self._received_server_setup = False
        self._received_control_goaway = False
        self._received_goaway = False
        """Any GOAWAY (control or request stream): the peer is migrating."""
        self._closing = False
        self._close_error: BaseException | None = None
        self._destroyed = False
        self._end_acknowledgements: dict[asyncio.Task[None], tuple[_NamespaceKey, _SubscriberStream]] = {}
        """One task per subscription end still in flight, with its track's namespace and its subscription, which the
        end of the session cancels even after it has left its track: PUBLISH_DONE and FIN until the peer acknowledges
        them, or a cancelled subscription's FIN until the transport takes it."""
        self._incoming_streams: dict[StreamReader, SendStream | None] = {}
        """Every incoming stream still being read but the control stream, from its first read on, with the response
        direction the end of the session aborts: a request's until a subscription or a namespace carrier takes it
        over, and again once the carrier is over; None for a unidirectional stream."""

        spawn(self._start())

    @property
    def namespace_solicited(self) -> bool | None:
        """Whether a current solicitation covers an announced namespace.

        ``None`` before any solicitation is accepted or while nothing is announced. With several
        namespaces announced, use :meth:`is_solicited` for one of them.
        """
        if not self._announces or not self._received_namespace_solicitation:
            return None
        return any(self.is_solicited(namespace) for namespace in self._announces)

    def is_solicited(self, track_namespace: Sequence[str]) -> bool | None:
        """Whether a current solicitation covers ``track_namespace``; ``None`` before any solicitation is accepted."""
        if not self._received_namespace_solicitation:
            return None
        return any(_is_namespace_prefix(stream.prefix, track_namespace) for stream in self._namespace_streams)

    # ---------------------------------------------------------------------------
    # Session lifecycle
    # ---------------------------------------------------------------------------

    async def _start(self) -> None:
        spawn(self._accept_unidirectional_streams())
        spawn(self._accept_bidirectional_streams())
        spawn(self._watch_transport())

        try:
            control = await self._transport.create_unidirectional_stream()
            self._control_writer = control
            # A control stream MUST stay open for the session's lifetime (§6.3) — a peer stopping
            # it has ended the session, so fail now rather than on the next control write (which
            # never comes — the publisher writes only SETUP) or the transport's own closure. The
            # gap is long enough for a busy publisher to keep churning streams against a dead
            # session. On a transport that reports acknowledgement, ``wait_acknowledged`` settles
            # with the peer's STOP_SENDING/RESET the moment the stream is stopped, even when it is
            # idle (which the control stream always is after SETUP); on one that cannot, this is a
            # benign no-op (``_fatal`` no-ops once closing or destroyed).
            spawn(self._watch_control_stream(control))
            options = [
                KeyValuePair(SETUP_OPTION.MOQT_IMPLEMENTATION, utf8_encode(self._config.implementation_name)),
                *self._config.setup_options,
            ]
            await control.write(encode_setup(options))
        except Exception as error:  # any failure to open the control stream ends the session
            self._fatal(error)

    async def _watch_control_stream(self, control: SendStream) -> None:
        try:
            await wait_acknowledged(control)
        except Exception as error:  # a stop/reset of the control stream has ended the session (§6.3)
            # A session-end error (TA-23) or a stream failure from an already-ended transport is
            # the closure's doing, not a peer reset of the control stream — `_watch_transport`
            # reports it, and `_fatal` no-ops once closing/destroyed. Mirrors `_report_announce_loss`
            # (is_session_error / transport_ended): without this, the native transport fails the
            # stream ahead of `wait_closed` (UDP release), so `_fatal` wins the race and reports a
            # clean peer close as INTERNAL_ERROR.
            if is_session_error(error) or transport_ended(self._transport):
                return
            self._fatal(error)

    async def _watch_transport(self) -> None:
        try:
            await self._transport.wait_closed()
        except Exception as error:  # the transport's own failure ends the session
            self._handle_closed(error)
        else:
            self._handle_closed(None)

    def _fatal(self, error: BaseException) -> None:
        # Once an orderly close starts, late control-stream failures must not replace its
        # reason/code or interrupt the bounded FIN/retraction drain.
        if self._destroyed or self._closing:
            return

        close_code = error.code if isinstance(error, MoqtProtocolError) else SESSION_ERROR.INTERNAL_ERROR

        try:
            self._transport.close(close_code, _describe(error, "session error"))
        except Exception:  # transport already gone
            pass

        self._handle_closed(error)

    def _fatal_if_protocol_error(self, error: BaseException) -> None:
        if is_moqt_protocol_error(error):
            self._fatal(error)

    def _handle_closed(self, error: BaseException | None, *, expected: bool = False) -> None:
        if self._destroyed:
            return

        self._destroyed = True
        if error is None:
            error = self._close_error

        if not self._received_server_setup and not self.ready.done():
            self.ready.set_exception(
                error if error is not None else MoqtProtocolError("session closed before server SETUP")
            )

        for track in self._tracks.values():
            for subscriber in track.subscribers:
                subscriber.cancel()

        for _, subscriber in self._end_acknowledgements.values():
            subscriber.cancel()

        for reader in list(self._incoming_streams):
            self._drop_incoming(reader)

        self._tracks.clear()
        self._namespace_streams.clear()
        self._control_writer = None

        # Mirror the subscribe driver: a transport that drops before server SETUP is a session failure
        # even when the close itself was clean.
        close_error = error
        if close_error is None and not expected and not self._received_server_setup:
            close_error = MoqtProtocolError("session closed before server SETUP")

        _call(self._callbacks.on_closed, Closed(close_error))

    def close(self, close_code: int = SESSION_ERROR.NO_ERROR, reason: str = "") -> None:
        """Orderly stop.

        End every live subscription (PUBLISH_DONE ``TRACK_ENDED``, then FIN) and retract the announce
        (NAMESPACE_DONE), give those writes a bounded window to reach the wire (closing a WebTransport
        discards queued data), then give the peer a bounded window to close each ended subscription's
        request stream, which it does once it has consumed the PUBLISH_DONE, and close the transport.
        Returns immediately; the transport closes within :data:`CLOSE_FLUSH_TIMEOUT` plus
        :data:`CLOSE_END_ACK_TIMEOUT`, and sooner against a peer that answers promptly.

        Neither bound waits for acknowledgement, so the writes can still be in flight when the
        transport closes. A caller that has ended its tracks and must not close while their data
        streams or ends are unacknowledged waits first, for as long as it chooses, on
        :meth:`wait_ends_acknowledged` and on its data streams; the relay publisher does, for up to its
        largest write deadline.
        """
        self._close(close_code, reason)

    def _close(self, close_code: int, reason: str, error: BaseException | None = None) -> None:
        if self._destroyed or self._closing:
            return

        self._closing = True
        self._close_error = error
        spawn(self._drain_and_close(close_code, reason, error))

    async def _drain_and_close(self, close_code: int, reason: str, error: BaseException | None = None) -> None:
        # Orderly close: closing the transport discards queued data, so the subscription ends
        # (PUBLISH_DONE + FIN) and NAMESPACE_DONE retractions must be given a bounded window to land
        # first. A peer should observe every track ending cleanly, not an abrupt transport end. No
        # GOAWAY is sent (see the module doc).
        #
        # One loop beat before the last-resort sweep below: track owners tearing down in the same
        # turn get to end their tracks themselves.
        await asyncio.sleep(0)

        if self._destroyed:
            return

        for track in self._tracks.values():
            self._end_track(track)

        writes: set[asyncio.Future[None]] = set(self._pending_withdrawals)

        for track in self._tracks.values():
            if track.done_flushed is not None:
                writes.add(track.done_flushed)

            # An end started after the track's own end (none should, but a stray one must not be cut off).
            writes.update(track.pending_ends)

        for stream in self._namespace_streams:
            for suffix in stream.announced:
                writes.add(spawn(_swallow(stream.writer.write(encode_namespace_done(list(suffix))))))

            stream.announced = []

        if writes:
            await asyncio.wait(writes, timeout=CLOSE_FLUSH_TIMEOUT)

        if self._destroyed:
            return

        # The writes are on the wire, not yet read: a peer that has not consumed a PUBLISH_DONE when
        # the transport closes aborts the track instead of finishing it (moq-relay 0.15.4 and later
        # report that downstream as status 0). The peer closes its side of the request stream once it
        # has, so wait for that on every subscription still being served, bounded for a peer that
        # never does.
        request_ends = {
            subscriber.request_ended
            for track in self._tracks.values()
            for subscriber in track.subscribers
            if not subscriber.request_ended.done()
        }

        if request_ends:
            await asyncio.wait(request_ends, timeout=CLOSE_END_ACK_TIMEOUT)

        if self._destroyed:
            return

        try:
            self._transport.close(close_code, reason)
        except Exception:  # transport already gone
            pass

        self._handle_closed(error, expected=error is None)

    def destroy(self, error: BaseException | None = None) -> None:
        """Drain outgoing streams, preserving an optional local closure error."""
        self._close(SESSION_ERROR.NO_ERROR, "", error)

    def _drop_incoming(self, reader: StreamReader) -> None:
        """Stop reading an incoming stream still registered, and abort its response direction."""
        if reader not in self._incoming_streams:
            return

        response = self._incoming_streams.pop(reader)
        reader.cancel()
        if response is not None:
            response.abort()

    def _serving(self) -> bool:
        """Whether the session takes new work. Once closing it takes none and reports only ends."""
        return not self._destroyed and not self._closing

    def _report_goaway(self, goaway: Goaway) -> None:
        """The peer is migrating. A session already closing has nothing to move, so its application is not told."""
        self._received_goaway = True
        if self._serving():
            _call(self._callbacks.on_goaway, goaway)

    def _report_binding(self, track: _TrackRecord, subscriber: _SubscriberStream | None) -> None:
        """Report ``track``'s binding to ``subscriber``. An unbinding is an end, reported until ``on_closed``."""
        if self._destroyed or (subscriber is not None and not self._serving()):
            return

        _call(self._callbacks.on_track_binding, _binding_of(track, subscriber))

    # ---------------------------------------------------------------------------
    # Announcing and the track registry
    # ---------------------------------------------------------------------------

    def announce(self, track_namespace: Sequence[str]) -> None:
        """Announce a namespace on every matching solicitation, current and future.

        A session announces any number of namespaces. Announcing one already announced does nothing.
        The wire write also waits for the first :meth:`register_track` in that namespace, because an
        announce invites immediate SUBSCRIBEs and an empty registry would answer them with a terminal
        DOES_NOT_EXIST. The result arrives through ``on_announced`` or ``on_announce_ended``.
        """
        if self._destroyed or self._closing:
            return

        key = tuple(track_namespace)
        if key in self._announces:
            return

        record = _AnnounceRecord(key)
        self._announces[key] = record

        for stream in list(self._namespace_streams):
            self._announce_on(stream, record)

    def withdraw(self, track_namespace: Sequence[str]) -> None:
        """Stop announcing a namespace by sending NAMESPACE_DONE on every solicitation that carried it.

        Its tracks stay registered, and withdrawing does not touch their subscriptions, so end them first.
        Withdrawing a namespace that is not announced does nothing.
        """
        if self._destroyed or self._closing:
            return

        record = self._announces.pop(tuple(track_namespace), None)
        if record is None:
            return

        for stream in list(self._namespace_streams):
            suffix = self._suffix_on(stream, record.namespace)
            if suffix is None or suffix not in stream.announced:
                continue

            stream.announced.remove(suffix)
            withdrawal = spawn(self._write_or_drop(stream, encode_namespace_done(list(suffix))))
            self._pending_withdrawals.add(withdrawal)
            withdrawal.add_done_callback(self._pending_withdrawals.discard)

    @staticmethod
    def _suffix_on(stream: _NamespaceStream, namespace: _NamespaceKey) -> _NamespaceKey | None:
        """``namespace`` relative to the stream's solicited prefix; ``None`` when the prefix does not cover it."""
        if not _is_namespace_prefix(stream.prefix, namespace):
            return None
        return namespace[len(stream.prefix) :]

    def _reconcile_announce(self, stream: _NamespaceStream) -> None:
        """Write every announced namespace the solicitation covers onto it."""
        for record in list(self._announces.values()):
            self._announce_on(stream, record)

    def _announce_on(self, stream: _NamespaceStream, record: _AnnounceRecord) -> None:
        """Write one announced namespace onto a solicitation stream whose prefix covers it.

        Solicitations, ``announce()``, and each namespace's first ``register_track()`` arrive in any
        order (the relay's SUBSCRIBE_NAMESPACE races our post-SETUP setup), so all three paths funnel
        here. A namespace's announce waits until a track in it is registered. An announced namespace
        invites immediate SUBSCRIBEs, and answering one with DOES_NOT_EXIST is terminal on moq-lite-rs,
        so advertising an empty registry would permanently break the first viewer in the
        pre-registration window.
        """
        if record.namespace not in self._track_namespaces:
            return

        suffix = self._suffix_on(stream, record.namespace)
        if suffix is None or suffix in stream.announced:
            return

        stream.announced.append(suffix)

        async def write_entry() -> None:
            if not await self._write_or_drop(stream, encode_namespace(list(suffix))):
                return

            if not self._serving() or record.fired or self._announces.get(record.namespace) is not record:
                return

            record.fired = True
            _call(self._callbacks.on_announced, list(record.namespace))

        spawn(write_entry())

    async def _write_or_drop(self, stream: _NamespaceStream, entry: bytes) -> bool:
        """Write a NAMESPACE or NAMESPACE_DONE entry and return whether it was written. A failed write drops the
        carrier."""
        try:
            await stream.writer.write(entry)
        except Exception as error:  # the response half died alone
            self._drop_carrier(stream, error)
            return False

        return True

    def _drop_carrier(self, stream: _NamespaceStream, error: BaseException) -> None:
        """Drop a solicitation stream whose write failed, and report the namespaces it carried.

        The response half failed alone, with a reset the request half may never mirror. No future write
        can reach the peer, and the read loop may stay open forever. Deregistering the stream lets the
        peer's replacement solicitation start fresh instead of failing with PREFIX_OVERLAP against a
        stream that can carry nothing. If another path already removed it, that path reported the loss.
        """
        if stream not in self._namespace_streams:
            return

        self._namespace_streams.remove(stream)
        lost = self._carried_by(stream)
        stream.announced = []
        spawn(_swallow(stream.writer.close()))
        self._report_announce_loss(error, lost)

    def _carried_by(self, stream: _NamespaceStream) -> list[_AnnounceRecord]:
        """The announced namespaces a solicitation stream carries entries for."""
        return [
            record
            for record in self._announces.values()
            if self._suffix_on(stream, record.namespace) in stream.announced
        ]

    def _report_announce_loss(self, cause: BaseException | None, lost: list[_AnnounceRecord]) -> None:
        """Fire ``on_announce_ended`` for each of ``lost`` that no solicitation carries anymore.

        Shared by the read-loop cleanup and the response-write failure path; ``cause`` is the stream
        failure that ended the carrier. Silent while closing, destroyed, or migrating (a GOAWAY makes
        the peer's streams ending the orderly drain, unless the application keeps the session serving:
        ``serves_after_goaway``), and once the transport has ended: an ended
        transport fails every stream before the session learns of it, and that is connection loss,
        which ``_handle_closed`` reports, not a withdrawal. A ``source="session"`` failure (TA-23) or the
        transport's own flag decides, not which of the two wakes first. It does not report a namespace
        withdrawn meanwhile.
        """
        if self._announce_loss_silenced():
            return

        if is_session_error(cause) or transport_ended(self._transport):
            return

        for record in lost:
            # A handler may withdraw another namespace or end the session, so check each again before reporting it.
            if self._announce_loss_silenced() or not self._still_lost(record):
                continue

            error = MoqtProtocolError("the namespace solicitation carrying the announce ended")
            error.__cause__ = cause
            _call(self._callbacks.on_announce_ended, AnnounceEnded(namespace=list(record.namespace), error=error))

    def _announce_loss_silenced(self) -> bool:
        return self._destroyed or self._closing or (self._received_goaway and not self._config.serves_after_goaway)

    def _still_lost(self, record: _AnnounceRecord) -> bool:
        """Whether ``record`` is still announced and no solicitation carries it."""
        if self._announces.get(record.namespace) is not record:
            return False

        return not any(
            self._suffix_on(stream, record.namespace) in stream.announced for stream in self._namespace_streams
        )

    def register_track(self, options: RegisterTrackOptions) -> RegisteredTrack:
        """Register one servable track; the peer's SUBSCRIBEs are answered from this registry."""
        if self._destroyed or self._closing:
            # A closed session must not repopulate the registry: hand back an inert handle so late
            # callers still get the RegisteredTrack shape.
            return RegisteredTrack(options.track_name, lambda: None)

        namespace = tuple(options.track_namespace)
        track = _TrackRecord(
            track_properties=list(options.track_properties),
            namespace=namespace,
            track_name=options.track_name,
        )

        self._tracks[(namespace, options.track_name)] = track

        # The namespace's first registration may be what its deferred announce was waiting for.
        if namespace not in self._track_namespaces:
            self._track_namespaces.add(namespace)
            record = self._announces.get(namespace)

            if record is not None:
                for stream in list(self._namespace_streams):
                    self._announce_on(stream, record)

        def object_published(location: Location) -> None:
            if track.largest_object is None or compare_locations(location, track.largest_object) > 0:
                track.largest_object = Location(group=location.group, object=location.object)

        return RegisteredTrack(
            options.track_name,
            lambda: self._end_track(track),
            object_published,
            lambda: self._end_track(track, failed=True),
        )

    def _end_track(self, track: _TrackRecord, *, failed: bool = False) -> None:
        """End every live subscription with PUBLISH_DONE ``TRACK_ENDED`` and refuse future SUBSCRIBEs.

        A ``failed`` track ends them with ``INTERNAL_ERROR`` instead. The relay keeps only the status:
        it ends its own subscriptions with a reason of its own (``spec/relay-interop.md``).

        The aggregated write completion lands on ``track.done_flushed`` so ``close()`` can hold the
        transport open until the PUBLISH_DONEs and FINs reach the wire.
        """
        if track.done:
            return

        track.done = True
        had_reported = False
        status, reason = (
            (PUBLISH_DONE_STATUS.INTERNAL_ERROR, "internal error")
            if failed
            else (PUBLISH_DONE_STATUS.TRACK_ENDED, "track ended")
        )

        for subscriber in track.subscribers:
            if not subscriber.finished:
                self._end_subscription(track, subscriber, status, reason)

            # The local end is authoritative: report each live subscription ended NOW rather than
            # when the peer eventually closes its request direction. Otherwise the subscriber count
            # and the binding stay live (and publishers keep opening data streams) until the peer
            # notices the FIN. Clearing `reported` keeps the read loop's own end notification paired:
            # it fires on the same flag.
            if subscriber.reported:
                subscriber.reported = False
                had_reported = True

                if not self._destroyed:
                    _call(self._callbacks.on_subscribe_end, subscriber.request_id)

        if had_reported and not self._destroyed:
            _call(self._callbacks.on_track_binding, _binding_of(track, None))

        writes: list[asyncio.Task[None]] = list(track.pending_ends)

        async def flushed() -> None:
            if writes:
                await asyncio.wait(writes)

        track.done_flushed = spawn(flushed())

    def _end_subscription(
        self, track: _TrackRecord, subscriber: _SubscriberStream, status: int, reason: str, *, preceding: bytes = b""
    ) -> None:
        """End an Established subscription from the publisher side (§6.4.2.2, §9.9).

        Marks it finished at once, so no new data stream opens on its alias. Then, in order: wait for
        data-stream opens in flight, reset every data stream the caller has not closed (a caller that
        follows the binding has closed them already), write ``preceding`` (a REQUEST_ERROR answering
        a failed update) and PUBLISH_DONE with the subscription's Stream Count, and FIN. The task
        settles when the FIN lands or the stream fails, and stays in ``track.pending_ends`` until then,
        so ``close()`` drains it whichever path started it.
        """
        subscriber.finished = True

        async def end() -> None:
            if subscriber.opening:
                await asyncio.wait(set(subscriber.opening))

            subscriber.reset_data_streams()
            await subscriber.writer.write(preceding + encode_publish_done(status, subscriber.stream_count, reason))
            await subscriber.writer.close()
            subscriber.writer_closed = True

        ended = spawn(_swallow(end()))
        track.pending_ends.append(ended)

        def prune(_: asyncio.Future[None]) -> None:
            if ended in track.pending_ends:
                track.pending_ends.remove(ended)

        ended.add_done_callback(prune)

        async def acknowledged() -> None:
            await ended

            if subscriber.writer_closed:
                await wait_acknowledged(subscriber.writer)

        self._hold_end(spawn(_swallow(acknowledged())), track, subscriber)

    def _hold_end(self, ending: asyncio.Task[None], track: _TrackRecord, subscriber: _SubscriberStream) -> None:
        """Keep ``subscriber`` within reach of the end of the session until ``ending`` settles."""
        self._end_acknowledgements[ending] = (track.namespace, subscriber)
        ending.add_done_callback(lambda done: self._end_acknowledgements.pop(done, None))

    async def wait_ends_acknowledged(self, track_namespace: Sequence[str] | None = None) -> None:
        """Return once the peer acknowledged every subscription end queued so far: its PUBLISH_DONE and FIN.

        With ``track_namespace``, it waits only for the ends of that namespace's tracks. An end that
        failed, or whose stream was reset, counts as done. On a transport that does not report
        acknowledgement, an end counts once its FIN was written. Never raises; the caller bounds the wait.
        """
        namespace = None if track_namespace is None else tuple(track_namespace)
        ends = {
            ending
            for ending, (ended_namespace, _) in self._end_acknowledgements.items()
            if namespace is None or ended_namespace == namespace
        }

        if ends:
            await asyncio.wait(ends)

    def _live_subscription(self, track_alias: int) -> _SubscriberStream | None:
        for track in self._tracks.values():
            for subscriber in track.subscribers:
                if subscriber.track_alias == track_alias and subscriber.accepted and not subscriber.finished:
                    return subscriber

        return None

    async def open_uni_stream(self, track_alias: int) -> SendStream:
        """Open a unidirectional data stream for the live subscription bound to ``track_alias``.

        The stream counts toward that subscription's PUBLISH_DONE Stream Count, and a stream still
        open when the subscription ends is reset before PUBLISH_DONE is written (§9.9). Raises
        ``RuntimeError`` once the session is closing, when no live subscription holds the alias, and
        when the subscription ends while the stream is opening (the stream is reset first).
        """
        # Refuse rather than touch the transport once the session is going away: encoders keep
        # producing frames for a beat after a peer kills the session.
        if self._destroyed or self._closing:
            raise RuntimeError("moq publish session: closed")

        subscriber = self._live_subscription(track_alias)
        if subscriber is None:
            raise RuntimeError(f"moq publish session: no live subscription for track alias {track_alias}")

        opening: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        subscriber.opening.add(opening)

        try:
            stream = await self._transport.create_unidirectional_stream()

            if subscriber.finished:
                # The subscription ended while this stream was opening. Its PUBLISH_DONE waits on
                # `opening`, so the reset lands before it and the stream is not counted.
                stream.abort(_DataStreamReset())
                raise RuntimeError(f"moq publish session: the subscription for track alias {track_alias} ended")

            data_stream = _DataStream(stream, subscriber)
            subscriber.data_streams.add(data_stream)
            subscriber.stream_count += 1
            return data_stream
        finally:
            subscriber.opening.discard(opening)
            opening.set_result(None)

    # ---------------------------------------------------------------------------
    # Incoming unidirectional streams (control, padding)
    # ---------------------------------------------------------------------------

    async def _accept_unidirectional_streams(self) -> None:
        try:
            async for stream in self._transport.incoming_unidirectional_streams():
                spawn(self._handle_unidirectional_stream(stream), on_error=self._fatal_if_protocol_error)
        except Exception:  # transport went away; `wait_closed` handles the surfacing
            pass

    async def _handle_unidirectional_stream(self, stream: ReceiveStream) -> None:
        reader = StreamReader(stream)
        if self._destroyed:
            reader.cancel()
            return

        self._incoming_streams[reader] = None

        try:
            stream_type = await reader.read_varint()
        except BaseException:
            self._drop_incoming(reader)
            raise
        finally:
            self._incoming_streams.pop(reader, None)

        if stream_type == STREAM_TYPE.SETUP:
            await self._run_control_stream(reader)
            return

        if stream_type == STREAM_TYPE.PADDING:
            reader.cancel()
            return

        reader.cancel()

        if is_subgroup_header_type(stream_type) or stream_type == STREAM_TYPE.FETCH_HEADER:
            raise MoqtProtocolError("publish session received a data stream")

        raise MoqtProtocolError(f"unknown unidirectional stream type 0x{stream_type:x}")

    async def _read_control_frame(self, reader: StreamReader, message_type: int) -> ControlMessage:
        """Read one control-message frame using the pull-based stream reader."""
        high = await reader.read_uint8()
        low = await reader.read_uint8()
        body = await reader.read_bytes((high << 8) | low)
        return decode_control_message(ControlMessageFrame(message_type, body), self._protocol)

    async def _run_control_stream(self, reader: StreamReader) -> None:
        # The stream-type varint (0x2F00) doubles as the first message's type.
        setup = await self._read_control_frame(reader, MESSAGE_TYPE.SETUP)
        if not isinstance(setup, Setup):
            raise MoqtProtocolError("control stream did not begin with SETUP")

        if self._received_server_setup:
            raise MoqtProtocolError("received a second control stream")

        self._received_server_setup = True
        if not self.ready.done():
            self.ready.set_result(None)
        if self._serving():
            _call(self._callbacks.on_ready, setup.options)

        while not await reader.at_end():
            message_type = await reader.read_varint()
            message = await self._read_control_frame(reader, message_type)
            if not isinstance(message, Goaway):
                raise MoqtProtocolError(f"unexpected {message.kind} on the control stream")

            if self._received_control_goaway:
                raise MoqtProtocolError("received more than one GOAWAY on the control stream")

            self._received_control_goaway = True
            self._report_goaway(message)

        # A closed control stream ends the session (§6.3).
        if not self._destroyed:
            self._fatal(MoqtProtocolError("peer closed its control stream"))

    # ---------------------------------------------------------------------------
    # Incoming bidirectional streams (peer-initiated requests)
    # ---------------------------------------------------------------------------

    async def _accept_bidirectional_streams(self) -> None:
        try:
            async for stream in self._transport.incoming_bidirectional_streams():
                spawn(self._handle_incoming_request(stream), on_error=self._fatal_if_protocol_error)
        except Exception:  # transport went away
            pass

    async def _handle_incoming_request(self, stream: BidirectionalStream) -> None:
        reader = StreamReader(stream.readable)
        if self._destroyed:
            reader.cancel()
            stream.writable.abort()
            return

        self._incoming_streams[reader] = stream.writable

        try:
            await self._serve_request(stream, reader)
        except BaseException:
            # A protocol error closes the session only once this task is over, so its teardown cannot reach the stream.
            self._drop_incoming(reader)
            raise
        finally:
            self._incoming_streams.pop(reader, None)

    async def _serve_request(self, stream: BidirectionalStream, reader: StreamReader) -> None:
        message_type = await reader.read_varint()
        message = await self._read_control_frame(reader, message_type)

        # Reserve the request ID for EVERY request-initiating kind: the uniqueness invariant is
        # session-wide, so an ID burned on a rejected PUBLISH or FETCH must not be reusable by a later
        # SUBSCRIBE (whose alias it would become).
        if isinstance(
            message, Subscribe | SubscribeNamespace | SubscribeTracks | Publish | PublishNamespace | TrackStatus | Fetch
        ):
            self._claim_peer_request_id(message.request_id)

        if isinstance(message, Subscribe):
            await self._handle_incoming_subscribe(stream, reader, message)
            return

        if isinstance(message, SubscribeNamespace):
            await self._handle_subscribe_namespace(stream, reader, message)
            return

        if isinstance(message, TrackStatus):
            await self._handle_track_status(stream, reader, message)
            return

        # Everything else: this endpoint only serves its own published tracks.
        if isinstance(message, Publish):
            error_code: int = REQUEST_ERROR_CODE.UNINTERESTED
        else:
            error_code = REQUEST_ERROR_CODE.NOT_SUPPORTED

        try:
            await stream.writable.write(encode_request_error(error_code, "publish-only endpoint"))
            await stream.writable.close()
        except Exception:  # peer cancelled; nothing to clean up
            pass

        reader.cancel()

    def _claim_peer_request_id(self, request_id: int) -> None:
        """Request IDs are consumed once per session (§6.4.2.1); a reused or wrong-parity one is session-fatal.

        Every request-initiating message consumes one, and since draft-20 gave it an id of its own,
        so does REQUEST_UPDATE. This endpoint is always the client, so the peer's ids are odd; a
        reused id or an even one closes the session with INVALID_REQUEST_ID.
        """
        if request_id % 2 != 1:
            raise MoqtProtocolError(f"peer sent even request id {request_id}", SESSION_ERROR.INVALID_REQUEST_ID)

        if request_id in self._peer_request_ids:
            raise MoqtProtocolError(f"peer reused request id {request_id}", SESSION_ERROR.INVALID_REQUEST_ID)

        self._peer_request_ids.add(request_id)

    async def _handle_subscribe_namespace(
        self, stream: BidirectionalStream, reader: StreamReader, subscribe_namespace: SubscribeNamespace
    ) -> None:
        """A peer's namespace solicitation: the announce carrier.

        Accepted with REQUEST_OK, then held open for the session's lifetime: NAMESPACE /
        NAMESPACE_DONE entries for every announced namespace under the prefix ride this stream. A
        clean requester-side FIN is half-closure, not withdrawal (§6.4.2.2); only a reset (or a rejected
        update, §9.5.1) ends the carrier, and its loss while the announce is live means the peer
        refused or withdrew the ingest path.
        """
        writer = stream.writable
        prefix = subscribe_namespace.track_namespace_prefix

        # A carrier accepted now would miss the drain's NAMESPACE_DONE retractions.
        if not self._serving():
            await _refuse(writer, reader, REQUEST_ERROR_CODE.GOING_AWAY, "the session is closing")
            return

        # §9.17: a solicitation overlapping an established one (either prefix containing the other)
        # is refused with PREFIX_OVERLAP. Announcing on both would hand the peer duplicate namespace
        # state with inconsistent withdrawals.
        overlaps = any(
            _is_namespace_prefix(existing.prefix, prefix) or _is_namespace_prefix(prefix, existing.prefix)
            for existing in self._namespace_streams
        ) or any(
            _is_namespace_prefix(pending, prefix) or _is_namespace_prefix(prefix, pending)
            for pending in self._pending_namespace_prefixes
        )

        if overlaps:
            try:
                await writer.write(
                    encode_request_error(REQUEST_ERROR_CODE.PREFIX_OVERLAP, "overlapping namespace prefix")
                )
                await writer.close()
            except Exception:  # peer cancelled
                pass

            reader.cancel()
            return

        # Reserve the prefix across the acceptance write; the registration below happens in the same
        # turn as the release, so a racing overlapping solicitation always sees one or the other.
        self._pending_namespace_prefixes.append(prefix)
        accepted = False

        try:
            await writer.write(encode_request_ok(None, self._protocol))
            accepted = True
        except Exception:  # peer cancelled before the acceptance landed
            pass
        finally:
            self._pending_namespace_prefixes.remove(prefix)

        if not accepted:
            reader.cancel()
            return

        # The close began during the write: the accepted solicitation ends empty, with nothing announced on it.
        if not self._serving():
            await _swallow(writer.close())
            reader.cancel()
            return

        # The carrier's NAMESPACE_DONE retractions are written by the drain, and an abort would discard them.
        self._incoming_streams[reader] = None
        record = _NamespaceStream(prefix=prefix, writer=writer)
        self._received_namespace_solicitation = True
        self._namespace_streams.append(record)
        self._reconcile_announce(record)

        # Hold the stream. The known peers write nothing further on it.
        failed_update = False
        cause: BaseException | None = None

        try:
            while not await reader.at_end():
                message_type = await reader.read_varint()
                message = await self._read_control_frame(reader, message_type)

                if isinstance(message, Goaway):
                    self._report_goaway(message)
                elif isinstance(message, RequestUpdate):
                    self._claim_peer_request_id(message.request_id)
                    # Namespace subscriptions may legally be updated (§9.5). v1 applies none of it (a
                    # prefix change would re-base every entry), so per §9.5.1 the update is answered
                    # with an error and the request stream closes below: never session-fatal (only the
                    # reused Request ID above is).
                    if self._serving():
                        _call(
                            self._callbacks.on_request_update,
                            IncomingRequestUpdate(
                                request_id=subscribe_namespace.request_id,
                                update_request_id=message.request_id,
                                parameters=message.parameters,
                            ),
                        )
                    failed_update = True
                    break
                else:
                    raise MoqtProtocolError(f"unexpected {message.kind} on an incoming subscribe-namespace stream")

            if not failed_update:
                # A clean requester-side FIN is NOT a cancellation (§6.4.2.2: the peer merely commits to
                # sending no updates): the response side keeps carrying NAMESPACE entries until a
                # reset or the transport ends, so the carrier stays registered and open.
                return
        except MoqtProtocolError:
            # A protocol violation is session-fatal; _handle_closed sweeps the carrier state with
            # everything else.
            raise
        except Exception as error:  # reset: the peer withdrew the namespace subscription
            cause = error

        # Withdrawal (reset) or a failed update: the carrier is over.
        if record in self._namespace_streams:
            self._namespace_streams.remove(record)

        lost = self._carried_by(record)
        record.announced = []
        if lost:
            self._report_announce_loss(cause, lost)

        # No longer a carrier, the stream is the end of the session's to reset until the transport takes its FIN.
        reader.cancel()
        if self._destroyed:
            writer.abort()
            return

        self._incoming_streams[reader] = writer
        if failed_update:
            await _swallow(
                writer.write(encode_request_error(REQUEST_ERROR_CODE.NOT_SUPPORTED, "namespace update not supported"))
            )
        await _swallow(writer.close())

    async def _handle_track_status(
        self, stream: BidirectionalStream, reader: StreamReader, request: TrackStatus
    ) -> None:
        """TRACK_STATUS (draft-22 §9.13, the same on draft-20): answered as the SUBSCRIBE for the track would be.

        No subscription state is created and no objects are sent. A registered, live track gets
        TRACK_STATUS_OK (a REQUEST_OK) with LARGEST_OBJECT once an object has been published and the
        track properties SUBSCRIBE_OK carries; any other track gets the REQUEST_ERROR a SUBSCRIBE would.
        Either way the response direction FINs and nothing more is read: the request takes no
        REQUEST_UPDATE and gets no PUBLISH_DONE. No callback fires and the binding is untouched.

        moq-relay from moq-dev #5991 asks a publisher for a track's status before subscribing on
        behalf of a relay that has no subscription, and fails the downstream request on a refusal, so
        answering it is what lets a track cross two relays there.
        """
        track = self._tracks.get((tuple(request.track_namespace), request.track_name))
        writer = stream.writable

        if not self._serving():
            await _refuse(writer, reader, REQUEST_ERROR_CODE.GOING_AWAY, "the session is closing")
            return

        if track is None or track.done:
            await _refuse(writer, reader, REQUEST_ERROR_CODE.DOES_NOT_EXIST, "unknown track")
            return

        try:
            track_status_ok = encode_request_ok(
                MessageParameters(largest_object=track.largest_object),
                self._protocol,
                track_properties=track.track_properties,
            )
        except Exception:  # the answer overflows its frame; the peer did nothing wrong
            await _refuse(writer, reader, REQUEST_ERROR_CODE.INTERNAL_ERROR, "could not encode TRACK_STATUS_OK")
            return

        try:
            await writer.write(track_status_ok)
            await writer.close()
        except Exception:  # peer cancelled; nothing to clean up
            pass

        reader.cancel()

    async def _handle_incoming_subscribe(
        self, stream: BidirectionalStream, reader: StreamReader, subscribe: Subscribe
    ) -> None:
        track = self._tracks.get((tuple(subscribe.track_namespace), subscribe.track_name))
        writer = stream.writable

        if not self._serving():
            await _refuse(writer, reader, REQUEST_ERROR_CODE.GOING_AWAY, "the session is closing")
            return

        if track is None or track.done:
            await _refuse(writer, reader, REQUEST_ERROR_CODE.DOES_NOT_EXIST, "unknown track")
            return

        # The peer's request IDs are session-unique, so they double as the track alias: binding one
        # alias to two live request IDs is a session-fatal Duplicate on moq-lite-rs.
        track_alias = subscribe.request_id

        # Encoded before the write's guard: only a failed write is the peer cancelling. A response
        # this side cannot build (the properties overflow the message, say) is refused promptly, so
        # the peer is not left waiting on a request that never gets an answer.
        try:
            subscribe_ok = encode_subscribe_ok(track_alias, MessageParameters(), track.track_properties, self._protocol)
        except Exception as error:  # the encoder refused the response; the peer did nothing wrong
            await _refuse(writer, reader, REQUEST_ERROR_CODE.INTERNAL_ERROR, "could not encode SUBSCRIBE_OK")

            if self._serving():
                _call(
                    self._callbacks.on_subscribe_failed,
                    SubscribeFailed(
                        request_id=subscribe.request_id,
                        track_namespace=list(track.namespace),
                        track_name=track.track_name,
                        error=error,
                    ),
                )
            return

        subscriber = _SubscriberStream(
            request_id=subscribe.request_id,
            track_alias=track_alias,
            writer=writer,
            reader=reader,
            # Forward State defaults to 1; `forward=0` subscribes without authorizing data until a
            # REQUEST_UPDATE flips it.
            forwarding=subscribe.parameters.forward != 0,
            object_delivery_timeout=subscribe.parameters.object_delivery_timeout,
            subgroup_delivery_timeout=subscribe.parameters.subgroup_delivery_timeout,
        )

        track.subscribers.append(subscriber)
        # Ending the session cancels the subscriber, which spares a request stream whose FIN was handed over.
        self._incoming_streams[reader] = None

        try:
            await writer.write(subscribe_ok)
            subscriber.accepted = True
        except Exception:  # peer cancelled before the response landed
            track.subscribers = [s for s in track.subscribers if s is not subscriber]
            reader.cancel()
            subscriber.settle_request()
            return

        # Overlapping same-track subscriptions settle their SUBSCRIBE_OK writes independently, so a
        # newer subscription may have replaced this one (marking it finished) while this acceptance
        # was still in flight. A stale completion must not steal the binding back onto an alias whose
        # stream is already ending, and a subscription that was never live is never reported
        # (`on_subscribe_end` pairs on the same flag, keeping subscriber counts balanced).
        if not subscriber.finished and self._serving():
            subscriber.reported = True
            _call(self._callbacks.on_subscribe, subscribe)

            # The newest subscription wins the binding, and every live PREDECESSOR (arrival order: a
            # successor may accept before an older backpressured write settles, and must not be swept
            # by it) ends cleanly (FIN) so the peer's bookkeeping resolves. One live subscription per
            # track is a deliberate v1 constraint: the spec permits concurrent same-track
            # subscriptions, but serving them means writing every group once per alias, and the known
            # peers (moq-lite-rs relays) hold at most one upstream subscription per track and fan out
            # on their side; the sweep also covers their resubscribe races.
            for other in track.subscribers[: track.subscribers.index(subscriber)]:
                if other.finished:
                    continue

                # No status names a replacement. TRACK_ENDED is the one the relay finishes a track
                # on (anything else aborts it), and the newer subscription carries the track on.
                self._end_subscription(
                    track, other, PUBLISH_DONE_STATUS.TRACK_ENDED, "superseded by a newer subscription"
                )

            self._report_binding(track, subscriber if subscriber.forwarding else None)

        # Keep serving the request stream: REQUEST_UPDATEs arrive here.
        try:
            while not await reader.at_end():
                message_type = await reader.read_varint()
                message = await self._read_control_frame(reader, message_type)

                if isinstance(message, RequestUpdate):
                    self._claim_peer_request_id(message.request_id)
                    parameters = message.parameters
                    unsupported = _unsupported_update_fields(parameters)

                    # Forward State toggles ride REQUEST_UPDATE; the binding must follow so data stops
                    # (or starts) with the subscription's authorization. The delivery timeouts ride it
                    # too (§5.2), and the publisher applies the new values to groups it opens afterwards.
                    # Newest-wins keeps this subscriber the track's only live one, so its state IS the
                    # binding.
                    rebind = False

                    if parameters.forward is not None:
                        subscriber.forwarding = parameters.forward != 0
                        rebind = True

                    if parameters.object_delivery_timeout is not None:
                        subscriber.object_delivery_timeout = parameters.object_delivery_timeout
                        rebind = True

                    if parameters.subgroup_delivery_timeout is not None:
                        subscriber.subgroup_delivery_timeout = parameters.subgroup_delivery_timeout
                        rebind = True

                    if rebind and not subscriber.finished and subscriber.accepted:
                        self._report_binding(track, subscriber if subscriber.forwarding else None)

                    if self._serving():
                        _call(
                            self._callbacks.on_request_update,
                            IncomingRequestUpdate(
                                request_id=subscribe.request_id,
                                update_request_id=message.request_id,
                                parameters=parameters,
                            ),
                        )

                    if not subscriber.finished:
                        if unsupported:
                            # Acknowledging an update we did not apply would leave the peer serving
                            # stale expectations (a filter or range it believes is in effect). Forward
                            # State and the delivery timeouts are applied above and priority is advisory
                            # (the known relays discard ours too); anything else ends this request
                            # honestly: the update's REQUEST_ERROR, then PUBLISH_DONE UPDATE_FAILED
                            # (§9.5.1).
                            self._end_subscription(
                                track,
                                subscriber,
                                PUBLISH_DONE_STATUS.UPDATE_FAILED,
                                "unsupported subscription update",
                                preceding=encode_request_error(
                                    REQUEST_ERROR_CODE.NOT_SUPPORTED, "unsupported subscription update"
                                ),
                            )

                            if subscriber.reported:
                                subscriber.reported = False
                                _call(self._callbacks.on_subscribe_end, subscribe.request_id)
                                self._emit_binding(track)
                        else:
                            # The subscribe driver treats REQUEST_OK as the update's completion
                            # (`on_update_ok`). Strictly reactive: a peer that never sends
                            # REQUEST_UPDATE (moq-relay 0.15.8 writes nothing after SUBSCRIBE until
                            # it cancels) never sees a trailing byte.
                            spawn(_swallow(writer.write(encode_request_ok(None, self._protocol))))
                elif isinstance(message, Goaway):
                    self._report_goaway(message)
                else:
                    raise MoqtProtocolError(f"unexpected {message.kind} on an incoming subscribe stream")
            # The peer FINed its direction while the subscription was still ours to end. moq-relay
            # (0.15.8 `cancel_subscribe`) pairs that FIN with STOP_SENDING (a cancellation, so the
            # write below fails harmlessly); a peer that only half-closes still gets the PUBLISH_DONE
            # §6.4.2.2 requires before our FIN. No status names this, so it reports the publisher's own
            # limitation.
            if not subscriber.finished:
                self._end_subscription(
                    track, subscriber, PUBLISH_DONE_STATUS.INTERNAL_ERROR, "subscriber closed its request stream"
                )
        except MoqtProtocolError:
            raise
        except Exception:  # reset: the subscriber cancelled (§6.4.2.3); ordinary end-of-request
            # A cancelled subscription gets no PUBLISH_DONE, and its open data streams are reset
            # (§3.1.2).
            subscriber.reset_data_streams()
        finally:
            already_ending = subscriber.finished
            subscriber.finished = True
            track.subscribers = [s for s in track.subscribers if s is not subscriber]
            subscriber.settle_request()

            if not already_ending:
                # The subscription is over both ways, mirror of the namespace stream's cleanup: an
                # unclosed response direction would leak a half-open stream per cancelled request
                # until the transport closes. An already-aborted writer fails harmlessly. A
                # subscription this side ended closes its writer after PUBLISH_DONE instead.
                self._hold_end(spawn(_swallow(writer.close())), track, subscriber)

            if not self._destroyed and subscriber.reported:
                _call(self._callbacks.on_subscribe_end, subscribe.request_id)
                # Only accepted, forwarding subscriptions may carry the binding: one whose SUBSCRIBE_OK
                # is still in flight could yet fail (its removal would strand the binding on an alias
                # the peer never registered), and one with Forward State 0 forbids data. When a
                # pending one accepts, it emits its own binding.
                self._emit_binding(track)

    def _emit_binding(self, track: _TrackRecord) -> None:
        live = [s for s in track.subscribers if not s.finished and s.accepted and s.forwarding]
        self._report_binding(track, live[-1] if live else None)


def _binding_of(track: _TrackRecord, subscriber: _SubscriberStream | None) -> TrackBinding:
    """The track's binding to ``subscriber``, or no binding."""
    if subscriber is None:
        return TrackBinding(track_namespace=list(track.namespace), track_name=track.track_name, track_alias=None)

    return TrackBinding(
        track_namespace=list(track.namespace),
        track_name=track.track_name,
        track_alias=subscriber.track_alias,
        object_delivery_timeout=subscriber.object_delivery_timeout,
        subgroup_delivery_timeout=subscriber.subgroup_delivery_timeout,
    )


def _unsupported_update_fields(parameters: MessageParameters) -> list[str]:
    """Parameter names set on a REQUEST_UPDATE that the publish driver does not apply.

    Everything but FORWARD and the two delivery timeouts (applied), SUBSCRIBER_PRIORITY (advisory) and
    FILL_PARAMETERS. A fill asks for one fill fetch stream and changes nothing about the subscription
    (§3.4.1). This driver reports no Largest Object, so every fill range is empty and none opens (§3.4).
    """
    ignored = {
        "fill_parameters",
        "forward",
        "object_delivery_timeout",
        "subgroup_delivery_timeout",
        "subscriber_priority",
    }
    return [
        name
        for name in MessageParameters.__dataclass_fields__
        if name not in ignored and getattr(parameters, name) is not None
    ]


def create_moqt_publish_session(
    transport: MoqtTransport, config: MoqtPublishSessionConfig | None = None
) -> MoqtPublishSession:
    """Create a publish-capable MOQT session driver over an established transport. Requires a running event loop.

    Example::

        session = create_moqt_publish_session(transport)
        await session.ready
        session.announce(["live", "abc123"])
        track = session.register_track(RegisterTrackOptions(track_namespace=["live", "abc123"], track_name="video"))
    """
    return MoqtPublishSession(transport, config)


__all__ = [
    "CLOSE_END_ACK_TIMEOUT",
    "CLOSE_FLUSH_TIMEOUT",
    "DEFAULT_IMPLEMENTATION_NAME",
    "MAX_TRACK_PROPERTIES_LENGTH",
    "AnnounceEnded",
    "IncomingRequestUpdate",
    "MoqtPublishSession",
    "MoqtPublishSessionCallbacks",
    "MoqtPublishSessionConfig",
    "RegisterTrackOptions",
    "RegisteredTrack",
    "SubscribeFailed",
    "TrackBinding",
    "create_moqt_publish_session",
]
