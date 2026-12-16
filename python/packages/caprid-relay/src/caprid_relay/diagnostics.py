"""Client diagnostics (``spec/behavior.md``, "Client diagnostics"): a recorder that holds what a client saw, published
on two tracks of a publication of the client's own while something subscribes, and followed from elsewhere.

By convention a client publishes them at ``<account>/diag/<app>/<group>/<client>``, which its token grants beside its
media. ``diag.events`` carries events, each with a sequence number; ``diag.stats`` carries a snapshot of every stats
section once a second. :func:`publish_cmcd` adds a third track, ``diag.cmcd``: CMCD v2 records, one per remote media
track, derived from the same recorder. Every client can report, whether it publishes media or only plays it. The root
package does not export this module, as ``@caprid/relay`` keeps it in the ``@caprid/relay/diagnostics`` subpath. The
wire is the TypeScript SDK's, field for field, so one collector reads both::

    from caprid_relay import connect_supervised_relay
    from caprid_relay.diagnostics import DiagnosticsApp, create_diagnostics, publish_diagnostics

    diagnostics = create_diagnostics(app=DiagnosticsApp("huddle", build))
    relay = await connect_supervised_relay(get_token=get_token)
    publication = publish_diagnostics(diagnostics, relay.publish(("diag", "huddle", room, pid)))
    diagnostics.event("app.joined", {"participant": pid})

Durations in the API are seconds, as everywhere in this SDK; on the wire they stay milliseconds (``t``, ``ms``,
``rttMs``), and every field name is the TypeScript SDK's.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import logging
import math
import platform
import secrets
import sys
import time
from collections import deque
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from importlib import metadata
from typing import Any, NamedTuple, NotRequired, Protocol, TypeAlias, TypedDict

from moq_core import KeyValuePair, MessageParameters, MoqtObject

from ._cmcd import CmcdEventType, CmcdRecord, CmcdTrack, CmcdValue, publish_cmcd
from ._validation import DEFAULT_PUBLISHER_PRIORITY, MAX_DEFAULT_PUBLISHER_PRIORITY, Namespace
from ._write_slot import OBJECT_DELIVERY_TIMEOUT, _observe
from .connect_session import validate_timeout
from .media import FrameWriter, _StandaloneFrameWriter
from .payload import read_json
from .supervised_subscriber import WantHandlers

_log = logging.getLogger("caprid_relay")

DiagnosticEvent: TypeAlias = dict[str, Any]
"""One thing a client saw: ``t`` (wall clock, milliseconds since the epoch), ``seq`` (the recorder's sequence number,
from 0), ``kind`` (SDK kinds are plain words, an application's start with ``app.``), ``source`` (the scope that
recorded it; absent for the recorder itself), and its own fields: ids and counters, never names or media. Treat it as
read-only: the recorder holds the same dictionary."""


class _DiagnosticsTracks(NamedTuple):
    events: str
    """Events, as :class:`DiagnosticsEventsObject` objects."""
    stats: str
    """Stats snapshots, as :class:`DiagnosticsStatsObject` objects."""
    cmcd: str
    """CMCD v2 records, each object an MSF Event Timeline array of :class:`CmcdRecord` objects."""


DIAGNOSTICS_TRACKS = _DiagnosticsTracks(events="diag.events", stats="diag.stats", cmcd="diag.cmcd")
"""The track names: ``DIAGNOSTICS_TRACKS.events`` (``diag.events``), ``DIAGNOSTICS_TRACKS.stats`` (``diag.stats``) and,
when :func:`publish_cmcd` publishes it, ``DIAGNOSTICS_TRACKS.cmcd`` (``diag.cmcd``)."""


class DiagnosticsEventsObject(TypedDict):
    """One ``diag.events`` object: events of one recorder, live or (``backlog``) replayed from what it held."""

    instance: str
    backlog: NotRequired[bool]
    events: list[DiagnosticEvent]


class DiagnosticsStatsObject(TypedDict):
    """One ``diag.stats`` object: one recorder's sections at one moment (``t``, milliseconds since the epoch)."""

    instance: str
    t: int
    stats: dict[str, Any]


@dataclass(frozen=True, slots=True)
class DiagnosticsApp:
    """The application a recorder runs in, for its ``start`` event, so a follower knows which build a client ran."""

    name: str
    """The application's name, such as ``huddle``. Non-empty."""
    build: str | None = None
    """Its build: a commit, a release, whatever the application keeps."""


_DEFAULT_KEEP = 600.0
_DEFAULT_KEEP_EVENTS = 5_000
_BASE36 = "0123456789abcdefghijklmnopqrstuvwxyz"


def _now_ms() -> int:
    """Wall-clock milliseconds since the epoch, as JavaScript's ``Date.now()``."""
    return time.time_ns() // 1_000_000


def _sdk_version() -> str:
    try:
        return metadata.version("caprid-relay")
    except metadata.PackageNotFoundError:
        return "unknown"


def _random_id() -> str:
    """Twelve random base-36 characters, as the TypeScript recorder's."""
    return "".join(_BASE36[byte % 36] for byte in secrets.token_bytes(12))


class _Recorder:
    """The state every scope of one recorder shares."""

    __slots__ = ("held", "instance", "keep_events", "keep_ms", "listeners", "next", "sections", "start")

    def __init__(self, keep_ms: float, keep_events: int) -> None:
        self.instance = _random_id()
        self.keep_ms = keep_ms
        self.keep_events = keep_events
        self.held: deque[DiagnosticEvent] = deque()
        self.listeners: list[Callable[[DiagnosticEvent], object]] = []
        self.sections: dict[str, Callable[[], object]] = {}
        self.next = 0
        # The `start` event: held apart from the others and never dropped, so a follower who comes late still gets it.
        self.start: DiagnosticEvent | None = None


class Diagnostics:
    """A recorder of events and stats sections, or a scope of one. Create one with :func:`create_diagnostics`; the SDK
    pieces that take a ``diagnostics`` option report into whichever they are given."""

    __slots__ = ("_recorder", "_source")

    def __init__(self, recorder: _Recorder, source: str | None) -> None:
        self._recorder = recorder
        self._source = source

    @property
    def instance(self) -> str:
        """A random id for this recorder, twelve base-36 characters. A follower tells two recorders, or a restarted
        client, apart by it."""
        return self._recorder.instance

    def event(self, kind: str, fields: Mapping[str, object] | None = None) -> DiagnosticEvent:
        """Record an event and tell the listeners. ``kind`` is a non-empty string; ``fields`` are copied, except
        ``t``, ``seq`` and ``kind``, which the recorder sets, and in a scope ``source``. Keep them to ids and counters:
        they leave the client. Returns the event."""
        if not isinstance(kind, str):
            raise TypeError("kind must be a non-empty string")
        if not kind:
            raise ValueError("kind must be a non-empty string")
        if fields is None:
            fields = {}
        if not isinstance(fields, Mapping):
            raise TypeError("fields must be a mapping")
        recorder = self._recorder
        event: DiagnosticEvent = {"t": _now_ms(), "seq": recorder.next, "kind": kind}
        recorder.next += 1
        for name, value in fields.items():
            if name not in ("t", "seq", "kind"):
                event[name] = value
        if self._source is not None:
            event["source"] = self._source
        held = recorder.held
        if recorder.start is None and kind == "start" and self._source is None:
            recorder.start = event
        else:
            held.append(event)
        cutoff = event["t"] - recorder.keep_ms
        drop = max(0, len(held) - recorder.keep_events)
        while drop < len(held) and held[drop]["t"] < cutoff:
            drop += 1
        for _ in range(drop):
            held.popleft()
        for listener in list(recorder.listeners):
            try:
                listener(event)
            except Exception:
                # The application's listener failed and has no caller to report to.
                _log.exception("A diagnostics listener raised; the recorder carries on")
        return event

    def events(self, seq: int = 0) -> list[DiagnosticEvent]:
        """The events still held whose sequence number is at least ``seq``, oldest first: the ``start`` event, which
        is held for the recorder's life, then the rest. Also what an application can send its own server when the
        client never connects."""
        if isinstance(seq, bool) or not isinstance(seq, int | float) or (isinstance(seq, float) and math.isnan(seq)):
            raise TypeError("seq must be a number")
        recorder = self._recorder
        rest = [event for event in recorder.held if event["seq"] >= seq]
        start = recorder.start
        return [start, *rest] if start is not None and start["seq"] >= seq else rest

    def listen(self, listener: Callable[[DiagnosticEvent], object]) -> Callable[[], None]:
        """Call ``listener`` with each event as it is recorded, synchronously. One that raises is logged and the
        recorder carries on. Returns the function that stops it."""
        if not callable(listener):
            raise TypeError("listener must be callable")
        listeners = self._recorder.listeners

        # Its own wrapper, so the same function listened twice is two listeners, each stopped on its own.
        def own(event: DiagnosticEvent) -> object:
            return listener(event)

        listeners.append(own)

        def stop() -> None:
            if own in listeners:
                listeners.remove(own)

        return stop

    def section(self, name: str, read: Callable[[], object]) -> Callable[[], None]:
        """Add a stats section: ``read`` is called for every snapshot and returns something JSON can encode, usually
        counters. In a scope the name is prefixed with the scope's and a dot. A section of the same name is replaced.
        Returns the function that removes this one."""
        if not isinstance(name, str):
            raise TypeError("section name must be a non-empty string")
        if not name:
            raise ValueError("section name must be a non-empty string")
        if not callable(read):
            raise TypeError("read must be callable")
        full = name if self._source is None else f"{self._source}.{name}"
        sections = self._recorder.sections
        sections[full] = read

        def remove() -> None:
            if sections.get(full) is read:
                del sections[full]

        return remove

    def snapshot(self) -> dict[str, Any]:
        """Every section's value now, by name, the whole recorder's from any scope. A section whose ``read`` raises
        reads ``{"error": message}``."""
        out: dict[str, Any] = {}
        for name, read in list(self._recorder.sections.items()):
            try:
                out[name] = read()
            except Exception as error:
                out[name] = {"error": str(error)}
        return out

    def scope(self, name: str) -> Diagnostics:
        """The same recorder under a name: its events carry ``source`` (a scope of a scope joins the names with ``/``)
        and its section names start with it. Give each link, reader or writer its own, such as ``scope("roster")`` or
        ``scope("p2/audio")``."""
        if not isinstance(name, str):
            raise TypeError("scope name must be a non-empty string")
        if not name:
            raise ValueError("scope name must be a non-empty string")
        return Diagnostics(self._recorder, name if self._source is None else f"{self._source}/{name}")


def create_diagnostics(
    *,
    keep: float = _DEFAULT_KEEP,
    keep_events: int = _DEFAULT_KEEP_EVENTS,
    app: DiagnosticsApp | None = None,
) -> Diagnostics:
    """Record what a client sees, for :func:`publish_diagnostics`. Pass it to the SDK pieces that report into it, and
    add your own events and sections::

        diagnostics = create_diagnostics()
        diagnostics.event("app.joined", {"participant": pid})
        diagnostics.section("app.video", lambda: {"layer": layer, "freezes": freezes})

    ``keep`` is how long an event is held for a subscriber that arrives later, in seconds (default 10 minutes), and
    ``keep_events`` the most held (default 5,000), oldest dropped first. The recorder records a ``start`` event at
    once, with sequence number 0, and holds it for its life: the SDK's version (``sdk``), ``app`` and ``build`` from
    ``app``, and the runtime: ``python`` (its version), ``implementation`` (such as ``CPython``) and ``platform``.
    """
    if isinstance(keep, bool) or not isinstance(keep, int | float):
        raise TypeError("keep must be a positive number of seconds")
    # Any finite number, as in TypeScript. The comparison refuses NaN, infinity and an int too large for a float, which
    # math.isfinite would raise OverflowError on and the recorder could not subtract from a float time.
    if not 0 < keep <= sys.float_info.max:
        raise ValueError("keep must be a positive number of seconds")
    if isinstance(keep_events, bool) or not isinstance(keep_events, int):
        raise TypeError("keep_events must be a positive integer")
    if keep_events < 1:
        raise ValueError("keep_events must be a positive integer")
    if app is not None:
        if not isinstance(app, DiagnosticsApp):
            raise TypeError("app must be a DiagnosticsApp")
        if not isinstance(app.name, str):
            raise TypeError("app.name must be a non-empty string")
        if not app.name:
            raise ValueError("app.name must be a non-empty string")
        if app.build is not None and not isinstance(app.build, str):
            raise TypeError("app.build must be a string")
    recorder = Diagnostics(_Recorder(keep * 1000, keep_events), None)
    recorder.event("start", _start_fields(app))
    return recorder


def _start_fields(app: DiagnosticsApp | None) -> dict[str, object]:
    """The ``start`` event's fields: the SDK's version, the app's name and build, and what the runtime is.

    The TypeScript recorder names a browser by its client hints or user agent and Node by its version; this one names
    the interpreter. There is no ``webTransport`` field: this SDK has no WebTransport client (ADR 0004).
    """
    fields: dict[str, object] = {"sdk": _sdk_version()}
    if app is not None:
        fields["app"] = app.name
        if app.build is not None:
            fields["build"] = app.build
    fields["python"] = platform.python_version()
    fields["implementation"] = platform.python_implementation()
    fields["platform"] = platform.platform(terse=True)
    return fields


class DiagnosticsPublisher(Protocol):
    """What :func:`publish_diagnostics` registers its tracks on: a ``RelayPublisher``, a ``SupervisedPublisher``, a
    ``RelayPublication``, or a root published on a ``SupervisedRelay`` (the ``SupervisedPublication`` that
    ``relay.publish(root)`` returns)."""

    def register_track(self, track: str, *, track_properties: Sequence[KeyValuePair] | None = None) -> Any:
        """Register a track on the publisher's broadcast, as ``RelayPublisher.register_track`` does."""
        ...


@dataclass(frozen=True, slots=True)
class _Frame:
    """One diagnostics object as the frame writer sees it: a keyframe of its own group, with the time it was made."""

    payload: bytes
    t: int = 0
    key: bool = True
    properties: Sequence[KeyValuePair] = ()
    discontinuity: bool = False


# Default Publisher Priorities of the two tracks: in draft-jennings-moq-metrics-03's 128 to 240 for metrics, behind
# every media default (audio 16, presence 32, video 96) and the relay's own 128, and events ahead of stats, which are
# superseded each interval.
_EVENTS_PRIORITY = 224
_STATS_PRIORITY = 240
# Events per object when replaying what the recorder holds, and the most objects a replay takes: past 6,400 events
# held, each object carries more, so a replay always fits the events writer's backlog with room for live events.
_BACKLOG_CHUNK = 200
_BACKLOG_OBJECTS = 32
# The TypeScript SDK's largest timer, in milliseconds; the stats track's delivery timeout never exceeds it.
_MAX_TIMEOUT_MS = 2_147_483_647
_NOT_ENCODABLE = "not encodable as JSON"


class DiagnosticsPublication:
    """Diagnostics tracks being published. Returned by :func:`publish_diagnostics` and :func:`publish_cmcd`."""

    __slots__ = ("_close", "_closing")

    def __init__(self, close: Callable[[], Awaitable[None]]) -> None:
        self._close = close
        self._closing: asyncio.Future[None] | None = None

    async def close(self) -> None:
        """Stop publishing and close the tracks. Idempotent."""
        if self._closing is None:
            self._closing = asyncio.ensure_future(self._close())
        await asyncio.shield(self._closing)


def publish_diagnostics(
    diagnostics: Diagnostics,
    publisher: DiagnosticsPublisher,
    *,
    stats_interval: float = 1.0,
    events_priority: int = _EVENTS_PRIORITY,
    stats_priority: int = _STATS_PRIORITY,
) -> DiagnosticsPublication:
    """Publish a recorder on ``diag.events`` and ``diag.stats`` of the publisher's broadcast. Call it with an event
    loop running.

    Nothing is sent while the relay has no subscription to a track. Each time the relay subscribes to ``diag.events``,
    everything the recorder holds goes first, marked ``backlog``, in objects of 200 events (more each past 6,400, so a
    replay is at most 32 objects), then each event as it is recorded; a follower drops sequence numbers it has seen.
    Right after the relay replaces its subscription a few live events can still arrive ahead of the replay, so a
    follower that needs them in order sorts by ``seq``. A snapshot goes on ``diag.stats`` every ``stats_interval``
    seconds while it has demand; one the transport has not taken within two intervals is dropped, because the next
    one supersedes it. ``events_priority`` and ``stats_priority`` are the tracks' Default Publisher Priority (0x0E),
    integers from 0 to 255, by default 224 and 240: behind every media track, so diagnostics never hold media up on a
    congested uplink. An event or a section JSON cannot encode is sent as ``{"error": "not encodable as JSON"}`` in
    its place. Track names are unique per publisher connection, so publish one recorder per publisher (on a
    ``SupervisedRelay``, per published root)::

        publication = publish_diagnostics(diagnostics, relay.publish(("diag", "huddle", room, pid)))
        ...
        await publication.close()
    """
    if not isinstance(diagnostics, Diagnostics):
        raise TypeError("diagnostics must come from create_diagnostics")
    validate_timeout("stats_interval", stats_interval)
    events_priority = _priority(events_priority, "events_priority")
    stats_priority = _priority(stats_priority, "stats_priority")
    loop = asyncio.get_running_loop()
    # Events carry no delivery timeout: one is not superseded, and a lost one is gone until the next replay. A
    # snapshot the transport has not taken within two intervals is dropped, because the next one replaces it.
    stats_timeout_ms = min(max(1, round(2 * stats_interval * 1000)), _MAX_TIMEOUT_MS)
    events_track = publisher.register_track(
        DIAGNOSTICS_TRACKS.events,
        track_properties=[KeyValuePair(DEFAULT_PUBLISHER_PRIORITY, events_priority)],
    )
    stats_track = publisher.register_track(
        DIAGNOSTICS_TRACKS.stats,
        track_properties=[
            KeyValuePair(DEFAULT_PUBLISHER_PRIORITY, stats_priority),
            KeyValuePair(OBJECT_DELIVERY_TIMEOUT, stats_timeout_ms),
        ],
    )
    events: FrameWriter[_Frame] = _StandaloneFrameWriter(events_track, max_backlog=64)
    # The track's delivery timeout counts from when the writer serves a snapshot; one that waited behind another is
    # judged by its own age too, and only the newest waits.
    stats: FrameWriter[_Frame] = _StandaloneFrameWriter(
        stats_track,
        max_backlog=1,
        stale=lambda frame: _now_ms() - frame.t > stats_timeout_ms,
    )
    instance = diagnostics.instance
    closed = False
    # Live events go out only once the relay's current subscription has had the replay, so a follower gets the held
    # history first; an event recorded meanwhile is held, so the replay carries it.
    live = False
    sending: set[asyncio.Task[object]] = set()

    def send(writer: FrameWriter[_Frame], frame: _Frame) -> None:
        # Served in call order; the writer reports what became of the object, and a closed writer's refusal only
        # means publishing has stopped.
        task = loop.create_task(writer.write(frame))
        sending.add(task)
        task.add_done_callback(sending.discard)
        _observe(task)

    def events_frame(body: DiagnosticsEventsObject) -> _Frame:
        return _Frame(_encode_body(body))

    def on_event(event: DiagnosticEvent) -> None:
        if not closed and live and events_track.has_demand:
            send(events, events_frame({"instance": instance, "events": [event]}))

    unlisten = diagnostics.listen(on_event)
    changes = events_track.demand_changes()

    async def watch() -> None:
        nonlocal live
        # The current state first, then a repeated `True` for each new or replacement relay subscription.
        async for demanded in changes:
            live = False
            if not demanded or closed:
                continue
            held = diagnostics.events()
            chunk = max(_BACKLOG_CHUNK, math.ceil(len(held) / _BACKLOG_OBJECTS))
            for start in range(0, len(held), chunk):
                send(
                    events, events_frame({"instance": instance, "backlog": True, "events": held[start : start + chunk]})
                )
            live = True

    async def snapshots() -> None:
        while True:
            await asyncio.sleep(stats_interval)
            if closed or not stats_track.has_demand:
                continue
            t = _now_ms()
            body: DiagnosticsStatsObject = {"instance": instance, "t": t, "stats": diagnostics.snapshot()}
            send(stats, _Frame(_encode_body(body), t))

    watching = loop.create_task(watch())
    _observe(watching)
    ticking = loop.create_task(snapshots())
    _observe(ticking)

    async def close() -> None:
        nonlocal closed
        closed = True
        ticking.cancel()
        unlisten()
        watching.cancel()
        await asyncio.wait([watching, ticking])
        aclose = getattr(changes, "aclose", None)
        if aclose is not None:
            with contextlib.suppress(Exception):
                await aclose()
        await asyncio.gather(events.close(), stats.close())
        for track in (events_track, stats_track):
            closing = track.close()
            if inspect.isawaitable(closing):
                await closing

    return DiagnosticsPublication(close)


@dataclass(slots=True, kw_only=True)
class FollowDiagnosticsHandlers:
    """What :func:`follow_diagnostics` delivers. Like a want's handlers, they must be synchronous."""

    on_events: Callable[[list[DiagnosticEvent], str, bool], None] | None = None
    """Events not delivered before, in the order they arrived, with the recorder's ``instance`` and whether they came
    from a replay (``backlog``)."""
    on_stats: Callable[[DiagnosticsStatsObject], None] | None = None
    """One stats snapshot."""
    on_cmcd: Callable[[list[CmcdRecord]], None] | None = None
    """One ``diag.cmcd`` object's CMCD records, oldest first: one, or a batch. Given this handler, ``diag.cmcd`` is
    wanted too; without it, it is not, since a client publishes it only with :func:`publish_cmcd`."""
    on_error: Callable[[BaseException], None] | None = None
    """A want's failure that it does not retry, as ``WantHandlers.on_error``. Objects that do not parse are skipped."""


class _Wanting(Protocol):
    def want(
        self,
        key: str,
        namespace: Namespace,
        track: str,
        handlers: WantHandlers | None = None,
        *,
        parameters: MessageParameters | None = None,
        generations: bool = False,
    ) -> None: ...

    def unwant(self, key: str) -> None: ...


# Sequence numbers remembered per recorder before the oldest half is forgotten.
_SEEN_LIMIT = 4 * _DEFAULT_KEEP_EVENTS
_MAX_SAFE_INTEGER = 2**53 - 1


def follow_diagnostics(
    subscriber: _Wanting,
    namespace: Namespace,
    handlers: FollowDiagnosticsHandlers,
    *,
    generations: bool = False,
    key: str | None = None,
    events_parameters: MessageParameters | None = None,
) -> Callable[[], None]:
    """Follow a client's diagnostics with a ``SupervisedSubscriber`` or a ``SupervisedRelay``: want its ``diag.events``
    and ``diag.stats`` under ``namespace`` (with ``generations``, the newest generation under a supervised publisher's
    root), and ``diag.cmcd`` when ``handlers.on_cmcd`` is given, deliver each recorder's events once (a replay repeats
    sequence numbers already delivered), and skip objects that are not valid JSON of their track's shape. ``key``
    prefixes the want keys, ``<key>/diag.events``, ``<key>/diag.stats`` and with ``on_cmcd`` ``<key>/diag.cmcd``, by
    default the namespace joined by ``/``. ``events_parameters`` go on the ``diag.events`` subscription, such as a
    location filter that asks the relay for the groups it still holds: a follower that subscribes while another
    already does gets no replay from the client. Returns the function that unwants them::

        unfollow = follow_diagnostics(subscriber, root, FollowDiagnosticsHandlers(on_events=log), generations=True)
    """
    if not isinstance(handlers, FollowDiagnosticsHandlers):
        raise TypeError("handlers must be FollowDiagnosticsHandlers")
    if isinstance(namespace, str) or not isinstance(namespace, Sequence):
        raise TypeError("namespace must be a sequence of strings")
    if key is None:
        key = "/".join(namespace)
    if not isinstance(key, str):
        raise TypeError("key must be a string")
    seen: dict[str, set[int]] = {}

    def fresh(instance: str, events: list[DiagnosticEvent]) -> list[DiagnosticEvent]:
        done = seen.setdefault(instance, set())
        out = []
        for event in events:
            seq = int(event["seq"])
            if seq not in done:
                done.add(seq)
                out.append(event)
        if len(done) > _SEEN_LIMIT:
            seen[instance] = set(sorted(done)[-_SEEN_LIMIT // 2 :])
        return out

    def on_events_object(obj: MoqtObject) -> None:
        body = _parse(obj, _is_events_object)
        if body is None:
            return
        events = fresh(body["instance"], body["events"])
        if events and handlers.on_events is not None:
            handlers.on_events(events, body["instance"], body.get("backlog") is True)

    def on_stats_object(obj: MoqtObject) -> None:
        body = _parse(obj, _is_stats_object)
        if body is not None and handlers.on_stats is not None:
            handlers.on_stats(body)

    def on_error(error: BaseException) -> None:
        if handlers.on_error is not None:
            handlers.on_error(error)

    events_key = f"{key}/{DIAGNOSTICS_TRACKS.events}"
    stats_key = f"{key}/{DIAGNOSTICS_TRACKS.stats}"
    subscriber.want(
        events_key,
        namespace,
        DIAGNOSTICS_TRACKS.events,
        WantHandlers(on_object=on_events_object, on_error=on_error),
        parameters=events_parameters,
        generations=generations,
    )
    subscriber.want(
        stats_key,
        namespace,
        DIAGNOSTICS_TRACKS.stats,
        WantHandlers(on_object=on_stats_object, on_error=on_error),
        generations=generations,
    )

    cmcd_key = None
    if handlers.on_cmcd is not None:
        on_cmcd = handlers.on_cmcd

        def on_cmcd_object(obj: MoqtObject) -> None:
            records = _parse(obj, _is_cmcd_records)
            if records:
                on_cmcd(records)

        cmcd_key = f"{key}/{DIAGNOSTICS_TRACKS.cmcd}"
        subscriber.want(
            cmcd_key,
            namespace,
            DIAGNOSTICS_TRACKS.cmcd,
            WantHandlers(on_object=on_cmcd_object, on_error=on_error),
            generations=generations,
        )

    def unfollow() -> None:
        subscriber.unwant(events_key)
        subscriber.unwant(stats_key)
        if cmcd_key is not None:
            subscriber.unwant(cmcd_key)

    return unfollow


def _priority(value: object, name: str) -> int:
    """A Default Publisher Priority option: an integer from 0 to 255."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an integer")
    if not 0 <= value <= MAX_DEFAULT_PUBLISHER_PRIORITY:
        raise ValueError(f"{name} must be an integer from 0 to {MAX_DEFAULT_PUBLISHER_PRIORITY}")
    return value


def _plain(value: object, seen: set[int]) -> object:
    """``value`` as JSON.stringify would see it: a float that is not finite becomes ``None`` (``null``). A cycle
    raises ``ValueError``; a value of no JSON type is left for ``json.dumps`` to refuse."""
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, dict | list | tuple):
        if id(value) in seen:
            raise ValueError("Circular reference")
        seen.add(id(value))
        try:
            if isinstance(value, dict):
                return {name: _plain(item, seen) for name, item in value.items()}
            return [_plain(item, seen) for item in value]
        finally:
            seen.discard(id(value))
    return value


def _json(value: object) -> bytes:
    text = json.dumps(_plain(value, set()), ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    return text.encode("utf-8")


def _encodes(value: object) -> bool:
    try:
        _json(value)
    except (TypeError, ValueError, RecursionError):
        return False
    return True


def _encode_body(body: DiagnosticsEventsObject | DiagnosticsStatsObject) -> bytes:
    """Encode an object as JSON. An event or a section that JSON cannot encode is replaced by ``{"error"}`` in its
    place, the event keeping ``t``, ``seq``, ``kind`` and ``source``, so one bad value costs itself and not the object,
    the replay or the publishing."""
    try:
        return _json(body)
    except (TypeError, ValueError, RecursionError):
        pass
    events: list[DiagnosticEvent] | None = body.get("events")
    if events is not None:
        replaced = []
        for event in events:
            if _encodes(event):
                replaced.append(event)
                continue
            # Only what encodes: an application can give the root recorder a `source` of any type.
            kept = {
                name: event[name] for name in ("t", "seq", "kind", "source") if name in event and _encodes(event[name])
            }
            replaced.append({**kept, "error": _NOT_ENCODABLE})
        return _json({**body, "events": replaced})
    stats: dict[str, Any] = body.get("stats", {})
    return _json(
        {
            **body,
            "stats": {name: value if _encodes(value) else {"error": _NOT_ENCODABLE} for name, value in stats.items()},
        }
    )


def _parse(obj: MoqtObject, valid: Callable[[object], bool]) -> Any:
    try:
        value = read_json(obj)
    except (ValueError, UnicodeDecodeError, RecursionError):
        return None
    return value if valid(value) else None


def _is_number(value: object) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool)


def _is_safe_integer(value: object) -> bool:
    """JavaScript's ``Number.isSafeInteger``: JSON's ``1.0`` is one too."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        return False
    if isinstance(value, float) and not value.is_integer():
        return False
    return abs(value) <= _MAX_SAFE_INTEGER


def _is_events_object(value: object) -> bool:
    if not isinstance(value, dict):
        return False
    events = value.get("events")
    return (
        isinstance(value.get("instance"), str)
        and isinstance(events, list)
        and all(
            isinstance(event, dict)
            and _is_safe_integer(event.get("seq"))
            and isinstance(event.get("kind"), str)
            and _is_number(event.get("t"))
            for event in events
        )
    )


def _is_stats_object(value: object) -> bool:
    return (
        isinstance(value, dict)
        and isinstance(value.get("instance"), str)
        and _is_number(value.get("t"))
        and isinstance(value.get("stats"), dict)
    )


def _is_cmcd_records(value: object) -> bool:
    """An MSF Event Timeline array of CMCD records: each with a numeric ``T`` and a ``data`` object whose ``v`` is 2."""
    return isinstance(value, list) and all(
        isinstance(record, dict)
        and _is_number(record.get("T"))
        and isinstance(record.get("data"), dict)
        and _is_number(record["data"].get("v"))
        and record["data"]["v"] == 2
        for record in value
    )


__all__ = [
    "DIAGNOSTICS_TRACKS",
    "CmcdEventType",
    "CmcdRecord",
    "CmcdTrack",
    "CmcdValue",
    "DiagnosticEvent",
    "Diagnostics",
    "DiagnosticsApp",
    "DiagnosticsEventsObject",
    "DiagnosticsPublication",
    "DiagnosticsPublisher",
    "DiagnosticsStatsObject",
    "FollowDiagnosticsHandlers",
    "create_diagnostics",
    "follow_diagnostics",
    "publish_cmcd",
    "publish_diagnostics",
]
