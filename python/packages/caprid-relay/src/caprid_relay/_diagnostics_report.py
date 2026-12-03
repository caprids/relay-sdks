"""Internal: what the SDK's own pieces report into a ``diagnostics`` option (``spec/behavior.md``, "Client
diagnostics").

Kept apart from the recorder and the publishing, so a supervisor importing it pulls in no frame writer. The
counterpart of ``ts/src/diagnostics-report.ts``: the same events, sections, field names, thresholds and rules.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import inspect
import math
import re
import time
from collections import deque
from collections.abc import Callable, Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal
from urllib.parse import urlsplit

from moq_core import KeyValuePair, MoqtObject, PublishDone, SubgroupEnd, SubgroupReset, SubscribeOk

from .cancellation import CancellationToken
from .errors import RelayError

if TYPE_CHECKING:
    from ._supervision import SupervisedStatus
    from .diagnostics import Diagnostics
    from .supervised_subscriber import RestartReason, WantSwitchedInfo


def monotonic_ms() -> float:
    """Milliseconds on a monotonic clock, as ``performance.now()``."""
    return time.monotonic() * 1000


def js_round(value: float) -> int:
    """``Math.round``: halves go up, so a number rounds as the TypeScript SDK rounds it."""
    return math.floor(value + 0.5)


_JWT_QUERY = re.compile(r"""([?&]jwt=)[^&\s"']+""")
_JWT = re.compile(r"eyJ[\w-]+\.[\w-]+\.[\w-]+")


def describe_failure(error: object) -> str:
    """A short, log-safe description of a failure for an event: a RelayError's code and phase, or an error's class
    name, then its message, with tokens redacted and at most 300 characters."""
    if isinstance(error, RelayError):
        text = f"{error.code} ({error.phase}): {error}"
    elif isinstance(error, BaseException):
        text = f"{type(error).__name__}: {error}"
    else:
        text = str(error)
    return _JWT.sub("[jwt]", _JWT_QUERY.sub(r"\1[redacted]", text))[:300]


_CODE_UNSAFE = re.compile(r"[^\w.-]", re.ASCII)


def failure_code(error: object) -> str:
    """A failure's code for an event's ``code`` field and CMCD's ``ec``: a RelayError's code, else the error's class
    name, else ``error``. Letters, digits, ``_``, ``.`` and ``-`` only, at most 64 characters, never a message."""
    if isinstance(error, RelayError):
        raw = str(error.code)
    elif isinstance(error, BaseException):
        raw = type(error).__name__
    else:
        raw = "error"
    code = _CODE_UNSAFE.sub("", raw)[:64]
    return code or "error"


_DEFAULT_PORTS = {"https": 443, "http": 80, "wss": 443, "ws": 80}


def endpoint_host(endpoint: str) -> str | None:
    """The host of a relay endpoint, a port other than the scheme's default included, as a URL's ``host`` reads: never
    its path or query, which can carry a token."""
    try:
        parts = urlsplit(endpoint)
        host = parts.hostname
        port = parts.port
    except ValueError:
        return None
    if not host:
        return None
    if ":" in host:
        host = f"[{host}]"
    if port is not None and port != _DEFAULT_PORTS.get(parts.scheme):
        return f"{host}:{port}"
    return host


def dial_outcome(error: BaseException) -> Literal["timeout", "refused", "error"]:
    """How a connection attempt ended, for a ``dial`` event."""
    if isinstance(error, RelayError) and error.code == "CONNECTION_TIMEOUT":
        return "timeout"
    if isinstance(error, RelayError) and error.code == "UNAUTHORIZED":
        return "refused"
    return "error"


# How often a live connection's transport stats are read, in seconds.
_TRANSPORT_STATS_INTERVAL = 1.0


def _tenths(value: float) -> float:
    return js_round(value * 10) / 10


# The fields of a transport's ``get_stats()`` the ``transport`` section reports, under its own names, units in the
# names. The source names are WebTransportConnectionStats', which the TypeScript SDK reads; the aioquic transport gives
# its numbers under the same names (``caprid_relay.quic``). A field the transport does not give is left out.
_TRANSPORT_FIELDS: tuple[tuple[str, str, Callable[[float], float]], ...] = (
    ("smoothedRtt", "rttMs", _tenths),
    ("rttVariation", "rttVarMs", _tenths),
    ("minRtt", "minRttMs", _tenths),
    ("bytesSent", "sentBytes", js_round),
    ("bytesReceived", "receivedBytes", js_round),
    ("packetsSent", "sentPackets", js_round),
    ("packetsReceived", "receivedPackets", js_round),
    ("packetsLost", "lostPackets", js_round),
    ("bytesLost", "lostBytes", js_round),
    # Bits per second.
    ("estimatedSendRate", "sendRateKbps", lambda bps: js_round(bps / 1000)),
)


def transport_stats(raw: object) -> dict[str, float | bool]:
    """A transport's stats, as the ``transport`` section reports them: only the fields that are finite numbers."""
    out: dict[str, float | bool] = {}
    if not isinstance(raw, Mapping):
        return out
    for source, name, convert in _TRANSPORT_FIELDS:
        value = raw.get(source)
        if isinstance(value, int | float) and not isinstance(value, bool) and math.isfinite(value):
            out[name] = convert(value)
    capacity = raw.get("atSendCapacity")
    if isinstance(capacity, bool):
        out["atSendCapacity"] = capacity
    return out


@dataclass(slots=True)
class DialReport:
    """What a connection attempt reached, as ``open_relay_session`` fills it in. Each field stays ``None`` when the
    attempt never got that far."""

    endpoint: str | None = None
    """The endpoint dialed, before the provider's token was added."""
    framing: str | None = None
    """What carries the connection: once ready, or on a failure what the factory said."""
    transport: object | None = None
    """The transport, once the connection is up."""


DIAL_REPORT: ContextVar[DialReport | None] = ContextVar("caprid_relay_dial_report", default=None)
"""Set by a supervisor with a recorder around each connection attempt; ``open_relay_session`` fills it in."""


class LinkReport:
    """What a supervisor reports, under the scope it is given: a ``link`` event on each status change (with the
    connection's framing and the relay's host when it goes live, and the error that ended the last one), a ``dial``
    event per connection attempt, a ``generation`` event for each generation a publishing connection serves, a
    ``publication`` event per root it publishes, a ``link`` section, and while a connection whose transport has
    ``get_stats()`` is live, a ``transport`` section. The ``link`` section holds ``framing`` and ``relay`` only while
    the status is ``live``: the connection serving now, never the last one."""

    __slots__ = ("_attempts", "_diagnostics", "_state", "_stop_watching")

    def __init__(self, diagnostics: Diagnostics) -> None:
        self._diagnostics = diagnostics
        self._attempts = 0
        self._stop_watching: Callable[[], None] | None = None
        self._state: dict[str, Any] = {"status": "connecting", "connects": 0}
        diagnostics.section("link", lambda: dict(self._state))

    def status(self, status: SupervisedStatus, error: BaseException | None = None) -> None:
        state = self._state
        state["status"] = status
        if status == "live":
            state["connects"] += 1
        else:
            # What carried the last connection is not what carries the next: the section shows neither until one is
            # live.
            state.pop("framing", None)
            state.pop("relay", None)
        fields: dict[str, object] = {"status": status}
        if status == "live" and state.get("framing") is not None:
            fields["framing"] = state["framing"]
        if status == "live" and state.get("relay") is not None:
            fields["relay"] = state["relay"]
        if error is not None:
            fields["error"] = describe_failure(error)
            fields["code"] = failure_code(error)
        self._diagnostics.event("link", fields)

    def serving(self, framing: str | None, endpoint: str | None) -> None:
        """The connection that is about to serve, as the supervisor takes it: its framing and the endpoint it reached.

        Called before the status goes ``live``, and again when a rotation's replacement takes over while the status
        stays ``live``."""
        state = self._state
        if framing is not None:
            state["framing"] = framing
        relay = None if endpoint is None else endpoint_host(endpoint)
        if relay is None:
            state.pop("relay", None)
        else:
            state["relay"] = relay

    def generation(self, generation: str) -> None:
        self._state["generation"] = generation
        self._diagnostics.event("generation", {"generation": generation})

    def dial(self, started_ms: float, report: DialReport, error: BaseException | None = None) -> None:
        """A connection attempt ended: a ``dial`` event with its number, the framing and relay host it reached, how
        long it took from its start, and how it ended."""
        self._attempts += 1
        fields: dict[str, object] = {"attempt": self._attempts}
        if report.framing is not None:
            fields["framing"] = report.framing
        relay = None if report.endpoint is None else endpoint_host(report.endpoint)
        if relay is not None:
            fields["relay"] = relay
        fields["ms"] = js_round(monotonic_ms() - started_ms)
        fields["outcome"] = "ok" if error is None else dial_outcome(error)
        if error is not None:
            fields["error"] = describe_failure(error)
        self._diagnostics.event("dial", fields)

    def watch(self, transport: object, ended: CancellationToken) -> None:
        """The connection that just went live: read its transport's ``get_stats()`` about once a second into a
        ``transport`` section, until ``ended`` is cancelled or another connection goes live. Nothing for a transport
        without it."""
        if self._stop_watching is not None:
            self._stop_watching()
        get_stats = getattr(transport, "get_stats", None)
        if not callable(get_stats) or ended.cancelled:
            return
        diagnostics = self._diagnostics
        removing: list[Callable[[], None]] = []

        async def poll() -> None:
            while True:
                try:
                    raw = get_stats()
                    if inspect.isawaitable(raw):
                        raw = await raw
                except Exception:
                    # A failed read leaves the section as the last one gave it.
                    raw = None
                else:
                    if ended.cancelled:
                        return
                    stats = transport_stats(raw)
                    for remove in removing:
                        remove()
                    removing.clear()
                    # A transport that gives none of the fields has no section, not an empty one.
                    if stats:
                        removing.append(diagnostics.section("transport", lambda stats=stats: dict(stats)))
                await asyncio.sleep(_TRANSPORT_STATS_INTERVAL)

        task = asyncio.get_running_loop().create_task(poll())

        def stop(_reason: BaseException | None = None) -> None:
            task.cancel()
            for remove in removing:
                remove()
            removing.clear()
            ended.remove_callback(stop)
            if self._stop_watching is stop:
                self._stop_watching = None

        self._stop_watching = stop
        ended.add_callback(stop)

    def publication(self, root: Sequence[str], what: Literal["published", "closed"]) -> None:
        """A root published, or its publication closed: a ``publication`` event with its namespace."""
        self._diagnostics.event("publication", {"what": what, "namespace": "/".join(root)})

    def stop(self) -> None:
        """The supervisor stopped: no more transport reads."""
        if self._stop_watching is not None:
            self._stop_watching()


@dataclass(slots=True)
class _WantDelay:
    """What a want keeps to say how far behind it was at a catch-up: its arrival delay now and its least, in ms."""

    wanted_at: float
    track_properties: Sequence[KeyValuePair] = ()
    least: float | None = None
    latest: float | None = None


# The MOQT stream reset code DELIVERY_TIMEOUT (draft-22 §12.5).
_DELIVERY_TIMEOUT_CODE = 0x2


class WantReport:
    """What a supervised subscriber reports about its wants, under the scope it is given: a ``want`` event at each turn
    of a want's life (``subscribed``, ``first-object`` with how long it took, ``restarted`` with the reason and, for a
    catch-up, how far behind it was, ``switched`` with how long the replacement took to its first object,
    ``publisher-done``, ``error``), and a ``wants`` section with each want's track, whether it is subscribed, the
    objects it delivered, its restarts, its first object's delay and its reset groups."""

    __slots__ = ("_delays", "_diagnostics", "_wants")

    def __init__(self, diagnostics: Diagnostics) -> None:
        self._diagnostics = diagnostics
        self._wants: dict[str, dict[str, Any]] = {}
        self._delays: dict[str, _WantDelay] = {}
        diagnostics.section("wants", lambda: {key: dict(state) for key, state in self._wants.items()})

    def observe(
        self, key: str, track: str, handlers: dict[str, Callable[..., None]], switch_ms: Callable[[], int | None]
    ) -> dict[str, Callable[..., None]]:
        """The handlers to deliver to: ``handlers``, each lifecycle callback reported first. ``switch_ms`` says how long
        the move that just cut over took, from its replacement's SUBSCRIBE to the object that cut over."""
        diagnostics = self._diagnostics
        state: dict[str, Any] | None = self._wants.get(key)
        if state is None:
            state = {
                "track": track,
                "subscribed": False,
                "objects": 0,
                "restarts": 0,
                "groupResets": 0,
                "deliveryTimeouts": 0,
            }
        state["track"] = track
        self._wants[key] = state
        delay = self._delays.get(key)
        if delay is None:
            delay = _WantDelay(monotonic_ms())
        self._delays[key] = delay

        def fresh(track_properties: Sequence[KeyValuePair]) -> None:
            delay.track_properties = track_properties
            delay.least = None
            delay.latest = None

        def call(name: str, *args: object) -> None:
            callback = handlers.get(name)
            if callback is not None:
                callback(*args)

        def subscribed(info: SubscribeOk, namespace: tuple[str, ...], track: str) -> None:
            state["subscribed"] = True
            fresh(info.track_properties)
            diagnostics.event(
                "want", {"want": key, "what": "subscribed", "namespace": "/".join(namespace), "track": track}
            )
            call("on_subscribed", info, namespace, track)

        def on_object(obj: MoqtObject) -> None:
            state["objects"] += 1
            now = monotonic_ms()
            if "firstObjectMs" not in state:
                state["firstObjectMs"] = js_round(now - delay.wanted_at)
                diagnostics.event(
                    "want", {"want": key, "what": "first-object", "firstObjectMs": state["firstObjectMs"]}
                )
            media_ms = media_time_ms(obj.properties, delay.track_properties)
            if media_ms is not None:
                delay.latest = now - media_ms
                delay.least = delay.latest if delay.least is None else min(delay.least, delay.latest)
            call("on_object", obj)

        def subgroup_end(end: SubgroupEnd) -> None:
            call("on_subgroup_end", end)

        def subgroup_reset(reset: SubgroupReset) -> None:
            state["groupResets"] += 1
            if getattr(reset.error, "stream_error_code", None) == _DELIVERY_TIMEOUT_CODE:
                state["deliveryTimeouts"] += 1
            call("on_subgroup_reset", reset)

        def publisher_done(done: PublishDone) -> None:
            diagnostics.event("want", {"want": key, "what": "publisher-done", "statusCode": done.status_code})
            call("on_publisher_done", done)

        def restarted(reason: RestartReason, namespace: tuple[str, ...]) -> None:
            state["subscribed"] = False
            state["restarts"] += 1
            state["lastRestart"] = reason
            fields: dict[str, object] = {"want": key, "what": "restarted", "reason": reason}
            if reason == "catch-up" and delay.latest is not None and delay.least is not None:
                fields["behindMs"] = js_round(delay.latest - delay.least)
            fresh(())
            diagnostics.event("want", fields)
            call("on_restarted", reason, namespace)

        def switched(info: WantSwitchedInfo) -> None:
            fresh(info.subscribed.track_properties)
            fields: dict[str, object] = {
                "want": key,
                "what": "switched",
                "from": "/".join((*info.from_namespace, info.from_track)),
                "to": "/".join((*info.to_namespace, info.to_track)),
            }
            ms = switch_ms()
            if ms is not None:
                fields["firstObjectMs"] = ms
            diagnostics.event("want", fields)
            call("on_switched", info)

        def error(failure: BaseException) -> None:
            state["subscribed"] = False
            diagnostics.event(
                "want",
                {"want": key, "what": "error", "error": describe_failure(failure), "code": failure_code(failure)},
            )
            call("on_error", failure)

        return {
            "on_subscribed": subscribed,
            "on_object": on_object,
            "on_subgroup_end": subgroup_end,
            "on_subgroup_reset": subgroup_reset,
            "on_publisher_done": publisher_done,
            "on_restarted": restarted,
            "on_switched": switched,
            "on_error": error,
        }

    def forget(self, key: str) -> None:
        """The want is gone: drop it from the section."""
        self._wants.pop(key, None)
        self._delays.pop(key, None)

    def forget_all(self) -> None:
        """The subscriber stopped: every want is gone."""
        self._wants.clear()
        self._delays.clear()


# LOC's Timestamp and Timescale property types (draft-ietf-moq-loc).
_LOC_TIMESTAMP = 0x10
_LOC_TIMESCALE = 0x08


def _integer_property(properties: Sequence[KeyValuePair] | None, kind: int) -> int | None:
    for prop in properties or ():
        if prop.type == kind and isinstance(prop.value, int) and not isinstance(prop.value, bool):
            return prop.value
    return None


def media_time_ms(
    properties: Sequence[KeyValuePair] | None, track_properties: Sequence[KeyValuePair] | None = None
) -> float | None:
    """An object's media time in milliseconds: its LOC Timestamp (0x10) in the Timescale (0x08) its own properties
    declare, else the track's, else microseconds (LOC's default). ``None`` without a Timestamp."""
    timestamp = _integer_property(properties, _LOC_TIMESTAMP)
    if timestamp is None:
        return None
    timescale = _integer_property(properties, _LOC_TIMESCALE)
    if timescale is None:
        timescale = _integer_property(track_properties, _LOC_TIMESCALE)
    return timestamp * 1000 / (timescale if timescale and timescale > 0 else 1_000_000)


# The shortest interval that is a gap, how many usual intervals one must be, and how many intervals set the usual one
# (their median) before any gap is judged, so a slow cadence is learned, not reported.
_GAP_MIN_MS = 250
_GAP_INTERVALS = 8
_GAP_LEARN = 4


class GapJudge:
    """Judges intervals between frames: a gap is over 250 ms and over eight times the usual interval, which is the
    median of the first four and then a moving average of the intervals that were not gaps."""

    __slots__ = ("_learning", "_usual_ms")

    def __init__(self) -> None:
        self._usual_ms: float | None = None
        self._learning: list[float] = []

    def __call__(self, interval_ms: float) -> bool:
        """Whether ``interval_ms`` is a gap."""
        if self._usual_ms is None:
            self._learning.append(interval_ms)
            if len(self._learning) == _GAP_LEARN:
                self._usual_ms = sorted(self._learning)[_GAP_LEARN // 2]
            return False
        if interval_ms > max(_GAP_MIN_MS, _GAP_INTERVALS * self._usual_ms):
            return True
        # A gap does not move the average.
        self._usual_ms = self._usual_ms * 0.95 + interval_ms * 0.05
        return False


# A media timestamp this far behind the latest one starts a new timeline, rather than being a reordered frame.
_TIMELINE_RESET_MS = 1_000


class InputGaps:
    """Gaps in the media timestamps of the frames a writer is handed: frames lost before the writer, such as at the
    encoder. An interval is measured from the latest media time so far, so frames in decode order (B-frames) are no
    gap; a timestamp at or behind it is not one either, and one over a second behind it starts a new timeline."""

    __slots__ = ("_judge", "_latest_ms", "gaps", "longest_ms")

    def __init__(self) -> None:
        self._judge = GapJudge()
        self._latest_ms: float | None = None
        self.gaps = 0
        self.longest_ms = 0.0

    def frame(self, media_ms: float) -> float | None:
        """Take one frame's media time; returns the interval when it ends a gap."""
        latest = self._latest_ms
        interval = None if latest is None else media_ms - latest
        if interval is None or interval > 0 or -interval > _TIMELINE_RESET_MS:
            self._latest_ms = media_ms
        if interval is None or interval <= 0 or not self._judge(interval):
            return None
        self.gaps += 1
        self.longest_ms = max(self.longest_ms, interval)
        return interval

    def forget(self) -> None:
        """Forget the latest media time, so the next frame starts afresh: the track was not wanted meanwhile."""
        self._latest_ms = None


# How far back the delay spread looks, and the most samples it keeps.
_SPREAD_WINDOW_MS = 5_000
_SPREAD_SAMPLES = 2_048


class DelaySpread:
    """The spread of arrival delays over the last five seconds: each object's arrival time less its media time,
    relative to the least in the window, so the two clocks need no sync."""

    __slots__ = ("_samples",)

    def __init__(self) -> None:
        self._samples: deque[tuple[float, float]] = deque(maxlen=_SPREAD_SAMPLES)

    def add(self, at_ms: float, delay_ms: float) -> None:
        self._samples.append((at_ms, delay_ms))

    def clear(self) -> None:
        self._samples.clear()

    def read(self, now_ms: float) -> dict[str, int] | None:
        """The median, the 95th percentile and the most, in whole milliseconds, by nearest rank; ``None`` with no
        samples in the window."""
        samples = self._samples
        while samples and samples[0][0] < now_ms - _SPREAD_WINDOW_MS:
            samples.popleft()
        if not samples:
            return None
        least = min(delay for _, delay in samples)
        spread = sorted(delay - least for _, delay in samples)

        # Nearest rank: the smallest value with at least that share of the samples at or below it.
        def at(q: float) -> int:
            return js_round(spread[max(0, math.ceil(q * len(spread)) - 1)])

        return {"p50": at(0.5), "p95": at(0.95), "max": js_round(spread[-1])}


# How many of the newest locations a reorder count keeps, to say how long an overtaken object waited.
_REORDER_KEPT = 256


class ReorderCount:
    """Counts objects that arrive after a later one of the same subscription (by group, then object), and the longest
    any of them arrived after the first object that overtook it."""

    __slots__ = ("_advances", "_longest_wait_ms", "reordered")

    def __init__(self) -> None:
        # The newest location so far each time it moved, with when: ascending by location.
        self._advances: deque[tuple[int, int, float]] = deque(maxlen=_REORDER_KEPT)
        self.reordered = 0
        self._longest_wait_ms = 0.0

    def arrived(self, group_id: int, object_id: int, at_ms: float) -> None:
        here = (group_id, object_id)
        advances = self._advances
        if not advances or here > advances[-1][:2]:
            advances.append((group_id, object_id, at_ms))
            return
        if here == advances[-1][:2]:
            return
        self.reordered += 1
        # The first object past this one; an older one than kept is at least as old as the oldest kept.
        overtook = next((advance for advance in advances if advance[:2] > here), advances[0])
        self._longest_wait_ms = max(self._longest_wait_ms, at_ms - overtook[2])

    def restart(self) -> None:
        """A new subscription numbers its own groups."""
        self._advances.clear()

    @property
    def longest_wait_ms(self) -> int:
        return js_round(self._longest_wait_ms)


def _camel(name: str) -> str:
    head, *rest = name.split("_")
    return head + "".join(part[:1].upper() + part[1:] for part in rest)


def counters(stats: object) -> dict[str, object] | None:
    """A sequencer's counters under the TypeScript SDK's names: ``skipped_groups`` reads ``skippedGroups``."""
    if dataclasses.is_dataclass(stats) and not isinstance(stats, type):
        values = dataclasses.asdict(stats)
    elif isinstance(stats, Mapping):
        values = dict(stats)
    else:
        return None
    return {_camel(str(name)): value for name, value in values.items()}


class ArrivalReport:
    """A frame reader's arrival counting for diagnostics, a ``receive`` section: what it reads once a want says (the
    ``namespace``, joined with ``/``, and the ``track``), objects and their bytes, how long since the latest object,
    gaps against the track's usual interval (each an ``arrival-gap`` event), objects that arrived after a later one,
    the spread of arrival delays, and the sequencer's counters when it keeps them."""

    __slots__ = (
        "_bytes",
        "_diagnostics",
        "_gap",
        "_gaps",
        "_last_at",
        "_last_object_at",
        "_longest_gap_ms",
        "_objects",
        "_reading",
        "_remove",
        "_reorder",
        "_sequencer",
        "_spread",
    )

    def __init__(self, diagnostics: Diagnostics, sequencer: Any) -> None:
        self._diagnostics = diagnostics
        self._sequencer = sequencer
        self._objects = 0
        self._bytes = 0
        self._gaps = 0
        self._longest_gap_ms = 0.0
        self._last_at: float | None = None
        # When the latest object arrived, across restarts: for `sinceObjectMs`.
        self._last_object_at: float | None = None
        # Where a want's current subscription was made, once it says.
        self._reading: dict[str, str] = {}
        self._gap = GapJudge()
        self._reorder = ReorderCount()
        self._spread = DelaySpread()
        self._remove = diagnostics.section("receive", self._section)

    def _section(self) -> dict[str, object]:
        now = monotonic_ms()
        out: dict[str, object] = {
            **self._reading,
            "objects": self._objects,
            "bytes": self._bytes,
            "arrivalGaps": self._gaps,
            "longestGapMs": js_round(self._longest_gap_ms),
            "reordered": self._reorder.reordered,
            "longestReorderWaitMs": self._reorder.longest_wait_ms,
        }
        if self._last_object_at is not None:
            out["sinceObjectMs"] = js_round(now - self._last_object_at)
        spread = self._spread.read(now)
        if spread is not None:
            out["delaySpreadMs"] = spread
        stats = counters(getattr(self._sequencer, "stats", None))
        if stats is not None:
            out["sequencer"] = stats
        return out

    def arrived(self, obj: MoqtObject) -> None:
        self._objects += 1
        self._bytes += len(obj.payload)
        now = monotonic_ms()
        if self._last_at is not None:
            interval = now - self._last_at
            if self._gap(interval):
                self._gaps += 1
                self._longest_gap_ms = max(self._longest_gap_ms, interval)
                self._diagnostics.event("arrival-gap", {"ms": js_round(interval)})
        self._last_at = now
        self._last_object_at = now
        self._reorder.arrived(obj.group_id, obj.object_id, now)
        media_ms = media_time_ms(obj.properties, getattr(self._sequencer, "track_properties", None))
        if media_ms is not None:
            self._spread.add(now, now - media_ms)

    def target(self, namespace: Sequence[str], track: str) -> None:
        """Where the want's subscription was made: its namespace, joined with ``/``, and its track."""
        if isinstance(track, str) and not isinstance(namespace, str):
            self._reading = {"namespace": "/".join(namespace), "track": track}

    def subscribed(self) -> None:
        """An accepted subscription: its arrivals are measured from its own first object, so the silence before it (no
        want held the track, or the want waited for the relay) is not a gap. A move's acceptance comes as
        ``on_switched`` instead, which calls :meth:`restarted`."""
        self._last_at = None

    def restarted(self) -> None:
        """A replaced subscription: the silence around it is the restart, which the want reports, and its timeline is
        new."""
        self._last_at = None
        self._reorder.restart()
        self._spread.clear()

    def close(self) -> None:
        self._remove()


def diagnostics_option(value: object) -> Diagnostics | None:
    """A ``diagnostics`` option: ``None``, or a recorder or scope from ``create_diagnostics``; anything else is a
    ``TypeError``."""
    if value is None:
        return None
    from .diagnostics import Diagnostics

    if not isinstance(value, Diagnostics):
        raise TypeError("diagnostics must come from create_diagnostics")
    return value


def report_quietly(report: Callable[[], object]) -> None:
    """Run a report; a failing one never fails what it reports on."""
    with contextlib.suppress(Exception):
        report()
