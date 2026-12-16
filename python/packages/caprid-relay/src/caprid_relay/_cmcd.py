"""Internal: CMCD v2 (CTA-5004-B) on ``diag.cmcd`` (``spec/behavior.md``, "Client diagnostics", "CMCD"), published
through :mod:`caprid_relay.diagnostics`.

The counterpart of ``ts/src/cmcd.ts``, rule for rule: records in the shape draft-wilaw-moq-cmcd-event-timeline-00
gives them, each group's payload an MSF Event Timeline (§8) array, derived from what a recorder already holds: its
frame readers' ``receive`` sections, any ``audio`` and ``page`` sections, and its events. Durations in the API are
seconds; on the wire they are milliseconds, as in TypeScript.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
import math
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Literal, TypeAlias, TypedDict

from moq_core import KeyValuePair

from . import _diagnostics_report as _report
from ._diagnostics_report import js_round
from ._validation import DEFAULT_PUBLISHER_PRIORITY
from ._write_slot import _observe
from .media import FrameWriter, _StandaloneFrameWriter

if TYPE_CHECKING:
    from .diagnostics import DiagnosticEvent, Diagnostics, DiagnosticsPublication, DiagnosticsPublisher, _Frame

_log = logging.getLogger("caprid_relay")

CmcdEventType: TypeAlias = Literal["t", "ps", "e", "b"]
"""The CMCD events (``e``) the SDK can see, and so the ones :func:`publish_cmcd` sends: ``t`` (time interval), ``ps``
(a remote track's play state changed), ``e`` (a want failed for good, or the connection ended with an error) and ``b``
(a ``page`` event: the page went to the background or came back)."""

CmcdValue: TypeAlias = int | float | str | bool
"""A CMCD value in a record's ``data``: a number for CTA-5004-B's Integer and Decimal, ``True`` for a Boolean, a string
for a String or a Token (its bare value, unquoted), and for an Inner List the list's Structured Field text, such as
``(5000;v)``."""


class CmcdRecord(TypedDict):
    """One CMCD record, as an MSF Event Timeline record with the ``T`` (wall clock) index."""

    T: int
    """When it was triggered: wall clock, milliseconds since the epoch. CMCD's ``ts``, which ``data`` never carries."""
    data: dict[str, CmcdValue]
    """The CMCD keys, in alphabetical order; ``v`` is always 2."""


@dataclass(frozen=True, slots=True)
class CmcdTrack:
    """A remote media track as :func:`publish_cmcd`'s ``keys`` callback sees it, for one record."""

    cid: str
    """The record's ``cid``: the namespace and the track, joined with ``/``."""
    namespace: str
    """The namespace the reader's current subscription was made on, joined with ``/``: the generation's, when
    following one."""
    track: str
    """The track name."""
    type: Literal["a", "v"]
    """``a`` for a reader with an ``audio`` section beside it, ``v`` otherwise."""
    scope: str
    """The scope the reader reports under, such as ``p2/audio``; empty for the recorder itself."""
    event: CmcdEventType
    """What triggered the record."""


# Keys draft-wilaw-moq-cmcd-event-timeline-00 (§3) bans: they carry HTTP request semantics. `ts` is the record's `T`,
# never a key of its data.
_BANNED_KEYS = frozenset(
    {
        "ab",
        "cmsdd",
        "cmsds",
        "d",
        "dl",
        "h",
        "lab",
        "nor",
        "nr",
        "ot",
        "rc",
        "rtp",
        "sf",
        "smrt",
        "su",
        "tab",
        "ttfb",
        "ttfbb",
        "ttlb",
        "url",
        "ts",
    }
)
# Keys the draft allows in a record, `v` included.
_ALLOWED_KEYS = frozenset(
    {
        "bl",
        "bg",
        "br",
        "bs",
        "bsa",
        "bsd",
        "bsda",
        "cen",
        "cid",
        "cs",
        "dfa",
        "e",
        "ec",
        "lb",
        "ltc",
        "msd",
        "mtp",
        "pb",
        "pr",
        "pt",
        "sid",
        "sn",
        "st",
        "sta",
        "tb",
        "tbl",
        "tpb",
        "v",
    }
)
# Every key the SDK derives.
_DEFAULT_KEYS = (
    "bg",
    "bl",
    "br",
    "bs",
    "bsa",
    "bsd",
    "bsda",
    "cid",
    "dfa",
    "ec",
    "msd",
    "mtp",
    "sid",
    "sn",
    "st",
    "sta",
    "tbl",
)
_EVENT_TYPES: tuple[CmcdEventType, ...] = ("t", "ps", "e", "b")
# Keys an application's `keys` cannot set.
_SDK_KEYS = frozenset({"v", "e", "sn", "sid"})

_DEFAULT_INTERVAL = 30.0
# The least `t` interval, in ms: the draft (§6) asks a client to coerce lower ones up.
_MIN_INTERVAL_MS = 5_000
# The most milliseconds an interval option may give, as the TypeScript SDK's largest timer.
_MAX_MS = 2_147_483_647
# Between a want's errors and those of the connection, the most error codes held for one record.
_MAX_PENDING = 32
# How often the remote tracks are looked at while `diag.cmcd` has demand, in ms: play states and byte rates.
_LOOK_MS = 1_000
# The window byte rates are measured over, and the least span that gives one, in ms.
_RATE_WINDOW_MS = 10_000
_RATE_MIN_SPAN_MS = 1_000
# A video track that has read no object for longer than this, in ms, is rebuffering.
_VIDEO_STALL_MS = 1_000
# The Default Publisher Priority of `diag.cmcd`, between `diag.events` (224) and `diag.stats` (240).
_CMCD_PRIORITY = 232
# CTA-5004-B's longest `cid`.
_MAX_CID = 128

_PlayState: TypeAlias = Literal["s", "p", "r", "f"]


def _every(period_ms: float, tick: Callable[[], None]) -> Callable[[], None]:
    """Call ``tick`` every ``period_ms``, as ``setInterval`` does; returns the function that stops it."""
    loop = asyncio.get_running_loop()
    period = period_ms / 1000
    due = loop.time() + period
    handle = loop.call_at(due, lambda: fire())

    def fire() -> None:
        nonlocal due, handle
        # A loop that fell behind skips the ticks it missed: the next is the first still ahead, on the timer's phase.
        due += period
        now = loop.time()
        if due <= now:
            due += period * (math.floor((now - due) / period) + 1)
        handle = loop.call_at(due, fire)
        tick()

    return lambda: handle.cancel()


def _later(delay_ms: float, run: Callable[[], None]) -> Callable[[], None]:
    """Call ``run`` once after ``delay_ms``, as ``setTimeout`` does; returns the function that cancels it."""
    return asyncio.get_running_loop().call_later(delay_ms / 1000, run).cancel


@dataclass(slots=True)
class _TrackState:
    """What :func:`publish_cmcd` keeps of one remote track between looks."""

    cid: str
    namespace: str
    track: str
    type: Literal["a", "v"]
    scope: str
    objects: float
    receive: Mapping[str, object]
    audio: Mapping[str, object] | None
    # Cumulative payload bytes at each look, `(at, bytes)`, newest last, over the rate window.
    samples: list[tuple[float, float]] = field(default_factory=list)
    # Error codes of the connection not yet in one of this track's records.
    link_codes: list[str] = field(default_factory=list)
    sta: _PlayState | None = None


@dataclass(slots=True)
class _Starvations:
    """Starvations under one scope: counted since the session's start, each duration reported once."""

    count: int = 0
    total_ms: int = 0
    pending: list[int] = field(default_factory=list)


class _Look(TypedDict):
    snapshot: dict[str, object]
    changed: list[_TrackState]


def publish_cmcd(
    diagnostics: Diagnostics,
    publisher: DiagnosticsPublisher,
    *,
    events: Sequence[CmcdEventType] = _EVENT_TYPES,
    interval: float = _DEFAULT_INTERVAL,
    enabled_keys: Sequence[str] | None = None,
    sid: str | None = None,
    batch_count: int | None = None,
    batch_interval: float | None = None,
    priority: int = _CMCD_PRIORITY,
    keys: Callable[[CmcdTrack], Mapping[str, CmcdValue | None] | None] | None = None,
) -> DiagnosticsPublication:
    """Publish CMCD v2 records on ``diag.cmcd`` of the publisher's broadcast, derived from what the recorder holds:
    one record per remote media track (a frame reader that reads a want, with ``cid`` its namespace and track) at each
    trigger, or one without ``cid`` while there is none. Call it with an event loop running, beside
    :func:`publish_diagnostics` on the same publisher.

    Nothing is sent while the relay has no subscription to the track. Each group carries one record, or a batch, as an
    MSF Event Timeline array; group IDs start at 0. The options follow draft-wilaw-moq-cmcd-event-timeline-00's
    ``cmcdConfig``:

    - ``events``: the triggers, a non-empty sequence of ``t``, ``ps``, ``e`` and ``b``, all four by default. Another is
      a ``ValueError``: the SDK cannot see it.
    - ``interval``: seconds between ``t`` records, 30 by default. Below 5 counts as 5, as the draft asks.
    - ``enabled_keys``: the keys records may carry, by default every key the SDK derives (``bg``, ``bl``, ``br``,
      ``bs``, ``bsa``, ``bsd``, ``bsda``, ``cid``, ``dfa``, ``ec``, ``msd``, ``mtp``, ``sid``, ``sn``, ``st``, ``sta``,
      ``tbl``). ``v`` and ``e`` go in every record whatever it says, and so does a key CTA-5004-B requires beside an
      event: ``sta`` with ``ps``, ``ec`` with ``e``. A key the draft bans (``ab``, ``d``, ``ot``, ``url`` and the rest)
      is a ``ValueError``. Keys from ``keys`` must be listed too.
    - ``sid``: the session ID, 1 to 64 characters; by default the recorder's ``instance``.
    - ``batch_count`` and ``batch_interval`` (seconds): a group gathers records until there are ``batch_count`` of
      them, or ``batch_interval`` has passed since its first, whichever comes first.
    - ``priority``: the Default Publisher Priority (0x0E) of ``diag.cmcd``, 0 to 255, 232 by default: behind every
      media track and ``diag.events`` (224), ahead of ``diag.stats`` (240).
    - ``keys``: called synchronously with each track's :class:`CmcdTrack` for its record; returns keys to add or
      override, ``None`` to leave one out, such as a video freeze count the application keeps. ``v``, ``e``, ``sn`` and
      ``sid`` stay the SDK's, and ``sta`` on a ``ps`` record and ``ec`` on an ``e`` record, left out, go back in. A
      value that is not a :data:`CmcdValue`, or a key that is neither one of the draft's allowed keys nor a custom key
      (with a ``-``, a string of at most 64 characters), is left out.

    ::

        publication = publish_cmcd(diagnostics, relay.publish(("diag", "player", event_id, viewer)), events=("t", "e"))
        ...
        await publication.close()
    """
    from . import diagnostics as _diagnostics

    if not isinstance(diagnostics, _diagnostics.Diagnostics):
        raise TypeError("diagnostics must come from create_diagnostics")
    wanted = _events_option(events)
    interval_ms = _interval_option(interval)
    enabled = _keys_option(enabled_keys)
    if sid is None:
        sid = diagnostics.instance
    if not isinstance(sid, str):
        raise TypeError("sid must be a string of 1 to 64 characters")
    if not 1 <= len(sid) <= 64:
        raise ValueError("sid must be a string of 1 to 64 characters")
    batch_count = _positive_integer(batch_count, "batch_count")
    batch_interval_ms = None if batch_interval is None else _seconds_option(batch_interval, "batch_interval")
    priority = _diagnostics._priority(priority, "priority")
    if keys is not None and not callable(keys):
        raise TypeError("keys must be callable")
    app_keys = keys
    loop = asyncio.get_running_loop()

    track = publisher.register_track(
        _diagnostics.DIAGNOSTICS_TRACKS.cmcd,
        track_properties=[KeyValuePair(DEFAULT_PUBLISHER_PRIORITY, priority)],
    )
    # Records carry no delivery timeout: a starvation's duration and an error code are reported once.
    writer: FrameWriter[_Frame] = _StandaloneFrameWriter(track, max_backlog=64)
    sending: set[asyncio.Task[object]] = set()

    tracks: dict[str, _TrackState] = {}
    gaps: dict[str, _Starvations] = {}
    dropouts: dict[str, _Starvations] = {}
    # Which cid each want reads, by the scope that reported it and its key.
    want_cids: dict[str, str] = {}
    # Error codes not yet reported: a want's, by cid; the connection's, held by each track until its own record, and in
    # `link_errors` while there is no track, for the tracks the next look finds or else the next record without one.
    want_errors: dict[str, list[str]] = {}
    link_errors: list[str] = []
    # The cids whose want failed for good, until a want subscribes or moves to one again.
    failed: set[str] = set()
    # The session's first `first-object`: how long the first want took to its first object.
    media_start_ms: int | None = None
    msd_sent = False
    looked = False
    sn = 0
    batch: list[CmcdRecord] = []
    stop_batch: Callable[[], None] | None = None
    closed = False

    def push_capped(codes: list[str], code: str) -> None:
        if code in codes:
            return
        codes.append(code)
        if len(codes) > _MAX_PENDING:
            del codes[0]

    def link_error(code: str) -> None:
        if not tracks:
            push_capped(link_errors, code)
        for state in tracks.values():
            push_capped(state.link_codes, code)

    def consume(event: DiagnosticEvent) -> tuple[CmcdEventType, str | None] | None:
        """Take in one recorder event. Returns the trigger it makes, if any, and the cid it is for."""
        nonlocal media_start_ms
        source = event.get("source")
        scope = "" if source is None else str(source)
        kind = event.get("kind")
        if kind in ("arrival-gap", "audio-dropout"):
            ms = _finite(event.get("ms"))
            if ms is None:
                return None
            starvation = (gaps if kind == "arrival-gap" else dropouts).setdefault(scope, _Starvations())
            starvation.count += 1
            starvation.total_ms += js_round(ms)
            starvation.pending.append(js_round(ms))
            if len(starvation.pending) > _MAX_PENDING:
                del starvation.pending[0]
            return None
        if kind == "want":
            key = f"{scope}\0{event.get('want')}"
            what = event.get("what")
            namespace, track_name, to = event.get("namespace"), event.get("track"), event.get("to")
            if what == "subscribed" and isinstance(namespace, str) and isinstance(track_name, str):
                cid = _cid_of(namespace, track_name)
                want_cids[key] = cid
                failed.discard(cid)
            elif what == "switched" and isinstance(to, str):
                cid = to[-_MAX_CID:]
                want_cids[key] = cid
                failed.discard(cid)
            elif what == "first-object" and media_start_ms is None:
                first = _finite(event.get("firstObjectMs"))
                if first is not None:
                    media_start_ms = js_round(first)
            elif what == "error":
                cid = want_cids.get(key)
                code = _code(event)
                if cid is None:
                    link_error(code)
                    return ("e", None)
                push_capped(want_errors.setdefault(cid, []), code)
                failed.add(cid)
                return ("e", cid)
            return None
        if kind == "link" and isinstance(event.get("error"), str):
            link_error(_code(event))
            return ("e", None)
        if kind == "page" and event.get("what") in ("hidden", "visible"):
            return ("b", None)
        return None

    # What the recorder already holds counts: starvations since the session's start, errors not yet reported.
    for held in diagnostics.events():
        consume(held)

    def look() -> _Look:
        """Look at the recorder now: the remote tracks, their byte counts and play states."""
        nonlocal looked, link_errors
        now = _report.monotonic_ms()
        snapshot = diagnostics.snapshot()
        seen: set[str] = set()
        changed: list[_TrackState] = []
        for name, value in snapshot.items():
            if name != "receive" and not name.endswith(".receive"):
                continue
            if not isinstance(value, Mapping):
                continue
            namespace, track_name = value.get("namespace"), value.get("track")
            if not isinstance(namespace, str) or not isinstance(track_name, str):
                continue
            scope = "" if name == "receive" else name[: -len(".receive")]
            audio_value = snapshot.get("audio" if scope == "" else f"{scope}.audio")
            audio = audio_value if isinstance(audio_value, Mapping) else None
            objects = _finite(value.get("objects")) or 0
            received = _finite(value.get("bytes")) or 0
            cid = _cid_of(namespace, track_name)
            state = tracks.get(scope)
            if state is None or state.cid != cid or received < (state.samples[-1][1] if state.samples else 0):
                # A move or a new reader under the same scope: the codes the scope's track still holds go with it.
                state = _TrackState(
                    cid=cid,
                    namespace=namespace,
                    track=track_name,
                    type="v",
                    scope=scope,
                    objects=objects,
                    receive=value,
                    audio=audio,
                    link_codes=[] if state is None else state.link_codes,
                )
                tracks[scope] = state
            seen.add(scope)
            state.type = "a" if audio is not None else "v"
            state.receive = value
            state.audio = audio
            state.objects = objects
            # Only samples inside the window: after a stretch without demand, unlooked at, the rate starts again.
            while state.samples and state.samples[0][0] < now - _RATE_WINDOW_MS:
                del state.samples[0]
            state.samples.append((now, received))
            sta: _PlayState = "f" if cid in failed else _play_state(state)
            if sta != state.sta and (state.sta is not None or looked):
                changed.append(state)
            state.sta = sta
        for scope in [scope for scope in tracks if scope not in seen]:
            del tracks[scope]
        # The connection's codes from while there was no track go to the tracks found now, once.
        if link_errors and tracks:
            for state in tracks.values():
                for code in link_errors:
                    push_capped(state.link_codes, code)
            link_errors = []
        looked = True
        return {"snapshot": snapshot, "changed": changed}

    def kbps(state: _TrackState) -> float | None:
        """The byte rate of a track over the window, in kilobits per second; ``None`` before a second of samples."""
        if not state.samples:
            return None
        (first_at, first_bytes), (last_at, last_bytes) = state.samples[0], state.samples[-1]
        if last_at - first_at < _RATE_MIN_SPAN_MS:
            return None
        # Bytes per millisecond, times 8, is kilobits per second.
        return (last_bytes - first_bytes) * 8 / (last_at - first_at)

    def record_for(
        t: int,
        event_type: CmcdEventType,
        state: _TrackState | None,
        snapshot: Mapping[str, object],
        throughput: str | None,
        cid: str | None = None,
    ) -> CmcdRecord:
        """The record for one track; or, without ``state``, for the session, or for ``cid`` alone (a want that failed
        and whose reader is gone)."""
        nonlocal sn, msd_sent
        derived: dict[str, CmcdValue] = {"st": "ll", "sid": sid}
        if throughput is not None:
            derived["mtp"] = throughput
        if _backgrounded(snapshot):
            derived["bg"] = True
        if media_start_ms is not None and not msd_sent:
            derived["msd"] = media_start_ms
        codes = list(state.link_codes) if state is not None else list(link_errors)
        if state is not None:
            derived["cid"] = state.cid
            token = state.type
            if state.sta is not None:
                derived["sta"] = state.sta
            rate = kbps(state)
            # Nothing arrived in the window says nothing of the encoded bitrate.
            if rate is not None and rate > 0:
                derived["br"] = f"({js_round(rate)};{token})"
            if state.audio is not None:
                buffered = _finite(state.audio.get("bufferedUs"))
                if buffered is not None:
                    derived["bl"] = f"({_hundreds(buffered / 1000)};a)"
                target = _finite(state.audio.get("jitterTargetUs"))
                if target is not None:
                    derived["tbl"] = f"({_hundreds(target / 1000)};a)"
            else:
                sequencer = state.receive.get("sequencer")
                if isinstance(sequencer, Mapping):
                    derived["dfa"] = _plain_number(
                        (_finite(sequencer.get("late")) or 0) + (_finite(sequencer.get("behind")) or 0)
                    )
            starvation = (dropouts if token == "a" else gaps).get(state.scope)
            if starvation is not None and starvation.count > 0:
                derived["bsa"] = f"({starvation.count};{token})"
                derived["bsda"] = f"({starvation.total_ms};{token})"
                if starvation.pending:
                    derived["bsd"] = "(" + " ".join(f"{ms};{token}" for ms in starvation.pending) + ")"
            if state.sta == "r" or (starvation is not None and starvation.pending):
                derived["bs"] = True
            for code in want_errors.get(state.cid, []):
                if code not in codes:
                    codes.append(code)
        elif cid is not None:
            derived["cid"] = cid
            if cid in failed:
                derived["sta"] = "f"
            for code in want_errors.get(cid, []):
                if code not in codes:
                    codes.append(code)
        if codes:
            derived["ec"] = "(" + " ".join(_sf_string(code) for code in codes) + ")"

        data = {key: value for key, value in derived.items() if key in enabled}
        if state is not None and app_keys is not None:
            added: object = None
            try:
                added = app_keys(
                    CmcdTrack(
                        cid=state.cid,
                        namespace=state.namespace,
                        track=state.track,
                        type=state.type,
                        scope=state.scope,
                        event=event_type,
                    )
                )
            except Exception:
                # The application's callback failed and has no caller to report to.
                _log.exception("A CMCD keys callback raised; the record goes without its keys")
            if isinstance(added, Mapping):
                for key, value in added.items():
                    if key in _SDK_KEYS or key not in enabled:
                        continue
                    if value is None:
                        data.pop(key, None)
                    elif _app_value(key, value):
                        data[key] = value
        # CTA-5004-B: `e` on every event report, `sta` with `ps`, `ec` with `e`; the draft: `v` on every record.
        data["e"] = event_type
        data["v"] = 2
        # An application's own value stands; one it left out is put back, since CTA-5004-B requires it.
        if event_type == "ps" and "sta" not in data and "sta" in derived:
            data["sta"] = derived["sta"]
        if event_type == "e" and "ec" not in data and "ec" in derived:
            data["ec"] = derived["ec"]
        if "sn" in enabled:
            data["sn"] = sn
        sn += 1
        # Once per session ID: on this record, and no other.
        if "msd" in data:
            msd_sent = True
        return {"T": t, "data": dict(sorted(data.items()))}

    def write(records: list[CmcdRecord]) -> None:
        # Served in call order; the writer reports what became of the group, and a closed writer's refusal only means
        # publishing has stopped.
        task = loop.create_task(writer.write(_diagnostics._Frame(_diagnostics._json(records))))
        sending.add(task)
        task.add_done_callback(sending.discard)
        _observe(task)

    def cancel_batch_timer() -> None:
        nonlocal stop_batch
        if stop_batch is not None:
            stop_batch()
        stop_batch = None

    def flush() -> None:
        nonlocal stop_batch
        stop_batch = None
        if batch and not closed and track.has_demand:
            write(list(batch))
        batch.clear()

    def emit(records: list[CmcdRecord]) -> None:
        nonlocal stop_batch
        if batch_count is None and batch_interval_ms is None:
            for record in records:
                write([record])
            return
        batch.extend(records)
        wrote = False
        if batch_count is not None:
            while len(batch) >= batch_count:
                write(batch[:batch_count])
                del batch[:batch_count]
                wrote = True
        # A group written ends its interval: what is left starts a group of its own, timed from now.
        if wrote or not batch:
            cancel_batch_timer()
        if batch and batch_interval_ms is not None and stop_batch is None:
            stop_batch = _later(batch_interval_ms, flush)

    def trigger(
        event_type: CmcdEventType,
        only_cid: str | None = None,
        only_states: list[_TrackState] | None = None,
        seen: _Look | None = None,
    ) -> None:
        """Records for a trigger: one per remote track (or for ``only_cid``, or ``only_states``), or one for the
        session while there is none."""
        nonlocal link_errors
        if closed or not track.has_demand or event_type not in wanted:
            return
        view = look() if seen is None else seen
        snapshot = view["snapshot"]
        t = _diagnostics._now_ms()
        every = list(tracks.values())
        if only_states is not None:
            chosen = only_states
        elif only_cid is None:
            chosen = every
        else:
            chosen = [state for state in every if state.cid == only_cid]
        # Measured throughput: what arrived, summed by type over every remote track that has a rate yet.
        sums: dict[str, float] = {}
        for state in every:
            rate = kbps(state)
            if rate is not None:
                sums[state.type] = sums.get(state.type, 0) + rate
        measured = [token for token in ("v", "a") if token in sums]
        throughput = (
            "(" + " ".join(f"{_hundreds(sums[token])};{token}" for token in measured) + ")" if measured else None
        )
        if chosen:
            records = [record_for(t, event_type, state, snapshot, throughput) for state in chosen]
        elif only_states is not None:
            records = []
        else:
            records = [record_for(t, event_type, None, snapshot, throughput, only_cid)]
        if not records:
            return
        # Reported once: starvation durations and errors for the tracks that had a record, the connection's for all.
        for state in chosen:
            starvation = (dropouts if state.type == "a" else gaps).get(state.scope)
            if starvation is not None:
                starvation.pending.clear()
            want_errors.pop(state.cid, None)
        if only_cid is not None:
            want_errors.pop(only_cid, None)
        for state in chosen:
            state.link_codes = []
        # Each track holds the connection's codes itself; these went in the record without one.
        if not chosen:
            link_errors = []
        emit(records)
        # A change this trigger's own look saw first is still a ps, after its records.
        if event_type != "ps" and seen is None and view["changed"]:
            trigger("ps", only_states=view["changed"], seen=view)

    def on_event(event: DiagnosticEvent) -> None:
        made = consume(event)
        if made is None or closed:
            return
        # Out of the recorder's call: a record reads every section, and an event may be recorded from inside one.
        loop.call_soon(lambda: trigger(made[0], only_cid=made[1]))

    unlisten = diagnostics.listen(on_event)
    changes = track.demand_changes()

    async def watch() -> None:
        async for demanded in changes:
            if not demanded:
                batch.clear()
                cancel_batch_timer()

    watching = loop.create_task(watch())
    _observe(watching)

    def look_tick() -> None:
        if closed or not track.has_demand:
            return
        seen = look()
        if seen["changed"]:
            trigger("ps", only_states=seen["changed"], seen=seen)

    stop_looking = _every(_LOOK_MS, look_tick)
    stop_interval = _every(interval_ms, lambda: trigger("t"))

    async def close() -> None:
        nonlocal closed
        closed = True
        stop_looking()
        stop_interval()
        cancel_batch_timer()
        unlisten()
        watching.cancel()
        await asyncio.wait([watching])
        aclose = getattr(changes, "aclose", None)
        if aclose is not None:
            with contextlib.suppress(Exception):
                await aclose()
        await writer.close()
        closing = track.close()
        if inspect.isawaitable(closing):
            await closing

    return _diagnostics.DiagnosticsPublication(close)


def _play_state(state: _TrackState) -> _PlayState:
    """A track's play state now, from its ``audio`` section when it has one, else from its reader's arrivals."""
    if state.audio is not None:
        if state.audio.get("playing") is True:
            return "p"
        return "r" if (_finite(state.audio.get("playStarts")) or 0) > 0 else "s"
    if state.objects == 0:
        return "s"
    since = _finite(state.receive.get("sinceObjectMs"))
    return "r" if since is not None and since > _VIDEO_STALL_MS else "p"


def _backgrounded(snapshot: Mapping[str, object]) -> bool:
    """Whether a ``page`` section says the page is hidden."""
    for name, value in snapshot.items():
        if name != "page" and not name.endswith(".page"):
            continue
        if isinstance(value, Mapping) and value.get("visibility") == "hidden":
            return True
    return False


def _cid_of(namespace: str, track: str) -> str:
    """A content ID: the namespace and the track joined with ``/``, its last 128 characters when longer."""
    return f"{namespace}/{track}"[-_MAX_CID:]


def _code(event: Mapping[str, object]) -> str:
    code = event.get("code")
    return code if isinstance(code, str) else "error"


def _is_finite(value: float) -> bool:
    """Whether ``value`` is a finite float, as JavaScript's ``Number.isFinite`` would see it.

    The comparison refuses NaN and infinity, and unlike ``math.isfinite`` it does not raise
    ``OverflowError`` on an ``int`` too large for a float: it refuses it.
    """
    return abs(value) <= sys.float_info.max


def _finite(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, int | float) or not _is_finite(value):
        return None
    return value


def _plain_number(value: float) -> int | float:
    """A whole number as an ``int``, so JSON writes ``7`` as JavaScript does, not ``7.0``."""
    return int(value) if float(value).is_integer() else value


def _hundreds(value: float) -> int:
    """Rounded to the nearest 100, as CTA-5004-B asks of ``bl``, ``tbl`` and ``mtp``."""
    return js_round(value / 100) * 100


def _sf_string(value: str) -> str:
    """A Structured Field String (RFC 8941 §3.3.3): quoted, with ``"`` and ``\\`` escaped."""
    return '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'


def _app_value(key: str, value: object) -> bool:
    """Whether an application's value may go in a record under ``key``."""
    if key in _BANNED_KEYS:
        return False
    if key not in _ALLOWED_KEYS:
        return "-" in key and isinstance(value, str) and len(value) <= 64
    if isinstance(value, bool):
        return True
    if isinstance(value, int | float):
        return _is_finite(value)
    return isinstance(value, str)


def _events_option(value: object) -> frozenset[str]:
    if isinstance(value, str) or not isinstance(value, Sequence):
        raise TypeError("events must be a non-empty sequence")
    if not value:
        raise ValueError("events must be a non-empty sequence")
    for event_type in value:
        if event_type not in _EVENT_TYPES:
            raise ValueError(f"events must be among {', '.join(_EVENT_TYPES)}: the SDK cannot see {event_type}")
    return frozenset(value)


def _seconds_option(value: object, name: str) -> int:
    """A positive number of seconds, at most the TypeScript SDK's largest timer, as whole milliseconds."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise TypeError(f"{name} must be a positive number of seconds")
    # The comparison alone refuses NaN and infinity, and unlike math.isfinite it cannot overflow on a huge int.
    if not 0 < value * 1000 <= _MAX_MS:
        raise ValueError(f"{name} must be a positive number of seconds, at most {_MAX_MS / 1000}")
    return max(1, js_round(value * 1000))


def _interval_option(value: object) -> int:
    return max(_MIN_INTERVAL_MS, _seconds_option(value, "interval"))


def _keys_option(value: object) -> frozenset[str]:
    if value is None:
        return frozenset(_DEFAULT_KEYS)
    if isinstance(value, str) or not isinstance(value, Sequence) or not all(isinstance(key, str) for key in value):
        raise TypeError("enabled_keys must be a sequence of strings")
    banned = [key for key in value if key in _BANNED_KEYS]
    if banned:
        raise ValueError(f"enabled_keys has keys the draft bans: {', '.join(banned)}")
    return frozenset(value)


def _positive_integer(value: object, name: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an integer")
    if not 1 <= value <= _MAX_MS:
        raise ValueError(f"{name} must be an integer from 1 to {_MAX_MS}")
    return value
