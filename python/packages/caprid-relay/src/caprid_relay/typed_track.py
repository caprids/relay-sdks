"""Typed tracks: a track name and the codec for its payloads, defined once and used by both ends.

:func:`define_track` pairs a track name with a :class:`PayloadCodec`. Pass the :class:`TypedTrack` wherever a track
name goes: ``register_track(Chat)`` returns a :class:`TypedTrackWriter` with ``write_value``, and
``subscribe(namespace, Chat, TypedSubscriptionHandlers(on_value=...))`` delivers decoded values. A typed track is a
track name, never a namespace; the namespace is given as before. See the "Typed tracks" section of
``spec/behavior.md``.

::

    Chat = define_track("chat", json_codec(ChatMessage.model_validate))
    writer = publisher.register_track(Chat)
    await writer.write_value(ChatMessage(text="hi"))
"""

from __future__ import annotations

import dataclasses
import json
import logging
from collections.abc import AsyncIterator, Callable, Sequence
from dataclasses import dataclass
from typing import Any, Generic, Protocol, TypeVar, overload

from moq_core import KeyValuePair, MoqtObject, ObjectStatus

from ._subscription import synchronous_callback
from ._validation import track_name
from ._write_slot import RelayGroupWriter, RelayTrackWriter
from .payload import _reject_constant

T = TypeVar("T")

_log = logging.getLogger("caprid_relay")


class PayloadCodec(Protocol[T]):
    """How one track's values become object payloads and back.

    ``encode`` runs before anything is written, so an exception from it leaves the writer usable. ``decode`` runs on
    each normal object a typed reader receives; an exception from it skips that object and goes to
    ``on_decode_error``. Status-only objects (an end of group or track) never reach ``decode``.
    """

    def encode(self, value: T, /) -> bytes:
        """Turn one value into an object payload."""
        ...

    def decode(self, payload: bytes, /) -> T:
        """Turn one object payload back into a value, or raise."""
        ...


@dataclass(frozen=True, slots=True)
class TypedTrack(Generic[T]):
    """A track name and the codec for its payloads. Create one with :func:`define_track`.

    Pass it wherever a live track name goes (``register_track``, ``subscribe``, ``subscribe_switchable``, ``want``).
    It is a track name, not a namespace.
    """

    name: str
    """The track name."""
    codec: PayloadCodec[T]
    """The codec for the track's payloads."""

    def read(self, obj: MoqtObject) -> T:
        """Decode one normal object's payload: the typed path for ``subscribe_events`` and ``track_source``.

        A status-only object (an end of group or track) carries no value and raises ``TypeError``; check
        ``obj.status == "normal"`` first. An exception from the codec propagates.
        """
        if obj.status != "normal":
            raise TypeError("A status-only object carries no value")
        return self.codec.decode(obj.payload)


def define_track(name: str, codec: PayloadCodec[T]) -> TypedTrack[T]:
    """Define a typed track: ``name`` checked as any track name, and ``codec`` for its payloads.

    ``codec`` needs callable ``encode`` and ``decode``; :func:`json_codec` makes one for JSON payloads.
    """
    checked = track_name(name)
    if not callable(getattr(codec, "encode", None)) or not callable(getattr(codec, "decode", None)):
        raise TypeError("codec must have callable encode and decode")
    return TypedTrack(checked, codec)


def _json_default(value: object) -> object:
    """What ``json.dumps`` makes of a value it does not know: a pydantic model's JSON dump, a dataclass's fields."""
    dump = getattr(value, "model_dump", None)
    if callable(dump):
        return dump(mode="json")
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return dataclasses.asdict(value)
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")


@dataclass(frozen=True, slots=True)
class _JsonCodec(Generic[T]):
    parse: Callable[[Any], T] | None

    def encode(self, value: T, /) -> bytes:
        # As write_json encodes, plus models and dataclasses, which parse functions commonly return.
        text = json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"), default=_json_default)
        return text.encode("utf-8")

    def decode(self, payload: bytes, /) -> T:
        value = json.loads(payload.decode("utf-8"), parse_constant=_reject_constant)
        return value if self.parse is None else self.parse(value)


@overload
def json_codec() -> PayloadCodec[Any]: ...
@overload
def json_codec(parse: Callable[[Any], T], /) -> PayloadCodec[T]: ...
def json_codec(parse: Callable[[Any], Any] | None = None, /) -> PayloadCodec[Any]:
    """A codec for compact UTF-8 JSON payloads, encoded as ``write_json`` encodes and decoded as ``read_json`` decodes.

    ``parse`` checks the decoded JSON and returns the value, or raises: ``Model.model_validate`` with pydantic, or a
    plain function. Without it the value is the decoded JSON, typed ``Any``. Encoding also takes what ``parse``
    commonly returns: a pydantic model is written as its JSON-mode ``model_dump()``, and a dataclass as its fields.
    """
    if parse is not None and not callable(parse):
        raise TypeError("parse must be callable")
    return _JsonCodec(parse)


class TypedGroupWriter(Generic[T]):
    """An open group on a typed track: a :class:`RelayGroupWriter` that also writes values.

    Create one with :meth:`TypedTrackWriter.open_group`. Every other member behaves as on the group writer.
    """

    __slots__ = ("_group", "_track")

    def __init__(self, group: RelayGroupWriter, track: TypedTrack[T]) -> None:
        self._group = group
        self._track = track

    @property
    def group_id(self) -> int:
        """The group's ID."""
        return self._group.group_id

    @property
    def closed(self) -> bool:
        """True once the group was FINed or reset; no further objects can be written."""
        return self._group.closed

    @property
    def namespace(self) -> tuple[str, ...]:
        """The namespace the group goes out on, as :attr:`RelayGroupWriter.namespace` says."""
        return self._group.namespace

    @property
    def object_count(self) -> int:
        """Objects accepted by the transport so far."""
        return self._group.object_count

    @property
    def _moved_off(self) -> bool:
        """A supervised group's rotation marker, which the frame writer reads to ask for the next generation's
        keyframe."""
        return bool(getattr(self._group, "_moved_off", False))

    async def write_value(self, value: T, *, properties: Sequence[KeyValuePair] | None = None) -> None:
        """Encode ``value`` with the track's codec and append it as one object. An encoding error leaves the group
        usable."""
        await self._group.write(self._track.codec.encode(value), properties=properties)

    async def write(
        self, payload: bytes, *, properties: Sequence[KeyValuePair] | None = None, status: ObjectStatus = "normal"
    ) -> None:
        """Append one object of raw bytes, as :meth:`RelayGroupWriter.write` does."""
        await self._group.write(payload, properties=properties, status=status)

    async def write_text(
        self, text: str, *, properties: Sequence[KeyValuePair] | None = None, status: ObjectStatus = "normal"
    ) -> None:
        """Append UTF-8 text, as :meth:`RelayGroupWriter.write_text` does."""
        await self._group.write_text(text, properties=properties, status=status)

    async def write_json(
        self, value: object, *, properties: Sequence[KeyValuePair] | None = None, status: ObjectStatus = "normal"
    ) -> None:
        """Append JSON, as :meth:`RelayGroupWriter.write_json` does."""
        await self._group.write_json(value, properties=properties, status=status)

    async def close(self) -> None:
        """FIN the group, as :meth:`RelayGroupWriter.close` does."""
        await self._group.close()

    def abort(self, reason: BaseException | None = None) -> None:
        """Reset the group, as :meth:`RelayGroupWriter.abort` does."""
        self._group.abort(reason)


class TypedTrackWriter(Generic[T]):
    """The writer ``register_track`` returns for a :class:`TypedTrack`: the track's writer plus :meth:`write_value`.

    Every other member behaves as on :class:`RelayTrackWriter` (or the supervised publisher's writer it wraps).
    """

    __slots__ = ("_track", "_writer")

    def __init__(self, writer: RelayTrackWriter, track: TypedTrack[T]) -> None:
        self._writer = writer
        self._track = track

    @property
    def track(self) -> TypedTrack[T]:
        """The typed track this writer was registered for."""
        return self._track

    @property
    def name(self) -> str:
        """The registered track name."""
        return self._writer.name

    @property
    def has_demand(self) -> bool:
        """Whether the relay currently has an upstream subscription for this track; see
        :attr:`RelayTrackWriter.has_demand`."""
        return self._writer.has_demand

    @property
    def closed(self) -> bool:
        """True once the track ended; see :attr:`RelayTrackWriter.closed`."""
        return self._writer.closed

    def demand_changes(self) -> AsyncIterator[bool]:
        """Iterate relay demand, as :meth:`RelayTrackWriter.demand_changes` does."""
        return self._writer.demand_changes()

    async def write_value(self, value: T, *, properties: Sequence[KeyValuePair] | None = None) -> None:
        """Encode ``value`` with the track's codec and send it as one object, as :meth:`RelayTrackWriter.write` sends
        bytes. The value is encoded before anything else, so an encoding error leaves the writer usable."""
        await self._writer.write(self._track.codec.encode(value), properties=properties)

    async def write(self, payload: bytes, *, properties: Sequence[KeyValuePair] | None = None) -> None:
        """Send one object of raw bytes, as :meth:`RelayTrackWriter.write` does."""
        await self._writer.write(payload, properties=properties)

    async def write_text(self, text: str, *, properties: Sequence[KeyValuePair] | None = None) -> None:
        """Send UTF-8 text, as :meth:`RelayTrackWriter.write_text` does."""
        await self._writer.write_text(text, properties=properties)

    async def write_json(self, value: object, *, properties: Sequence[KeyValuePair] | None = None) -> None:
        """Send JSON, as :meth:`RelayTrackWriter.write_json` does."""
        await self._writer.write_json(value, properties=properties)

    async def open_group(
        self, payload: bytes | None = None, *, properties: Sequence[KeyValuePair] | None = None
    ) -> TypedGroupWriter[T]:
        """Open a multi-object group, as :meth:`RelayTrackWriter.open_group` does; its writer also writes values."""
        return TypedGroupWriter(await self._writer.open_group(payload, properties=properties), self._track)

    def close(self) -> None:
        """End the track, as :meth:`RelayTrackWriter.close` does."""
        self._writer.close()

    def abort(self, reason: BaseException | None = None) -> None:
        """End the track as failed, as :meth:`RelayTrackWriter.abort` does."""
        self._writer.abort(reason)


def _value_delivery(
    track: TypedTrack[Any],
    on_object: Callable[..., object] | None,
    on_value: Callable[..., object] | None,
    on_decode_error: Callable[..., object] | None,
) -> Callable[..., object] | None:
    """One ``on_object`` that reports the object, then decodes a normal one and reports its value or decode error.

    Extra arguments (a switchable's track) go on to every callback. Each callback is checked and guarded at once, as
    the handlers' other callbacks are. Without ``on_value`` and ``on_decode_error`` nothing decodes, and the object
    callback is returned as it was.
    """
    for name, callback in (("on_value", on_value), ("on_decode_error", on_decode_error)):
        if callback is not None and not callable(callback):
            raise TypeError(f"{name} must be callable")
    if on_value is None and on_decode_error is None:
        return on_object
    if on_object is not None and not callable(on_object):
        raise TypeError("on_object must be callable")
    object_callback = None if on_object is None else synchronous_callback("on_object", on_object)
    value_callback = None if on_value is None else synchronous_callback("on_value", on_value)
    error_callback = None if on_decode_error is None else synchronous_callback("on_decode_error", on_decode_error)
    codec = track.codec
    name = track.name

    def deliver(obj: MoqtObject, *rest: object) -> None:
        try:
            if object_callback is not None:
                object_callback(obj, *rest)
        except Exception:
            # The value is still delivered, but on_object's error is the one that propagates.
            try:
                decode(obj, rest)
            except Exception:
                _log.exception("on_value raised after on_object raised")
            raise
        # A cancellation (or other BaseException) from on_object propagates untouched, without delivery.
        decode(obj, rest)

    def decode(obj: MoqtObject, rest: tuple[object, ...]) -> None:
        # A status object (an end of group or track) carries no value.
        if obj.status != "normal":
            return
        try:
            value = codec.decode(obj.payload)
        except Exception as error:
            if error_callback is not None:
                error_callback(error, obj, *rest)
            else:
                _log.warning(
                    "An object on track %r did not decode (group %d, object %d); skipped",
                    name,
                    obj.group_id,
                    obj.object_id,
                    exc_info=error,
                )
            return
        if value_callback is not None:
            value_callback(value, obj, *rest)

    return deliver


def _typed_name(track: object) -> tuple[str, TypedTrack[Any] | None]:
    """The track name a call admits, and the typed track when it was given one.

    A ``TypedTrack`` is a public frozen dataclass, so the name is rechecked: a directly constructed one
    with an invalid name is rejected the same way a plain invalid name is, at every entry point.
    """
    if isinstance(track, TypedTrack):
        return track_name(track.name), track
    return track_name(track), None


__all__ = [
    "PayloadCodec",
    "TypedGroupWriter",
    "TypedTrack",
    "TypedTrackWriter",
    "define_track",
    "json_codec",
]
