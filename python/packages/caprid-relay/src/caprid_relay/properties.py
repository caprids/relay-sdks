"""Typed constructors and readers for track and object properties (``spec/behavior.md``, "Typed properties").

A property's type fixes the form of its value: an even type carries an integer, an odd type bytes. A hand-built
``KeyValuePair`` stays accepted wherever these are.
"""

from __future__ import annotations

from collections.abc import Iterable

from moq_core import KeyValuePair, int_property

from ._validation import DEFAULT_PUBLISHER_PRIORITY, property_pair


def prop_int(type: int, value: int) -> KeyValuePair:
    """An integer property. The type must be even and the value a non-negative integer, or this raises ``TypeError``."""
    if _is_int(type) and type % 2 != 0:
        raise TypeError(f"Property type {_hex(type)} is odd, so it carries bytes: use prop_bytes")
    return property_pair(type, value, "Property")


def prop_bytes(type: int, value: bytes | bytearray | memoryview) -> KeyValuePair:
    """A byte property holding a copy of ``value``. The type must be odd, or this raises ``TypeError``.

    A value over 65535 bytes is a ``ValueError``.
    """
    if _is_int(type) and type % 2 == 0:
        raise TypeError(f"Property type {_hex(type)} is even, so it carries an integer: use prop_int")
    return property_pair(type, value, "Property")


def publisher_priority_of(properties: Iterable[KeyValuePair]) -> int | None:
    """A track's Default Publisher Priority (0x0E), lower being more urgent, or ``None`` when it declares none."""
    return int_property(properties, DEFAULT_PUBLISHER_PRIORITY)


def _is_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _hex(type: int) -> str:
    return f"0x{type:02X}"
