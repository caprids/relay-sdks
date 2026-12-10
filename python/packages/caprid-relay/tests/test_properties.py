"""Typed property constructors and readers (``spec/behavior.md``, "Typed properties")."""

from typing import assert_type

import pytest

import moq_media
from caprid_relay import (
    DEFAULT_PUBLISHER_PRIORITY,
    OBJECT_DELIVERY_TIMEOUT,
    SUBGROUP_DELIVERY_TIMEOUT,
    KeyValuePair,
    bytes_property,
    int_property,
    prop_bytes,
    prop_int,
    publisher_priority_of,
)
from caprid_relay.media import media_track_properties


def test_prop_int_builds_an_integer_property_under_an_even_type() -> None:
    assert prop_int(OBJECT_DELIVERY_TIMEOUT, 500) == KeyValuePair(0x02, 500)
    assert prop_int(SUBGROUP_DELIVERY_TIMEOUT, 0) == KeyValuePair(0x06, 0)
    assert_type(prop_int(0x10, 1), KeyValuePair)


def test_prop_bytes_copies_the_bytes_under_an_odd_type() -> None:
    backing = bytearray(b"\x09\x01\x02")
    built = prop_bytes(moq_media.LOC_VIDEO_CONFIG, memoryview(backing)[1:])
    backing[1] = 7
    assert built == KeyValuePair(0x0D, b"\x01\x02")
    assert_type(built, KeyValuePair)


def test_the_wrong_parity_is_refused_naming_the_other_constructor() -> None:
    with pytest.raises(TypeError, match=r"0x0D is odd, so it carries bytes: use prop_bytes"):
        prop_int(moq_media.LOC_VIDEO_CONFIG, 1)
    with pytest.raises(TypeError, match=r"0x10 is even, so it carries an integer: use prop_int"):
        prop_bytes(moq_media.LOC_TIMESTAMP, b"\x01")


def test_the_values_the_property_lists_refuse_are_refused_with_the_same_errors() -> None:
    with pytest.raises(TypeError):
        prop_int(-2, 1)
    with pytest.raises(TypeError):
        prop_int(0x02, -1)
    with pytest.raises(TypeError):
        prop_int(0x02, True)
    with pytest.raises(ValueError):
        prop_bytes(0x0D, bytes(0x10000))


def test_each_constructor_is_typed_to_take_only_its_own_value_form() -> None:
    with pytest.raises(TypeError):
        prop_int(0x10, b"\x01")  # ty: ignore[invalid-argument-type]
    with pytest.raises(TypeError):
        prop_bytes(0x0D, 1)  # ty: ignore[invalid-argument-type]


def test_the_readers_return_the_first_value_of_the_type_in_its_own_form() -> None:
    pairs = [KeyValuePair(0x0D, b"\x01"), KeyValuePair(0x10, 42), KeyValuePair(0x10, 43)]
    assert int_property(pairs, 0x10) == 42
    assert bytes_property(pairs, 0x0D) == b"\x01"
    assert int_property(pairs, 0x02) is None
    assert bytes_property(pairs, 0x0F) is None
    assert_type(int_property(pairs, 0x10), int | None)
    assert_type(bytes_property(pairs, 0x0D), bytes | None)


def test_the_readers_skip_a_hand_built_pair_whose_value_has_the_other_form() -> None:
    wrong = [KeyValuePair(0x10, b"\x01"), KeyValuePair(0x0D, 7), KeyValuePair(0x10, 5), KeyValuePair(0x12, True)]
    assert int_property(wrong, 0x10) == 5
    assert bytes_property(wrong, 0x0D) is None
    assert int_property(wrong, 0x12) is None


def test_publisher_priority_of_reads_the_default_publisher_priority() -> None:
    assert DEFAULT_PUBLISHER_PRIORITY == 0x0E
    assert publisher_priority_of(media_track_properties("audio")) == 16
    assert publisher_priority_of([prop_int(DEFAULT_PUBLISHER_PRIORITY, 200)]) == 200
    assert publisher_priority_of([]) is None
    assert_type(publisher_priority_of([]), int | None)


def test_the_loc_readers_read_timescale_and_video_config() -> None:
    properties = moq_media.loc_properties(1_000, timescale=90_000, video_config=b"\x01\x02")
    assert moq_media.loc_timescale(properties) == 90_000
    assert moq_media.loc_video_config(properties) == b"\x01\x02"
    assert moq_media.loc_video_config(moq_media.loc_properties(1_000)) is None
    zero_then_usable = [KeyValuePair(moq_media.LOC_TIMESCALE, 0), *moq_media.loc_track_properties(48_000)]
    assert moq_media.loc_timescale(zero_then_usable) == 48_000
    assert moq_media.loc_timescale([]) is None
    assert_type(moq_media.loc_timescale(properties), int | None)
    assert_type(moq_media.loc_video_config(properties), bytes | None)
