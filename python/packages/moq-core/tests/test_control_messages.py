from collections.abc import Callable
from typing import Any, cast

import pytest

from moq_core.bytes import ByteReader, ByteWriter, utf8_encode
from moq_core.control_messages import (
    MESSAGE_TYPE,
    MOQT_PROTOCOL_ID,
    MOQT_PROTOCOL_IDS,
    PARAMETER_TYPE,
    PUBLISH_DONE_STATUS,
    REQUEST_ERROR_CODE,
    SETUP_OPTION,
    AbsoluteLocationFilter,
    ControlMessage,
    ControlMessageDeframer,
    ControlMessageFrame,
    Fetch,
    FetchOk,
    Goaway,
    KeyValuePair,
    Location,
    LocationFilter,
    MessageParameters,
    MoqtProtocolId,
    NextObjectFilter,
    NoLocationFilter,
    PublishDone,
    PublishNamespace,
    PublishStateNotify,
    RangeFilter,
    RelativeGroupFilter,
    RequestError,
    RequestOk,
    Setup,
    Subscribe,
    SubscribeOk,
    SubscribeTracks,
    decode_control_message,
    decode_key_value_pairs,
    decode_location_filter,
    decode_message_parameters,
    encode_control_message,
    encode_fetch,
    encode_fetch_ok,
    encode_goaway,
    encode_key_value_pairs,
    encode_location_filter,
    encode_message_parameters,
    encode_publish_done,
    encode_publish_namespace,
    encode_publish_state_notify,
    encode_request_error,
    encode_request_ok,
    encode_request_update,
    encode_setup,
    encode_subscribe,
    encode_subscribe_ok,
    encode_subscribe_tracks,
    is_retryable_publish_done_status,
    is_retryable_request_error_code,
)
from moq_core.errors import IncompleteInputError, MoqtProtocolError
from moq_core.varint import encode_varint


def decode_all(data: bytes) -> list[ControlMessage]:
    return [decode_control_message(frame) for frame in ControlMessageDeframer().push(data)]


def encode_parameters(parameters: MessageParameters, protocol: MoqtProtocolId = MOQT_PROTOCOL_ID) -> bytes:
    writer = ByteWriter()
    encode_message_parameters(writer, parameters, protocol)
    return writer.to_bytes()


class TestControlMessageDeframer:
    def test_reassembles_messages_split_across_arbitrary_chunk_boundaries(self) -> None:
        encoded = encode_subscribe(
            Subscribe(request_id=0, track_namespace=["live", "a"], track_name="video")
        ) + encode_goaway(250)

        # Split at every possible boundary and confirm both frames come out.
        for split in range(1, len(encoded)):
            deframer = ControlMessageDeframer()
            frames = [*deframer.push(encoded[:split]), *deframer.push(encoded[split:])]

            assert len(frames) == 2
            assert frames[0].type == MESSAGE_TYPE.SUBSCRIBE
            assert frames[1].type == MESSAGE_TYPE.GOAWAY
            assert deframer.pending_bytes == 0

    def test_yields_one_frame_per_push_when_messages_arrive_whole(self) -> None:
        deframer = ControlMessageDeframer()

        assert len(deframer.push(encode_goaway(0))) == 1
        assert len(deframer.push(encode_publish_done(0x2, 5, "track ended"))) == 1


class TestEncodeSubscribe:
    def test_round_trips_through_the_decoder(self) -> None:
        parameters = MessageParameters(
            subscriber_priority=16, group_order="ascending", location_filter=NextObjectFilter(), forward=1
        )
        request = Subscribe(
            request_id=4, track_namespace=["live", "stream1"], track_name="catalog", parameters=parameters
        )

        assert decode_all(encode_subscribe(request)) == [request]

    def test_round_trips_the_canonical_current_group_join(self) -> None:
        # Next Object plus a StartGroup=1 fill.
        parameters = MessageParameters(
            location_filter=NextObjectFilter(),
            fill_parameters=MessageParameters(location_filter=RelativeGroupFilter(groups_before_next=1)),
        )
        request = Subscribe(request_id=0, track_namespace=["live"], track_name="video", parameters=parameters)

        assert decode_all(encode_subscribe(request)) == [request]

    def test_rejects_empty_namespace_fields(self) -> None:
        with pytest.raises(MoqtProtocolError):
            encode_subscribe(Subscribe(request_id=0, track_namespace=[""], track_name="t"))


class TestEncodeFetch:
    def test_round_trips_a_fetch_whose_range_rides_in_location_filter(self) -> None:
        request = Fetch(
            request_id=2,
            track_namespace=["live"],
            track_name="video",
            parameters=MessageParameters(
                location_filter=AbsoluteLocationFilter(start=Location(10, 0), end_group_delta=2)
            ),
        )

        assert decode_all(encode_fetch(request)) == [request]

    def test_round_trips_an_unfiltered_fetch(self) -> None:
        # The whole track up to Largest Object.
        request = Fetch(request_id=6, track_namespace=["live"], track_name="catalog")

        [decoded] = decode_all(encode_fetch(request))
        assert decoded == request
        assert isinstance(decoded, Fetch)
        assert decoded.parameters == MessageParameters()


class TestEncodeSubscribeOk:
    def test_round_trips_alias_parameters_and_track_properties(self) -> None:
        [message] = decode_all(
            encode_subscribe_ok(
                7, MessageParameters(expires=30_000, largest_object=Location(41, 12)), [KeyValuePair(0x02, 1)]
            )
        )

        assert message == SubscribeOk(
            track_alias=7,
            parameters=MessageParameters(expires=30_000, largest_object=Location(41, 12)),
            track_properties=[KeyValuePair(0x02, 1)],
        )


class TestEncodePublishDone:
    def test_round_trips_a_counted_stream_total(self) -> None:
        [message] = decode_all(encode_publish_done(PUBLISH_DONE_STATUS.TRACK_ENDED, 5, "ended"))

        assert message == PublishDone(status_code=PUBLISH_DONE_STATUS.TRACK_ENDED, stream_count=5, reason="ended")

    def test_reads_the_2_64_minus_1_could_not_count_sentinel_as_none(self) -> None:
        # Status, then the 9-byte varint 0xFF..FF (2^64-1), then an empty reason.
        body = bytes([PUBLISH_DONE_STATUS.GOING_AWAY, *([0xFF] * 9), 0x00])
        message = decode_control_message(ControlMessageFrame(MESSAGE_TYPE.PUBLISH_DONE, body))

        assert message == PublishDone(status_code=PUBLISH_DONE_STATUS.GOING_AWAY, stream_count=None, reason="")

    def test_reads_any_other_9_byte_count_as_a_number(self) -> None:
        # One bit short of the sentinel: a real (if absurd) count, exact in Python.
        body = bytes([PUBLISH_DONE_STATUS.GOING_AWAY, 0xFF, 0x80, *([0xFF] * 7), 0x00])
        message = decode_control_message(ControlMessageFrame(MESSAGE_TYPE.PUBLISH_DONE, body))

        assert isinstance(message, PublishDone)
        assert message.stream_count == 0x80FFFFFFFFFFFFFF

    def test_encodes_a_none_count_back_to_the_sentinel(self) -> None:
        message = PublishDone(status_code=PUBLISH_DONE_STATUS.GOING_AWAY, stream_count=None, reason="")

        assert decode_all(encode_control_message(message)) == [message]


class TestEncodePublishStateNotify:
    def test_round_trips_the_changed_parameters(self) -> None:
        parameters = MessageParameters(
            largest_object=Location(9, 4), location_filter=RelativeGroupFilter(groups_before_next=0)
        )

        assert decode_all(encode_publish_state_notify(parameters)) == [PublishStateNotify(parameters=parameters)]


class TestEncodeRequestError:
    def test_round_trips_code_retry_interval_and_reason(self) -> None:
        [message] = decode_all(encode_request_error(REQUEST_ERROR_CODE.DOES_NOT_EXIST, "no such track", 1500))

        assert message == RequestError(
            error_code=REQUEST_ERROR_CODE.DOES_NOT_EXIST, retry_interval=1500, reason="no such track"
        )


class TestEncodeRequestOk:
    @pytest.mark.parametrize("protocol", MOQT_PROTOCOL_IDS)
    def test_round_trips_track_properties_and_a_largest_object_through_the_decoder(
        self, protocol: MoqtProtocolId
    ) -> None:
        # TRACK_STATUS_OK (§9.13): the parameters carry LARGEST_OBJECT, the properties end the message.
        properties = [KeyValuePair(13, b"\x01\x02"), KeyValuePair(8, 1_000_000), KeyValuePair(14, 16)]
        parameters = MessageParameters(largest_object=Location(group=3, object=1))

        encoded = encode_request_ok(parameters, protocol, track_properties=properties)

        frames = ControlMessageDeframer().push(encoded)
        assert len(frames) == 1
        decoded = decode_control_message(frames[0], protocol)
        assert isinstance(decoded, RequestOk)
        assert decoded.parameters.largest_object == Location(group=3, object=1)
        # The encoder sorts the pairs by type.
        assert decoded.track_properties == sorted(properties, key=lambda pair: pair.type)

    @pytest.mark.parametrize("protocol", MOQT_PROTOCOL_IDS)
    def test_adds_no_bytes_for_empty_track_properties(self, protocol: MoqtProtocolId) -> None:
        parameters = MessageParameters(largest_object=Location(group=3, object=1))

        assert encode_request_ok(parameters, protocol, track_properties=[]) == encode_request_ok(parameters, protocol)
        assert decode_all(encode_request_ok(None, protocol)) == [RequestOk()]


class TestEncodeSetup:
    def test_round_trips_setup_options_as_generic_key_value_pairs(self) -> None:
        [message] = decode_all(
            encode_setup(
                [
                    KeyValuePair(SETUP_OPTION.MAX_REQUEST_UPDATES, 3),
                    KeyValuePair(SETUP_OPTION.MOQT_IMPLEMENTATION, utf8_encode("spf-test")),
                ]
            )
        )

        assert isinstance(message, Setup)
        # Serialized in ascending type order regardless of input order.
        assert [option.type for option in message.options] == [
            SETUP_OPTION.MOQT_IMPLEMENTATION,
            SETUP_OPTION.MAX_REQUEST_UPDATES,
        ]
        assert message.options[1].value == 3

    def test_names_the_max_age_setup_option_in_the_extension_range(self) -> None:
        assert SETUP_OPTION.MAX_AGE == 0x915C4
        [message] = decode_all(encode_setup([KeyValuePair(SETUP_OPTION.MAX_AGE, 1)]))
        assert isinstance(message, Setup)
        assert message.options == [KeyValuePair(SETUP_OPTION.MAX_AGE, 1)]


class TestEncodeGoaway:
    def test_encodes_a_zero_length_uri_and_round_trips_the_timeout(self) -> None:
        assert decode_all(encode_goaway(500)) == [Goaway(new_session_uri="", timeout=500)]


class TestEncodePublishNamespace:
    def test_round_trips_through_the_decoder(self) -> None:
        request = PublishNamespace(request_id=1, track_namespace=["anon"], parameters=MessageParameters(forward=1))

        assert decode_all(encode_publish_namespace(request)) == [request]


class TestEncodeSubscribeTracks:
    def test_round_trips_through_the_decoder_as_a_subscribe_tracks_kind(self) -> None:
        request = SubscribeTracks(
            request_id=1, track_namespace_prefix=["live"], parameters=MessageParameters(forward=1)
        )

        assert decode_all(encode_subscribe_tracks(request)) == [request]

    def test_round_trips_with_no_parameters_and_a_zero_field_prefix(self) -> None:
        request = SubscribeTracks(request_id=5, track_namespace_prefix=[])

        assert decode_all(encode_subscribe_tracks(request)) == [request]

    def test_encodes_0x51_on_the_wire_byte_for_byte(self) -> None:
        # type 0x51 (varint), 16-bit length, request id 1, prefix count 0, parameter count 0.
        request = SubscribeTracks(request_id=1, track_namespace_prefix=[])
        assert list(encode_subscribe_tracks(request)) == [0x51, 0x00, 0x03, 0x01, 0x00, 0x00]


class TestDecodeControlMessage:
    def test_raises_for_unknown_message_types(self) -> None:
        with pytest.raises(MoqtProtocolError):
            decode_control_message(ControlMessageFrame(0x99, b""))

    def test_raises_when_the_body_has_trailing_bytes(self) -> None:
        # GOAWAY body: uri length 0, timeout 0, plus a stray trailing byte.
        with pytest.raises(MoqtProtocolError):
            decode_control_message(ControlMessageFrame(MESSAGE_TYPE.GOAWAY, bytes([0, 0, 0xAB])))

    def test_raises_a_protocol_error_for_a_truncated_body(self) -> None:
        # PUBLISH_NAMESPACE body cut short: request id, then no namespace. The read past the frame
        # must be normalized so malformed frames terminate the session.
        with pytest.raises(MoqtProtocolError):
            decode_control_message(ControlMessageFrame(MESSAGE_TYPE.PUBLISH_NAMESPACE, bytes([0x01])))

        # A namespace field whose declared length overruns the frame.
        body = ByteWriter()
        body.write_varint(1)  # request id
        body.write_varint(1)  # field count
        body.write_varint(10)  # field length, followed by only 2 bytes
        body.write_bytes(utf8_encode("ab"))

        with pytest.raises(MoqtProtocolError):
            decode_control_message(ControlMessageFrame(MESSAGE_TYPE.PUBLISH_NAMESPACE, body.to_bytes()))


class TestEncodeMessageParameters:
    def test_round_trips_every_supported_parameter(self) -> None:
        parameters = MessageParameters(
            object_delivery_timeout=100,
            subgroup_delivery_timeout=200,
            authorization_tokens=[utf8_encode("tok-a"), utf8_encode("tok-b")],
            expires=60_000,
            largest_object=Location(100, 3),
            forward=0,
            subscriber_priority=200,
            location_filter=AbsoluteLocationFilter(start=Location(5, 1), end_group_delta=4),
            group_order="descending",
            fill_parameters=MessageParameters(
                fill_timeout=500,
                subscriber_priority=8,
                location_filter=RelativeGroupFilter(groups_before_next=1),
                group_order="ascending",
            ),
            new_group_request=42,
            include_properties=0,
        )

        assert decode_message_parameters(ByteReader(encode_parameters(parameters))) == parameters

    def test_encodes_max_age_as_a_bare_varint_after_a_three_byte_type(self) -> None:
        # 0x915C6 is a 3-byte varint (leading ones: 110xxxxx), 500 a 2-byte one.
        assert encode_varint(PARAMETER_TYPE.MAX_AGE) == bytes([0xC9, 0x15, 0xC6])
        assert encode_varint(500) == bytes([0x81, 0xF4])

        wire = bytes([0x01, 0xC9, 0x15, 0xC6, 0x81, 0xF4])
        parameters = MessageParameters(max_age=500)
        assert encode_parameters(parameters) == wire
        assert decode_message_parameters(ByteReader(wire)) == parameters

    def test_sorts_max_age_after_the_draft_22_parameters(self) -> None:
        parameters = MessageParameters(max_age=7, subscriber_priority=9, include_properties=0)
        assert decode_message_parameters(ByteReader(encode_parameters(parameters))) == parameters

        reader = ByteReader(encode_parameters(parameters))
        assert reader.read_varint() == 3
        assert [reader.read_varint(), reader.read_uint8()] == [PARAMETER_TYPE.SUBSCRIBER_PRIORITY, 9]
        assert [reader.read_varint(), reader.read_uint8()] == [PARAMETER_TYPE.INCLUDE_PROPERTIES - 0x20, 0]
        assert [reader.read_varint(), reader.read_varint()] == [PARAMETER_TYPE.MAX_AGE - 0x35, 7]

    @pytest.mark.parametrize("max_age", [0, 1, 2**53 - 1])
    def test_round_trips_max_age_across_its_range(self, max_age: int) -> None:
        parameters = MessageParameters(max_age=max_age)
        assert decode_message_parameters(ByteReader(encode_parameters(parameters))) == parameters

    @pytest.mark.parametrize("max_age", [2**53, 2**64 - 1, -1, True, 1.5, "500"])
    def test_refuses_to_encode_a_max_age_outside_0_to_2_53_minus_1(self, max_age: object) -> None:
        with pytest.raises(ValueError, match="max_age"):
            encode_parameters(MessageParameters(max_age=cast(Any, max_age)))

    @pytest.mark.parametrize("value", [2**53, 2**64 - 1])
    def test_rejects_a_decoded_max_age_above_2_53_minus_1_as_a_protocol_error(self, value: int) -> None:
        writer = ByteWriter()
        writer.write_varint(1)
        writer.write_varint(PARAMETER_TYPE.MAX_AGE)
        writer.write_varint(value)

        with pytest.raises(MoqtProtocolError, match="MAX_AGE"):
            decode_message_parameters(ByteReader(writer.to_bytes()))

    def test_frames_active_count_as_a_bare_varint_and_decodes_it_from_a_request_ok(self) -> None:
        assert SETUP_OPTION.ACTIVE_COUNT == 0x40B64
        assert PARAMETER_TYPE.ACTIVE_COUNT == 0x40B66
        assert encode_parameters(MessageParameters(active_count=3)) == bytes([0x01, 0xC4, 0x0B, 0x66, 0x03])
        assert decode_all(encode_request_ok(MessageParameters(active_count=3))) == [
            RequestOk(parameters=MessageParameters(active_count=3), track_properties=[])
        ]

    @pytest.mark.parametrize(
        "encoded",
        [
            pytest.param(lambda: encode_subscribe_ok(1, MessageParameters(active_count=0)), id="SUBSCRIBE_OK"),
            pytest.param(lambda: encode_request_update(2, MessageParameters(active_count=0)), id="REQUEST_UPDATE"),
        ],
    )
    def test_refuses_active_count_outside_a_request_ok_as_an_unknown_parameter_type(
        self, encoded: Callable[[], bytes]
    ) -> None:
        with pytest.raises(MoqtProtocolError, match="unknown message parameter type"):
            decode_all(encoded())

    def test_refuses_active_count_in_a_bare_parameter_list(self) -> None:
        with pytest.raises(MoqtProtocolError, match="unknown message parameter type"):
            decode_message_parameters(ByteReader(encode_parameters(MessageParameters(active_count=0))))

    def test_raises_on_an_unknown_parameter_type(self) -> None:
        # Hand-craft: 1 parameter, type 0x99 (unknown).
        writer = ByteWriter()
        writer.write_varint(1)
        writer.write_varint(0x99)

        with pytest.raises(MoqtProtocolError):
            decode_message_parameters(ByteReader(writer.to_bytes()))

    def test_frames_largest_object_as_bare_varints_with_moq_relay_0_14_17(self) -> None:
        # Upstream draft-20 vector from moq-dev/moq#3561, independent of our encoder.
        wire = bytes([0x01, 0x09, 0x80, 0xFF, 0x80, 0x80])
        parameters = MessageParameters(largest_object=Location(255, 128))
        assert encode_parameters(parameters) == wire
        assert decode_message_parameters(ByteReader(wire)) == parameters

    @pytest.mark.parametrize("wire", [b"\x01\x09", b"\x01\x09\x80", b"\x01\x09\x01", b"\x01\x09\x01\x80"])
    def test_rejects_truncated_largest_object(self, wire: bytes) -> None:
        with pytest.raises(MoqtProtocolError):
            decode_control_message(ControlMessageFrame(type=MESSAGE_TYPE.SUBSCRIBE_OK, body=b"\x07" + wire))

    @pytest.mark.parametrize(
        ("group", "object_id", "location_bytes"),
        [(0, 0, [0, 0]), (1, 2, [1, 2]), (255, 128, [0x80, 0xFF, 0x80, 0x80])],
    )
    def test_subscribe_ok_largest_object_with_following_fields(
        self, group: int, object_id: int, location_bytes: list[int]
    ) -> None:
        # Alias 7; Largest Object, delta 1 => Fill Timeout (0x0a); track property type 2, value 1.
        body = bytes([7, 2, 9, *location_bytes, 1, 5, 2, 1])
        wire = bytes([4, 0, len(body)]) + body
        parameters = MessageParameters(largest_object=Location(group, object_id), fill_timeout=5)
        properties = [KeyValuePair(2, 1)]
        assert decode_all(wire) == [SubscribeOk(track_alias=7, parameters=parameters, track_properties=properties)]
        assert encode_subscribe_ok(7, parameters, properties) == wire
        with pytest.raises(MoqtProtocolError):
            decode_control_message(ControlMessageFrame(type=MESSAGE_TYPE.SUBSCRIBE_OK, body=body + b"\x00"))

    def test_frames_include_properties_as_a_raw_byte_and_rejects_other_values(self) -> None:
        # §9.20.21 and moq-relay 0.17.0: a uint8 with no Length.
        assert list(encode_parameters(MessageParameters(include_properties=0))) == [0x01, 0x35, 0x00]

        reader = ByteReader(bytes([0x01, 0x35, 0x00]))
        assert decode_message_parameters(reader) == MessageParameters(include_properties=0)
        assert reader.remaining == 0

        with pytest.raises(MoqtProtocolError, match="INCLUDE_PROPERTIES"):
            decode_message_parameters(ByteReader(bytes([0x01, 0x35, 0x02])))

    def test_encodes_fill_parameters_as_a_nested_parameter_list(self) -> None:
        encoded = encode_parameters(
            MessageParameters(
                fill_parameters=MessageParameters(location_filter=RelativeGroupFilter(groups_before_next=1))
            )
        )

        # count 1, type 0x23, length 4, then the nested list: count 1, type 0x21, Location Filter Type 0x01
        # (Relative Start), StartGroup 1. The draft-20 spelling is the same bytes: length 1, then StartGroup 1.
        assert list(encoded) == [0x01, 0x23, 0x04, 0x01, 0x21, 0x01, 0x01]

    def test_rejects_parameters_outside_table_6_inside_fill_parameters_on_both_sides(self) -> None:
        # Decode: FILL_PARAMETERS whose nested list carries FORWARD (0x10).
        writer = ByteWriter()
        writer.write_varint(1)
        writer.write_varint(PARAMETER_TYPE.FILL_PARAMETERS)
        writer.write_varint(3)
        writer.write_varint(1)  # nested count
        writer.write_varint(PARAMETER_TYPE.FORWARD)
        writer.write_uint8(1)

        with pytest.raises(MoqtProtocolError, match="FILL_PARAMETERS"):
            decode_message_parameters(ByteReader(writer.to_bytes()))

        # Encode: a range filter type the fill scope excludes (TRACK_PROPERTY_FILTER).
        with pytest.raises(MoqtProtocolError, match="FILL_PARAMETERS"):
            encode_parameters(
                MessageParameters(
                    fill_parameters=MessageParameters(
                        range_filters=[RangeFilter(PARAMETER_TYPE.TRACK_PROPERTY_FILTER, b"")]
                    )
                )
            )


FILTERS: list[LocationFilter] = [
    NoLocationFilter(),
    NextObjectFilter(),
    RelativeGroupFilter(groups_before_next=0),
    RelativeGroupFilter(groups_before_next=1),
    RelativeGroupFilter(groups_before_next=5),
    AbsoluteLocationFilter(start=Location(3, 9)),
    AbsoluteLocationFilter(start=Location(3, 9), end_group_delta=0),
    AbsoluteLocationFilter(start=Location(3, 9), end_group_delta=2, end_object=7),
]


class TestEncodeLocationFilter:
    @pytest.mark.parametrize("protocol", MOQT_PROTOCOL_IDS)
    def test_round_trips_every_filter_shape(self, protocol: MoqtProtocolId) -> None:
        for location_filter in FILTERS:
            assert (
                decode_location_filter(encode_location_filter(location_filter, protocol), protocol) == location_filter
            )

    @pytest.mark.parametrize("protocol", MOQT_PROTOCOL_IDS)
    def test_round_trips_every_filter_shape_as_a_parameter_nested_in_fill_parameters_too(
        self, protocol: MoqtProtocolId
    ) -> None:
        for location_filter in FILTERS:
            parameters = MessageParameters(
                location_filter=location_filter,
                group_order="ascending",
                fill_parameters=MessageParameters(location_filter=location_filter, group_order="descending"),
            )
            reader = ByteReader(encode_parameters(parameters, protocol))

            assert decode_message_parameters(reader, protocol) == parameters
            assert reader.remaining == 0

    def test_defaults_to_draft_22(self) -> None:
        assert MOQT_PROTOCOL_ID == "moqt-22"
        assert list(encode_location_filter(NextObjectFilter())) == [0x05]

    def test_opens_with_the_location_filter_type_on_draft_22(self) -> None:
        # §9.20.9, Table 6.
        def encode(location_filter: LocationFilter) -> list[int]:
            return list(encode_location_filter(location_filter, "moqt-22"))

        assert encode(NoLocationFilter()) == [0x00]
        assert encode(RelativeGroupFilter(groups_before_next=1)) == [0x01, 1]
        assert encode(AbsoluteLocationFilter(start=Location(3, 9))) == [0x02, 3, 9]
        assert encode(AbsoluteLocationFilter(start=Location(3, 9), end_group_delta=2)) == [0x03, 3, 9, 2]
        assert encode(AbsoluteLocationFilter(start=Location(3, 9), end_group_delta=2, end_object=7)) == [
            0x04,
            3,
            9,
            2,
            7,
        ]
        assert encode(NextObjectFilter()) == [0x05]
        # Draft-22 has a spelling for an open-ended absolute {0,0}, so it is not normalized away.
        assert encode(AbsoluteLocationFilter(start=Location(0, 0))) == [0x02, 0, 0]

    def test_writes_the_draft_22_parameter_without_a_length_prefix(self) -> None:
        # count 1, type 0x21, Location Filter Type 0x05 (Next Object), and nothing else.
        assert list(encode_parameters(MessageParameters(location_filter=NextObjectFilter()), "moqt-22")) == [
            0x01,
            0x21,
            0x05,
        ]
        # A following parameter's delta comes straight after the filter's last field.
        parameters = MessageParameters(
            location_filter=AbsoluteLocationFilter(start=Location(3, 9)), group_order="descending"
        )
        assert list(encode_parameters(parameters, "moqt-22")) == [0x02, 0x21, 0x02, 3, 9, 0x01, 0x02]

    def test_selects_the_meaning_by_field_count_on_draft_20(self) -> None:
        # Draft-20 §5.1.2.
        def encode(location_filter: LocationFilter) -> list[int]:
            return list(encode_location_filter(location_filter, "moqt-20"))

        assert encode(NoLocationFilter()) == []
        assert encode(RelativeGroupFilter(groups_before_next=1)) == [1]
        assert encode(NextObjectFilter()) == [0, 0]
        assert encode(AbsoluteLocationFilter(start=Location(3, 9))) == [3, 9]
        assert encode(AbsoluteLocationFilter(start=Location(3, 9), end_group_delta=2, end_object=7)) == [3, 9, 2, 7]
        # The draft-20 parameter is length-prefixed.
        assert list(encode_parameters(MessageParameters(location_filter=NextObjectFilter()), "moqt-20")) == [
            0x01,
            0x21,
            0x02,
            0,
            0,
        ]

    def test_normalizes_an_open_ended_absolute_zero_to_no_filter_on_draft_20(self) -> None:
        # Rather than the Next Object spelling.
        assert list(encode_location_filter(AbsoluteLocationFilter(start=Location(0, 0)), "moqt-20")) == []
        # Bounded, {0,0} is a real absolute start.
        assert list(
            encode_location_filter(AbsoluteLocationFilter(start=Location(0, 0), end_group_delta=3), "moqt-20")
        ) == [0, 0, 3]

    @pytest.mark.parametrize("protocol", MOQT_PROTOCOL_IDS)
    def test_rejects_an_end_object_without_an_end_group(self, protocol: MoqtProtocolId) -> None:
        with pytest.raises(MoqtProtocolError):
            encode_location_filter(AbsoluteLocationFilter(start=Location(1, 0), end_object=4), protocol)

    def test_rejects_an_unknown_location_filter_type_on_draft_22(self) -> None:
        with pytest.raises(MoqtProtocolError, match="Location Filter Type"):
            decode_location_filter(bytes([0x06]), "moqt-22")

        with pytest.raises(MoqtProtocolError):
            decode_message_parameters(ByteReader(bytes([0x01, 0x21, 0x06])), "moqt-22")

    def test_rejects_a_draft_22_filter_missing_the_fields_its_type_selects_or_with_bytes_left_over(self) -> None:
        with pytest.raises(IncompleteInputError):
            decode_location_filter(bytes([0x04, 3, 9, 2]), "moqt-22")

        with pytest.raises(MoqtProtocolError):
            decode_location_filter(bytes([0x05, 0]), "moqt-22")

        with pytest.raises(MoqtProtocolError):
            decode_control_message(
                ControlMessageFrame(MESSAGE_TYPE.REQUEST_UPDATE, bytes([2, 1, 0x21, 0x03, 3, 9])), "moqt-22"
            )

    def test_rejects_more_than_four_fields_on_draft_20(self) -> None:
        with pytest.raises(MoqtProtocolError):
            decode_location_filter(bytes([1, 2, 3, 4, 5]), "moqt-20")

    @pytest.mark.parametrize(("protocol", "prefix"), [("moqt-22", [0x03]), ("moqt-20", [])])
    def test_rejects_an_end_group_past_the_supported_range(self, protocol: MoqtProtocolId, prefix: list[int]) -> None:
        writer = ByteWriter()

        for byte in prefix:
            writer.write_varint(byte)

        writer.write_varint(2**64 - 1)
        writer.write_varint(0)
        writer.write_varint(1)

        with pytest.raises(MoqtProtocolError):
            decode_location_filter(writer.to_bytes(), protocol)


class TestEncodeFetchOk:
    def test_round_trips_and_rejects_end_of_track_values_other_than_0_and_1(self) -> None:
        not_ended = encode_fetch_ok(False, Location(3, 9))
        ended = encode_fetch_ok(True, Location(3, 9))

        assert decode_all(not_ended) == [FetchOk(end_of_track=False, end_location=Location(3, 9))]
        assert decode_all(ended) == [FetchOk(end_of_track=True, end_location=Location(3, 9))]

        # The end-of-track byte is the single position where the two differ.
        offset = next(index for index, (a, b) in enumerate(zip(not_ended, ended, strict=True)) if a != b)
        invalid = bytearray(not_ended)
        invalid[offset] = 2

        with pytest.raises(MoqtProtocolError):
            decode_all(bytes(invalid))


class TestEncodeKeyValuePairs:
    def test_delta_encodes_types_and_round_trips_even_odd_values(self) -> None:
        pairs = [KeyValuePair(0x02, 7), KeyValuePair(0x07, utf8_encode("bytes")), KeyValuePair(0x08, 1_000_000)]
        writer = ByteWriter()
        encode_key_value_pairs(writer, pairs)
        encoded = writer.to_bytes()

        # First delta is the absolute type (0x02), then 5, then 1.
        assert encoded[0] == 0x02
        assert decode_key_value_pairs(ByteReader(encoded), len(encoded)) == pairs

    def test_rejects_values_of_the_wrong_shape_for_the_type_parity(self) -> None:
        with pytest.raises(MoqtProtocolError, match="varint value"):
            encode_key_value_pairs(ByteWriter(), [KeyValuePair(0x02, b"bytes")])
        with pytest.raises(MoqtProtocolError, match="byte value"):
            encode_key_value_pairs(ByteWriter(), [KeyValuePair(0x03, 7)])


class TestIsRetryableRequestErrorCode:
    def test_keeps_transient_state_shaped_failures_retryable(self) -> None:
        for code in (
            REQUEST_ERROR_CODE.DOES_NOT_EXIST,
            REQUEST_ERROR_CODE.TIMEOUT,
            REQUEST_ERROR_CODE.INTERNAL_ERROR,
            REQUEST_ERROR_CODE.GOING_AWAY,
            REQUEST_ERROR_CODE.EXCESSIVE_LOAD,
            # EXPIRED_AUTH_TOKEN has its own refresh path; the generic classifier must not preempt it.
            REQUEST_ERROR_CODE.EXPIRED_AUTH_TOKEN,
        ):
            assert is_retryable_request_error_code(code)

    def test_treats_request_shaped_rejections_as_permanent(self) -> None:
        for code in (
            REQUEST_ERROR_CODE.UNAUTHORIZED,
            REQUEST_ERROR_CODE.MALFORMED_AUTH_TOKEN,
            REQUEST_ERROR_CODE.NOT_SUPPORTED,
            REQUEST_ERROR_CODE.MALFORMED_TRACK,
            REQUEST_ERROR_CODE.INVALID_FILTER,
            REQUEST_ERROR_CODE.REDIRECT,
        ):
            assert not is_retryable_request_error_code(code)

    def test_degrades_unknown_codes_to_retryable(self) -> None:
        assert is_retryable_request_error_code(0x7FFF)


class TestIsRetryablePublishDoneStatus:
    def test_keeps_publisher_relay_life_cycle_ends_retryable(self) -> None:
        for status in (
            PUBLISH_DONE_STATUS.TRACK_ENDED,
            PUBLISH_DONE_STATUS.GOING_AWAY,
            PUBLISH_DONE_STATUS.TOO_FAR_BEHIND,
            0x7FFF,
        ):
            assert is_retryable_publish_done_status(status)

    def test_treats_auth_shaped_and_malformed_track_ends_as_permanent(self) -> None:
        for status in (
            PUBLISH_DONE_STATUS.UNAUTHORIZED,
            PUBLISH_DONE_STATUS.EXPIRED,
            PUBLISH_DONE_STATUS.MALFORMED_TRACK,
        ):
            assert not is_retryable_publish_done_status(status)


class TestEncodeControlMessage:
    def test_round_trips_every_message_kind(self) -> None:
        # The generic encoder is the inverse of the decoder for every variant, including the ones the
        # per-message helpers do not spell out (redirects, a non-empty GOAWAY URI, PUBLISH_SKIPPED).
        from moq_core.control_messages import (
            Namespace,
            NamespaceDone,
            Publish,
            PublishSkipped,
            Redirect,
            RequestOk,
            RequestUpdate,
            SubscribeNamespace,
            SubscribeTracks,
            TrackStatus,
        )

        messages: list[ControlMessage] = [
            Setup(options=[KeyValuePair(SETUP_OPTION.MAX_REQUEST_UPDATES, 2)]),
            Goaway(new_session_uri="https://relay2.example.com/moq", timeout=1000),
            Subscribe(request_id=0, track_namespace=["a"], track_name="b"),
            TrackStatus(request_id=2, track_namespace=["a"], track_name="b"),
            Fetch(request_id=4, track_namespace=["a"], track_name="b"),
            SubscribeNamespace(request_id=1, track_namespace_prefix=["a"]),
            SubscribeTracks(request_id=3, track_namespace_prefix=["a"]),
            SubscribeOk(track_alias=3, track_properties=[KeyValuePair(0x08, 90_000)]),
            RequestOk(parameters=MessageParameters(expires=1)),
            RequestError(
                error_code=REQUEST_ERROR_CODE.REDIRECT,
                retry_interval=5,
                reason="moved",
                redirect=Redirect(connect_uri="https://other.example.com", track_namespace=["x"], track_name="y"),
            ),
            RequestUpdate(request_id=6, parameters=MessageParameters(forward=0)),
            PublishStateNotify(parameters=MessageParameters(largest_object=Location(1, 2))),
            PublishDone(status_code=PUBLISH_DONE_STATUS.TRACK_ENDED, stream_count=3, reason="done"),
            Publish(request_id=7, track_namespace=["a"], track_name="b", track_alias=9),
            PublishNamespace(request_id=9, track_namespace=["a"]),
            FetchOk(end_of_track=True, end_location=Location(5, 6)),
            Namespace(track_namespace_suffix=["s"]),
            NamespaceDone(track_namespace_suffix=["s"]),
            PublishSkipped(track_namespace_suffix=["s"], track_name="t"),
        ]

        for message in messages:
            assert decode_all(encode_control_message(message)) == [message], message.kind
