"""Format regressions moved from the Video.js example."""

import base64
import json
from typing import assert_type

import pytest

from moq_media import (
    AudioTrackInfo,
    VideoTrackInfo,
    annexb_to_avcc,
    avc_codec_string,
    build_avcc,
    build_msf_catalog,
    compose_player_url,
    correct_avc_level,
    encode_name_component,
    encode_namespace_name,
    extract_parameter_sets,
    iter_annexb_nal_units,
    loc_properties,
)

# Chrome on macOS encodes small renditions with level_idc 1; the avcC header and its SPS both carry it.
LEVEL_ONE = bytes.fromhex("0142c001ffe1000a6742c001da05067e784001000468ce3c80")


def _levels(avcc: bytes) -> tuple[int, int]:
    return avcc[3], avcc[8 + 3]


class TestUndefinedAvcLevel:
    def test_codec_string_refuses_it_naming_the_level(self) -> None:
        with pytest.raises(ValueError, match=r"level_idc 1\b"):
            avc_codec_string(LEVEL_ONE)

    @pytest.mark.parametrize(
        ("width", "height", "framerate", "level"),
        [
            (160, 120, 30, 0x0B),
            (160, 120, 15, 0x0A),
            (160, 120, None, 0x0C),
            (320, 180, 30, 0x0D),
            (1280, 720, 30, 0x1F),
            (1920, 1080, 60, 0x2A),
        ],
    )
    def test_picks_the_lowest_level_that_fits(
        self, width: int, height: int, framerate: float | None, level: int
    ) -> None:
        assert _levels(correct_avc_level(LEVEL_ONE, width=width, height=height, framerate=framerate)) == (level, level)

    def test_skips_level_11_when_constraint_set3_makes_it_level_1b(self) -> None:
        record = bytearray(LEVEL_ONE)
        record[2] = record[8 + 2] = 0xD0
        assert _levels(correct_avc_level(bytes(record), width=160, height=120, framerate=30)) == (0x0C, 0x0C)

    def test_skips_level_11_when_only_an_sps_sets_constraint_set3(self) -> None:
        record = bytearray(LEVEL_ONE)
        record[8 + 2] = 0xD0
        assert _levels(correct_avc_level(bytes(record), width=160, height=120, framerate=30)) == (0x0C, 0x0C)

    def test_leaves_a_defined_level_alone(self) -> None:
        avcc = bytes.fromhex("0142c014ffe1000a6742c014da05067e784001000468ce3c80")
        assert correct_avc_level(avcc, width=7680, height=4320) is avcc

    def test_throws_when_no_level_fits(self) -> None:
        with pytest.raises(ValueError, match="16384x16384"):
            correct_avc_level(LEVEL_ONE, width=16384, height=16384, framerate=30)

    def test_catalog_without_a_frame_size_cannot_correct_it(self) -> None:
        with pytest.raises(ValueError, match="level_idc 1"):
            build_msf_catalog(["ns"], video=VideoTrackInfo(codec="avc1", init_data=LEVEL_ONE))


class TestAnnexB:
    def test_splits_three_and_four_byte_start_codes(self) -> None:
        stream = b"\x00\x00\x00\x01\x67\xaa" + b"\x00\x00\x01\x68\xbb\xcc" + b"\x00\x00\x00\x01\x65\x01\x02"

        assert list(iter_annexb_nal_units(stream)) == [b"\x67\xaa", b"\x68\xbb\xcc", b"\x65\x01\x02"]

    def test_converts_an_access_unit_to_length_prefixed_nals_without_parameter_sets(self) -> None:
        stream = b"\x00\x00\x00\x01\x67\xaa" + b"\x00\x00\x00\x01\x68\xbb" + b"\x00\x00\x00\x01\x09\xf0"
        stream += b"\x00\x00\x00\x01\x06\x05\xff" + b"\x00\x00\x01\x65\x88\x84"

        assert annexb_to_avcc(stream) == b"\x00\x00\x00\x03\x06\x05\xff" + b"\x00\x00\x00\x03\x65\x88\x84"
        assert annexb_to_avcc(stream, drop_parameter_sets=False).startswith(b"\x00\x00\x00\x02\x67\xaa")

    def test_builds_an_avcc_and_derives_the_codec_string(self) -> None:
        sps = bytes.fromhex("6742c014da05067e7840000003004000000f23c5")
        pps = bytes.fromhex("68ce3c80")
        found_sps, found_pps = extract_parameter_sets(b"\x00\x00\x00\x01" + sps + b"\x00\x00\x00\x01" + pps)

        assert found_sps == [sps]
        assert found_pps == [pps]

        avcc = build_avcc(found_sps, found_pps)

        assert avcc[0] == 1
        assert avcc[1:4] == sps[1:4]
        assert avcc[4] == 0xFF  # 4-byte NAL lengths
        assert avcc[5] == 0xE1  # one SPS
        assert avcc[6:8] == len(sps).to_bytes(2, "big")
        assert avcc[8 : 8 + len(sps)] == sps
        assert avcc[8 + len(sps)] == 1  # one PPS
        assert avcc.endswith(len(pps).to_bytes(2, "big") + pps)
        # Constrained Baseline, level 2.0: profile 0x42, constraints 0xC0, level 0x14.
        assert avc_codec_string(avcc) == "avc1.42C014"

        with pytest.raises(ValueError):
            build_avcc([], [pps])


class TestCatalog:
    def test_matches_the_video_js_builder_shape(self) -> None:
        avcc = bytes.fromhex("0142c014ffe1000a6742c014da05067e784001000468ce3c80")
        document = build_msf_catalog(
            ["mattypoo", "tv"],
            video=VideoTrackInfo(
                codec="avc1.42C014", width=640, height=360, framerate=30, bitrate=1_500_000, init_data=avcc
            ),
            audio=AudioTrackInfo(bitrate=96_000),
            generated_at_ms=1_700_000_000_000,
        )
        catalog = json.loads(document)

        assert catalog["version"] == "draft-01"
        assert "isComplete" not in catalog  # msf-01 §5.1.3: a live broadcast is not complete
        assert catalog["generatedAt"] == 1_700_000_000_000
        video, audio = catalog["tracks"]
        assert video == {
            "namespace": "mattypoo/tv",
            "packaging": "loc",
            "isLive": True,
            "initRef": "video-init",
            "name": "video",
            "role": "video",
            "renderGroup": 1,
            "codec": "avc1.42C014",
            "width": 640,
            "height": 360,
            "framerate": 30,
            "bitrate": 1_500_000,
        }
        assert audio == {
            "namespace": "mattypoo/tv",
            "packaging": "loc",
            "isLive": True,
            "name": "audio",
            "role": "audio",
            "renderGroup": 1,
            "codec": "opus",
            "samplerate": 48_000,
            "channelConfig": "2",
            "bitrate": 96_000,
        }
        assert catalog["initDataList"] == [
            {"id": "video-init", "type": "inline", "data": base64.b64encode(avcc).decode()}
        ]

    def test_omits_absent_fields_and_the_init_data_list(self) -> None:
        catalog = json.loads(build_msf_catalog(["ns"], video=VideoTrackInfo(codec="vp8", width=320, height=180)))

        assert "generatedAt" not in catalog
        assert "initDataList" not in catalog
        assert "initRef" not in catalog["tracks"][0]
        assert "framerate" not in catalog["tracks"][0]


class TestLocProperties:
    def test_carries_timestamp_timescale_and_config_on_keyframes(self) -> None:
        keyframe = loc_properties(1_000_000, video_config=b"\x01\x42")
        delta = loc_properties(1_033_333)

        assert [(p.type, p.value) for p in keyframe] == [(0x10, 1_000_000), (0x08, 1_000_000), (0x0D, b"\x01\x42")]
        assert [(p.type, p.value) for p in delta] == [(0x10, 1_033_333), (0x08, 1_000_000)]


class TestPlayerUrl:
    def test_encodes_names_like_the_video_js_parser_expects(self) -> None:
        assert encode_name_component("relay_sdk") == "relay_sdk"
        assert encode_name_component("relay-sdk") == "relay.2dsdk"
        assert encode_name_component("a/b") == "a.2fb"
        assert encode_namespace_name(["mattypoo", "tv"], "catalog") == "mattypoo-tv--catalog"

    def test_composes_the_moqt_source_url_with_the_token_in_the_fragment(self) -> None:
        url = compose_player_url("https://sjc.relay.mux.global", ["mattypoo", "relay-sdk-example"], token="a b/c")

        assert url == "moqt://sjc.relay.mux.global/#msf:mattypoo-relay.2dsdk.2dexample--catalog&c4m=a%20b%2Fc"
        assert (
            compose_player_url("moqt://relay.example.com/moq?x=1", ["ns"])
            == "moqt://relay.example.com/moq?x=1#msf:ns--catalog"
        )

        with pytest.raises(ValueError):
            compose_player_url("http://relay.example.com", ["ns"])

        with pytest.raises(ValueError):
            compose_player_url("https://relay.example.com", [])


def test_alternate_group_compares_roles_not_classes() -> None:
    class Layer(VideoTrackInfo):
        __slots__ = ()

    catalog = json.loads(
        build_msf_catalog(
            ["ns"],
            media=[
                VideoTrackInfo(name="hi", codec="vp8", alt_group=1),
                Layer(name="lo", codec="vp8", alt_group=1),
            ],
        )
    )
    assert [track["altGroup"] for track in catalog["tracks"]] == [1, 1]


def test_h264_without_init_data_raises() -> None:
    with pytest.raises(ValueError, match="init_data"):
        build_msf_catalog(["ns"], video=VideoTrackInfo(codec="avc1.42E01F", width=640, height=360))
    with pytest.raises(ValueError, match="init_data"):
        build_msf_catalog(["ns"], media=[VideoTrackInfo(codec="avc3.42E01F", init_data=b"")])


def test_only_opus_has_audio_defaults() -> None:
    assert_type(AudioTrackInfo().samplerate, int | None)
    assert_type(AudioTrackInfo().channel_config, str | None)
    opus = json.loads(build_msf_catalog(["ns"], audio=AudioTrackInfo()))["tracks"][0]
    assert (opus["codec"], opus["samplerate"], opus["channelConfig"]) == ("opus", 48_000, "2")
    with pytest.raises(ValueError, match="samplerate and channel_config"):
        AudioTrackInfo(codec="mp4a.40.2")
    with pytest.raises(ValueError, match="samplerate and channel_config"):
        AudioTrackInfo(codec="mp4a.40.2", samplerate=44_100)
    aac = AudioTrackInfo(codec="mp4a.40.2", samplerate=44_100, channel_config="1")
    entry = json.loads(build_msf_catalog(["ns"], audio=aac))["tracks"][0]
    assert (entry["samplerate"], entry["channelConfig"]) == (44_100, "1")
