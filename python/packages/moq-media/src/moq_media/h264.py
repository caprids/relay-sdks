"""H.264 decoder configuration and Annex B access-unit conversion."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from dataclasses import dataclass

NAL_SLICE_IDR = 5
NAL_SEI = 6
NAL_SPS = 7
NAL_PPS = 8
NAL_AUD = 9

_PARAMETER_AND_DELIMITER_NALS = frozenset({NAL_SPS, NAL_PPS, NAL_AUD})


def iter_annexb_nal_units(data: bytes) -> Iterator[bytes]:
    """Split an Annex B byte stream (3- or 4-byte start codes) into NAL units without their start codes."""
    start: int | None = None
    index = data.find(b"\x00\x00\x01")
    while index != -1:
        if start is not None:
            nal = data[start:index].rstrip(b"\x00")
            if nal:
                yield nal
        start = index + 3
        index = data.find(b"\x00\x00\x01", start)

    if start is not None:
        nal = data[start:].rstrip(b"\x00")
        if nal:
            yield nal


def nal_unit_type(nal: bytes) -> int:
    """The ``nal_unit_type`` of a NAL unit without its start code: 7 for SPS, 8 for PPS, 5 for IDR."""
    return nal[0] & 0x1F


def annexb_to_avcc(data: bytes, *, drop_parameter_sets: bool = True) -> bytes:
    """Re-frame an Annex B access unit as 4-byte-length-prefixed NAL units.

    ``avc1`` promises parameter sets out of band, so SPS/PPS (and access-unit delimiters) are dropped
    by default; they travel in the avcC instead.
    """
    out = bytearray()

    for nal in iter_annexb_nal_units(data):
        if drop_parameter_sets and nal_unit_type(nal) in _PARAMETER_AND_DELIMITER_NALS:
            continue

        out += len(nal).to_bytes(4, "big")
        out += nal

    return bytes(out)


def extract_parameter_sets(data: bytes) -> tuple[list[bytes], list[bytes]]:
    """SPS and PPS NAL units found in an Annex B byte stream (an encoder's extradata or a keyframe)."""
    sps = [nal for nal in iter_annexb_nal_units(data) if nal_unit_type(nal) == NAL_SPS]
    pps = [nal for nal in iter_annexb_nal_units(data) if nal_unit_type(nal) == NAL_PPS]
    return sps, pps


def build_avcc(sps: Sequence[bytes], pps: Sequence[bytes]) -> bytes:
    """Build an AVCDecoderConfigurationRecord (avcC) with 4-byte NAL length prefixes."""
    if not sps or not pps:
        raise ValueError("an avcC needs at least one SPS and one PPS")

    if len(sps) > 31 or len(pps) > 255:
        raise ValueError("too many SPS or PPS NAL units")
    for units, kind in ((sps, NAL_SPS), (pps, NAL_PPS)):
        if any(not nal or len(nal) > 65535 or nal_unit_type(nal) != kind for nal in units):
            raise ValueError("invalid parameter-set type or length")

    first = sps[0]
    if len(first) < 4:
        raise ValueError("SPS is too short")

    # High-family profiles need SPS-derived chroma/bit-depth extension fields.
    # This stage supports construction for Baseline, Main, and Extended only.
    if any(len(nal) < 4 or nal[1] not in (66, 77, 88) for nal in sps):
        raise ValueError("avcC construction supports only Baseline, Main, and Extended profiles")

    record = bytearray()
    record.append(1)  # configurationVersion
    record += first[1:4]  # AVCProfileIndication, profile_compatibility, AVCLevelIndication
    record.append(0xFF)  # reserved (6 bits) + lengthSizeMinusOne = 3
    record.append(0xE0 | (len(sps) & 0x1F))  # reserved (3 bits) + numOfSequenceParameterSets

    for nal in sps:
        record += len(nal).to_bytes(2, "big")
        record += nal

    record.append(len(pps) & 0xFF)

    for nal in pps:
        record += len(nal).to_bytes(2, "big")
        record += nal

    return bytes(record)


# The level_idc values H.264 defines, with each level's MaxMBPS (macroblocks per second) and MaxFS
# (macroblocks per frame), from ITU-T H.264 Table A-1. Level 1b is level_idc 9, or 11 with
# constraint_set3_flag in Baseline, Main and Extended; correction never picks it.
_AVC_LEVELS: tuple[tuple[int, int, int], ...] = (
    (10, 1485, 99),
    (11, 3000, 396),
    (12, 6000, 396),
    (13, 11880, 396),
    (20, 11880, 396),
    (21, 19800, 792),
    (22, 20250, 1620),
    (30, 40500, 1620),
    (31, 108000, 3600),
    (32, 216000, 5120),
    (40, 245760, 8192),
    (41, 245760, 8192),
    (42, 522240, 8704),
    (50, 589824, 22080),
    (51, 983040, 36864),
    (52, 2073600, 36864),
    (60, 4177920, 139264),
    (61, 8355840, 139264),
    (62, 16711680, 139264),
)
_DEFINED_LEVELS = frozenset({9, *(level for level, _, _ in _AVC_LEVELS)})
# The frame rate correct_avc_level assumes when it is not told one: overstating a level is harmless.
_ASSUMED_FRAMERATE = 60.0


def _check_avc_record(avcc: bytes) -> None:
    if len(avcc) < 4 or avcc[0] != 1:
        raise ValueError("not an AVCDecoderConfigurationRecord")


def _sps_offsets(avcc: bytes) -> list[int]:
    """Where each well-formed SPS in an avcC starts.

    An SPS opens with its NAL header, profile_idc, constraint flags and level_idc: fixed bytes that
    come before any emulation prevention, so they can be read and patched in place.
    """
    offsets: list[int] = []
    offset = 6
    count = avcc[5] & 0x1F if len(avcc) > 5 else 0
    while count > 0 and offset + 2 <= len(avcc):
        length = int.from_bytes(avcc[offset : offset + 2], "big")
        sps = offset + 2
        if length >= 4 and sps + length <= len(avcc) and nal_unit_type(avcc[sps:]) == NAL_SPS:
            offsets.append(sps)
        offset = sps + length
        count -= 1
    return offsets


def avc_codec_string(avcc: bytes) -> str:
    """The ``avc1.PPCCLL`` WebCodecs codec string an avcC declares (RFC 6381 §3.3).

    Raises ``ValueError`` on a ``level_idc`` H.264 does not define, since no decoder accepts the
    codec string it would make; :func:`correct_avc_level` replaces such a level.
    """
    _check_avc_record(avcc)
    if avcc[3] not in _DEFINED_LEVELS:
        raise ValueError(
            f"avcC declares H.264 level_idc {avcc[3]}, which H.264 does not define; correct it with correct_avc_level"
        )

    return "avc1." + "".join(f"{byte:02X}" for byte in avcc[1:4])


def correct_avc_level(avcc: bytes, *, width: int, height: int, framerate: float | None = None) -> bytes:
    """An avcC whose H.264 level is one decoders accept.

    A record whose ``level_idc`` H.264 defines comes back as is. One whose level it does not define,
    as Chrome on macOS writes for small renditions (level_idc 1), comes back as a copy carrying the
    lowest level whose frame size and macroblock rate fit ``width`` x ``height`` (coded pixels) at
    ``framerate`` (60 when ``None``), in the record's header and in every SPS it holds. Parameter sets
    repeated in the stream itself (``avc3``) are not rewritten. Raises ``ValueError`` when no level fits.
    """
    _check_avc_record(avcc)
    level = avcc[3]
    if level in _DEFINED_LEVELS:
        return avcc

    rate = _ASSUMED_FRAMERATE if framerate is None else framerate
    if not (width > 0 and height > 0 and 0 < rate < float("inf")):
        raise ValueError(f"cannot correct H.264 level_idc {level} without a positive frame size and rate")

    width_mbs = -(-width // 16)
    height_mbs = -(-height // 16)
    frame_mbs = width_mbs * height_mbs
    sps_offsets = _sps_offsets(avcc)
    # Level 11 means 1b in Baseline, Main and Extended when constraint_set3_flag is set, in the
    # header or any SPS.
    eleven_is_one_b = any(avcc[at] in (66, 77, 88) and avcc[at + 1] & 0x10 for at in (1, *(o + 1 for o in sps_offsets)))
    fit = next(
        (
            candidate
            for candidate, max_mbps, max_fs in _AVC_LEVELS
            if not (candidate == 11 and eleven_is_one_b)
            and frame_mbs <= max_fs
            and frame_mbs * rate <= max_mbps
            # Table A-1 note: neither dimension may exceed sqrt(8 * MaxFS) macroblocks.
            and max(width_mbs, height_mbs) ** 2 <= 8 * max_fs
        ),
        None,
    )
    if fit is None:
        raise ValueError(f"no H.264 level fits {width}x{height} at {rate:g} fps (avcC declares level_idc {level})")

    corrected = bytearray(avcc)
    for at in (3, *(offset + 3 for offset in sps_offsets)):
        corrected[at] = fit
    return bytes(corrected)


@dataclass(frozen=True, slots=True)
class H264Config:
    """An avc1 decoder record and the codec string derived from it."""

    avcc: bytes

    @classmethod
    def from_annexb(cls, data: bytes) -> H264Config:
        """Build the record from the SPS and PPS in Annex B bytes (an encoder's extradata or a keyframe).

        Raises ``ValueError`` as :func:`build_avcc` does.
        """
        return cls(build_avcc(*extract_parameter_sets(data)))

    @property
    def codec(self) -> str:
        """The ``avc1.PPCCLL`` codec string the record declares."""
        return avc_codec_string(self.avcc)

    def to_avcc(self, data: bytes) -> bytes:
        """Re-frame an Annex B access unit for this configuration, dropping in-band SPS/PPS and AUDs."""
        return annexb_to_avcc(data)
