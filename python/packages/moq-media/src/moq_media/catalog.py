"""Independent MSF draft-01 catalog construction and reading."""

from __future__ import annotations

import base64
import json
import math
import re
from collections.abc import Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Literal, TypedDict

from .h264 import avc_codec_string, correct_avc_level
from .loc import AUDIO_TRACK, MEDIA_TIMELINE_TRACK, VIDEO_TRACK

MSF_CATALOG_VERSION = "draft-01"


@dataclass(frozen=True, slots=True, kw_only=True)
class VideoTrackInfo:
    """The video track :func:`build_msf_catalog` describes.

    An ``avc1`` or ``avc3`` track needs non-empty ``init_data``: the codec string's profile and level
    come from the avcC, and :func:`build_msf_catalog` raises ``ValueError`` without it. Build the
    catalog once the encoder or demuxer has produced the decoder config. An avcC whose level H.264
    does not define is advertised with the lowest level that fits ``width``, ``height`` and
    ``framerate`` (60 fps when ``None``), as :func:`correct_avc_level` returns it; without ``width``
    and ``height`` the builder raises ``ValueError``. Fields left as ``None`` are omitted from the
    catalog.
    """

    name: str = VIDEO_TRACK
    codec: str
    """WebCodecs registry codec string, e.g. ``avc1.42E01F``."""
    width: int | None = None
    height: int | None = None
    framerate: float | None = None
    bitrate: int | None = None
    init_data: bytes | None = None
    """Decoder configuration (avcC for ``avc1``), emitted inline as ``initDataList``.

    Required, and non-empty, for ``avc1`` and ``avc3``."""
    label: str | None = None
    """A human-readable label for the track (msf-01 §5.2.10), such as "Overhead camera view".

    ``publishBroadcast`` in ``@caprid/relay-browser`` writes the track's feed name here."""
    render_group: int = 1
    """Render group (msf-01 §5.2.11): tracks sharing one play together on one timeline.

    Give a second source, such as a screen share and its audio, its own."""
    alt_group: int | None = None
    """Alternate group (msf-01 §5.2.12): alternate versions of the same content, such as simulcast layers.

    A viewer subscribes to one member. Members share a role and a render group."""


@dataclass(frozen=True, slots=True, kw_only=True)
class AudioTrackInfo:
    """The audio track :func:`build_msf_catalog` describes. Fields left as ``None`` are omitted.

    Opus, the default codec, needs nothing else: it declares 48 kHz and defaults to stereo. Any other
    codec, such as AAC (``mp4a.40.2``), must give ``samplerate`` and ``channel_config``, since Opus's
    values would misconfigure its decoder; construction raises ``ValueError`` without them.
    """

    name: str = AUDIO_TRACK
    codec: str = "opus"
    samplerate: int | None = None
    """Output sample rate (msf-01 §5.2.20) in Hz. Opus always declares 48000, whatever is given here."""
    channel_config: str | None = None
    """Channel config (msf-01 §5.2.21), e.g. ``"1"`` or ``"5.1"``. Default ``"2"`` for Opus."""
    bitrate: int | None = None
    init_data: bytes | None = None
    """Decoder configuration, emitted inline as ``initDataList``."""
    label: str | None = None
    """A human-readable label for the track (msf-01 §5.2.10), such as "Overhead camera view".

    ``publishBroadcast`` in ``@caprid/relay-browser`` writes the track's feed name here."""
    render_group: int = 1
    """Render group (msf-01 §5.2.11): tracks sharing one play together on one timeline.

    Give a second source, such as a screen share and its audio, its own."""
    alt_group: int | None = None
    """Alternate group (msf-01 §5.2.12): alternate versions of the same content, such as simulcast layers.

    A viewer subscribes to one member. Members share a role and a render group."""

    def __post_init__(self) -> None:
        if self.codec != "opus" and (self.samplerate is None or not self.channel_config):
            raise ValueError(f"{self.codec} audio needs samplerate and channel_config; only Opus has defaults")


@dataclass(frozen=True, slots=True, kw_only=True)
class DataTrackInfo:
    """A non-media track :func:`build_msf_catalog` lists by name and role only."""

    name: str
    role: str | None = None
    """Must not be a media role (``video``, ``audio``, ``caption`` and the like)."""


@dataclass(frozen=True, slots=True, kw_only=True)
class MediaTimelineTrackInfo:
    """The Media Timeline track (msf-01 §7) :func:`build_msf_catalog` announces.

    See ``spec/media-layer.md``.
    """

    name: str = MEDIA_TIMELINE_TRACK
    depends: Sequence[str] | None = None
    """The video and audio tracks the timeline applies to (msf-01 §7.2); its locations point into the first.

    Default: the first video track followed by the first audio track, whichever the catalog has."""


_MEDIA_ROLES = frozenset({"video", "audio", "caption", "subtitle", "audiodescription", "signlanguage"})


def _prune(entry: dict[str, object]) -> dict[str, object]:
    return {key: value for key, value in entry.items() if value is not None}


def _is_group_number(value: object) -> bool:
    return value is None or (isinstance(value, int) and not isinstance(value, bool) and 0 <= value <= 2**53 - 1)


def build_msf_catalog(
    namespace: Sequence[str],
    *,
    video: VideoTrackInfo | None = None,
    audio: AudioTrackInfo | None = None,
    media: Sequence[VideoTrackInfo | AudioTrackInfo] = (),
    data: Sequence[DataTrackInfo] = (),
    media_timeline: MediaTimelineTrackInfo | None = None,
    generated_at_ms: int | None = None,
) -> bytes:
    """The independent MSF catalog JSON for a live LOC broadcast, byte-compatible with the Video.js parser.

    The catalog leaves ``isComplete`` out: msf-01 §5.1.3 forbids it while false, and once present it can
    never be removed. End a broadcast with :func:`build_msf_end_catalog`.

    ``video`` and ``audio`` are shorthand for one-entry ``media`` lists, listed first. ``media`` lists
    further video and audio tracks in order: simulcast layers sharing an ``alt_group``, or several
    sources in their own render groups. Every media entry carries its render group (default 1); the
    builder sets no target latency or buffer, which §5.2.8 and §5.2.9 require to be identical across
    a render group.
    """
    if isinstance(namespace, str):
        raise ValueError("namespace must be a sequence of fields, not a string")
    if not namespace or any(not part or "/" in part for part in namespace):
        raise ValueError("catalog namespace fields must be non-empty and contain no slash")
    media_tracks = [track for track in (video, audio, *media) if track is not None]
    if any(not isinstance(track, (VideoTrackInfo, AudioTrackInfo)) for track in media_tracks):
        raise ValueError("media tracks must be VideoTrackInfo or AudioTrackInfo")
    descriptions = [*media_tracks, *([media_timeline] if media_timeline is not None else []), *data]
    names = [track.name for track in descriptions]
    if any(not name for name in names) or len(set(names)) != len(names):
        raise ValueError("catalog track names must be non-empty and unique")
    if any(track.role in _MEDIA_ROLES for track in data):
        raise ValueError("data tracks must not use media roles")
    if any(track.label is not None and not isinstance(track.label, str) for track in media_tracks):
        raise ValueError("track labels must be strings")
    if any(not _is_group_number(track.render_group) or not _is_group_number(track.alt_group) for track in media_tracks):
        raise ValueError("render and alternate groups must be non-negative safe integers")
    alternates: dict[int, tuple[bool, int]] = {}
    for track in media_tracks:
        if track.alt_group is not None:
            grouping = (isinstance(track, VideoTrackInfo), track.render_group)
            if alternates.setdefault(track.alt_group, grouping) != grouping:
                raise ValueError("alternate group members must share a role and a render group")
    media_names = [track.name for track in media_tracks]
    default_depends = [
        first.name
        for kind in (VideoTrackInfo, AudioTrackInfo)
        if (first := next((track for track in media_tracks if isinstance(track, kind)), None)) is not None
    ]
    depends: list[str] = []
    if media_timeline is not None:
        if isinstance(media_timeline.depends, str):
            raise ValueError("media timeline depends must be a sequence of track names, not a string")
        depends = list(media_timeline.depends if media_timeline.depends is not None else default_depends)
        if not depends or len(set(depends)) != len(depends) or any(name not in media_names for name in depends):
            raise ValueError("media timeline depends must name distinct video or audio tracks of this catalog")
    namespace_text = "/".join(namespace)
    shared: dict[str, object] = {"namespace": namespace_text, "packaging": "loc", "isLive": True}
    init_data_list: list[dict[str, str]] = []
    tracks: list[dict[str, object]] = []

    def register_init_data(name: str, init_data: bytes | None) -> dict[str, object]:
        if not init_data:
            return {}

        identifier = f"{name}-init"
        init_data_list.append({"id": identifier, "type": "inline", "data": base64.b64encode(init_data).decode()})
        return {"initRef": identifier}

    for track in media_tracks:
        groups = {"renderGroup": track.render_group, "altGroup": track.alt_group}
        if isinstance(track, VideoTrackInfo):
            h264 = track.codec.split(".")[0] in {"avc1", "avc3"}
            if h264 and not track.init_data:
                raise ValueError(f"{track.codec} video needs init_data (its avcC): the codec string is derived from it")
            codec = track.codec
            init_data = track.init_data
            if h264 and init_data is not None:
                # An undefined H.264 level (Chrome on macOS writes level_idc 1 for small renditions)
                # becomes one that fits.
                init_data = correct_avc_level(
                    init_data, width=track.width or 0, height=track.height or 0, framerate=track.framerate or None
                )
                codec = track.codec.split(".")[0] + avc_codec_string(init_data)[4:]
            tracks.append(
                _prune(
                    {
                        **shared,
                        **register_init_data(track.name, init_data),
                        "name": track.name,
                        "role": "video",
                        "label": track.label,
                        **groups,
                        "codec": codec,
                        "width": track.width,
                        "height": track.height,
                        "framerate": track.framerate,
                        "bitrate": track.bitrate,
                    }
                )
            )
        else:
            tracks.append(
                _prune(
                    {
                        **shared,
                        **register_init_data(track.name, track.init_data),
                        "name": track.name,
                        "role": "audio",
                        "label": track.label,
                        **groups,
                        "codec": track.codec,
                        "samplerate": 48_000 if track.codec == "opus" else track.samplerate,
                        "channelConfig": "2" if track.channel_config is None else track.channel_config,
                        "bitrate": track.bitrate,
                    }
                )
            )

    if media_timeline is not None:
        tracks.append(
            {
                **shared,
                "packaging": "mediatimeline",
                "name": media_timeline.name,
                "role": "mediatimeline",
                "mimetype": "application/json",
                "depends": depends,
            }
        )

    for track in data:
        tracks.append(_prune({**shared, "name": track.name, "role": track.role}))

    catalog = _prune(
        {
            "version": MSF_CATALOG_VERSION,
            "generatedAt": generated_at_ms,
            "tracks": tracks,
            "initDataList": init_data_list or None,
        }
    )

    return _encode_json(catalog).encode("utf-8")


def build_msf_end_catalog(*, generated_at_ms: int | None = None) -> bytes:
    """The catalog that ends a broadcast (msf-01 §11.3): ``isComplete: true`` and no tracks.

    It commits that no track will be added and no content published, so send it only for a broadcast
    that ends on purpose, once every media track has ended (closing a track sends PUBLISH_DONE Track
    Ended), and never on a crash or lost connection.
    """
    catalog = _prune({"version": MSF_CATALOG_VERSION, "generatedAt": generated_at_ms, "isComplete": True, "tracks": []})
    return _encode_json(catalog).encode("utf-8")


def _encode_json(value: object) -> str:
    """Match JSON.stringify's number spelling as well as its compact UTF-8 string encoding."""
    if isinstance(value, dict):
        return "{" + ",".join(f"{_encode_json(key)}:{_encode_json(item)}" for key, item in value.items()) + "}"
    if isinstance(value, list):
        return "[" + ",".join(_encode_json(item) for item in value) + "]"
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        if isinstance(value, float) and not math.isfinite(value):
            raise ValueError("catalog numbers must be finite")
        if isinstance(value, int) or value.is_integer():
            if abs(value) > 2**53 - 1:
                raise ValueError("catalog integers must be safe integers")
            return str(int(value))
        # Python switches to exponent notation at 1e-4; ECMAScript does so below 1e-6.
        text = repr(value)
        if "e" in text:
            mantissa, exponent = text.split("e")
            if abs(value) >= 1e-6:
                return format(Decimal(text), "f")
            return f"{mantissa}e{int(exponent)}"
        return text
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


# ---------------------------------------------------------------------------------------------------
# Reading
# ---------------------------------------------------------------------------------------------------

# msf-01 §5.1.1: a subscriber MUST NOT parse a catalog version it does not understand. Versions follow
# the "draft-XX" convention; the bare "1" is a lenient alias deployed producers emit.
_SUPPORTED_MSF_VERSIONS = frozenset({"draft-01", "1"})


@dataclass(frozen=True, slots=True, kw_only=True)
class _MsfCatalogTrackFields:
    """The fields every track object of an independent MSF catalog (msf-01 §5.2) has, whatever its kind."""

    namespace: tuple[str, ...]
    """The track's own slash-joined ``namespace`` split into fields, else the catalog track's."""
    name: str
    packaging: str
    """Payload encapsulation as declared (``loc``, or e.g. moq-rs ``cmaf``/``legacy``); empty when absent."""
    is_live: bool
    """``False`` when absent."""
    bitrate: int | None = None
    label: str | None = None
    """Human-readable label (§5.2.10), as declared."""
    render_group: int | None = None
    """Render group (§5.2.11): tracks sharing one are meant to play together."""
    alt_group: int | None = None
    """Alternate group (§5.2.12): tracks sharing one are alternate versions of one content."""
    mimetype: str | None = None
    """MIME type (§5.2.19), e.g. ``application/json`` on a media timeline track."""
    depends: tuple[str, ...] | None = None
    """Names of the tracks this one depends on (§5.2.14), its string items only."""
    init_data: bytes | None = None
    """Decoder init data, resolved from ``initRef`` through the catalog's inline ``initDataList``."""


@dataclass(frozen=True, slots=True, kw_only=True)
class MsfVideoCatalogTrack(_MsfCatalogTrackFields):
    """A catalog track with role ``video`` and a codec: one a player can build a video decoder for.

    The audio fields are always ``None``, so they can be read before narrowing on ``kind``.
    """

    kind: Literal["video"] = field(default="video", init=False)
    """Which arm of ``MsfCatalogTrack`` this is."""
    role: Literal["video"] = field(default="video", init=False)
    codec: str
    """WebCodecs registry codec string; never empty."""
    width: int | None = None
    height: int | None = None
    framerate: float | None = None
    samplerate: None = field(default=None, init=False)
    channel_config: None = field(default=None, init=False)


@dataclass(frozen=True, slots=True, kw_only=True)
class MsfAudioCatalogTrack(_MsfCatalogTrackFields):
    """A catalog track with role ``audio`` and a codec: one a player can build an audio decoder for.

    The video fields are always ``None``, so they can be read before narrowing on ``kind``.
    """

    kind: Literal["audio"] = field(default="audio", init=False)
    """Which arm of ``MsfCatalogTrack`` this is."""
    role: Literal["audio"] = field(default="audio", init=False)
    codec: str
    """WebCodecs registry codec string; never empty."""
    samplerate: int | None = None
    channel_config: str | None = None
    width: None = field(default=None, init=False)
    height: None = field(default=None, init=False)
    framerate: None = field(default=None, init=False)


@dataclass(frozen=True, slots=True, kw_only=True)
class MsfOtherCatalogTrack(_MsfCatalogTrackFields):
    """Any other catalog track, with every field the reader understands.

    A data track, a track with another role or none, or a ``video`` or ``audio`` track that declares no
    codec (or an empty one), which no decoder can be built for.
    """

    kind: Literal["other"] = field(default="other", init=False)
    """Which arm of ``MsfCatalogTrack`` this is."""
    role: str | None = None
    """MSF role (§5.2.6) as declared, e.g. ``data``; may be ``video`` or ``audio`` on a track without a codec."""
    codec: str | None = None
    width: int | None = None
    height: int | None = None
    framerate: float | None = None
    samplerate: int | None = None
    channel_config: str | None = None


MsfCatalogTrack = MsfVideoCatalogTrack | MsfAudioCatalogTrack | MsfOtherCatalogTrack
"""One track object of an independent MSF catalog (msf-01 §5.2), as ``parse_msf_catalog`` reads it.

Narrow on ``kind`` (or ``isinstance``), not ``role``: a ``video`` or ``audio`` track that declares a
codec is an ``MsfVideoCatalogTrack`` or ``MsfAudioCatalogTrack``, with ``codec`` typed as present;
every other track, including a media track without a codec, is an ``MsfOtherCatalogTrack`` with its
declared ``role``.
"""


@dataclass(frozen=True, slots=True, kw_only=True)
class MsfCatalog:
    """An independent MSF catalog (msf-01 §5.1), as ``parse_msf_catalog`` reads it."""

    version: str
    tracks: tuple[MsfCatalogTrack, ...]
    generated_at_ms: int | None = None
    is_complete: bool = False
    """``True`` only when the catalog declares the broadcast complete (§5.1.3)."""


def parse_msf_catalog(payload: bytes, *, catalog_namespace: Sequence[str]) -> MsfCatalog:
    """Read an independent MSF catalog object's payload into its track descriptions.

    ``catalog_namespace`` is the namespace of the catalog track itself, which tracks that declare
    none inherit (§5.2.2). Raises ``ValueError`` on a payload that is not a UTF-8 JSON object, a
    missing or unsupported ``version``, a missing ``tracks`` array, or a delta update
    (``deltaUpdate``, not supported). Everything else is lenient, as msf-01 requires: unknown fields
    and fields of the wrong type are ignored, track entries without a string ``name`` are skipped,
    and packaging is returned as declared, not interpreted.
    """
    if isinstance(catalog_namespace, str):
        raise ValueError("catalog_namespace must be a sequence of fields, not a string")
    raw = json.loads(payload.decode("utf-8"), parse_constant=_reject_constant)
    if not isinstance(raw, dict):
        raise ValueError("MSF catalog is not a JSON object")
    if "deltaUpdate" in raw:
        raise ValueError("MSF delta updates are not supported")
    version = raw.get("version")
    if not isinstance(version, str):
        raise ValueError("MSF catalog is missing its version")
    if version not in _SUPPORTED_MSF_VERSIONS:
        raise ValueError(f"unsupported MSF catalog version {version}")
    entries = raw.get("tracks")
    if not isinstance(entries, list):
        raise ValueError("MSF catalog is missing its tracks array")

    init_data_list = _parse_init_data_list(raw.get("initDataList"))
    inherited = tuple(catalog_namespace)
    tracks = tuple(
        track
        for entry in entries
        if isinstance(entry, dict) and (track := _parse_track(entry, inherited, init_data_list)) is not None
    )

    return MsfCatalog(
        version=version,
        tracks=tracks,
        generated_at_ms=_integer(raw.get("generatedAt")),
        is_complete=raw.get("isComplete") is True,
    )


@dataclass(frozen=True, slots=True, kw_only=True)
class MsfTrackGroup:
    """A set of catalog tracks a viewer picks one of.

    The members of one alternate group (§5.2.12) within one render group, or a single track that
    names no alternate group.
    """

    tracks: tuple[MsfCatalogTrack, ...]
    """The members, in catalog order."""
    render_group: int | None = None
    alt_group: int | None = None
    """``None`` for a group holding exactly one track that names no alternate group."""


def group_msf_tracks(tracks: Sequence[MsfCatalogTrack]) -> tuple[MsfTrackGroup, ...]:
    """Group catalog tracks into the sets a viewer picks one track from, in order of each set's first track.

    Tracks sharing a render group and an alternate group form one set, and every other track is a
    set of its own. A viewer plays one track from each set of a render group, and moves between
    alternates with ``want(..., until=...)``.
    """
    members: list[list[MsfCatalogTrack]] = []
    alternates: dict[tuple[int | None, int], list[MsfCatalogTrack]] = {}
    for track in tracks:
        if track.alt_group is None:
            members.append([track])
        elif (key := (track.render_group, track.alt_group)) in alternates:
            alternates[key].append(track)
        else:
            members.append(alternates.setdefault(key, [track]))
    return tuple(
        MsfTrackGroup(tracks=tuple(group), render_group=group[0].render_group, alt_group=group[0].alt_group)
        for group in members
    )


_REVISION = re.compile(r"(.+)-([0-9]+)", re.DOTALL)


def _track_revision(name: str) -> tuple[str, tuple[int, str]]:
    """Return a track name's base name and a sort key for its revision.

    For example, ``video-360p-2`` is revision 2 of ``video-360p``, and a name without a trailing
    ``-<n>`` is revision 1 of itself. The key compares digit strings by value without ``int()``,
    whose digit limit a long name could pass.
    """
    match = _REVISION.fullmatch(name)
    if match is None:
        return name, (1, "1")
    digits = match[2].lstrip("0") or "0"
    return match[1], (len(digits), digits)


def find_replacement_track(current: MsfCatalogTrack, tracks: Sequence[MsfCatalogTrack]) -> MsfCatalogTrack | None:
    """Find the track in a newer catalog that replaces ``current``, a track of an older one.

    A publisher that replaces a track lists a new name in its place (msf-01 §5.3 says a changed
    track is a new Namespace|Name tuple), as a voice agent does to interrupt its own reply. While
    ``tracks`` still lists ``current``'s namespace and name the answer is ``None``. Otherwise,
    checks in this order:

    1. the first track listed with ``current``'s namespace and role whose name is ``current``'s base
       name (its name without a trailing ``-<n>``) followed by a higher revision, such as
       ``video-360p`` to ``video-360p-2`` or ``audio-2`` to ``audio-3``;
    2. when ``current`` has no ``alt_group``, the first track listed with ``current``'s namespace, role
       and render group, for publishers that name replacements another way;
    3. otherwise ``None``, meaning the track was removed rather than replaced. A rendition (a track
       with an ``alt_group``) never resolves to a sibling.
    """
    here = [track for track in tracks if track.namespace == current.namespace]
    if any(track.name == current.name for track in here):
        return None
    base, revision = _track_revision(current.name)
    for track in here:
        if track.role != current.role:
            continue
        next_base, next_revision = _track_revision(track.name)
        if next_base == base and next_revision > revision:
            return track
    if current.alt_group is not None:
        return None
    return next(
        (track for track in here if track.role == current.role and track.render_group == current.render_group), None
    )


def _reject_constant(name: str) -> object:
    # JSON.parse rejects NaN and Infinity; so does this reader.
    raise ValueError(f"MSF catalog is not valid JSON: {name}")


class _TrackFields(TypedDict):
    namespace: tuple[str, ...]
    name: str
    packaging: str
    is_live: bool
    bitrate: int | None
    label: str | None
    render_group: int | None
    alt_group: int | None
    mimetype: str | None
    depends: tuple[str, ...] | None
    init_data: bytes | None


class _VideoFields(TypedDict):
    width: int | None
    height: int | None
    framerate: float | None


class _AudioFields(TypedDict):
    samplerate: int | None
    channel_config: str | None


def _parse_track(
    raw: dict[str, object], inherited: tuple[str, ...], init_data_list: dict[str, bytes]
) -> MsfCatalogTrack | None:
    name = raw.get("name")
    if not isinstance(name, str):
        return None

    # msf-01 leaves the tuple's spelling open; this dialect (Video.js, and build_msf_catalog) joins
    # the fields with "/", which the builder therefore rejects inside a field. Empty fields are dropped.
    namespace = raw.get("namespace")
    init_ref = _string(raw.get("initRef"))
    depends = raw.get("depends")

    fields: _TrackFields = {
        "namespace": tuple(part for part in namespace.split("/") if part) if isinstance(namespace, str) else inherited,
        "name": name,
        "packaging": _string(raw.get("packaging")) or "",
        "is_live": raw.get("isLive") is True,
        "bitrate": _integer(raw.get("bitrate")),
        "label": _string(raw.get("label")),
        "render_group": _integer(raw.get("renderGroup")),
        "alt_group": _integer(raw.get("altGroup")),
        "mimetype": _string(raw.get("mimetype")),
        "depends": tuple(name for name in depends if isinstance(name, str)) if isinstance(depends, list) else None,
        "init_data": None if init_ref is None else init_data_list.get(init_ref),
    }
    video: _VideoFields = {
        "width": _integer(raw.get("width")),
        "height": _integer(raw.get("height")),
        "framerate": _number(raw.get("framerate")),
    }
    audio: _AudioFields = {
        "samplerate": _integer(raw.get("samplerate")),
        "channel_config": _string(raw.get("channelConfig")),
    }
    role = _string(raw.get("role"))
    codec = _string(raw.get("codec"))

    # A media track is typed as one only when a decoder can be built for it; without a codec it is kept as other.
    if codec and role == "video":
        return MsfVideoCatalogTrack(**fields, codec=codec, **video)
    if codec and role == "audio":
        return MsfAudioCatalogTrack(**fields, codec=codec, **audio)
    return MsfOtherCatalogTrack(**fields, role=role, codec=codec, **video, **audio)


def _parse_init_data_list(raw: object) -> dict[str, bytes]:
    init_data: dict[str, bytes] = {}
    if not isinstance(raw, list):
        return init_data
    for entry in raw:
        if not isinstance(entry, dict):
            continue
        identifier, kind, data = entry.get("id"), entry.get("type", "inline"), entry.get("data")
        if isinstance(identifier, str) and isinstance(data, str) and kind == "inline":
            init_data[identifier] = _forgiving_base64(data)
    return init_data


_BASE64 = re.compile(r"[A-Za-z0-9+/]*")


def _forgiving_base64(text: str) -> bytes:
    """Decode base64 as the WHATWG ``atob`` does: ASCII whitespace ignored, padding optional."""
    data = re.sub(r"[\t\n\f\r ]", "", text)
    if len(data) % 4 == 0:
        data = data.removesuffix("==") if data.endswith("==") else data.removesuffix("=")
    if len(data) % 4 == 1 or not _BASE64.fullmatch(data):
        raise ValueError("MSF catalog init data is not base64")
    return base64.b64decode(data + "=" * (-len(data) % 4))


def _string(value: object) -> str | None:
    return value if isinstance(value, str) else None


def _number(value: object) -> float | None:
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else None


def _integer(value: object) -> int | None:
    """Counts (pixels, bits per second, hertz, milliseconds) are read only when integral."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if isinstance(value, float) and not value.is_integer():
        return None
    return int(value)
