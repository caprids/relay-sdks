"""The public vocabulary in ``spec/vocabulary.md``, pinned so a rename in one SDK cannot land alone.

The counterpart of ``ts/scripts/check-boundaries.mjs``, which pins ``@caprid/relay``'s runtime export
list: ``__all__`` is asserted in full, every name in it must appear in the spec, and the core
re-exports must match what ``ts/src/index.ts`` re-exports from ``@caprid/moq-core``.
"""

import dataclasses
import importlib.util
import re
import types
from pathlib import Path

import pytest

import caprid_relay
import caprid_relay.diagnostics
import caprid_relay.media
import caprid_relay.quic
import moq_core
import moq_media
from caprid_relay import RelayPublisher, RelaySubscriber, RelaySubscriptionHandlers, RelayTrackWriter

REPO = Path(__file__).resolve().parents[4]

PUBLIC_NAMES = [
    "DEFAULT_ENDPOINT",
    "DEFAULT_PUBLISHER_PRIORITY",
    "OBJECT_DELIVERY_TIMEOUT",
    "SNAPSHOT_LIMIT",
    "SNAPSHOT_QUIET",
    "SUBGROUP_DELIVERY_TIMEOUT",
    "CancellationToken",
    "Cancelled",
    "Closed",
    "ConnectingTransport",
    "Framing",
    "Goaway",
    "GoawayEvent",
    "KeyValuePair",
    "LocationFilter",
    "PublishingRoot",
    "PublishingRoots",
    "PublishingRootsChange",
    "PublishingRootsHandlers",
    "MessageParameters",
    "MoqTrackSource",
    "MoqtObject",
    "MoqtTransport",
    "Namespace",
    "NamespaceEvent",
    "NamespaceEvents",
    "ObjectEvent",
    "PublishDone",
    "PublisherDoneEvent",
    "RelayError",
    "RelayErrorCode",
    "RelayErrorPhase",
    "RelayGroupWriter",
    "RelayPublication",
    "RelayPublisher",
    "RelaySession",
    "RelaySubscriber",
    "RelaySubscription",
    "RelaySubscriptionHandlers",
    "RelayTrackWriter",
    "RelayTransportFactory",
    "RequestError",
    "StateNotifyEvent",
    "SubgroupEndEvent",
    "SubgroupResetEvent",
    "SubscribeOk",
    "SubscribedEvent",
    "Subscription",
    "RelayAwaitable",
    "RelayCredential",
    "SubscriptionConnectionClosedError",
    "SubscriptionEnd",
    "SubscriptionEndKind",
    "SubscriptionEvent",
    "SubscriptionEvents",
    "SubscriptionHandlers",
    "SubscriptionOverflowError",
    "SubscriptionRequestError",
    "UpdateOkEvent",
    "PublisherGeneration",
    "RestartReason",
    "SupervisedPublication",
    "SupervisedPublisher",
    "SupervisedRelay",
    "SupervisedStatus",
    "SupervisedSubscriber",
    "SupervisionBackoff",
    "SwitchableHandlers",
    "SwitchableSubscription",
    "SwitchedInfo",
    "WantHandlers",
    "WantSwitchedInfo",
    "PayloadCodec",
    "TypedGroupWriter",
    "TypedSubscriptionHandlers",
    "TypedSwitchableHandlers",
    "TypedTrack",
    "TypedTrackWriter",
    "TypedWantHandlers",
    "define_track",
    "json_codec",
    "bytes_property",
    "connect_relay",
    "connect_relay_publisher",
    "connect_relay_subscriber",
    "connect_supervised_publisher",
    "connect_supervised_relay",
    "connect_supervised_subscriber",
    "int_property",
    "prop_bytes",
    "prop_int",
    "publisher_priority_of",
    "read_json",
    "read_text",
    "room_endpoint",
]
"""The whole public interface. A name added here needs a row in ``spec/vocabulary.md`` first."""

MEDIA_NAMES = [
    "DEFAULT_GROUP_DURATION_US",
    "CatalogService",
    "DocumentBuilder",
    "DocumentService",
    "Frame",
    "FrameOutcome",
    "FrameOutcomeKind",
    "FrameReader",
    "FrameReaderPoll",
    "FrameReaderSequencer",
    "FrameWriter",
    "LatestValueReader",
    "LatestValueStats",
    "MediaKind",
    "ReplaceableTrack",
    "TrackReplacement",
    "TypedDocumentService",
    "media_subscribe_parameters",
    "media_track_properties",
]
"""The public interface of ``caprid_relay.media``, the media policy; the root exports none of it."""

DIAGNOSTICS_NAMES = [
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
"""The public interface of ``caprid_relay.diagnostics``, client diagnostics; the root exports none of it, as
``@caprid/relay`` keeps it in the ``@caprid/relay/diagnostics`` subpath."""

QUIC_NAMES = ["connect_quic"]
"""The public interface of ``caprid_relay.quic``, the aioquic native QUIC transport: its factory, kept out of root."""


def test_all_is_exactly_the_pinned_list() -> None:
    assert sorted(caprid_relay.__all__) == sorted(PUBLIC_NAMES)
    assert len(set(caprid_relay.__all__)) == len(caprid_relay.__all__)


def test_the_media_module_is_exactly_the_pinned_list_and_stays_out_of_the_root() -> None:
    assert sorted(caprid_relay.media.__all__) == sorted(MEDIA_NAMES)
    assert not set(MEDIA_NAMES) & set(caprid_relay.__all__)

    for name in MEDIA_NAMES:
        assert hasattr(caprid_relay.media, name)


def test_the_diagnostics_module_is_exactly_the_pinned_list_and_stays_out_of_the_root() -> None:
    assert sorted(caprid_relay.diagnostics.__all__) == sorted(DIAGNOSTICS_NAMES)
    assert not set(DIAGNOSTICS_NAMES) & set(caprid_relay.__all__)

    for name in DIAGNOSTICS_NAMES:
        assert hasattr(caprid_relay.diagnostics, name)


def test_the_package_has_no_webtransport_dialing_end() -> None:
    """Native QUIC is the only dialing end (ADR 0004); the WebTransport session lives in the test helpers (#232)."""
    assert importlib.util.find_spec("caprid_relay.webtransport") is None
    assert not hasattr(caprid_relay, "connect_webtransport")


def test_the_quic_package_binds_its_factory_and_nothing_else() -> None:
    """The session and protocol classes are reached through the private submodule, and the root has none of it."""
    assert sorted(caprid_relay.quic.__all__) == sorted(QUIC_NAMES)
    bound = {
        name
        for name, value in vars(caprid_relay.quic).items()
        if not name.startswith("_") and not isinstance(value, types.ModuleType)
    }
    assert bound == set(QUIC_NAMES)
    assert not set(QUIC_NAMES) & set(caprid_relay.__all__)


def test_all_matches_the_names_the_package_binds() -> None:
    """Nothing is importable from the root without being pinned, and nothing pinned is missing."""
    bound = {
        name
        for name, value in vars(caprid_relay).items()
        if not name.startswith("_") and not isinstance(value, types.ModuleType)
    }
    assert bound == set(caprid_relay.__all__)


def test_every_export_appears_in_the_spec() -> None:
    """``spec/vocabulary.md``: a name that exists in one SDK without a row is a bug."""
    spec = (REPO / "spec" / "vocabulary.md").read_text() + (REPO / "spec" / "behavior.md").read_text()
    names = [
        *caprid_relay.__all__,
        *caprid_relay.media.__all__,
        *caprid_relay.quic.__all__,
        *caprid_relay.diagnostics.__all__,
    ]
    missing = [name for name in names if re.search(rf"\b{re.escape(name)}\b", spec) is None]
    assert missing == []


def test_core_reexports_are_exactly_what_the_typescript_sdk_reexports_plus_closed() -> None:
    """``caprid_relay`` re-exports what ``@caprid/relay`` re-exports from the core, plus ``Closed``."""
    index = (REPO / "ts" / "src" / "index.ts").read_text()
    block = re.search(r"export type \{([^}]*)\} from '@caprid/moq-core';", index)
    assert block is not None, "ts/src/index.ts no longer has a single core re-export block"
    typescript = {name.strip() for name in block.group(1).split(",") if name.strip()}
    values = re.search(r"^export \{([^}]*)\} from '@caprid/moq-core';", index, re.MULTILINE)
    if values is not None:
        # Functions are re-exported by value, and their Python names are snake_case.
        typescript |= {
            re.sub(r"(?<!^)(?=[A-Z])", "_", name.strip()).lower() for name in values.group(1).split(",") if name.strip()
        }
    python = {name for name in caprid_relay.__all__ if getattr(moq_core, name, None) is getattr(caprid_relay, name)}
    assert python == typescript | {"Closed"}


def test_the_audio_only_target_latency_is_exported_and_equals_the_typescript_constant() -> None:
    """``moq_media.AUDIO_ONLY_TARGET_LATENCY_US`` is ``@caprid/moq-media``'s constant, by name and by value (#328)."""
    clock = (REPO / "ts" / "packages" / "moq-media" / "src" / "clock.ts").read_text()
    declared = re.search(r"export const AUDIO_ONLY_TARGET_LATENCY_US = ([\d_]+);", clock)
    assert declared is not None, "ts/packages/moq-media/src/clock.ts no longer declares AUDIO_ONLY_TARGET_LATENCY_US"
    assert "AUDIO_ONLY_TARGET_LATENCY_US" in moq_media.__all__
    assert moq_media.AUDIO_ONLY_TARGET_LATENCY_US == int(declared.group(1).replace("_", "")) == 500_000


@pytest.mark.parametrize(
    ("python", "typescript", "seconds"),
    [("SNAPSHOT_QUIET", "SNAPSHOT_QUIET_MS", 0.05), ("SNAPSHOT_LIMIT", "SNAPSHOT_LIMIT_MS", 1.0)],
)
def test_the_snapshot_windows_are_exported_and_equal_the_typescript_constants(
    python: str, typescript: str, seconds: float
) -> None:
    source = (REPO / "ts" / "src" / "namespace-events.ts").read_text()
    declared = re.search(rf"export const {typescript} = ([\d_]+);", source)
    assert declared is not None, f"ts/src/namespace-events.ts no longer declares {typescript}"
    assert python in caprid_relay.__all__
    assert getattr(caprid_relay, python) == int(declared.group(1).replace("_", "")) / 1000 == seconds


def test_exports_one_entry_point_per_connection_kind_and_nothing_under_the_old_names() -> None:
    assert callable(caprid_relay.connect_relay)
    assert callable(caprid_relay.connect_relay_subscriber)
    assert callable(caprid_relay.connect_relay_publisher)
    assert not hasattr(caprid_relay, "RelayConnection")
    assert "RelayConnection" not in caprid_relay.__all__


def test_spells_subscription_events_after_what_happened_not_after_the_protocol_message() -> None:
    fields = {field.name for field in dataclasses.fields(RelaySubscriptionHandlers)}

    assert fields == {
        "on_subscribed",
        "on_error",
        "on_object",
        "on_subgroup_end",
        "on_subgroup_reset",
        "on_publisher_done",
        "on_update_ok",
        "on_state_notify",
        "on_goaway",
    }


def test_names_the_subscriber_the_publisher_and_the_track_writer_by_role_and_by_demand() -> None:
    assert isinstance(RelaySubscriber.track_source, property)
    assert isinstance(RelaySubscriber.max_age_supported, property)
    assert isinstance(RelaySubscriber.framing, property)
    assert isinstance(RelayPublisher.framing, property)
    assert callable(RelaySubscriber.subscribe_events)
    assert callable(RelaySubscriber.subscribe_switchable)
    assert callable(RelaySubscriber.namespace_events)
    assert callable(RelayPublisher.register_track)
    assert isinstance(RelayTrackWriter.has_demand, property)
    assert isinstance(RelayTrackWriter.closed, property)
    assert callable(RelayTrackWriter.demand_changes)

    for cls, old in (
        (RelaySubscriber, "tracks"),
        (RelayPublisher, "publish"),
        (RelayTrackWriter, "bound"),
        (RelayTrackWriter, "bindings"),
    ):
        assert not hasattr(cls, old), f"{cls.__name__}.{old} should not exist"
