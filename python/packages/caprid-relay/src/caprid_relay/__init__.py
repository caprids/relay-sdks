"""Relay Python SDK.

Owns the Relay product API and authentication convention, built on ``moq_core``. The default
transport is native QUIC through aioquic (``caprid_relay.quic``), which reaches a relay natively with no
browser; ``create_transport`` swaps in another implementation of the same seam.

The public names are the rows of ``spec/vocabulary.md``, pinned by ``tests/test_exports.py``. From
the core this package re-exports exactly what ``@caprid/relay`` re-exports, plus ``Closed``; every
other protocol type (location filters, fetch, track status, the constants) is imported from
``moq_core``, a declared dependency.
"""

from moq_core import (
    Closed,
    Goaway,
    KeyValuePair,
    LocationFilter,
    MessageParameters,
    MoqtObject,
    MoqTrackSource,
    MoqtTransport,
    PublishDone,
    RequestError,
    SubscribeOk,
    Subscription,
    SubscriptionHandlers,
    bytes_property,
    int_property,
)

from ._awaitable import RelayAwaitable
from ._subscription import RelaySubscription, SubscriptionEnd, SubscriptionEndKind
from ._supervision import SupervisedStatus, SupervisionBackoff
from ._supervisor import SupervisedPublication
from ._validation import DEFAULT_PUBLISHER_PRIORITY, Namespace
from ._write_slot import OBJECT_DELIVERY_TIMEOUT, SUBGROUP_DELIVERY_TIMEOUT
from .cancellation import CancellationToken, Cancelled
from .connect import RelaySubscriber, RelaySubscriptionHandlers, TypedSubscriptionHandlers, connect_relay_subscriber
from .connect_session import ConnectingTransport, Framing, RelayCredential, RelayTransportFactory
from .errors import RelayError, RelayErrorCode, RelayErrorPhase
from .namespace_events import SNAPSHOT_LIMIT, SNAPSHOT_QUIET, NamespaceEvent, NamespaceEvents
from .payload import read_json, read_text
from .properties import prop_bytes, prop_int, publisher_priority_of
from .publish import RelayGroupWriter, RelayPublication, RelayPublisher, RelayTrackWriter, connect_relay_publisher
from .publishing_roots import PublishingRoot, PublishingRoots, PublishingRootsChange, PublishingRootsHandlers
from .relay_session import RelaySession, connect_relay
from .room_endpoint import DEFAULT_ENDPOINT, room_endpoint
from .subscription_events import (
    GoawayEvent,
    ObjectEvent,
    PublisherDoneEvent,
    StateNotifyEvent,
    SubgroupEndEvent,
    SubgroupResetEvent,
    SubscribedEvent,
    SubscriptionConnectionClosedError,
    SubscriptionEvent,
    SubscriptionEvents,
    SubscriptionOverflowError,
    SubscriptionRequestError,
    UpdateOkEvent,
)
from .supervised_publisher import PublisherGeneration, SupervisedPublisher, connect_supervised_publisher
from .supervised_relay import SupervisedRelay, connect_supervised_relay
from .supervised_subscriber import (
    RestartReason,
    SupervisedSubscriber,
    TypedWantHandlers,
    WantHandlers,
    WantSwitchedInfo,
    connect_supervised_subscriber,
)
from .switchable import SwitchableHandlers, SwitchableSubscription, SwitchedInfo, TypedSwitchableHandlers
from .typed_track import PayloadCodec, TypedGroupWriter, TypedTrack, TypedTrackWriter, define_track, json_codec

__all__ = [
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
    "MessageParameters",
    "MoqTrackSource",
    "MoqtObject",
    "MoqtTransport",
    "Namespace",
    "NamespaceEvent",
    "NamespaceEvents",
    "ObjectEvent",
    "PayloadCodec",
    "PublishDone",
    "PublisherDoneEvent",
    "PublisherGeneration",
    "PublishingRoot",
    "PublishingRoots",
    "PublishingRootsChange",
    "PublishingRootsHandlers",
    "RelayAwaitable",
    "RelayCredential",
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
    "RestartReason",
    "StateNotifyEvent",
    "SubgroupEndEvent",
    "SubgroupResetEvent",
    "SubscribeOk",
    "SubscribedEvent",
    "Subscription",
    "SubscriptionConnectionClosedError",
    "SubscriptionEnd",
    "SubscriptionEndKind",
    "SubscriptionEvent",
    "SubscriptionEvents",
    "SubscriptionHandlers",
    "SubscriptionOverflowError",
    "SubscriptionRequestError",
    "SupervisedPublication",
    "SupervisedPublisher",
    "SupervisedRelay",
    "SupervisedStatus",
    "SupervisedSubscriber",
    "SupervisionBackoff",
    "SwitchableHandlers",
    "SwitchableSubscription",
    "SwitchedInfo",
    "TypedGroupWriter",
    "TypedSubscriptionHandlers",
    "TypedSwitchableHandlers",
    "TypedTrack",
    "TypedTrackWriter",
    "TypedWantHandlers",
    "UpdateOkEvent",
    "WantHandlers",
    "WantSwitchedInfo",
    "bytes_property",
    "connect_relay",
    "connect_relay_publisher",
    "connect_relay_subscriber",
    "connect_supervised_publisher",
    "connect_supervised_relay",
    "connect_supervised_subscriber",
    "define_track",
    "int_property",
    "json_codec",
    "prop_bytes",
    "prop_int",
    "publisher_priority_of",
    "read_json",
    "read_text",
    "room_endpoint",
]
