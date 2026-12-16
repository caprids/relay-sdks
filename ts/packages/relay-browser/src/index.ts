/**
 * `@caprid/relay-browser` provides browser media on Relay (spec/media-layer.md, "Browser broadcasts").
 * `publishBroadcast` captures `MediaStreamTrack`s, encodes them with WebCodecs and publishes them as one broadcast that
 * survives reconnects, with a catalog naming the namespace each relay subscription arrived on. `watchBroadcast` plays a
 * broadcast back. It reads the broadcast's catalog, lists its feeds and their renditions, and plays the feeds the
 * application asks for with WebCodecs and Web Audio on one playout clock, across restarts, generations and rendition
 * switches. It borrows a supervised subscriber from `@caprid/relay`, which the application installs alongside.
 *
 * ```ts
 * import { canvasRenderer } from '@caprid/moq-media';
 * import { connectSupervisedSubscriber } from '@caprid/relay';
 * import { watchBroadcast } from '@caprid/relay-browser';
 *
 * const subscriber = await connectSupervisedSubscriber({ getToken });
 * const watcher = watchBroadcast(subscriber, ['room', 'ada'], { render: canvasRenderer(canvas), audio: { context } });
 * ```
 *
 * ```ts
 * import { connectSupervisedPublisher } from '@caprid/relay';
 * import { publishBroadcast, voiceConstraints } from '@caprid/relay-browser';
 *
 * const media = await navigator.mediaDevices.getUserMedia({ video: true, audio: voiceConstraints });
 * const publisher = await connectSupervisedPublisher({ getToken, namespace: ['room', 'ada'] });
 * const broadcast = publishBroadcast(publisher, { video: media.getVideoTracks()[0], audio: media.getAudioTracks()[0] });
 * ```
 *
 * @packageDocumentation
 */
export {
  type AudioProfile,
  type BroadcastOptions,
  type BroadcastPresence,
  type BroadcastPublisher,
  type BroadcastPublisherStats,
  type BroadcastTrackPublisher,
  type CaptureMicrophoneOptions,
  captureMicrophone,
  estimateCaptureLatencyUs,
  type FeedFailedEvent,
  type FeedInput,
  type FeedKind,
  type FeedMediaState,
  type MicrophoneBlock,
  type MicrophoneCapture,
  type PublishBroadcastOptions,
  type PublishEvent,
  type PublishEventBase,
  type PublishedFeed,
  type PublishedFeedStats,
  type PublishedKindStats,
  publishBroadcast,
  type RebuildEvent,
  type RevisionEvent,
  type VideoEncoding,
  voiceConstraints,
  voiceEncoderConfig,
} from './publish.js';
export type { BroadcastSubscriber } from './want-scope.js';
export {
  type ActiveRenditionEvent,
  type BroadcastErrorEvent,
  type BroadcastErrorKind,
  type BroadcastEvent,
  type BroadcastFeed,
  type BroadcastState,
  type BroadcastStateEvent,
  type BroadcastStats,
  type BroadcastWatcher,
  type FeedAudioOptions,
  type FeedEventBase,
  type FeedPlayOptions,
  type FeedState,
  type FeedStateEvent,
  type FeedStats,
  type FeedsEvent,
  type FirstFrameEvent,
  type FrameSizeEvent,
  type Rendition,
  type RenditionsEvent,
  type RestartEvent,
  type WaitingForGestureEvent,
  type WatchBroadcastOptions,
  watchBroadcast,
} from './watch.js';
