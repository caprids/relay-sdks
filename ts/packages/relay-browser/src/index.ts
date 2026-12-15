/**
 * `@caprid/relay-browser` provides browser media on Relay (spec/media-layer.md, "Browser broadcasts").
 * `watchBroadcast` plays a broadcast back. It reads the broadcast's catalog, lists its feeds and their renditions, and
 * plays the feeds the application asks for with WebCodecs and Web Audio on one playout clock, across restarts,
 * generations and rendition switches. It borrows a supervised subscriber from `@caprid/relay`, which the application
 * installs alongside.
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
 * @packageDocumentation
 */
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
