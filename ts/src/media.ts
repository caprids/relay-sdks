/**
 * `@caprid/relay/media`: the media policy over registered tracks and subscriptions (spec/behavior.md, "Media publishing"
 * and "Media subscribing"). A frame writer maps encoded frames onto a track's groups; a catalog service and a document
 * service serve state-shaped tracks, and `mediaTrackProperties` gives a media track its default delivery timeout and publisher
 * priority; `mediaSubscribeParameters` gives a viewer's subscription to it the matching subscriber priority, and a
 * frame reader reads a subscription as frames in decode order, and a latest-value reader reads a latest-wins track as its
 * newest values. They know no format: a frame carries its own object
 * properties, a document is bytes, and the reader drives a sequencer it is given, so they pair with `@caprid/moq-media`'s
 * LOC and MSF helpers and its `FrameSequencer` without depending on them. Presence is a JSON convention of its own:
 * `publishPresence` serves a participant's document with a heartbeat, and `createPresenceView` follows everyone's under
 * a prefix as a live roster.
 *
 * ```ts
 * import { createCatalogService, createFrameWriter, mediaTrackProperties } from '@caprid/relay/media';
 *
 * const video = createFrameWriter(
 *   publisher.registerTrack({
 *     track: 'video',
 *     trackProperties: [...locTrackProperties(), ...mediaTrackProperties('video', { keyframeIntervalUs: 1_000_000 })],
 *   }),
 * );
 * const outcome = await video.write(chunkToLocFrame(chunk, { videoConfig }));
 * ```
 *
 * @packageDocumentation
 */
export {
  type CatalogService,
  type CatalogServiceOptions,
  createCatalogService,
  createDocumentService,
  type DocumentBuilder,
  type DocumentService,
  type DocumentServiceOptions,
  type ServeOptions,
  type TypedDocumentService,
} from './document-service.js';
export {
  createFrameReader,
  type FrameReader,
  type FrameReaderOptions,
  type FrameReaderSequencer,
} from './frame-reader.js';
export {
  createFrameWriter,
  DEFAULT_GROUP_DURATION_US,
  type Frame,
  type FrameGrouping,
  type FrameOutcome,
  type FrameOutcomeKind,
  type FrameWriter,
  type FrameWriterOptions,
} from './frame-writer.js';
export {
  createLatestValueReader,
  type LatestValueReader,
  type LatestValueReaderOptions,
  type LatestValueStats,
  type TypedLatestValueReaderOptions,
} from './latest-value-reader.js';
export {
  type AudioTrackPropertiesOptions,
  type MediaKind,
  type MediaTrackPropertiesBaseOptions,
  type MediaTrackPropertiesOptions,
  mediaSubscribeParameters,
  mediaTrackProperties,
  type VideoTrackPropertiesOptions,
} from './media-track-properties.js';
export {
  createPresenceView,
  PRESENCE_HEARTBEAT_MS,
  PRESENCE_TRACK,
  type PresenceChange,
  type PresenceMember,
  type PresencePublisher,
  type PresenceView,
  type PresenceViewHandlers,
  type PresenceViewOptions,
  type PublishPresenceOptions,
  type PublishTypedPresenceOptions,
  publishPresence,
  type TypedPresenceViewOptions,
} from './presence.js';
export {
  createReplaceableTrack,
  type ReplaceableTrack,
  type ReplaceableTrackCatalog,
  type ReplaceableTrackOptions,
  type TrackReplacement,
} from './replaceable-track.js';
