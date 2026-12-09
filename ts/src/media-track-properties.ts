import type { MessageParameters } from '@caprid/moq-core';
import { MAX_TIMEOUT_MS } from './connect-session.js';
import { SUBGROUP_DELIVERY_TIMEOUT } from './delivery-timeouts.js';
import type { PublishProperty } from './publish.js';
import { DEFAULT_PUBLISHER_PRIORITY, MAX_DEFAULT_PUBLISHER_PRIORITY } from './validation.js';

/** What a media track carries, which decides its default delivery timeout and priorities. */
export type MediaKind = 'audio' | 'video';

/** The options {@link mediaTrackProperties} takes for either kind. */
export interface MediaTrackPropertiesBaseOptions {
  /** The subgroup timeout in microseconds, a positive integer, replacing the default for either kind. */
  subgroupTimeoutUs?: number;
  /**
   * The track's Default Publisher Priority (0x0E), an integer from 0 to 255 where lower is more urgent, replacing the
   * default for either kind: 16 for audio, 96 for video.
   */
  publisherPriority?: number;
}

/** Options for {@link mediaTrackProperties} on an audio track. */
export interface AudioTrackPropertiesOptions extends MediaTrackPropertiesBaseOptions {
  /** Video only: audio takes no keyframe interval. */
  keyframeIntervalUs?: never;
  /** Video only: audio takes no target latency. */
  targetLatencyUs?: never;
}

/** Options for {@link mediaTrackProperties} on a video track. Every duration is a positive integer number of microseconds. */
export interface VideoTrackPropertiesOptions extends MediaTrackPropertiesBaseOptions {
  /**
   * The encoder's keyframe interval. If it is not known up front, as with live WebRTC ingest, pass the longest interval
   * the source is expected to use, or 2,000,000 (2 s), the interval live platforms usually ask encoders for. It sizes
   * only the default subgroup timeout: too short drops frames sooner in a stall, too long lets a stall cost more
   * latency.
   */
  keyframeIntervalUs: number;
  /**
   * How far behind live a viewer plays (see `CONTEXT.md`); at least the keyframe interval. Default twice the keyframe
   * interval, the default the frame reader takes too.
   */
  targetLatencyUs?: number;
}

/** Options for {@link mediaTrackProperties}, of either kind. */
export type MediaTrackPropertiesOptions = VideoTrackPropertiesOptions | AudioTrackPropertiesOptions;

/** Audio's default subgroup timeout: measured under a 2 s uplink stall to sjc. */
const AUDIO_SUBGROUP_TIMEOUT_US = 500_000;
/** Default Publisher Priority per kind, lower being more urgent: audio ahead of video, as Huddle sets them by hand. */
const PUBLISHER_PRIORITY: Readonly<Record<MediaKind, number>> = { audio: 16, video: 96 };
/** SUBSCRIBER_PRIORITY per kind, lower being more urgent: the same values as the publisher priorities. */
const SUBSCRIBER_PRIORITY: Readonly<Record<MediaKind, number>> = { audio: 16, video: 96 };
/** The largest SUBSCRIBER_PRIORITY, a single byte. */
const MAX_SUBSCRIBER_PRIORITY = 255;
/** The largest value whose whole milliseconds the write slot's timers hold. */
const MAX_TIMEOUT_US = MAX_TIMEOUT_MS * 1000;

/**
 * The track properties that give a media track its default delivery timeout and publisher priority (spec/behavior.md,
 * "Media publishing"), so a stall costs stale frames rather than lasting latency. Pass them to `registerTrack` with the track's format
 * properties, such as `@caprid/moq-media`'s `locTrackProperties()`:
 *
 * ```ts
 * const video = publisher.registerTrack({
 *   track: 'video',
 *   trackProperties: [...locTrackProperties(), ...mediaTrackProperties('video', { keyframeIntervalUs: 1_000_000 })],
 * });
 * ```
 *
 * Video needs the encoder's keyframe interval ({@link VideoTrackPropertiesOptions.keyframeIntervalUs} says what to pass
 * when it is not known); audio takes neither it nor a target latency.
 *
 * The result is a SUBGROUP_DELIVERY_TIMEOUT (0x06) in whole milliseconds, rounded up: 500 ms for audio, and for
 * video the target latency less the keyframe interval, but never less than the interval. Then a Default Publisher
 * Priority (0x0E) that puts audio ahead of video: 16 for audio, 96 for video. moq-relay 0.17 passes it on to viewers
 * in SUBSCRIBE_OK but orders delivery by subscriber priority alone, so on that relay it changes nothing yet. No object
 * timeout is set:
 * through a frame writer it would count only a group's wait for settling room, because the writer opens each group
 * with its first frame and, once the stream is open, a browser's transport takes each object at once even during a
 * stall. Whether the defaults should add one is undecided.
 */
export function mediaTrackProperties(kind: 'video', options: VideoTrackPropertiesOptions): PublishProperty[];
export function mediaTrackProperties(kind: 'audio', options?: AudioTrackPropertiesOptions): PublishProperty[];
export function mediaTrackProperties(
  kind: MediaKind,
  options: Partial<VideoTrackPropertiesOptions> = {},
): PublishProperty[] {
  if (typeof kind !== 'string') throw new TypeError("kind must be 'audio' or 'video'");
  if (kind !== 'audio' && kind !== 'video') throw new RangeError("kind must be 'audio' or 'video'");
  const keyframeIntervalUs = optionalMicroseconds(options.keyframeIntervalUs, 'keyframeIntervalUs');
  const targetLatencyUs = optionalMicroseconds(options.targetLatencyUs, 'targetLatencyUs');
  const subgroupTimeoutUs = optionalMicroseconds(options.subgroupTimeoutUs, 'subgroupTimeoutUs');
  const publisherPriority = optionalPriority(options.publisherPriority);
  if (kind === 'video' && keyframeIntervalUs === undefined) {
    throw new TypeError('keyframeIntervalUs is required for video');
  }
  if (keyframeIntervalUs !== undefined && targetLatencyUs !== undefined && targetLatencyUs < keyframeIntervalUs) {
    throw new RangeError('targetLatencyUs must be at least keyframeIntervalUs');
  }
  return [
    { type: SUBGROUP_DELIVERY_TIMEOUT, value: Math.ceil(timeoutUs() / 1000) },
    { type: DEFAULT_PUBLISHER_PRIORITY, value: publisherPriority ?? PUBLISHER_PRIORITY[kind] },
  ];

  function timeoutUs(): number {
    if (subgroupTimeoutUs !== undefined) return subgroupTimeoutUs;
    if (kind === 'audio') return AUDIO_SUBGROUP_TIMEOUT_US;
    const interval = keyframeIntervalUs as number;
    return Math.max(interval, (targetLatencyUs ?? 2 * interval) - interval);
  }
}

/**
 * The subscription parameters a viewer gives a media track, so audio goes ahead of video when the downlink is congested
 * (spec/behavior.md, "Media subscribing"). Pass them to `subscribe`, `want` or `switchTo`:
 *
 * ```ts
 * subscriber.subscribe({ namespace, track: 'audio', parameters: mediaSubscribeParameters('audio') }, handlers);
 * subscriber.subscribe({ namespace, track: 'video', parameters: mediaSubscribeParameters('video') }, handlers);
 * ```
 *
 * The result is a SUBSCRIBER_PRIORITY of 16 for audio and 96 for video, lower being more urgent: the same values
 * `mediaTrackProperties` gives as publisher priorities. moq-relay 0.17 orders what it sends a viewer by subscriber
 * priority alone and ignores the publisher's, so this is the priority that decides delivery there. It cannot be
 * changed later: on that relay any `update()` ends the subscription. `overrides` are copied onto the result, such as a
 * `locationFilter`; an explicit `subscriberPriority`, an integer from 0 to 255, replaces the default.
 */
export function mediaSubscribeParameters(kind: MediaKind, overrides: MessageParameters = {}): MessageParameters {
  if (typeof kind !== 'string') throw new TypeError("kind must be 'audio' or 'video'");
  if (kind !== 'audio' && kind !== 'video') throw new RangeError("kind must be 'audio' or 'video'");
  if (typeof overrides !== 'object' || overrides === null) throw new TypeError('overrides must be an object');
  const subscriberPriority = optionalSubscriberPriority(overrides.subscriberPriority);
  return { ...overrides, subscriberPriority: subscriberPriority ?? SUBSCRIBER_PRIORITY[kind] };
}

/** A positive safe integer of microseconds whose whole milliseconds fit the timer bound, or `undefined`. */
function optionalMicroseconds(value: unknown, name: string): number | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'number') throw new TypeError(`${name} must be a number of microseconds`);
  if (!Number.isSafeInteger(value) || value <= 0 || value > MAX_TIMEOUT_US) {
    throw new RangeError(`${name} must be a positive integer of at most ${MAX_TIMEOUT_US} microseconds`);
  }
  return value;
}

/** An integer Default Publisher Priority from 0 to 255, or `undefined`. */
function optionalPriority(value: unknown): number | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'number') throw new TypeError('publisherPriority must be a number');
  if (!Number.isInteger(value) || value < 0 || value > MAX_DEFAULT_PUBLISHER_PRIORITY) {
    throw new RangeError(`publisherPriority must be an integer from 0 to ${MAX_DEFAULT_PUBLISHER_PRIORITY}`);
  }
  return value;
}

/** An integer SUBSCRIBER_PRIORITY from 0 to 255, or `undefined`. */
function optionalSubscriberPriority(value: unknown): number | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'number') throw new TypeError('subscriberPriority must be a number');
  if (!Number.isInteger(value) || value < 0 || value > MAX_SUBSCRIBER_PRIORITY) {
    throw new RangeError(`subscriberPriority must be an integer from 0 to ${MAX_SUBSCRIBER_PRIORITY}`);
  }
  return value;
}
