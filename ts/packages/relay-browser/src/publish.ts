/**
 * `publishBroadcast`: `MediaStreamTrack`s captured, encoded with WebCodecs and published as one broadcast that survives
 * reconnects (spec/media-layer.md, "Browser broadcasts"). It owns the wiring every publishing page would otherwise
 * copy: the defaults, pacing, a catalog naming the namespace each relay subscription arrived on, encoder rebuilds and
 * track revisions, mute and device switch, feeds added and removed mid-broadcast, and the media state in presence.
 */
import {
  type AudioProcessor,
  type BroadcastClock,
  buildMsfCatalog,
  buildMsfEndCatalog,
  CATALOG_TRACK,
  chunkToLocFrame,
  createBroadcastClock,
  type LocFrame,
  locTrackProperties,
  type MediaTrackInfo,
  videoTrackFromDecoderConfig,
} from '@caprid/moq-media';
import type { RegisterTrackOptions, RelayTrackWriter, SupervisedPublisher } from '@caprid/relay';
import {
  createDocumentService,
  createFrameWriter,
  type FrameOutcome,
  type FrameWriter,
  mediaTrackProperties,
  type PresencePublisher,
  publishPresence,
} from '@caprid/relay/media';
import { captureMicrophone, type MicrophoneBlock, type MicrophoneCapture } from './capture-audio.js';
import { createVideoCapture, type VideoCapture } from './capture-video.js';
import {
  type AudioEncoding,
  type AudioProfile,
  createAudioEncoding,
  musicEncoderConfig,
  supportedOpusConfig,
  voiceEncoderConfig,
} from './encode-audio.js';
import {
  createVideoEncoding,
  type EncodedVideo,
  type ResolvedVideoEncoding,
  resolveVideoEncoding,
  type VideoEncoderHandle,
  type VideoEncoding,
  videoEncoderConfig,
} from './encode-video.js';

export {
  type CaptureMicrophoneOptions,
  captureMicrophone,
  estimateCaptureLatencyUs,
  type MicrophoneBlock,
  type MicrophoneCapture,
  voiceConstraints,
} from './capture-audio.js';
export { type AudioProfile, voiceEncoderConfig } from './encode-audio.js';
export type { VideoEncoding } from './encode-video.js';

/**
 * What `publishBroadcast` borrows from a publisher: `registerTrack` and `closed`, which a `RelayPublisher` and a
 * `SupervisedPublisher` both have. It never closes the publisher.
 */
export type BroadcastTrackPublisher = Pick<SupervisedPublisher, 'closed'> & {
  /** Register a track, as `RelayPublisher.registerTrack` and `SupervisedPublisher.registerTrack` do. */
  registerTrack(options: RegisterTrackOptions): RelayTrackWriter;
};

/** A kind of media a feed holds: at most one track of each. */
export type FeedKind = 'video' | 'audio';

/** A kind's state in presence: `on` while it has a track, `muted` after `replace(kind, null)`. */
export type FeedMediaState = 'on' | 'muted';

/** One feed's tracks and the settings that override the package's defaults. */
export interface FeedInput {
  /** The camera, screen or canvas track. `null` lists the kind as muted until `replace` gives it a track. */
  video?: MediaStreamTrack | null;
  /** The microphone or tab audio track. `null` lists the kind as muted until `replace` gives it a track. */
  audio?: MediaStreamTrack | null;
  /** The video encoding: size, frame rate, bitrate, keyframe interval and codec, each defaulted when absent. */
  videoEncoding?: VideoEncoding;
  /** `voice` (the default) for a microphone, `music` for tab or system audio: Opus `audio`, 96 kbps, DTX off. */
  audioProfile?: AudioProfile;
  /** An Opus encoder configuration in place of the profile's. Its sample rate is the capture context's. */
  audioEncoder?: AudioEncoderConfig;
  /**
   * An audio processor from `@caprid/moq-media`'s `createAudioProcessor`, made on the broadcast's `audioContext`: the
   * microphone runs through it before encoding, and its delay counts as capture latency. It stays the application's,
   * to switch modes and close. Two feeds need a processor each: one shared would mix their audio.
   */
  audioProcessing?: AudioProcessor;
}

/** What every {@link PublishEvent} names: the feed and kind it is about. */
export interface PublishEventBase {
  /** The feed's name. */
  readonly feed: string;
  /** The kind of the feed's track. */
  readonly kind: FeedKind;
}

/** A track moved to a new name because its decoding changed (spec/media-layer.md, "Track names"). */
export interface RevisionEvent extends PublishEventBase {
  /** The event's kind. */
  readonly type: 'revision';
  /** The name it published on, now closed. */
  readonly from: string;
  /** The name it publishes on now, listed in the catalog in the old one's place. */
  readonly to: string;
}

/** An encoder failed and was rebuilt. */
export interface RebuildEvent extends PublishEventBase {
  /** The event's kind. */
  readonly type: 'rebuild';
  /** What the encoder reported. */
  readonly error: unknown;
}

/**
 * A feed failed for good, such as a screen too large for this browser's encoder, while the broadcast has other feeds.
 * The broadcast removed the feed, as `removeFeed` does, and goes on. `addFeed` can add it again. A failure of the only
 * feed ends the broadcast instead, and `closed` says why.
 */
export interface FeedFailedEvent extends PublishEventBase {
  /** The event's kind. */
  readonly type: 'feed-failed';
  /** Why it failed. */
  readonly error: unknown;
}

/** What a broadcast reports as it runs: narrow on `type`. */
export type PublishEvent = RevisionEvent | RebuildEvent | FeedFailedEvent;

/** Options every broadcast takes, beside its feeds. */
export interface BroadcastOptions<P extends object = Record<string, unknown>> {
  /**
   * The application's presence document. The broadcast publishes it with the reserved `media` key added, holding each
   * feed's state, and keeps that current; the document must not have a `media` key of its own.
   */
  presence?: P;
  /**
   * The context microphone capture runs in. Create or resume it from a user gesture. Default: a new 48 kHz context,
   * which the broadcast resumes (when suspended or interrupted) whenever it is given an audio track, and closes when it
   * ends. A browser may keep it suspended outside a user gesture; pass a context resumed from one to be sure. One the
   * application passes stays the application's.
   */
  audioContext?: AudioContext;
  /** The broadcast clock every track is stamped from. Default: a new one. */
  clock?: BroadcastClock;
  /** Aborting ends the broadcast, as `close()` does. */
  signal?: AbortSignal;
  /** Called with each {@link PublishEvent}. An exception from it goes to `console.error`. */
  onEvent?: (event: PublishEvent) => void;
}

/**
 * The options of {@link publishBroadcast}: a broadcast's feeds, or the `main` feed's tracks and settings directly,
 * with the {@link BroadcastOptions}.
 */
export type PublishBroadcastOptions<P extends object = Record<string, unknown>> = BroadcastOptions<P> &
  (
    | ({
        /** Absent: the options are the `main` feed's. */
        feeds?: undefined;
      } & FeedInput)
    | ({
        /**
         * The broadcast's feeds by name, at least one. The tracks of the feed named `main` keep the default names
         * `video` and `audio`; another feed `F` has `F-video` and `F-audio`. See {@link BroadcastPublisher.addFeed}
         * for what a name may be.
         */
        feeds: Readonly<Record<string, FeedInput>>;
      } & { [K in keyof FeedInput]?: undefined })
  );

/** How one kind of a feed is doing. */
export interface PublishedKindStats {
  /** The track name it publishes on now, or `undefined` until its first catalog entry. */
  readonly track: string | undefined;
  /** `on` while it has a track, `muted` without one. */
  readonly state: FeedMediaState;
  /** Frames handed to the encoder. */
  readonly encoded: number;
  /** Frames the transport accepted. */
  readonly sent: number;
  /**
   * Frames not encoded or not sent: the encoder was busy, the writer had a backlog, the relay had no subscription, or
   * the frame writer skipped or dropped it.
   */
  readonly skipped: number;
  /** Keyframes asked for. */
  readonly keyframes: number;
  /** Encoders rebuilt after a failure. */
  readonly rebuilds: number;
  /** The track's revision: 1 for its first name, 2 for `-2`, and so on. */
  readonly revision: number;
}

/** How one feed is doing. */
export interface PublishedFeedStats {
  /** The video's, when the feed has video. */
  readonly video: PublishedKindStats | undefined;
  /** The audio's, when the feed has audio. */
  readonly audio: PublishedKindStats | undefined;
}

/** How the broadcast is doing. */
export interface BroadcastPublisherStats {
  /** Catalogs the transport accepted. */
  readonly catalogSends: number;
  /** Each feed's, by name. */
  readonly feeds: Readonly<Record<string, PublishedFeedStats>>;
}

/** One feed of a published broadcast. */
export interface PublishedFeed {
  /** The feed's name. */
  readonly name: string;
  /** Each kind's state, as presence publishes it: a kind the feed was created without is absent. */
  readonly media: Readonly<Partial<Record<FeedKind, FeedMediaState>>>;
  /**
   * Swap one kind's track, or mute it with `null`: encoding stops and the catalog entry stays. A new video track is
   * scaled to the configured size, so the encoder, its decoder configuration and the track name stay. A kind the feed
   * was created without is added. Stopping a track the feed holds acts as `replace(kind, null)`. Resolves once the
   * track feeds the encoder. Rejects once the feed was removed or the broadcast ended, or when the browser cannot
   * encode the track, which fails the feed ({@link FeedFailedEvent}).
   */
  replace(kind: FeedKind, track: MediaStreamTrack | null): Promise<void>;
  /** How its kinds are doing. */
  readonly stats: PublishedFeedStats;
}

/** The application's presence document, served with the broadcast's `media` key. */
export interface BroadcastPresence<P extends object> {
  /** The application's document, without `media`. */
  readonly document: P;
  /** Replace the application's document; the broadcast adds `media`. */
  update(document: P): void;
}

/** A published broadcast. Create one with {@link publishBroadcast}. */
export interface BroadcastPublisher<P extends object = Record<string, unknown>> {
  /** A feed by name. */
  feed(name: string): PublishedFeed | undefined;
  /** The feeds, in catalog order: `main` first, then the others as they were first added. */
  readonly feeds: readonly PublishedFeed[];
  /**
   * Add a feed, such as a screen share beside the camera. The catalog lists it once each of its tracks knows its
   * decoder configuration, or after 2 s with the ones that do. A feed removed before can be added again: its tracks
   * publish under new names (`screen-video-2`), since a relay never takes a name twice.
   *
   * ```ts
   * const screen = await navigator.mediaDevices.getDisplayMedia({ video: true, audio: true });
   * broadcast.addFeed('screen', {
   *   video: screen.getVideoTracks()[0],
   *   audio: screen.getAudioTracks()[0],
   *   audioProfile: 'music',
   * });
   * // The browser's own "stop sharing" button ends the track.
   * screen.getVideoTracks()[0].onended = () => broadcast.removeFeed('screen');
   * ```
   *
   * Throws a `RangeError` for a name in use, or one that is not lowercase ASCII letters and digits with at least one
   * letter, or is `video` or `audio`. Throws as {@link publishBroadcast} does for a bad feed, and once the broadcast
   * ended. Nothing is registered then. A failure to start encoding comes later, as a {@link FeedFailedEvent}.
   */
  addFeed(name: string, feed: FeedInput): PublishedFeed;
  /**
   * Remove a feed: the catalog stops listing it and its tracks close. The application's `MediaStreamTrack`s keep
   * running. Resolves once the tracks closed; does nothing for a feed the broadcast does not have. A broadcast with no
   * feed left stays open for `addFeed`.
   */
  removeFeed(name: string): Promise<void>;
  /** The presence document, when the `presence` option was given. */
  readonly presence: BroadcastPresence<P> | undefined;
  /** How the broadcast is doing. */
  readonly stats: BroadcastPublisherStats;
  /**
   * Resolves once the broadcast ends: `close()`, the signal, the publisher's `closed`, a track that ended, or a failure
   * the broadcast cannot recover from (the `error`). Never rejects.
   */
  readonly closed: Promise<{
    /** The failure that ended it, or the signal's reason; absent after `close()`. */
    error?: unknown;
  }>;
  /**
   * End the broadcast: stop encoding, send an end catalog while the relay is subscribed (for up to a second), and close
   * every track it registered. The publisher stays the application's. Idempotent.
   */
  close(): Promise<void>;
}

/** The feed a single-feed broadcast uses; its tracks keep the default names `video` and `audio`. */
const MAIN = 'main';
/** The render group of the `main` feed. */
const MAIN_RENDER_GROUP = 1;
/** Encoder failures in a row, with no output between them, that end the broadcast. */
const MAX_REBUILDS = 3;
/** Blocks the audio encoder may hold before capture skips. */
const MAX_AUDIO_QUEUE = 25;
/** The first catalog, and an added feed's entry, wait this long at most for every track's decoder configuration. */
const FIRST_CATALOG_WAIT_MS = 2_000;
/** How long `close()` waits for the end catalog to go out. */
const END_CATALOG_WAIT_MS = 1_000;

/** A feed as its tracks see it: its name, which is also their catalog label, and its render group. */
interface FeedIdentity {
  readonly name: string;
  readonly renderGroup: number;
}

/** A track's name at revision 1 (spec/media-layer.md, "Track names"). */
function baseTrackName(feed: string, kind: FeedKind): string {
  return feed === MAIN ? kind : `${feed}-${kind}`;
}

/** An all-digit name would read as a track's revision, and `video` or `audio` as a kind. */
function checkFeedName(name: unknown): asserts name is string {
  if (typeof name !== 'string' || !/^(?!\d+$)[a-z0-9]+$/.test(name) || name === 'video' || name === 'audio') {
    throw new RangeError(
      `A feed name must be lowercase letters and digits, with a letter, and not video or audio; got ${String(name)}`,
    );
  }
}

function requireGlobals(kind: FeedKind): void {
  const names = kind === 'video' ? ['VideoEncoder', 'VideoFrame', 'OffscreenCanvas'] : ['AudioEncoder', 'AudioData'];
  const missing = names.filter((name) => typeof (globalThis as Record<string, unknown>)[name] !== 'function');
  if (missing.length > 0) {
    throw new DOMException(
      `This browser cannot publish ${kind}: it has no ${missing.join(' or ')}`,
      'NotSupportedError',
    );
  }
}

function sameBytes(a: Uint8Array | undefined, b: Uint8Array | undefined): boolean {
  if (!a || !b) return a === b;
  return a.length === b.length && a.every((byte, index) => byte === b[index]);
}

/** Whether a decoder could keep decoding across the change: same codec, size and init data (msf-01 §5.3). */
function sameDecoding(a: MediaTrackInfo, b: MediaTrackInfo): boolean {
  const left = a as Partial<Record<'codec' | 'width' | 'height' | 'samplerate' | 'channelConfig', unknown>>;
  const right = b as typeof left;
  return (
    left.codec === right.codec &&
    left.width === right.width &&
    left.height === right.height &&
    left.samplerate === right.samplerate &&
    left.channelConfig === right.channelConfig &&
    sameBytes(a.initData, b.initData)
  );
}

interface Broadcast {
  readonly publisher: BroadcastTrackPublisher;
  readonly clock: BroadcastClock;
  readonly signal: AbortSignal;
  /** True once the broadcast started to end. */
  readonly ending: boolean;
  /** Takes the next revision of a track name. Counted for the broadcast's life, since names are never reused. */
  nextRevision(base: string): number;
  audioContext(): AudioContext;
  /** Resume the context the broadcast made unless it runs or closed: called with each audio track it is given. */
  resumeAudio(): void;
  /** Publish the catalog if it may go out. `overdue` says a feed waited its time: the first one waits no longer. */
  catalogChanged(overdue?: boolean): void;
  mediaChanged(): void;
  emit(event: PublishEvent): void;
  /** The publisher failed under the broadcast, which ends. */
  fail(error: unknown): void;
}

/** What a lane tells its feed. */
interface LaneOwner extends FeedIdentity {
  readonly broadcast: Broadcast;
  /** A track the lane holds was stopped: `track.stop()` fires no `ended` event, so lanes look. */
  sourceEnded(kind: FeedKind, track: MediaStreamTrack): void;
  /** The feed cannot go on. */
  fail(kind: FeedKind, error: unknown): void;
}

interface Lane {
  readonly kind: FeedKind;
  readonly source: MediaStreamTrack | undefined;
  /** The catalog entry, once the decoding is known. */
  readonly info: MediaTrackInfo | undefined;
  /** Whether the first catalog can go out without waiting for this lane. */
  readonly settled: boolean;
  readonly stats: PublishedKindStats;
  setSource(track: MediaStreamTrack | undefined): Promise<void>;
  close(): Promise<void>;
}

/** Counters and the current track of one lane. */
class KindState {
  encoded = 0;
  sent = 0;
  skipped = 0;
  keyframes = 0;
  rebuilds = 0;
  revision: number;
  /** Failures since the last output. */
  failures = 0;
  track: RelayTrackWriter;
  writer: FrameWriter<LocFrame>;
  /** Whether the lane closed it: its writer's end is then expected. */
  closing = false;
  readonly feed: LaneOwner;
  readonly kind: FeedKind;
  readonly broadcast: Broadcast;
  readonly properties: RegisterTrackOptions['trackProperties'];
  readonly onKeyframeNeeded: (() => void) | undefined;

  constructor(feed: LaneOwner, kind: FeedKind, video?: { keyframeIntervalUs: number; onKeyframeNeeded: () => void }) {
    this.broadcast = feed.broadcast;
    this.feed = feed;
    this.kind = kind;
    this.revision = this.broadcast.nextRevision(this.base);
    this.onKeyframeNeeded = video?.onKeyframeNeeded;
    // The delivery timeouts are sized from the keyframe interval the encoder runs at.
    this.properties = video
      ? [...locTrackProperties(), ...mediaTrackProperties('video', { keyframeIntervalUs: video.keyframeIntervalUs })]
      : [...locTrackProperties(), ...mediaTrackProperties('audio')];
    this.track = this.#register();
    this.writer = this.#writer();
  }

  get base(): string {
    return baseTrackName(this.feed.name, this.kind);
  }

  get name(): string {
    return this.revision === 1 ? this.base : `${this.base}-${this.revision}`;
  }

  #register(): RelayTrackWriter {
    return this.broadcast.publisher.registerTrack({
      track: this.name,
      ...(this.properties ? { trackProperties: this.properties } : {}),
    });
  }

  #writer(): FrameWriter<LocFrame> {
    return createFrameWriter<LocFrame>(
      this.track,
      this.kind === 'video'
        ? { ...(this.onKeyframeNeeded ? { onKeyframeNeeded: this.onKeyframeNeeded } : {}) }
        : // A few groups a second rather than one per 20 ms packet, each group a stream the relay keeps.
          { grouping: 'duration' },
    );
  }

  /** Move to the next revision: register it, and retire the current track once the catalog lists the new one. */
  revise(): { from: string; to: string; retire: () => Promise<void> } {
    const from = this.name;
    const { track, writer } = this;
    this.revision = this.broadcast.nextRevision(this.base);
    this.track = this.#register();
    this.writer = this.#writer();
    return {
      from,
      to: this.name,
      retire: async () => {
        await writer.close();
        track.close();
      },
    };
  }

  write(frame: LocFrame): void {
    if (!this.track.hasDemand) {
      this.skipped++;
      return;
    }
    const writer = this.writer;
    writer.write(frame).then(
      (outcome: FrameOutcome) => {
        if (outcome.kind === 'sent') this.sent++;
        else this.skipped++;
        // A revision retires its old writer, and a removed feed or the broadcast's end closes them; any other end is the
        // publisher's.
        if (outcome.kind === 'ended' && writer === this.writer && !this.closing && !this.broadcast.ending) {
          this.broadcast.fail(outcome.error ?? new Error(`The ${this.name} track ended`));
        }
      },
      () => {
        // CLOSED after the writer closed: a revision or the broadcast's end.
      },
    );
  }

  failed(error: unknown): boolean {
    this.rebuilds++;
    this.failures++;
    this.broadcast.emit({ type: 'rebuild', feed: this.feed.name, kind: this.kind, error });
    if (this.failures >= MAX_REBUILDS) {
      this.feed.fail(this.kind, error);
      return false;
    }
    return true;
  }

  stats(source: MediaStreamTrack | undefined, info: MediaTrackInfo | undefined): PublishedKindStats {
    return {
      track: info ? this.name : undefined,
      state: source ? 'on' : 'muted',
      encoded: this.encoded,
      sent: this.sent,
      skipped: this.skipped,
      keyframes: this.keyframes,
      rebuilds: this.rebuilds,
      revision: this.revision,
    };
  }

  async close(): Promise<void> {
    this.closing = true;
    await this.writer.close();
    this.track.close();
  }
}

function videoLane(feed: LaneOwner, input: FeedInput): Lane {
  const { broadcast } = feed;
  let source: MediaStreamTrack | undefined;
  let encoding: ResolvedVideoEncoding | undefined;
  let starting: Promise<void> | undefined;
  let capture: VideoCapture | undefined;
  let encoder: VideoEncoderHandle | undefined;
  let info: MediaTrackInfo | undefined;
  let forceKeyframe = true;
  let lastKeyframeUs = Number.NEGATIVE_INFINITY;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let closed = false;
  /** The timestamp of the last frame handed to the encoder. Frame timestamps strictly increase, even on a coarse clock. */
  let lastEncodedUs = Number.NEGATIVE_INFINITY;
  /**
   * Chunks stamped at or before this go unsent: the last frame encoded before the latest mute, so a frame the encoder
   * still held at the mute is not sent after an unmute either.
   */
  let dropThroughUs = Number.NEGATIVE_INFINITY;
  const { keyframeIntervalMs } = resolveVideoEncoding(input.videoEncoding ?? {}, {});
  const state = new KindState(feed, 'video', {
    keyframeIntervalUs: Math.max(1, Math.round(keyframeIntervalMs * 1000)),
    onKeyframeNeeded() {
      forceKeyframe = true;
    },
  });

  const onChunk = ({ chunk, config }: EncodedVideo) => {
    if (closed) return;
    const { width, height, framerate, bitrate } = encoding as ResolvedVideoEncoding;
    const next: MediaTrackInfo = {
      role: 'video',
      ...videoTrackFromDecoderConfig(config),
      width,
      height,
      framerate,
      bitrate,
      label: feed.name,
      renderGroup: feed.renderGroup,
    };
    if (!info || !sameDecoding(info, next)) {
      const revised = info ? state.revise() : undefined;
      info = next;
      broadcast.catalogChanged();
      if (revised) {
        broadcast.emit({ type: 'revision', feed: feed.name, kind: 'video', from: revised.from, to: revised.to });
        void revised.retire();
      }
    }
    const frame = chunkToLocFrame(chunk, { videoConfig: info.initData as Uint8Array });
    state.failures = 0;
    if (source && chunk.timestamp > dropThroughUs) state.write(frame);
  };
  const build = () => {
    encoder = createVideoEncoding({
      encoding: encoding as ResolvedVideoEncoding,
      onChunk,
      onError(error) {
        encoder = undefined;
        if (!closed && state.failed(error)) forceKeyframe = true;
      },
    });
  };
  const tick = () => {
    timer = undefined;
    if (closed || !encoding) return;
    const intervalMs = 1000 / encoding.framerate;
    timer = setTimeout(tick, intervalMs);
    if (!source || !capture) return;
    if (source.readyState === 'ended') return feed.sourceEnded('video', source);
    if (!encoder) build();
    const handle = encoder as VideoEncoderHandle;
    // Before the first catalog entry the encoder runs to learn its decoder configuration; after, only with demand.
    if (info && !state.track.hasDemand) return void state.skipped++;
    if (!handle.ready || state.writer.backlog > 0) return void state.skipped++;
    const timestampUs = Math.max(broadcast.clock.now(), lastEncodedUs + 1);
    const frame = capture.grab(timestampUs);
    if (!frame) return;
    try {
      const keyFrame =
        forceKeyframe ||
        state.writer.keyframeNeeded ||
        timestampUs - lastKeyframeUs >= encoding.keyframeIntervalMs * 1000;
      if (keyFrame) {
        forceKeyframe = false;
        lastKeyframeUs = timestampUs;
        state.keyframes++;
      }
      lastEncodedUs = timestampUs;
      handle.encode(frame, keyFrame);
      state.encoded++;
    } finally {
      frame.close();
    }
  };
  const start = async (track: MediaStreamTrack) => {
    encoding = resolveVideoEncoding(input.videoEncoding ?? {}, track.getSettings());
    const config = videoEncoderConfig(encoding);
    const { supported } = await VideoEncoder.isConfigSupported(config);
    if (!supported) {
      throw new DOMException(
        `This browser cannot encode ${config.codec} at ${config.width}x${config.height}`,
        'NotSupportedError',
      );
    }
    if (closed) return;
    capture = createVideoCapture(encoding.width, encoding.height);
    tick();
  };

  return {
    kind: 'video',
    get source() {
      return source;
    },
    get info() {
      return info;
    },
    get settled() {
      return info !== undefined || source === undefined;
    },
    get stats() {
      return state.stats(source, info);
    },
    async setSource(track) {
      if (!track) dropThroughUs = lastEncodedUs;
      source = track;
      // The first track sets the coded size; later ones are scaled into it.
      if (track && !starting) starting = start(track);
      await starting;
      if (closed) return;
      capture?.useTrack(source);
      // A picture after a mute starts at a keyframe.
      if (track) forceKeyframe = true;
    },
    async close() {
      closed = true;
      clearTimeout(timer);
      encoder?.close();
      capture?.close();
      await state.close();
    },
  };
}

function audioLane(feed: LaneOwner, input: FeedInput): Lane {
  const { broadcast } = feed;
  let source: MediaStreamTrack | undefined;
  let capture: MicrophoneCapture | undefined;
  let starting: Promise<void> | undefined;
  const processor = input.audioProcessing;
  let config: AudioEncoderConfig | undefined;
  let encoding: AudioEncoding | undefined;
  let info: MediaTrackInfo | undefined;
  let closed = false;
  const state = new KindState(feed, 'audio');

  const onBlock = (captured: MicrophoneBlock) => {
    if (closed || !source || !config) return;
    // The processor's delay adds to the device's. Read per block: it changes with the processor's mode.
    const block = processor
      ? { ...captured, captureLatencyUs: captured.captureLatencyUs + processor.latencyUs }
      : captured;
    if (source.readyState === 'ended') return feed.sourceEnded('audio', source);
    if (!encoding) {
      encoding = createAudioEncoding({
        config,
        onFrame(frame) {
          state.failures = 0;
          state.write(frame);
        },
        onError(error) {
          encoding = undefined;
          if (!closed) state.failed(error);
        },
      });
    }
    if (encoding.queued >= MAX_AUDIO_QUEUE) return void state.skipped++;
    encoding.encode(block);
    state.encoded++;
  };
  const start = async (track: MediaStreamTrack) => {
    const context = broadcast.audioContext();
    const channels =
      input.audioEncoder?.numberOfChannels === 2 ||
      (input.audioEncoder === undefined &&
        input.audioProfile === 'music' &&
        (track.getSettings().channelCount ?? 1) >= 2)
        ? 2
        : 1;
    const wanted =
      input.audioEncoder ?? (input.audioProfile === 'music' ? musicEncoderConfig(channels) : voiceEncoderConfig);
    const resolved = await supportedOpusConfig({ ...wanted, numberOfChannels: channels }, context.sampleRate);
    if (closed) return;
    capture = await captureMicrophone(broadcast.clock, source, {
      context,
      channels,
      ...(processor ? { through: processor.node as unknown as AudioNode } : {}),
    });
    if (closed) return capture.close();
    config = resolved;
    info = {
      role: 'audio',
      codec: 'opus',
      samplerate: 48_000,
      channelConfig: String(channels),
      ...(resolved.bitrate !== undefined ? { bitrate: resolved.bitrate } : {}),
      label: feed.name,
      renderGroup: feed.renderGroup,
    };
    capture.onblock = onBlock;
    broadcast.catalogChanged();
  };

  return {
    kind: 'audio',
    get source() {
      return source;
    },
    get info() {
      return info;
    },
    get settled() {
      return info !== undefined || source === undefined;
    },
    get stats() {
      return state.stats(source, info);
    },
    async setSource(track) {
      if (!track && source) {
        // A mute closes the encoder, and with it the packets it still holds: none is sent after an unmute.
        encoding?.close();
        encoding = undefined;
      }
      source = track;
      if (track) broadcast.resumeAudio();
      if (track && !starting) starting = start(track);
      await starting;
      if (closed) return;
      // Muted, the microphone is disconnected, not only unsent.
      capture?.useTrack(source);
    },
    async close() {
      closed = true;
      encoding?.close();
      capture?.close();
      await state.close();
    },
  };
}

/** What a publisher's `closed` reaction holds of a broadcast: its end, until it ended. */
interface EndBox {
  end: ((error: unknown) => Promise<void>) | undefined;
}

/**
 * End the box's broadcast when the publisher closes. Outside `publishBroadcast`, so the reaction's closure holds this
 * function's scope (the box) and not the broadcast's.
 */
function endWithPublisher(publisher: BroadcastTrackPublisher, box: EndBox): void {
  void publisher.closed.then(({ error }) => box.end?.(error ?? new Error('The publisher closed')));
}

/** The feeds the options give, by name. */
function feedsOf(options: PublishBroadcastOptions<object>): [string, FeedInput][] {
  if (options.feeds === undefined) return [[MAIN, options]];
  if (typeof options.feeds !== 'object' || options.feeds === null) throw new TypeError('feeds must be an object');
  const feeds = Object.entries(options.feeds);
  if (feeds.length === 0) throw new TypeError('A broadcast needs a feed');
  return feeds;
}

function checkTrack(track: unknown, kind: FeedKind): MediaStreamTrack | null | undefined {
  if (track === undefined || track === null) return track;
  if (typeof track !== 'object' || (track as MediaStreamTrack).kind !== kind) {
    throw new TypeError(`${kind} must be a ${kind} MediaStreamTrack or null`);
  }
  return track as MediaStreamTrack;
}

/** Check a feed's name, tracks and settings, and that the browser can encode them, before anything is registered. */
function checkFeed(name: unknown, input: FeedInput, audioContext: AudioContext | undefined): void {
  checkFeedName(name);
  if (typeof input !== 'object' || input === null) throw new TypeError(`The feed ${name} must be an object`);
  const tracks = { video: checkTrack(input.video, 'video'), audio: checkTrack(input.audio, 'audio') };
  for (const kind of ['video', 'audio'] as const) if (tracks[kind] !== undefined) requireGlobals(kind);
  if (tracks.video === undefined && tracks.audio === undefined) {
    throw new TypeError(`The feed ${name} needs a video or an audio track (or null for one muted from the start)`);
  }
  if (input.videoEncoding !== undefined) {
    // Ranges and the codec now, before anything is registered; the track's own settings fill the rest later.
    const checked = resolveVideoEncoding(input.videoEncoding, {});
    if (!checked.codec.startsWith('avc1.')) throw new RangeError('videoEncoding.codec must be an avc1 (H.264) codec');
  }
  const channels = input.audioEncoder?.numberOfChannels;
  if (channels !== undefined && channels !== 1 && channels !== 2) {
    throw new RangeError('audioEncoder.numberOfChannels must be 1 or 2');
  }
  if (input.audioProcessing !== undefined && audioContext === undefined) {
    throw new TypeError('audioProcessing needs the audioContext its processor was made on');
  }
  if (input.audioProfile !== undefined && input.audioProfile !== 'voice' && input.audioProfile !== 'music') {
    throw new RangeError("audioProfile must be 'voice' or 'music'");
  }
}

/** Each kind's state before its lane exists, as presence first says it. */
function initialMedia(input: FeedInput): Partial<Record<FeedKind, FeedMediaState>> {
  const result: Partial<Record<FeedKind, FeedMediaState>> = {};
  for (const kind of ['video', 'audio'] as const) {
    const track = input[kind];
    if (track !== undefined) result[kind] = track && track.readyState !== 'ended' ? 'on' : 'muted';
  }
  return result;
}

/** One feed of the broadcast: its lanes, and whether the catalog may list it. */
interface FeedRuntime {
  readonly api: PublishedFeed;
  readonly renderGroup: number;
  readonly lanes: ReadonlyMap<FeedKind, Lane>;
  /** Every lane knows its decoding or is muted, or waited long enough: the catalog lists what is known. */
  readonly ready: boolean;
  /** A catalog lists the feed: it stays ready. */
  list(): void;
  /** Give each kind the feed was created with its first track. */
  start(): void;
  /** Stop capture and encoding, and close the feed's tracks. Idempotent. */
  close(): Promise<void>;
}

function createFeed(
  identity: FeedIdentity,
  input: FeedInput,
  broadcast: Broadcast,
  onFailed: (feed: FeedRuntime, kind: FeedKind, error: unknown) => void,
): FeedRuntime {
  const { name, renderGroup } = identity;
  const lanes = new Map<FeedKind, Lane>();
  const endedListeners = new Map<FeedKind, () => void>();
  let closing: Promise<void> | undefined;
  /** Once in a catalog, or overdue, the feed stays in it while a kind added later starts. */
  let listed = false;
  /** Presence says every kind's first state at once, not one kind at a time. */
  let starting = false;
  let deadline: ReturnType<typeof setTimeout> | undefined;

  const owner: LaneOwner = {
    name,
    renderGroup,
    broadcast,
    sourceEnded(kind, track) {
      if (lanes.get(kind)?.source === track) void api.replace(kind, null).catch(() => {});
    },
    fail: (kind, error) => onFailed(runtime, kind, error),
  };
  const addLane = (kind: FeedKind): Lane => {
    const lane = kind === 'video' ? videoLane(owner, input) : audioLane(owner, input);
    lanes.set(kind, lane);
    return lane;
  };
  const setSource = async (kind: FeedKind, track: MediaStreamTrack | null) => {
    const lane = lanes.get(kind) ?? addLane(kind);
    const previous = lane.source;
    if (previous && previous !== track) {
      const listener = endedListeners.get(kind);
      if (listener) previous.removeEventListener('ended', listener);
      endedListeners.delete(kind);
    }
    // A stopped track is no track.
    const next = track && track.readyState !== 'ended' ? track : undefined;
    if (next && next !== previous) {
      const listener = () => owner.sourceEnded(kind, next);
      next.addEventListener('ended', listener);
      endedListeners.set(kind, listener);
    }
    const started = lane.setSource(next);
    if (!starting) broadcast.mediaChanged();
    await started;
    // A muted lane no longer holds the catalog back.
    if (!closing) broadcast.catalogChanged();
  };

  const api: PublishedFeed = {
    name,
    get media() {
      const result: Partial<Record<FeedKind, FeedMediaState>> = {};
      for (const [kind, lane] of lanes) result[kind] = lane.source ? 'on' : 'muted';
      return result;
    },
    async replace(kind, track) {
      if (kind !== 'video' && kind !== 'audio') throw new RangeError("kind must be 'video' or 'audio'");
      if (broadcast.ending) throw new Error('The broadcast is closed');
      if (closing) throw new Error(`The feed ${name} was removed`);
      const checked = checkTrack(track, kind) ?? null;
      if (!lanes.has(kind)) requireGlobals(kind);
      try {
        await setSource(kind, checked);
      } catch (error) {
        if (!closing) owner.fail(kind, error);
        throw error;
      }
    },
    get stats() {
      return { video: lanes.get('video')?.stats, audio: lanes.get('audio')?.stats };
    },
  };
  const runtime: FeedRuntime = {
    api,
    renderGroup,
    lanes,
    get ready() {
      return listed || [...lanes.values()].every((lane) => lane.settled);
    },
    list() {
      listed = true;
    },
    start() {
      deadline = setTimeout(() => {
        // From now on whatever is known goes out, even while a kind still starts.
        listed = true;
        broadcast.catalogChanged(true);
      }, FIRST_CATALOG_WAIT_MS);
      starting = true;
      for (const kind of lanes.keys()) void api.replace(kind, input[kind] ?? null).catch(() => {});
      starting = false;
    },
    close() {
      closing ??= (async () => {
        clearTimeout(deadline);
        for (const [kind, listener] of endedListeners) lanes.get(kind)?.source?.removeEventListener('ended', listener);
        await Promise.allSettled([...lanes.values()].map((lane) => lane.close()));
      })();
      return closing;
    },
  };
  try {
    for (const kind of ['video', 'audio'] as const) if (input[kind] !== undefined) addLane(kind);
  } catch (error) {
    // The publisher refused a track: none this feed registered stays.
    void runtime.close();
    throw error;
  }
  return runtime;
}

/**
 * Publish `MediaStreamTrack`s as one broadcast on `publisher` (spec/media-layer.md, "Browser broadcasts"): H.264
 * Constrained Baseline video and Opus audio, a catalog served on every relay subscription naming the namespace it
 * arrived on, and an encoder that keeps running across reconnects and generation rotations. Every default can be
 * overridden per feed, and `addFeed` adds one, such as a screen share beside the camera. The application owns
 * `getUserMedia`, device choice, the user gesture and the publisher.
 *
 * ```ts
 * const camera = await navigator.mediaDevices.getUserMedia({ video: true, audio: voiceConstraints });
 * const broadcast = publishBroadcast(publisher, {
 *   video: camera.getVideoTracks()[0],
 *   audio: camera.getAudioTracks()[0],
 *   presence: { name: 'Ada' },
 * });
 * broadcast.feed('main')?.replace('video', null); // mute
 * ```
 *
 * Throws a `NotSupportedError` `DOMException` naming what is missing when the browser lacks the WebCodecs encoders a
 * feed needs, and a `TypeError` or `RangeError` for bad options, before anything is registered. When the publisher
 * refuses a track, its error is thrown and the tracks registered before it are closed.
 */
export function publishBroadcast<P extends object = Record<string, unknown>>(
  publisher: BroadcastTrackPublisher,
  options: PublishBroadcastOptions<P>,
): BroadcastPublisher<P> {
  if (typeof publisher !== 'object' || publisher === null || typeof publisher.registerTrack !== 'function') {
    throw new TypeError('publisher must have registerTrack and closed');
  }
  if (typeof options !== 'object' || options === null) throw new TypeError('options must be an object');
  const initial = feedsOf(options as PublishBroadcastOptions<object>);
  for (const [name, input] of initial) checkFeed(name, input, options.audioContext);
  const { presence } = options;
  if (presence !== undefined) {
    if (typeof presence !== 'object' || presence === null || Array.isArray(presence)) {
      throw new TypeError('presence must be an object');
    }
    if ('media' in presence) throw new RangeError('presence must not have a media key: the broadcast publishes it');
  }

  const lifetime = new AbortController();
  const signal = options.signal ? AbortSignal.any([options.signal, lifetime.signal]) : lifetime.signal;
  const clock = options.clock ?? createBroadcastClock();
  let ownedContext: AudioContext | undefined;
  let ended = false;
  let closing: Promise<void> | undefined;
  let resolveClosed!: (value: { error?: unknown }) => void;
  const closed = new Promise<{ error?: unknown }>((resolve) => {
    resolveClosed = resolve;
  });

  const initialPresence =
    presence === undefined
      ? undefined
      : { ...presence, media: Object.fromEntries(initial.map(([name, input]) => [name, initialMedia(input)])) };
  // A document JSON cannot encode throws before anything is registered.
  if (initialPresence !== undefined && typeof JSON.stringify(initialPresence) !== 'string') {
    throw new TypeError('presence must be a value JSON.stringify can encode');
  }
  const revisions = new Map<string, number>();
  /** Each feed name's render group, kept after a removal: a viewer may tell feeds apart by it alone. */
  const renderGroups = new Map([[MAIN, MAIN_RENDER_GROUP]]);
  const feeds = new Map<string, FeedRuntime>();
  /** Feeds removed while their tracks still close. */
  const leaving = new Set<FeedRuntime>();
  let presencePublisher: PresencePublisher<object> | undefined;
  let catalogOpen = false;
  let appDocument = presence;

  /** The feeds in catalog order. */
  const inOrder = () => [...feeds.values()].sort((a, b) => a.renderGroup - b.renderGroup);
  const presenceDocument = (document: object) => ({
    ...document,
    media: Object.fromEntries(inOrder().map(({ api }) => [api.name, api.media])),
  });
  const publishCatalog = () => {
    if (ended) return;
    const tracks: MediaTrackInfo[] = [];
    for (const feed of inOrder()) {
      if (!feed.ready) continue;
      for (const kind of ['video', 'audio'] as const) {
        const lane = feed.lanes.get(kind);
        if (lane?.info) tracks.push({ ...lane.info, name: lane.stats.track as string });
      }
    }
    // An empty catalog says the last feed left. While feeds have yet to learn their decoding there is nothing to say.
    if (tracks.length === 0 && !catalogOpen && feeds.size > 0) return;
    catalogOpen = true;
    // Only now: a kind added while the first catalog still waits for another feed holds it too.
    for (const feed of feeds.values()) if (feed.ready) feed.list();
    catalog.update((namespace) => buildMsfCatalog({ namespace, media: tracks }));
  };

  const fail = (error: unknown) => {
    void end(error);
  };
  const broadcast: Broadcast = {
    publisher,
    clock,
    signal,
    get ending() {
      return ended;
    },
    nextRevision(base) {
      const revision = (revisions.get(base) ?? 0) + 1;
      revisions.set(base, revision);
      return revision;
    },
    audioContext() {
      if (options.audioContext) return options.audioContext;
      if (!ownedContext) {
        ownedContext = new AudioContext({ sampleRate: 48_000 });
        broadcast.resumeAudio();
      }
      return ownedContext;
    },
    resumeAudio() {
      // Not awaited: outside a user gesture the promise may stay pending until the page gets one.
      // Safari reports an interruption (a call, another app's audio) as 'interrupted', not 'suspended'.
      const state = ownedContext?.state as string | undefined;
      if (state !== undefined && state !== 'running' && state !== 'closed') void ownedContext?.resume().catch(() => {});
    },
    catalogChanged(overdue = false) {
      // The first catalog waits for every track with a source to know its decoding, so viewers start with all of it.
      if (catalogOpen || overdue || inOrder().every((feed) => feed.ready)) publishCatalog();
    },
    mediaChanged() {
      if (presencePublisher && !ended) presencePublisher.update(presenceDocument(appDocument as object));
    },
    emit(event) {
      try {
        options.onEvent?.(event);
      } catch (thrown) {
        // biome-ignore lint/suspicious/noConsole: the application's callback failed and has no caller to report to
        console.error(new Error('onEvent threw; the broadcast carries on', { cause: thrown }));
      }
    },
    fail,
  };

  const removeFeed = (feed: FeedRuntime): Promise<void> => {
    feeds.delete(feed.api.name);
    leaving.add(feed);
    // The catalog drops the feed before its tracks end, so viewers learn that it left on purpose.
    broadcast.catalogChanged();
    broadcast.mediaChanged();
    return feed.close().finally(() => leaving.delete(feed));
  };
  const feedFailed = (feed: FeedRuntime, kind: FeedKind, error: unknown) => {
    const { name } = feed.api;
    if (ended || feeds.get(name) !== feed) return;
    if (feeds.size === 1) return fail(error);
    void removeFeed(feed);
    broadcast.emit({ type: 'feed-failed', feed: name, kind, error });
  };
  /** Register a feed's tracks. The caller starts it. */
  const openFeed = (name: string, input: FeedInput): FeedRuntime => {
    const renderGroup = renderGroups.get(name) ?? MAIN_RENDER_GROUP + renderGroups.size;
    const feed = createFeed({ name, renderGroup }, input, broadcast, feedFailed);
    renderGroups.set(name, renderGroup);
    feeds.set(name, feed);
    return feed;
  };

  const catalogTrack = publisher.registerTrack({ track: CATALOG_TRACK });
  try {
    for (const [name, input] of initial) openFeed(name, input);
    // Last: the presence track cannot be taken back.
    if (initialPresence !== undefined) presencePublisher = publishPresence<object>(publisher, initialPresence);
  } catch (error) {
    // The caller gets no broadcast to close: nothing it registered stays.
    for (const feed of feeds.values()) void feed.close();
    catalogTrack.close();
    throw error;
  }
  const catalog = createDocumentService(catalogTrack);

  async function end(error?: unknown): Promise<void> {
    if (ended) return closing;
    ended = true;
    closing = (async () => {
      const publisherOpen = !catalogTrack.closed;
      await Promise.allSettled([...feeds.values(), ...leaving].map((feed) => feed.close()));
      if (publisherOpen && catalogOpen) {
        // Viewers learn the broadcast ended from an end catalog, while the relay still subscribes to it.
        const sends = catalog.sends;
        catalog.update(buildMsfEndCatalog());
        const deadline = Date.now() + END_CATALOG_WAIT_MS;
        while (catalog.sends === sends && catalogTrack.hasDemand && Date.now() < deadline) {
          await new Promise((resolve) => setTimeout(resolve, 10));
        }
      }
      // A finished broadcast must not stay reachable from a long-lived publisher or signal.
      ends.end = undefined;
      options.signal?.removeEventListener('abort', onAbort);
      lifetime.abort(error ?? new Error('The broadcast is closed'));
      catalogTrack.close();
      await serving;
      // The presence track lasts as long as the publisher: it goes on without the broadcast's media.
      try {
        presencePublisher?.update({ ...(appDocument as object) });
      } catch {}
      if (ownedContext) await ownedContext.close().catch(() => {});
    })().finally(() => resolveClosed(error === undefined ? {} : { error }));
    return closing;
  }

  // Served until the end catalog went out: the application's signal starts the end, it does not cut the catalog off.
  const serving = catalog.serve({ signal: lifetime.signal }).catch((error: unknown) => {
    if (!lifetime.signal.aborted) fail(error);
  });
  // The publisher may outlive many broadcasts: its reaction holds only this box, emptied at the end.
  const ends: EndBox = { end };
  endWithPublisher(publisher, ends);
  const onAbort = () => void end(options.signal?.reason);
  options.signal?.addEventListener('abort', onAbort, { once: true });
  if (options.signal?.aborted) void end(options.signal.reason);

  if (!ended) for (const feed of feeds.values()) feed.start();

  return {
    feed: (name) => feeds.get(name)?.api,
    get feeds() {
      return inOrder().map(({ api }) => api);
    },
    addFeed(name, input) {
      if (ended) throw new Error('The broadcast is closed');
      checkFeed(name, input, options.audioContext);
      if (feeds.has(name)) throw new RangeError(`The broadcast already has a feed ${name}`);
      const feed = openFeed(name, input);
      feed.start();
      broadcast.mediaChanged();
      return feed.api;
    },
    async removeFeed(name) {
      const feed = feeds.get(name);
      if (feed) await removeFeed(feed);
    },
    presence:
      presence === undefined
        ? undefined
        : {
            get document() {
              return appDocument as P;
            },
            update(document) {
              if (typeof document !== 'object' || document === null || Array.isArray(document)) {
                throw new TypeError('presence must be an object');
              }
              if ('media' in document) throw new RangeError('presence must not have a media key');
              // Published before it is kept: a document the presence track refuses leaves the current one in place.
              presencePublisher?.update(ended ? { ...(document as object) } : presenceDocument(document));
              appDocument = document;
            },
          },
    get stats() {
      return {
        catalogSends: catalog.sends,
        feeds: Object.fromEntries(inOrder().map(({ api }) => [api.name, api.stats])),
      };
    },
    closed,
    close: () => end(),
  };
}
