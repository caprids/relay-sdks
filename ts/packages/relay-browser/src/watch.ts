/**
 * `watchBroadcast` plays a broadcast back in a browser (spec/media-layer.md, "Browser broadcasts" and "Watching").
 * It owns the wiring every player on the SDK would otherwise repeat: the catalog and its updates, one playout clock,
 * a frame reader and a video player per feed, renditions, restarts and moves, decoder failures, stalls, the end of the
 * broadcast, and audio held back until the application's `AudioContext` runs.
 */
import {
  AUDIO_ONLY_TARGET_LATENCY_US,
  type AudioInputJoinPhases,
  type AudioInputStats,
  type AudioPlayerInput,
  CATALOG_TRACK,
  createFrameHold,
  createFrameSequencer,
  createPlayoutClock,
  createVideoPlayer,
  type FrameHold,
  findReplacementTrack,
  type MsfCatalogTrack,
  type PlayoutClock,
  parseMsfCatalog,
  type SequencedFrame,
  type VideoPlayer,
  type VideoPlayerJoinPhases,
  type VideoPlayerStats,
} from '@caprid/moq-media';
import type { MoqtObject, PublishingRoots, RestartReason, WantHandlers, WantOptions } from '@caprid/relay';
import {
  createFrameReader,
  createLatestValueReader,
  type FrameReader,
  mediaSubscribeParameters,
} from '@caprid/relay/media';
import { type AudioOutput, createAudioOutput } from './audio-output.js';
import { type AudioSyncMember, createAudioSync } from './audio-sync.js';
import { type AudioChoice, type FeedLayout, feedsOf, sameDecoding, sameTrack, type VideoChoice } from './feeds.js';
import { type BroadcastSubscriber, createWantScope } from './want-scope.js';

export type { BroadcastSubscriber } from './want-scope.js';

/**
 * Lifecycle state of a watched broadcast: `loading` until its first catalog, `ready` while it plays or can play,
 * `ended` once its end catalog arrived or its root has been gone for 30 s, and `errored` after a failure the watcher
 * cannot recover from.
 *
 * A publisher that drops its connection leaves without an end catalog. The broadcast stays `ready` meanwhile, its
 * playing feeds become `stalled`, and they play on by themselves if the root publishes again within the 30 s. After a
 * crash, a feed therefore stays `stalled` for up to 30 s after the relay notices. To remove a participant sooner, follow
 * the presence roster (`createPresenceView` in `@caprid/relay/media`). The 30 s do not run while the subscriber's own
 * connection is down, and start again in full once it is back.
 */
export type BroadcastState = 'loading' | 'ready' | 'ended' | 'errored';

/**
 * Lifecycle state of one feed: `idle` until `play()` and after `pause()`; `loading` from `play()` until its first
 * frame is shown; `playing`; `stalled` when no frame was shown for about a second while playing; `ended` once a
 * catalog update dropped it or the broadcast ended; `errored` after a failure fatal for the feed, which `play()` can
 * retry. A feed that plays only audio can be silent while live, so it is `stalled` only while the broadcast's root is
 * gone and no audio arrives, and `playing` again with the next audio or once the root is back.
 */
export type FeedState = 'idle' | 'loading' | 'playing' | 'stalled' | 'ended' | 'errored';

/**
 * Category of a broadcast error: `catalog` for a catalog that does not parse; `refused` for a want the relay refused
 * for good; `decode` for a decoder failure; `unsupported` for a browser that cannot decode the feed; `connection` when
 * the subscriber stopped; `audio` when the audio player or its loopback could not start; `render` when the
 * application's `render` callback threw.
 */
export type BroadcastErrorKind = 'catalog' | 'refused' | 'decode' | 'unsupported' | 'connection' | 'audio' | 'render';

/** One video rendition of a feed, corresponding to a video alternate in the catalog. */
export interface Rendition {
  /** The track name, which `select` takes. */
  readonly name: string;
  /** The WebCodecs codec string. */
  readonly codec: string;
  /** Coded width in pixels, when the catalog says. */
  readonly width: number | undefined;
  /** Coded height in pixels, when the catalog says. */
  readonly height: number | undefined;
  /** Bits per second, when the catalog says. */
  readonly bitrate: number | undefined;
  /** Frames per second, when the catalog says. */
  readonly framerate: number | undefined;
}

/** Where a feed's audio plays. */
export interface FeedAudioOptions {
  /**
   * The application's context. Create or resume it from a user gesture. Until it runs, the feed holds its audio back
   * and reports `waitingForGesture`. The watcher never closes it.
   */
  context: AudioContext;
  /**
   * Route the audio through a local WebRTC loopback so Chromium's echo canceller hears it. Set this when the page also
   * sends a microphone. Other browsers cancel echo from all page output and ignore this option. Taken from the first
   * feed that plays through the context. Default `false`.
   */
  echoCancellation?: boolean;
  /** The audio's gain, from 0 (silent) up. Default 1. */
  gain?: number;
}

/** What {@link BroadcastFeed.play} plays. */
export interface FeedPlayOptions {
  /**
   * Show a decoded frame when it is due, such as `canvasRenderer(canvas)` from `@caprid/moq-media`. The frame is
   * borrowed; call `frame.clone()` to hold it past the call. Without it, the feed plays its audio only.
   */
  render?: (frame: VideoFrame) => void;
  /** Play the feed's audio through this context. Without it, the feed plays its video only. */
  audio?: FeedAudioOptions;
  /** The rendition to play. Defaults to the one selected last, or the first listed. */
  rendition?: string;
}

/** Counters and join phases of one feed's players, for the current `play()`. */
export interface FeedStats {
  /** The video player's counters, while one plays. */
  readonly video: Readonly<VideoPlayerStats> | undefined;
  /** When each step of the video player's start happened. */
  readonly videoJoin: Readonly<VideoPlayerJoinPhases> | undefined;
  /** The audio input's counters, while one plays. */
  readonly audio: Readonly<AudioInputStats> | undefined;
  /** When each step of the audio input's start happened. */
  readonly audioJoin: Readonly<AudioInputJoinPhases> | undefined;
  /** Times the feed stalled. */
  readonly stalls: number;
  /** Times one of the feed's tracks fell behind and rejoined the live edge. See {@link WatchBroadcastOptions.catchUp}. */
  readonly catchUps: number;
  /** When `play()` was called, in microseconds on the playout clock's local time source (`performance.now()`). */
  readonly playUs: number | undefined;
  /** When the first frame was shown, on the same time source. */
  readonly firstFrameUs: number | undefined;
}

/** A broadcast's counters: when it started and got its first catalog, and each feed's. */
export interface BroadcastStats {
  /** When `watchBroadcast` was called, in microseconds on `performance.now()`'s time source. */
  readonly startedUs: number;
  /** When the first catalog was read, on the same time source. */
  readonly catalogUs: number | undefined;
  /** Each listed feed's stats, by name. */
  readonly feeds: Readonly<Record<string, FeedStats>>;
}

/** The broadcast's state changed. */
export interface BroadcastStateEvent {
  /** Which event this is. */
  readonly type: 'state';
  /** The new state. */
  readonly state: BroadcastState;
}

/**
 * A catalog update added or dropped feeds, such as when a participant starts or stops sharing a screen. The first
 * catalog adds all of its feeds. Call `play` on an added feed to show it.
 */
export interface FeedsEvent {
  /** Which event this is. */
  readonly type: 'feeds';
  /** The feeds listed now, in catalog order. */
  readonly feeds: readonly BroadcastFeed[];
  /** The feeds this update added, each `idle` until it plays. A feed that was dropped and listed again is a new one. */
  readonly added: readonly BroadcastFeed[];
  /** The feeds this update dropped, each `ended`. */
  readonly removed: readonly BroadcastFeed[];
}

/** The fields every event of one feed has. */
export interface FeedEventBase {
  /** The feed's name. */
  readonly feed: string;
}

/** A feed's state changed. Transitions to `stalled` and back to `playing` mark a stall and its recovery. */
export interface FeedStateEvent extends FeedEventBase {
  /** Which event this is. */
  readonly type: 'feed-state';
  /** The new state. */
  readonly state: FeedState;
}

/**
 * A catalog update changed a feed's renditions. When a publisher replaces a rendition, the watcher follows it and
 * keeps it selected.
 */
export interface RenditionsEvent extends FeedEventBase {
  /** Which event this is. */
  readonly type: 'renditions';
  /** The renditions listed now. */
  readonly renditions: readonly Rendition[];
}

/** The rendition delivering changed, at a switch's keyframe. */
export interface ActiveRenditionEvent extends FeedEventBase {
  /** Which event this is. */
  readonly type: 'active';
  /** The rendition delivering now, or `undefined` once the feed stopped. */
  readonly rendition: string | undefined;
}

/** The first frame since `play()` was shown. */
export interface FirstFrameEvent extends FeedEventBase {
  /** Which event this is. */
  readonly type: 'first-frame';
  /** The frame's timestamp on the broadcast timeline, in microseconds. */
  readonly timestampUs: number;
}

/** The shown frames' display size changed. */
export interface FrameSizeEvent extends FeedEventBase {
  /** Which event this is. */
  readonly type: 'frame-size';
  /** Display width in pixels. */
  readonly width: number;
  /** Display height in pixels. */
  readonly height: number;
}

/** The feed's audio started or stopped waiting for its `AudioContext` to run, which needs a user gesture. */
export interface WaitingForGestureEvent extends FeedEventBase {
  /** Which event this is. */
  readonly type: 'waiting-for-gesture';
  /** Whether the audio waits now. */
  readonly waiting: boolean;
}

/**
 * Something failed. A fatal error of a feed stops that feed (`errored`); a fatal error without a feed stops the
 * broadcast. The watcher reports recoverable errors and continues playback.
 */
export interface BroadcastErrorEvent {
  /** Which event this is. */
  readonly type: 'error';
  /** The feed that failed, or `undefined` for the broadcast. */
  readonly feed: string | undefined;
  /** What failed. */
  readonly kind: BroadcastErrorKind;
  /** Whether it stopped the feed, or the broadcast. */
  readonly fatal: boolean;
  /** The failure. */
  readonly error: unknown;
}

/**
 * One of a feed's subscriptions restarted and its player reset. `reason` comes from the supervised subscriber:
 * `'catch-up'` when the track fell behind and rejoined the live edge ({@link WatchBroadcastOptions.catchUp}), or a
 * connection, generation, or relay restart otherwise.
 */
export interface RestartEvent {
  /** Which event this is. */
  readonly type: 'restart';
  /** The feed whose subscription restarted. */
  readonly feed: string;
  /** Which of its tracks. */
  readonly media: 'video' | 'audio';
  /** Why it restarted. */
  readonly reason: RestartReason;
}

/** Event delivered to `onEvent`. Narrow on `type`. */
export type BroadcastEvent =
  | BroadcastStateEvent
  | FeedsEvent
  | FeedStateEvent
  | RenditionsEvent
  | ActiveRenditionEvent
  | FirstFrameEvent
  | FrameSizeEvent
  | WaitingForGestureEvent
  | RestartEvent
  | BroadcastErrorEvent;

/**
 * One feed of a watched broadcast, corresponding to a render group of its catalog with at most one video track (with
 * renditions) and one audio track.
 */
export interface BroadcastFeed {
  /**
   * The feed's name, as its publisher gave it to `publishBroadcast`: `main` for a single-feed broadcast. From another
   * publisher, it is the label the feed's tracks share, or derived from their names, or else `group-<render group>`.
   */
  readonly name: string;
  /** Current state of the feed. */
  readonly state: FeedState;
  /** Whether the feed lists a video track. */
  readonly hasVideo: boolean;
  /** Whether the feed lists an audio track this browser can be configured to decode. */
  readonly hasAudio: boolean;
  /** The video renditions, in catalog order. */
  readonly renditions: readonly Rendition[];
  /** The rendition delivering now, or `undefined`. */
  readonly active: string | undefined;
  /** The rendition `play` wants (the selected one, or the first listed). */
  readonly selected: string | undefined;
  /** Whether the feed's audio waits for its `AudioContext` to run. */
  readonly waitingForGesture: boolean;
  /**
   * Microseconds of broadcast time since the first frame shown after `play()`. It holds still while the feed stalls,
   * so it never runs ahead of the picture. `undefined` before the first frame.
   */
  readonly positionUs: number | undefined;
  /** The audio's gain, from 0 up. */
  gain: number;
  /** The players' counters and join phases. */
  readonly stats: FeedStats;
  /**
   * Want the feed's tracks, joining at the live edge, and play them. While playing, a second call replaces `render` and
   * the audio options. Throws once the feed or the broadcast ended.
   */
  play(options: FeedPlayOptions): void;
  /** Unwant the feed's tracks and stop its players. The catalog stays wanted, and `play()` rejoins at the live edge. */
  pause(): void;
  /**
   * Play another rendition. While playing, the switch is make-before-break, so the current rendition keeps playing
   * until the new one's next keyframe arrives and `active` updates. Throws for a name the feed does not list.
   */
  select(rendition: string): void;
}

/** Options for {@link watchBroadcast}. */
export interface WatchBroadcastOptions {
  /**
   * Treat `namespace` as a supervised publisher's root and follow its newest generation. Pass `false` for a plain
   * publisher, or a supervised one with `generations: false`, whose broadcast is at `namespace` itself. Default `true`.
   */
  generations?: boolean;
  /**
   * Prefix of every want key the watcher uses on the subscriber, so the application's own wants and other watchers
   * never collide with them. Defaults to a prefix unique to this watcher.
   */
  keyPrefix?: string;
  /**
   * What a feed does when it falls behind the live edge, such as when the relay holds a backlog for this viewer after
   * a stall. Default `true`.
   *
   * - `true`: catch up. When a track's frames keep arriving too late to play, the watcher drops the backlog and
   *   rejoins the live edge (a `restart` event with reason `'catch-up'`, counted in `stats.catchUps`). Video resumes
   *   at the next keyframe, so the picture cuts briefly, but the viewer stays live. This fits interactive applications
   *   such as calls and live chat, where lag breaks the conversation.
   * - `false`: do not skip to live because the viewer fell behind. Frames that arrive too late are dropped, so the
   *   picture can freeze, until the delay has held steady for the clock's target latency (2 s to start with, or 500 ms
   *   while the broadcast has no video). Playback then goes on from the late frames, that far behind live for as long as frames keep arriving that late. If the
   *   backlog clears, the viewer jumps forward. This suits one-to-many viewing such as a broadcast or a watch-along
   *   stream, where being live matters less than not skipping ahead after each stall. A Video.js-style live player
   *   usually wants this.
   *
   * Leave it on for a video call, and turn it off for a live-stream player.
   *
   * A track counts as behind once its frames have arrived late for `min(1 s, target latency / 2)`, read from the
   * playout clock's current target latency. It stays below the target latency, so the watcher catches up before the
   * clock would re-anchor on the late frames. The target latency follows the broadcast's keyframe interval. While the
   * catalog lists no video, it is `AUDIO_ONLY_TARGET_LATENCY_US` (500 ms), so audio catches up after 250 ms. It changes
   * without interrupting the audio when video is added or removed. Muted video is still listed, and so is video that
   * no feed plays.
   */
  catchUp?: boolean;
  /** Shorthand to play the first feed with video, with this `render`, as soon as the catalog lists it. */
  render?: (frame: VideoFrame) => void;
  /** Shorthand to play that feed's audio through this context. */
  audio?: FeedAudioOptions;
  /** Called for each broadcast and feed event. Exceptions thrown by the callback are logged with `console.error`. */
  onEvent?(event: BroadcastEvent): void;
}

/** A broadcast being watched. Create one with {@link watchBroadcast}. */
export interface BroadcastWatcher {
  /** Current state of the broadcast. */
  readonly state: BroadcastState;
  /** The failure that made the broadcast `errored`. */
  readonly error: unknown;
  /** The feeds the latest catalog lists, in catalog order. */
  readonly feeds: readonly BroadcastFeed[];
  /** The listed feed of that name, or `undefined`. */
  feed(name: string): BroadcastFeed | undefined;
  /** When the broadcast started and every feed's counters. */
  readonly stats: BroadcastStats;
  /** Whether `close()` was called. */
  readonly closed: boolean;
  /**
   * Stop every feed and unwant every key the watcher holds. The subscriber and any `AudioContext` stay the
   * application's. Idempotent; no event follows it.
   */
  close(): void;
}

// Playing with no frame shown for this long is a stall.
const STALL_AFTER_MS = 1_000;
const TICK_MS = 250;
// How long a root can be gone before its broadcast ends: a publisher that lost its connection reconnects, with backoff.
const ROOT_GONE_MS = 30_000;
// Room held audio leaves under a lower target latency before it applies: the 40 ms the audio player keeps free, and as
// much again for audio that reached the worklet since its last report.
const AUDIO_MARGIN_US = 80_000;
// A new audio input's counters say nothing of the frames it was just given until they decode and the worklet reports.
const AUDIO_SETTLE_US = 200_000;

let watchers = 0;

interface VideoRun {
  choice: VideoChoice;
  readonly player: VideoPlayer;
  readonly reader: FrameReader;
  readonly handlers: WantHandlers;
  /** The player's `stats.decoded` at its last decoder failure: none since means the new decoder decoded nothing. */
  decodedAtFailure: number;
  /** The choice whose config the player decodes with. */
  configured: VideoChoice;
}

interface AudioRun {
  readonly choice: AudioChoice;
  readonly output: AudioOutput;
  readonly reader: FrameReader;
  /** Keeps the frames that arrive while the audio player loads. */
  readonly hold: FrameHold<SequencedFrame>;
  /** Keeps the input on the clock the broadcast's other audio plays on. */
  readonly sync: AudioSyncMember;
  input: AudioPlayerInput | undefined;
}

interface Playing {
  render: ((frame: VideoFrame) => void) | undefined;
  audio: FeedAudioOptions | undefined;
  video: VideoRun | undefined;
  audioRun: AudioRun | undefined;
  /** The audio player failed to load for this play: the feed plays on without audio. */
  audioFailed: boolean;
  playUs: number;
  firstFrameUs: number | undefined;
  originUs: number | undefined;
  lastShownMs: number;
  /** When audio last arrived, or `play()`. */
  lastHeardMs: number;
  size: { width: number; height: number } | undefined;
}

interface Feed {
  readonly api: BroadcastFeed;
  layout: FeedLayout;
  state: FeedState;
  selected: string | undefined;
  active: string | undefined;
  waitingForGesture: boolean;
  gain: number;
  stalls: number;
  catchUps: number;
  positionUs: number | undefined;
  playing: Playing | undefined;
  /** The last play's stats, kept after `pause()`. */
  lastStats: FeedStats | undefined;
}

function sameNamespace(a: readonly string[], b: readonly string[]): boolean {
  return a.length === b.length && a.every((field, index) => field === b[index]);
}

function renditionOf({ track }: VideoChoice): Rendition {
  return {
    name: track.name,
    codec: track.codec,
    width: track.width,
    height: track.height,
    bitrate: track.bitrate,
    framerate: track.framerate,
  };
}

function sameRenditions(a: readonly VideoChoice[], b: readonly VideoChoice[]): boolean {
  return (
    a.length === b.length &&
    a.every(
      (choice, index) => JSON.stringify(renditionOf(choice)) === JSON.stringify(renditionOf(b[index] as VideoChoice)),
    )
  );
}

const errorName = (error: unknown) => (error instanceof Error ? error.name : undefined);

/**
 * Watch the broadcast whose catalog is published at `namespace`. Reads its catalog, lists its feeds and renditions,
 * and plays the feeds the application asks for on one playout clock. Passing `{ render, audio }` plays the first feed
 * with video at once. The watcher borrows `subscriber` and never closes or rotates it; `close()` unwants only the keys
 * it holds.
 *
 * ```ts
 * const watcher = watchBroadcast(subscriber, ['room', 'ada'], {
 *   render: canvasRenderer(canvas),
 *   audio: { context },
 *   onEvent: (event) => console.log(event),
 * });
 * watcher.feed('main')?.select('video-180p');
 * watcher.close();
 * ```
 */
export function watchBroadcast(
  subscriber: BroadcastSubscriber,
  namespace: readonly string[],
  options: WatchBroadcastOptions = {},
): BroadcastWatcher {
  const root = [...namespace];
  const generations = options.generations ?? true;
  const catchUp = options.catchUp ?? true;
  const prefix = options.keyPrefix ?? `watch-broadcast/${++watchers}/`;
  const scope = createWantScope(subscriber, prefix);
  const playout = createPlayoutClock();
  /** Whether the latest catalog lists video, muted or not, and whether or not a feed plays it. */
  let hasVideo = false;
  /** Whether any catalog so far listed no video: from then on, a lower target latency waits for the audio to fit it. */
  let guardAudio = false;
  let targetLatencyUs = playout.targetLatencyUs;
  /**
   * The broadcast's clock, with the audio-only target latency while the catalog lists no video. Only this reading
   * changes: `due` still judges video by the clock's own target, and only video that plays asks it.
   */
  const clock: PlayoutClock = Object.create(playout, {
    targetLatencyUs: {
      get: () => {
        const next = hasVideo ? playout.targetLatencyUs : AUDIO_ONLY_TARGET_LATENCY_US;
        // Cutting the buffer down to a lower target, or resyncing on a frame further ahead than it, would be heard. The
        // clock's own can be the lower one too: video that joins often starts with two keyframes a frame apart, which
        // makes it a few tens of milliseconds until the next.
        if (!guardAudio || next >= targetLatencyUs || heldAudioFits(next)) targetLatencyUs = next;
        return targetLatencyUs;
      },
    },
  });
  const audioSync = createAudioSync(clock);
  /**
   * The clock as one audio run's sequencer judges lateness by it. Audio arrives some tens of milliseconds older than the
   * picture captured with it, so against a clock the picture anchored first every audio frame can be past the late-drop
   * limit. So can one feed's audio against a clock that another's paces. Dropped, it would never reach the player whose
   * report puts the clock on it. So until this run's own audio has settled on the clock since its last reset, audio late
   * by up to a quarter of the target latency is let through, the bound the sequencer takes for audio that resumes after
   * a silence.
   */
  const audioClockFor = (member: AudioSyncMember): PlayoutClock =>
    Object.create(clock, {
      lateDropUs: {
        get: () => (member.settled ? playout.lateDropUs : Math.max(playout.lateDropUs, clock.targetLatencyUs / 4)),
      },
    });
  const startedUs = clock.localNow();
  const outputs = new Map<AudioContext, AudioOutput>();
  let state: BroadcastState = 'loading';
  let error: unknown;
  let closed = false;
  let catalogUs: number | undefined;
  let feeds: Feed[] = [];
  let listed: readonly BroadcastFeed[] = [];
  let tracks: MsfCatalogTrack[] = [];
  let at = root;
  let shorthandStarted = !options.render && !options.audio;
  let ticker: ReturnType<typeof setInterval> | undefined;
  let roots: PublishingRoots | undefined;
  /** Set while the root is gone: since when, and the timer that ends the broadcast if it stays gone. */
  let gone: { readonly sinceMs: number; readonly timer: ReturnType<typeof setInterval> } | undefined;

  const emit = (event: BroadcastEvent) => {
    if (closed || !options.onEvent) return;
    try {
      options.onEvent(event);
    } catch (thrown) {
      // biome-ignore lint/suspicious/noConsole: the application's handler failed and has no caller to report to
      console.error(new Error('onEvent threw; the watcher carries on', { cause: thrown }));
    }
  };

  const setFeedState = (feed: Feed, next: FeedState) => {
    if (feed.state === next) return;
    feed.state = next;
    emit({ type: 'feed-state', feed: feed.layout.name, state: next });
  };

  const setActive = (feed: Feed, rendition: string | undefined) => {
    if (feed.active === rendition) return;
    feed.active = rendition;
    emit({ type: 'active', feed: feed.layout.name, rendition });
  };

  const setWaiting = (feed: Feed, waiting: boolean) => {
    if (feed.waitingForGesture === waiting) return;
    feed.waitingForGesture = waiting;
    emit({ type: 'waiting-for-gesture', feed: feed.layout.name, waiting });
  };

  const feedError = (feed: Feed, kind: BroadcastErrorKind, fatal: boolean, cause: unknown) => {
    if (fatal) {
      stopPlayback(feed);
      setFeedState(feed, 'errored');
    }
    emit({ type: 'error', feed: feed.layout.name, kind, fatal, error: cause });
  };

  /** Want options for a catalog track: a track served beside the catalog follows the root's generations. */
  const wantTarget = (track: MsfCatalogTrack): Pick<WantOptions, 'namespace' | 'track' | 'generations'> => ({
    namespace: track.namespace,
    track: track.name,
    generations: generations && sameNamespace(track.namespace, root),
  });

  /**
   * The sequencer option that turns catch-up on, or nothing with `catchUp: false`. Half the clock's current target
   * latency, at most 1 s: below the target latency, so a track catches up before the clock re-anchors on its late
   * frames, however short the keyframe interval makes the target.
   */
  const catchUpOption = catchUp
    ? { catchUpAfterUs: (targetLatencyUs: number) => Math.min(1_000_000, targetLatencyUs / 2) }
    : {};

  const restarted = (feed: Feed, media: 'video' | 'audio', reason: RestartReason) => {
    if (reason === 'catch-up') feed.catchUps++;
    emit({ type: 'restart', feed: feed.layout.name, media, reason });
  };

  /**
   * Whether every feed's output delay and held audio, in its player or waiting for the clock, fit a target latency.
   * Audio whose player still loads, or that was only just handed to it, does not fit yet. A feed whose audio is paused,
   * failed, or waiting for its context has no run, and holds nothing.
   */
  const heldAudioFits = (targetUs: number) =>
    feeds.every(({ playing }) => {
      const run = playing?.audioRun;
      if (!run) return true;
      const { input } = run;
      if (!input || clock.localNow() - input.joinPhases.addedUs < AUDIO_SETTLE_US) return false;
      const { bufferedUs, jitterTargetUs } = input.stats;
      const aheadUs = Math.max(input.playoutLeadUs + Math.max(0, bufferedUs - jitterTargetUs), run.sync.waitingAheadUs);
      return aheadUs <= targetUs - AUDIO_MARGIN_US;
    });

  const anyPlaying = () => feeds.some((feed) => feed.playing);

  /** Moves a playing feed's position up to the clock's; it holds still while the feed is not playing. */
  const updatePosition = (feed: Feed) => {
    const playing = feed.playing;
    if (playing?.originUs === undefined || feed.state !== 'playing') return;
    const position = clock.position();
    if (position !== undefined) feed.positionUs = Math.max(feed.positionUs ?? 0, position - playing.originUs);
  };

  const tick = () => {
    const now = performance.now();
    for (const feed of feeds) {
      updatePosition(feed);
      const playing = feed.playing;
      if (!playing || feed.state !== 'playing') continue;
      // Audio alone can be silent while live, so without video only a root that is gone makes a stall.
      const lastMs = playing.video ? playing.lastShownMs : gone && Math.max(playing.lastHeardMs, gone.sinceMs);
      if (lastMs !== undefined && now - lastMs > STALL_AFTER_MS) {
        feed.stalls++;
        setFeedState(feed, 'stalled');
      }
    }
  };

  const syncTicker = () => {
    if (anyPlaying()) ticker ??= setInterval(tick, TICK_MS);
    else if (ticker !== undefined) {
      clearInterval(ticker);
      ticker = undefined;
    }
  };

  const desiredVideo = (feed: Feed): VideoChoice | undefined =>
    feed.layout.video.find((choice) => choice.track.name === feed.selected) ?? feed.layout.video[0];

  const onShown = (feed: Feed, playing: Playing, frame: VideoFrame) => {
    playing.lastShownMs = performance.now();
    if (playing.originUs === undefined) {
      playing.originUs = frame.timestamp;
      playing.firstFrameUs = clock.localNow();
      emit({ type: 'first-frame', feed: feed.layout.name, timestampUs: frame.timestamp });
    }
    const { displayWidth: width, displayHeight: height } = frame;
    if (playing.size?.width !== width || playing.size?.height !== height) {
      playing.size = { width, height };
      emit({ type: 'frame-size', feed: feed.layout.name, width, height });
    }
    if (feed.state !== 'playing') setFeedState(feed, 'playing');
    else updatePosition(feed);
  };

  /** A feed that plays only audio plays again: its root is back, or audio arrived while it was gone. */
  const audioResumed = (feed: Feed) => {
    const playing = feed.playing;
    if (!playing?.audioRun?.input || playing.video) return;
    if (feed.state === 'loading' || feed.state === 'stalled') setFeedState(feed, 'playing');
  };

  const onVideoError = (feed: Feed, run: VideoRun, cause: unknown) => {
    if (feed.playing?.video !== run) return;
    const name = errorName(cause);
    // A frame marked key that is not one: the decoder is intact and the player waits for the next keyframe.
    if (name === 'DataError') {
      feedError(feed, 'decode', false, cause);
      return;
    }
    // The player stops for good when a decoder rejects the config or fails before it decodes anything: the same
    // config would fail the same way. After any other failure it opens another decoder at the next keyframe.
    const { decoded } = run.player.stats;
    const fatal = name === 'NotSupportedError' || decoded === run.decodedAtFailure;
    run.decodedAtFailure = decoded;
    feedError(feed, name === 'NotSupportedError' ? 'unsupported' : 'decode', fatal, cause);
  };

  const startVideo = (feed: Feed, playing: Playing, choice: VideoChoice): VideoRun => {
    const key = `${feed.layout.name}/video`;
    const player = createVideoPlayer({
      clock,
      decoderConfig: choice.config,
      render: (frame) => {
        if (feed.playing !== playing || !playing.render) return;
        try {
          playing.render(frame);
        } catch (thrown) {
          emit({ type: 'error', feed: feed.layout.name, kind: 'render', fatal: false, error: thrown });
          return;
        }
        onShown(feed, playing, frame);
      },
      onError: (cause) => onVideoError(feed, run, cause),
    });
    const reader = createFrameReader(createFrameSequencer({ clock, ...catchUpOption }), {
      onFrame: player.push,
      onCatchUp: () => scope.catchUp(key),
    });
    const run: VideoRun = {
      choice,
      player,
      reader,
      decodedAtFailure: 0,
      configured: choice,
      handlers: {
        ...reader,
        onSubscribed: (info, context) => {
          reader.onSubscribed(info, context);
          // A move to another namespace subscribes afresh rather than switching: decode the new track with its config.
          if (context.track === run.choice.track.name && run.configured !== run.choice) {
            run.configured = run.choice;
            player.configure(run.choice.config);
          }
          setActive(feed, context.track);
        },
        onRestarted: (info) => {
          reader.onRestarted();
          // The frames still waiting belong to the subscription that ended, and would look due once the clock moves.
          player.reset();
          if (feed.playing?.video === run) restarted(feed, 'video', info.reason);
        },
        onSwitched: (info) => {
          reader.onSwitched(info);
          // A rendition switch or a follow of a revision cuts over at the new track's keyframe: decode it with its own
          // config from there.
          if (info.to.track === run.choice.track.name) {
            run.configured = run.choice;
            player.configure(run.choice.config);
          }
          setActive(feed, info.to.track);
        },
        onError: (cause) => {
          if (feed.playing?.video === run) feedError(feed, 'refused', true, cause);
        },
      },
    };
    scope.want(
      key,
      {
        ...wantTarget(choice.track),
        parameters: mediaSubscribeParameters('video'),
        // A switch cuts over at a group's first object, its keyframe, so the new track decodes at once.
        until: (object: MoqtObject) => object.objectId === 0,
      },
      run.handlers,
    );
    return run;
  };

  const stopVideo = (feed: Feed, run: VideoRun) => {
    scope.unwant(`${feed.layout.name}/video`);
    run.reader.close();
    run.player.close();
  };

  const syncVideo = (feed: Feed, playing: Playing) => {
    const desired = playing.render ? desiredVideo(feed) : undefined;
    const run = playing.video;
    if (!desired) {
      if (run) {
        stopVideo(feed, run);
        playing.video = undefined;
        setActive(feed, undefined);
      }
      return;
    }
    if (!run) {
      if (typeof VideoDecoder === 'undefined') {
        feedError(feed, 'unsupported', true, new Error('This browser cannot decode video with WebCodecs'));
        return;
      }
      // Video can join audio that has played for a while: a stall counts from here.
      playing.lastShownMs = performance.now();
      playing.video = startVideo(feed, playing, desired);
      return;
    }
    const current = run.choice;
    run.choice = desired;
    if (!sameTrack(desired.track, current.track)) {
      // Make-before-break: the want moves, and the current track plays until the new one's keyframe.
      scope.want(
        `${feed.layout.name}/video`,
        {
          ...wantTarget(desired.track),
          parameters: mediaSubscribeParameters('video'),
          until: (object: MoqtObject) => object.objectId === 0,
        },
        run.handlers,
      );
    } else if (!sameDecoding(desired.track, current.track)) {
      run.configured = desired;
      run.player.configure(desired.config);
    } else if (run.configured === current) {
      run.configured = desired;
    }
  };

  const outputFor = (audio: FeedAudioOptions): AudioOutput => {
    let output = outputs.get(audio.context);
    if (!output) {
      const created = createAudioOutput(audio.context, {
        echoCancellation: audio.echoCancellation ?? false,
        onChange: () => {
          for (const feed of feeds) {
            if (feed.playing?.audio?.context === created.context) syncAudio(feed, feed.playing);
          }
        },
        onLoopbackError: (cause) => emit({ type: 'error', feed: undefined, kind: 'audio', fatal: false, error: cause }),
      });
      output = created;
      outputs.set(audio.context, output);
    }
    return output;
  };

  const stopAudio = (feed: Feed, run: AudioRun) => {
    scope.unwant(`${feed.layout.name}/audio`);
    run.reader.close();
    run.hold.clear();
    run.input?.remove();
    run.sync.leave();
  };

  /** The feed's audio fails for good: a feed with video plays on without it, a feed without video errors. */
  const failAudio = (feed: Feed, playing: Playing, kind: BroadcastErrorKind, cause: unknown) => {
    if (!playing.video) {
      feedError(feed, kind, true, cause);
      return;
    }
    if (playing.audioRun) stopAudio(feed, playing.audioRun);
    playing.audioRun = undefined;
    playing.audioFailed = true;
    emit({ type: 'error', feed: feed.layout.name, kind, fatal: false, error: cause });
  };

  const syncAudio = (feed: Feed, playing: Playing) => {
    const choice = feed.layout.audio;
    const audio = playing.audio;
    const output = audio && choice ? outputFor(audio) : undefined;
    const current = playing.audioRun;
    const keep =
      current &&
      output === current.output &&
      output.running &&
      choice &&
      sameTrack(choice.track, current.choice.track) &&
      sameDecoding(choice.track, current.choice.track);
    if (current && !keep) {
      stopAudio(feed, current);
      playing.audioRun = undefined;
    }
    setWaiting(feed, !!output && !output.running);
    // The application's handler may have paused the feed or closed the watcher.
    if (closed || feed.playing !== playing) return;
    if (!output || !choice || !output.running || playing.audioFailed) return;
    output.start();
    if (output.status.state === 'failed') {
      failAudio(feed, playing, 'audio', output.status.error);
      return;
    }
    let run = playing.audioRun;
    if (!run) {
      const key = `${feed.layout.name}/audio`;
      const hold = createFrameHold<SequencedFrame>();
      const sync = audioSync.join();
      const reader = createFrameReader(
        createFrameSequencer({ clock: audioClockFor(sync), grouping: 'frame', ...catchUpOption }),
        {
          onFrame: (frame) => {
            playing.lastHeardMs = performance.now();
            hold.push(frame);
            audioResumed(feed);
          },
          onCatchUp: () => scope.catchUp(key),
        },
      );
      const started: AudioRun = { choice, output, reader, hold, sync, input: undefined };
      run = started;
      playing.audioRun = started;
      scope.want(
        key,
        { ...wantTarget(choice.track), parameters: mediaSubscribeParameters('audio') },
        {
          ...reader,
          onRestarted: (info) => {
            reader.onRestarted();
            started.sync.reset();
            if (playing.audioRun === started) restarted(feed, 'audio', info.reason);
          },
          onError: (cause) => {
            if (playing.audioRun === started) failAudio(feed, playing, 'refused', cause);
          },
        },
      );
    }
    if (run.input || output.status.state !== 'ready') return;
    run.input = output.status.player.addInput({
      clock: run.sync.clock,
      decoderConfig: choice.config,
      gain: feed.gain,
      onError: (cause) => {
        if (playing.audioRun !== run) return;
        // A decoder that refuses the config refuses it every time; anything else is played through.
        if (errorName(cause) === 'NotSupportedError') failAudio(feed, playing, 'unsupported', cause);
        else emit({ type: 'error', feed: feed.layout.name, kind: 'decode', fatal: false, error: cause });
      },
    });
    run.sync.attach(run.input);
    run.hold.release(run.sync.push);
    // A feed without video is playing once its audio is. With its root gone, that takes audio that had arrived.
    if (!gone || run.hold.stats.released > 0) audioResumed(feed);
  };

  const statsOf = (feed: Feed): FeedStats => {
    const playing = feed.playing;
    if (!playing) {
      return (
        feed.lastStats ?? {
          video: undefined,
          videoJoin: undefined,
          audio: undefined,
          audioJoin: undefined,
          stalls: feed.stalls,
          catchUps: feed.catchUps,
          playUs: undefined,
          firstFrameUs: undefined,
        }
      );
    }
    return {
      video: playing.video?.player.stats,
      videoJoin: playing.video?.player.joinPhases,
      audio: playing.audioRun?.input?.stats,
      audioJoin: playing.audioRun?.input?.joinPhases,
      stalls: feed.stalls,
      catchUps: feed.catchUps,
      playUs: playing.playUs,
      firstFrameUs: playing.firstFrameUs,
    };
  };

  function stopPlayback(feed: Feed) {
    const playing = feed.playing;
    if (!playing) return;
    updatePosition(feed);
    feed.lastStats = { ...statsOf(feed), video: playing.video && { ...playing.video.player.stats } };
    feed.playing = undefined;
    if (playing.video) stopVideo(feed, playing.video);
    if (playing.audioRun) stopAudio(feed, playing.audioRun);
    setWaiting(feed, false);
    setActive(feed, undefined);
    syncTicker();
  }

  const play = (feed: Feed, playOptions: FeedPlayOptions) => {
    if (closed || state === 'ended' || state === 'errored')
      throw new Error(`The broadcast is ${closed ? 'closed' : state}`);
    if (feed.state === 'ended') throw new Error(`The feed ${feed.layout.name} ended`);
    if (playOptions.rendition !== undefined) select(feed, playOptions.rendition);
    const render = playOptions.render;
    const audio = playOptions.audio;
    if (audio?.gain !== undefined) feed.api.gain = audio.gain;
    let playing = feed.playing;
    if (!playing) {
      // The first feed to play starts the broadcast's clock afresh; later ones join it, so they stay in sync.
      if (!anyPlaying()) clock.reset();
      playing = {
        render,
        audio,
        video: undefined,
        audioRun: undefined,
        audioFailed: false,
        playUs: clock.localNow(),
        firstFrameUs: undefined,
        originUs: undefined,
        lastShownMs: performance.now(),
        lastHeardMs: performance.now(),
        size: undefined,
      };
      feed.playing = playing;
      feed.positionUs = undefined;
      setFeedState(feed, 'loading');
      // The application's handler may have paused the feed or closed the watcher.
      if (closed || feed.playing !== playing) return;
    } else {
      playing.render = render;
      if (playing.audio?.context !== audio?.context) playing.audioFailed = false;
      playing.audio = audio;
    }
    syncTicker();
    syncVideo(feed, playing);
    if (feed.playing === playing) syncAudio(feed, playing);
  };

  const select = (feed: Feed, rendition: string) => {
    if (!feed.layout.video.some((choice) => choice.track.name === rendition)) {
      throw new RangeError(`The feed ${feed.layout.name} has no rendition ${rendition}`);
    }
    feed.selected = rendition;
    if (feed.playing) syncVideo(feed, feed.playing);
  };

  const createFeed = (layout: FeedLayout): Feed => {
    const feed: Feed = {
      layout,
      state: 'idle',
      selected: undefined,
      active: undefined,
      waitingForGesture: false,
      gain: 1,
      stalls: 0,
      catchUps: 0,
      positionUs: undefined,
      playing: undefined,
      lastStats: undefined,
      api: {
        get name() {
          return feed.layout.name;
        },
        get state() {
          return feed.state;
        },
        get hasVideo() {
          return feed.layout.video.length > 0;
        },
        get hasAudio() {
          return feed.layout.audio !== undefined;
        },
        get renditions() {
          return feed.layout.video.map(renditionOf);
        },
        get active() {
          return feed.active;
        },
        get selected() {
          return desiredVideo(feed)?.track.name;
        },
        get waitingForGesture() {
          return feed.waitingForGesture;
        },
        get positionUs() {
          updatePosition(feed);
          return feed.positionUs;
        },
        get gain() {
          return feed.gain;
        },
        set gain(value: number) {
          if (!Number.isFinite(value) || value < 0) throw new RangeError('gain must be a number from 0 up');
          feed.gain = value;
          const input = feed.playing?.audioRun?.input;
          if (input) input.gain = value;
        },
        get stats() {
          return statsOf(feed);
        },
        play: (playOptions) => play(feed, playOptions),
        pause: () => {
          if (!feed.playing) return;
          stopPlayback(feed);
          setFeedState(feed, 'idle');
        },
        select: (rendition) => select(feed, rendition),
      },
    };
    return feed;
  };

  /** A catalog update: the feed keeps its selection, following a replaced rendition to its replacement. */
  const updateFeed = (feed: Feed, layout: FeedLayout) => {
    const previous = feed.layout;
    if (feed.selected !== undefined && !layout.video.some((choice) => choice.track.name === feed.selected)) {
      const old = previous.video.find((choice) => choice.track.name === feed.selected)?.track;
      const replacement = old && findReplacementTrack(old, tracks);
      feed.selected = layout.video.some((choice) => choice.track.name === replacement?.name)
        ? replacement?.name
        : undefined;
    }
    feed.layout = layout;
    if (!sameRenditions(previous.video, layout.video)) {
      emit({ type: 'renditions', feed: layout.name, renditions: layout.video.map(renditionOf) });
    }
    const playing = feed.playing;
    if (playing) {
      syncVideo(feed, playing);
      if (feed.playing === playing) syncAudio(feed, playing);
    }
  };

  const setState = (next: BroadcastState) => {
    if (state === next) return;
    state = next;
    emit({ type: 'state', state: next });
  };

  const stopWaiting = () => {
    if (gone) clearInterval(gone.timer);
    gone = undefined;
  };

  const rootReturned = () => {
    if (!gone) return;
    stopWaiting();
    for (const feed of feeds) audioResumed(feed);
  };

  /**
   * The root stopped publishing with no end catalog. Its publisher may only have lost its connection: the wants stay,
   * and the broadcast ends if the root is gone for `ROOT_GONE_MS`. While the subscriber itself is not connected it
   * cannot see the root return, so the wait starts again from when it is back.
   */
  const rootLeft = () => {
    if (gone || closed || state === 'ended' || state === 'errored') return;
    const sinceMs = performance.now();
    let connectedMs = sinceMs;
    const timer = setInterval(() => {
      const now = performance.now();
      if ((subscriber.status ?? 'live') !== 'live') connectedMs = now;
      else if (now - connectedMs >= ROOT_GONE_MS) end();
    }, TICK_MS);
    gone = { sinceMs, timer };
  };

  /** Stop everything the watcher holds, keeping its state. */
  const release = () => {
    stopWaiting();
    for (const feed of feeds) stopPlayback(feed);
    scope.clear();
    roots?.close();
    roots = undefined;
    for (const output of outputs.values()) output.close();
    outputs.clear();
    syncTicker();
  };

  const end = () => {
    if (state === 'ended' || state === 'errored' || closed) return;
    for (const feed of feeds) {
      stopPlayback(feed);
      setFeedState(feed, 'ended');
    }
    release();
    setState('ended');
  };

  const fail = (kind: BroadcastErrorKind, cause: unknown) => {
    if (state === 'ended' || state === 'errored' || closed) return;
    error = cause;
    for (const feed of feeds) {
      stopPlayback(feed);
      setFeedState(feed, 'errored');
    }
    release();
    setState('errored');
    emit({ type: 'error', feed: undefined, kind, fatal: true, error: cause });
  };

  const onCatalog = (object: MoqtObject) => {
    if (closed || state === 'ended' || state === 'errored' || object.payload.length === 0) return;
    let parsed: ReturnType<typeof parseMsfCatalog>;
    try {
      parsed = parseMsfCatalog(object.payload, { catalogNamespace: at });
    } catch (cause) {
      // Before any catalog the broadcast cannot be played; after one, the last good catalog stands.
      if (state === 'loading') fail('catalog', cause);
      else emit({ type: 'error', feed: undefined, kind: 'catalog', fatal: false, error: cause });
      return;
    }
    if (parsed.isComplete) {
      end();
      return;
    }
    // A track served beside the catalog is named by the root, so following a new generation changes no track.
    tracks = parsed.tracks.map((track) => (sameNamespace(track.namespace, at) ? { ...track, namespace: root } : track));
    catalogUs ??= clock.localNow();
    const layouts = feedsOf(tracks);
    hasVideo = layouts.some(({ video }) => video.length > 0);
    guardAudio ||= !hasVideo;
    const kept: Feed[] = [];
    for (const feed of feeds) {
      const layout = layouts.find((candidate) => candidate.name === feed.layout.name);
      if (layout) {
        kept.push(feed);
        continue;
      }
      stopPlayback(feed);
      setFeedState(feed, 'ended');
    }
    const next = layouts.map((layout) => kept.find((feed) => feed.layout.name === layout.name) ?? createFeed(layout));
    const changed = next.length !== feeds.length || next.some((feed, index) => feed !== feeds[index]);
    const added = next.filter((feed) => !kept.includes(feed)).map((feed) => feed.api);
    const removed = feeds.filter((feed) => !kept.includes(feed)).map((feed) => feed.api);
    feeds = next;
    if (changed) listed = feeds.map((feed) => feed.api);
    // Read once before any feed plays on this catalog, so a first one that lists no video takes effect at once.
    void clock.targetLatencyUs;
    setState('ready');
    // The application's handler may have closed the watcher, here and below.
    if (closed) return;
    for (const feed of feeds) {
      const layout = layouts.find((candidate) => candidate.name === feed.layout.name) as FeedLayout;
      if (layout !== feed.layout) updateFeed(feed, layout);
    }
    if (changed) emit({ type: 'feeds', feeds: listed, added, removed });
    if (!shorthandStarted && !closed) {
      const first = feeds.find((feed) => (options.render ? feed.layout.video.length > 0 : feed.layout.audio));
      if (first) {
        shorthandStarted = true;
        play(first, {
          ...(options.render ? { render: options.render } : {}),
          ...(options.audio ? { audio: options.audio } : {}),
        });
      }
    }
  };

  // Groups can arrive out of order: an older catalog must not undo a newer one.
  const catalog = createLatestValueReader({ onValue: onCatalog, onCatchUp: () => scope.catchUp('catalog') });
  scope.want(
    'catalog',
    { namespace: root, track: CATALOG_TRACK, generations },
    {
      ...catalog,
      onSubscribed: (_info, context) => {
        at = context.namespace;
        catalog.onSubscribed();
      },
      onSwitched: (info) => {
        at = info.to.namespace;
        catalog.onSwitched(info);
      },
      onError: (cause) => fail('refused', cause),
    },
  );

  void subscriber.closed.then(({ error: cause }) => fail('connection', cause ?? new Error('The subscriber closed')));

  // A publisher that leaves without an end catalog shows only as its root no longer publishing.
  const id = root.at(-1);
  if (subscriber.publishingRoots && id !== undefined) {
    let seen = false;
    try {
      roots = subscriber.publishingRoots(
        { prefix: root.slice(0, -1) },
        {
          onChanged(change) {
            if (change.present.has(id)) {
              seen = true;
              rootReturned();
            } else if (seen && change.removed.some((removed) => removed.id === id)) rootLeft();
          },
          // The view closed and cannot show the root returning, so the root being gone no longer ends the broadcast.
          onError: stopWaiting,
        },
      );
    } catch {
      // A subscriber that cannot discover the prefix: the end catalog is the only end the watcher sees.
    }
  }

  return {
    get state() {
      return state;
    },
    get error() {
      return error;
    },
    get feeds() {
      return listed;
    },
    feed: (name) => feeds.find((feed) => feed.layout.name === name)?.api,
    get stats() {
      return {
        startedUs,
        catalogUs,
        feeds: Object.fromEntries(feeds.map((feed) => [feed.layout.name, statsOf(feed)])),
      };
    },
    get closed() {
      return closed;
    },
    close() {
      if (closed) return;
      // Closed first, so that stopping the feeds reports nothing.
      closed = true;
      release();
    },
  };
}
