import { intProperty } from '@caprid/moq-core';
import type { Diagnostics } from './client-diagnostics.js';
import { diagnosticsOption, gapJudge, mediaTimeMs } from './diagnostics-report.js';
import { RelayError } from './errors.js';
import type { PublishProperty, RelayGroupWriter, RelayTrackWriter } from './publish.js';
import { type MaybeMovedOff, MOVED_OFF } from './write-slot.js';

/**
 * How a {@link FrameWriter} maps frames onto groups. `'auto'`, the default, suits video and audio alike: a keyframe
 * opens a new group, as under `'keyframe'`, except that until the first delta it joins an open group that spans less than
 * `groupDurationUs` (default 100 ms). Audio, whose every frame is a keyframe, so goes
 * out in 100 ms groups, and video with deltas one GOP per group. `'keyframe'` is the LOC mapping for video: a keyframe FINs the
 * open group and opens a new one, deltas append to it. `'duration'` is the mapping for audio: frames append to the open
 * group until it holds `groupDurationUs` of media (default 100 ms), so a relay carries a few groups a second rather
 * than one per frame. `'frame'` sends every frame as its own single-object group: for low-rate values that each stand
 * alone, such as events, and never for media, where one group per frame puts unnecessary
 * load on the relay network; a writer that keeps up such a rate warns once.
 */
export type FrameGrouping = 'auto' | 'keyframe' | 'duration' | 'frame';

/** The media a duration group, or an `'auto'` group of keyframes, holds by default, in microseconds: five 20 ms Opus frames. */
export const DEFAULT_GROUP_DURATION_US = 100_000;

/**
 * One encoded frame as the frame writer sees it. Any object with these fields qualifies, `@caprid/moq-media`'s `LocFrame`
 * among them, so nothing is converted between the encoder and the writer.
 */
export interface Frame {
  /** The object payload. Keep it unchanged until the frame's write settles. */
  readonly payload: ArrayBufferView;
  /** A random-access point: under keyframe grouping it starts a new group, and under `'auto'` it does unless it
   * joins a group of keyframes. Duration and frame grouping ignore it. */
  readonly key: boolean;
  /** The object properties sent with the frame, already built (for LOC media, `locProperties`). */
  readonly properties?: readonly PublishProperty[];
  /**
   * Frames before this one were dropped. Under keyframe grouping the open group can no longer be completed and is
   * reset; under duration grouping the open group is FINed and this frame opens the next. Under `'auto'` a keyframe
   * after a group of keyframes does the latter, and any other frame the former.
   */
  readonly discontinuity?: boolean;
  /**
   * The frame's presentation time in microseconds, as `LocFrame` has it. Duration and `'auto'` grouping read it to
   * decide where a group ends, and diagnostics to see gaps in what the encoder hands over; without it both read the LOC Timestamp
   * (0x10) among `properties`. Under duration grouping a frame with neither is refused; under `'auto'` a
   * keyframe with neither opens its own group.
   */
  readonly timestampUs?: number;
}

/**
 * What became of a frame: `'sent'`, or one of the ways it was not. `'skipped'`: the relay had no subscription for it,
 * or it was a delta with no group to join. `'stale'`: the `stale` predicate rejected it or a frame it depended on.
 * `'dropped'`: the backlog overflowed, or the writer closed with it waiting. `'interrupted'`: its group failed and the
 * track stays open. `'ended'`: the track ended (a retirement).
 */
export type FrameOutcomeKind = 'sent' | 'skipped' | 'stale' | 'dropped' | 'interrupted' | 'ended';

/** What became of one frame handed to {@link FrameWriter.write}. */
export interface FrameOutcome {
  /** What happened to the frame. */
  readonly kind: FrameOutcomeKind;
  /** The failure behind `'interrupted'` or `'ended'`. */
  readonly error?: RelayError;
  /** The group the frame was written to, or the one opened or reset on its behalf. */
  readonly groupId?: number;
  /**
   * The namespace the group went out on, set when the frame opened its group. Under a supervised publisher that is the
   * generation the group was opened on, so Group IDs from different generations can be told apart.
   */
  readonly namespace?: readonly string[];
}

/** Options for {@link createFrameWriter}. */
export interface FrameWriterOptions<F extends Frame = Frame> {
  /**
   * Default `'auto'`, for video and for audio whose frames have timestamps. `'duration'` is best for audio: it ends each
   * group with its last frame rather than when the next one comes, and refuses a frame without a timestamp. `'frame'` is for low-rate standalone values such as
   * events, never media, because one group per media frame puts unnecessary load on the relay network. So does
   * audio under `'keyframe'`, since every Opus or AAC frame is a keyframe. Under any grouping, a writer that opens
   * more than 20 single-frame groups a second for three seconds warns once (code `CAPRID_RELAY_FRAME_GROUPING_RATE`).
   * `'frame'` is unrelated to the frame sequencer's `grouping: 'frame'`, which is right for received audio.
   */
  grouping?: FrameGrouping;
  /**
   * Duration grouping, and groups of keyframes under `'auto'`: how much media one group holds, in microseconds. A positive integer; default
   * {@link DEFAULT_GROUP_DURATION_US} (100 ms). Under duration grouping the frame that brings a group to it
   * FINs the group at once. A longer
   * group means fewer streams for the relay, but a reset loses more audio and a late joiner, which the relay starts at
   * the beginning of its latest group, receives more that is old.
   */
  groupDurationUs?: number;
  /**
   * Whether a frame is too late to send, against the application's own clock. Consulted before a group opens and again
   * before each write, since time passes inside those steps.
   */
  stale?: (frame: F) => boolean;
  /**
   * How many frames may wait behind the one being written before the writer drops. A positive integer; default 8
   * under keyframe grouping, and under `'auto'` once the writer has been given a delta; no bound otherwise, where memory
   * is then unbounded while delivery is blocked.
   */
  maxBacklog?: number;
  /**
   * Called synchronously each time the writer comes to need a keyframe after its start (see
   * {@link FrameWriter.keyframeNeeded}), so an encoder can force one. An exception from it goes to `console.error`.
   */
  onKeyframeNeeded?: () => void;
  /**
   * A scope from `@caprid/relay/diagnostics` (spec/behavior.md, "Client diagnostics"), such as
   * `diagnostics.scope('audio')`: the writer reports a `send` section with the track's demand, its objects, their
   * payload bytes, groups and backlog, how many frames ended each way (`outcomes`), how many writes took over 100 ms
   * (`slowWrites`), how many times it asked for a keyframe, and the gaps in the media timestamps of the frames handed to
   * it, until it closes, with an `input-gap` event for each. A gap is judged as the frame reader judges arrival gaps,
   * and only while the relay wants the track: the first frame after demand returns is measured from nothing.
   * Give each writer its own scope.
   */
  diagnostics?: Diagnostics;
}

/**
 * Maps encoded frames onto a registered track's groups, one frame at a time. Create one with
 * {@link createFrameWriter}.
 */
export interface FrameWriter<F extends Frame = Frame> {
  /**
   * Send one frame if the relay wants it, and say what happened. May be called without awaiting the previous call:
   * frames are served in call order, and those waiting are the backlog. Resolves when the transport accepted the
   * object, or as soon as the frame is known not to be sent. Rejects with `CLOSED` after {@link close}; a track that
   * ended on its own is an `'ended'` outcome instead, because the encoder keeps producing.
   */
  write(frame: F): Promise<FrameOutcome>;
  /**
   * Drop the backlog, FIN the open group once the frame being written settles, and refuse further frames. Idempotent.
   * A `RelayError` from that FIN is swallowed: the group was abandoned either way. The registered track stays the
   * application's to close.
   */
  close(): Promise<void>;
  /** True once {@link close} ran or the track ended under the writer. */
  readonly closed: boolean;
  /** The failure that ended the track, once a write has seen it; `undefined` while the track is open. */
  readonly ended: RelayError | undefined;
  /** Groups opened so far. */
  readonly groups: number;
  /** Objects the transport accepted so far. */
  readonly objects: number;
  /** Frames waiting behind the one being written. */
  readonly backlog: number;
  /**
   * Whether the next frame the writer can send must be a keyframe: from the start until a keyframe arrives, and again
   * after a relay demand change, an interruption, a stale or discontinuous frame, or a drop. Always false under duration
   * and frame grouping. Check it before each `encode()`.
   */
  readonly keyframeNeeded: boolean;
}

interface Pending<F> {
  frame: F;
  /** Whether frames may depend on one another by this one: always, or under `'auto'` from the first delta written. */
  deltas: boolean;
  resolve(outcome: FrameOutcome): void;
  reject(error: unknown): void;
}

/** Duration and frame grouping have no default bound: a bound of its own dropped voice frames in outages of 2 s or more. */
const DEFAULT_BACKLOG: Record<Exclude<FrameGrouping, 'auto'>, number> = {
  keyframe: 8,
  duration: Number.POSITIVE_INFINITY,
  frame: Number.POSITIVE_INFINITY,
};
/** A write that takes longer than this, from the call to its outcome, counts as slow in the `send` section. */
const SLOW_WRITE_MS = 100;
/** A media timestamp this far behind the latest one starts a new timeline, rather than being a reordered frame. */
const TIMELINE_RESET_MS = 1_000;

/** LOC Timestamp and Timescale property types (draft-ietf-moq-loc), and LOC's default timescale. */
const LOC_TIMESTAMP = 0x10;
const LOC_TIMESCALE = 0x08;
const MICROSECONDS = 1_000_000;

/**
 * A frame's media time in microseconds: `timestampUs`, else its LOC Timestamp in its LOC Timescale, in whole
 * microseconds rounded down and computed exactly; `undefined` when it has neither. Exact, because duration grouping
 * compares it against group boundaries.
 */
const mediaTimeUs = (frame: Frame): number | undefined => {
  if (frame.timestampUs !== undefined) {
    return typeof frame.timestampUs === 'number' && Number.isFinite(frame.timestampUs) ? frame.timestampUs : undefined;
  }
  const properties = Array.isArray(frame.properties) ? frame.properties : [];
  const timestamp = intProperty(properties, LOC_TIMESTAMP);
  if (timestamp === undefined || !Number.isSafeInteger(timestamp)) return undefined;
  const given = intProperty(properties, LOC_TIMESCALE);
  const timescale = given !== undefined && Number.isSafeInteger(given) && given > 0 ? given : MICROSECONDS;
  if (timescale === MICROSECONDS) return timestamp;
  // In integers, so no product loses precision; rounded down, as Python's floor division is.
  const scaled = BigInt(timestamp) * BigInt(MICROSECONDS);
  const divisor = BigInt(timescale);
  const quotient = scaled / divisor;
  return Number(scaled % divisor < 0n ? quotient - 1n : quotient);
};

/**
 * Single-frame groups at more than this many a second, in each of this many seconds in a row, are media sent one group
 * per frame. Duration-grouped audio opens 10 a second and 20 ms frames 50. Several seconds, because a burst is no rate:
 * a diagnostics replay is up to 32 groups at once.
 */
const FRAME_RATE_LIMIT = 20;
const FRAME_RATE_SECONDS = 3;

interface FrameRateJudge {
  /** A group opened with its first frame. Returns the rate once, when it has been over the limit for long enough. */
  opened(now: number): number | undefined;
  /** Another frame joined the group opened last, so it is not a single-frame group. */
  joined(): void;
}

/** Counts single-frame groups in consecutive seconds. */
const frameRateJudge = (): FrameRateJudge => {
  let startedAt: number | undefined;
  let count = 0;
  let seconds = 0;
  let total = 0;
  let done = false;
  /** The group opened last is counted. Only an opening ends a second, so `count` still holds it. */
  let single = false;
  return {
    opened(now) {
      if (done) return undefined;
      startedAt ??= now;
      const elapsed = Math.floor((now - startedAt) / 1000);
      if (elapsed > 0) {
        const over = count > FRAME_RATE_LIMIT;
        seconds = over ? seconds + 1 : 0;
        total = over ? total + count : 0;
        startedAt += elapsed * 1000;
        count = 0;
        if (seconds === FRAME_RATE_SECONDS) {
          done = true;
          return Math.round(total / FRAME_RATE_SECONDS);
        }
        if (elapsed > 1) {
          // The seconds between had no group at all.
          seconds = 0;
          total = 0;
        }
      }
      count++;
      single = true;
      return undefined;
    },
    joined() {
      if (single) count--;
      single = false;
    },
  };
};

/** Through Node's warning channel, where the code can be filtered, or the console where there is none. Never throws. */
const warnOfFrameRate = (grouping: FrameGrouping, rate: number) => {
  const code = 'CAPRID_RELAY_FRAME_GROUPING_RATE';
  const message =
    `a frame writer with grouping: '${grouping}' is sending ${rate} groups a second, one per frame, which puts ` +
    "unnecessary load on the relay network. For audio, use grouping: 'duration'" +
    (grouping === 'duration'
      ? ' with a longer groupDurationUs.'
      : grouping === 'auto'
        ? ', and give each frame its timestampUs.'
        : '.');
  const { process } = globalThis as {
    process?: { emitWarning?(message: string, options: { code: string }): void };
  };
  try {
    if (typeof process?.emitWarning === 'function') process.emitWarning(message, { code });
    // biome-ignore lint/suspicious/noConsole: a browser has no other channel for a warning to the developer
    else console.warn(`[${code}] ${message}`);
  } catch {
    // A replaced channel that throws must not stop media, and there is nowhere left to report it.
  }
};

/** A failure ends the track exactly when the SDK says so: `CLOSED`, or the track is closed afterwards. */
const retired = (track: RelayTrackWriter, error: RelayError) => error.code === 'CLOSED' || track.closed;
const never = () => false;
/** Whether the track's subscribers get the rest of `group`. A supervised track can move to another generation under it. */
const reaching = (group: RelayGroupWriter | undefined): boolean =>
  group !== undefined && !group.closed && !(group as MaybeMovedOff)[MOVED_OFF];

/**
 * Map encoded frames onto a registered track's groups (spec/behavior.md, "Media publishing").
 *
 * A frame the relay has no subscription for is `'skipped'` at once, because an encoder loop cannot block on the write
 * deadline; publishing resumes at the next keyframe. When the backlog is full the transport has fallen behind:
 * the backlog and the open group are dropped, or only the oldest frame where no frame depends on another: under duration
 * and frame grouping, and under `'auto'` until the first delta (these have no bound by default). Under duration grouping, for audio, frames append to the open
 * group until it holds `groupDurationUs` of media, and each needs a timestamp. Under `'auto'` and keyframe grouping the writer watches the track's demand from
 * now until it closes, and says when it needs a keyframe; with diagnostics it watches demand under any grouping.
 *
 * ```ts
 * const writer = createFrameWriter(track, { onKeyframeNeeded: () => (forceKeyframe = true) });
 * // in the VideoEncoder output callback, without awaiting:
 * void writer.write(chunkToLocFrame(chunk, { videoConfig })).then(count);
 * ```
 */
export function createFrameWriter<F extends Frame = Frame>(
  track: RelayTrackWriter,
  options: FrameWriterOptions<F> = {},
): FrameWriter<F> {
  return frameWriter(track, options, frameRateJudge());
}

/**
 * The SDK's own frame-grouped writer, for client diagnostics: never warned about, because its rate is the recorder's
 * and the application's choice of interval, and the warning's advice is for media.
 */
export function createUnwarnedFrameWriter<F extends Frame = Frame>(
  track: RelayTrackWriter,
  options: Omit<FrameWriterOptions<F>, 'grouping'>,
): FrameWriter<F> {
  return frameWriter(track, { ...options, grouping: 'frame' }, undefined);
}

function frameWriter<F extends Frame>(
  track: RelayTrackWriter,
  options: FrameWriterOptions<F>,
  rateJudge: FrameRateJudge | undefined,
): FrameWriter<F> {
  if (typeof options !== 'object' || options === null) throw new TypeError('options must be an object');
  const grouping = options.grouping ?? 'auto';
  if (typeof grouping !== 'string') throw new TypeError("grouping must be 'auto', 'keyframe', 'duration' or 'frame'");
  if (grouping !== 'auto' && grouping !== 'keyframe' && grouping !== 'duration' && grouping !== 'frame') {
    throw new RangeError("grouping must be 'auto', 'keyframe', 'duration' or 'frame'");
  }
  const givenDuration = options.groupDurationUs ?? undefined;
  if (givenDuration !== undefined) {
    if (typeof givenDuration !== 'number') throw new TypeError('groupDurationUs must be a positive integer');
    if (!Number.isSafeInteger(givenDuration) || givenDuration < 1) {
      throw new RangeError('groupDurationUs must be a positive integer');
    }
    if (grouping !== 'auto' && grouping !== 'duration') {
      throw new RangeError("groupDurationUs applies to grouping 'auto' and 'duration' only");
    }
  }
  const groupDurationUs = givenDuration ?? DEFAULT_GROUP_DURATION_US;
  const given = options.maxBacklog ?? undefined;
  if (given !== undefined && typeof given !== 'number') throw new TypeError('maxBacklog must be a positive integer');
  if (given !== undefined && (!Number.isSafeInteger(given) || given < 1))
    throw new RangeError('maxBacklog must be a positive integer');
  const auto = grouping === 'auto';
  /**
   * Under `'auto'`, whether a delta has been handed over. Until then no frame depends on another and keyframes share
   * groups; from then on the writer is exactly one under keyframe grouping. Each frame is grouped by what this was when
   * it was written: a keyframe may still be waiting when the first delta comes.
   */
  let deltas = !auto;
  const backlogBound = () => given ?? DEFAULT_BACKLOG[auto ? (deltas ? 'keyframe' : 'duration') : grouping];
  if (options.stale !== undefined && typeof options.stale !== 'function')
    throw new TypeError('stale must be a function');
  if (options.onKeyframeNeeded !== undefined && typeof options.onKeyframeNeeded !== 'function') {
    throw new TypeError('onKeyframeNeeded must be a function');
  }
  const diagnostics = diagnosticsOption(options.diagnostics);
  const stale: (frame: F) => boolean = options.stale ?? never;
  const onKeyframeNeeded = options.onKeyframeNeeded;
  const keyframes = auto || grouping === 'keyframe';

  const waiting: Pending<F>[] = [];
  let current: Pending<F> | undefined;
  let group: RelayGroupWriter | undefined;
  /** A keyframe is being served and may still open a group: a demand change meanwhile is recovered from. */
  let keyOpening = false;
  /** The previous group while a keyframe's write FINs it: an overflow resets it too. */
  let finishing: RelayGroupWriter | undefined;
  /** Aborts the group a keyframe is opening with itself: an overflow resets it like an open group. */
  let opening: AbortController | undefined;
  /** Why deltas are discarded until the next keyframe, when it is not a missing group. */
  let recovering: 'stale' | 'dropped' | undefined;
  /** Counts keyframe-grouping overflows, so the frame in progress can tell that its group was dropped under it. */
  let drops = 0;
  let keyframeNeeded = keyframes;
  let closing = false;
  let ended: RelayError | undefined;
  let groups = 0;
  let objects = 0;
  let bytes = 0;
  /** A rate to warn about once the frame being served is done. */
  let frameRate: number | undefined;
  let keyframeRequests = 0;
  let idle: Promise<void> = Promise.resolve();
  let demand: AsyncIterableIterator<boolean> | undefined;
  /** Duration grouping and `'auto'`: the media time of the open group's first frame, NaN when `'auto'` does not know it. */
  let groupStartUs = 0;
  /** Duration grouping: the media time of the open group's latest frame. */
  let groupLatestUs: number | undefined;

  const needKeyframe = () => {
    if (!keyframes || keyframeNeeded || closing || ended) return;
    keyframeNeeded = true;
    keyframeRequests++;
    try {
      onKeyframeNeeded?.();
    } catch (error) {
      // biome-ignore lint/suspicious/noConsole: the application's callback failed and has no caller to report to
      console.error(new Error('onKeyframeNeeded threw; the frame writer continues regardless', { cause: error }));
    }
  };

  /** Abort the open group, if any, and say which one it was. */
  const resetGroup = (): number | undefined => {
    const reset = group ?? finishing;
    group = undefined;
    finishing = undefined;
    opening?.abort();
    reset?.abort();
    return reset?.groupId;
  };

  /** FIN the open group, if any. Returns the failure if the FIN did not complete. */
  const endGroup = async (): Promise<RelayError | undefined> => {
    const ending = group;
    group = undefined;
    if (!ending) return undefined;
    finishing = ending;
    try {
      await ending.close();
    } catch (error) {
      if (error instanceof RelayError) return error;
      ending.abort();
      throw error;
    } finally {
      if (finishing === ending) finishing = undefined;
    }
    return undefined;
  };

  const failed = (error: RelayError, groupId: number | undefined): FrameOutcome => {
    if (retired(track, error)) {
      ended = error;
      group = undefined;
      stopWatching();
      return { kind: 'ended', error, ...(groupId === undefined ? {} : { groupId }) };
    }
    needKeyframe();
    return { kind: 'interrupted', error, ...(groupId === undefined ? {} : { groupId }) };
  };

  /** A frame as the first object of the group it opens. A missing payload would open a bare group and send nothing. */
  const firstObject = (frame: F) => {
    if (frame.payload == null) throw new TypeError('frame.payload must be an ArrayBufferView');
    return frame.properties ? { payload: frame.payload, properties: frame.properties } : { payload: frame.payload };
  };

  const countOpened = (frame: F) => {
    groups++;
    objects++;
    bytes += frame.payload.byteLength;
    frameRate ??= rateJudge?.opened(performance.now());
  };
  const countJoined = (frame: F) => {
    objects++;
    bytes += frame.payload.byteLength;
    rateJudge?.joined();
  };

  const withGroup = (kind: FrameOutcomeKind, groupId: number | undefined): FrameOutcome =>
    groupId === undefined ? { kind } : { kind, groupId };

  /** `'auto'`: whether a keyframe joins the open group: no delta came before it, and the group does not span the duration. */
  const joinsKeys = ({ frame, deltas }: Pending<F>): boolean => {
    if (deltas || !reaching(group) || frame.discontinuity) return false;
    const timeUs = mediaTimeUs(frame);
    // Never, when either time is unknown: NaN compares false.
    return timeUs !== undefined && timeUs >= groupStartUs && timeUs - groupStartUs < groupDurationUs;
  };

  const intoGop = async (pending: Pending<F>): Promise<FrameOutcome> => {
    const { frame, deltas } = pending;
    const epoch = drops;
    const droppedUnder = () => drops !== epoch;
    const late = stale(frame);
    let reset: number | undefined;
    if (!deltas) {
      // Nothing depends on the frames lost: the open group stands. Deltas that come after a late keyframe do.
      if (late) {
        recovering = 'stale';
        needKeyframe();
      }
    } else if (late || frame.discontinuity) {
      // Whatever group is open depended on frames that will never be sent.
      reset = resetGroup();
      recovering = 'stale';
      // A keyframe after the discontinuity is the recovery itself.
      if (late || !frame.key) needKeyframe();
    }
    if (late) return withGroup('stale', reset);
    if (recovering && !frame.key) return withGroup(recovering, reset);

    if (frame.key) recovering = undefined;
    if (frame.key && !joinsKeys(pending)) {
      const previous = group?.groupId;
      const failure = await endGroup();
      if (droppedUnder()) return { kind: 'dropped' };
      if (failure && retired(track, failure)) {
        // The track ended under the FIN of the group before this keyframe: that is the retirement, with its own error.
        ended = failure;
        stopWatching();
        return { kind: 'ended', error: failure, ...(previous === undefined ? {} : { groupId: previous }) };
      }
      if (stale(frame)) {
        // The FIN took long enough that this keyframe is too old to start a group with.
        recovering = 'stale';
        needKeyframe();
        return { kind: 'stale' };
      }
      if (!track.hasDemand) {
        // This keyframe opens nothing, so it cannot recover from a demand change still to be reported.
        keyOpening = false;
        return { kind: 'skipped' };
      }
      // The keyframe opens its group as object 0, so its delivery timeout counts the wait for the stream (§5.2).
      let opened: RelayGroupWriter;
      const controller = new AbortController();
      opening = controller;
      try {
        opened = await track.openGroup({ ...firstObject(frame), signal: controller.signal });
      } catch (error) {
        if (droppedUnder()) return { kind: 'dropped' };
        if (error instanceof RelayError) return failed(error, undefined);
        throw error;
      } finally {
        if (opening === controller) opening = undefined;
      }
      countOpened(frame);
      // From here the open group itself says whether a demand change was recovered from.
      keyOpening = false;
      if (droppedUnder()) {
        // The backlog overflowed while the group opened: the transport took the keyframe, but it will not arrive.
        opened.abort();
        return { kind: 'dropped', groupId: opened.groupId, namespace: opened.namespace };
      }
      // Held before the predicate runs, so a predicate that throws still has the group reset.
      group = opened;
      if (auto) groupStartUs = mediaTimeUs(frame) ?? Number.NaN;
      // The track moved to another generation while this keyframe opened its group on the old one, and no keyframe
      // waiting opens one there.
      if (!reaching(opened) && !waiting.some(({ frame }) => frame.key)) {
        needKeyframe();
        // A callback that wrote its keyframe at once can overflow the backlog, which resets this group.
        if (droppedUnder()) return { kind: 'dropped', groupId: opened.groupId, namespace: opened.namespace };
      }
      if (stale(frame)) {
        // Opening the group took long enough that its keyframe is too old: a reset costs less than a late GOP.
        recovering = 'stale';
        resetGroup();
        needKeyframe();
        return { kind: 'stale', groupId: opened.groupId, namespace: opened.namespace };
      }
      return { kind: 'sent', groupId: opened.groupId, namespace: opened.namespace };
    }

    // No demand when the GOP started, or the group was lost: wait for the next keyframe.
    if (!group) return { kind: 'skipped' };
    if (frame.key) {
      // Joining opens nothing, so from here the open group itself says whether a demand change was recovered from.
      keyOpening = false;
    } else if (stale(frame)) {
      recovering = 'stale';
      const groupId = resetGroup();
      needKeyframe();
      return withGroup('stale', groupId);
    }
    const target = group;
    try {
      await target.write(frame.payload, frame.properties ? { properties: frame.properties } : {});
    } catch (error) {
      // An overflow reset the group under this write: the frame is a drop, whatever error the reset produced.
      if (droppedUnder()) return { kind: 'dropped', groupId: target.groupId };
      if (!(error instanceof RelayError)) throw error;
      // The SDK reset the group's stream already; the next keyframe opens a fresh one.
      if (group === target) group = undefined;
      return failed(error, target.groupId);
    }
    countJoined(frame);
    // The transport took the object, but an overflow reset its group before this resumed: it will not arrive.
    if (droppedUnder()) return { kind: 'dropped', groupId: target.groupId };
    return { kind: 'sent', groupId: target.groupId };
  };

  const ownGroup = async (frame: F): Promise<FrameOutcome> => {
    if (stale(frame)) return { kind: 'stale' };
    if (!track.hasDemand) return { kind: 'skipped' };
    // The frame opens its group as object 0, so its delivery timeout counts the wait for the stream (§5.2).
    let opened: RelayGroupWriter;
    try {
      opened = await track.openGroup(firstObject(frame));
    } catch (error) {
      if (error instanceof RelayError) return failed(error, undefined);
      throw error;
    }
    countOpened(frame);
    // From here on the group holds the track's write slot: whatever happens, it is reset before this returns.
    try {
      if (stale(frame)) {
        // Opening the group took long enough that the frame is too old; a reset costs less than a late frame.
        opened.abort();
        return { kind: 'stale', groupId: opened.groupId, namespace: opened.namespace };
      }
      await opened.close();
    } catch (error) {
      opened.abort();
      if (error instanceof RelayError) return { ...failed(error, opened.groupId), namespace: opened.namespace };
      throw error;
    }
    return { kind: 'sent', groupId: opened.groupId, namespace: opened.namespace };
  };

  /** Duration grouping: FIN the open group, reporting a failure as `ownGroup` does. */
  const finDuration = async (groupId: number): Promise<FrameOutcome | undefined> => {
    const failure = await endGroup();
    return failure ? failed(failure, groupId) : undefined;
  };

  const intoSpan = async (frame: F): Promise<FrameOutcome> => {
    // Checked when the frame was handed over.
    const timeUs = mediaTimeUs(frame) as number;
    /** Set when this frame opened its group: the namespace that group went out on. */
    let namespace: readonly string[] | undefined;
    // Every frame stands alone: a stale one leaves the open group as it is.
    if (stale(frame)) return { kind: 'stale' };
    // The write slot ended the group when relay demand changed: nothing is left to FIN.
    if (group?.closed) group = undefined;
    const boundary =
      group === undefined ||
      !reaching(group) ||
      frame.discontinuity === true ||
      timeUs < groupStartUs ||
      timeUs - groupStartUs >= groupDurationUs;
    if (boundary) {
      if (group) {
        // Only a group that ran past its span without a frame reaching it, a discontinuity or a move gets here open.
        const previous = group.groupId;
        const failure = await endGroup();
        if (failure && retired(track, failure)) return failed(failure, previous);
        if (stale(frame)) return { kind: 'stale' };
      }
      if (!track.hasDemand) return { kind: 'skipped' };
      // The frame opens its group as object 0, so its delivery timeout counts the wait for the stream (§5.2).
      let opened: RelayGroupWriter;
      try {
        opened = await track.openGroup(firstObject(frame));
      } catch (error) {
        if (error instanceof RelayError) return failed(error, undefined);
        throw error;
      }
      countOpened(frame);
      group = opened;
      namespace = opened.namespace;
      groupStartUs = timeUs;
      groupLatestUs = undefined;
      if (stale(frame)) {
        // Opening the group took long enough that the frame is too old; a reset costs less than late audio.
        resetGroup();
        return { kind: 'stale', groupId: opened.groupId, namespace: opened.namespace };
      }
    } else {
      const target = group as RelayGroupWriter;
      try {
        await target.write(frame.payload, frame.properties ? { properties: frame.properties } : {});
      } catch (error) {
        if (!(error instanceof RelayError)) throw error;
        // The SDK reset the group's stream already; the next frame opens a fresh one.
        if (group === target) group = undefined;
        return failed(error, target.groupId);
      }
      countJoined(frame);
    }
    const groupId = (group as RelayGroupWriter).groupId;
    // The frame reaches the span when it ends there, its length judged by the step from the frame before it in the
    // group: FIN now, so the relay sees the group end without waiting for the next frame.
    if (
      groupLatestUs !== undefined &&
      timeUs > groupLatestUs &&
      timeUs - groupStartUs + (timeUs - groupLatestUs) >= groupDurationUs
    ) {
      const failure = await finDuration(groupId);
      if (failure) return failure;
      return { kind: 'sent', groupId };
    }
    groupLatestUs = timeUs;
    return namespace === undefined ? { kind: 'sent', groupId } : { kind: 'sent', groupId, namespace };
  };

  const serve = async (pending: Pending<F>): Promise<FrameOutcome> => {
    const { frame } = pending;
    if (ended) return { kind: 'ended', error: ended };
    if (track.closed) {
      // The track ended while nothing was in flight. No operation failed, so the state is named instead.
      ended = new RelayError('CLOSED', 'Published track is closed', 'waiting-for-demand');
      group = undefined;
      stopWatching();
      return { kind: 'ended', error: ended };
    }
    if (grouping === 'frame') return ownGroup(frame);
    if (grouping === 'duration') {
      try {
        return await intoSpan(frame);
      } catch (error) {
        // Whatever escapes (a payload the SDK rejected, the caller's predicate throwing) must not hold the write slot.
        resetGroup();
        throw error;
      }
    }
    if (group?.closed) {
      // The write slot ended the group when relay demand changed (before the demand watcher may have run): the GOP in
      // progress cannot continue. A keyframe here is the recovery.
      group = undefined;
      if (!frame.key) needKeyframe();
    }
    keyOpening = frame.key;
    try {
      return await intoGop(pending);
    } catch (error) {
      // Whatever escapes (a payload the SDK rejected, the caller's predicate throwing) leaves the GOP with a gap. Reset
      // it so the write slot is free and the next delta is skipped rather than sent as object 0.
      resetGroup();
      needKeyframe();
      throw error;
    } finally {
      keyOpening = false;
    }
  };

  const pump = async () => {
    for (let next = waiting.shift(); next; next = waiting.shift()) {
      current = next;
      try {
        next.resolve(await serve(next));
      } catch (error) {
        next.reject(error);
      } finally {
        current = undefined;
      }
      if (frameRate !== undefined) {
        warnOfFrameRate(grouping, frameRate);
        frameRate = undefined;
      }
    }
  };

  const stopWatching = () => {
    const iterator = demand;
    demand = undefined;
    void iterator?.return?.();
  };

  const write = (frame: F): Promise<FrameOutcome> => {
    if (closing) {
      return Promise.reject(new RelayError('CLOSED', 'Frame writer is closed', 'waiting-for-demand'));
    }
    if (typeof frame !== 'object' || frame === null) return Promise.reject(new TypeError('frame must be an object'));
    if (grouping === 'duration' && mediaTimeUs(frame) === undefined) {
      return Promise.reject(
        new TypeError("grouping 'duration' needs each frame's timestampUs, or a LOC Timestamp among its properties"),
      );
    }
    if (ended) return Promise.resolve({ kind: 'ended', error: ended });
    const callbacks: (() => void)[] = [];
    let arriving: FrameOutcome | undefined;
    if (auto && !frame.key) deltas = true;
    if (waiting.length >= backlogBound()) {
      if (keyframes && deltas) {
        // Deltas cannot be skipped: throw the backlog away with the group it was feeding, and restart at a keyframe.
        drops++;
        for (const dropped of waiting.splice(0)) dropped.resolve({ kind: 'dropped' });
        const reset = resetGroup();
        recovering = 'dropped';
        if (!frame.key) {
          arriving = withGroup('dropped', reset);
          if (!keyframeNeeded) callbacks.push(needKeyframe);
        }
      } else {
        // Freshness beats completeness for independent frames: drop the oldest.
        waiting.shift()?.resolve({ kind: 'dropped' });
      }
    }
    if (keyframes && frame.key) keyframeNeeded = false;
    for (const callback of callbacks) callback();
    if (arriving) return Promise.resolve(arriving);
    const outcome = new Promise<FrameOutcome>((resolve, reject) => waiting.push({ frame, deltas, resolve, reject }));
    if (!current && waiting.length === 1) idle = pump();
    return outcome;
  };

  const outcomes: Record<FrameOutcomeKind, number> = {
    sent: 0,
    skipped: 0,
    stale: 0,
    dropped: 0,
    interrupted: 0,
    ended: 0,
  };
  let slowWrites = 0;
  let inputGaps = 0;
  let longestInputGapMs = 0;
  let latestMediaMs: number | undefined;
  const isInputGap = gapJudge();
  /**
   * A jump in the media timestamps handed over: frames lost before the writer, such as at the encoder. A gap counts only
   * while the relay wants the track: an encoder may idle a track nobody subscribes to (a simulcast layer), so the frame
   * after demand returns starts afresh rather than counting the idle time as frames lost.
   */
  const watchInput = (frame: F) => {
    if (typeof frame !== 'object' || frame === null) return;
    if (!track.hasDemand) {
      latestMediaMs = undefined;
      return;
    }
    const mediaMs =
      typeof frame.timestampUs === 'number' && Number.isFinite(frame.timestampUs)
        ? frame.timestampUs / 1000
        : mediaTimeMs(frame.properties);
    if (mediaMs === undefined) return;
    // Measured from the latest media time so far: frames in decode order (B-frames) go back and forward around it,
    // and a step from a B-frame to the next P-frame is no gap. A step back of over a second is a new timeline.
    const interval = latestMediaMs === undefined ? undefined : mediaMs - latestMediaMs;
    if (interval === undefined || interval > 0 || -interval > TIMELINE_RESET_MS) latestMediaMs = mediaMs;
    if (interval === undefined || interval <= 0) return;
    if (isInputGap(interval)) {
      inputGaps++;
      longestInputGapMs = Math.max(longestInputGapMs, interval);
      diagnostics?.event('input-gap', { ms: Math.round(interval) });
    }
  };
  /** `write`, counting what became of each frame and how long it took. */
  const countedWrite = (frame: F): Promise<FrameOutcome> => {
    const startedAt = performance.now();
    watchInput(frame);
    const outcome = write(frame);
    outcome.then(
      ({ kind }) => {
        outcomes[kind]++;
        if (performance.now() - startedAt > SLOW_WRITE_MS) slowWrites++;
      },
      () => {},
    );
    return outcome;
  };
  const removeSection = diagnostics?.section('send', () => ({
    demand: track.hasDemand,
    objects,
    bytes,
    groups,
    backlog: waiting.length,
    outcomes: { ...outcomes },
    slowWrites,
    keyframeRequests,
    inputGaps,
    longestInputGapMs: Math.round(longestInputGapMs),
  }));

  const close = async () => {
    if (closing) return idle;
    closing = true;
    removeSection?.();
    for (const dropped of waiting.splice(0)) dropped.resolve({ kind: 'dropped' });
    stopWatching();
    idle = idle.then(async () => {
      await endGroup();
    });
    return idle;
  };

  // Under keyframe grouping, for the keyframe a new subscription needs; with diagnostics, for the input gaps.
  if ((keyframes || diagnostics) && !track.closed) {
    const changes = track.demandChanges();
    demand = changes;
    void (async () => {
      let first = true;
      for await (const wanted of changes) {
        if (demand !== changes) break;
        // Demand ended: no frame is wanted until it returns, so a jump in media time across it is no input gap.
        if (!wanted) latestMediaMs = undefined;
        if (!keyframes) continue;
        // The first value is the state at creation, which the writer already starts from.
        if (first) {
          first = false;
          continue;
        }
        // A new or replacement relay subscription, or its end. The write slot has already ended the open group, which
        // the next frame finds closed; the new subscription needs a keyframe. Unless it has one: the change closed every
        // group open at the time, so a group still open came after it, and a keyframe waiting or in progress opens one.
        // A supervised track's move to another generation closes nothing: the open group finishes on the old one.
        const recovered = reaching(group) || keyOpening || waiting.some(({ frame }) => frame.key);
        if (!recovered) needKeyframe();
      }
    })().catch(() => {});
  }

  return {
    write: diagnostics ? countedWrite : write,
    close,
    get closed() {
      return closing || ended !== undefined;
    },
    get ended() {
      return ended;
    },
    get groups() {
      return groups;
    },
    get objects() {
      return objects;
    },
    get backlog() {
      return waiting.length;
    },
    get keyframeNeeded() {
      return keyframeNeeded;
    },
  };
}
