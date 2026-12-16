/**
 * When a video encoder is asked for a keyframe, and which of the keyframes it outputs open a group. A player sets its
 * target latency from the spacing of the groups, so two groups a frame apart would cut it to a few tens of
 * milliseconds, less than the audio needs to play without gaps.
 */

/** One encoder output, as {@link KeyframeSchedule.output} reads it. */
type Output = Pick<EncodedVideoChunk, 'type' | 'timestamp'>;

/** A requested keyframe the encoder has not output after this long, or after the interval if longer, is lost. */
const LOST_AFTER_US = 2_000_000;

/** The keyframes of one video track. Create one with {@link createKeyframeSchedule}. */
export interface KeyframeSchedule {
  /**
   * Whether to encode the frame at `timestampUs` as a keyframe, given whether the frame writer needs one. Call it once
   * for each frame handed to the encoder: a `true` is the request. Encoding takes time, and the writer needs a keyframe
   * until one is written, so neither a need nor the interval makes a second request while one is still in the encoder.
   */
  request(timestampUs: number, needed: boolean): boolean;
  /**
   * Ask again at the next frame: the encoder failed, or the application discards what it still holds. A keyframe
   * requested before this no longer counts.
   */
  force(): void;
  /**
   * Take the encoder's next output, and say whether it opens a group: a keyframe that was requested, or any keyframe
   * when the writer needs one. A keyframe the encoder made on its own belongs to the open group, as a delta does.
   * Encoders make them at scene cuts, and Firefox's H.264 encoder makes one after every flush.
   */
  output(chunk: Output, needed: boolean): boolean;
}

/** A schedule that asks for a keyframe at the first frame, whenever the writer needs one, and every `intervalUs`. */
export function createKeyframeSchedule(intervalUs: number): KeyframeSchedule {
  let forced = true;
  /** The timestamp of the latest keyframe requested, until the encoder outputs that frame or a later one. */
  let pendingUs: number | undefined;
  let latestUs = Number.NEGATIVE_INFINITY;
  return {
    request(timestampUs, needed) {
      const waiting = pendingUs !== undefined && timestampUs - pendingUs < Math.max(LOST_AFTER_US, intervalUs);
      const due = forced || (!waiting && (needed || timestampUs - latestUs >= intervalUs));
      if (due) {
        forced = false;
        pendingUs = timestampUs;
        latestUs = timestampUs;
      }
      return due;
    },
    force() {
      forced = true;
      pendingUs = undefined;
    },
    output({ type, timestamp }, needed) {
      // At or past the requested frame, the request is over even if the encoder gave no keyframe for it: a writer that
      // still needs one gets another request at the next frame.
      const requested = pendingUs !== undefined && timestamp >= pendingUs;
      if (requested) pendingUs = undefined;
      const opens = type === 'key' && (requested || needed);
      if (opens) latestUs = Math.max(latestUs, timestamp);
      return opens;
    },
  };
}
