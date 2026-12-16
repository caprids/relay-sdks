/**
 * Several feeds' audio on one playout clock. Each audio input has a jitter buffer of its own, and no two hold the same:
 * one that joined later, or ran dry less, plays its audio up to a few hundred milliseconds before the other. The clock
 * takes one position, so one input, the leader, reports it. The others follow: they get each frame when the clock says
 * it is due, and play a little slower while they are ahead. A follower that stays behind takes the lead instead, so
 * the deepest buffer sets the pace and every other input can wait for it.
 */
import type { AudioInputClock, AudioPlayerFrame, AudioPlayerInput, PlayoutClock } from '@caprid/moq-media';

/** A follower this far behind the clock for {@link TAKE_OVER_AFTER_US} leads instead: EBU R37's audio-early limit. */
const TAKE_OVER_BEHIND_US = 40_000;
const TAKE_OVER_AFTER_US = 500_000;
/** A follower slows down when it is this far ahead of the clock, until it is this close. */
const SLOW_AHEAD_US = 20_000;
const SLOW_UNTIL_US = 5_000;
/** The rate of a follower that is ahead: half a semitone flat, and 100 ms given back in about 3 s. */
const SLOW_RATE = 0.97;
/** A follower gets frames this much before its jitter target needs them: one Opus frame, the spacing of releases. */
const RELEASE_MARGIN_US = 20_000;
/** Reports release waiting frames. This is for when they stop: the leader went quiet, and no other input has begun. */
const RELEASE_CHECK_MS = 500;

/** The parts of an audio input that keep it on the clock. */
export type SyncedAudioInput = Pick<AudioPlayerInput, 'push' | 'playbackRate' | 'playoutLeadUs'>;

/** One audio input's place on the shared clock. */
export interface AudioSyncMember {
  /** The clock to give the input. */
  readonly clock: AudioInputClock;
  /**
   * Whether the input has played level with the clock, or led it, since the clock's last reset. Until then its audio may
   * come late, and has to be played for its reports to bring the two together.
   */
  readonly settled: boolean;
  /** How far ahead of the clock the newest frame waiting here is, in microseconds; 0 when none waits. */
  readonly waitingAheadUs: number;
  /** Hand over the input, once it exists. Frames may be pushed from then on. */
  attach(input: SyncedAudioInput): void;
  /** Give the input a frame: at once while it leads, and when it is due while it follows. */
  push(frame: AudioPlayerFrame): void;
  /** Drop the frames waiting: their subscription ended. */
  reset(): void;
  /** Take the input out. Removing it from the player does so too; this is for one that never got that far. */
  leave(): void;
}

/** The audio inputs of one broadcast. */
export interface AudioSync {
  /** Add an input, before its player has loaded if need be. */
  join(): AudioSyncMember;
}

export function createAudioSync(clock: PlayoutClock): AudioSync {
  interface Member {
    input: SyncedAudioInput | undefined;
    waiting: AudioPlayerFrame[];
    behindSinceUs: number | undefined;
    /** The clock's `resets` when the input was last level with it, or led it. */
    settledAt: number | undefined;
  }
  const members = new Set<Member>();
  let leader: Member | undefined;

  /** Whether a member waits for the clock: another input paces it now. */
  const follows = (member: Member) => leader !== undefined && leader !== member && clock.mode === 'audio';

  const release = (member: Member) => {
    const { input, waiting } = member;
    if (!input || waiting.length === 0) return;
    const position = follows(member) ? clock.position() : undefined;
    while (waiting[0]) {
      if (position !== undefined) {
        const aheadUs = waiting[0].timestampUs - position;
        // Further ahead than the target latency is another timeline, not an early frame.
        if (aheadUs > input.playoutLeadUs + RELEASE_MARGIN_US && aheadUs <= clock.targetLatencyUs) return;
      }
      input.push(waiting.shift() as AudioPlayerFrame);
    }
  };

  const releaseAll = () => {
    for (const member of members) release(member);
  };
  let check: ReturnType<typeof setTimeout> | undefined;
  const checkLater = () => {
    if (check !== undefined) return;
    check = setTimeout(() => {
      check = undefined;
      releaseAll();
      if ([...members].some(({ input, waiting }) => input && waiting.length > 0)) checkLater();
    }, RELEASE_CHECK_MS);
  };

  const setRate = (member: Member, rate: number) => {
    if (member.input && member.input.playbackRate !== rate) member.input.playbackRate = rate;
  };

  const lead = (member: Member) => {
    leader = member;
    member.behindSinceUs = undefined;
    setRate(member, 1);
  };

  return {
    join() {
      const member: Member = { input: undefined, waiting: [], behindSinceUs: undefined, settledAt: undefined };
      members.add(member);
      const leave = () => {
        members.delete(member);
        member.waiting.length = 0;
        if (leader !== member) return;
        leader = undefined;
        clock.stopAudio();
        releaseAll();
      };
      return {
        clock: {
          get targetLatencyUs() {
            return clock.targetLatencyUs;
          },
          localNow: () => clock.localNow(),
          reportAudio(timestampUs, atUs) {
            const position = follows(member) ? clock.position() : undefined;
            if (position === undefined) {
              if (leader !== member) lead(member);
            } else {
              const now = clock.localNow();
              const aheadUs = timestampUs - (position + atUs - now);
              if (aheadUs >= -TAKE_OVER_BEHIND_US) {
                member.behindSinceUs = undefined;
                member.settledAt = clock.resets;
              } else member.behindSinceUs ??= now;
              if (member.behindSinceUs !== undefined && now - member.behindSinceUs >= TAKE_OVER_AFTER_US) lead(member);
              else if (aheadUs > SLOW_AHEAD_US) setRate(member, SLOW_RATE);
              else if (aheadUs < SLOW_UNTIL_US) setRate(member, 1);
            }
            if (leader === member) {
              member.settledAt = clock.resets;
              clock.reportAudio(timestampUs, atUs);
            }
            // Reports come from the audio thread, so they release frames on time in a hidden tab too, where timers
            // do not.
            releaseAll();
          },
          stopAudio: leave,
        },
        get settled() {
          return member.settledAt === clock.resets;
        },
        get waitingAheadUs() {
          const newest = member.waiting.at(-1);
          const position = clock.position();
          return newest && position !== undefined ? Math.max(0, newest.timestampUs - position) : 0;
        },
        attach(input) {
          member.input = input;
        },
        push(frame) {
          member.waiting.push(frame);
          release(member);
          if (member.waiting.length > 0) checkLater();
        },
        reset() {
          member.waiting.length = 0;
        },
        leave,
      };
    },
  };
}
