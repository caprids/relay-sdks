import type { MoqtObject } from '@caprid/moq-core';
import { synchronousCallback } from './subscription.js';
import type { WantSwitchedInfo } from './supervised-subscriber.js';
import type { PayloadCodec } from './typed-track.js';

/** Options for {@link createLatestValueReader}. */
export interface LatestValueReaderOptions {
  /**
   * Called synchronously with each value newer than every one judged before it. An exception from it goes to
   * `console.error` and the reader carries on.
   */
  onValue(object: MoqtObject): void;
  /**
   * The application's test that a newer value still arrived too late to act on, such as a capture time in the payload
   * against the viewer's clock. A late value is dropped, and still supersedes older ones. An exception from it goes to
   * `console.error` and counts as `false`.
   */
  late?(object: MoqtObject): boolean;
  /**
   * The first late value since the start or since a delivered value; a restart does not re-arm it. Replace the subscription at the live
   * edge, which drops what the relay still holds queued for it: a supervised subscriber's `catchUp(key)` does, and its
   * `onRestarted` restarts this reader. Not called again until a value is delivered. An
   * exception from it goes to `console.error`.
   */
  onCatchUp?(): void;
}

/**
 * Options for {@link createLatestValueReader} on a typed track: each object newer than every one judged before it is
 * decoded with `codec`, and `late` and `onValue` receive the value.
 */
export interface TypedLatestValueReaderOptions<T> extends Omit<LatestValueReaderOptions, 'onValue' | 'late'> {
  /** How the track's payloads decode: a typed track's `codec`. */
  codec: PayloadCodec<T>;
  /** Called synchronously with each decoded value newer than every one judged before it, and its object. */
  onValue: (value: T, object: MoqtObject) => void;
  /** The application's test that a newer value arrived too late to act on, given the decoded value. */
  late?: (value: T, object: MoqtObject) => boolean;
  /**
   * The codec refused a newer object's payload. The object still supersedes older ones, is counted as `undecodable`,
   * and is neither delivered nor judged late. Without this callback the refusal goes to `console.error`.
   */
  onDecodeError?: (error: unknown, object: MoqtObject) => void;
  /** The first late value since the start or since a delivered value, as on {@link LatestValueReaderOptions}. */
  onCatchUp?(): void;
}

/** What a {@link LatestValueReader} dropped and delivered. */
export interface LatestValueStats {
  /** Values passed to `onValue`. */
  delivered: number;
  /** Objects dropped because a newer one had already been judged. */
  superseded: number;
  /** Newer values dropped because `late` returned true. */
  late: number;
  /** Times the reader signalled a catch-up. */
  catchUps: number;
  /** Newer objects dropped because the codec refused their payloads; always 0 without a codec. */
  undecodable: number;
}

/**
 * A subscription's or a want's handlers that deliver only the newest value of a latest-wins track, such as telemetry
 * or a control. Pass it, or spread it with handlers of your own, to `subscribe` or `want`. A want read through a
 * reader keeps `drainMs` at 0, the default: a drained old subscription's groups would arrive after the Move, numbered
 * against the old one.
 */
export interface LatestValueReader {
  /**
   * A subscription was accepted. A later one, after the reader judged a value since the start or the last restart (a
   * new want handed the same reader), starts the reader over, as a Restart does: its group IDs are its own track's, and
   * judged against the old track's newest group every value would be dropped as superseded until it passed it. That
   * relies on a subscription's objects following its `onSubscribed`, as a subscription and a want deliver them.
   * Handlers of your own that replace it must call it.
   */
  onSubscribed(): void;
  /** Judges the object against the newest location so far, and delivers it if it is newer and not late. */
  onObject(object: MoqtObject): void;
  /** A want's Restart: the new subscription numbers its groups afresh, so the reader starts over. */
  onRestarted(): void;
  /** A want's Move: the same. */
  onSwitched(info: WantSwitchedInfo): void;
  /** Counters. */
  readonly stats: Readonly<LatestValueStats>;
}

/**
 * Read a latest-wins track: drop each object whose location (group, then object) is not after every one judged since
 * the start or the last restart (a want's Restart or Move, or a later accepted subscription), and each one the `late`
 * predicate rejects.
 * See spec/behavior.md, "Latest-value reading".
 *
 * ```ts
 * const telemetry = createLatestValueReader({
 *   onValue: (object) => render(decode(object.payload)),
 *   late: (object) => Date.now() - decode(object.payload).sentAt > 2_000,
 *   onCatchUp: () => subscriber.catchUp('telemetry'),
 * });
 * subscriber.want('telemetry', { namespace, track: 'telemetry' }, { ...telemetry, onError });
 * ```
 */
export function createLatestValueReader<T>(options: TypedLatestValueReaderOptions<T>): LatestValueReader;
export function createLatestValueReader(options: LatestValueReaderOptions & { codec?: never }): LatestValueReader;
export function createLatestValueReader(
  options: LatestValueReaderOptions | TypedLatestValueReaderOptions<unknown>,
): LatestValueReader {
  const stats: LatestValueStats = { delivered: 0, superseded: 0, late: 0, catchUps: 0, undecodable: 0 };
  const codec = 'codec' in options ? options.codec : undefined;
  if (
    codec !== undefined &&
    (typeof codec !== 'object' ||
      codec === null ||
      typeof codec.decode !== 'function' ||
      typeof codec.encode !== 'function')
  ) {
    throw new TypeError('codec must have encode and decode functions');
  }
  const givenDecodeError = 'onDecodeError' in options ? options.onDecodeError : undefined;
  if (givenDecodeError !== undefined && typeof givenDecodeError !== 'function') {
    throw new TypeError('onDecodeError must be a function');
  }
  // Held to the synchronous callback policy, as a typed subscription's is: an async one is refused here.
  const onDecodeError = givenDecodeError && synchronousCallback('onDecodeError', givenDecodeError, options);
  // Called on `options`, as before typed tracks; with a codec they also take the object after the value.
  const call = (name: 'onValue' | 'late', args: unknown[]): unknown =>
    Reflect.apply(options[name as keyof typeof options] as (...args: unknown[]) => unknown, options, args);
  let newest: { groupId: number; objectId: number } | undefined;
  let catchUpSignalled = false;

  // A restart does not re-arm the catch-up: a replacement late from its first value is still behind the old
  // subscription's bytes on the viewer's link, and catching up again would only repeat the gap.
  const restart = () => {
    newest = undefined;
  };
  const isLate = (value: unknown, object: MoqtObject) => {
    try {
      return options.late !== undefined && call('late', codec ? [value, object] : [object]) === true;
    } catch (error) {
      // biome-ignore lint/suspicious/noConsole: the application's callback failed and has no caller to report to
      console.error(new Error('late threw; the latest-value reader delivers the value', { cause: error }));
      return false;
    }
  };

  const reader: Omit<LatestValueReader, 'stats'> = {
    // Nothing judged since the start or the last restart leaves nothing to forget, so the first subscription and one
    // right after a Restart (a want's retry) change nothing; a later one starts the reader over.
    onSubscribed: restart,
    onObject(object) {
      // A status object (an end of group or track) carries no value.
      if (object.status !== 'normal') return;
      if (
        newest !== undefined &&
        (object.groupId < newest.groupId || (object.groupId === newest.groupId && object.objectId <= newest.objectId))
      ) {
        stats.superseded++;
        return;
      }
      newest = { groupId: object.groupId, objectId: object.objectId };
      let value: unknown = object;
      if (codec) {
        try {
          value = codec.decode(object.payload);
        } catch (error) {
          stats.undecodable++;
          try {
            if (onDecodeError) {
              onDecodeError(error, object);
            } else {
              const skipped = new Error('A newer object did not decode; the latest-value reader skips it', {
                cause: error,
              });
              // biome-ignore lint/suspicious/noConsole: a refused payload with no onDecodeError has no caller to report to
              console.error(skipped);
            }
          } catch (thrown) {
            // biome-ignore lint/suspicious/noConsole: the application's callback failed and has no caller to report to
            console.error(new Error('onDecodeError threw; the latest-value reader carries on', { cause: thrown }));
          }
          return;
        }
      }
      if (isLate(value, object)) {
        stats.late++;
        if (catchUpSignalled) return;
        catchUpSignalled = true;
        stats.catchUps++;
        try {
          options.onCatchUp?.();
        } catch (error) {
          // biome-ignore lint/suspicious/noConsole: the application's callback failed and has no caller to report to
          console.error(new Error('onCatchUp threw; the latest-value reader carries on', { cause: error }));
        }
        return;
      }
      catchUpSignalled = false;
      stats.delivered++;
      try {
        call('onValue', codec ? [value, object] : [object]);
      } catch (error) {
        // biome-ignore lint/suspicious/noConsole: the application's callback failed and has no caller to report to
        console.error(new Error('onValue threw; the latest-value reader carries on', { cause: error }));
      }
    },
    onRestarted: restart,
    onSwitched: restart,
  };
  // Not enumerable, so spreading the reader into handlers copies only callbacks: a want refuses any other value.
  return Object.defineProperty(reader, 'stats', { get: () => stats }) as LatestValueReader;
}
