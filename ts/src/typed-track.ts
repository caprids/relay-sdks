import type { MoqtObject } from '@caprid/moq-core';
import { encodeJSON, readJSON } from './payload.js';
import type {
  PublishProperty,
  RegisterTrackOptions,
  RegisterTypedTrackOptions,
  RelayGroupWriter,
  RelayTrackWriter,
} from './publish.js';
import { synchronousCallback } from './subscription.js';
import { trackName } from './validation.js';
import { type MaybeMovedOff, MOVED_OFF } from './write-slot.js';

/**
 * How a typed track turns its values into object payloads and back. `decode` throws for a payload it refuses: a
 * subscriber reports the throw to `onDecodeError` and skips the object.
 */
export interface PayloadCodec<T> {
  /** One value as one object's payload. A throw fails the write before anything is sent. */
  encode: (value: T) => Uint8Array;
  /** One object's payload as a value, or a throw for a payload that is not one. */
  decode(payload: Uint8Array): T;
}

/**
 * A track name with the codec its payloads use, defined once and shared by the publisher and its subscribers, so the
 * value type follows the track from `writeValue` to `onValue`. Create one with {@link defineTrack}. It names a track,
 * not a namespace: the namespace is given beside it, as with a track name.
 */
export interface TypedTrack<T> {
  /** The track name. */
  readonly name: string;
  /** How its payloads are encoded and decoded. */
  readonly codec: PayloadCodec<T>;
  /**
   * Decode one received object's payload with the codec: the typed read for objects that reach no `onValue`, such as
   * `subscribeEvents` events and fill objects. A status-only object (an end of group or track) carries no value and
   * is a TypeError; so is anything the codec refuses.
   */
  read(object: Pick<MoqtObject, 'payload' | 'status'>): T;
}

/** A {@link RelayGroupWriter} of a typed track, from {@link TypedTrackWriter.openGroup}. */
export interface TypedGroupWriter<T> extends RelayGroupWriter {
  /** Encode the value with the track's codec and write it as one object, as `write()` would. An encode throw rejects and writes nothing. */
  writeValue: (value: T, options?: { properties?: readonly PublishProperty[] }) => Promise<void>;
}

/** A {@link RelayTrackWriter} registered from a {@link TypedTrack}: everything a writer does, plus `writeValue`. */
export interface TypedTrackWriter<T> extends RelayTrackWriter {
  /** The typed track it was registered from. */
  readonly track: TypedTrack<T>;
  /** Open a group, as `RelayTrackWriter.openGroup` does, whose writer also takes values. */
  openGroup(options?: {
    payload?: ArrayBufferView;
    properties?: readonly PublishProperty[];
    signal?: AbortSignal;
  }): Promise<TypedGroupWriter<T>>;
  /**
   * Encode the value with the track's codec and write it as one object/group, with the semantics of `write()`. An
   * encode throw rejects before anything is sent and leaves the writer usable.
   */
  writeValue: (value: T, options?: { properties?: readonly PublishProperty[]; signal?: AbortSignal }) => Promise<void>;
}

const TYPED: unique symbol = Symbol('typedTrack');
type Branded = { readonly [TYPED]: true };

/**
 * Define a typed track: its name and the codec its payloads use. Pass it wherever a track name goes on a live track
 * (`registerTrack`, `subscribe`, `subscribeSwitchable`, `want`) to get `writeValue` on the writer and `onValue` on
 * the handlers. A name that is not a non-empty string, or a codec without `encode` and `decode` functions, is a
 * TypeError.
 *
 * ```ts
 * const Chat = defineTrack('chat', jsonCodec(ChatMessage.parse));
 * await publisher.registerTrack({ track: Chat }).writeValue({ from: 'ada', text: 'hi' });
 * subscriber.subscribe({ namespace, track: Chat }, { onValue: (message) => show(message.text) });
 * ```
 */
export function defineTrack<T>(name: string, codec: PayloadCodec<T>): TypedTrack<T> {
  const checked = trackName(name);
  if (
    typeof codec !== 'object' ||
    codec === null ||
    typeof codec.encode !== 'function' ||
    typeof codec.decode !== 'function'
  ) {
    throw new TypeError('A payload codec must have encode and decode functions');
  }
  const track: TypedTrack<T> & Branded = {
    name: checked,
    codec,
    read(object) {
      if (object.status !== 'normal') throw new TypeError(`A ${object.status} object carries no value`);
      return codec.decode(object.payload);
    },
    [TYPED]: true,
  };
  return Object.freeze(track);
}

/**
 * The codec for UTF-8 JSON payloads, encoded as `writeJSON` encodes them and parsed as `readJSON` parses them. With
 * `parse`, each parsed value passes through it: return the typed value, or throw to refuse the payload. A schema
 * validator's parse function fits as it is (`jsonCodec(ChatMessage.parse)`). Without it, values are `unknown`; to
 * trust the publisher without checking, say so with `jsonCodec((value) => value as ChatMessage)`.
 */
export function jsonCodec(): PayloadCodec<unknown>;
export function jsonCodec<T>(parse: (value: unknown) => T): PayloadCodec<T>;
export function jsonCodec<T>(parse?: (value: unknown) => T): PayloadCodec<T> {
  if (parse !== undefined && typeof parse !== 'function') throw new TypeError('parse must be a function');
  return Object.freeze({
    encode: (value: T) => encodeJSON(value),
    decode: (payload: Uint8Array) => {
      const value = readJSON({ payload });
      return parse ? parse(value) : (value as T);
    },
  });
}

/** The typed track a `track` option holds, or `undefined` for a track name. */
export function typedTrackOf(track: unknown): TypedTrack<unknown> | undefined {
  return typeof track === 'object' && track !== null && (track as Partial<Branded>)[TYPED] === true
    ? (track as TypedTrack<unknown>)
    : undefined;
}

/** The track name a `track` option holds, checked: a typed track's name, or the string itself. */
export function trackNameOf(track: unknown): string {
  return trackName(typedTrackOf(track)?.name ?? track);
}

/** `registerTrack`'s two forms: a track name gives a writer, a typed track a typed writer. */
export interface RegisterTrack {
  <T>(options: RegisterTypedTrackOptions<T>): TypedTrackWriter<T>;
  (options: RegisterTrackOptions): RelayTrackWriter;
}

/**
 * Give a `registerTrack` that takes track names the typed form too: a typed track registers under its name, and its
 * writer comes back with `writeValue`.
 */
export function typedRegister(register: (options: RegisterTrackOptions) => RelayTrackWriter): RegisterTrack {
  return ((options: RegisterTrackOptions | RegisterTypedTrackOptions<unknown>) => {
    const typed = typedTrackOf(typeof options === 'object' && options !== null ? options.track : undefined);
    if (!typed) return register(options as RegisterTrackOptions);
    return typedTrackWriter(register({ ...options, track: typed.name }), typed);
  }) as RegisterTrack;
}

/** A writer of `track`: the registered writer with `writeValue` on it and on its groups. */
export function typedTrackWriter<T>(writer: RelayTrackWriter, track: TypedTrack<T>): TypedTrackWriter<T> {
  return {
    track,
    get hasDemand() {
      return writer.hasDemand;
    },
    get closed() {
      return writer.closed;
    },
    demandChanges: () => writer.demandChanges(),
    openGroup: async (options) => typedGroupWriter(await writer.openGroup(options), track),
    write: (payload, options) => writer.write(payload, options),
    close: () => writer.close(),
    abort: (reason) => writer.abort(reason),
    writeText: (text, options) => writer.writeText(text, options),
    writeJSON: (value, options) => writer.writeJSON(value, options),
    // async, so an encode throw rejects rather than throwing from the call.
    writeValue: async (value, options) => writer.write(track.codec.encode(value), options),
  };
}

function typedGroupWriter<T>(group: RelayGroupWriter, track: TypedTrack<T>): TypedGroupWriter<T> {
  const typed: TypedGroupWriter<T> & MaybeMovedOff = {
    // A supervised group's rotation marker, which the frame writer reads to ask for the next generation's keyframe.
    get [MOVED_OFF]() {
      return (group as MaybeMovedOff)[MOVED_OFF] === true;
    },
    get groupId() {
      return group.groupId;
    },
    get namespace() {
      return group.namespace;
    },
    get objectCount() {
      return group.objectCount;
    },
    get closed() {
      return group.closed;
    },
    write: (payload, options) => group.write(payload, options),
    close: () => group.close(),
    abort: (reason) => group.abort(reason),
    writeText: (text, options) => group.writeText(text, options),
    writeJSON: (value, options) => group.writeJSON(value, options),
    writeValue: async (value, options) => group.write(track.codec.encode(value), options),
  };
  return typed;
}

/** The value callbacks a typed track adds to a subscription's, a switchable subscription's or a want's handlers. */
interface ValueCallbacks {
  onValue?(value: never, object: MoqtObject, ...rest: never[]): void;
  onDecodeError?(error: unknown, object: MoqtObject, ...rest: never[]): void;
}

/**
 * Turn handlers with `onValue` and `onDecodeError` into handlers whose `onObject` also decodes each normal object
 * with the track's codec and delivers the value. Status-only objects are never decoded. A decode throw goes to
 * `onDecodeError`, or to `console.error` without one, and the object is skipped. A track name with value callbacks
 * is a TypeError. Both callbacks are held to the synchronous callback policy here, since the subscription's own guard
 * sees only the composed `onObject`.
 */
export function valueHandlers<H extends object>(track: unknown, handlers: H | undefined): H | undefined {
  if (typeof handlers !== 'object' || handlers === null) return handlers;
  const { onValue, onDecodeError, onObject } = handlers as H & ValueCallbacks & { onObject?: unknown };
  if (onValue === undefined && onDecodeError === undefined) return handlers;
  const typed = typedTrackOf(track);
  if (!typed) throw new TypeError('onValue and onDecodeError need a typed track; see defineTrack');
  if (onValue !== undefined && typeof onValue !== 'function') throw new TypeError('onValue must be a function');
  if (onDecodeError !== undefined && typeof onDecodeError !== 'function') {
    throw new TypeError('onDecodeError must be a function');
  }
  if (onObject !== undefined && typeof onObject !== 'function') throw new TypeError('onObject must be a function');
  const value = onValue && synchronousCallback('onValue', onValue, handlers);
  const decodeError = onDecodeError && synchronousCallback('onDecodeError', onDecodeError, handlers);
  const object = onObject && synchronousCallback('onObject', onObject as (...args: never[]) => unknown, handlers);
  const deliver = (received: MoqtObject, extra: unknown[]) => {
    // A status object (an end of group or track) carries no value.
    if (received.status !== 'normal') return;
    let decoded: unknown;
    try {
      decoded = typed.codec.decode(received.payload);
    } catch (error) {
      if (decodeError) decodeError(error, received, ...extra);
      else {
        // biome-ignore lint/suspicious/noConsole: a refused payload with no onDecodeError has no caller to report to
        console.error(new Error(`An object of track ${typed.name} did not decode and was skipped`, { cause: error }));
      }
      return;
    }
    value?.(decoded, received, ...extra);
  };
  // A plain object of the other callbacks, each bound to `handlers`: a class instance's methods keep their receiver
  // (private fields included), a frozen object is never written to, and a want's own-property guard sees them all.
  const composed: Record<string, unknown> = {};
  for (const name of new Set([...HANDLER_NAMES, ...Object.keys(handlers)])) {
    if (name === 'onValue' || name === 'onDecodeError' || name === 'onObject') continue;
    const callback: unknown = (handlers as Record<string, unknown>)[name];
    if (callback === undefined) continue;
    // Bound, an async function keeps its tag, so the synchronous callback policy still refuses it.
    composed[name] = typeof callback === 'function' ? callback.bind(handlers) : callback;
  }
  composed['onObject'] = (received: MoqtObject, ...extra: unknown[]) => {
    try {
      object?.(received, ...extra);
    } catch (error) {
      // The value is still delivered, but onObject's error is the one that propagates.
      try {
        deliver(received, extra);
      } catch (valueError) {
        // biome-ignore lint/suspicious/noConsole: a second callback error has no caller to report to
        console.error(valueError);
      }
      throw error;
    }
    deliver(received, extra);
  };
  return composed as H;
}

/** Every callback a subscription's, a switchable subscription's or a want's handlers can hold, own or inherited. */
const HANDLER_NAMES = [
  'onSubscribed',
  'onError',
  'onFillObject',
  'onSubgroupEnd',
  'onSubgroupReset',
  'onPublisherDone',
  'onUpdateOk',
  'onStateNotify',
  'onGoaway',
  'onSwitched',
  'onRestarted',
] as const;
