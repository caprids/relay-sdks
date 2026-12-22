import type { MoqtObject } from '@caprid/moq-core';

const encoder = new TextEncoder();
// Preserve a leading U+FEFF, and reject malformed UTF-8 instead of replacing bytes.
const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

export function encodeText(text: string): Uint8Array {
  if (typeof text !== 'string') throw new TypeError('Text must be a string');
  return encoder.encode(text);
}

/**
 * Encode as `JSON.stringify` writes, but throw a TypeError naming the place of a number that is not finite, or of a
 * Map or Set, which it would write as `null` and as an object without the entries.
 */
export function encodeJSON(value: unknown): Uint8Array {
  // The objects being written, outermost first, and the key each is under: the path to the current value.
  const parents: unknown[] = [];
  const keys: string[] = [];
  let depth = 0;
  const refuse = (key: string, what: string, advice = ''): never => {
    // The outermost value's own key is the empty string JSON.stringify gives it, and is not part of the path.
    const path = depth === 0 ? '' : pathOf(parents, [...keys.slice(1, depth), key]);
    throw new TypeError(`Value cannot be serialized as JSON: ${what}${path && ` at ${path}`}${advice}`);
  };
  const text = JSON.stringify(value, function (this: unknown, key: string, item: unknown) {
    while (depth > 0 && parents[depth - 1] !== this) depth--;
    if (typeof item === 'number') {
      if (!Number.isFinite(item)) refuse(key, String(item));
    } else if (typeof item === 'object' && item !== null) {
      // The tag finds one from another realm (an iframe, a Node vm context), which instanceof does not. instanceof
      // stands on its own because a Proxy of a Map, such as Vue's reactive(), has no internal slots to check.
      const tag = Object.prototype.toString.call(item);
      if (item instanceof Map || (tag === '[object Map]' && accepts(Map.prototype.has, item))) {
        refuse(key, 'a Map', '; convert it to an object or array');
      }
      if (item instanceof Set || (tag === '[object Set]' && accepts(Set.prototype.has, item))) {
        refuse(key, 'a Set', '; convert it to an array');
      }
      if ((item instanceof Number || tag === '[object Number]') && accepts(Number.prototype.valueOf, item)) {
        // Return the number checked, so JSON.stringify does not convert the wrapper again. Like JSON.stringify, and
        // unlike Number(), unary plus refuses a BigInt.
        const number = +(item as unknown as number);
        return Number.isFinite(number) ? number : refuse(key, String(number));
      }
      parents[depth] = item;
      keys[depth] = key;
      depth++;
    }
    return item;
  });
  if (text === undefined) throw new TypeError('Value cannot be serialized as JSON');
  return encodeText(text);
}

/** Whether a built-in method takes `value` as its receiver: a tag can be anything, the internal slots cannot. */
function accepts(method: (...args: never[]) => unknown, value: object): boolean {
  try {
    Reflect.apply(method, value, []);
    return true;
  } catch {
    return false;
  }
}

/** The path `keys` make, such as `readings[3].tempC`, where `parents[i]` holds `keys[i]`. */
function pathOf(parents: readonly unknown[], keys: readonly string[]): string {
  return keys
    .map((key, index) => {
      if (Array.isArray(parents[index])) return `[${key}]`;
      if (!/^[\p{ID_Start}$_][\p{ID_Continue}$]*$/u.test(key)) return `[${JSON.stringify(key)}]`;
      return index === 0 ? key : `.${key}`;
    })
    .join('');
}

/**
 * Encode the SDK's own telemetry exactly as `JSON.stringify` writes it, a number that is not finite as `null`: one bad
 * measurement must not cost the record it is in.
 */
export function encodeTelemetryJSON(value: unknown): Uint8Array {
  return encodeText(JSON.stringify(value));
}

/** Decode one complete object as UTF-8. Malformed UTF-8 throws a TypeError. */
export function readText(object: Pick<MoqtObject, 'payload'>): string {
  return decoder.decode(object.payload);
}

/** Parse one UTF-8 JSON object payload. The result is not schema-validated. */
export function readJSON(object: Pick<MoqtObject, 'payload'>): unknown {
  return JSON.parse(readText(object));
}
