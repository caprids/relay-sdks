/**
 * Typed constructors and readers for track and object properties (spec/behavior.md, "Typed properties"). A property's type
 * fixes the form of its value: an even type carries an integer, an odd type bytes. The raw `{ type, value }` shape
 * stays accepted wherever these are.
 */
import { intProperty, type KeyValuePair } from '@caprid/moq-core';
import { DEFAULT_PUBLISHER_PRIORITY, propertyPair } from './validation.js';

/** Build properties whose value form the type requires, checked as soon as they are made. */
export const prop = Object.freeze({
  /**
   * An integer property. The type must be even and the value a non-negative safe integer, or this throws a
   * `TypeError`.
   */
  int(type: number, value: number): KeyValuePair {
    if (Number.isSafeInteger(type) && type % 2 !== 0)
      throw new TypeError(`Property type ${hex(type)} is odd, so it carries bytes: use prop.bytes`);
    return propertyPair(type, value, 'Property');
  },
  /**
   * A byte property, holding a copy of the bytes `value` spans. The type must be odd, or this throws a `TypeError`;
   * a value over 65535 bytes is a `RangeError`.
   */
  bytes(type: number, value: ArrayBufferView): KeyValuePair {
    if (Number.isSafeInteger(type) && type % 2 === 0)
      throw new TypeError(`Property type ${hex(type)} is even, so it carries an integer: use prop.int`);
    return propertyPair(type, value, 'Property');
  },
});

/** A track's Default Publisher Priority (0x0E), lower being more urgent, or `undefined` when it declares none. */
export function publisherPriorityOf(
  properties: readonly { readonly type: number; readonly value: unknown }[],
): number | undefined {
  return intProperty(properties, DEFAULT_PUBLISHER_PRIORITY);
}

const hex = (type: number): string => `0x${type.toString(16).toUpperCase().padStart(2, '0')}`;
