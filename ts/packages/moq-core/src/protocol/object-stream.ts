/**
 * MOQT unidirectional data-stream parsing (moq-transport draft-22 §6.4.1, §11).
 *
 * Every unidirectional stream begins with a varint stream type:
 *
 * - `SUBGROUP_HEADER` (a Type Flags bitfield with bit 4 set, §11.3.1) — objects for one subgroup of one group of a
 *   subscribed track, identified by Track Alias.
 * - `FETCH_HEADER` (0x05) — objects for a FETCH response, identified by Request ID. A fill fetch stream (§3.4) has the
 *   same shape and names the SUBSCRIBE or REQUEST_UPDATE that asked for it.
 * - `SETUP` (0x2F00) — the peer's control stream (handled by the session).
 * - `PADDING` (0x132B3E28) — bandwidth probing; drained and ignored.
 *
 * The parsers are async generators over a `StreamReader`, mirroring how `ChunkedStreamIterable` adapts fetch bodies
 * elsewhere in `network/`.
 */
import { ByteReader, ByteWriter, type StreamReader } from './bytes.js';
import {
  decodeKeyValuePairs,
  encodeKeyValuePairs,
  type GroupOrder,
  type KeyValuePair,
  type Location,
} from './control-messages.js';
import { MoqtProtocolError } from './errors.js';
import { MAX_VARINT_VALUE } from './varint.js';

// ============================================================================
// Stream types
// ============================================================================

/** Stream-type varints that open a unidirectional stream, other than a SUBGROUP_HEADER's (see `isSubgroupHeaderType`). */
export const STREAM_TYPE = {
  /** FETCH_HEADER (§11.4.1). */
  FETCH_HEADER: 0x05,
  /** A control stream, which opens with SETUP. */
  SETUP: 0x2f00,
  /** A padding stream, for bandwidth probing; its contents are ignored. */
  PADDING: 0x132b3e28,
} as const;

/**
 * Whether a stream-type varint is a SUBGROUP_HEADER. §11.3.1 describes the type as Type Flags: bit 4 is always set,
 * SUBGROUP_ID_MODE 0b11 is reserved, and a value of 128 or more — or any set bit without a specified meaning — is a
 * PROTOCOL_VIOLATION. Every bit below 0x80 is assigned, so "bit 7 clear" is that last rule in full.
 */
export function isSubgroupHeaderType(type: number): boolean {
  if (type > 0x7f || (type & 0x10) === 0) return false;

  return (type & 0x06) >> 1 !== 0b11;
}

// ============================================================================
// Object model
// ============================================================================

/**
 * Ceiling on a single object's payload, and on its Properties block.
 *
 * Unlike control messages — bounded by their 16-bit frame length — a data stream's payload length is an unbounded
 * varint that feeds straight into `StreamReader.readBytes`, which buffers until satisfied. A malformed or hostile relay
 * declaring 2^53 would exhaust memory before the read ever completed, so the declaration is rejected before any
 * allocation.
 *
 * 16 MiB clears any real LOC frame (a 4K keyframe is low single-digit MB). The Properties block is Key-Value-Pairs
 * whose individual byte values may legally reach 2^16-1 (`MAX_KVP_VALUE_LENGTH`), so its bound leaves room for several
 * maximum-size values, not just typical frame metadata.
 */
export const MAX_OBJECT_PAYLOAD_LENGTH = 16 * 1024 * 1024;
/** Ceiling on an object's Properties block, in bytes; see {@link MAX_OBJECT_PAYLOAD_LENGTH}. */
export const MAX_OBJECT_PROPERTIES_LENGTH = 1024 * 1024;

function checkPayloadLength(length: number): number {
  if (length > MAX_OBJECT_PAYLOAD_LENGTH) {
    throw new MoqtProtocolError(`object payload length ${length} exceeds ${MAX_OBJECT_PAYLOAD_LENGTH} bytes`);
  }

  return length;
}

/** An object's status: `'normal'` for a payload-carrying object, otherwise the end marker it signals. */
export type ObjectStatus = 'normal' | 'end-of-group' | 'end-of-track';

const OBJECT_STATUS_WIRE: Record<number, ObjectStatus> = {
  0: 'normal',
  3: 'end-of-group',
  4: 'end-of-track',
};

/** An object delivered on a subscription's subgroup stream. */
export interface MoqtObject {
  /** Group ID. */
  groupId: number;
  /** Object ID within the group. */
  objectId: number;
  /** Subgroup ID, resolved from the subgroup header's mode. */
  subgroupId: number;
  /** Publisher priority; `undefined` inherits the subscription's priority. */
  priority?: number | undefined;
  /** `'normal'` unless the payload is empty and the object carries an end status. */
  status: ObjectStatus;
  /** Object Properties; empty when the subgroup carries none. */
  properties: KeyValuePair[];
  /** Object payload; empty for a status-only object. */
  payload: Uint8Array;
}

// ============================================================================
// Subgroup streams (§11.3.1)
// ============================================================================

const SUBGROUP_FLAG = {
  PROPERTIES: 0x01,
  SUBGROUP_ID_MODE_MASK: 0x06,
  END_OF_GROUP: 0x08,
  DEFAULT_PRIORITY: 0x20,
  FIRST_OBJECT: 0x40,
} as const;

/** How a SUBGROUP_HEADER gives the Subgroup ID: zero, the first object's ID, or an explicit field. */
export type SubgroupIdMode = 'zero' | 'first-object-id' | 'explicit';

/** A decoded SUBGROUP_HEADER (§11.3.1). */
export interface SubgroupHeader {
  /** The stream-type varint, whose Type Flags give the rest. */
  type: number;
  /** The Track Alias of the subscription the stream belongs to. */
  trackAlias: number;
  /** The Group ID. */
  groupId: number;
  /** How the Subgroup ID is given. */
  subgroupIdMode: SubgroupIdMode;
  /** Present when `subgroupIdMode` is `'explicit'`. */
  subgroupId?: number | undefined;
  /** Present when the header carries an explicit priority. */
  priority?: number | undefined;
  /** All objects in this subgroup carry a Properties field. */
  hasProperties: boolean;
  /** This subgroup contains the largest object in the group (on FIN). */
  endOfGroup: boolean;
  /** The first object on this stream is the subgroup's first published object. */
  firstObject: boolean;
}

/** Read the SUBGROUP_HEADER fields (the stream-type varint must already be consumed). */
export async function readSubgroupHeader(reader: StreamReader, type: number): Promise<SubgroupHeader> {
  if (!isSubgroupHeaderType(type)) {
    throw new MoqtProtocolError(`invalid subgroup header type 0x${type.toString(16)}`);
  }

  const modeBits = (type & SUBGROUP_FLAG.SUBGROUP_ID_MODE_MASK) >> 1;
  const subgroupIdMode: SubgroupIdMode =
    modeBits === 0b00 ? 'zero' : modeBits === 0b01 ? 'first-object-id' : 'explicit';

  const trackAlias = await reader.readVarint();
  const groupId = await reader.readVarint();
  const subgroupId = subgroupIdMode === 'explicit' ? await reader.readVarint() : undefined;
  const priority = (type & SUBGROUP_FLAG.DEFAULT_PRIORITY) === 0 ? await reader.readUint8() : undefined;

  return {
    type,
    trackAlias,
    groupId,
    subgroupIdMode,
    subgroupId,
    priority,
    hasProperties: (type & SUBGROUP_FLAG.PROPERTIES) !== 0,
    endOfGroup: (type & SUBGROUP_FLAG.END_OF_GROUP) !== 0,
    firstObject: (type & SUBGROUP_FLAG.FIRST_OBJECT) !== 0,
  };
}

/** Object Properties structure (§11.1.2): varint length + Key-Value-Pairs. */
async function readObjectProperties(reader: StreamReader): Promise<KeyValuePair[]> {
  const length = await reader.readVarint();
  if (length === 0) return [];

  if (length > MAX_OBJECT_PROPERTIES_LENGTH) {
    throw new MoqtProtocolError(`object properties length ${length} exceeds ${MAX_OBJECT_PROPERTIES_LENGTH} bytes`);
  }

  const bytes = await reader.readBytes(length);

  return decodeKeyValuePairs(new ByteReader(bytes), length);
}

function readObjectStatus(statusWire: number): ObjectStatus {
  const status = OBJECT_STATUS_WIRE[statusWire];
  if (status === undefined) throw new MoqtProtocolError(`unknown object status ${statusWire}`);

  return status;
}

/**
 * Yield the objects of one subgroup stream until FIN. Object IDs are delta-decoded (`delta + 1` from the previous
 * object; absolute for the first). The stream's `subgroupId` resolves per the header's mode — for `'first-object-id'`
 * it is the first object's ID.
 */
export async function* readSubgroupObjects(reader: StreamReader, header: SubgroupHeader): AsyncGenerator<MoqtObject> {
  let previousObjectId: number | undefined;
  let subgroupId = header.subgroupIdMode === 'explicit' ? header.subgroupId! : 0;

  while (!(await reader.atEnd())) {
    const objectIdDelta = await reader.readVarint();

    const objectId = previousObjectId === undefined ? objectIdDelta : previousObjectId + objectIdDelta + 1;
    // Each operand fits the varint range, but the delta sum can round past
    // 2^53-1 and silently collide subsequent IDs — the exact corruption the
    // varint layer rejects loudly.
    if (objectId > MAX_VARINT_VALUE) throw new MoqtProtocolError('subgroup object ID exceeds supported range');

    if (previousObjectId === undefined && header.subgroupIdMode === 'first-object-id') {
      subgroupId = objectId;
    }

    previousObjectId = objectId;

    const properties = header.hasProperties ? await readObjectProperties(reader) : [];
    const payloadLength = checkPayloadLength(await reader.readVarint());
    const status = payloadLength === 0 ? readObjectStatus(await reader.readVarint()) : 'normal';
    // Only an Object with status Normal can have properties (§11.1.2).
    if (status !== 'normal' && properties.length > 0) {
      throw new MoqtProtocolError('object with non-Normal status carries properties');
    }
    const payload = payloadLength > 0 ? await reader.readBytes(payloadLength) : new Uint8Array(0);

    yield {
      groupId: header.groupId,
      objectId,
      subgroupId,
      priority: header.priority,
      status,
      properties,
      payload,
    };
  }
}

// ============================================================================
// Fetch streams (§11.4.1)
// ============================================================================

const FETCH_FLAG = {
  SUBGROUP_MODE_MASK: 0x03,
  OBJECT_ID_DELTA_PRESENT: 0x04,
  GROUP_ID_DELTA_PRESENT: 0x08,
  PRIORITY_PRESENT: 0x10,
  PROPERTIES_PRESENT: 0x20,
  DATAGRAM: 0x40,
} as const;

/** End of Range serialization flags (§11.4.1, Table 8). */
const FETCH_END_OF_RANGE_STATUS: Record<number, FetchEndOfRangeStatus> = {
  0x8c: 'non-existent',
  0x10c: 'unknown',
  0x20c: 'timed-out',
};

/**
 * Why a run of Locations was not serialized: they do not exist, their status is unknown to the relay, or the relay's
 * Fill Timeout expired before upstream supplied them (§9.20.5).
 */
export type FetchEndOfRangeStatus = 'non-existent' | 'unknown' | 'timed-out';

/** One entry on a FETCH response stream: an object, or a marker for a run of Locations that was not serialized. */
export type FetchStreamEntry =
  | {
      /** A fetched object. */
      kind: 'object';
      /** Group ID. */
      groupId: number;
      /** Object ID within the group. */
      objectId: number;
      /** Absent for objects with Forwarding Preference = Datagram. */
      subgroupId?: number | undefined;
      /** Publisher priority, carried over from the prior object when the entry omits it. */
      priority: number;
      /** Object Properties; empty when the entry carries none. */
      properties: KeyValuePair[];
      /** Object payload; may be empty. */
      payload: Uint8Array;
    }
  | {
      /** A run of Locations the stream does not serialize. */
      kind: 'end-of-range';
      /** Why the run was not serialized. */
      status: FetchEndOfRangeStatus;
      /** Group ID of the Location the marker carries. */
      groupId: number;
      /** Object ID of the Location the marker carries. */
      objectId: number;
    };

/** Read the FETCH_HEADER's Request ID (the stream-type varint must already be consumed). */
export async function readFetchHeader(reader: StreamReader): Promise<{
  /** The Request ID of the FETCH, or of the request that asked for a fill. */
  requestId: number;
}> {
  return { requestId: await reader.readVarint() };
}

/**
 * Write a FETCH_HEADER (§11.4.1): the stream-type varint, then the Request ID. A fill fetch stream (§3.4) opens with
 * this frame carrying the Request ID of the SUBSCRIBE or REQUEST_UPDATE that asked for the fill.
 */
export function encodeFetchHeader(requestId: number): Uint8Array {
  const writer = new ByteWriter(16);

  writer.writeVarint(STREAM_TYPE.FETCH_HEADER);
  writer.writeVarint(requestId);
  return writer.toBytes();
}

/**
 * Yield the entries of one FETCH response stream until FIN. Group/object IDs are delta-decoded against the prior entry
 * per §11.4.1.1; the first object must carry both deltas (as absolute values).
 */
export async function* readFetchEntries(
  reader: StreamReader,
  groupOrder: 'ascending' | 'descending' = 'ascending'
): AsyncGenerator<FetchStreamEntry> {
  let prior:
    | { groupId: number; objectId: number; subgroupId?: number | undefined; priority?: number | undefined }
    | undefined;

  while (!(await reader.atEnd())) {
    const flags = await reader.readVarint();
    const endOfRange = FETCH_END_OF_RANGE_STATUS[flags];

    if (endOfRange !== undefined) {
      const groupId = await reader.readVarint();
      const objectId = await reader.readVarint();

      // The indicator becomes the prior Location; subgroup/priority carry
      // over from the last actual object (§11.4.1.2).
      prior = { groupId, objectId, subgroupId: prior?.subgroupId, priority: prior?.priority };
      yield { kind: 'end-of-range', status: endOfRange, groupId, objectId };
      continue;
    }

    if (flags > 0x7f) {
      throw new MoqtProtocolError(`invalid fetch serialization flags 0x${flags.toString(16)}`);
    }

    const groupIdDeltaPresent = (flags & FETCH_FLAG.GROUP_ID_DELTA_PRESENT) !== 0;
    const objectIdDeltaPresent = (flags & FETCH_FLAG.OBJECT_ID_DELTA_PRESENT) !== 0;

    if (prior === undefined && (!groupIdDeltaPresent || !objectIdDeltaPresent)) {
      throw new MoqtProtocolError('first fetch object must carry group and object IDs');
    }

    const groupIdDelta = groupIdDeltaPresent ? await reader.readVarint() : undefined;

    // Subgroup encoding: 2 LSBs, ignored when the DATAGRAM bit is set.
    const isDatagram = (flags & FETCH_FLAG.DATAGRAM) !== 0;
    const subgroupMode = isDatagram ? -1 : flags & FETCH_FLAG.SUBGROUP_MODE_MASK;
    let subgroupId: number | undefined;

    if (subgroupMode === 0x03) {
      subgroupId = await reader.readVarint();
    } else if (subgroupMode === 0x00) {
      subgroupId = 0;
    } else if (subgroupMode === 0x01 || subgroupMode === 0x02) {
      if (prior?.subgroupId === undefined) {
        throw new MoqtProtocolError('fetch object references prior subgroup ID with no prior object');
      }

      subgroupId = subgroupMode === 0x01 ? prior.subgroupId : prior.subgroupId + 1;
    }

    const objectIdDelta = objectIdDeltaPresent ? await reader.readVarint() : undefined;

    const groupId =
      groupIdDelta === undefined
        ? prior!.groupId
        : prior === undefined
          ? groupIdDelta
          : groupOrder === 'ascending'
            ? prior.groupId + groupIdDelta + 1
            : prior.groupId - (groupIdDelta + 1);
    if (groupId < 0) throw new MoqtProtocolError('fetch group ID underflow');

    const objectId =
      prior === undefined
        ? objectIdDelta!
        : groupIdDelta !== undefined
          ? (objectIdDelta ?? prior.objectId + 1)
          : objectIdDelta !== undefined
            ? prior.objectId + objectIdDelta
            : prior.objectId + 1;

    // Mirror of the underflow check above: delta sums can round past 2^53-1
    // and silently collapse later locations.
    if (groupId > MAX_VARINT_VALUE || objectId > MAX_VARINT_VALUE) {
      throw new MoqtProtocolError('fetch location exceeds supported range');
    }

    let priority: number;

    if ((flags & FETCH_FLAG.PRIORITY_PRESENT) !== 0) {
      priority = await reader.readUint8();
    } else {
      if (prior?.priority === undefined) {
        throw new MoqtProtocolError('fetch object references prior priority with no prior object');
      }

      priority = prior.priority;
    }

    const properties = (flags & FETCH_FLAG.PROPERTIES_PRESENT) !== 0 ? await readObjectProperties(reader) : [];
    const payloadLength = checkPayloadLength(await reader.readVarint());
    const payload = payloadLength > 0 ? await reader.readBytes(payloadLength) : new Uint8Array(0);

    prior = { groupId, objectId, subgroupId: subgroupId ?? prior?.subgroupId, priority };
    yield { kind: 'object', groupId, objectId, subgroupId, priority, properties, payload };
  }
}

const FETCH_END_OF_RANGE_WIRE: Record<FetchEndOfRangeStatus, number> = {
  'non-existent': 0x8c,
  unknown: 0x10c,
  'timed-out': 0x20c,
};

/** One object for {@link FetchObjectEncoder.object}. */
export interface FetchObjectInput {
  /** Group ID. */
  groupId: number;
  /** Object ID within the group. */
  objectId: number;
  /** Subgroup ID; default 0. */
  subgroupId?: number;
  /** Publisher Priority, a single byte. */
  priority: number;
  /** Object Properties; none when omitted or empty. */
  properties?: readonly KeyValuePair[];
  /** Object payload, at most `MAX_OBJECT_PAYLOAD_LENGTH` bytes; may be empty. */
  payload: Uint8Array;
}

/**
 * Serializes the entries of one fetch stream after its FETCH_HEADER (§11.4.1), the publish-direction complement to
 * {@link readFetchEntries}. Created by {@link createFetchObjectEncoder}.
 */
export interface FetchObjectEncoder {
  /**
   * Encode one object, delta-encoded against the prior entry (§11.4.1.1). Throws `MoqtProtocolError` for an object out
   * of the stream's order: groups in the stream's group order, Object IDs increasing within a group (§3.2.1).
   */
  object(object: FetchObjectInput): Uint8Array;
  /**
   * Encode an End of Range indicator (§11.4.1.2): every Location after the last serialized entry, up to and including
   * `location`, does not exist, has unknown status, or timed out. It becomes the prior Location.
   */
  endOfRange(status: FetchEndOfRangeStatus, location: Location): Uint8Array;
}

/**
 * Create the encoder for one fetch stream. `groupOrder` is the order the stream delivers groups in (§9.20.8): the
 * Group ID Delta counts in that direction.
 *
 * Every field the flags let an object inherit is inherited where it can be: the Group ID within a group, an Object ID
 * one past the prior one, the prior Subgroup ID and Priority. The first object carries its Group ID and Object ID in
 * full (§11.4.1.1), and so does the first object of each new group.
 */
export function createFetchObjectEncoder(groupOrder: GroupOrder = 'ascending'): FetchObjectEncoder {
  let prior: { groupId: number; objectId: number } | undefined;
  /** The last actual object's Subgroup ID and Priority, which an End of Range does not replace (§11.4.1.2). */
  let priorObject: { subgroupId: number; priority: number } | undefined;

  return {
    object(object) {
      const subgroupId = object.subgroupId ?? 0;
      const { groupId, objectId, priority, payload } = object;

      if (payload.length > MAX_OBJECT_PAYLOAD_LENGTH) {
        throw new MoqtProtocolError(
          `object payload length ${payload.length} exceeds ${MAX_OBJECT_PAYLOAD_LENGTH} bytes`
        );
      }

      if (!Number.isInteger(priority) || priority < 0 || priority > 0xff) {
        throw new MoqtProtocolError(`invalid publisher priority ${priority}`);
      }

      let groupIdDelta: number | undefined;
      let objectIdDelta: number | undefined;

      if (prior === undefined) {
        groupIdDelta = groupId;
        objectIdDelta = objectId;
      } else if (groupId !== prior.groupId) {
        const step = groupOrder === 'ascending' ? groupId - prior.groupId : prior.groupId - groupId;

        if (step <= 0) {
          throw new MoqtProtocolError(
            `fetch group ${groupId} is out of ${groupOrder} order after group ${prior.groupId}`
          );
        }

        groupIdDelta = step - 1;
        objectIdDelta = objectId;
      } else if (objectId <= prior.objectId) {
        throw new MoqtProtocolError(`fetch object ID ${objectId} does not increase past ${prior.objectId}`);
      } else if (objectId !== prior.objectId + 1) {
        // Within a group the delta is added to the prior Object ID as it stands (§11.4.1.1).
        objectIdDelta = objectId - prior.objectId;
      }

      let flags = 0;
      let subgroupField: number | undefined;

      if (subgroupId === 0) {
        flags |= 0x00;
      } else if (priorObject !== undefined && subgroupId === priorObject.subgroupId) {
        flags |= 0x01;
      } else if (priorObject !== undefined && subgroupId === priorObject.subgroupId + 1) {
        flags |= 0x02;
      } else {
        flags |= 0x03;
        subgroupField = subgroupId;
      }

      if (objectIdDelta !== undefined) flags |= FETCH_FLAG.OBJECT_ID_DELTA_PRESENT;
      if (groupIdDelta !== undefined) flags |= FETCH_FLAG.GROUP_ID_DELTA_PRESENT;

      const priorityPresent = priorObject === undefined || priorObject.priority !== priority;
      if (priorityPresent) flags |= FETCH_FLAG.PRIORITY_PRESENT;

      let properties: Uint8Array | undefined;

      if (object.properties && object.properties.length > 0) {
        const block = new ByteWriter(64);

        encodeKeyValuePairs(block, object.properties);

        if (block.length > MAX_OBJECT_PROPERTIES_LENGTH) {
          throw new MoqtProtocolError(
            `object properties length ${block.length} exceeds ${MAX_OBJECT_PROPERTIES_LENGTH} bytes`
          );
        }

        properties = block.toBytes();
        flags |= FETCH_FLAG.PROPERTIES_PRESENT;
      }

      const writer = new ByteWriter(payload.length + 32 + (properties?.length ?? 0));

      writer.writeVarint(flags);
      if (groupIdDelta !== undefined) writer.writeVarint(groupIdDelta);
      if (subgroupField !== undefined) writer.writeVarint(subgroupField);
      if (objectIdDelta !== undefined) writer.writeVarint(objectIdDelta);
      if (priorityPresent) writer.writeUint8(priority);
      if (properties !== undefined) writer.writeLengthPrefixed(properties);
      writer.writeLengthPrefixed(payload);

      prior = { groupId, objectId };
      priorObject = { subgroupId, priority };
      return writer.toBytes();
    },

    endOfRange(status, location) {
      if (prior !== undefined) {
        const step =
          location.group === prior.groupId
            ? location.object - prior.objectId
            : groupOrder === 'ascending'
              ? location.group - prior.groupId
              : prior.groupId - location.group;

        if (step <= 0) {
          throw new MoqtProtocolError(
            `End of Range {${location.group}, ${location.object}} does not follow {${prior.groupId}, ${prior.objectId}}`
          );
        }
      }

      const writer = new ByteWriter(24);

      writer.writeVarint(FETCH_END_OF_RANGE_WIRE[status]);
      writer.writeVarint(location.group);
      writer.writeVarint(location.object);
      prior = { groupId: location.group, objectId: location.object };
      return writer.toBytes();
    },
  };
}
