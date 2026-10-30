/**
 * Serving a stored track's objects on a fetch stream: a FETCH response (§3.2, §9.11) or a fill (§3.4).
 *
 * A stored track is one whose objects the publisher already holds, such as a recording on disk, and reads back on
 * request through a {@link StoredObjectSource}. The publish session answers its FETCHes and fills from that reader;
 * this module holds what both share: resolving the requested range against Largest Object with the fetch rules of
 * §9.20.9, finding the End Location FETCH_OK reports, and writing the objects in group order and Object ID order.
 *
 * Gaps follow §3.2.2. Object IDs the reader leaves out of a group are objects that do not exist, the draft's unmarked
 * gap. A group the reader answers `undefined` for has unknown status. A run of unknown groups that reaches the end of
 * the range is marked with an End of Unknown Range at the End Location; one followed by more objects cannot be marked
 * exactly, since its last Location is unknown, so the stream is reset with UNKNOWN_OBJECT_STATUS once everything
 * before it is written, which the draft offers as the alternative. A reader that rejects, or answers objects outside
 * the request, also resets the stream with UNKNOWN_OBJECT_STATUS: the publisher cannot determine the next Object.
 */
import type { GroupOrder, KeyValuePair, Location, LocationFilter } from './control-messages.js';
import { compareLocations } from './control-messages.js';
import { createFetchObjectEncoder } from './object-stream.js';

/** One stored object, as a {@link StoredObjectSource} reads it back. */
export interface StoredObject {
  /** Object ID within its group. */
  objectId: number;
  /** Object payload, sent as it is. */
  payload: Uint8Array;
  /** Object Properties (LOC frame metadata, for one), sent as they are. */
  properties?: readonly KeyValuePair[];
}

/** What {@link StoredObjectSource.readObjects} is asked for: part of one group. */
export interface StoredObjectRequest {
  /** Group ID. */
  group: number;
  /** First Object ID wanted. */
  startObject: number;
  /** Last Object ID wanted, inclusive; `undefined` through the end of the group. */
  endObject: number | undefined;
  /** Aborted once the answer is no longer wanted: the requester cancelled, or the session or track ended. */
  signal: AbortSignal;
}

/**
 * Where a stored track's objects come from. The session reads one group at a time, in the order it sends them, and
 * never asks again for a group it has read for the same request.
 */
export interface StoredObjectSource {
  /**
   * Whether the track's Largest Object is its last object: FETCH_OK then reports End Of Track for a range that reaches
   * it, and each subscription gets an End of Track object right after it.
   */
  endOfTrack: boolean;
  /**
   * Read the objects of `request.group` from `startObject` through `endObject`, in increasing Object ID order. An Object
   * ID left out is an object that does not exist; an empty array means none in the range exists. `undefined` means the
   * group's status is unknown (it was not recorded, say). A rejection, or an object outside the request or out of order,
   * fails the request: the fetch stream is reset with UNKNOWN_OBJECT_STATUS, or a FETCH not yet answered gets
   * REQUEST_ERROR.
   */
  readObjects(request: StoredObjectRequest): Promise<readonly StoredObject[] | undefined>;
}

/** A fetch range resolved against Largest Object: the first Location and the end, inclusive. */
export interface StoredRange {
  /** First Location in the range. */
  start: Location;
  /** Last group in the range. */
  endGroup: number;
  /** Last Object ID in `endGroup`, inclusive; `undefined` covers the whole group. */
  endObject: number | undefined;
}

/**
 * Resolve a Location filter with the fetch rules of §9.20.9 and §3.2: no filter is `{0, 0}` through Largest Object, an
 * open end stops at Largest Object, a relative start counts back from the Next Group, and an end past Largest Object is
 * cut there. `undefined` when the range is invalid (§3.2: nothing published, or Start past Largest Object) or empty
 * (an end before the start).
 */
export function resolveStoredRange(filter: LocationFilter, largest: Location | undefined): StoredRange | undefined {
  if (largest === undefined) return undefined;

  let start: Location;
  let endGroup = largest.group;
  let endObject: number | undefined = largest.object;

  switch (filter.type) {
    case 'none':
      start = { group: 0, object: 0 };
      break;
    case 'next-object':
      start = { group: largest.group, object: largest.object + 1 };
      break;
    case 'relative-group':
      start = { group: Math.max(0, largest.group + 1 - filter.groupsBeforeNext), object: 0 };
      break;
    case 'absolute': {
      start = { group: filter.start.group, object: filter.start.object };

      if (filter.endGroupDelta !== undefined) {
        const group = filter.start.group + filter.endGroupDelta;

        if (group < largest.group) {
          endGroup = group;
          endObject = filter.endObject;
        } else if (group === largest.group && filter.endObject !== undefined) {
          endObject = Math.min(filter.endObject, largest.object);
        }
      }

      break;
    }
  }

  if (compareLocations(start, largest) > 0) return undefined;
  if (endObject !== undefined && compareLocations({ group: endGroup, object: endObject }, start) < 0) return undefined;

  return { start, endGroup, endObject };
}

/** The reader failed, or answered objects outside its request: the publisher cannot determine the next Object. */
export class StoredObjectReadError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'StoredObjectReadError';
  }
}

/** A run of unknown groups is followed by objects, which the stream cannot mark exactly (see the module doc). */
export class StoredObjectsUnknownError extends Error {
  constructor(group: number) {
    super(`stored group ${group} has unknown status`);
    this.name = 'StoredObjectsUnknownError';
  }
}

/** A range ready to serve: its End Location, and the end group when finding that Location meant reading it. */
export interface PlannedRange extends StoredRange {
  /** The inclusive End Location FETCH_OK reports, never before the start. */
  endLocation: Location;
  /** The end group's read, when the End Location needed it (a whole end group); served from here, not read twice. */
  endGroupRead?: { objects: readonly StoredObject[] | undefined };
}

/**
 * Read one group and check the answer: objects inside the request, Object IDs increasing. Rejects with
 * {@link StoredObjectReadError} for anything else.
 */
async function readGroup(
  source: StoredObjectSource,
  group: number,
  startObject: number,
  endObject: number | undefined,
  signal: AbortSignal
): Promise<readonly StoredObject[] | undefined> {
  let objects: readonly StoredObject[] | undefined;

  try {
    objects = await source.readObjects({ group, startObject, endObject, signal });
  } catch (error) {
    throw new StoredObjectReadError(`reading stored group ${group} failed`, { cause: error });
  }

  if (objects === undefined) return undefined;
  if (!Array.isArray(objects)) throw new StoredObjectReadError(`stored group ${group} read did not return an array`);

  let prior: number | undefined;

  for (const object of objects) {
    const id = object?.objectId;

    if (
      !Number.isSafeInteger(id) ||
      id < startObject ||
      (endObject !== undefined && id > endObject) ||
      (prior !== undefined && id <= prior) ||
      !(object.payload instanceof Uint8Array)
    ) {
      throw new StoredObjectReadError(`stored group ${group} read returned an object outside its request or order`);
    }

    prior = id;
  }

  return objects;
}

/**
 * Find the range's End Location (§9.12): its end where that is a Location, otherwise the last object of the whole end
 * group, which means reading that group first. An end group with no objects, or of unknown status, ends the range at
 * its first Location, and never before the start.
 */
export async function planStoredRange(
  source: StoredObjectSource,
  range: StoredRange,
  signal: AbortSignal
): Promise<PlannedRange> {
  if (range.endObject !== undefined) {
    return { ...range, endLocation: { group: range.endGroup, object: range.endObject } };
  }

  const startObject = range.endGroup === range.start.group ? range.start.object : 0;
  const objects = await readGroup(source, range.endGroup, startObject, undefined, signal);
  const last = objects?.at(-1)?.objectId ?? 0;

  return {
    ...range,
    endLocation: { group: range.endGroup, object: Math.max(last, startObject) },
    endGroupRead: { objects },
  };
}

/** What {@link writeStoredRange} needs besides the range. */
export interface WriteStoredRangeOptions {
  /** Order the stream delivers groups in. */
  groupOrder: GroupOrder;
  /** Publisher Priority every object carries. */
  priority: number;
  /** Aborted when the request is cancelled; stops reading and writing. */
  signal: AbortSignal;
  /** Write bytes to the fetch stream (after its FETCH_HEADER). */
  write(bytes: Uint8Array): Promise<void>;
  /** Called with each group the reader answered, before its objects are written. */
  onGroupRead?(info: { group: number; objects: number | undefined }): void;
}

/**
 * Write every object of a planned range in group order, then its End of Unknown Range when the range ends in groups of
 * unknown status. Rejects with {@link StoredObjectReadError} or {@link StoredObjectsUnknownError} when the stream must
 * be reset with UNKNOWN_OBJECT_STATUS, and with the write's own error when the stream fails. Stops quietly once
 * `signal` aborts.
 */
export async function writeStoredRange(
  source: StoredObjectSource,
  range: PlannedRange,
  options: WriteStoredRangeOptions
): Promise<void> {
  const { start, endLocation, groupOrder, signal } = {
    ...range,
    ...options,
  };
  const encoder = createFetchObjectEncoder(groupOrder);
  const first = groupOrder === 'ascending' ? start.group : endLocation.group;
  const step = groupOrder === 'ascending' ? 1 : -1;
  const count = endLocation.group - start.group + 1;
  let unknownFrom: number | undefined;

  for (let index = 0; index < count; index += 1) {
    if (signal.aborted) return;

    const group = first + index * step;
    const startObject = group === start.group ? start.object : 0;
    const endObject = group === endLocation.group ? endLocation.object : undefined;
    const objects =
      group === endLocation.group && range.endGroupRead
        ? range.endGroupRead.objects
        : await readGroup(source, group, startObject, endObject, signal);

    if (signal.aborted) return;

    options.onGroupRead?.({ group, objects: objects?.length });

    if (objects === undefined) {
      // In descending order the last Location of a run is never known in advance: the stream ends at the start
      // group's unbounded tail (§3.2.2).
      if (groupOrder === 'descending') throw new StoredObjectsUnknownError(group);

      unknownFrom ??= group;
      continue;
    }

    // A known group with objects after an unknown run: the run cannot be marked exactly.
    if (unknownFrom !== undefined && objects.length > 0) throw new StoredObjectsUnknownError(unknownFrom);

    for (const object of objects) {
      // Bound by the End Location even where a whole-group read answered more (it cannot: the plan read it).
      if (group === endLocation.group && object.objectId > endLocation.object) break;

      await options.write(
        encoder.object({
          groupId: group,
          objectId: object.objectId,
          priority: options.priority,
          ...(object.properties ? { properties: object.properties } : {}),
          payload: object.payload,
        })
      );

      if (signal.aborted) return;
    }
  }

  if (unknownFrom !== undefined) await options.write(encoder.endOfRange('unknown', endLocation));
}
