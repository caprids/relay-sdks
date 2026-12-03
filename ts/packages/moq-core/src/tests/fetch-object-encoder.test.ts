/** The fetch stream encoder (§11.4.1) against its decoder: whatever it writes, `readFetchEntries` reads back. */
import { describe, expect, it } from 'vitest';

import { StreamReader } from '../protocol/bytes.js';
import type { GroupOrder, KeyValuePair } from '../protocol/control-messages.js';
import { MoqtProtocolError } from '../protocol/errors.js';
import {
  createFetchObjectEncoder,
  type FetchEndOfRangeStatus,
  type FetchObjectInput,
  type FetchStreamEntry,
  readFetchEntries,
} from '../protocol/object-stream.js';

type Step =
  | ({ kind?: 'object' } & Partial<FetchObjectInput> & Pick<FetchObjectInput, 'groupId' | 'objectId'>)
  | { kind: 'end-of-range'; status: FetchEndOfRangeStatus; groupId: number; objectId: number };

function payloadFor(groupId: number, objectId: number): Uint8Array {
  return new Uint8Array([groupId, objectId, 0xaa]);
}

/** Encode `steps`, concatenate the output, and decode it. */
async function roundTrip(groupOrder: GroupOrder, steps: Step[]): Promise<FetchStreamEntry[]> {
  const encoder = createFetchObjectEncoder(groupOrder);
  const chunks = steps.map((step) =>
    step.kind === 'end-of-range'
      ? encoder.endOfRange(step.status, { group: step.groupId, object: step.objectId })
      : encoder.object({
          priority: 128,
          payload: payloadFor(step.groupId, step.objectId),
          ...step,
        })
  );
  const bytes = new Uint8Array(chunks.reduce((length, chunk) => length + chunk.length, 0));
  let offset = 0;

  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.length;
  }

  const reader = new StreamReader(
    new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(bytes);
        controller.close();
      },
    })
  );
  const entries: FetchStreamEntry[] = [];

  for await (const entry of readFetchEntries(reader, groupOrder)) entries.push(entry);

  return entries;
}

/** The entry a decoded object should be, for a step with the encoder's defaults filled in. */
function expected(step: Step): FetchStreamEntry {
  if (step.kind === 'end-of-range') {
    return { kind: 'end-of-range', status: step.status, groupId: step.groupId, objectId: step.objectId };
  }

  return {
    kind: 'object',
    groupId: step.groupId,
    objectId: step.objectId,
    subgroupId: step.subgroupId ?? 0,
    priority: step.priority ?? 128,
    properties: [...(step.properties ?? [])],
    payload: step.payload ?? payloadFor(step.groupId, step.objectId),
  };
}

describe('createFetchObjectEncoder', () => {
  const ascending: Step[] = [
    { groupId: 3, objectId: 0 },
    { groupId: 3, objectId: 1 },
    { groupId: 3, objectId: 2 },
    { groupId: 4, objectId: 0 },
    { groupId: 4, objectId: 1 },
    { groupId: 7, objectId: 5 },
  ];

  it('round-trips ascending groups, with a first object that carries both IDs in full', async () => {
    expect(await roundTrip('ascending', ascending)).toEqual(ascending.map(expected));
  });

  it('round-trips descending groups', async () => {
    const steps: Step[] = [
      { groupId: 7, objectId: 5 },
      { groupId: 7, objectId: 6 },
      { groupId: 4, objectId: 0 },
      { groupId: 4, objectId: 1 },
      { groupId: 3, objectId: 0 },
      { groupId: 0, objectId: 0 },
    ];

    expect(await roundTrip('descending', steps)).toEqual(steps.map(expected));
  });

  it('round-trips gaps within a group and across groups', async () => {
    const steps: Step[] = [
      { groupId: 1, objectId: 2 },
      { groupId: 1, objectId: 3 },
      { groupId: 1, objectId: 9 },
      { groupId: 1, objectId: 10 },
      { groupId: 5, objectId: 0 },
      { groupId: 5, objectId: 4 },
      { groupId: 9, objectId: 3 },
    ];

    expect(await roundTrip('ascending', steps)).toEqual(steps.map(expected));
  });

  it('round-trips a gap across groups in descending order', async () => {
    const steps: Step[] = [
      { groupId: 9, objectId: 3 },
      { groupId: 9, objectId: 7 },
      { groupId: 5, objectId: 0 },
      { groupId: 1, objectId: 2 },
      { groupId: 1, objectId: 3 },
    ];

    expect(await roundTrip('descending', steps)).toEqual(steps.map(expected));
  });

  it.each(['ascending', 'descending'] as const)(
    'round-trips an End of Range in the middle, followed by objects in %s order',
    async (order) => {
      const step = order === 'ascending' ? 1 : -1;
      const group = (n: number) => 4 + n * step;
      const steps: Step[] = [
        { groupId: group(0), objectId: 0 },
        { groupId: group(0), objectId: 1 },
        { kind: 'end-of-range', status: 'unknown', groupId: group(1), objectId: 5 },
        { groupId: group(2), objectId: 0 },
        { groupId: group(2), objectId: 1 },
        { kind: 'end-of-range', status: 'non-existent', groupId: group(2), objectId: 6 },
        { groupId: group(3), objectId: 0 },
        { kind: 'end-of-range', status: 'timed-out', groupId: group(3), objectId: 4 },
      ];

      expect(await roundTrip(order, steps)).toEqual(steps.map(expected));
    }
  );

  it('round-trips an End of Range as the only entry, and as the last after objects of the same group', async () => {
    const only: Step[] = [{ kind: 'end-of-range', status: 'unknown', groupId: 6, objectId: 0 }];
    const tail: Step[] = [
      { groupId: 2, objectId: 0 },
      { kind: 'end-of-range', status: 'unknown', groupId: 2, objectId: 8 },
    ];

    expect(await roundTrip('ascending', only)).toEqual(only.map(expected));
    expect(await roundTrip('ascending', tail)).toEqual(tail.map(expected));
  });

  it('keeps an object after an End of Range in its own group inheriting from the marker', async () => {
    const steps: Step[] = [
      { groupId: 2, objectId: 0 },
      { kind: 'end-of-range', status: 'non-existent', groupId: 2, objectId: 3 },
      { groupId: 2, objectId: 4 },
      { groupId: 2, objectId: 9 },
    ];

    expect(await roundTrip('ascending', steps)).toEqual(steps.map(expected));
  });

  it('round-trips properties present on some objects and absent on others', async () => {
    const properties: KeyValuePair[] = [
      { type: 2, value: 17 },
      { type: 5, value: new Uint8Array([1, 2, 3]) },
    ];
    const steps: Step[] = [
      { groupId: 0, objectId: 0, properties },
      { groupId: 0, objectId: 1 },
      { groupId: 0, objectId: 2, properties: [] },
      { groupId: 1, objectId: 0, properties: [{ type: 4, value: 300 }] },
      { groupId: 1, objectId: 1, properties },
    ];

    expect(await roundTrip('ascending', steps)).toEqual(steps.map(expected));
  });

  it('round-trips priority changes, inheriting the prior priority where it is unchanged', async () => {
    const steps: Step[] = [
      { groupId: 0, objectId: 0, priority: 10 },
      { groupId: 0, objectId: 1, priority: 10 },
      { groupId: 0, objectId: 2, priority: 200 },
      { groupId: 1, objectId: 0, priority: 200 },
      { groupId: 1, objectId: 1, priority: 0 },
      { kind: 'end-of-range', status: 'unknown', groupId: 2, objectId: 0 },
      { groupId: 3, objectId: 0, priority: 0 },
      { groupId: 3, objectId: 1, priority: 255 },
    ];
    const entries = await roundTrip('ascending', steps);

    expect(entries).toEqual(steps.map(expected));
    expect(entries.flatMap((entry) => (entry.kind === 'object' ? [entry.priority] : []))).toEqual([
      10, 10, 200, 200, 0, 0, 255,
    ]);
  });

  it('omits the priority byte when it is unchanged', () => {
    const encoder = createFetchObjectEncoder();
    const first = encoder.object({ groupId: 0, objectId: 0, priority: 9, payload: new Uint8Array([1]) });
    const same = encoder.object({ groupId: 0, objectId: 1, priority: 9, payload: new Uint8Array([1]) });
    const changed = encoder.object({ groupId: 0, objectId: 2, priority: 8, payload: new Uint8Array([1]) });

    expect(same.length).toBeLessThan(first.length);
    expect(changed.length).toBeGreaterThan(same.length);
  });

  it('round-trips subgroup IDs, and empty and large payloads', async () => {
    const steps: Step[] = [
      { groupId: 0, objectId: 0, subgroupId: 0 },
      { groupId: 0, objectId: 1, subgroupId: 0, payload: new Uint8Array(0) },
      { groupId: 0, objectId: 2, subgroupId: 1 },
      { groupId: 0, objectId: 3, subgroupId: 1 },
      { groupId: 0, objectId: 4, subgroupId: 2 },
      { groupId: 0, objectId: 5, subgroupId: 40, payload: new Uint8Array(70_000).fill(7) },
      { groupId: 1, objectId: 0, subgroupId: 0 },
    ];

    expect(await roundTrip('ascending', steps)).toEqual(steps.map(expected));
  });

  describe('order', () => {
    const object = (groupId: number, objectId: number) => ({
      groupId,
      objectId,
      priority: 1,
      payload: new Uint8Array(0),
    });

    it('throws for a group that goes backwards in ascending order', () => {
      const encoder = createFetchObjectEncoder('ascending');

      encoder.object(object(4, 0));
      expect(() => encoder.object(object(3, 0))).toThrow(MoqtProtocolError);
    });

    it('throws for a group that goes forwards in descending order', () => {
      const encoder = createFetchObjectEncoder('descending');

      encoder.object(object(4, 0));
      expect(() => encoder.object(object(5, 0))).toThrow(MoqtProtocolError);
    });

    it('throws for an Object ID that does not increase within a group', () => {
      const encoder = createFetchObjectEncoder();

      encoder.object(object(2, 3));
      expect(() => encoder.object(object(2, 3))).toThrow(MoqtProtocolError);
      expect(() => encoder.object(object(2, 1))).toThrow(MoqtProtocolError);
    });

    it('throws for an End of Range that does not follow the prior entry', () => {
      const encoder = createFetchObjectEncoder();

      encoder.object(object(2, 3));
      expect(() => encoder.endOfRange('unknown', { group: 2, object: 3 })).toThrow(MoqtProtocolError);
      expect(() => encoder.endOfRange('unknown', { group: 1, object: 9 })).toThrow(MoqtProtocolError);
    });

    it('throws for an object that does not follow an End of Range', () => {
      const encoder = createFetchObjectEncoder();

      encoder.endOfRange('unknown', { group: 2, object: 5 });
      expect(() => encoder.object(object(2, 5))).toThrow(MoqtProtocolError);
      expect(() => encoder.object(object(1, 0))).toThrow(MoqtProtocolError);
    });

    it('throws for a priority outside a byte', () => {
      const encoder = createFetchObjectEncoder();

      expect(() => encoder.object({ ...object(0, 0), priority: 256 })).toThrow(MoqtProtocolError);
      expect(() => encoder.object({ ...object(0, 0), priority: -1 })).toThrow(MoqtProtocolError);
    });
  });
});
