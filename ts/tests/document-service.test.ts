import { afterEach, describe, expect, it, vi } from 'vitest';
import { RelayError } from '../src/errors.js';
import { createCatalogService, createDocumentService } from '../src/media.js';
import { settle, slotTrack } from './helpers/slot-track.js';

const bytes = (...values: number[]) => Uint8Array.from(values);
const sent = (track: ReturnType<typeof slotTrack>) =>
  track.groups.filter((group) => group.finished).map((group) => Array.from(group.objects[0]?.bytes ?? []));

afterEach(() => {
  vi.useRealTimers();
});

describe('catalog service', () => {
  it('sends on the current relay subscription and again on every replacement, not before demand', async () => {
    const track = slotTrack({ demand: false });
    const catalog = createCatalogService(track.writer, bytes(1, 2));
    const stop = new AbortController();
    const serving = catalog.serve({ signal: stop.signal });
    await settle();
    expect(sent(track)).toEqual([]);
    track.demand(true);
    await settle();
    track.demand(true);
    await settle();
    expect(sent(track)).toEqual([
      [1, 2],
      [1, 2],
    ]);
    expect(catalog.sends).toBe(2);
    stop.abort(new Error('done'));
    await expect(serving).rejects.toThrow('done');
  });

  it('copies the document, so later changes to the caller’s bytes do not leak in', async () => {
    const document = bytes(7);
    const track = slotTrack();
    const catalog = createCatalogService(track.writer, document);
    document[0] = 9;
    const stop = new AbortController();
    const serving = catalog.serve({ signal: stop.signal });
    await settle();
    expect(sent(track)).toEqual([[7]]);
    stop.abort();
    await serving.catch(() => {});
  });

  it('retries a failed write after the delay while demand remains, and stops retrying when it goes', async () => {
    vi.useFakeTimers();
    const track = slotTrack();
    const catalog = createCatalogService(track.writer, bytes(1), { retryDelayMs: 500 });
    track.failNextWrite(new Error('reset'));
    const stop = new AbortController();
    const serving = catalog.serve({ signal: stop.signal });
    await settle();
    expect(catalog.failures).toBe(1);
    expect(sent(track)).toEqual([]);
    await vi.advanceTimersByTimeAsync(500);
    expect(sent(track)).toEqual([[1]]);

    track.demand(true);
    track.failNextWrite(new Error('reset'));
    await settle();
    expect(catalog.failures).toBe(2);
    track.demand(false);
    await vi.advanceTimersByTimeAsync(500);
    expect(catalog.sends).toBe(1);
    stop.abort();
    await serving.catch(() => {});
  });

  it('resolves when the track ends quietly and rejects with the failure that ended it under a write', async () => {
    const quiet = slotTrack({ demand: false });
    const quietServing = createCatalogService(quiet.writer, bytes(1)).serve();
    quiet.writer.close();
    await expect(quietServing).resolves.toBeUndefined();

    const track = slotTrack();
    track.stall();
    const serving = createCatalogService(track.writer, bytes(1)).serve();
    await settle();
    track.disconnect(new RelayError('CLOSED', 'Connection closed', 'connection'));
    await expect(serving).rejects.toMatchObject({ code: 'CLOSED' });
  });

  it('stops at once when the track ends during a retry pause', async () => {
    vi.useFakeTimers();
    const track = slotTrack();
    const catalog = createCatalogService(track.writer, bytes(1), { retryDelayMs: 3_600_000 });
    track.failNextWrite(new Error('reset'));
    let settled = false;
    const serving = catalog.serve().finally(() => {
      settled = true;
    });
    await settle();
    expect(catalog.failures).toBe(1);
    track.writer.close();
    await vi.advanceTimersByTimeAsync(0);
    expect(settled).toBe(true);
    await expect(serving).resolves.toBeUndefined();
  });

  it('refuses a bad document or delay before touching the track', () => {
    const track = slotTrack();
    expect(() => createCatalogService(track.writer, 'catalog' as never)).toThrow(TypeError);
    expect(() => createCatalogService(track.writer, bytes(1), { retryDelayMs: -1 })).toThrow(RangeError);
    expect(() => createCatalogService(track.writer, bytes(1), { retryDelayMs: Number.NaN })).toThrow(TypeError);
  });
});

describe('document service', () => {
  it('sends nothing before the first document, then the latest on demand and on every update', async () => {
    const track = slotTrack();
    const service = createDocumentService(track.writer);
    const stop = new AbortController();
    const serving = service.serve({ signal: stop.signal });
    await settle();
    expect(sent(track)).toEqual([]);
    service.update(bytes(1));
    await settle();
    service.update(bytes(2));
    await settle();
    expect(sent(track)).toEqual([[1], [2]]);
    expect(Array.from(service.document ?? [])).toEqual([2]);
    track.demand(true);
    await settle();
    expect(sent(track)).toEqual([[1], [2], [2]]);
    stop.abort();
    await serving.catch(() => {});
  });

  it('only replaces the document without demand, and sends an update made during a write after it', async () => {
    const track = slotTrack({ demand: false });
    const service = createDocumentService(track.writer, bytes(1));
    const stop = new AbortController();
    const serving = service.serve({ signal: stop.signal });
    service.update(bytes(2));
    await settle();
    expect(sent(track)).toEqual([]);
    track.stall();
    track.demand(true);
    await settle();
    service.update(bytes(3));
    track.release();
    await settle();
    expect(sent(track)).toEqual([[2], [3]]);
    stop.abort();
    await serving.catch(() => {});
  });

  it('retries with the latest document', async () => {
    vi.useFakeTimers();
    const track = slotTrack();
    const service = createDocumentService(track.writer, bytes(1), { retryDelayMs: 100 });
    track.failNextWrite(new Error('reset'));
    const stop = new AbortController();
    const serving = service.serve({ signal: stop.signal });
    await settle();
    service.update(bytes(2));
    await vi.advanceTimersByTimeAsync(100);
    expect(sent(track)).toEqual([[2]]);
    expect(service.failures).toBe(1);
    stop.abort();
    await serving.catch(() => {});
  });
});

describe('a document built per relay subscription', () => {
  const named = (namespace: readonly string[]) => new TextEncoder().encode(namespace.join('/'));
  const text = (track: ReturnType<typeof slotTrack>) =>
    track.groups.filter((group) => group.finished).map((group) => new TextDecoder().decode(group.objects[0]?.bytes));

  it('builds each subscription’s document from the namespace its group goes out on', async () => {
    const track = slotTrack({ demand: false });
    const seen: (readonly string[])[] = [];
    const catalog = createCatalogService(track.writer, (namespace) => {
      seen.push(namespace);
      return named(namespace);
    });
    const stop = new AbortController();
    const serving = catalog.serve({ signal: stop.signal });
    await settle();
    expect(seen).toEqual([]);
    track.demand(true);
    await settle();
    track.demand(true);
    await settle();
    expect(text(track)).toEqual(['test', 'test']);
    expect(seen).toEqual([['test'], ['test']]);
    expect(track.groups.every((group) => group.objects.length === 1)).toBe(true);
    expect(catalog.sends).toBe(2);
    stop.abort();
    await serving.catch(() => {});
  });

  it('takes a builder or bytes in update, and reports no document while the latest is a builder', async () => {
    const track = slotTrack();
    const service = createDocumentService(track.writer, (namespace) => named(['built', ...namespace]));
    expect(service.document).toBeUndefined();
    const stop = new AbortController();
    const serving = service.serve({ signal: stop.signal });
    await settle();
    service.update(bytes(0x41));
    await settle();
    expect(Array.from(service.document ?? [])).toEqual([0x41]);
    service.update((namespace) => named(['again', ...namespace]));
    await settle();
    expect(service.document).toBeUndefined();
    expect(text(track)).toEqual(['built/test', 'A', 'again/test']);
    stop.abort();
    await serving.catch(() => {});
  });

  it('ends serve with a builder’s throw or a result that is not bytes, resetting the group it opened', async () => {
    const failure = new Error('cannot build');
    const throwing = slotTrack();
    await expect(
      createCatalogService(throwing.writer, () => {
        throw failure;
      }).serve(),
    ).rejects.toBe(failure);
    expect(throwing.groups.map((group) => group.aborted)).toEqual([true]);
    expect(throwing.writer.closed).toBe(false);

    const relayFailure = new RelayError('RECONNECTING', 'not a transport failure', 'connection');
    const relayThrowing = slotTrack();
    const relayBuilt = createCatalogService(
      relayThrowing.writer,
      () => {
        throw relayFailure;
      },
      { retryDelayMs: 0 },
    );
    await expect(relayBuilt.serve()).rejects.toBe(relayFailure);
    expect(relayBuilt.failures).toBe(0);
    expect(relayThrowing.groups).toHaveLength(1);

    const wrong = slotTrack();
    await expect(createCatalogService(wrong.writer, () => 'catalog' as never).serve()).rejects.toThrow(TypeError);
    expect(wrong.groups.map((group) => group.aborted)).toEqual([true]);
  });

  it('retries a failed write with the builder, building again', async () => {
    vi.useFakeTimers();
    const track = slotTrack();
    let builds = 0;
    const catalog = createCatalogService(
      track.writer,
      (namespace) => {
        builds++;
        return named(namespace);
      },
      { retryDelayMs: 100 },
    );
    track.failNextWrite(new Error('reset'));
    const stop = new AbortController();
    const serving = catalog.serve({ signal: stop.signal });
    await settle();
    expect(catalog.failures).toBe(1);
    await vi.advanceTimersByTimeAsync(100);
    expect(text(track)).toEqual(['test']);
    expect(builds).toBe(2);
    stop.abort();
    await serving.catch(() => {});
  });
});
