/**
 * A supervised publisher's documents and groups name the generation they go out on (spec/media-layer.md, "Browser
 * broadcasts" → "Generations"): a catalog built per relay subscription names that subscription's generation however
 * far a rotation has got, and a frame outcome says which generation's namespace its group went out on.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { connectRelaySubscriber, connectSupervisedPublisher, type RelayTransportFactory } from '../src/index.js';
import { createCatalogService, createFrameWriter } from '../src/media.js';
import type { ConnectRelayPublisherOptions } from '../src/publish.js';
import { superviseRelayPublisher } from '../src/supervised-publisher.js';
import { createRelayHub } from './helpers/relay-hub.js';
import { type FakePublisher, fakePublisher, until } from './helpers/supervision-fakes.js';

const fast = { initialDelayMs: 0, maxDelayMs: 0 };
const cleanup: (() => unknown)[] = [];
afterEach(async () => {
  for (const close of cleanup.splice(0)) await close();
});

/** A catalog stand-in that names the namespace it was built for. */
const named = (namespace: readonly string[]) => new TextEncoder().encode(JSON.stringify(namespace));
const read = (bytes: Uint8Array) => JSON.parse(new TextDecoder().decode(bytes)) as string[];
const key = (n: number) => ({ payload: Uint8Array.of(0x65, n), key: true });

describe('a supervised publisher’s documents across a rotation', () => {
  async function start() {
    const connections: FakePublisher[] = [];
    const publisher = await superviseRelayPublisher(
      async (connection: ConnectRelayPublisherOptions) => {
        const fake = fakePublisher([...connection.namespace]);
        connections.push(fake);
        return fake;
      },
      { url: 'https://relay.example.com/moq', namespace: ['room', 'alice'], reconnect: fast },
    );
    cleanup.push(() => publisher.close());
    return { publisher, connections };
  }

  it('gives each generation’s subscriptions a catalog naming that generation, while the old one still serves', async () => {
    const { publisher, connections } = await start();
    const catalog = createCatalogService(publisher.registerTrack({ track: 'catalog' }), named);
    const video = publisher.registerTrack({ track: 'video' });
    const stop = new AbortController();
    const serving = catalog.serve({ signal: stop.signal });
    cleanup.push(() => {
      stop.abort();
      return serving.catch(() => {});
    });
    const [first] = connections;
    first!.tracks.get('catalog')!.setDemand(true);
    first!.tracks.get('video')!.setDemand(true);
    await until(() => first!.tracks.get('catalog')!.writes.length === 1, 'the first generation’s catalog');

    publisher.rotate();
    await until(() => connections[1]?.tracks.has('catalog') === true, 'the next generation registered the catalog');
    const next = connections[1]!;
    // The relay subscribes to the next generation's catalog while the video track still serves the old one.
    next.tracks.get('catalog')!.setDemand(true);
    await until(() => next.tracks.get('catalog')!.writes.length === 1, 'the next generation’s catalog');
    expect(video.hasDemand).toBe(true);
    expect(first!.closeCalls).toBe(0);

    expect(first!.tracks.get('catalog')!.writes.map(read)).toEqual([first!.namespace]);
    expect(next.tracks.get('catalog')!.writes.map(read)).toEqual([next.namespace]);
    expect(next.namespace).not.toEqual(first!.namespace);
  });

  it('names the generation a frame’s group went out on, and only for a frame that opened one', async () => {
    const { publisher, connections } = await start();
    const writer = createFrameWriter(publisher.registerTrack({ track: 'video' }));
    connections[0]!.tracks.get('video')!.setDemand(true);
    await until(() => connections[0]!.tracks.get('video')!.writer.hasDemand, 'demand on the first generation');
    const opened = await writer.write(key(1));
    const appended = await writer.write({ payload: Uint8Array.of(0x41, 2), key: false });
    expect(opened).toMatchObject({ kind: 'sent', groupId: opened.groupId, namespace: connections[0]!.namespace });
    expect(appended.kind).toBe('sent');
    expect(appended.namespace).toBeUndefined();

    publisher.rotate();
    await until(() => connections[1]?.tracks.has('video') === true, 'the next generation registered the track');
    connections[1]!.tracks.get('video')!.setDemand(true);
    await until(() => connections[1]!.tracks.get('video')!.writer.hasDemand, 'demand on the next generation');
    // The track moves at its next operation, since the next generation has demand.
    const moved = await writer.write(key(3));
    expect(moved).toMatchObject({ kind: 'sent', namespace: connections[1]!.namespace });
  });
});

describe('a supervised publisher’s catalog through the in-memory relay', () => {
  it('sends each generation the catalog naming it across a rotation, and frame outcomes follow', async () => {
    const relay = createRelayHub();
    cleanup.push(() => relay.destroy());
    const createTransport: RelayTransportFactory = (url, protocols) => relay.connectPublisher(url, protocols);
    const generations: string[][] = [];
    const publisher = await connectSupervisedPublisher({
      url: 'https://relay.example.com/moq',
      namespace: ['room', 'alice'],
      createTransport,
      reconnect: fast,
      onGeneration: ({ namespace }) => generations.push(namespace),
    });
    cleanup.push(() => publisher.close());
    const catalog = createCatalogService(publisher.registerTrack({ track: 'catalog' }), named);
    const stop = new AbortController();
    const serving = catalog.serve({ signal: stop.signal });
    cleanup.push(() => {
      stop.abort();
      return serving.catch(() => {});
    });
    const video = publisher.registerTrack({ track: 'video' });
    const frames = createFrameWriter(video);

    const viewer = await connectRelaySubscriber({
      url: 'https://relay.example.com/moq',
      createTransport: relay.connectSubscriber as never,
    });
    cleanup.push(() => viewer.close());
    // The hub routes by track name, so one viewer subscription sees what every generation's connection sends.
    const catalogs: string[][] = [];
    const subscription = viewer.subscribe(
      { namespace: ['room', 'alice'], track: 'catalog' },
      { onObject: (object) => catalogs.push(read(object.payload)) },
    );
    await subscription.subscribed;
    viewer.subscribe({ namespace: ['room', 'alice'], track: 'video' }, {});
    await vi.waitFor(() => expect(catalogs).toEqual([generations[0]]));
    await vi.waitFor(() => expect(video.hasDemand).toBe(true));
    expect((await frames.write(key(1))).namespace).toEqual(generations[0]);

    publisher.rotate();
    await vi.waitFor(() => expect(generations).toHaveLength(2));
    expect(generations[1]).not.toEqual(generations[0]);
    // The next generation's connection gets its own relay subscription, and its own catalog.
    await vi.waitFor(() => expect(catalogs).toEqual([generations[0], generations[1]]));
    await vi.waitFor(async () => expect((await frames.write(key(2))).namespace).toEqual(generations[1]));
    expect(publisher.generation?.namespace).toEqual(generations[1]);
  });
});
