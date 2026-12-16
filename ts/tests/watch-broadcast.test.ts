/**
 * `watchBroadcast` over the in-memory relay hub: a real publisher serves a catalog and LOC video and audio, a real
 * supervised subscriber wants them, and the watcher plays them with fake WebCodecs decoders and fake Web Audio.
 */
import {
  buildMsfCatalog,
  buildMsfEndCatalog,
  CATALOG_TRACK,
  locProperties,
  locTrackProperties,
  type MediaTrackInfo,
} from '@caprid/moq-media';
import {
  connectRelayPublisher,
  connectSupervisedSubscriber,
  type MoqtTransport,
  type PublishingRootsHandlers,
  type PublishingRootsOptions,
  type RelayPublisher,
  type RelayTrackWriter,
  type SupervisedSubscriber,
  type WantHandlers,
  type WantOptions,
} from '@caprid/relay';
import {
  createDocumentService,
  createFrameWriter,
  type DocumentService,
  mediaTrackProperties,
} from '@caprid/relay/media';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { type BroadcastEvent, type BroadcastSubscriber, watchBroadcast } from '../packages/relay-browser/src/index.js';
import { FakeContext, FakeWorkletNode, OPUS_PACKETS, stubAudioGlobals } from './helpers/fake-audio.js';
import { createRelayHub, type RelayHub } from './helpers/relay-hub.js';

const NAMESPACE = ['room', 'ada'];
const URL = 'https://relay.example.com/moq';
const fast = { initialDelayMs: 0, maxDelayMs: 0 };
const AVCC = new Uint8Array([1, 0x42, 0xe0, 0x1f, 0xff, 0xe1, 0, 0]);
const FRAME_MS = 33;
const KEYFRAME_EVERY = 10;

class FakeFrame {
  readonly timestamp: number;
  readonly displayWidth: number;
  readonly displayHeight: number;
  constructor(timestamp: number, width: number, height: number) {
    this.timestamp = timestamp;
    this.displayWidth = width;
    this.displayHeight = height;
  }
  close() {}
}

/** A decoder that outputs each chunk it decodes as a frame of its configured size, and fails on request. */
class FakeDecoder {
  static instances: FakeDecoder[] = [];
  /** The next decode fails with this, as a real decoder's error callback reports it. */
  static failNext: DOMException | undefined;
  state = 'unconfigured';
  config: VideoDecoderConfig | undefined;
  readonly configs: VideoDecoderConfig[] = [];
  readonly init: VideoDecoderInit;
  decodeQueueSize = 0;
  constructor(init: VideoDecoderInit) {
    this.init = init;
    FakeDecoder.instances.push(this);
  }
  configure(config: VideoDecoderConfig) {
    this.config = config;
    this.configs.push(config);
    this.state = 'configured';
  }
  decode(chunk: { timestamp: number }) {
    const failure = FakeDecoder.failNext;
    if (failure) {
      FakeDecoder.failNext = undefined;
      queueMicrotask(() => {
        this.state = 'closed';
        this.init.error(failure);
      });
      return;
    }
    const { codedWidth = 0, codedHeight = 0 } = this.config ?? {};
    queueMicrotask(() => {
      if (this.state !== 'closed') {
        this.init.output(new FakeFrame(chunk.timestamp, codedWidth, codedHeight) as unknown as VideoFrame);
      }
    });
  }
  flush() {
    return Promise.resolve();
  }
  reset() {
    this.state = 'unconfigured';
  }
  close() {
    this.state = 'closed';
  }
}

/** An `AudioContext` stand-in that starts suspended, as one created without a user gesture does. */
class GestureContext extends FakeContext {
  state: AudioContextState = 'suspended';
  readonly #listeners = new Set<() => void>();
  addEventListener(_type: 'statechange', listener: () => void) {
    this.#listeners.add(listener);
  }
  removeEventListener(_type: 'statechange', listener: () => void) {
    this.#listeners.delete(listener);
  }
  async resume() {
    this.state = 'running';
    for (const listener of this.#listeners) listener();
  }
}

const cleanup: (() => unknown)[] = [];

beforeEach(() => {
  stubAudioGlobals();
  FakeDecoder.instances.length = 0;
  FakeDecoder.failNext = undefined;
  vi.stubGlobal('VideoDecoder', FakeDecoder);
  vi.stubGlobal(
    'EncodedVideoChunk',
    class {
      constructor(init: object) {
        Object.assign(this, init);
      }
    },
  );
});
afterEach(async () => {
  for (const close of cleanup.splice(0).reverse()) await close();
  vi.unstubAllGlobals();
});

interface PublishedTrack {
  readonly info: MediaTrackInfo;
  readonly writer: RelayTrackWriter;
  readonly frames: ReturnType<typeof createFrameWriter>;
}

/** A broadcast published by hand: a catalog the test can replace, and video renditions and audio it paces itself. */
async function publish(hub: RelayHub, media: MediaTrackInfo[], { keyframeEvery = KEYFRAME_EVERY } = {}) {
  const publisher: RelayPublisher = await connectRelayPublisher({
    url: URL,
    namespace: NAMESPACE,
    createTransport: hub.connectPublisher,
  });
  const controller = new AbortController();
  cleanup.push(() => {
    controller.abort();
    publisher.close();
  });
  const catalogTrack = publisher.registerTrack({ track: CATALOG_TRACK });
  const catalog: DocumentService = createDocumentService(catalogTrack);
  catalog.serve({ signal: controller.signal }).catch(() => {});
  const tracks = new Map<string, PublishedTrack>();
  const register = (info: MediaTrackInfo) => {
    const name = info.name ?? info.role;
    const writer = publisher.registerTrack({
      track: name,
      trackProperties: [
        ...locTrackProperties(),
        ...(info.role === 'video'
          ? mediaTrackProperties('video', { keyframeIntervalUs: keyframeEvery * FRAME_MS * 1000 })
          : mediaTrackProperties('audio')),
      ],
    });
    const frames = createFrameWriter(writer, info.role === 'audio' ? { grouping: 'frame' } : {});
    tracks.set(name, { info, writer, frames });
  };
  for (const info of media) register(info);
  const setCatalog = (list: MediaTrackInfo[]) => {
    for (const info of list) if (!tracks.has(info.name ?? info.role)) register(info);
    catalog.update(buildMsfCatalog({ namespace: NAMESPACE, media: list }));
  };
  setCatalog(media);
  // Live pacing: every track that has demand gets a frame each tick, stamped with the wall clock.
  let index = 0;
  let paused = false;
  // A backlog: while holding, each tick's frames queue up; afterwards one tick's frames go out per tick, so they keep
  // arriving as late as the hold was long, as from a relay that buffered them.
  let holding = false;
  const backlog: (() => void)[] = [];
  const pump = setInterval(() => {
    if (paused) return;
    const timestampUs = Date.now() * 1000;
    const key = index % keyframeEvery === 0;
    const at = index;
    const send = () => {
      for (const [, track] of tracks) {
        if (!track.writer.hasDemand) continue;
        const audio = track.info.role === 'audio';
        const payload = audio ? (OPUS_PACKETS[at % OPUS_PACKETS.length] as Uint8Array) : new Uint8Array([at & 255]);
        track.frames
          .write({ payload, key: audio || key, properties: locProperties(timestampUs), timestampUs })
          .catch(() => {});
      }
    };
    index++;
    if (holding || backlog.length > 0) backlog.push(send);
    if (!holding) backlog.shift()?.();
    if (backlog.length === 0) send();
  }, FRAME_MS);
  cleanup.push(() => clearInterval(pump));
  return {
    publisher,
    tracks,
    setCatalog,
    end: () => catalog.update(buildMsfEndCatalog()),
    pause: (value: boolean) => {
      paused = value;
    },
    /** Holds frames back, then sends them in order at the live pace: they stay as far behind as the hold lasted. */
    hold: (value: boolean) => {
      holding = value;
    },
    /** Drops the backlog: the next frames are live again. */
    dropBacklog: () => {
      backlog.length = 0;
    },
  };
}

/** A supervised subscriber on the hub whose connections the test can drop. */
async function subscribe(hub: RelayHub) {
  const open = new Set<MoqtTransport>();
  const subscriber = await connectSupervisedSubscriber({
    url: URL,
    reconnect: fast,
    createTransport: (url, protocols) => {
      const connection = hub.connectSubscriber(url, protocols);
      open.add(connection.transport);
      return connection;
    },
  });
  cleanup.push(() => subscriber.close());
  return {
    subscriber,
    dropConnection() {
      for (const transport of open) transport.close({ closeCode: 0, reason: 'dropped' });
      open.clear();
    },
  };
}

const video = (name: string, width: number, height: number): MediaTrackInfo => ({
  role: 'video',
  name,
  codec: 'avc1.42E01F',
  width,
  height,
  framerate: 30,
  bitrate: width * height,
  initData: AVCC,
  altGroup: 1,
});
const audio: MediaTrackInfo = { role: 'audio', name: 'audio', channelConfig: '1' };
const TWO_RENDITIONS = [video('video-360p', 640, 360), video('video-180p', 320, 180), audio];

function watch(subscriber: BroadcastSubscriber, options: Parameters<typeof watchBroadcast>[2] = {}) {
  const events: BroadcastEvent[] = [];
  const shown: { timestamp: number; width: number }[] = [];
  const watcher = watchBroadcast(subscriber, NAMESPACE, {
    generations: false,
    render: (frame) => shown.push({ timestamp: frame.timestamp, width: frame.displayWidth }),
    onEvent: (event) => events.push(event),
    ...options,
  });
  cleanup.push(() => watcher.close());
  return { watcher, events, shown };
}

const ofType = <T extends BroadcastEvent['type']>(events: BroadcastEvent[], type: T) =>
  events.filter((event): event is Extract<BroadcastEvent, { type: T }> => event.type === type);

const feedStates = (events: BroadcastEvent[]) => ofType(events, 'feed-state').map(({ state }) => state);

const waitFor = (check: () => void, timeout = 3_000) => vi.waitFor(check, { timeout, interval: 10 });

describe('watchBroadcast over the relay hub', () => {
  let hub: RelayHub;
  beforeEach(() => {
    hub = createRelayHub();
    cleanup.push(() => hub.destroy());
  });

  it('lists the catalog as one main feed, plays its first rendition, and reports the first frame and its size', async () => {
    await publish(hub, TWO_RENDITIONS);
    const { subscriber } = await subscribe(hub);
    const { watcher, events, shown } = watch(subscriber);
    expect(watcher.state).toBe('loading');
    await waitFor(() => expect(shown.length).toBeGreaterThan(3));
    expect(watcher.state).toBe('ready');
    expect(watcher.feeds.map((feed) => feed.name)).toEqual(['main']);
    const main = watcher.feed('main');
    expect(main?.renditions.map(({ name, width, height }) => [name, width, height])).toEqual([
      ['video-360p', 640, 360],
      ['video-180p', 320, 180],
    ]);
    expect(main?.hasAudio).toBe(true);
    expect(main?.active).toBe('video-360p');
    expect(main?.state).toBe('playing');
    expect(shown.every(({ width }) => width === 640)).toBe(true);
    expect(FakeDecoder.instances[0]?.configs[0]).toMatchObject({ codec: 'avc1.42E01F', codedWidth: 640 });
    expect(ofType(events, 'state').map(({ state }) => state)).toEqual(['ready']);
    expect(feedStates(events)).toEqual(['loading', 'playing']);
    expect(ofType(events, 'first-frame')).toHaveLength(1);
    expect(ofType(events, 'frame-size')).toEqual([{ type: 'frame-size', feed: 'main', width: 640, height: 360 }]);
    expect(ofType(events, 'active')).toEqual([{ type: 'active', feed: 'main', rendition: 'video-360p' }]);
    // No audio options: the audio track is not wanted.
    expect(hub.subscribes).not.toContain('audio');
    expect(main?.positionUs).toBeGreaterThanOrEqual(0);
    expect(watcher.stats.feeds['main']?.video?.shown).toBeGreaterThan(0);
  });

  it('switches renditions make-before-break at a keyframe, and keeps the selection across a catalog update', async () => {
    const broadcast = await publish(hub, TWO_RENDITIONS);
    const { subscriber } = await subscribe(hub);
    const { watcher, events, shown } = watch(subscriber);
    await waitFor(() => expect(shown.length).toBeGreaterThan(2));
    const main = watcher.feed('main');
    main?.select('video-180p');
    expect(main?.selected).toBe('video-180p');
    // The current rendition plays until the new one's keyframe.
    expect(main?.active).toBe('video-360p');
    await waitFor(() => expect(main?.active).toBe('video-180p'));
    const switchedAt = shown.length;
    await waitFor(() => expect(shown.length).toBeGreaterThan(switchedAt + 2));
    expect(shown.slice(switchedAt).every(({ width }) => width === 320)).toBe(true);
    // One decoder plays on: the new rendition is a reconfiguration at its keyframe, not a new player.
    expect(FakeDecoder.instances.at(-1)?.configs.at(-1)).toMatchObject({ codedWidth: 320 });
    expect(ofType(events, 'active').map(({ rendition }) => rendition)).toEqual(['video-360p', 'video-180p']);
    expect(ofType(events, 'frame-size').map(({ width }) => width)).toEqual([640, 320]);

    // A catalog update that adds a rendition lists it and keeps playing the one selected.
    broadcast.setCatalog([...TWO_RENDITIONS, video('video-720p', 1280, 720)]);
    await waitFor(() => expect(ofType(events, 'renditions')).toHaveLength(1));
    expect(main?.renditions.map(({ name }) => name)).toEqual(['video-360p', 'video-180p', 'video-720p']);
    expect(main?.active).toBe('video-180p');
    expect(() => main?.select('video-1080p')).toThrow(RangeError);
  });

  it('follows a replaced rendition and reconfigures when a catalog update changes its decoding', async () => {
    const broadcast = await publish(hub, [video('video', 640, 360)]);
    const { subscriber } = await subscribe(hub);
    const { watcher, shown } = watch(subscriber);
    await waitFor(() => expect(shown.length).toBeGreaterThan(2));
    const main = watcher.feed('main');
    // Same track, new size: the decoder takes the new config at the next keyframe.
    broadcast.setCatalog([video('video', 320, 180)]);
    await waitFor(() => expect(shown.at(-1)?.width).toBe(320));
    // The track moves to its next revision: the watcher follows it.
    broadcast.setCatalog([video('video-2', 640, 360)]);
    await waitFor(() => expect(main?.active).toBe('video-2'));
    await waitFor(() => expect(shown.at(-1)?.width).toBe(640));
    expect(main?.renditions.map(({ name }) => name)).toEqual(['video-2']);
  });

  it('resets the player at a restart and plays the new subscription', async () => {
    await publish(hub, TWO_RENDITIONS);
    const { subscriber, dropConnection } = await subscribe(hub);
    const { watcher, shown } = watch(subscriber);
    await waitFor(() => expect(shown.length).toBeGreaterThan(2));
    const resets = watcher.stats.feeds['main']?.video?.decoderResets ?? 0;
    dropConnection();
    const before = shown.length;
    await waitFor(() => expect(shown.length).toBeGreaterThan(before + 3));
    expect(watcher.stats.feeds['main']?.video?.decoderResets).toBeGreaterThan(resets);
    expect(watcher.feed('main')?.state).toBe('playing');
    expect(watcher.state).toBe('ready');
  });

  it('plays on through a move of the connection', async () => {
    await publish(hub, TWO_RENDITIONS);
    const { subscriber } = await subscribe(hub);
    const { watcher, events, shown } = watch(subscriber);
    await waitFor(() => expect(shown.length).toBeGreaterThan(2));
    subscriber.rotate();
    const before = shown.length;
    await waitFor(() => expect(shown.length).toBeGreaterThan(before + 5));
    expect(watcher.feed('main')?.state).toBe('playing');
    expect(ofType(events, 'error')).toEqual([]);
  });

  it('reports a recoverable decoder failure and plays on, and stops the feed on a fatal one', async () => {
    await publish(hub, TWO_RENDITIONS);
    const { subscriber } = await subscribe(hub);
    const { watcher, events, shown } = watch(subscriber);
    await waitFor(() => expect(shown.length).toBeGreaterThan(2));
    FakeDecoder.failNext = new DOMException('corrupt', 'EncodingError');
    await waitFor(() => expect(ofType(events, 'error')).toHaveLength(1));
    expect(ofType(events, 'error')[0]).toMatchObject({ feed: 'main', kind: 'decode', fatal: false });
    const before = shown.length;
    await waitFor(() => expect(shown.length).toBeGreaterThan(before + 2));

    FakeDecoder.failNext = new DOMException('no such codec', 'NotSupportedError');
    await waitFor(() => expect(watcher.feed('main')?.state).toBe('errored'));
    expect(ofType(events, 'error')[1]).toMatchObject({ feed: 'main', kind: 'unsupported', fatal: true });
    // The feed's tracks are released; the broadcast and its catalog stay.
    expect(watcher.state).toBe('ready');
    expect(watcher.feed('main')?.active).toBeUndefined();
    // play() retries.
    watcher.feed('main')?.play({ render: () => {} });
    await waitFor(() => expect(watcher.feed('main')?.state).toBe('playing'));
  });

  it('treats a decoder that fails before its first frame as fatal', async () => {
    await publish(hub, TWO_RENDITIONS);
    const { subscriber } = await subscribe(hub);
    FakeDecoder.failNext = new DOMException('broken', 'EncodingError');
    const { watcher, events } = watch(subscriber);
    await waitFor(() => expect(watcher.feed('main')?.state).toBe('errored'));
    expect(ofType(events, 'error')).toMatchObject([{ kind: 'decode', fatal: true }]);
  });

  it('ends at the end catalog, releasing every key it holds', async () => {
    const broadcast = await publish(hub, TWO_RENDITIONS);
    const { subscriber } = await subscribe(hub);
    const unwant = vi.spyOn(subscriber, 'unwant');
    const { watcher, events, shown } = watch(subscriber, { keyPrefix: 'player/' });
    await waitFor(() => expect(shown.length).toBeGreaterThan(2));
    broadcast.end();
    await waitFor(() => expect(watcher.state).toBe('ended'));
    expect(feedStates(events).at(-1)).toBe('ended');
    expect(ofType(events, 'state').map(({ state }) => state)).toEqual(['ready', 'ended']);
    expect(unwant.mock.calls.map(([key]) => key).sort()).toEqual(['player/catalog', 'player/main/video']);
    expect(() => watcher.feed('main')?.play({ render: () => {} })).toThrow(/ended/);
  });

  it('stalls when frames stop and recovers when they come back', async () => {
    const broadcast = await publish(hub, TWO_RENDITIONS);
    const { subscriber } = await subscribe(hub);
    const { watcher, events, shown } = watch(subscriber);
    await waitFor(() => expect(shown.length).toBeGreaterThan(2));
    broadcast.pause(true);
    await waitFor(() => expect(watcher.feed('main')?.state).toBe('stalled'));
    const position = watcher.feed('main')?.positionUs;
    await new Promise((resolve) => setTimeout(resolve, 100));
    // Position holds still while stalled.
    expect(watcher.feed('main')?.positionUs).toBe(position);
    broadcast.pause(false);
    await waitFor(() => expect(watcher.feed('main')?.state).toBe('playing'));
    expect(feedStates(events)).toEqual(['loading', 'playing', 'stalled', 'playing']);
    expect(watcher.stats.feeds['main']?.stalls).toBe(1);
  });

  /**
   * A subscriber view over the hub whose catch-ups model a relay's: the hub's backlog sits in the shared publisher, so
   * the view drops it as a relay drops what it queued for the late subscription.
   */
  const catchUpView = (subscriber: SupervisedSubscriber, broadcast: { dropBacklog(): void }) => {
    const catchUp = vi.fn((key: string) => {
      broadcast.dropBacklog();
      subscriber.catchUp(key);
    });
    const view: BroadcastSubscriber = {
      want: subscriber.want.bind(subscriber),
      unwant: (key) => subscriber.unwant(key),
      catchUp,
      closed: subscriber.closed,
    };
    return { view, catchUp };
  };

  // A one-second keyframe interval gives a 2 s target latency, against which the 1 s catch-up comes before a resync.
  it('catches up to the live edge when frames keep arriving too late, by default', async () => {
    const broadcast = await publish(hub, TWO_RENDITIONS, { keyframeEvery: 30 });
    const { subscriber } = await subscribe(hub);
    const { view, catchUp } = catchUpView(subscriber, broadcast);
    const { watcher, events, shown } = watch(view);
    await waitFor(() => expect(shown.length).toBeGreaterThan(2));
    // Held three seconds, then sent at the live pace: every frame is later than the target latency.
    broadcast.hold(true);
    await new Promise((resolve) => setTimeout(resolve, 3_000));
    broadcast.hold(false);
    await waitFor(() => expect(catchUp).toHaveBeenCalledWith(expect.stringMatching(/\/main\/video$/)), 3_000);
    const before = shown.length;
    await waitFor(() => expect(shown.length).toBeGreaterThan(before + 2));
    expect(ofType(events, 'error')).toEqual([]);
    expect(watcher.feed('main')?.state).toBe('playing');
  }, 15_000);

  // Keyframes 330 ms apart lower the target latency to 660 ms, below a fixed 1 s catch-up: there the clock would
  // re-anchor on the late frames first. The catch-up follows the target down to 330 ms and still comes first. The hub
  // keeps its backlog in the publisher, so the restart itself is the view's; what the watcher owns is the request.
  it('catches up with keyframes less than a second apart', async () => {
    const broadcast = await publish(hub, [video('video-360p', 640, 360)], { keyframeEvery: 10 });
    const { subscriber } = await subscribe(hub);
    const { view, catchUp } = catchUpView(subscriber, broadcast);
    const { events, shown } = watch(view);
    // Past a few keyframes, so the clock has the interval.
    await waitFor(() => expect(shown.length).toBeGreaterThan(30));
    broadcast.hold(true);
    await new Promise((resolve) => setTimeout(resolve, 1_500));
    broadcast.hold(false);
    await waitFor(() => expect(catchUp).toHaveBeenCalledWith(expect.stringMatching(/\/main\/video$/)), 3_000);
    expect(ofType(events, 'error')).toEqual([]);
  }, 15_000);

  it('keeps every frame and stays behind with catchUp: false', async () => {
    const broadcast = await publish(hub, TWO_RENDITIONS, { keyframeEvery: 30 });
    const { subscriber } = await subscribe(hub);
    const { view, catchUp } = catchUpView(subscriber, broadcast);
    const { watcher, events, shown } = watch(view, { catchUp: false });
    await waitFor(() => expect(shown.length).toBeGreaterThan(2));
    broadcast.hold(true);
    await new Promise((resolve) => setTimeout(resolve, 3_000));
    broadcast.hold(false);
    // The clock re-anchors on the late frames, and they play.
    const before = shown.length;
    await waitFor(() => expect(shown.length).toBeGreaterThan(before + 30), 6_000);
    expect(catchUp).not.toHaveBeenCalled();
    expect(watcher.stats.feeds['main']?.catchUps).toBe(0);
    expect(ofType(events, 'restart')).toEqual([]);
  }, 15_000);

  it('plays two feeds on one clock, and plays one on while the other is dropped', async () => {
    const screen: MediaTrackInfo = {
      role: 'video',
      name: 'screen-video',
      codec: 'avc1.42E01F',
      width: 1280,
      height: 720,
      initData: AVCC,
      label: 'screen',
      renderGroup: 2,
    };
    const broadcast = await publish(hub, TWO_RENDITIONS);
    const { subscriber } = await subscribe(hub);
    const screens: { timestamp: number; atMs: number }[] = [];
    const cameras: { timestamp: number; atMs: number }[] = [];
    const { watcher, events } = watch(subscriber, {
      render: (frame) => cameras.push({ timestamp: frame.timestamp, atMs: performance.now() }),
      onEvent: (event) => {
        events.push(event);
        if (event.type !== 'feeds') return;
        for (const feed of event.added) {
          if (feed.name === 'screen') {
            feed.play({ render: (frame) => screens.push({ timestamp: frame.timestamp, atMs: performance.now() }) });
          }
        }
      },
    });
    await waitFor(() => expect(cameras.length).toBeGreaterThan(2));
    watcher.feed('main')?.select('video-180p');
    broadcast.setCatalog([...TWO_RENDITIONS, screen]);
    await waitFor(() => expect(screens.length).toBeGreaterThan(15));
    expect(watcher.feed('screen')?.state).toBe('playing');
    expect(watcher.feed('main')?.active).toBe('video-180p');
    // The publisher stamps both tracks of a tick alike: each pair is shown at the same time.
    const pairs = screens.flatMap(({ timestamp, atMs }) => {
      const pair = cameras.find((frame) => frame.timestamp === timestamp);
      return pair ? [Math.abs(pair.atMs - atMs)] : [];
    });
    expect(pairs.length).toBeGreaterThan(10);
    expect(pairs.sort((a, b) => a - b)[Math.floor(pairs.length / 2)]).toBeLessThan(20);
    watcher.feed('main')?.pause();
    const paused = cameras.length;
    const before = screens.length;
    await waitFor(() => expect(screens.length).toBeGreaterThan(before + 5));
    expect(cameras.length).toBe(paused);
    broadcast.setCatalog(TWO_RENDITIONS);
    await waitFor(() => expect(watcher.feed('screen')).toBeUndefined());
    watcher.feed('main')?.play({ render: (frame) => cameras.push({ timestamp: frame.timestamp, atMs: 0 }) });
    await waitFor(() => expect(cameras.length).toBeGreaterThan(paused + 3));
    expect(ofType(events, 'error')).toEqual([]);
  });

  it('pauses by unwanting the media and keeping the catalog, and plays again at the live edge', async () => {
    const broadcast = await publish(hub, TWO_RENDITIONS);
    const { subscriber } = await subscribe(hub);
    const unwant = vi.spyOn(subscriber, 'unwant');
    const { watcher, events, shown } = watch(subscriber, { keyPrefix: 'player/' });
    await waitFor(() => expect(shown.length).toBeGreaterThan(2));
    const main = watcher.feed('main');
    main?.pause();
    expect(main?.state).toBe('idle');
    expect(main?.active).toBeUndefined();
    // The hub keeps pulling a track once demanded, as other viewers would: the watcher's own want is what goes.
    expect(unwant.mock.calls).toEqual([['player/main/video']]);
    const paused = shown.length;
    // The catalog is still followed while paused.
    broadcast.setCatalog([video('video-360p', 640, 360), audio]);
    await waitFor(() => expect(main?.renditions).toHaveLength(1));
    expect(shown.length).toBe(paused);
    const rendered: number[] = [];
    main?.play({ render: (frame) => rendered.push(frame.timestamp) });
    await waitFor(() => expect(rendered.length).toBeGreaterThan(2));
    expect(feedStates(events)).toEqual(['loading', 'playing', 'idle', 'loading', 'playing']);
    expect(ofType(events, 'first-frame')).toHaveLength(2);
  });

  it('holds audio back until the context runs, then plays it on the shared clock', async () => {
    await publish(hub, TWO_RENDITIONS);
    const { subscriber } = await subscribe(hub);
    const context = new GestureContext();
    const { watcher, events, shown } = watch(subscriber, { audio: { context: context as unknown as AudioContext } });
    await waitFor(() => expect(shown.length).toBeGreaterThan(2));
    const main = watcher.feed('main');
    expect(main?.waitingForGesture).toBe(true);
    expect(hub.subscribes).not.toContain('audio');
    expect(FakeWorkletNode.instances).toHaveLength(0);
    await context.resume();
    expect(main?.waitingForGesture).toBe(false);
    await waitFor(() => expect(main?.stats.audio?.decoded ?? 0).toBeGreaterThan(0));
    expect(hub.subscribes).toContain('audio');
    expect(context.destination.connect).not.toHaveBeenCalled();
    expect(ofType(events, 'waiting-for-gesture').map(({ waiting }) => waiting)).toEqual([true, false]);
    main!.gain = 0.5;
    expect(main?.gain).toBe(0.5);
    watcher.close();
    // The context stays the application's.
    expect(context.close).not.toHaveBeenCalled();
  });

  it('never closes or rotates a borrowed subscriber, and unwants only its own keys', async () => {
    await publish(hub, TWO_RENDITIONS);
    const { subscriber } = await subscribe(hub);
    const view: BroadcastSubscriber = {
      want: subscriber.want.bind(subscriber),
      unwant: vi.fn((key: string) => subscriber.unwant(key)),
      catchUp: (key) => subscriber.catchUp(key),
      closed: subscriber.closed,
    };
    subscriber.want('app/catalog', { namespace: NAMESPACE, track: CATALOG_TRACK });
    const { watcher, shown } = watch(view);
    await waitFor(() => expect(shown.length).toBeGreaterThan(0));
    watcher.close();
    expect(watcher.closed).toBe(true);
    const keys = (view.unwant as ReturnType<typeof vi.fn>).mock.calls.map(([key]) => key as string);
    expect(keys.length).toBeGreaterThan(0);
    expect(keys.every((key) => key.startsWith('watch-broadcast/'))).toBe(true);
    expect(subscriber.status).toBe('live');
  });

  it('errors when the subscriber stops for good', async () => {
    await publish(hub, TWO_RENDITIONS);
    const { subscriber } = await subscribe(hub);
    const { watcher, events, shown } = watch(subscriber);
    await waitFor(() => expect(shown.length).toBeGreaterThan(0));
    subscriber.close();
    await waitFor(() => expect(watcher.state).toBe('errored'));
    expect(ofType(events, 'error').at(-1)).toMatchObject({ feed: undefined, kind: 'connection', fatal: true });
    expect(watcher.feed('main')?.state).toBe('errored');
  });
});

describe('watchBroadcast without a relay', () => {
  function fakeSubscriber() {
    const wants = new Map<string, [string, WantOptions, WantHandlers | undefined]>();
    const unwant = vi.fn((key: string) => {
      wants.delete(key);
    });
    const log: string[] = [];
    const subscriber = {
      want: (key: string, options: WantOptions, handlers?: WantHandlers) => {
        log.push(`want ${key} ${options.track}`);
        wants.set(key, [key, options, handlers]);
      },
      unwant,
      catchUp: vi.fn(),
      closed: new Promise<{ error?: unknown }>(() => {}),
    } as unknown as BroadcastSubscriber;
    const deliver = (key: string, payload: Uint8Array) =>
      wants.get(key)?.[2]?.onObject?.({ status: 'normal', payload, groupId: 0, objectId: 0 } as never);
    return { subscriber, wants, deliver, unwant, log };
  }

  it('names feeds by their tracks and plays the first with video on the shorthand', () => {
    const fake = fakeSubscriber();
    const { watcher } = watch(fake.subscriber, { generations: true });
    const catalogKey = [...fake.wants.keys()].find((key) => key.endsWith('/catalog')) as string;
    expect(fake.wants.get(catalogKey)?.[1]).toMatchObject({ namespace: NAMESPACE, generations: true });
    fake.deliver(
      catalogKey,
      buildMsfCatalog({
        namespace: NAMESPACE,
        media: [
          { role: 'audio', name: 'screen-audio', renderGroup: 2 },
          { role: 'video', name: 'screen-video', codec: 'avc1.42E01F', initData: AVCC, renderGroup: 2 },
          { role: 'video', name: 'video', codec: 'avc1.42E01F', initData: AVCC, renderGroup: 1 },
          { role: 'audio', name: 'audio', renderGroup: 1 },
          { role: 'video', name: 'camera', codec: 'avc1.42E01F', initData: AVCC, renderGroup: 3 },
        ],
      }),
    );
    expect(watcher.feeds.map((feed) => [feed.name, feed.hasVideo, feed.hasAudio])).toEqual([
      ['screen', true, true],
      ['main', true, true],
      ['group-3', true, false],
    ]);
    // The first feed with video plays; a track served beside the catalog follows the root's generations.
    const videoKey = [...fake.wants.keys()].find((key) => key.endsWith('/screen/video')) as string;
    expect(fake.wants.get(videoKey)?.[1]).toMatchObject({
      namespace: NAMESPACE,
      track: 'screen-video',
      generations: true,
    });
    expect(watcher.feed('main')?.state).toBe('idle');
  });

  it('names feeds by the label their tracks share, before their names', () => {
    const fake = fakeSubscriber();
    const { watcher } = watch(fake.subscriber);
    const catalogKey = [...fake.wants.keys()][0] as string;
    const entry = (name: string, renderGroup: number, label?: string): MediaTrackInfo => ({
      role: 'video',
      name,
      codec: 'vp8',
      renderGroup,
      ...(label === undefined ? {} : { label }),
    });
    fake.deliver(
      catalogKey,
      buildMsfCatalog({
        namespace: NAMESPACE,
        media: [
          entry('one', 1, 'Overhead view'),
          { ...entry('screen-video', 2, ''), altGroup: 2 },
          // Labels of their own name no feed.
          { ...entry('doc-video-hd', 3, '1080p'), altGroup: 3 },
          { ...entry('doc-video-sd', 3, '480p'), altGroup: 3 },
          // A name already taken gets the render group, until it is free.
          entry('two', 4, 'Overhead view-5'),
          entry('three', 5, 'Overhead view'),
          // Alternates the viewer does not play count: the name does not depend on which comes first.
          { role: 'audio', name: 'talk-audio', renderGroup: 6, altGroup: 6, label: 'English' },
          { role: 'audio', name: 'talk-audio-2', renderGroup: 6, altGroup: 6, label: 'French' },
        ],
      }),
    );
    expect(watcher.feeds.map(({ name }) => name)).toEqual([
      'Overhead view',
      'screen',
      'doc',
      'Overhead view-5',
      'Overhead view-5-5',
      'talk',
    ]);
  });

  it('reports the feeds each update added and dropped, and gives one listed again a new object', () => {
    const fake = fakeSubscriber();
    const { watcher, events } = watch(fake.subscriber);
    const catalogKey = [...fake.wants.keys()][0] as string;
    const main = video('video', 640, 360);
    const screen = (name: string): MediaTrackInfo => ({
      role: 'video',
      name,
      codec: 'vp8',
      label: 'screen',
      renderGroup: 2,
    });
    let groupId = 0;
    const deliver = (media: MediaTrackInfo[]) => {
      const payload = buildMsfCatalog({ namespace: NAMESPACE, media });
      fake.wants
        .get(catalogKey)?.[2]
        ?.onObject?.({ status: 'normal', payload, groupId: groupId++, objectId: 0 } as never);
    };
    deliver([main]);
    deliver([main, screen('screen-video')]);
    const first = watcher.feed('screen');
    first?.play({ render: () => {} });
    expect(fake.log.at(-1)).toMatch(/\/screen\/video screen-video$/);
    deliver([main]);
    expect(first?.state).toBe('ended');
    expect([...fake.wants.keys()].some((key) => key.includes('/screen/'))).toBe(false);
    expect(() => first?.play({ render: () => {} })).toThrow(/ended/);
    deliver([main, screen('screen-video-2')]);
    const second = watcher.feed('screen');
    expect(second).not.toBe(first);
    expect(second?.state).toBe('idle');
    second?.play({ render: () => {} });
    expect(fake.log.at(-1)).toMatch(/\/screen\/video screen-video-2$/);
    // A removal this viewer never saw: the playing feed follows to the next revision.
    deliver([main, screen('screen-video-3')]);
    expect(watcher.feed('screen')).toBe(second);
    expect(fake.log.at(-1)).toMatch(/\/screen\/video screen-video-3$/);
    expect(
      ofType(events, 'feeds').map(({ added, removed }) => [
        added.map(({ name }) => name),
        removed.map(({ name }) => name),
      ]),
    ).toEqual([
      [['main'], []],
      [['screen'], []],
      [[], ['screen']],
      [['screen'], []],
    ]);
    expect(watcher.feed('main')?.state).toBe('loading');
  });

  it('keeps its wants when the catalog moves to a new generation of the root', () => {
    const fake = fakeSubscriber();
    watch(fake.subscriber, { generations: true });
    const catalogKey = [...fake.wants.keys()][0] as string;
    const handlers = () => fake.wants.get(catalogKey)?.[2] as WantHandlers;
    const servedOn = (generation: string) => {
      const at = [...NAMESPACE, generation];
      return buildMsfCatalog({ namespace: at, media: [video('video', 640, 360)] });
    };
    handlers().onSubscribed?.({} as never, { namespace: [...NAMESPACE, 'g1'], track: CATALOG_TRACK });
    fake.deliver(catalogKey, servedOn('g1'));
    handlers().onSwitched?.({
      from: { namespace: [...NAMESPACE, 'g1'], track: CATALOG_TRACK },
      to: { namespace: [...NAMESPACE, 'g2'], track: CATALOG_TRACK },
      subscribed: {} as never,
    });
    fake.deliver(catalogKey, servedOn('g2'));
    // The video want names the root and follows its generations itself: the new generation changes nothing.
    expect(fake.log.filter((line) => line.includes('/main/video'))).toHaveLength(1);
    expect(
      fake.wants.get([...fake.wants.keys()].find((key) => key.endsWith('/main/video')) as string)?.[1],
    ).toMatchObject({ namespace: NAMESPACE, generations: true });
  });

  it('plays the first audio alternate a decoder can be configured for', async () => {
    const fake = fakeSubscriber();
    const context = new GestureContext();
    await context.resume();
    const { watcher } = watch(fake.subscriber, { audio: { context: context as unknown as AudioContext } });
    const catalogKey = [...fake.wants.keys()][0] as string;
    fake.deliver(
      catalogKey,
      buildMsfCatalog({
        namespace: NAMESPACE,
        media: [
          video('video', 640, 360),
          { role: 'audio', name: 'audio-surround', channelConfig: '5.1', altGroup: 2 },
          { role: 'audio', name: 'audio', channelConfig: '2', altGroup: 2 },
        ],
      }),
    );
    expect(watcher.feed('main')?.hasAudio).toBe(true);
    expect(fake.log.filter((line) => line.includes('/main/audio'))).toEqual([
      expect.stringMatching(/\/main\/audio audio$/),
    ]);
  });

  it('creates nothing after the application closes the watcher from an event', () => {
    const fake = fakeSubscriber();
    let watcher: ReturnType<typeof watchBroadcast> | undefined;
    ({ watcher } = watch(fake.subscriber, {
      onEvent: (event) => {
        if (event.type === 'feed-state' && event.state === 'loading') watcher?.close();
      },
    }));
    const catalogKey = [...fake.wants.keys()][0] as string;
    fake.deliver(catalogKey, buildMsfCatalog({ namespace: NAMESPACE, media: [video('video', 640, 360)] }));
    expect(watcher.closed).toBe(true);
    expect(fake.wants.size).toBe(0);
    expect(fake.log.some((line) => line.includes('/main/video'))).toBe(false);
  });

  it('applies the gain a second play passes', async () => {
    const fake = fakeSubscriber();
    const context = new GestureContext();
    await context.resume();
    const audioOptions = { context: context as unknown as AudioContext };
    const { watcher } = watch(fake.subscriber, { audio: audioOptions });
    const catalogKey = [...fake.wants.keys()][0] as string;
    fake.deliver(catalogKey, buildMsfCatalog({ namespace: NAMESPACE, media: [video('video', 640, 360), audio] }));
    const main = watcher.feed('main');
    expect(() => main?.play({ audio: { ...audioOptions, gain: -1 } })).toThrow(RangeError);
    main?.play({ render: () => {}, audio: { ...audioOptions, gain: 0 } });
    expect(main?.gain).toBe(0);
  });

  it('reports each restart, and counts the catch-ups', () => {
    const fake = fakeSubscriber();
    const { watcher, events } = watch(fake.subscriber);
    const catalogKey = [...fake.wants.keys()][0] as string;
    fake.deliver(catalogKey, buildMsfCatalog({ namespace: NAMESPACE, media: [video('video', 640, 360)] }));
    const videoKey = [...fake.wants.keys()].find((key) => key.endsWith('/main/video')) as string;
    const handlers = fake.wants.get(videoKey)?.[2] as WantHandlers;
    handlers.onRestarted?.({ reason: 'catch-up', namespace: NAMESPACE });
    handlers.onRestarted?.({ reason: 'connection', namespace: NAMESPACE });
    expect(ofType(events, 'restart')).toEqual([
      { type: 'restart', feed: 'main', media: 'video', reason: 'catch-up' },
      { type: 'restart', feed: 'main', media: 'video', reason: 'connection' },
    ]);
    expect(watcher.feed('main')?.stats.catchUps).toBe(1);
  });

  it('fails the broadcast when the first catalog does not parse', () => {
    const fake = fakeSubscriber();
    const { watcher, events } = watch(fake.subscriber);
    const catalogKey = [...fake.wants.keys()][0] as string;
    fake.deliver(catalogKey, new TextEncoder().encode('{'));
    expect(watcher.state).toBe('errored');
    expect(ofType(events, 'error')).toMatchObject([{ kind: 'catalog', fatal: true }]);
    expect(fake.unwant).toHaveBeenCalledWith(catalogKey);
  });
});

describe('watchBroadcast while its root is gone', () => {
  beforeEach(() => {
    vi.useFakeTimers({
      toFake: ['performance', 'Date', 'setTimeout', 'clearTimeout', 'setInterval', 'clearInterval'],
    });
  });
  // Runs after the watchers close, which the top-level afterEach does.
  afterEach(() => {
    cleanup.unshift(() => vi.useRealTimers());
  });

  const CAMERA = video('video', 640, 360);
  const GENERATION = [...NAMESPACE, 'g1'];
  const NEXT_GENERATION = [...NAMESPACE, 'g2'];
  const END_AFTER_MS = 30_000;

  /** A watcher on a subscriber driven by hand: its wants, its view of the publishing roots, and its status. */
  function room(options: Parameters<typeof watchBroadcast>[2] = {}) {
    const wants = new Map<string, WantHandlers>();
    const closeRoots = vi.fn();
    let roots: PublishingRootsHandlers | undefined;
    let stop: (closed: { error?: unknown }) => void = () => {};
    const subscriber = {
      status: 'live' as SupervisedSubscriber['status'],
      want: (key: string, _options: WantOptions, handlers?: WantHandlers) => wants.set(key, handlers ?? {}),
      unwant: (key: string) => wants.delete(key),
      catchUp: vi.fn(),
      closed: new Promise<{ error?: unknown }>((resolve) => {
        stop = resolve;
      }),
      publishingRoots: vi.fn((_options: PublishingRootsOptions, handlers?: PublishingRootsHandlers) => {
        roots = handlers;
        return { loaded: true, present: new Map(), close: closeRoots };
      }),
    };
    const watched = watch(subscriber as unknown as BroadcastSubscriber, {
      generations: true,
      keyPrefix: '',
      ...options,
    });
    const ada = { id: 'ada', namespace: NAMESPACE };
    const bob = { id: 'bob', namespace: ['room', 'bob'] };
    const changed = (added: object[], removed: object[], present: { id: string }[]) =>
      roots?.onChanged?.({
        added,
        removed,
        present: new Map(present.map((root) => [root.id, root])),
        initial: false,
      } as never);
    let group = 0;
    const send = (key: string, payload: Uint8Array, timestampUs?: number) =>
      wants.get(key)?.onObject?.({
        status: 'normal',
        payload,
        groupId: group++,
        objectId: 0,
        ...(timestampUs === undefined ? {} : { properties: locProperties(timestampUs) }),
      } as never);
    return {
      ...watched,
      wants,
      subscriber,
      closeRoots,
      stop: (error: unknown) => stop({ error }),
      arrive: () => changed([ada], [], [ada]),
      leave: () => changed([], [ada], []),
      /** Another root comes and goes while this one is gone. */
      otherRoot: () => {
        changed([bob], [], [bob]);
        changed([], [bob], []);
      },
      loseRoots: () => roots?.onError?.(new Error('NOT_SUPPORTED')),
      catalog: (media = [CAMERA], at = GENERATION) => send('catalog', buildMsfCatalog({ namespace: at, media })),
      end: () => send('catalog', buildMsfEndCatalog()),
      /** Live keyframes, one every 40 ms. */
      async showVideo(ms: number, names = ['main']) {
        for (let at = 0; at < ms; at += 40) {
          for (const name of names) send(`${name}/video`, new Uint8Array([1]), Date.now() * 1000);
          await vi.advanceTimersByTimeAsync(40);
        }
      },
      hear: () => send('main/audio', OPUS_PACKETS[0] as Uint8Array, Date.now() * 1000),
    };
  }

  async function playing(options: Parameters<typeof watchBroadcast>[2] = {}) {
    const live = room(options);
    live.arrive();
    live.catalog();
    await live.showVideo(400);
    expect(live.watcher.feed('main')?.state).toBe('playing');
    return live;
  }

  const states = (events: BroadcastEvent[]) => ofType(events, 'state').map(({ state }) => state);

  it('stalls the playing feeds, keeps every want, and plays on when the root returns', async () => {
    const live = await playing();
    live.leave();
    await vi.advanceTimersByTimeAsync(20_000);
    expect(live.watcher.state).toBe('ready');
    expect(live.watcher.feed('main')?.state).toBe('stalled');
    expect([...live.wants.keys()]).toEqual(['catalog', 'main/video']);
    live.arrive();
    await live.showVideo(400);
    expect(live.watcher.feed('main')?.state).toBe('playing');
    await vi.advanceTimersByTimeAsync(2 * END_AFTER_MS);
    expect(live.watcher.state).toBe('ready');
    expect(states(live.events)).toEqual(['ready']);
    expect(feedStates(live.events)).toEqual(['loading', 'playing', 'stalled', 'playing', 'stalled']);
  });

  it('plays on under a new generation of the root', async () => {
    const live = await playing();
    live.leave();
    await vi.advanceTimersByTimeAsync(5_000);
    live.arrive();
    const restart = { reason: 'generation' as const, namespace: GENERATION };
    const video = live.wants.get('main/video');
    live.wants.get('catalog')?.onRestarted?.(restart);
    video?.onRestarted?.(restart);
    live.wants.get('catalog')?.onSubscribed?.({} as never, { namespace: NEXT_GENERATION, track: CATALOG_TRACK });
    video?.onSubscribed?.({} as never, { namespace: NEXT_GENERATION, track: 'video' });
    live.catalog([CAMERA], NEXT_GENERATION);
    await live.showVideo(400);
    expect(live.watcher.feed('main')?.state).toBe('playing');
    // The same want carried on.
    expect(live.wants.get('main/video')).toBe(video);
  });

  it('ends the broadcast once the root has been gone for 30 s', async () => {
    const live = await playing();
    live.leave();
    await vi.advanceTimersByTimeAsync(END_AFTER_MS - 1_000);
    expect(live.watcher.state).toBe('ready');
    await vi.advanceTimersByTimeAsync(1_500);
    expect(live.watcher.state).toBe('ended');
    expect(feedStates(live.events)).toEqual(['loading', 'playing', 'stalled', 'ended']);
    expect(live.wants.size).toBe(0);
    expect(live.closeRoots).toHaveBeenCalled();
    expect(vi.getTimerCount()).toBe(0);
  });

  it('gives each drop its own 30 s', async () => {
    const live = await playing();
    for (let drop = 0; drop < 3; drop++) {
      live.leave();
      await vi.advanceTimersByTimeAsync(20_000);
      live.arrive();
      await vi.advanceTimersByTimeAsync(5_000);
    }
    expect(live.watcher.state).toBe('ready');
    live.leave();
    live.otherRoot();
    await vi.advanceTimersByTimeAsync(END_AFTER_MS + 500);
    expect(live.watcher.state).toBe('ended');
  });

  it('keeps the feed stalled, and the broadcast ready, while a root that returned sends nothing', async () => {
    const live = await playing();
    live.leave();
    await vi.advanceTimersByTimeAsync(5_000);
    live.arrive();
    await vi.advanceTimersByTimeAsync(2 * END_AFTER_MS);
    expect(live.watcher.state).toBe('ready');
    expect(live.watcher.feed('main')?.state).toBe('stalled');
  });

  it('ends at once at an end catalog, before and during the wait', async () => {
    const before = await playing();
    before.end();
    expect(before.watcher.state).toBe('ended');
    before.leave();
    const during = await playing();
    during.leave();
    await vi.advanceTimersByTimeAsync(5_000);
    during.end();
    expect(during.watcher.state).toBe('ended');
    expect(vi.getTimerCount()).toBe(0);
  });

  it("does not count the subscriber's own outage, and waits 30 s more from when it is back", async () => {
    const live = await playing();
    live.leave();
    await vi.advanceTimersByTimeAsync(25_000);
    live.subscriber.status = 'reconnecting';
    await vi.advanceTimersByTimeAsync(60_000);
    expect(live.watcher.state).toBe('ready');
    live.subscriber.status = 'live';
    await vi.advanceTimersByTimeAsync(END_AFTER_MS - 1_000);
    expect(live.watcher.state).toBe('ready');
    await vi.advanceTimersByTimeAsync(1_500);
    expect(live.watcher.state).toBe('ended');
  });

  it('stops waiting at close, at a failure, and when the view of the roots is lost', async () => {
    const closed = await playing();
    closed.leave();
    closed.watcher.close();
    expect(vi.getTimerCount()).toBe(0);
    const failed = await playing();
    failed.leave();
    failed.stop(new Error('stopped'));
    await vi.advanceTimersByTimeAsync(0);
    expect(failed.watcher.state).toBe('errored');
    expect(vi.getTimerCount()).toBe(0);
    const blind = await playing();
    blind.leave();
    blind.loseRoots();
    await vi.advanceTimersByTimeAsync(2 * END_AFTER_MS);
    expect(blind.watcher.state).toBe('ready');
    expect(states(closed.events)).toEqual(['ready']);
    expect(states(failed.events)).toEqual(['ready', 'errored']);
  });

  it('leaves paused and unplayed feeds idle, and plays one that is asked to during the wait', async () => {
    const live = await playing();
    const main = live.watcher.feed('main');
    main?.pause();
    live.leave();
    await vi.advanceTimersByTimeAsync(5_000);
    expect(main?.state).toBe('idle');
    main?.play({ render: () => {} });
    await vi.advanceTimersByTimeAsync(5_000);
    expect(main?.state).toBe('loading');
    live.arrive();
    await live.showVideo(400);
    expect(main?.state).toBe('playing');

    const unplayed = room({ render: undefined as never });
    unplayed.arrive();
    unplayed.catalog();
    unplayed.leave();
    await vi.advanceTimersByTimeAsync(END_AFTER_MS + 500);
    expect(feedStates(unplayed.events)).toEqual(['ended']);
    expect(() => unplayed.watcher.feed('main')?.play({ render: () => {} })).toThrow(/ended/);
  });

  it('plays audio that arrived while the audio player loaded, though the root left meanwhile', async () => {
    const context = new GestureContext();
    await context.resume();
    const live = room({ render: undefined as never, audio: { context: context as unknown as AudioContext } });
    live.arrive();
    live.catalog([audio]);
    live.hear();
    live.leave();
    expect(live.watcher.feed('main')?.state).toBe('loading');
    await vi.waitFor(() => expect(live.watcher.feed('main')?.stats.audio).toBeDefined());
    expect(live.watcher.feed('main')?.state).toBe('playing');
  });

  it('stalls a feed that plays only audio while the root is gone, and not while it is merely silent', async () => {
    const context = new GestureContext();
    await context.resume();
    const live = room({ render: undefined as never, audio: { context: context as unknown as AudioContext } });
    live.arrive();
    live.catalog([audio]);
    await vi.waitFor(() => expect(live.watcher.feed('main')?.state).toBe('playing'));
    const main = live.watcher.feed('main');
    await vi.advanceTimersByTimeAsync(5_000);
    expect(main?.state).toBe('playing');
    // Gone for less than a stall, or with audio still arriving: it plays on.
    live.leave();
    await vi.advanceTimersByTimeAsync(800);
    live.hear();
    await vi.advanceTimersByTimeAsync(800);
    expect(main?.state).toBe('playing');
    await vi.advanceTimersByTimeAsync(5_000);
    expect(main?.state).toBe('stalled');
    expect(main?.stats.stalls).toBe(1);
    live.arrive();
    expect(main?.state).toBe('playing');
    live.leave();
    await vi.advanceTimersByTimeAsync(5_000);
    expect(main?.state).toBe('stalled');
    live.hear();
    expect(main?.state).toBe('playing');
    // Played again during a wait, it loads until the root is back.
    main?.pause();
    await vi.advanceTimersByTimeAsync(5_000);
    main?.play({ audio: { context: context as unknown as AudioContext } });
    await vi.advanceTimersByTimeAsync(2_000);
    expect(main?.state).toBe('loading');
    live.arrive();
    expect(main?.state).toBe('playing');
  });

  const SCREEN: MediaTrackInfo = { ...video('screen-video', 640, 360), altGroup: 2, renderGroup: 2 };
  const TAB = { role: 'audio', name: 'tab-audio', channelConfig: '1', renderGroup: 3 } as const;

  it('stalls every playing feed while the root is gone, and each plays on when it returns', async () => {
    const context = new GestureContext();
    await context.resume();
    const live = room();
    live.arrive();
    live.catalog([CAMERA, SCREEN, TAB]);
    const [screen, tab] = [live.watcher.feed('screen'), live.watcher.feed('tab')];
    screen?.play({ render: () => {} });
    tab?.play({ audio: { context: context as unknown as AudioContext } });
    await live.showVideo(400, ['main', 'screen']);
    await vi.waitFor(() => expect(tab?.state).toBe('playing'));
    const all = () => live.watcher.feeds.map(({ name, state }) => `${name} ${state}`);
    live.leave();
    await vi.advanceTimersByTimeAsync(5_000);
    expect(all()).toEqual(['main stalled', 'screen stalled', 'tab stalled']);
    live.arrive();
    // Silence is not a stall once the root is back, so the feed with audio alone plays at once. Video shows itself.
    expect(all()).toEqual(['main stalled', 'screen stalled', 'tab playing']);
    await live.showVideo(400, ['screen']);
    expect(all()).toEqual(['main stalled', 'screen playing', 'tab playing']);
    await live.showVideo(400, ['main', 'screen']);
    expect(all()).toEqual(['main playing', 'screen playing', 'tab playing']);
    expect(live.watcher.state).toBe('ready');
  });

  it('takes a catalog that adds and drops feeds while the root is gone', async () => {
    const context = new GestureContext();
    await context.resume();
    const live = room();
    live.arrive();
    live.catalog([CAMERA, SCREEN]);
    const screen = live.watcher.feed('screen');
    screen?.play({ render: () => {} });
    await live.showVideo(400, ['main', 'screen']);
    live.leave();
    await vi.advanceTimersByTimeAsync(5_000);
    live.catalog([CAMERA, TAB]);
    expect(screen?.state).toBe('ended');
    expect(live.wants.has('screen/video')).toBe(false);
    const tab = live.watcher.feed('tab');
    tab?.play({ audio: { context: context as unknown as AudioContext } });
    await vi.advanceTimersByTimeAsync(5_000);
    // Nothing has been heard of it, and the root is gone: it is not playing yet.
    expect(tab?.state).toBe('loading');
    expect(live.watcher.feed('main')?.state).toBe('stalled');
    live.arrive();
    await live.showVideo(400);
    expect([tab?.state, live.watcher.feed('main')?.state]).toEqual(['playing', 'playing']);
    // The catalog did not restart the wait, and the root's return ended it.
    await vi.advanceTimersByTimeAsync(2 * END_AFTER_MS);
    expect(live.watcher.state).toBe('ready');
  });

  it('counts the 30 s from when the root left, whatever catalogs arrive, and ends every feed', async () => {
    const live = room();
    live.arrive();
    live.catalog([CAMERA, SCREEN]);
    live.watcher.feed('screen')?.play({ render: () => {} });
    await live.showVideo(400, ['main', 'screen']);
    live.leave();
    await vi.advanceTimersByTimeAsync(20_000);
    live.catalog([CAMERA]);
    await vi.advanceTimersByTimeAsync(9_000);
    expect(live.watcher.state).toBe('ready');
    await vi.advanceTimersByTimeAsync(1_500);
    expect(live.watcher.state).toBe('ended');
    expect(live.watcher.feed('main')?.state).toBe('ended');
    expect(live.wants.size).toBe(0);
    expect(vi.getTimerCount()).toBe(0);
  });
});

describe("watchBroadcast's target latency", () => {
  beforeEach(() => {
    vi.useFakeTimers({
      toFake: ['performance', 'Date', 'setTimeout', 'clearTimeout', 'setInterval', 'clearInterval'],
    });
  });
  // Runs after the watchers close, which the top-level afterEach does.
  afterEach(() => {
    cleanup.unshift(() => vi.useRealTimers());
  });

  const STEP_MS = 20;
  const CAMERA = video('video', 640, 360);
  const OUTPUT_DELAY_US = { wired: 0, bluetooth: 200_000 };
  /** The jitter-buffer ceiling under each target, at a Bluetooth output delay: 500 - 200 - 40 ms, and the player's own. */
  const AUDIO_ONLY_CEILING = 0.26 * 48_000;
  const FULL_CEILING = 0.4 * 48_000;

  /**
   * A watcher on a hand-driven subscriber and audio worklet: each step delivers one 20 ms audio frame, as late as asked,
   * and the worklet reports what it plays.
   */
  async function room(
    media: MediaTrackInfo[],
    {
      options = {},
      play = {},
      output = 'wired',
      loading,
    }: {
      options?: Parameters<typeof watchBroadcast>[2];
      play?: { render?: (frame: VideoFrame) => void };
      output?: keyof typeof OUTPUT_DELAY_US;
      /** Runs while the audio player still loads. */
      loading?: (live: { setCatalog(list: MediaTrackInfo[]): void; deliverAudio(count: number): void }) => void;
    } = {},
  ) {
    const wants = new Map<string, WantHandlers>();
    const catchUp = vi.fn((_key: string) => {});
    const subscriber = {
      want: (key: string, _options: WantOptions, handlers?: WantHandlers) => wants.set(key, handlers ?? {}),
      unwant: (key: string) => wants.delete(key),
      catchUp,
      closed: new Promise<{ error?: unknown }>(() => {}),
    } as unknown as BroadcastSubscriber;
    const events: BroadcastEvent[] = [];
    const watcher = watchBroadcast(subscriber, NAMESPACE, {
      generations: false,
      keyPrefix: '',
      onEvent: (event) => events.push(event),
      ...options,
    });
    cleanup.push(() => watcher.close());
    let catalogs = 0;
    const setCatalog = (list: MediaTrackInfo[]) =>
      wants.get('catalog')?.onObject?.({
        status: 'normal',
        payload: buildMsfCatalog({ namespace: NAMESPACE, media: list }),
        groupId: catalogs++,
        objectId: 0,
      } as never);
    setCatalog(media);
    const context = new GestureContext();
    Object.assign(context, { outputLatency: OUTPUT_DELAY_US[output] / 1e6 });
    await context.resume();
    const feed = watcher.feed('main');
    if (!feed) throw new Error('No main feed');
    feed.play({ ...play, audio: { context: context as unknown as AudioContext } });
    const startMs = performance.now();
    let sent = 0;
    const nowUs = () => Math.round((performance.now() - startMs) * 1000) + 1_000_000;
    loading?.({
      setCatalog,
      deliverAudio: (count) => {
        for (let index = 0; index < count; index++) deliver('main/audio', sent++, 0, nowUs() + index * 20_000);
      },
    });
    await vi.waitFor(() => expect(FakeWorkletNode.instances).toHaveLength(1));
    const worklet = FakeWorkletNode.instances[0] as FakeWorkletNode;
    const posted = (type: string) =>
      worklet.port.postMessage.mock.calls.map(([command]) => command).filter((command) => command.type === type);

    /** What the worklet of one feed plays: the first's by default, `lateMs` behind the live position. */
    const report = (playing: boolean, bufferedMs = 60, node = 0, lateMs = 0) => {
      const frame = Math.round((performance.now() - startMs) * 48);
      FakeWorkletNode.instances[node]?.port.onmessage?.({
        data: {
          frame,
          rendered: frame,
          timestampUs: playing ? nowUs() - lateMs * 1000 : null,
          playing,
          playStarts: 1,
          heldUntilUs: null,
          dryAtUs: null,
          bufferedFrames: bufferedMs * 48,
          targetFrames: 60 * 48,
          underruns: 0,
          trimmedFrames: 0,
          concealedFrames: 0,
          cutFrames: 0,
          cutId: 0,
          droppedRecoveredFrames: 0,
          droppedSynthesizedFrames: 0,
          firstPlayFrame: 0,
        },
      });
    };
    function deliver(
      key: 'main/audio' | 'main/video' | 'tab/audio',
      groupId: number,
      objectId: number,
      timestampUs: number,
    ) {
      wants.get(key)?.onObject?.({
        status: 'normal',
        payload: key !== 'main/video' ? OPUS_PACKETS[groupId % OPUS_PACKETS.length] : new Uint8Array([1]),
        groupId,
        objectId,
        properties: locProperties(timestampUs),
      } as never);
    }
    /** Live audio for `ms`: each frame lands 60 ms and the output delay ahead of what is heard. */
    const playAudio = async (ms: number, bufferedMs?: number) => {
      for (let at = 0; at < ms; at += STEP_MS) {
        deliver('main/audio', sent++, 0, nowUs() + 60_000 + OUTPUT_DELAY_US[output]);
        report(true, bufferedMs);
        await vi.advanceTimersByTimeAsync(STEP_MS);
      }
    };
    /** Nothing for `lateMs`, then frames at the live pace that late. Returns how long until `done`, in ms. */
    const fallBehind = async (lateMs: number, done: () => boolean) => {
      for (let at = 0; at < lateMs; at += STEP_MS) {
        report(false);
        await vi.advanceTimersByTimeAsync(STEP_MS);
      }
      const from = performance.now();
      while (!done() && performance.now() - from < 4_000) {
        deliver('main/audio', sent++, 0, nowUs() - lateMs * 1000);
        report(false);
        await vi.advanceTimersByTimeAsync(STEP_MS);
      }
      return performance.now() - from;
    };
    /** Flushes, decoder resets and restarts: whatever would be heard as a cut. */
    const cuts = () => ({
      flushes: posted('flush').length,
      decoderResets: feed.stats.audio?.decoderResets,
      trimmedUs: feed.stats.audio?.trimmedUs,
      restarts: ofType(events, 'restart').length,
      worklets: FakeWorkletNode.instances.length,
    });
    /** The jitter-buffer ceiling in force: the last one posted, or the one the worklet was created with. */
    const ceiling = () => posted('ceiling').at(-1)?.maxTargetFrames;
    /** Every playback rate posted to one feed's worklet. */
    const rates = (node: number) =>
      (FakeWorkletNode.instances[node]?.port.postMessage.mock.calls ?? [])
        .map(([command]) => command)
        .filter(({ type }) => type === 'rate')
        .map(({ playbackRate }) => playbackRate);
    return {
      watcher,
      feed,
      events,
      wants,
      catchUp,
      setCatalog,
      deliver,
      nowUs,
      report,
      playAudio,
      fallBehind,
      cuts,
      ceiling,
      rates,
    };
  }

  const within = (ms: number, target: number) => {
    expect(ms).toBeGreaterThanOrEqual(target);
    expect(ms).toBeLessThanOrEqual(target + 3 * STEP_MS);
  };

  it.each([
    { name: 'audio-only', media: [audio], catchUpMs: 250, resyncMs: 500 },
    { name: 'video listed, played with audio alone', media: [CAMERA, audio], catchUpMs: 1_000, resyncMs: 2_000 },
  ])('recovers late audio by the target for a broadcast with $name', async ({ media, catchUpMs, resyncMs }) => {
    const live = await room(media);
    await live.playAudio(1_000);
    within(await live.fallBehind(3_000, () => live.catchUp.mock.calls.length > 0), catchUpMs);
    expect(live.catchUp).toHaveBeenCalledWith('main/audio');
    live.watcher.close();
    FakeWorkletNode.instances.length = 0;

    const steady = await room(media, { options: { catchUp: false } });
    await steady.playAudio(1_000);
    const { flushes } = steady.cuts();
    within(await steady.fallBehind(3_000, () => steady.cuts().flushes > flushes), resyncMs);
    expect(steady.catchUp).not.toHaveBeenCalled();
    expect(ofType(steady.events, 'restart')).toEqual([]);
  });

  it("starts audio on the clock's own target while listed video has reported no keyframe interval", async () => {
    const shown: number[] = [];
    const { playAudio, fallBehind, catchUp } = await room([CAMERA, audio], {
      play: { render: (frame) => shown.push(frame.timestamp) },
    });
    await playAudio(1_000);
    expect(shown).toEqual([]);
    within(await fallBehind(3_000, () => catchUp.mock.calls.length > 0), 1_000);
  });

  it('plays audio that is late against the picture that anchored the clock, at the join and after a restart', async () => {
    const shown: number[] = [];
    const { feed, wants, catchUp, deliver, nowUs, report } = await room([CAMERA, audio], {
      play: { render: (frame) => shown.push(frame.timestamp) },
    });
    const decoded = () => feed.stats.audio?.decoded ?? 0;
    let group = 0;
    /** Video as it is captured, and audio 60 ms older: more than the clock's 40 ms late-drop limit. */
    const play = async (ms: number, hears: boolean) => {
      for (let at = 0; at < ms; at += STEP_MS) {
        if (at % 40 === 0) deliver('main/video', 0, at / 40, nowUs());
        deliver('main/audio', group++, 0, nowUs() - 60_000);
        report(hears);
        await vi.advanceTimersByTimeAsync(STEP_MS);
      }
    };
    // Nothing is heard yet, so the picture alone paces the clock.
    await play(600, false);
    expect(shown.length).toBeGreaterThan(10);
    expect(decoded()).toBeGreaterThanOrEqual(29);
    // Heard, then both wants restart, as when the publisher rotates its token.
    await play(400, true);
    const before = decoded();
    for (const key of ['main/video', 'main/audio']) {
      wants.get(key)?.onRestarted?.({ reason: 'publisher-done', namespace: NAMESPACE });
    }
    group = 0;
    await play(1_500, false);
    expect(decoded() - before).toBeGreaterThanOrEqual(74);
    expect(catchUp).not.toHaveBeenCalled();
    expect(feed.stats.audio?.late ?? 0).toBe(0);
  });

  it('still drops audio a backlog made later than a quarter of the target, and any late audio once it was heard', async () => {
    const { feed, deliver, nowUs, report } = await room([CAMERA, audio], { play: { render: () => {} } });
    deliver('main/video', 0, 0, nowUs());
    await vi.advanceTimersByTimeAsync(STEP_MS);
    let group = 1_000;
    const decodes = async (lateMs: number) => {
      const before = feed.stats.audio?.decoded ?? 0;
      deliver('main/audio', group++, 0, nowUs() - lateMs * 1000);
      await vi.advanceTimersByTimeAsync(STEP_MS);
      return (feed.stats.audio?.decoded ?? 0) > before;
    };
    expect(await decodes(600)).toBe(false);
    expect(await decodes(400)).toBe(true);
    group += 1_000;
    report(true);
    expect(await decodes(80)).toBe(false);
  });

  it('moves to the video rule without a cut when video joins playing audio, and plays the video', async () => {
    const shown: number[] = [];
    const { feed, events, wants, setCatalog, deliver, nowUs, playAudio, fallBehind, cuts, ceiling, catchUp } =
      await room([audio], { play: { render: (frame) => shown.push(frame.timestamp) }, output: 'bluetooth' });
    await playAudio(2_000);
    expect(ceiling()).toBeUndefined();
    const before = cuts();
    const decoded = feed.stats.audio?.decoded ?? 0;
    setCatalog([CAMERA, audio]);
    expect(wants.has('main/video')).toBe(true);
    await playAudio(600);
    expect(ceiling()).toBe(FULL_CEILING);
    // The camera's first frame comes 600 ms after it is listed: the feed is not stalled meanwhile.
    for (let at = 0; at < 60; at++) {
      deliver('main/video', Math.floor(at / 25), at % 25, nowUs());
      if (at % 25 === 24) {
        wants.get('main/video')?.onObject?.({
          status: 'end-of-group',
          groupId: Math.floor(at / 25),
          objectId: 25,
        } as never);
      }
      await playAudio(40);
    }
    expect(shown.length).toBeGreaterThan(50);
    expect(feed.state).toBe('playing');
    expect(feedStates(events)).toEqual(['loading', 'playing']);
    expect(cuts()).toEqual(before);
    expect((feed.stats.audio?.decoded ?? 0) - decoded).toBeGreaterThanOrEqual(145);
    // Keyframes a second apart: the 2 s target and 1 s catch-up.
    within(await fallBehind(3_000, () => catchUp.mock.calls.some(([key]) => key === 'main/audio')), 1_000);
  });

  it('returns to the audio-only target once video is dropped and the held audio fits it, without a cut', async () => {
    const { setCatalog, playAudio, fallBehind, cuts, ceiling, catchUp } = await room([CAMERA, audio], {
      output: 'bluetooth',
    });
    await playAudio(1_000, 350);
    const before = cuts();
    setCatalog([audio]);
    // 350 ms held is over the 260 ms ceiling the shorter target allows: the ceiling waits for it.
    await playAudio(1_000, 350);
    expect(ceiling()).toBeUndefined();
    // 250 ms fits the ceiling, but not with a frame that reached the worklet since its report.
    await playAudio(200, 250);
    expect(ceiling()).toBeUndefined();
    await playAudio(1_000, 220);
    expect(ceiling()).toBe(AUDIO_ONLY_CEILING);
    // Once in force it stays, whatever the buffer does within its ceiling.
    await playAudio(200, 260);
    expect(ceiling()).toBe(AUDIO_ONLY_CEILING);
    expect(cuts()).toEqual(before);
    within(await fallBehind(3_000, () => catchUp.mock.calls.length > 0), 250);
  });

  it('keeps the audio whole when joining video starts with two keyframes a frame apart', async () => {
    const { wants, setCatalog, deliver, nowUs, playAudio, cuts, ceiling } = await room([audio], {
      play: { render: () => {} },
    });
    await playAudio(1_000);
    const before = cuts();
    setCatalog([CAMERA, audio]);
    // 40 ms apart, then a second: the clock's own target is 80 ms in between.
    for (const [group, waitMs] of [40, 960, 1_000].entries()) {
      deliver('main/video', group, 0, nowUs());
      wants.get('main/video')?.onObject?.({ status: 'end-of-group', groupId: group, objectId: 1 } as never);
      await playAudio(waitMs, 100);
    }
    expect(cuts()).toEqual(before);
    expect(ceiling()).toBeUndefined();
  });

  it("follows the clock's own target as it is in a broadcast that always listed video", async () => {
    const { wants, deliver, nowUs, playAudio, ceiling } = await room([CAMERA, audio], { play: { render: () => {} } });
    for (let group = 0; group < 2; group++) {
      deliver('main/video', group, 0, nowUs());
      wants.get('main/video')?.onObject?.({ status: 'end-of-group', groupId: group, objectId: 1 } as never);
      await playAudio(100, 240);
    }
    expect(ceiling()).toBe(0.16 * 48_000);
  });

  it('counts audio held while the player loads as not fitting yet, then settles', async () => {
    const { playAudio, cuts, ceiling } = await room([CAMERA, audio], {
      output: 'bluetooth',
      loading: ({ setCatalog, deliverAudio }) => {
        deliverAudio(18);
        setCatalog([audio]);
      },
    });
    // The 360 ms held went to a worklet with the full ceiling, not the 260 ms one.
    expect(FakeWorkletNode.options.at(-1)?.processorOptions.maxTargetFrames).toBe(FULL_CEILING);
    await playAudio(100, 60);
    expect(ceiling()).toBeUndefined();
    const before = cuts();
    await playAudio(1_000, 60);
    expect(ceiling()).toBe(AUDIO_ONLY_CEILING);
    expect(cuts()).toEqual(before);
  });

  it('is not held back by a second feed whose audio waits for its context', async () => {
    const SCREEN = { role: 'audio', name: 'screen-audio', channelConfig: '1', renderGroup: 2 } as const;
    const { watcher, setCatalog, playAudio, ceiling } = await room([CAMERA, audio, SCREEN], { output: 'bluetooth' });
    watcher.feed('screen')?.play({ audio: { context: new GestureContext() as unknown as AudioContext } });
    expect(watcher.feed('screen')?.waitingForGesture).toBe(true);
    await playAudio(500);
    setCatalog([audio, SCREEN]);
    await playAudio(100);
    expect(ceiling()).toBe(AUDIO_ONLY_CEILING);
  });

  /** A second feed's audio beside the first's, on a worklet of its own: `lateMs` behind the first one's position. */
  async function second(live: Awaited<ReturnType<typeof room>>) {
    const context = new GestureContext();
    await context.resume();
    const tab = live.watcher.feed('tab');
    tab?.play({ audio: { context: context as unknown as AudioContext } });
    await vi.waitFor(() => expect(FakeWorkletNode.instances).toHaveLength(2));
    const decoded = () => tab?.stats.audio?.decoded ?? 0;
    let group = 5_000;
    return {
      tab,
      decoded,
      /** Both feeds live for `ms`: the first on time, the tab `lateMs` late, and heard once it has decoded audio. */
      async play(ms: number, lateMs: number) {
        for (let at = 0; at < ms; at += STEP_MS) {
          live.deliver('tab/audio', group++, 0, live.nowUs() - lateMs * 1000);
          if (decoded() > 0) live.report(true, 60, 1, lateMs);
          await live.playAudio(STEP_MS);
        }
      },
    };
  }
  const TAB = { role: 'audio', name: 'tab-audio', channelConfig: '1', renderGroup: 3 } as const;

  it("plays a second feed's audio that joins late against the one pacing the clock, and lets it take the lead", async () => {
    const live = await room([audio, TAB]);
    await live.playAudio(1_000);
    const before = live.cuts();
    const { tab, decoded, play } = await second(live);
    // 100 ms late: past the 40 ms limit, within a quarter of the 500 ms target.
    await play(400, 100);
    expect(decoded()).toBeGreaterThanOrEqual(19);
    await play(1_000, 100);
    expect(decoded()).toBeGreaterThanOrEqual(68);
    expect(tab?.stats.audio?.late ?? 0).toBe(0);
    expect(tab?.state).toBe('playing');
    // The tab leads now: the first feed's audio, 100 ms ahead of it, plays at a slightly lower rate, and whole.
    expect(live.rates(0).at(-1)).toBe(0.97);
    expect(live.rates(1)).toEqual([]);
    expect(live.feed.stats.audio?.decoded).toBeGreaterThanOrEqual(115);
    expect({ ...live.cuts(), worklets: 1 }).toEqual(before);
    expect(live.catchUp).not.toHaveBeenCalled();
  });

  it('moves to the video target and back as a screen share joins and leaves a room with audio alone', async () => {
    const SCREEN: MediaTrackInfo = { ...video('screen-video', 640, 360), altGroup: 2, renderGroup: 2 };
    const live = await room([audio, TAB], { output: 'bluetooth' });
    const { play, decoded } = await second(live);
    await live.playAudio(1_000);
    await play(1_000, 0);
    expect(live.ceiling()).toBeUndefined();
    const before = live.cuts();
    const tabBefore = decoded();
    // Nobody plays the screen: that it is listed is what counts.
    live.setCatalog([audio, TAB, SCREEN]);
    await play(1_000, 0);
    expect(live.ceiling()).toBe(FULL_CEILING);
    // The other feed holds too much for the shorter target, so neither moves to it yet.
    live.report(true, 600, 1);
    live.setCatalog([audio, TAB]);
    await live.playAudio(400);
    expect(live.ceiling()).toBe(FULL_CEILING);
    await play(1_000, 0);
    expect(live.ceiling()).toBe(AUDIO_ONLY_CEILING);
    expect(live.cuts()).toEqual(before);
    expect(decoded() - tabBefore).toBeGreaterThanOrEqual(98);
  });

  it('waits for the held audio to fit when video with short keyframe intervals comes back', async () => {
    const { wants, setCatalog, deliver, nowUs, playAudio, cuts, ceiling } = await room([CAMERA, audio], {
      play: { render: () => {} },
    });
    // Keyframes 100 ms apart: a 200 ms target.
    for (let at = 0; at < 10; at++) {
      deliver('main/video', at, 0, nowUs());
      wants.get('main/video')?.onObject?.({ status: 'end-of-group', groupId: at, objectId: 1 } as never);
      await playAudio(100);
    }
    expect(ceiling()).toBe(0.16 * 48_000);
    setCatalog([audio]);
    await playAudio(500, 240);
    expect(ceiling()).toBe(FULL_CEILING);
    const before = cuts();
    setCatalog([CAMERA, audio]);
    await playAudio(500, 240);
    expect(ceiling()).toBe(FULL_CEILING);
    await playAudio(500, 100);
    expect(ceiling()).toBe(0.16 * 48_000);
    expect(cuts()).toEqual(before);
  });
});
