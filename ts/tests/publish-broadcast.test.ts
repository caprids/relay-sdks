/**
 * `publishBroadcast` with fake WebCodecs encoders, fake capture and fake `MediaStreamTrack`s: over a supervised
 * publisher whose generations the test rotates, over a plain fake publisher, and over the in-memory relay hub with a
 * real subscriber reading what it publishes.
 */
import {
  type BroadcastClock,
  CATALOG_TRACK,
  locTimestampUs,
  locVideoConfig,
  type MsfCatalog,
  parseMsfCatalog,
} from '@caprid/moq-media';
import { connectRelayPublisher, connectSupervisedSubscriber, type MoqtObject } from '@caprid/relay';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { MicrophoneBlock } from '../packages/relay-browser/src/capture-audio.js';
import {
  constrainedBaselineCodec,
  defaultVideoBitrate,
  resolveVideoEncoding,
} from '../packages/relay-browser/src/encode-video.js';
import {
  type BroadcastPublisher,
  type PublishEvent,
  publishBroadcast,
  voiceConstraints,
  voiceEncoderConfig,
} from '../packages/relay-browser/src/index.js';
import type { ConnectRelayPublisherOptions } from '../src/publish.js';
import { superviseRelayPublisher } from '../src/supervised-publisher.js';
import { stubAudioGlobals } from './helpers/fake-audio.js';
import { createRelayHub } from './helpers/relay-hub.js';
import { type FakePublisher, fakePublisher, until } from './helpers/supervision-fakes.js';

/** Capture stand-ins: a video capture hands out a frame per grab while it has a track, a microphone takes pushes. */
const fakes = vi.hoisted(() => {
  interface VideoCaptureFake {
    width: number;
    height: number;
    tracks: (MediaStreamTrack | undefined)[];
    closed: boolean;
  }
  interface MicrophoneFake {
    clock: BroadcastClock;
    tracks: (MediaStreamTrack | undefined)[];
    channels: number;
    onblock: ((block: MicrophoneBlock) => void) | undefined;
    push(count?: number): void;
    closed: boolean;
  }
  return { videos: [] as VideoCaptureFake[], microphones: [] as MicrophoneFake[] };
});

vi.mock('../packages/relay-browser/src/capture-video.js', () => ({
  createVideoCapture(width: number, height: number) {
    const capture = { width, height, tracks: [] as (MediaStreamTrack | undefined)[], closed: false };
    fakes.videos.push(capture);
    return {
      useTrack(track: MediaStreamTrack | undefined) {
        capture.tracks.push(track);
      },
      grab(timestamp: number) {
        if (!capture.tracks.at(-1)) return undefined;
        return new (globalThis as unknown as { VideoFrame: new (t: number) => VideoFrame }).VideoFrame(timestamp);
      },
      close() {
        capture.closed = true;
      },
    };
  },
}));

vi.mock('../packages/relay-browser/src/capture-audio.js', async (original) => ({
  ...(await original<object>()),
  async captureMicrophone(
    clock: BroadcastClock,
    track: MediaStreamTrack | undefined,
    options: { channels?: number } = {},
  ) {
    const timeline = clock.sourceTimeline();
    let contextUs = 0;
    const channels = options.channels ?? 1;
    const microphone = {
      clock,
      tracks: [track] as (MediaStreamTrack | undefined)[],
      channels,
      onblock: undefined as ((block: MicrophoneBlock) => void) | undefined,
      closed: false,
      push(count = 1) {
        for (let index = 0; index < count; index++) {
          microphone.onblock?.({
            samples: new Float32Array(960 * channels),
            channels,
            sampleRate: 48_000,
            contextUs,
            timeline,
            captureLatencyUs: 0,
          });
          contextUs += 20_000;
        }
      },
    };
    fakes.microphones.push(microphone);
    return {
      clock,
      channels,
      context: {},
      useTrack(next: MediaStreamTrack | undefined) {
        microphone.tracks.push(next);
      },
      async useContext() {},
      set onblock(handler: ((block: MicrophoneBlock) => void) | undefined) {
        microphone.onblock = handler;
      },
      get onblock() {
        return microphone.onblock;
      },
      close() {
        microphone.closed = true;
      },
    };
  },
}));

/** An avcC for Constrained Baseline level 3.1 with no parameter sets, and one with another level. */
const AVCC = Uint8Array.of(1, 0x42, 0xe0, 0x1f, 0xff, 0xe0, 0);
const OTHER_AVCC = Uint8Array.of(1, 0x42, 0xe0, 0x28, 0xff, 0xe0, 0);

class FakeVideoFrame {
  readonly timestamp: number;
  constructor(timestamp: number) {
    this.timestamp = timestamp;
  }
  close() {}
}

/** A video encoder that outputs each frame at once, with the decoder config on its first output. */
class FakeVideoEncoder {
  static instances: FakeVideoEncoder[] = [];
  /** The avcC the next encoder built reports. */
  static description: Uint8Array = AVCC;
  /** Hold output until a flush, as Firefox's H.264 encoder does. */
  static holdOutput = false;
  readonly init: VideoEncoderInit;
  readonly description = FakeVideoEncoder.description;
  readonly hold = FakeVideoEncoder.holdOutput;
  state: CodecState = 'unconfigured';
  encodeQueueSize = 0;
  config: VideoEncoderConfig | undefined;
  readonly keyFrames: boolean[] = [];
  flushes = 0;
  #configSent = false;
  #held: (() => void)[] = [];
  static async isConfigSupported(config: VideoEncoderConfig) {
    return { supported: true, config };
  }
  constructor(init: VideoEncoderInit) {
    this.init = init;
    FakeVideoEncoder.instances.push(this);
  }
  configure(config: VideoEncoderConfig) {
    this.config = config;
    this.state = 'configured';
  }
  encode(frame: { timestamp: number }, options: { keyFrame?: boolean } = {}) {
    const key = options.keyFrame === true;
    this.keyFrames.push(key);
    const chunk = {
      type: key ? 'key' : 'delta',
      timestamp: frame.timestamp,
      byteLength: 1,
      copyTo: (target: Uint8Array) => target.set([key ? 0x65 : 0x41]),
    };
    const metadata = this.#configSent
      ? undefined
      : {
          decoderConfig: {
            codec: 'avc1.42E01F',
            description: this.description,
            codedWidth: this.config?.width ?? 0,
            codedHeight: this.config?.height ?? 0,
          },
        };
    this.#configSent = true;
    const output = () => {
      if (this.state !== 'closed') this.init.output(chunk as unknown as EncodedVideoChunk, metadata);
    };
    if (this.hold) this.#held.push(output);
    else queueMicrotask(output);
  }
  async flush() {
    this.flushes++;
    for (const output of this.#held.splice(0)) output();
  }
  close() {
    this.state = 'closed';
  }
  /** Fail as a real encoder's error callback reports it. */
  fail(error = new DOMException('Encoding failed', 'EncodingError')) {
    this.state = 'closed';
    this.init.error(error);
  }
}

/** An Opus encoder that outputs each 20 ms input as one packet, stamped `stamp(input timestamp)`. */
class FakeAudioEncoder {
  static instances: FakeAudioEncoder[] = [];
  /** Firefox 155 stamps every packet with the first input's timestamp. */
  static stuckTimestamps = false;
  static supported: (config: AudioEncoderConfig) => boolean = () => true;
  readonly init: AudioEncoderInit;
  state: CodecState = 'unconfigured';
  encodeQueueSize = 0;
  config: AudioEncoderConfig | undefined;
  #first: number | undefined;
  static async isConfigSupported(config: AudioEncoderConfig) {
    return { supported: FakeAudioEncoder.supported(config), config };
  }
  constructor(init: AudioEncoderInit) {
    this.init = init;
    FakeAudioEncoder.instances.push(this);
  }
  configure(config: AudioEncoderConfig) {
    this.config = config;
    this.state = 'configured';
  }
  encode(data: { timestamp: number }) {
    this.#first ??= data.timestamp;
    const timestamp = FakeAudioEncoder.stuckTimestamps ? this.#first : data.timestamp;
    const chunk = {
      type: 'key',
      timestamp,
      duration: 20_000,
      byteLength: 3,
      copyTo: (target: Uint8Array) => target.set([0xf8, 0xff, 0xfe]),
    };
    queueMicrotask(() => {
      if (this.state !== 'closed') this.init.output(chunk as unknown as EncodedAudioChunk);
    });
  }
  close() {
    this.state = 'closed';
  }
}

class FakeAudioData {
  readonly timestamp: number;
  readonly numberOfChannels: number;
  constructor(init: { timestamp: number; numberOfChannels: number }) {
    this.timestamp = init.timestamp;
    this.numberOfChannels = init.numberOfChannels;
  }
  close() {}
}

class FakeTrack extends EventTarget {
  readonly kind: 'video' | 'audio';
  readonly label = '';
  readyState: MediaStreamTrackState = 'live';
  readonly settings: MediaTrackSettings;
  constructor(kind: 'video' | 'audio', settings: MediaTrackSettings = {}) {
    super();
    this.kind = kind;
    this.settings = settings;
  }
  getSettings() {
    return this.settings;
  }
  /** As in browsers: stopping fires no `ended` event. */
  stop() {
    this.readyState = 'ended';
  }
}
const camera = (width = 640, height = 360, frameRate = 30) =>
  new FakeTrack('video', { width, height, frameRate }) as unknown as MediaStreamTrack;
const microphone = () => new FakeTrack('audio', { channelCount: 1 }) as unknown as MediaStreamTrack;

const cleanup: (() => unknown)[] = [];
beforeEach(() => {
  stubAudioGlobals();
  fakes.videos.length = 0;
  fakes.microphones.length = 0;
  FakeVideoEncoder.instances.length = 0;
  FakeVideoEncoder.description = AVCC;
  FakeVideoEncoder.holdOutput = false;
  FakeAudioEncoder.instances.length = 0;
  FakeAudioEncoder.stuckTimestamps = false;
  FakeAudioEncoder.supported = () => true;
  vi.stubGlobal('VideoEncoder', FakeVideoEncoder);
  vi.stubGlobal('AudioEncoder', FakeAudioEncoder);
  vi.stubGlobal('AudioData', FakeAudioData);
  vi.stubGlobal('VideoFrame', FakeVideoFrame);
  vi.stubGlobal('OffscreenCanvas', class {});
});
afterEach(async () => {
  for (const close of cleanup.splice(0).reverse()) await close();
  vi.unstubAllGlobals();
});

const decode = (bytes: Uint8Array) => JSON.parse(new TextDecoder().decode(bytes)) as Record<string, unknown>;
const catalogOf = (bytes: Uint8Array, namespace: readonly string[]): MsfCatalog =>
  parseMsfCatalog(bytes, { catalogNamespace: namespace });
const names = (bytes: Uint8Array) =>
  (decode(bytes)['tracks'] as { name: string }[]).map((track) => track.name).filter((name) => name !== CATALOG_TRACK);

function start<P extends object>(broadcast: BroadcastPublisher<P>) {
  cleanup.push(() => broadcast.close());
  return broadcast;
}

describe('defaults', () => {
  it('scales the bitrate as 40 × (w·h)^0.75 × fps/30', () => {
    expect(defaultVideoBitrate(320, 240, 30)).toBeCloseTo(184_500, -3);
    expect(defaultVideoBitrate(1280, 720, 30)).toBeCloseTo(1_190_000, -4);
    expect(defaultVideoBitrate(1920, 1080, 30)).toBeCloseTo(2_190_000, -4);
    expect(defaultVideoBitrate(1280, 720, 15)).toBe(Math.round(defaultVideoBitrate(1280, 720, 30) / 2));
  });

  it('picks Constrained Baseline at the lowest level the size and rate fit', () => {
    expect(constrainedBaselineCodec(320, 240, 30)).toBe('avc1.42E00D');
    expect(constrainedBaselineCodec(640, 360, 30)).toBe('avc1.42E01E');
    expect(constrainedBaselineCodec(1280, 720, 30)).toBe('avc1.42E01F');
    expect(constrainedBaselineCodec(1920, 1080, 30)).toBe('avc1.42E028');
  });

  it('takes the track’s size, caps its frame rate at 30, and rounds the size to even', () => {
    expect(resolveVideoEncoding({}, { width: 1281, height: 721, frameRate: 60 })).toEqual({
      width: 1280,
      height: 720,
      framerate: 30,
      bitrate: defaultVideoBitrate(1280, 720, 30),
      keyframeIntervalMs: 2000,
      codec: 'avc1.42E01F',
    });
    expect(resolveVideoEncoding({ bitrate: 500_000, framerate: 15 }, { width: 640, height: 480 })).toMatchObject({
      bitrate: 500_000,
      framerate: 15,
    });
  });

  it('exports the voice encoder config and the microphone constraints', () => {
    expect(voiceEncoderConfig).toMatchObject({
      codec: 'opus',
      sampleRate: 48_000,
      numberOfChannels: 1,
      bitrate: 32_000,
      opus: { application: 'voip', frameDuration: 20_000, usedtx: true, useinbandfec: false },
    });
    expect(voiceConstraints).toMatchObject({ echoCancellation: true, noiseSuppression: true, autoGainControl: true });
  });
});

describe('publishBroadcast on a plain publisher', () => {
  function plain() {
    const publisher = fakePublisher(['room', 'ada']);
    cleanup.push(() => publisher.close());
    const demand = (track: string) => publisher.tracks.get(track)?.setDemand(true);
    const catalogs = () => (publisher.tracks.get(CATALOG_TRACK)?.writes ?? []).map((bytes) => bytes);
    return { publisher, demand, catalogs };
  }

  it('refuses a browser without WebCodecs encoders, naming what is missing, before registering anything', () => {
    vi.stubGlobal('VideoEncoder', undefined);
    const publisher = fakePublisher(['room', 'ada']);
    expect(() => publishBroadcast(publisher, { video: camera() })).toThrow(/VideoEncoder/);
    expect(publisher.tracks.size).toBe(0);
    expect(() => publishBroadcast(publisher, { feeds: { main: {} }, video: camera() } as never)).toThrow();
    expect(() => publishBroadcast(publisher, { feeds: { screen: {} } } as never)).toThrow(RangeError);
    expect(() => publishBroadcast(publisher, { audio: microphone(), presence: { media: 1 } })).toThrow(RangeError);
  });

  it('serves a catalog listing video and audio in one render group, with the corrected level and the defaults', async () => {
    const { publisher, demand, catalogs } = plain();
    FakeVideoEncoder.description = Uint8Array.of(1, 0x42, 0xe0, 1, 0xff, 0xe0, 0);
    start(publishBroadcast(publisher, { video: camera(320, 240), audio: microphone() }));
    demand(CATALOG_TRACK);
    await until(() => catalogs().length > 0, 'the catalog');
    const catalog = catalogOf(catalogs()[0] as Uint8Array, publisher.namespace);
    const [video, audio] = catalog.tracks;
    expect(video).toMatchObject({
      kind: 'video',
      name: 'video',
      codec: 'avc1.42E00D',
      width: 320,
      height: 240,
      framerate: 30,
      bitrate: defaultVideoBitrate(320, 240, 30),
      renderGroup: 1,
      namespace: publisher.namespace,
    });
    expect(video?.initData?.[3]).toBe(0x0d);
    expect(audio).toMatchObject({ kind: 'audio', name: 'audio', codec: 'opus', bitrate: 32_000, renderGroup: 1 });
    expect(FakeVideoEncoder.instances[0]?.config).toMatchObject({
      codec: 'avc1.42E00D',
      latencyMode: 'realtime',
      avc: { format: 'avc' },
    });
    expect(FakeAudioEncoder.instances).toHaveLength(0);
    fakes.microphones[0]?.push();
    expect(FakeAudioEncoder.instances[0]?.config).toMatchObject({ opus: { application: 'voip', usedtx: true } });
  });

  it('encodes video only with demand after the first catalog entry, and sends audio stamped from capture', async () => {
    const { publisher, demand } = plain();
    FakeAudioEncoder.stuckTimestamps = true;
    const broadcast = start(publishBroadcast(publisher, { video: camera(), audio: microphone() }));
    await until(() => broadcast.stats.feeds['main']?.video?.track === 'video', 'the video decoding');
    const before = FakeVideoEncoder.instances[0]?.keyFrames.length ?? 0;
    await new Promise((resolve) => setTimeout(resolve, 120));
    // No demand: no encoding.
    expect(FakeVideoEncoder.instances[0]?.keyFrames.length).toBe(before);
    demand('video');
    demand('audio');
    await until(() => (publisher.tracks.get('video')?.writes.length ?? 0) >= 3, 'video frames');
    // The first frame on demand is a keyframe.
    expect(publisher.tracks.get('video')?.writes[0]?.[0]).toBe(0x65);
    const mic = fakes.microphones[0];
    mic?.push(3);
    await until(() => (publisher.tracks.get('audio')?.writes.length ?? 0) >= 3, 'audio frames');
    expect(broadcast.stats.feeds['main']?.audio).toMatchObject({ track: 'audio', state: 'on', sent: 3 });
  });

  it('mutes with replace(kind, null), keeping the catalog entry, and switches devices without a new encoder', async () => {
    const { publisher, demand, catalogs } = plain();
    const broadcast = start(
      publishBroadcast(publisher, { video: camera(), audio: microphone(), presence: { name: 'Ada' } }),
    );
    demand(CATALOG_TRACK);
    demand('video');
    demand('presence');
    const presence = () => (publisher.tracks.get('presence')?.writes ?? []).map(decode);
    await until(() => catalogs().length > 0 && (publisher.tracks.get('video')?.writes.length ?? 0) > 0, 'video');
    await until(() => presence().length > 0, 'presence');
    expect(presence().at(-1)).toEqual({ name: 'Ada', media: { main: { video: 'on', audio: 'on' } } });

    const feed = broadcast.feed('main');
    await feed?.replace('video', null);
    expect(feed?.media).toEqual({ video: 'muted', audio: 'on' });
    await until(
      () => presence().at(-1)?.['media'] !== undefined && JSON.stringify(presence().at(-1)).includes('muted'),
    );
    expect(presence().at(-1)).toEqual({ name: 'Ada', media: { main: { video: 'muted', audio: 'on' } } });
    const encoded = broadcast.stats.feeds['main']?.video?.encoded ?? 0;
    await new Promise((resolve) => setTimeout(resolve, 120));
    expect(broadcast.stats.feeds['main']?.video?.encoded).toBe(encoded);
    expect(names(catalogs().at(-1) as Uint8Array)).toEqual(['video', 'audio']);

    // A different camera, of another size: the same encoder, size and track name, starting at a keyframe.
    const other = camera(1920, 1080);
    await feed?.replace('video', other);
    expect(fakes.videos[0]?.tracks.at(-1)).toBe(other);
    expect(fakes.videos).toHaveLength(1);
    await until(() => (broadcast.stats.feeds['main']?.video?.encoded ?? 0) > encoded, 'encoding again');
    expect(FakeVideoEncoder.instances).toHaveLength(1);
    expect(FakeVideoEncoder.instances[0]?.keyFrames.at(encoded)).toBe(true);
    expect(broadcast.stats.feeds['main']?.video?.track).toBe('video');

    // A stopped track counts as null.
    (other as unknown as FakeTrack).stop();
    await until(() => feed?.media.video === 'muted', 'the stopped track to mute');

    await feed?.replace('audio', null);
    expect(fakes.microphones[0]?.tracks.at(-1)).toBeUndefined();
    expect(broadcast.presence?.document).toEqual({ name: 'Ada' });
    broadcast.presence?.update({ name: 'Ada L.' });
    await until(() => presence().at(-1)?.['name'] === 'Ada L.');
    expect(presence().at(-1)).toEqual({ name: 'Ada L.', media: { main: { video: 'muted', audio: 'muted' } } });
  });

  it('rebuilds a failed encoder on the same name, and moves to the next revision when the decoding changes', async () => {
    const { publisher, demand, catalogs } = plain();
    const events: PublishEvent[] = [];
    const broadcast = start(publishBroadcast(publisher, { video: camera(), onEvent: (event) => events.push(event) }));
    demand(CATALOG_TRACK);
    demand('video');
    await until(() => (publisher.tracks.get('video')?.writes.length ?? 0) > 0, 'video');

    FakeVideoEncoder.instances[0]?.fail();
    await until(() => FakeVideoEncoder.instances.length === 2, 'a rebuilt encoder');
    await until(() => (FakeVideoEncoder.instances[1]?.keyFrames.length ?? 0) > 0, 'the rebuilt encoder encoding');
    expect(broadcast.stats.feeds['main']?.video).toMatchObject({ track: 'video', rebuilds: 1, revision: 1 });
    expect(events).toMatchObject([{ type: 'rebuild', feed: 'main', kind: 'video' }]);

    // The next rebuilt encoder writes another avcC: the track moves to video-2, listed in place of video.
    FakeVideoEncoder.description = OTHER_AVCC;
    FakeVideoEncoder.instances[1]?.fail();
    await until(() => broadcast.stats.feeds['main']?.video?.track === 'video-2', 'the revision');
    expect(events.at(-1)).toEqual({ type: 'revision', feed: 'main', kind: 'video', from: 'video', to: 'video-2' });
    await until(() => names(catalogs().at(-1) as Uint8Array).includes('video-2'), 'the catalog update');
    expect(names(catalogs().at(-1) as Uint8Array)).toEqual(['video-2']);
    await until(() => publisher.tracks.get('video')?.closed === true, 'the old track to close');
    demand('video-2');
    await until(() => (publisher.tracks.get('video-2')?.writes.length ?? 0) > 0, 'frames on video-2');
    expect(publisher.tracks.get('video-2')?.writes[0]?.[0]).toBe(0x65);
  });

  it('ends the broadcast after encoder failures in a row with no output between them', async () => {
    const { publisher } = plain();
    // Output held back, so no encoder gets one out before it fails.
    FakeVideoEncoder.holdOutput = true;
    const broadcast = start(publishBroadcast(publisher, { video: camera() }));
    const failure = new DOMException('Encoding failed', 'EncodingError');
    for (let attempt = 1; attempt <= 3; attempt++) {
      await until(() => FakeVideoEncoder.instances.length === attempt, `encoder ${attempt}`);
      // Fail before any output: make it hold its output.
      FakeVideoEncoder.instances[attempt - 1]?.fail(failure);
    }
    expect(await broadcast.closed).toEqual({ error: failure });
  });

  it('flushes every frame once the encoder holds its output back', async () => {
    const { publisher } = plain();
    FakeVideoEncoder.holdOutput = true;
    const broadcast = start(publishBroadcast(publisher, { video: camera() }));
    await until(() => broadcast.stats.feeds['main']?.video?.track === 'video', 'output after flushing', 2_000);
    expect(FakeVideoEncoder.instances[0]?.flushes).toBeGreaterThan(0);
    expect(FakeVideoEncoder.instances).toHaveLength(1);
  });

  it('falls back to the minimal Opus config, and encodes music in stereo', async () => {
    const { publisher } = plain();
    FakeAudioEncoder.supported = (config) => !('opus' in config);
    const stereo = new FakeTrack('audio', { channelCount: 2 }) as unknown as MediaStreamTrack;
    start(publishBroadcast(publisher, { audio: stereo, audioProfile: 'music' }));
    await until(() => fakes.microphones.length === 1);
    await until(() => fakes.microphones[0]?.onblock !== undefined);
    fakes.microphones[0]?.push();
    expect(FakeAudioEncoder.instances[0]?.config).toEqual({
      codec: 'opus',
      sampleRate: 48_000,
      numberOfChannels: 2,
      bitrate: 96_000,
    });
  });

  it('refuses a codec it cannot list, bad ranges and an unencodable presence before registering anything', () => {
    const publisher = fakePublisher(['room', 'ada']);
    expect(() => publishBroadcast(publisher, { video: camera(), videoEncoding: { codec: 'vp8' } })).toThrow(RangeError);
    expect(() => publishBroadcast(publisher, { video: camera(), videoEncoding: { framerate: -1 } })).toThrow(
      RangeError,
    );
    expect(() => publishBroadcast(publisher, { video: camera(), presence: { big: 1n } })).toThrow(TypeError);
    expect(publisher.tracks.size).toBe(0);
  });

  it('sends the end catalog when the application’s signal ends the broadcast', async () => {
    const { publisher, demand, catalogs } = plain();
    const controller = new AbortController();
    const broadcast = publishBroadcast(publisher, { video: camera(), signal: controller.signal });
    demand(CATALOG_TRACK);
    await until(() => catalogs().length > 0);
    const reason = new Error('left');
    controller.abort(reason);
    expect(await broadcast.closed).toEqual({ error: reason });
    expect(decode(catalogs().at(-1) as Uint8Array)).toMatchObject({ isComplete: true });
  });

  it('ends with the publisher, and close() sends an end catalog and closes its tracks', async () => {
    const { publisher, demand, catalogs } = plain();
    const broadcast = publishBroadcast(publisher, { video: camera() });
    demand(CATALOG_TRACK);
    await until(() => catalogs().length > 0);
    await broadcast.close();
    expect(decode(catalogs().at(-1) as Uint8Array)).toMatchObject({ isComplete: true });
    expect(publisher.tracks.get('video')?.closed).toBe(true);
    expect(publisher.tracks.get(CATALOG_TRACK)?.closed).toBe(true);
    expect(await broadcast.closed).toEqual({});

    const again = fakePublisher(['room', 'bo']);
    const second = publishBroadcast(again, { video: camera() });
    const failure = new Error('gone');
    again.end(failure);
    expect(await second.closed).toEqual({ error: failure });
  });
});

describe('publishBroadcast across generations', () => {
  it('serves each generation a catalog naming it, and keeps one encoder through a rotation', async () => {
    const connections: FakePublisher[] = [];
    const publisher = await superviseRelayPublisher(
      async (connection: ConnectRelayPublisherOptions) => {
        const fake = fakePublisher([...connection.namespace]);
        connections.push(fake);
        return fake;
      },
      {
        url: 'https://relay.example.com/moq',
        namespace: ['room', 'ada'],
        reconnect: { initialDelayMs: 0, maxDelayMs: 0 },
      },
    );
    cleanup.push(() => publisher.close());
    const broadcast = start(publishBroadcast(publisher, { video: camera(), audio: microphone() }));
    const [first] = connections as [FakePublisher];
    first.tracks.get(CATALOG_TRACK)?.setDemand(true);
    first.tracks.get('video')?.setDemand(true);
    await until(() => (first.tracks.get(CATALOG_TRACK)?.writes.length ?? 0) > 0, 'the first catalog');
    await until(() => (first.tracks.get('video')?.writes.length ?? 0) > 0, 'video on the first generation');

    publisher.rotate();
    await until(() => connections[1]?.tracks.has(CATALOG_TRACK) === true, 'the next generation');
    const next = connections[1] as FakePublisher;
    next.tracks.get(CATALOG_TRACK)?.setDemand(true);
    next.tracks.get('video')?.setDemand(true);
    // The relay drops the old generation's subscription, and the group in progress with it.
    first.tracks.get('video')?.setDemand(false);
    first.tracks.get('video')?.resetGroups();
    await until(() => (next.tracks.get(CATALOG_TRACK)?.writes.length ?? 0) > 0, 'the next catalog');
    await until(() => (next.tracks.get('video')?.writes.length ?? 0) > 0, 'video on the next generation');

    const firstCatalog = catalogOf(first.tracks.get(CATALOG_TRACK)?.writes[0] as Uint8Array, first.namespace);
    const nextCatalog = catalogOf(next.tracks.get(CATALOG_TRACK)?.writes[0] as Uint8Array, next.namespace);
    expect(firstCatalog.tracks[0]?.namespace).toEqual(first.namespace);
    expect(nextCatalog.tracks[0]?.namespace).toEqual(next.namespace);
    expect(next.namespace).not.toEqual(first.namespace);
    // The writer resumes on the next generation at a keyframe, from the same encoder.
    expect(next.tracks.get('video')?.writes[0]?.[0]).toBe(0x65);
    expect(FakeVideoEncoder.instances).toHaveLength(1);
    expect(broadcast.stats.feeds['main']?.video?.rebuilds).toBe(0);
  });
});

describe('publishBroadcast over the relay hub', () => {
  it('publishes a catalog, video and audio a subscriber reads, stamped on one broadcast clock', async () => {
    const hub = createRelayHub();
    cleanup.push(() => hub.destroy());
    const namespace = ['room', 'ada'];
    const publisher = await connectRelayPublisher({
      url: 'https://relay.example.com/moq',
      namespace,
      createTransport: hub.connectPublisher,
    });
    cleanup.push(() => publisher.close());
    const broadcast = start(publishBroadcast(publisher, { video: camera(), audio: microphone() }));
    const subscriber = await connectSupervisedSubscriber({
      url: 'https://relay.example.com/moq',
      createTransport: hub.connectSubscriber,
    });
    cleanup.push(() => subscriber.close());
    let catalog: MsfCatalog | undefined;
    subscriber.want(
      'catalog',
      { namespace, track: CATALOG_TRACK },
      {
        onObject(object: MoqtObject) {
          if (object.status === 'normal') catalog = parseMsfCatalog(object.payload, { catalogNamespace: namespace });
        },
      },
    );
    await until(() => catalog !== undefined, 'the catalog', 3_000);
    expect(catalog?.tracks.map((track) => track.name)).toEqual(['video', 'audio']);
    const video: MoqtObject[] = [];
    const audio: MoqtObject[] = [];
    subscriber.want('video', { namespace, track: 'video' }, { onObject: (object) => video.push(object) });
    subscriber.want('audio', { namespace, track: 'audio' }, { onObject: (object) => audio.push(object) });
    await until(() => video.length >= 3, 'video objects', 3_000);
    const mic = fakes.microphones[0];
    for (let tries = 0; audio.length < 3 && tries < 100; tries++) {
      mic?.push();
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
    expect(audio.length).toBeGreaterThanOrEqual(3);
    const first = video[0] as MoqtObject;
    expect(locVideoConfig(first.properties)).toEqual(AVCC);
    const now = Date.now() * 1000;
    for (const object of [first, audio[0] as MoqtObject]) {
      expect(Math.abs((locTimestampUs(object.properties) ?? 0) - now)).toBeLessThan(5_000_000);
    }
    expect(broadcast.stats.catalogSends).toBeGreaterThan(0);
  });
});
