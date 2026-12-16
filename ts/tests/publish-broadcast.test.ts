/**
 * `publishBroadcast` with fake WebCodecs encoders, fake capture and fake `MediaStreamTrack`s: over a supervised
 * publisher whose generations the test rotates, over a plain fake publisher, and over the in-memory relay hub with a
 * real subscriber reading what it publishes.
 */
import { setFlagsFromString } from 'node:v8';
import { runInNewContext } from 'node:vm';
import {
  type AudioProcessor,
  type BroadcastClock,
  CATALOG_TRACK,
  createBroadcastClock,
  locTimestampUs,
  locTrackProperties,
  locVideoConfig,
  type MsfCatalog,
  parseMsfCatalog,
} from '@caprid/moq-media';
import { connectRelayPublisher, connectSupervisedSubscriber, type MoqtObject } from '@caprid/relay';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { MicrophoneBlock } from '../packages/relay-browser/src/capture-audio.js';
import { createAudioEncoding, supportedOpusConfig } from '../packages/relay-browser/src/encode-audio.js';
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
import { mediaTrackProperties } from '../src/media-track-properties.js';
import type { ConnectRelayPublisherOptions } from '../src/publish.js';
import { superviseRelayPublisher } from '../src/supervised-publisher.js';
import { FakeContext, FakeNode, stubAudioGlobals } from './helpers/fake-audio.js';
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
  /** Output every frame as a keyframe, as Firefox's H.264 encoder does when it is flushed after each. */
  static onlyKeys = false;
  readonly init: VideoEncoderInit;
  readonly description = FakeVideoEncoder.description;
  hold = FakeVideoEncoder.holdOutput;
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
    this.keyFrames.push(options.keyFrame === true);
    const key = options.keyFrame === true || FakeVideoEncoder.onlyKeys;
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

/**
 * An Opus encoder that outputs each 20 ms input as one packet, stamped with the input's timestamp, or as the
 * statics say a browser's encoder does.
 */
class FakeAudioEncoder {
  static instances: FakeAudioEncoder[] = [];
  /** Firefox 155 stamps every packet with the first input’s timestamp when inputs are stamped near the Unix epoch. */
  static stuckTimestamps = false;
  /** Firefox subtracts the encoder's lookahead from every packet after the first. */
  static lookaheadUs = 0;
  /**
   * With DTX asked for, an all-zero input gets no packet, and the next packet is stamped from its input
   * (`keeps-time`, as Firefox does) or at the previous packet's end (`counts-packets`, as Chromium does).
   */
  static dtx: 'off' | 'keeps-time' | 'counts-packets' = 'off';
  /** Hold output until `release()`. */
  static holdOutput = false;
  /** Packets per 20 ms input, as a shorter `frameDuration` makes. */
  static packetsPerInput = 1;
  /** Silent inputs still sent before DTX stops sending, as Chromium sends a few. */
  static dtxHangover = 0;
  static supported: (config: AudioEncoderConfig) => boolean = () => true;
  readonly init: AudioEncoderInit;
  state: CodecState = 'unconfigured';
  encodeQueueSize = 0;
  config: AudioEncoderConfig | undefined;
  #first: number | undefined;
  #inputs = 0;
  #outputs = 0;
  #silentRun = 0;
  #held: (() => void)[] = [];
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
  encode(data: { timestamp: number; data?: Float32Array }) {
    const input = this.#inputs++;
    this.#first ??= data.timestamp;
    const { dtx } = FakeAudioEncoder;
    const usedtx = (this.config as { opus?: { usedtx?: boolean } } | undefined)?.opus?.usedtx === true;
    const silent = data.data?.every((sample) => sample === 0) === true;
    this.#silentRun = silent ? this.#silentRun + 1 : 0;
    if (dtx !== 'off' && usedtx && this.#silentRun > FakeAudioEncoder.dtxHangover) return;
    const packets = FakeAudioEncoder.packetsPerInput;
    const duration = 20_000 / packets;
    for (let packet = 0; packet < packets; packet++) {
      const output = this.#outputs++;
      const timestamp = FakeAudioEncoder.stuckTimestamps
        ? this.#first
        : dtx === 'counts-packets'
          ? this.#first + output * duration
          : (input === 0 ? data.timestamp : data.timestamp - FakeAudioEncoder.lookaheadUs) + packet * duration;
      const chunk = {
        type: 'key',
        timestamp,
        duration,
        byteLength: 3,
        copyTo: (target: Uint8Array) => target.set([0xf8, 0xff, 0xfe]),
      };
      const deliver = () => {
        if (this.state !== 'closed') this.init.output(chunk as unknown as EncodedAudioChunk);
      };
      if (FakeAudioEncoder.holdOutput) this.#held.push(deliver);
      else queueMicrotask(deliver);
    }
  }
  async flush() {
    await new Promise((resolve) => setTimeout(resolve, 0));
  }
  release() {
    for (const output of this.#held.splice(0)) output();
  }
  close() {
    this.state = 'closed';
  }
}

class FakeAudioData {
  readonly timestamp: number;
  readonly numberOfChannels: number;
  readonly data: Float32Array;
  constructor(init: { timestamp: number; numberOfChannels: number; data: Float32Array }) {
    this.timestamp = init.timestamp;
    this.numberOfChannels = init.numberOfChannels;
    this.data = init.data;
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

/** A context that starts suspended, as one made outside a user gesture does, until `resume()`. */
class SuspendedContext extends FakeContext {
  state: AudioContextState = 'suspended';
  resume = vi.fn(async () => {
    this.state = 'running';
  });
}

const cleanup: (() => unknown)[] = [];
beforeEach(() => {
  stubAudioGlobals();
  vi.stubGlobal('AudioContext', SuspendedContext);
  fakes.videos.length = 0;
  fakes.microphones.length = 0;
  FakeVideoEncoder.instances.length = 0;
  FakeVideoEncoder.description = AVCC;
  FakeVideoEncoder.holdOutput = false;
  FakeVideoEncoder.onlyKeys = false;
  FakeAudioEncoder.instances.length = 0;
  FakeAudioEncoder.stuckTimestamps = false;
  FakeAudioEncoder.lookaheadUs = 0;
  FakeAudioEncoder.dtx = 'off';
  FakeAudioEncoder.packetsPerInput = 1;
  FakeAudioEncoder.dtxHangover = 0;
  FakeAudioEncoder.holdOutput = false;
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
    expect(() => publishBroadcast(publisher, { feeds: { screen: {} } })).toThrow(/screen needs/);
    expect(() => publishBroadcast(publisher, { feeds: {} })).toThrow(TypeError);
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
    // Only the DTX probe's encoder so far: the broadcast's starts with the first block.
    const probes = FakeAudioEncoder.instances.length;
    fakes.microphones[0]?.push();
    expect(FakeAudioEncoder.instances).toHaveLength(probes + 1);
    expect(FakeAudioEncoder.instances.at(-1)?.config).toMatchObject({ opus: { application: 'voip', usedtx: true } });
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

  it('groups audio by duration, five 20 ms packets to a 100 ms group, not one group per packet', async () => {
    const { publisher, demand } = plain();
    start(publishBroadcast(publisher, { audio: microphone() }));
    demand('audio');
    await until(() => fakes.microphones[0] !== undefined, 'the microphone');
    fakes.microphones[0]?.push(10);
    await until(() => (publisher.tracks.get('audio')?.writes.length ?? 0) >= 10, 'audio frames');
    expect(publisher.tracks.get('audio')?.groupProperties).toHaveLength(2);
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
    expect(FakeAudioEncoder.instances.at(-1)?.config).toEqual({
      codec: 'opus',
      sampleRate: 48_000,
      numberOfChannels: 2,
      bitrate: 96_000,
    });
  });

  it('resumes the AudioContext it makes, again with each audio track it is given, and never the application’s', async () => {
    const { publisher } = plain();
    const broadcast = publishBroadcast(publisher, { audio: microphone() });
    await until(() => fakes.microphones[0]?.onblock !== undefined, 'capture');
    const context = FakeContext.instances[0] as SuspendedContext;
    expect(context.resume).toHaveBeenCalledTimes(1);
    const feed = broadcast.feed('main');
    await feed?.replace('audio', null);
    // Suspended again, as a browser does with a page in the background.
    context.state = 'suspended';
    await feed?.replace('audio', microphone());
    expect(context.resume).toHaveBeenCalledTimes(2);
    // Interrupted, as Safari reports a context a call took over.
    await feed?.replace('audio', null);
    context.state = 'interrupted' as AudioContextState;
    await feed?.replace('audio', microphone());
    expect(context.resume).toHaveBeenCalledTimes(3);
    await broadcast.close();
    expect(context.close).toHaveBeenCalled();

    const own = new SuspendedContext();
    const second = start(
      publishBroadcast(fakePublisher(['room', 'bo']), { audio: microphone(), audioContext: own as never }),
    );
    await until(() => fakes.microphones[1]?.onblock !== undefined, 'the second capture');
    expect(own.resume).not.toHaveBeenCalled();
    await second.close();
    expect(own.close).not.toHaveBeenCalled();
  });

  it('sizes the video track’s delivery timeouts from the configured keyframe interval', async () => {
    const { publisher } = plain();
    start(publishBroadcast(publisher, { video: camera(), videoEncoding: { keyframeIntervalMs: 500 } }));
    expect(publisher.tracks.get('video')?.options.trackProperties).toEqual([
      ...locTrackProperties(),
      ...mediaTrackProperties('video', { keyframeIntervalUs: 500_000 }),
    ]);
    expect(mediaTrackProperties('video', { keyframeIntervalUs: 500_000 })).not.toEqual(
      mediaTrackProperties('video', { keyframeIntervalUs: 2_000_000 }),
    );
  });

  it('registers nothing that stays when the presence track cannot be registered, or the catalog', () => {
    const taken = fakePublisher(['room', 'ada']);
    taken.registerTrack({ track: 'presence' });
    expect(() => publishBroadcast(taken, { audio: microphone(), presence: { name: 'Ada' } })).toThrow(RangeError);
    expect(taken.tracks.get(CATALOG_TRACK)?.closed).toBe(true);

    const catalogTaken = fakePublisher(['room', 'bo']);
    catalogTaken.registerTrack({ track: CATALOG_TRACK });
    expect(() => publishBroadcast(catalogTaken, { audio: microphone(), presence: { name: 'Bo' } })).toThrow(RangeError);
    expect(catalogTaken.tracks.has('presence')).toBe(false);
  });

  it('adds the audio processor’s current delay to each block’s capture latency', async () => {
    const { publisher, demand } = plain();
    const processor = { node: new FakeNode(), latencyUs: 10_000 } as unknown as AudioProcessor & { latencyUs: number };
    start(
      publishBroadcast(publisher, {
        audio: microphone(),
        audioContext: new FakeContext() as never,
        audioProcessing: processor,
      }),
    );
    demand('audio');
    await until(() => fakes.microphones[0]?.onblock !== undefined, 'capture');
    const sent = () => publisher.tracks.get('audio')?.groupProperties ?? [];
    fakes.microphones[0]?.push();
    await until(() => sent().length === 1, 'the first packet');
    // The application switched the processor's mode: its delay changed with no new track.
    processor.latencyUs = 50_000;
    fakes.microphones[0]?.push();
    await until(() => sent().length === 2, 'the second packet');
    const [first, second] = sent().map(
      (properties) => locTimestampUs(properties as Parameters<typeof locTimestampUs>[0]) as number,
    );
    // 20 ms later in capture, 40 ms more delay: stamped 20 ms earlier.
    expect((second as number) - (first as number)).toBe(-20_000);
  });

  it('sends no audio packet the encoder held at a mute after the unmute', async () => {
    const { publisher, demand } = plain();
    const broadcast = start(publishBroadcast(publisher, { audio: microphone() }));
    demand('audio');
    await until(() => fakes.microphones[0]?.onblock !== undefined, 'capture');
    FakeAudioEncoder.holdOutput = true;
    fakes.microphones[0]?.push();
    const feed = broadcast.feed('main');
    await feed?.replace('audio', null);
    await feed?.replace('audio', microphone());
    // The held packet comes out after the unmute.
    FakeAudioEncoder.instances.at(-1)?.release();
    FakeAudioEncoder.holdOutput = false;
    fakes.microphones[0]?.push();
    await until(() => (broadcast.stats.feeds['main']?.audio?.sent ?? 0) === 1, 'the packet after the unmute');
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(publisher.tracks.get('audio')?.writes).toHaveLength(1);
  });

  for (const [clockName, clock] of [
    ['the default clock', undefined],
    // A coarse clock: the held frame, the mute and the unmute all read the same time.
    ['a clock that does not move', { ...createBroadcastClock(), now: () => 1_800_000_000_000_000 }],
  ] as const) {
    it(`sends no video frame the encoder held at a mute after the unmute, on ${clockName}`, async () => {
      const { publisher, demand } = plain();
      const broadcast = start(publishBroadcast(publisher, { video: camera(), ...(clock ? { clock } : {}) }));
      demand('video');
      const writes = () => publisher.tracks.get('video')?.writes ?? [];
      await until(() => writes().length >= 2, 'video');
      const encoder = FakeVideoEncoder.instances[0] as FakeVideoEncoder;
      encoder.hold = true;
      const encoded = encoder.keyFrames.length;
      await until(() => encoder.keyFrames.length > encoded, 'a held frame');
      const feed = broadcast.feed('main');
      await feed?.replace('video', null);
      const before = writes().length;
      await feed?.replace('video', camera());
      encoder.hold = false;
      // The held delta frame comes out after the unmute; the first frame sent is the unmute's keyframe.
      await encoder.flush();
      await until(() => writes().length > before, 'video after the unmute');
      expect(writes()[before]?.[0]).toBe(0x65);
    });
  }

  it('leaves a closed broadcast unreachable from its publisher and its signal', async () => {
    setFlagsFromString('--expose-gc');
    const gc = runInNewContext('gc') as () => void;
    const fake = fakePublisher(['room', 'ada']);
    // A publisher that outlives the broadcast: its closed never settles. The fake's own tracks go with the fake.
    const closed = new Promise<never>(() => {});
    const publisher = { registerTrack: fake.registerTrack, closed };
    const controller = new AbortController();
    let clock: WeakRef<BroadcastClock> | undefined;
    await (async () => {
      const own = createBroadcastClock();
      clock = new WeakRef(own);
      const broadcast = publishBroadcast(publisher, { audio: microphone(), clock: own, signal: controller.signal });
      await until(() => fakes.microphones[0]?.onblock !== undefined, 'capture');
      await broadcast.close();
    })();
    fake.close();
    fakes.microphones.length = 0;
    FakeAudioEncoder.instances.length = 0;
    for (let round = 0; round < 10 && clock?.deref() !== undefined; round++) {
      await new Promise((resolve) => setTimeout(resolve, 10));
      gc();
    }
    expect(clock?.deref()).toBeUndefined();
    // Both outlive it.
    expect(publisher.closed).toBe(closed);
    expect(controller.signal.aborted).toBe(false);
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

describe('several feeds', () => {
  const presenceOf = (publisher: FakePublisher) =>
    decode(publisher.tracks.get('presence')?.writes.at(-1) as Uint8Array);
  function setup() {
    const publisher = fakePublisher(['room', 'ada']);
    cleanup.push(() => publisher.close());
    for (const track of [CATALOG_TRACK, 'presence']) queueMicrotask(() => publisher.tracks.get(track)?.setDemand(true));
    const catalogs = () => publisher.tracks.get(CATALOG_TRACK)?.writes ?? [];
    const latest = () => catalogOf(catalogs().at(-1) as Uint8Array, publisher.namespace);
    const listed = () => (catalogs().length === 0 ? [] : names(catalogs().at(-1) as Uint8Array));
    return { publisher, catalogs, latest, listed };
  }

  it('adds a feed in its own render group, labelled with its name, and lists it whole', async () => {
    const { publisher, catalogs, latest, listed } = setup();
    const broadcast = start(
      publishBroadcast(publisher, { video: camera(), audio: microphone(), presence: { name: 'Ada' } }),
    );
    await until(() => listed().length === 2, 'the first catalog');
    const before = catalogs().length;
    const screen = broadcast.addFeed('screen', {
      video: camera(1280, 720),
      audio: microphone(),
      audioProfile: 'music',
    });
    expect(broadcast.feed('screen')).toBe(screen);
    expect(broadcast.feeds.map(({ name }) => name)).toEqual(['main', 'screen']);
    expect(screen.media).toEqual({ video: 'on', audio: 'on' });
    await until(() => listed().length === 4, 'the screen in the catalog');
    // Every catalog lists the screen with both of its tracks or not at all.
    for (const bytes of catalogs().slice(before)) expect([2, 4]).toContain(names(bytes).length);
    expect(latest().tracks.map(({ name, label, renderGroup }) => [name, label, renderGroup])).toEqual([
      ['video', 'main', 1],
      ['audio', 'main', 1],
      ['screen-video', 'screen', 2],
      ['screen-audio', 'screen', 2],
    ]);
    await until(
      () => JSON.stringify(presenceOf(publisher)['media'])?.includes('screen') === true,
      'the screen in presence',
    );
    expect(presenceOf(publisher)).toEqual({
      name: 'Ada',
      media: { main: { video: 'on', audio: 'on' }, screen: { video: 'on', audio: 'on' } },
    });
    // Both microphones share the broadcast's clock.
    expect(fakes.microphones[0]?.clock).toBe(fakes.microphones[1]?.clock);
  });

  it('removes a feed from the catalog and presence, closes its tracks, and leaves the others running', async () => {
    const { publisher, listed } = setup();
    const broadcast = start(
      publishBroadcast(publisher, {
        feeds: { screen: { video: camera() }, main: { video: camera(), audio: null } },
        presence: {},
      }),
    );
    await until(() => listed().length === 2, 'the first catalog');
    // `main` comes first whatever order the feeds were given in.
    expect(listed()).toEqual(['video', 'screen-video']);
    publisher.tracks.get('video')?.setDemand(true);
    publisher.tracks.get('screen-video')?.setDemand(true);
    const screen = broadcast.feed('screen');
    await until(() => (publisher.tracks.get('screen-video')?.writes.length ?? 0) > 0, 'screen video');
    await broadcast.removeFeed('screen');
    expect(publisher.tracks.get('screen-video')?.closed).toBe(true);
    expect(fakes.videos.filter(({ closed }) => closed)).toHaveLength(1);
    expect(broadcast.feed('screen')).toBeUndefined();
    await until(() => listed().length === 1, 'the catalog without the screen');
    await until(() => JSON.stringify(presenceOf(publisher)['media'])?.includes('screen') === false, 'presence');
    const sent = publisher.tracks.get('video')?.writes.length ?? 0;
    await until(() => (publisher.tracks.get('video')?.writes.length ?? 0) > sent, 'camera video going on');
    await expect(screen?.replace('video', camera())).rejects.toThrow(/removed/);
    await broadcast.removeFeed('screen');
    expect(broadcast.stats.feeds).not.toHaveProperty('screen');
  });

  it('never reuses a name or a render group: a feed added again publishes the next revision', async () => {
    const { publisher, latest, listed } = setup();
    const broadcast = start(publishBroadcast(publisher, { video: camera() }));
    await until(() => listed().length === 1, 'the first catalog');
    broadcast.addFeed('screen', { video: camera(), audio: microphone() });
    await until(() => listed().length === 3, 'the screen');
    // Not awaited: the new tracks register while the old ones still close.
    void broadcast.removeFeed('screen');
    broadcast.addFeed('screen', { video: camera() });
    broadcast.addFeed('slides', { video: camera() });
    await until(() => listed().length === 3 && listed().includes('slides-video'), 'both');
    expect(latest().tracks.map(({ name, renderGroup }) => [name, renderGroup])).toEqual([
      ['video', 1],
      ['screen-video-2', 2],
      ['slides-video', 3],
    ]);
    expect(broadcast.feed('screen')?.stats.video).toMatchObject({ track: 'screen-video-2', revision: 2 });
    void broadcast.removeFeed('screen');
    broadcast.addFeed('screen', { audio: microphone() });
    await until(() => listed().includes('screen-audio-2'), 'the second screen audio');
    // An encoder whose decoding changes takes the next number of the same count.
    void broadcast.removeFeed('main');
    broadcast.addFeed('main', { video: camera() });
    await until(() => listed()[0] === 'video-2', 'main again, first');
    FakeVideoEncoder.description = OTHER_AVCC;
    FakeVideoEncoder.instances.at(-1)?.fail();
    publisher.tracks.get('video-2')?.setDemand(true);
    await until(() => listed()[0] === 'video-3', 'the revision after that');
  });

  it('stays open with no feed, saying so in an empty catalog', async () => {
    const { publisher, listed, catalogs } = setup();
    const broadcast = start(publishBroadcast(publisher, { video: camera() }));
    await until(() => listed().length === 1, 'the first catalog');
    await broadcast.removeFeed('main');
    await until(() => listed().length === 0, 'the empty catalog');
    expect(decode(catalogs().at(-1) as Uint8Array)).not.toHaveProperty('isComplete');
    expect(broadcast.feeds).toEqual([]);
    broadcast.addFeed('screen', { video: camera() });
    await until(() => listed()[0] === 'screen-video', 'a feed again');
  });

  it('says so in an empty catalog too when the last feed leaves before the first one', async () => {
    const { publisher, listed, catalogs } = setup();
    const broadcast = start(publishBroadcast(publisher, { video: null }));
    await broadcast.removeFeed('main');
    await until(() => catalogs().length > 0, 'the empty catalog');
    expect(listed()).toEqual([]);
    await broadcast.close();
    expect(decode(catalogs().at(-1) as Uint8Array)).toHaveProperty('isComplete', true);
  });

  it('refuses a bad feed name, one in use, and a feed it cannot publish, registering nothing', async () => {
    const { publisher } = setup();
    const broadcast = start(publishBroadcast(publisher, { video: camera() }));
    const registered = publisher.tracks.size;
    for (const name of ['', 'Screen', 'my-screen', '42', 'video', 'audio', 'é', 'a b', 'screen\n']) {
      expect(() => broadcast.addFeed(name, { video: camera() }), name).toThrow(RangeError);
      expect(() => publishBroadcast(publisher, { feeds: { [name]: { video: camera() } } }), name).toThrow(RangeError);
    }
    expect(() => broadcast.addFeed('main', { video: camera() })).toThrow(/already/);
    expect(() => broadcast.addFeed('screen', {})).toThrow(TypeError);
    expect(() => broadcast.addFeed('screen', { video: microphone() })).toThrow(TypeError);
    expect(() => broadcast.addFeed('screen', { video: camera(), videoEncoding: { codec: 'vp8' } })).toThrow(RangeError);
    expect(publisher.tracks.size).toBe(registered);
    expect(broadcast.feeds).toHaveLength(1);
    // A track the publisher refuses: the one registered before it closes again.
    publisher.registerTrack({ track: 'screen-audio' });
    expect(() => broadcast.addFeed('screen', { video: camera(), audio: microphone() })).toThrow(RangeError);
    await until(() => publisher.tracks.get('screen-video')?.closed === true, 'the video track closed');
    expect(broadcast.feed('screen')).toBeUndefined();
    // Digits are fine beside a letter, and so is a property every object has.
    expect(broadcast.addFeed('cam2', { video: null }).name).toBe('cam2');
    expect(broadcast.addFeed('constructor', { video: null }).name).toBe('constructor');
    await broadcast.close();
    expect(() => broadcast.addFeed('late', { video: camera() })).toThrow(/closed/);
  });

  it('drops a feed that fails and keeps the others; the only feed’s failure ends the broadcast', async () => {
    const { publisher, listed } = setup();
    const events: PublishEvent[] = [];
    const broadcast = start(publishBroadcast(publisher, { video: camera(), onEvent: (event) => events.push(event) }));
    let ended = false;
    void broadcast.closed.then(() => {
      ended = true;
    });
    await until(() => listed().length === 1, 'the first catalog');
    const supported = vi
      .spyOn(FakeVideoEncoder, 'isConfigSupported')
      .mockImplementation(async (config) => ({ supported: config.width < 3840, config }));
    broadcast.addFeed('screen', { video: camera(3840, 2160) });
    await until(() => events.length === 1, 'the failure');
    expect(events[0]).toMatchObject({ type: 'feed-failed', feed: 'screen', kind: 'video' });
    expect(broadcast.feeds.map(({ name }) => name)).toEqual(['main']);
    expect(listed()).toEqual(['video']);
    expect(ended).toBe(false);
    // A track of the wrong kind is the caller's mistake, and fails nothing.
    await expect(broadcast.feed('main')?.replace('video', microphone())).rejects.toThrow(TypeError);
    expect(broadcast.feeds).toHaveLength(1);
    await broadcast.removeFeed('main');
    broadcast.addFeed('screen', { video: camera(3840, 2160) });
    expect((await broadcast.closed).error).toMatchObject({ name: 'NotSupportedError' });
    supported.mockRestore();
  });

  it('holds the first catalog for a kind added while it waits for another feed', async () => {
    const { publisher, catalogs, listed } = setup();
    const gate = () => {
      let resolve!: () => void;
      const promise = new Promise<void>((done) => {
        resolve = done;
      });
      return { promise, resolve };
    };
    const gates = { video: gate(), audio: gate() };
    const video = vi.spyOn(FakeVideoEncoder, 'isConfigSupported').mockImplementation(async (config) => {
      if (config.width === 1280) await gates.video.promise;
      return { supported: true, config };
    });
    const audio = vi.spyOn(FakeAudioEncoder, 'isConfigSupported').mockImplementation(async (config) => {
      await gates.audio.promise;
      return { supported: true, config };
    });
    const broadcast = start(
      publishBroadcast(publisher, { feeds: { main: { video: camera() }, screen: { video: camera(1280, 720) } } }),
    );
    // The camera is ready and the screen is not, when the microphone comes.
    await new Promise((resolve) => setTimeout(resolve, 50));
    void broadcast.feed('main')?.replace('audio', microphone());
    gates.video.resolve();
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(catalogs()).toHaveLength(0);
    gates.audio.resolve();
    await until(() => listed().length > 0, 'the first catalog');
    expect(listed()).toEqual(['video', 'audio', 'screen-video']);
    video.mockRestore();
    audio.mockRestore();
  });

  it('goes out without a feed that is slow to start, and lists it when it is known', async () => {
    const { listed, publisher } = setup();
    const broadcast = start(publishBroadcast(publisher, { video: camera() }));
    await until(() => listed().length === 1, 'the first catalog');
    FakeVideoEncoder.holdOutput = true;
    broadcast.addFeed('screen', { video: camera(), audio: microphone() });
    await new Promise((resolve) => setTimeout(resolve, 60));
    expect(listed()).toEqual(['video']);
    await until(() => listed().length > 1, 'the screen', 4_000);
  });
});

describe('audio timestamps', () => {
  for (const [browser, lookaheadUs] of [
    ['an encoder without lookahead', 0],
    ['Firefox', 6_500],
  ] as const) {
    it(`follow the input sample count across DTX silence, as ${browser} stamps packets`, async () => {
      FakeAudioEncoder.lookaheadUs = lookaheadUs;
      FakeAudioEncoder.dtx = 'keeps-time';
      const timeline = createBroadcastClock().sourceTimeline();
      const stamps: number[] = [];
      const encoding = createAudioEncoding({
        config: voiceEncoderConfig,
        onFrame: (frame) => stamps.push(locTimestampUs(frame.properties) as number),
        onError(error) {
          throw error;
        },
      });
      // 100 ms of tone, 200 ms of silence the encoder sends nothing for, 100 ms of tone.
      for (let block = 0; block < 20; block++) {
        encoding.encode({
          samples: new Float32Array(960).fill(block >= 5 && block < 15 ? 0 : 0.25),
          channels: 1,
          sampleRate: 48_000,
          contextUs: 5_000_000 + block * 20_000,
          timeline,
          captureLatencyUs: 0,
        });
      }
      await until(() => stamps.length === 10, 'the packets');
      encoding.close();
      const expected = [0, 1, 2, 3, 4, 15, 16, 17, 18, 19].map((block) => block * 20_000);
      const offsets = stamps.map((stamp) => stamp - (stamps[0] as number));
      for (const [index, offset] of offsets.entries()) {
        expect(Math.abs(offset - (expected[index] as number))).toBeLessThanOrEqual(lookaheadUs);
      }
    });
  }

  it('keep DTX where the encoder stamps the packet after a silence from its input', async () => {
    FakeAudioEncoder.dtx = 'keeps-time';
    FakeAudioEncoder.lookaheadUs = 6_500;
    expect(await supportedOpusConfig(voiceEncoderConfig, 48_000)).toMatchObject({ opus: { usedtx: true } });
  });

  it('turn DTX off where the encoder counts packets, also with several packets per input', async () => {
    FakeAudioEncoder.dtx = 'counts-packets';
    FakeAudioEncoder.packetsPerInput = 4;
    // More packets than inputs in all: a count of them would pass.
    FakeAudioEncoder.dtxHangover = 10;
    const short = { ...voiceEncoderConfig, opus: { ...voiceEncoderConfig.opus, frameDuration: 5_000 } };
    expect(await supportedOpusConfig(short, 48_000)).toMatchObject({ opus: { frameDuration: 5_000, usedtx: false } });
  });

  it('turn DTX off where the encoder stamps packets by counting them, as Chromium does', async () => {
    FakeAudioEncoder.dtx = 'counts-packets';
    expect(await supportedOpusConfig(voiceEncoderConfig, 48_000)).toMatchObject({
      opus: { application: 'voip', usedtx: false },
    });
    // The broadcast encodes with it.
    const publisher = fakePublisher(['room', 'ada']);
    cleanup.push(() => publisher.close());
    start(publishBroadcast(publisher, { audio: microphone() }));
    await until(() => fakes.microphones[0]?.onblock !== undefined, 'capture');
    fakes.microphones[0]?.push();
    expect(FakeAudioEncoder.instances.at(-1)?.config).toMatchObject({ opus: { usedtx: false } });
  });
});

describe('publishBroadcast keyframes', () => {
  /** A broadcast whose decoding is known, with an encoder that holds its output and the relay about to subscribe. */
  async function held() {
    const publisher = fakePublisher(['room', 'ada']);
    cleanup.push(() => publisher.close());
    const broadcast = start(publishBroadcast(publisher, { video: camera() }));
    await until(() => broadcast.stats.feeds['main']?.video?.track === 'video', 'the video decoding');
    const track = publisher.tracks.get('video') as FakeTrackRecord;
    const encoder = FakeVideoEncoder.instances[0] as FakeVideoEncoder;
    encoder.hold = true;
    return { publisher, broadcast, track, encoder, before: encoder.keyFrames.length };
  }
  type FakeTrackRecord = NonNullable<ReturnType<FakePublisher['tracks']['get']>>;
  const frames = (encoder: FakeVideoEncoder, count: number) =>
    until(() => encoder.keyFrames.length >= count, `${count} frames encoded`);
  const keysIn = (encoder: FakeVideoEncoder, from = 0) => encoder.keyFrames.slice(from).filter(Boolean).length;

  it('asks for one keyframe while the encoder still holds it, and opens one group', async () => {
    const { track, encoder, before } = await held();
    track.setDemand(true);
    await frames(encoder, before + 4);
    expect(encoder.keyFrames.slice(before, before + 4)).toEqual([true, false, false, false]);
    encoder.hold = false;
    await encoder.flush();
    await until(() => track.writes.length >= 6, 'video');
    expect(track.groupProperties).toHaveLength(1);
    expect(keysIn(encoder, before)).toBe(1);
  });

  it('asks for one more when the encoder fails with the keyframe in it', async () => {
    const { track, encoder, before } = await held();
    track.setDemand(true);
    await frames(encoder, before + 2);
    encoder.fail();
    await until(() => FakeVideoEncoder.instances.length === 2, 'a rebuilt encoder');
    await until(() => track.writes.length >= 3, 'video from the rebuilt encoder');
    const rebuilt = FakeVideoEncoder.instances[1] as FakeVideoEncoder;
    expect(rebuilt.keyFrames[0]).toBe(true);
    expect([keysIn(encoder, before), keysIn(rebuilt), track.groupProperties.length]).toEqual([1, 1, 1]);
  });

  it('asks for one more after an unmute, when the mute discarded the keyframe in the encoder', async () => {
    const { broadcast, track, encoder, before } = await held();
    track.setDemand(true);
    await frames(encoder, before + 2);
    await broadcast.feed('main')?.replace('video', null);
    const muted = encoder.keyFrames.length;
    await broadcast.feed('main')?.replace('video', camera());
    await frames(encoder, muted + 2);
    expect(encoder.keyFrames.slice(muted, muted + 2)).toEqual([true, false]);
    encoder.hold = false;
    await encoder.flush();
    await until(() => track.writes.length >= 3, 'video after the unmute');
    expect([keysIn(encoder, before), track.groupProperties.length]).toEqual([2, 1]);
  });

  it('asks for one more when demand returns, when the keyframe came out with no demand', async () => {
    const { track, encoder, before } = await held();
    track.setDemand(true);
    await frames(encoder, before + 2);
    track.setDemand(false);
    encoder.hold = false;
    await encoder.flush();
    expect(track.writes).toHaveLength(0);
    const idle = encoder.keyFrames.length;
    encoder.hold = true;
    track.setDemand(true);
    await frames(encoder, idle + 2);
    expect(encoder.keyFrames.slice(idle, idle + 2)).toEqual([true, false]);
    encoder.hold = false;
    await encoder.flush();
    await until(() => track.writes.length >= 3, 'video once demand returned');
    expect([keysIn(encoder, before), track.groupProperties.length]).toEqual([2, 1]);
  });

  it('asks for one when a relay subscription replaces the one whose group the last keyframe opened', async () => {
    const { track, encoder, before } = await held();
    encoder.hold = false;
    track.setDemand(true);
    await until(() => track.writes.length >= 2, 'video');
    encoder.hold = true;
    const replaced = encoder.keyFrames.length;
    track.resetGroups();
    track.setDemand(true);
    await frames(encoder, replaced + 4);
    expect(keysIn(encoder, replaced)).toBe(1);
    // Within a frame or two of the new subscription, not at the end of the interval.
    expect(encoder.keyFrames.slice(replaced, replaced + 2)).toContain(true);
    encoder.hold = false;
    await encoder.flush();
    await until(() => track.groupProperties.length === 2, 'a group for the new subscription');
    expect(keysIn(encoder, before)).toBe(2);
  });

  it('keeps the keyframes an encoder makes on its own in the open group', async () => {
    const { track, encoder } = await held();
    encoder.hold = false;
    FakeVideoEncoder.onlyKeys = true;
    track.setDemand(true);
    await until(() => track.writes.length >= 6, 'video');
    expect(track.groupProperties).toHaveLength(1);
    expect(track.writes.every((bytes) => bytes[0] === 0x65)).toBe(true);
    // A new subscription needs a group, which the encoder's next keyframe opens.
    track.resetGroups();
    track.setDemand(true);
    await until(() => track.groupProperties.length === 2, 'a group for the new subscription');
  });

  it('keeps a schedule for each feed, and starts a feed added again on a new one', async () => {
    const { publisher, broadcast, encoder } = await held();
    encoder.hold = false;
    const main = publisher.tracks.get('video') as FakeTrackRecord;
    main.setDemand(true);
    await until(() => main.writes.length >= 2, 'video');
    encoder.hold = true;
    for (const [index, added] of ['screen', 'screen again'].entries()) {
      const mainFrom = encoder.keyFrames.length;
      const tracks = publisher.tracks.size;
      broadcast.addFeed('screen', { video: camera() });
      await until(() => FakeVideoEncoder.instances.length === index + 2, `an encoder for the ${added}`);
      const own = FakeVideoEncoder.instances[index + 1] as FakeVideoEncoder;
      await until(() => broadcast.stats.feeds['screen']?.video?.track !== undefined, 'its decoding');
      expect(publisher.tracks.size).toBe(tracks + 1);
      const track = [...publisher.tracks.values()].at(-1) as FakeTrackRecord;
      own.hold = true;
      const from = own.keyFrames.length;
      track.setDemand(true);
      await frames(own, from + 4);
      expect(own.keyFrames.slice(from, from + 4)).toEqual([true, false, false, false]);
      own.hold = false;
      await own.flush();
      await until(() => track.writes.length >= 4, 'its video');
      expect(track.groupProperties).toHaveLength(1);
      // The screen's demand asks nothing of the camera's encoder.
      expect(keysIn(encoder, mainFrom)).toBe(0);
      await broadcast.removeFeed('screen');
    }
  });
});

describe('publishBroadcast across generations', () => {
  it('asks for one keyframe when the track moves to a new generation with one in the encoder', async () => {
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
    const broadcast = start(publishBroadcast(publisher, { video: camera() }));
    await until(() => broadcast.stats.feeds['main']?.video?.track === 'video', 'the video decoding');
    const encoder = FakeVideoEncoder.instances[0] as FakeVideoEncoder;
    encoder.hold = true;
    const before = encoder.keyFrames.length;
    connections[0]?.tracks.get('video')?.setDemand(true);
    await until(() => encoder.keyFrames.length >= before + 2, 'a keyframe in the encoder');

    publisher.rotate();
    await until(() => connections[1]?.tracks.has('video') === true, 'the next generation');
    const next = connections[1]?.tracks.get('video');
    next?.setDemand(true);
    connections[0]?.tracks.get('video')?.setDemand(false);
    const moved = encoder.keyFrames.length;
    await until(() => encoder.keyFrames.length >= moved + 3, 'frames after the move');
    expect(encoder.keyFrames.slice(before).filter(Boolean)).toHaveLength(1);
    encoder.hold = false;
    await encoder.flush();
    await until(() => (next?.writes.length ?? 0) >= 3, 'video on the next generation');
    expect(next?.writes[0]?.[0]).toBe(0x65);
    expect(next?.groupProperties).toHaveLength(1);
  });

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
