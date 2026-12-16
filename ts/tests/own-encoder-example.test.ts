import { type BroadcastClock, createBroadcastClock, LOC_TIMESTAMP, LOC_VIDEO_CONFIG } from '@caprid/moq-media';
import type { PublishProperty, RelayPublisher, RelayTrackWriter } from '@caprid/relay';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { publishCanvas } from '../examples/own-encoder/publish-canvas.js';
import { NO_DELIVERY_TIMEOUTS } from '../src/delivery-timeouts.js';
import { createSettlingGroups } from '../src/settling-groups.js';
import { superviseRelayPublisher } from '../src/supervised-publisher.js';
import { typedRegister } from '../src/typed-track.js';
import { createWriteSlot } from '../src/write-slot.js';

vi.mock('@caprid/relay', async () => import('../src/index.js'));
vi.mock('@caprid/relay/media', async () => import('../src/media.js'));

const description = Uint8Array.from(Buffer.from('0142c014ffe1000a6742c014da05067e784001000468ce3c80', 'hex'));
const decoderConfig = { codec: 'avc1.42001f', codedWidth: 640, codedHeight: 360, description };
const canvas = { width: 640, height: 360 } as HTMLCanvasElement;

class TestFrame {
  close = vi.fn();
  timestamp: number;
  constructor(_canvas: unknown, { timestamp }: VideoFrameInit) {
    this.timestamp = timestamp ?? 0;
    frames.push(this);
  }
}
const frames: TestFrame[] = [];
class TestEncoder {
  static instance: TestEncoder;
  static decoderConfig: VideoDecoderConfig = decoderConfig;
  static isConfigSupported = vi.fn(async () => ({ supported: true }));
  state = 'unconfigured';
  encodeQueueSize = 0;
  config?: VideoEncoderConfig;
  close = vi.fn(() => {
    this.state = 'closed';
  });
  configure(config: VideoEncoderConfig) {
    this.config = config;
    this.state = 'configured';
  }
  first = true;
  readonly callbacks: VideoEncoderInit;
  constructor(callbacks: VideoEncoderInit) {
    this.callbacks = callbacks;
    TestEncoder.instance = this;
  }
  encode(frame: TestFrame, { keyFrame }: VideoEncoderEncodeOptions) {
    const bytes = new Uint8Array([0, 0, 0, 1, keyFrame ? 0x65 : 0x41]);
    this.callbacks.output(
      {
        type: keyFrame ? 'key' : 'delta',
        timestamp: frame.timestamp,
        duration: null,
        byteLength: bytes.length,
        copyTo(destination) {
          if (!ArrayBuffer.isView(destination)) throw new Error('Expected an output view');
          new Uint8Array(destination.buffer, destination.byteOffset, destination.byteLength).set(bytes);
        },
      },
      this.first ? { decoderConfig: TestEncoder.decoderConfig } : undefined,
    );
    this.first = false;
  }
}

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval', 'performance'] });
  vi.stubGlobal('VideoEncoder', TestEncoder);
  vi.stubGlobal('VideoFrame', TestFrame);
  frames.length = 0;
  TestEncoder.isConfigSupported.mockResolvedValue({ supported: true });
});
afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

function recordingPublisher(
  options: {
    namespace?: string[];
    stallVideo?: boolean;
    failTrack?: string;
    initialDemand?: boolean;
    stallCatalog?: boolean;
  } = {},
) {
  type RecordedObject = { bytes: Uint8Array; properties: readonly PublishProperty[] };
  const tracks = new Map<
    string,
    {
      writer: RelayTrackWriter;
      objects: RecordedObject[][];
      demand: (value: boolean) => void;
      aborted: number;
      finished: number;
    }
  >();
  let disconnect = (_value: { error?: Error }) => {};
  const closed = new Promise<{ error?: Error }>((resolve) => {
    disconnect = resolve;
  });
  const settlingGroups = createSettlingGroups();
  const publisher: RelayPublisher = {
    announced: Promise.resolve(),
    expiresAt: undefined,
    framing: 'webtransport',
    closed,
    close: vi.fn(async () => {}),
    [Symbol.asyncDispose]: () => publisher.close(),
    registerStoredTrack() {
      throw new Error('the example fakes serve no stored tracks');
    },
    serveNamespace() {
      throw new Error('the example fakes serve no namespaces');
    },
    registerTrack: typedRegister(({ track }) => {
      const objects: RecordedObject[][] = [];
      let alias = 1;
      const slot = createWriteSlot({
        namespace: options.namespace ?? ['test'],
        settlingGroups,
        namespaceSolicited: () => true,
        assertOpen() {},
        endTrack() {},
        writeTimeoutMs: 10000,
        trackTimeouts: NO_DELIVERY_TIMEOUTS,
        subscriberTimeouts: () => NO_DELIVERY_TIMEOUTS,
        async openSubgroup(_alias, groupId) {
          const group: RecordedObject[] = [];
          objects.push(group);
          let rejectWrite: ((error: unknown) => void) | undefined;
          let finished = false;
          const fin = async () => {
            if (!finished) {
              finished = true;
              record.finished++;
            }
          };
          return {
            groupId,
            async writeObject(object) {
              if (options.failTrack === track) throw new Error(`${track} failed`);
              if ((options.stallVideo && track === 'video') || (options.stallCatalog && track === 'catalog')) {
                await new Promise<void>((_resolve, reject) => {
                  rejectWrite = reject;
                });
              }
              group.push({ bytes: object.payload.slice(), properties: object.properties ?? [] });
            },
            fin,
            handOverFin: fin,
            abort(reason) {
              if (!finished) {
                finished = true;
                record.aborted++;
                rejectWrite?.(reason);
              }
            },
          };
        },
      });
      const record = {
        writer: slot.writer,
        objects,
        aborted: 0,
        finished: 0,
        demand(value: boolean) {
          slot.bind(value ? ++alias : undefined);
        },
      };
      if (track !== 'video' || options.initialDemand !== false) slot.bind(alias);
      tracks.set(track, record);
      return slot.writer;
    }),
  };
  return { publisher, tracks, disconnect };
}

function run(
  options: Parameters<typeof recordingPublisher>[0] = {},
  clock: BroadcastClock = testClock(),
  encoderConfig: VideoDecoderConfig = decoderConfig,
) {
  TestEncoder.decoderConfig = encoderConfig;
  const recorded = recordingPublisher(options);
  const stop = new AbortController();
  const result = publishCanvas(canvas, recorded.publisher, { signal: stop.signal, clock });
  return { ...recorded, stop, result };
}

/** A broadcast clock pinned at epoch 0, so timestamps count from its origin and read as the test's own times. */
const testClock = () => createBroadcastClock({ originEpochUs: 0 });

const timestampsOf = (groups: { properties: readonly PublishProperty[] }[][]) =>
  groups.map((group) => group.map(({ properties }) => properties.find(({ type }) => type === LOC_TIMESTAMP)?.value));

it('publishes native encoder output and retained config in keyframe groups, then releases resources', async () => {
  const session = run();
  const completion = expect(session.result).rejects.toThrow('Stopped');
  await vi.advanceTimersByTimeAsync(2100);
  const video = session.tracks.get('video')!;
  expect(video.objects.length).toBe(2);
  expect(video.finished).toBe(1);
  for (const group of video.objects) {
    expect(group[0]!.bytes).toEqual(new Uint8Array([0, 0, 0, 1, 0x65]));
    expect(group[0]!.properties).toContainEqual({ type: LOC_VIDEO_CONFIG, value: description });
    for (const frame of group.slice(1)) {
      expect(frame.bytes[4]).toBe(0x41);
      expect(frame.properties.some((property) => property.type === LOC_VIDEO_CONFIG)).toBe(false);
    }
  }
  expect(video.objects[0]![1]!.properties).toContainEqual({ type: LOC_TIMESTAMP, value: 33000 });
  const catalog = session.tracks.get('catalog')!;
  const document = JSON.parse(new TextDecoder().decode(catalog.objects[0]![0]!.bytes));
  expect(document.initDataList[0].data).toBe(Buffer.from(description).toString('base64'));
  expect(document.tracks[0]).toMatchObject({ bitrate: 1_500_000, framerate: 30 });
  catalog.demand(true); // replacement subscriptions also need the catalog
  await vi.advanceTimersByTimeAsync(0);
  expect(catalog.objects).toHaveLength(2);
  session.stop.abort(new Error('Stopped'));
  await completion;
  expect([...session.tracks.values()].every(({ writer }) => writer.closed)).toBe(true);
  expect(TestEncoder.instance.close).toHaveBeenCalled();
  expect(frames.every((frame) => frame.close.mock.calls.length === 1)).toBe(true);
  expect(session.publisher.close).not.toHaveBeenCalled();
});

it('resets on a demand gap between frames and resumes with a keyframe', async () => {
  const session = run();
  const completion = expect(session.result).rejects.toThrow('Stopped');
  await vi.advanceTimersByTimeAsync(34);
  const video = session.tracks.get('video')!;
  video.demand(false);
  await vi.advanceTimersByTimeAsync(0);
  video.demand(true);
  await vi.advanceTimersByTimeAsync(34);
  expect(video.aborted).toBe(1);
  expect(video.objects).toHaveLength(2);
  expect(video.objects[1]![0]!.bytes[4]).toBe(0x65);
  session.stop.abort(new Error('Stopped'));
  await completion;
});

it.each(['video', 'catalog'])('keeps publishing through %s write failures', async (failTrack) => {
  const session = run({ failTrack });
  let settled = false;
  const completion = session.result.finally(() => {
    settled = true;
  });
  completion.catch(() => {});
  // A failed group is an interruption the frame writer absorbs; the services retry while demand lasts.
  await vi.advanceTimersByTimeAsync(2100);
  expect(settled).toBe(false);
  expect(TestEncoder.instance.state).toBe('configured');
  const healthy = failTrack === 'video' ? 'catalog' : 'video';
  expect(session.tracks.get(healthy)!.objects.length).toBeGreaterThan(0);
  session.stop.abort(new Error('Stopped'));
  await expect(completion).rejects.toThrow('Stopped');
  expect([...session.tracks.values()].every(({ writer }) => writer.closed)).toBe(true);
  expect(TestEncoder.instance.close).toHaveBeenCalled();
});

it.each(['video', 'catalog'])('stops and cleans up when the %s track ends between frames', async (name) => {
  const session = run();
  const completion = expect(session.result).rejects.toThrow('track ended');
  await vi.advanceTimersByTimeAsync(100);
  session.tracks.get(name)!.writer.close();
  await vi.advanceTimersByTimeAsync(34);
  await completion;
  expect([...session.tracks.values()].every(({ writer }) => writer.closed)).toBe(true);
  expect(TestEncoder.instance.close).toHaveBeenCalled();
});

it('drops a burst the stalled transport cannot take, asks for a keyframe, and keeps publishing', async () => {
  const encode = TestEncoder.prototype.encode;
  let calls = 0;
  vi.spyOn(TestEncoder.prototype, 'encode').mockImplementation(function (this: TestEncoder, frame, options) {
    // The second capture comes out as a burst of ten deltas while the first group's keyframe is stalled.
    const burst = ++calls === 2 ? 10 : 1;
    for (let i = 0; i < burst; i++) encode.call(this, frame, burst > 1 ? { keyFrame: false } : options);
  });
  const keyFrames: boolean[] = [];
  const encodeSpy = vi.mocked(TestEncoder.prototype.encode);
  const session = run({ stallVideo: true });
  let settled = false;
  const completion = session.result.finally(() => {
    settled = true;
  });
  completion.catch(() => {});
  await vi.advanceTimersByTimeAsync(400);
  for (const [, options] of encodeSpy.mock.calls) keyFrames.push(Boolean(options?.keyFrame));
  expect(settled).toBe(false);
  // Eight deltas wait behind the stalled keyframe and the ninth overflows: the group and its backlog are dropped.
  const video = session.tracks.get('video')!;
  expect(video.aborted).toBe(1);
  // The writer asked for a keyframe at once, instead of waiting out the 1 s interval.
  expect(keyFrames.slice(0, 3)).toEqual([true, false, true]);
  // Capture waits while frames are waiting, so a stall costs encoded frames, not an unbounded queue of them.
  expect(frames.length).toBeLessThan(5);
  session.stop.abort(new Error('Stopped'));
  await expect(completion).rejects.toThrow('Stopped');
});

it('cancels a stalled video write and preserves the caller abort reason', async () => {
  const session = run({ stallVideo: true });
  const reason = new Error('Stop stalled write');
  const completion = expect(session.result).rejects.toBe(reason);
  await vi.advanceTimersByTimeAsync(34);
  session.stop.abort(reason);
  await completion;
});

it('stops when the encoder reports an error or the publisher disconnects', async () => {
  for (const source of ['encoder', 'publisher']) {
    const session = run();
    const reason = new DOMException(`${source} stopped`);
    const completion = expect(session.result).rejects.toBe(reason);
    await vi.advanceTimersByTimeAsync(0);
    if (source === 'encoder') TestEncoder.instance.callbacks.error(reason);
    else session.disconnect({ error: reason });
    await completion;
    expect([...session.tracks.values()].every(({ writer }) => writer.closed)).toBe(true);
  }
});

it('rejects unsupported encoding and pre-aborted calls before registering tracks', async () => {
  TestEncoder.isConfigSupported.mockResolvedValue({ supported: false });
  const session = run();
  await expect(session.result).rejects.toThrow('cannot encode');
  expect(session.tracks.size).toBe(0);
  const signal = AbortSignal.abort(new Error('Already stopped'));
  await expect(publishCanvas(canvas, session.publisher, { signal })).rejects.toThrow('Already stopped');
  expect(session.tracks.size).toBe(0);
});

it('closes the catalog track when the video track cannot be registered', async () => {
  const { publisher, tracks } = recordingPublisher();
  const taken: typeof publisher = {
    ...publisher,
    registerTrack: typedRegister((options) => {
      if (options.track === 'video') throw new Error('video is registered already');
      return publisher.registerTrack(options);
    }),
  };
  const signal = new AbortController().signal;
  await expect(publishCanvas(canvas, taken, { signal })).rejects.toThrow('registered already');
  expect(tracks.get('catalog')?.writer.closed).toBe(true);
});

it('stops on decoder configuration changes instead of publishing a stale catalog', async () => {
  const session = run();
  const completion = expect(session.result).rejects.toThrow('configuration changed');
  await vi.advanceTimersByTimeAsync(0);
  const output = TestEncoder.instance.callbacks.output;
  TestEncoder.instance.callbacks.output = (chunk) =>
    output(chunk, { decoderConfig: { ...decoderConfig, description: Uint8Array.of(...description, 0) } });
  await vi.advanceTimersByTimeAsync(34);
  await completion;
  expect(session.tracks.get('catalog')!.objects).toHaveLength(1);
  expect(session.tracks.get('video')!.objects[0]).toHaveLength(1);
});

it('skips capture while transport is stalled instead of filling the encoded queue', async () => {
  const session = run({ stallVideo: true });
  const completion = session.result.catch((error) => error);
  try {
    await vi.advanceTimersByTimeAsync(400);
    expect(TestEncoder.instance.state).toBe('configured');
    expect(frames.length).toBeLessThanOrEqual(2);
  } finally {
    session.stop.abort(new Error('Stopped'));
    await completion;
  }
});

it.each(['idle', 'writing'] as const)('recovers a replaced video subscription while %s', async (phase) => {
  const options = { stallVideo: phase === 'writing' };
  const session = run(options);
  const completion = session.result.catch((error) => error);
  try {
    await vi.advanceTimersByTimeAsync(34);
    const video = session.tracks.get('video')!;
    options.stallVideo = false;
    video.demand(true);
    await vi.advanceTimersByTimeAsync(100);
    expect(TestEncoder.instance.state).toBe('configured');
    expect(video.objects).toHaveLength(2);
    expect(video.objects[1]![0]!.bytes[4]).toBe(0x65);
  } finally {
    session.stop.abort(new Error('Stopped'));
    await completion;
  }
});

it('serves a replacement catalog subscription after its previous write is interrupted', async () => {
  const options = { stallCatalog: true };
  const session = run(options);
  const completion = session.result.catch((error) => error);
  try {
    await vi.advanceTimersByTimeAsync(34);
    const catalog = session.tracks.get('catalog')!;
    options.stallCatalog = false;
    catalog.demand(true);
    // The interrupted write is retried with the catalog service's one-second pause.
    await vi.advanceTimersByTimeAsync(1000);
    expect(TestEncoder.instance.state).toBe('configured');
    expect(catalog.objects[1]).toHaveLength(1);
  } finally {
    session.stop.abort(new Error('Stopped'));
    await completion;
  }
});

it('encodes only enough to obtain the catalog before video demand arrives', async () => {
  const session = run({ initialDemand: false });
  const completion = session.result.catch((error) => error);
  try {
    await vi.advanceTimersByTimeAsync(400);
    expect(frames).toHaveLength(1);
    expect(session.tracks.get('catalog')!.objects[0]).toHaveLength(1);
    session.tracks.get('video')!.demand(true);
    await vi.advanceTimersByTimeAsync(34);
    expect(session.tracks.get('video')!.objects[0]![0]!.bytes[4]).toBe(0x65);
  } finally {
    session.stop.abort(new Error('Stopped'));
    await completion;
  }
});

it('asks for one keyframe while the encoder still holds it, and again once the encoder lost it', async () => {
  const encode = TestEncoder.prototype.encode;
  const held: (() => void)[] = [];
  let holding = false;
  const asked: boolean[] = [];
  vi.spyOn(TestEncoder.prototype, 'encode').mockImplementation(function (this: TestEncoder, frame, options) {
    asked.push(options.keyFrame === true);
    if (holding) held.push(() => encode.call(this, frame, options));
    else encode.call(this, frame, options);
  });
  const session = run();
  const completion = expect(session.result).rejects.toThrow('Stopped');
  await vi.advanceTimersByTimeAsync(34);
  const video = session.tracks.get('video')!;
  // The requests after a new relay subscription, the encoder holding its output from then on.
  const resubscribe = async () => {
    holding = true;
    asked.length = 0;
    video.demand(true);
    await vi.advanceTimersByTimeAsync(34);
    video.demand(true); // another replaces it while the keyframe is in the encoder
    await vi.advanceTimersByTimeAsync(68);
    holding = false;
  };
  await resubscribe();
  expect(asked.filter(Boolean)).toHaveLength(1);
  // The encoder drops the keyframe's frame: the next output shows it will not come.
  held.shift();
  for (const output of held.splice(0)) output();
  asked.length = 0;
  await vi.advanceTimersByTimeAsync(68);
  expect(asked).toEqual([true, false]);
  expect(video.objects.at(-1)?.[0]?.bytes[4]).toBe(0x65);
  session.stop.abort(new Error('Stopped'));
  await completion;
});

it('stamps video from the broadcast clock it is given', async () => {
  const clock = testClock();
  vi.advanceTimersByTime(1000);
  const session = run({}, clock);
  const completion = expect(session.result).rejects.toThrow('Stopped');
  await vi.advanceTimersByTimeAsync(34);
  expect(timestampsOf(session.tracks.get('video')!.objects)[0]).toEqual([1_000_000, 1_033_000]);
  session.stop.abort(new Error('Stopped'));
  await completion;
});

it('lists a defined H.264 level, in the catalog and on the keyframes, when the encoder writes an undefined one', async () => {
  const undefinedLevel = description.slice();
  // The level_idc of the avcC header and of the SPS behind it.
  undefinedLevel[3] = 1;
  undefinedLevel[11] = 1;
  const session = run({}, undefined, { ...decoderConfig, codec: 'avc1.42c001', description: undefinedLevel });
  const completion = expect(session.result).rejects.toThrow('Stopped');
  await vi.advanceTimersByTimeAsync(34);
  const document = JSON.parse(new TextDecoder().decode(session.tracks.get('catalog')!.objects[0]![0]!.bytes));
  const listed = Buffer.from(document.initDataList[0].data, 'base64');
  expect(listed[3]).toBeGreaterThanOrEqual(10);
  expect(document.tracks[0].codec).toBe(`avc1.42C0${listed[3]!.toString(16).padStart(2, '0').toUpperCase()}`);
  const config = session.tracks.get('video')!.objects[0]![0]!.properties.find(({ type }) => type === LOC_VIDEO_CONFIG);
  expect(Buffer.from(config?.value as Uint8Array)).toEqual(listed);
  session.stop.abort(new Error('Stopped'));
  await completion;
});

it('keeps one encoder across a supervised reconnect, with a catalog naming each generation', async () => {
  vi.useRealTimers();
  const connections: ReturnType<typeof recordingPublisher>[] = [];
  const publisher = await superviseRelayPublisher(
    async ({ namespace }) => {
      const recorded = recordingPublisher({ namespace: [...namespace] });
      connections.push(recorded);
      return recorded.publisher;
    },
    {
      url: 'https://relay.example.com/moq',
      namespace: ['room', 'ada'],
      reconnect: { initialDelayMs: 0, maxDelayMs: 0 },
    },
  );
  const stop = new AbortController();
  const result = publishCanvas(canvas, publisher, { signal: stop.signal });
  result.catch(() => {});
  /** The namespace the connection's catalog names, once it and a keyframe went out. */
  const plays = (index: number) =>
    vi.waitFor(() => {
      const tracks = connections[index]?.tracks;
      const catalog = tracks?.get('catalog')?.objects[0]?.[0];
      const key = tracks?.get('video')?.objects[0]?.[0];
      if (!catalog || !key) throw new Error('Not playing yet');
      expect(key.bytes[4]).toBe(0x65);
      return JSON.parse(new TextDecoder().decode(catalog.bytes)).tracks[0].namespace as string;
    });
  const first = await plays(0);
  const encoder = TestEncoder.instance;
  connections[0]?.disconnect({ error: new Error('dropped') });
  const second = await plays(1);
  expect(second).not.toEqual(first);
  expect(TestEncoder.instance).toBe(encoder);
  stop.abort(new Error('Stopped'));
  await expect(result).rejects.toThrow('Stopped');
  await publisher.close();
});
