/**
 * The WebSocket publisher's side of the audio-behind-video bench (`bench.run.ts`), runtime-neutral: it runs in a
 * Chromium page, whose `WebSocketStream` `@moq/qmux` uses natively, or in Node, where `@moq/qmux` wraps a plain
 * `WebSocket` in its ponyfill. It publishes what a Huddle sender publishes over a WebSocket fallback, through the SDK's
 * own publisher and frame writers: audio as 50 frames a second, one group each, at the media default priority 16
 * (send order -17), and video as keyframe-grouped 30 fps frames at priority 96 (send order -97), at `videoKbps` with
 * a keyframe every `keyframeIntervalMs`. Optionally the client diagnostics tracks too, as a Huddle client publishes
 * them.
 *
 * Every payload starts with its capture time (`performance.timeOrigin + performance.now()`, float64), so the bench's
 * subscriber, on the same host, times each object from capture to arrival at the relay. The scenario itself records
 * each audio write's duration (from `write()` to its outcome, which the frame writer's `slowWrites` counts over
 * 100 ms), the transport's send backlog and how late its own timers fire (a stalled event loop).
 */
import { connectRelayPublisher, type RelayTransportFactory } from '@caprid/relay';
import { createDiagnostics, publishDiagnostics } from '@caprid/relay/diagnostics';
import { createFrameWriter, mediaTrackProperties } from '@caprid/relay/media';
import { Session } from '@moq/qmux';

/** Options for {@link runPublisherScenario}. */
export interface PublisherScenarioOptions {
  /** The relay's URL, `http://` for a plain `ws://` dial. */
  url: string;
  namespace: string[];
  createTransport: RelayTransportFactory;
  /** How long to publish, in milliseconds. */
  runMs: number;
  /** Audio payload bytes per 20 ms frame. Default 160 (64 kbit/s Opus). */
  audioBytes?: number;
  /** Video bit rate in kbit/s, 0 for none. Default 1500. */
  videoKbps?: number;
  /** Video keyframe interval. Default 2000 ms. */
  keyframeIntervalMs?: number;
  /** A keyframe's size as a multiple of a delta's. Default 10. */
  keyframeFactor?: number;
  /** Video changes between `videoKbps` and `videoLowKbps` every `videoSwitchMs` (a listener's layer switch), when set. */
  videoLowKbps?: number;
  videoSwitchMs?: number;
  /**
   * An experiment, not an option of the SDK's: set `@moq/qmux`'s send-buffer high-water mark (default 64 KiB) on every
   * session, through its `setSendBufferSize`, before the first stream opens.
   */
  sendBufferBytes?: number;
  /** Publish the client diagnostics tracks, with this stats interval, when set. */
  diagnosticsStatsMs?: number;
  /** Called about once a second with the samples gathered since the last call. */
  report(value: PublisherSample): unknown;
}

/** What {@link runPublisherScenario} reports each second. */
export interface PublisherSample {
  /** Wall-clock time of the sample, ms. */
  t: number;
  /** When publishing started, wall clock ms: on the first sample only. */
  startedAt?: number;
  /** The last sample, taken once the writers closed: what settled after publishing stopped. */
  final?: boolean;
  /** Each audio write's duration this second, ms, from `write()` to its outcome. */
  audioWriteMs: number[];
  /** Audio and video outcomes this second, by kind. */
  audioOutcomes: Record<string, number>;
  videoOutcomes: Record<string, number>;
  /** The frame writers' backlogs at the sample. */
  audioBacklog: number;
  videoBacklog: number;
  /** The transport's send backlog at the sample: bytes the socket has not taken, as the runtime reports it. */
  sendBacklogBytes: number | undefined;
  /** The largest send backlog seen this second. */
  sendBacklogMaxBytes: number | undefined;
  /** Bytes the socket has taken so far. */
  socketBytes: number | undefined;
  /** How late a 10 ms timer fired at worst this second: the event loop's stall. */
  timerLagMaxMs: number;
  /** Video bit rate in force. */
  videoKbps: number;
}

/** Counts what the native `WebSocketStream` (Chromium) or the plain `WebSocket` (the ponyfill) holds unsent. */
interface SocketProbe {
  backlog(): number | undefined;
  taken(): number | undefined;
}

/**
 * Wrap the runtime's socket classes so the bench can read the send backlog: with a native `WebSocketStream`, the bytes
 * written to its writable whose write has not resolved (what `@moq/qmux`'s `BacklogSink` holds under its high-water
 * mark); with the ponyfill, the plain socket's `bufferedAmount`.
 */
function installSocketProbe(): SocketProbe {
  const scope = globalThis as unknown as Record<string, unknown>;
  const Native = scope['WebSocketStream'] as (new (url: string, options?: object) => object) | undefined;
  if (Native) {
    let pending = 0;
    let taken = 0;
    scope['WebSocketStream'] = class extends Native {
      constructor(url: string, options?: object) {
        super(url, options);
        const self = this as unknown as { opened: Promise<{ writable: WritableStream<Uint8Array> }> };
        const opened = self.opened.then((connection) => {
          const { writable } = connection;
          const getWriter = writable.getWriter.bind(writable);
          Object.defineProperty(writable, 'getWriter', {
            value: () => {
              const writer = getWriter();
              const write = writer.write.bind(writer);
              Object.defineProperty(writer, 'write', {
                value: (chunk: Uint8Array) => {
                  const size = chunk.byteLength;
                  pending += size;
                  const done = write(chunk);
                  done.then(
                    () => {
                      pending -= size;
                      taken += framed(size);
                    },
                    () => {},
                  );
                  return done;
                },
              });
              return writer;
            },
          });
          return connection;
        });
        Object.defineProperty(this, 'opened', { value: opened });
      }
    };
    return { backlog: () => pending, taken: () => taken };
  }
  const Plain = scope['WebSocket'] as new (url: string, protocols?: string | string[]) => WebSocket;
  const sockets: WebSocket[] = [];
  /** Payload bytes sent, and each message's payload size not yet known to be taken, oldest first. */
  let sent = 0;
  const unsent: number[] = [];
  /** Framed bytes of the messages the socket has taken whole, and payload bytes taken of the oldest one left. */
  let taken = 0;
  let takenPayload = 0;
  scope['WebSocket'] = class extends Plain {
    constructor(url: string, protocols?: string | string[]) {
      super(url, protocols);
      sockets.push(this);
    }
    override send(data: Parameters<WebSocket['send']>[0]): void {
      const size = typeof data === 'string' ? data.length : 'byteLength' in data ? data.byteLength : 0;
      sent += size;
      unsent.push(size);
      super.send(data);
    }
  };
  const buffered = () => sockets.at(-1)?.bufferedAmount;
  return {
    backlog: buffered,
    // bufferedAmount counts payload bytes only, and the server counts frames: count each message framed once its
    // payload has all left the socket, so the two compare.
    taken: () => {
      const left = sent - (buffered() ?? 0);
      while (unsent.length > 0 && takenPayload + (unsent[0] as number) <= left) {
        const size = unsent.shift() as number;
        takenPayload += size;
        taken += framed(size);
      }
      return taken;
    },
  };
}

/** The bytes a client's binary WebSocket message of `size` payload bytes takes on the wire: 2 header bytes, 2 or 8
 * more for a longer length, and the 4-byte mask. */
function framed(size: number): number {
  return size + 6 + (size > 125 ? (size > 65_535 ? 8 : 2) : 0);
}

const AUDIO_FRAME_MS = 20;
const VIDEO_FRAME_MS = 1000 / 30;

/** A payload of `bytes` (at least 8) starting with the capture time. */
function payload(bytes: number): Uint8Array {
  const buffer = new Uint8Array(Math.max(8, Math.round(bytes)));
  new DataView(buffer.buffer).setFloat64(0, performance.timeOrigin + performance.now());
  return buffer;
}

const count = (into: Record<string, number>, kind: string) => {
  into[kind] = (into[kind] ?? 0) + 1;
};

/** Publish until `runMs` has passed; resolves once the publisher is closed. */
export async function runPublisherScenario(options: PublisherScenarioOptions): Promise<void> {
  const probe = installSocketProbe();
  if (options.sendBufferBytes !== undefined) {
    const bytes = options.sendBufferBytes;
    const prototype = Session.prototype as unknown as {
      createUnidirectionalStream(this: Session, ...args: unknown[]): unknown;
    };
    const create = prototype.createUnidirectionalStream;
    const sized = new WeakSet<Session>();
    prototype.createUnidirectionalStream = function (this: Session, ...args: unknown[]) {
      if (!sized.has(this)) {
        sized.add(this);
        this.setSendBufferSize(bytes);
      }
      return create.apply(this, args);
    };
  }
  const audioBytes = options.audioBytes ?? 160;
  const highKbps = options.videoKbps ?? 1500;
  const keyframeIntervalMs = options.keyframeIntervalMs ?? 2000;
  const keyframeFactor = options.keyframeFactor ?? 10;
  const publisher = await connectRelayPublisher({
    url: options.url,
    namespace: options.namespace,
    createTransport: options.createTransport,
  });
  const audioTrack = publisher.registerTrack({ track: 'audio', trackProperties: mediaTrackProperties('audio') });
  const videoTrack = publisher.registerTrack({
    track: 'video',
    trackProperties: mediaTrackProperties('video', { keyframeIntervalUs: keyframeIntervalMs * 1000 }),
  });
  let forceKeyframe = true;
  const audio = createFrameWriter(audioTrack, { grouping: 'duration' });
  const video = createFrameWriter(videoTrack, { onKeyframeNeeded: () => (forceKeyframe = true) });
  const statsIntervalMs = options.diagnosticsStatsMs;
  const diagnosticsPublication =
    statsIntervalMs === undefined ? undefined : publishDiagnostics(createDiagnostics(), publisher, { statsIntervalMs });

  let audioWriteMs: number[] = [];
  let audioOutcomes: Record<string, number> = {};
  let videoOutcomes: Record<string, number> = {};
  let timerLagMaxMs = 0;
  let sendBacklogMaxBytes: number | undefined;
  let videoKbps = highKbps;
  const started = performance.now();
  let startedAt: number | undefined = Date.now();

  const timers: ReturnType<typeof setInterval>[] = [];
  let nextAudio = started;
  timers.push(
    setInterval(() => {
      // Catch up on frames a late timer owes, as an encoder's output would after a stall.
      while (performance.now() >= nextAudio) {
        const timestampUs = Math.round((nextAudio - started) * 1000);
        nextAudio += AUDIO_FRAME_MS;
        const calledAt = performance.now();
        audio.write({ payload: payload(audioBytes), key: true, timestampUs }).then(
          (outcome) => {
            audioWriteMs.push(performance.now() - calledAt);
            count(audioOutcomes, outcome.kind);
          },
          () => {},
        );
      }
    }, AUDIO_FRAME_MS),
  );
  let nextVideo = started;
  let lastKeyframe = Number.NEGATIVE_INFINITY;
  timers.push(
    setInterval(() => {
      // Video off is no backlog of frames: it resumes live.
      if (videoKbps === 0) nextVideo = Math.max(nextVideo, performance.now());
      while (videoKbps > 0 && performance.now() >= nextVideo) {
        nextVideo += VIDEO_FRAME_MS;
        const now = performance.now();
        const key = forceKeyframe || now - lastKeyframe >= keyframeIntervalMs;
        if (key) {
          forceKeyframe = false;
          lastKeyframe = now;
        }
        // A GOP's bytes split so its keyframe is keyframeFactor deltas.
        const perGop = Math.round((keyframeIntervalMs / VIDEO_FRAME_MS) * 1) - 1 + keyframeFactor;
        const delta = (videoKbps * 125 * (keyframeIntervalMs / 1000)) / perGop;
        video.write({ payload: payload(key ? delta * keyframeFactor : delta), key }).then(
          (outcome) => count(videoOutcomes, outcome.kind),
          () => {},
        );
      }
    }, VIDEO_FRAME_MS),
  );
  if (options.videoSwitchMs !== undefined && options.videoLowKbps !== undefined) {
    const low = options.videoLowKbps;
    timers.push(
      setInterval(() => {
        videoKbps = videoKbps === highKbps ? low : highKbps;
        forceKeyframe = true;
      }, options.videoSwitchMs),
    );
  }
  let expected = performance.now() + 10;
  timers.push(
    setInterval(() => {
      const now = performance.now();
      timerLagMaxMs = Math.max(timerLagMaxMs, now - expected);
      expected = now + 10;
      const backlog = probe.backlog();
      if (backlog !== undefined) sendBacklogMaxBytes = Math.max(sendBacklogMaxBytes ?? 0, backlog);
    }, 10),
  );
  const flush = (final: boolean) => {
    options.report({
      t: Date.now(),
      ...(final ? { final } : {}),
      ...(startedAt === undefined ? {} : { startedAt }),
      audioWriteMs,
      audioOutcomes,
      videoOutcomes,
      audioBacklog: audio.backlog,
      videoBacklog: video.backlog,
      sendBacklogBytes: probe.backlog(),
      sendBacklogMaxBytes,
      socketBytes: probe.taken(),
      timerLagMaxMs,
      videoKbps,
    });
    startedAt = undefined;
    audioWriteMs = [];
    audioOutcomes = {};
    videoOutcomes = {};
    timerLagMaxMs = 0;
    sendBacklogMaxBytes = undefined;
  };
  timers.push(setInterval(() => flush(false), 1000));

  await new Promise((resolve) => setTimeout(resolve, options.runMs));
  for (const timer of timers) clearInterval(timer);
  await diagnosticsPublication?.close();
  await Promise.all([audio.close(), video.close()]);
  // What settled since the last sample, frames the close dropped among them, in a sample of its own.
  flush(true);
  await publisher.close();
}
