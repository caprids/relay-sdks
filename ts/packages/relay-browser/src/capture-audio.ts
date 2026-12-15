/**
 * Microphone capture through an `AudioWorklet` (spec/media-layer.md, "Browser capture"): a `MediaStreamTrack` routed
 * through an `AudioContext`, cut into fixed blocks, each stamped on a broadcast clock's timeline. It needs no
 * `MediaStreamTrackProcessor`, so it works in every engine.
 */
import { type BroadcastClock, createRenderClock, type RenderClock, type SourceTimeline } from '@caprid/moq-media';

const PROCESSOR = 'caprid-microphone-capture';

// Runs on the audio rendering thread. It cuts the input, mixed to `channels`, into fixed blocks of planar samples and
// posts each with the context frame of its first sample, plus the context frame rendered so far: the main thread times
// that arrival. With no microphone connected the input has no channels, and the block is silence, so the count never
// stalls. Any message from the main thread stops it: process() always returns true otherwise, which would keep it
// running. A block holds only contiguous frames: where currentFrame is not the frame expected next, the partial block
// is dropped and a new one starts. Chromium (147) reports currentFrame 0 on a new node's first process() call, then
// the real frame.
const WORKLET_SOURCE = `
class MicrophoneCapture extends AudioWorkletProcessor {
  constructor(options) {
    super();
    this.size = options.processorOptions.blockFrames;
    this.channels = options.processorOptions.channels;
    this.block = new Float32Array(this.size * this.channels);
    this.filled = 0;
    this.first = 0;
    this.next = -1;
    this.stopped = false;
    this.port.onmessage = () => {
      this.stopped = true;
    };
  }
  process(inputs) {
    // Returning false lets the engine drop a processor whose capture has closed.
    if (this.stopped) return false;
    const input = inputs[0] || [];
    const frames = input[0] ? input[0].length : 128;
    if (currentFrame !== this.next) this.filled = 0;
    this.next = currentFrame + frames;
    for (let offset = 0; offset < frames; ) {
      if (this.filled === 0) this.first = currentFrame + offset;
      const count = Math.min(frames - offset, this.size - this.filled);
      for (let channel = 0; channel < this.channels; channel++) {
        const samples = input[channel] || input[0];
        const at = channel * this.size + this.filled;
        if (samples) this.block.set(samples.subarray(offset, offset + count), at);
        else this.block.fill(0, at, at + count);
      }
      offset += count;
      this.filled += count;
      if (this.filled === this.size) {
        const samples = this.block;
        this.port.postMessage({ frame: this.first, samples, rendered: currentFrame + frames }, [samples.buffer]);
        this.block = new Float32Array(this.size * this.channels);
        this.filled = 0;
      }
    }
    return true;
  }
}
registerProcessor('${PROCESSOR}', MicrophoneCapture);
`;

// A processor name registers once per context: a second module defining it would throw.
const loaded = new WeakMap<BaseAudioContext, Promise<void>>();
function loadWorklet(context: BaseAudioContext): Promise<void> {
  let loading = loaded.get(context);
  if (!loading) {
    const url = URL.createObjectURL(new Blob([WORKLET_SOURCE], { type: 'text/javascript' }));
    loading = context.audioWorklet
      .addModule(url)
      .catch((error: unknown) => {
        loaded.delete(context);
        throw error;
      })
      .finally(() => URL.revokeObjectURL(url));
    loaded.set(context, loading);
  }
  return loading;
}

/**
 * The microphone constraints the package recommends for `getUserMedia({ audio: voiceConstraints })`: the browser's
 * echo canceller, noise suppressor and gain control all on, mono. The echo canceller only works when they are set.
 */
export const voiceConstraints: MediaTrackConstraints = Object.freeze({
  echoCancellation: true,
  noiseSuppression: true,
  autoGainControl: true,
  channelCount: 1,
});

/** One block of microphone samples, timed on one `AudioContext`'s clock. */
export interface MicrophoneBlock {
  /** The samples, planar: `frames` of the first channel, then the next channel's. */
  samples: Float32Array<ArrayBuffer>;
  /** How many channels the samples hold. */
  channels: number;
  /** The context's sample rate. */
  sampleRate: number;
  /** The context time of the first sample, in whole microseconds. */
  contextUs: number;
  /** Maps this context's time onto the broadcast timeline. Each context has its own, so it changes with the context. */
  timeline: SourceTimeline;
  /**
   * The capture latency of the microphone these samples came from, by the context frame each microphone was connected
   * at. The timeline's value moves on at a device switch, while blocks captured before it may still be in flight.
   */
  captureLatencyUs: number;
}

/** A microphone routed through an `AudioContext` and an `AudioWorklet`, timed on a broadcast clock. */
export interface MicrophoneCapture {
  /** The broadcast clock the timelines map onto. Stamp every other track of the broadcast from it too. */
  readonly clock: BroadcastClock;
  /** The context capture runs on now. */
  readonly context: AudioContext;
  /** How many channels each block holds. */
  readonly channels: number;
  /**
   * Capture another microphone in the same context, or none (silence). The context resamples whatever the device's
   * rate, and its count runs on through the switch.
   */
  useTrack(track: MediaStreamTrack | undefined): void;
  /**
   * Move capture to another context, as when the application rebuilds its audio graph. The new context's time starts
   * over, so it gets a timeline of its own. The old context stays the caller's to close.
   */
  useContext(context: AudioContext): Promise<void>;
  /** Receives every block. */
  onblock: ((block: MicrophoneBlock) => void) | undefined;
  /** Stop capturing. The contexts stay the caller's to close. */
  close(): void;
}

/**
 * A rough capture latency for a microphone, in microseconds, from its label: 190 ms for a Bluetooth headset, 30 ms
 * for any other device, and 0 without a labelled track (silence, or a synthetic source). The figures are the macOS
 * measurements in spec/media-layer.md, "Capture latency"; no browser API reports the real value.
 */
export function estimateCaptureLatencyUs(track: MediaStreamTrack | undefined): number {
  const label = track?.label ?? '';
  if (!label) return 0;
  return /airpods|bluetooth/i.test(label) ? 190_000 : 30_000;
}

/** Options for {@link captureMicrophone}. */
export interface CaptureMicrophoneOptions {
  /** The context to capture in. Default: a new 48 kHz context, the rate Opus encodes at, which stays the caller's. */
  context?: AudioContext;
  /** Block length in milliseconds; each block is one encoder input. Default 20, one Opus frame. */
  blockMs?: number;
  /** Channels per block: 1 (the default) mixes the input down to mono, 2 keeps stereo. */
  channels?: 1 | 2;
  /**
   * The capture latency of a microphone, in integer microseconds, subtracted from every timestamp. Asked again
   * whenever the track changes. Default {@link estimateCaptureLatencyUs}.
   */
  captureLatencyUs?: (track: MediaStreamTrack | undefined) => number;
  /**
   * A node in the capture's context to route the microphone through before capture, such as an audio processor's
   * `node` from `@caprid/moq-media`: the microphone goes to its input 0, and its output is captured.
   */
  through?: AudioNode;
}

interface Leg {
  context: AudioContext;
  node: AudioWorkletNode;
  source: MediaStreamAudioSourceNode | undefined;
  renders: RenderClock;
  timeline: SourceTimeline;
  /** Each microphone's capture latency, from the context frame it was connected at; oldest first. */
  latencies: { fromFrame: number; latencyUs: number }[];
}

/**
 * Capture `track` through an `AudioContext`: the recipe in spec/media-layer.md, "Browser capture". Each block's samples
 * are stamped with context time and mapped onto `clock`'s timeline through a source timeline, calibrated on every
 * block from the render clock: when the worklet saw fresh input, on the broadcast clock's own source.
 *
 * The context must be running: create or resume it from a user gesture.
 */
export async function captureMicrophone(
  clock: BroadcastClock,
  track: MediaStreamTrack | undefined,
  options: CaptureMicrophoneOptions = {},
): Promise<MicrophoneCapture> {
  const blockMs = options.blockMs ?? 20;
  const channels = options.channels ?? 1;
  if (channels !== 1 && channels !== 2) throw new RangeError('channels must be 1 or 2');
  if (!(blockMs > 0)) throw new RangeError('blockMs must be positive');
  const latencyOf = options.captureLatencyUs ?? estimateCaptureLatencyUs;
  const { through } = options;
  // The broadcast clock's own source, so calibration pairs and timestamps share one time base.
  const sourceNowUs = () => clock.now() - clock.originEpochUs + clock.originUs;
  let current = track;
  let closed = false;
  let leg: Leg | undefined;

  const connect = (target: Leg) => {
    const latencyUs = latencyOf(current);
    target.timeline.captureLatencyUs = latencyUs;
    // Blocks rendered before this frame came from the previous microphone, and some may still be queued on the port.
    const { currentTime = 0, sampleRate } = target.context;
    // currentTime is a whole frame count over the rate; rounding undoes the float error (0.28 × 48000 = 13440.000…2).
    target.latencies.push({ fromFrame: Math.round(currentTime * sampleRate), latencyUs });
    target.source?.disconnect();
    target.source = current ? target.context.createMediaStreamSource(new MediaStream([current])) : undefined;
    target.source?.connect(through ?? target.node);
  };
  const open = async (context: AudioContext): Promise<Leg> => {
    await loadWorklet(context);
    const blockFrames = Math.round((context.sampleRate * blockMs) / 1000);
    const node = new AudioWorkletNode(context, PROCESSOR, {
      numberOfInputs: 1,
      numberOfOutputs: 1,
      outputChannelCount: [1],
      channelCount: channels,
      channelCountMode: 'explicit',
      channelInterpretation: 'speakers',
      processorOptions: { blockFrames, channels },
    });
    const opened: Leg = {
      context,
      node,
      source: undefined,
      renders: createRenderClock(),
      timeline: clock.sourceTimeline(),
      latencies: [],
    };
    node.port.onmessage = ({
      data,
    }: MessageEvent<{ frame: number; samples: Float32Array<ArrayBuffer>; rendered: number }>) => {
      const { sampleRate } = context;
      opened.renders.observe((data.rendered * 1_000_000) / sampleRate, sourceNowUs());
      const best = opened.renders.best();
      // Re-anchors only when the best pair disagrees with the anchor by more than the tolerance.
      if (best) opened.timeline.calibrate(best.contextUs, best.atUs);
      const { latencies } = opened;
      while (latencies.length > 1 && (latencies[1] as (typeof latencies)[number]).fromFrame <= data.frame) {
        latencies.shift();
      }
      capture.onblock?.({
        samples: data.samples,
        channels,
        sampleRate,
        contextUs: Math.round((data.frame * 1_000_000) / sampleRate),
        timeline: opened.timeline,
        captureLatencyUs: latencies[0]?.latencyUs ?? opened.timeline.captureLatencyUs,
      });
    };
    through?.connect(node);
    // Outputs are silent; connecting one keeps every engine pulling the node.
    node.connect(context.destination);
    return opened;
  };
  const close = (target: Leg) => {
    target.node.port.onmessage = null;
    target.node.port.postMessage('stop');
    target.node.port.close();
    target.source?.disconnect();
    through?.disconnect(target.node);
    target.node.disconnect();
  };

  const capture: MicrophoneCapture = {
    clock,
    channels,
    get context() {
      return (leg as Leg).context;
    },
    onblock: undefined,
    useTrack(next) {
      if (closed) throw new Error('Microphone capture is closed');
      current = next;
      if (leg) connect(leg);
    },
    async useContext(context) {
      if (closed) throw new Error('Microphone capture is closed');
      const next = await open(context);
      if (closed) {
        close(next);
        return;
      }
      try {
        connect(next);
      } catch (error) {
        close(next);
        throw error;
      }
      const previous = leg;
      leg = next;
      if (previous) close(previous);
    },
    close() {
      closed = true;
      if (leg) close(leg);
    },
  };
  await capture.useContext(options.context ?? new AudioContext({ sampleRate: 48_000 }));
  return capture;
}
