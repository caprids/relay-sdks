/**
 * A headless audio player: decodes each input's frames (Opus with libopus WebAssembly, other codecs with WebCodecs),
 * holds them in an adaptive jitter buffer in an `AudioWorklet`, mixes every input into one output node, and reports
 * what is audible to each input's playout clock. No UI and no transport: frames in, a node and clock reports out. See
 * spec/media-layer.md, "Audio player".
 */

import {
  AUDIO_PLAYER_PROCESSOR,
  AUDIO_PLAYER_WORKLET_SOURCE,
  type AudioPlayerProcessorCommand,
  type AudioPlayerProcessorOptions,
  type AudioPlayerProcessorReport,
} from './audio-worklet.js';
import { MICROSECONDS_PER_SECOND } from './loc.js';
import { loadWasmOpus, type OpusPlanes, type WasmOpusDecoder, type WasmOpusModule } from './opus-decoder.js';
import { createRenderClock, type RenderClock } from './render-clock.js';
import type { FrameDiscontinuity, SequencedFrame } from './sequencer.js';

/** The part of an `AudioNode` the player uses. A Web Audio node qualifies. */
export interface AudioPlayerNode {
  /** Send this node's output to `destination`. */
  connect(destination: AudioPlayerNode): unknown;
  /** Disconnect from `destination`, or from everything. */
  disconnect(destination?: AudioPlayerNode): void;
}

/** The part of a `GainNode` the player uses. */
export interface AudioPlayerGainNode extends AudioPlayerNode {
  /** The gain applied to what passes through. */
  readonly gain: {
    /** The multiplier: 1 passes audio unchanged. */
    value: number;
  };
}

/** The part of an `AudioContext` the player uses. A Web Audio `AudioContext` qualifies. */
export interface AudioPlayerContext {
  /** Frames per second the context renders at; decoded audio at another rate is resampled to it. */
  readonly sampleRate: number;
  /** Seconds between the graph and the audio subsystem. */
  readonly baseLatency?: number;
  /** Seconds from the audio subsystem to the speaker; changes with the device. */
  readonly outputLatency?: number;
  /** Where the jitter buffer's worklet module is loaded. */
  readonly audioWorklet: {
    /** Load a worklet module from a URL. */
    addModule(url: string): Promise<void>;
  };
  /** Create a gain node: one per input, and the output. */
  createGain(): AudioPlayerGainNode;
}

/** Options for {@link createAudioPlayer}. */
export interface AudioPlayerOptions<Context extends AudioPlayerContext> {
  /** The one context every input plays through. Create or resume it from a user gesture. */
  context: Context;
  /**
   * Fill lost Opus frames instead of playing silence. Default true: Opus inputs decode with libopus compiled to
   * WebAssembly, which conceals a missing frame (packet-loss concealment) and rebuilds it from the next frame's in-band
   * FEC when the encoder sent one; WebCodecs' AudioDecoder can do neither. False, or where WebAssembly is
   * unavailable: every input decodes with WebCodecs, and a lost frame plays as silence. Other codecs always use
   * WebCodecs.
   */
  lossConcealment?: boolean;
}

/** One encoded audio frame: a `SequencedFrame` from a frame reader qualifies. */
export type AudioPlayerFrame = Pick<SequencedFrame, 'timestampUs' | 'payload'> & {
  /** Set where the frame does not follow the one before: a decoder resets, and a `resync` or `restart` flushes. */
  discontinuity?: FrameDiscontinuity | undefined;
};

/**
 * What an input calls on its clock. A `PlayoutClock` qualifies; so does a player's own clock, such as one that holds
 * its position while the buffer is dry.
 */
export interface AudioInputClock {
  /** Caps the jitter buffer: it holds no more than this less the output delay and 40 ms. */
  readonly targetLatencyUs: number;
  /** The time source reports are measured on, in microseconds. */
  localNow(): number;
  /**
   * The audio with this timeline timestamp is audible at local time `atUs`. `stats` are the input's, refreshed with
   * this report: a newer `playStarts` says the audio is from after the buffer last ran dry, not the tail before it.
   * The object is updated in place by later reports, so copy what you keep.
   */
  reportAudio(timestampUs: number, atUs: number, stats: Readonly<AudioInputStats>): void;
  /** The input was removed. */
  stopAudio(): void;
}

/** Options for {@link AudioPlayer.addInput}. Durations are microseconds. */
export interface AudioInputOptions {
  /**
   * The broadcast's playout clock. The input reports the audible timestamp to it about every 20 ms while it plays,
   * and its target latency caps the jitter buffer. Without one, nothing is reported.
   */
  clock?: AudioInputClock;
  /** How to decode. Default: Opus, 48 kHz, two channels; `audioDecoderConfigFromTrack` reads one from the catalog. */
  decoderConfig?: AudioDecoderConfig;
  /** The input's gain. Default 1. */
  gain?: number;
  /** Held audio played per output frame, from 0.5 to 2; see {@link AudioPlayerInput.playbackRate}. Default 1. */
  playbackRate?: number;
  /**
   * How much audio to hold before playing, at the start and after each underrun. Default: by codec, from
   * {@link audioPlayoutDefaults}: 60,000 for Opus, 250,000 for any other codec.
   */
  jitterTargetUs?: number;
  /**
   * The least the target shrinks to while playback is smooth. Default: 20,000 for Opus; for any other codec the start
   * target (`jitterTargetUs`, under `maxJitterTargetUs`), so the buffer never shrinks below where it started. A default
   * floor gives way to a lower ceiling from the clock (its target latency less the output delay and 40 ms); a floor the
   * application sets holds above it.
   */
  minJitterTargetUs?: number;
  /**
   * The most the target grows to after underruns. Default 400,000, and never more than the clock's target latency
   * less the output delay and 40 ms: a frame further ahead of the clock than its target latency makes the frame
   * sequencer resync.
   */
  maxJitterTargetUs?: number;
  /**
   * Whether the jitter buffer sheds latency by dropping held audio: each second, what it held but never needed down to
   * the target, and at once past a hard bound of twice the target plus 60 ms. Every drop is a cut in the audio. False
   * holds instead: nothing is dropped below the ceiling (`maxJitterTargetUs`, or the clock's bound), so delay that
   * underruns or a burst add stays until a flush. Default: by codec, from {@link audioPlayoutDefaults}: true for Opus,
   * false for any other codec, which has no loss concealment to cover a cut.
   */
  trimLatency?: boolean;
  /** A decoder error. The input decodes again from the next frame, with a new decoder. */
  onError?(error: unknown): void;
  /**
   * The latest `cut()` is heard: called once per cut, with {@link AudioInputStats.cutHeardAtUs}, when the jitter buffer's
   * report says it applied it. A cut that a newer one overtook before it was applied is not reported. An exception from
   * it goes to `console.error`.
   */
  onCutHeard?(atUs: number): void;
}

/** Which audio {@link AudioPlayerInput.cut} drops, by timeline timestamp in microseconds. */
export interface AudioCutRange {
  /** Drop from this timestamp on. Default: from the oldest audio held. */
  fromUs?: number;
  /**
   * Drop before this timestamp. Default: through the newest audio held. With it, frames that arrive later inside the
   * range are dropped too, until a `restart`; a `resync` keeps the cut.
   */
  untilUs?: number;
}

/** An input's counters and jitter-buffer state. Counters are cumulative; durations are microseconds. */
export interface AudioInputStats {
  /** Frames handed to the decoder. */
  decoded: number;
  /** Frames dropped on arrival: behind audio already decoded, or inside a cut. */
  late: number;
  /**
   * Times the decoder was reset or replaced: at a resync or a restart, at a gap longer than 1 s (or any discontinuity
   * before the frame length is known), and after an error. A shorter gap, such as frames dropped as behind, keeps it.
   */
  decoderResets: number;
  /** Decoder errors. */
  errors: number;
  /** Times the buffer ran dry while playing and audio came back within the jitter-buffer ceiling. */
  underruns: number;
  /** Whether the buffer is playing, rather than filling to its target. */
  playing: boolean;
  /** Times playback started: at the start, after running dry, and after a flush or a cut that emptied the buffer. */
  playStarts: number;
  /** The timeline timestamp just past the newest audio held: the end of decoded audio. `null` when nothing is held. */
  heldUntilUs: number | null;
  /**
   * The timeline timestamp where the buffer last ran dry while playing, until playback starts again; `null` otherwise,
   * and after a flush or a cut that empties the buffer.
   */
  dryAtUs: number | null;
  /** The audio held now. */
  bufferedUs: number;
  /** The jitter-buffer target now. */
  jitterTargetUs: number;
  /** Audio dropped to shed latency: held past what the target needed, or past the hard bound (with `trimLatency`). */
  trimmedUs: number;
  /** Silence played in place of frames that never came. */
  concealedUs: number;
  /**
   * Audio synthesized in place of frames that never came: libopus packet-loss concealment. Counted as it is decoded,
   * less, from the next report, what the jitter buffer dropped because it had run dry by the time it came.
   */
  synthesizedUs: number;
  /** Audio rebuilt for frames that never came from the next frame's in-band FEC; counted as `synthesizedUs` is. */
  recoveredUs: number;
  /** Audio dropped by `cut()`. */
  cutUs: number;
  /**
   * When the latest `cut()` is heard: the time, on the clock's time source (`performance.now()` µs without a clock),
   * at which the first output rendered after the jitter buffer applied it reaches the speaker, so the cut audio has
   * stopped. `null` before any cut, and from each `cut()` until the buffer has applied it. How an interruption is
   * timed: from the talker's request to here is how long its old audio kept playing.
   */
  cutHeardAtUs: number | null;
  /** Clock reports made. */
  reports: number;
}

/** One input of an {@link AudioPlayer}: one track, usually one speaker. */
export interface AudioPlayerInput {
  /**
   * Decode and buffer a frame, in decode order. A frame reader's `onFrame` can be this. A `resync` or `restart`
   * discontinuity also flushes what is held: it belongs to the replaced timeline.
   */
  push(frame: AudioPlayerFrame): void;
  /**
   * Drop audio already received in a timeline range, held or still decoding, as at a talker's interruption. No range
   * drops everything held, as a flush does.
   */
  cut(range?: AudioCutRange): void;
  /** The input's gain. */
  gain: number;
  /**
   * Held audio played per output frame, from the next render quantum: above 1 sheds latency, below 1 gains it, and
   * pitch shifts with it (no time-stretching). From 0.5 to 2. Held audio, the jitter target, trims and the hard bound
   * stay measured in held audio, and reports carry the timestamp at the fractional read position.
   */
  playbackRate: number;
  /** Counters, refreshed with each report from the worklet. */
  readonly stats: Readonly<AudioInputStats>;
  /**
   * How far ahead of the playout clock's position the input wants frames, in microseconds: the output delay (the
   * context's `baseLatency` and `outputLatency` and the player's `outputDelayUs`) plus the jitter target now. A frame
   * sequencer under timestamp playout releases held frames this far ahead (`timestampPlayout: { leadUs: () =>
   * input.playoutLeadUs }`), so the input holds about its target of audio and nothing is trimmed.
   */
  readonly playoutLeadUs: number;
  /** Stop: the decoder closes, the worklet stops, and the clock goes to wall pacing. */
  remove(): void;
  /** Whether `remove()` or the player's `close()` was called. */
  readonly removed: boolean;
  /** When each step of this input's start happened, for measuring a join. */
  readonly joinPhases: Readonly<AudioInputJoinPhases>;
}

/**
 * When each step of an input's start happened, in microseconds on its clock's time source (`performance.now()` without
 * a clock, or with a playout clock left at its default); `null` until it happens. The object is updated in place.
 */
export interface AudioInputJoinPhases {
  /** `addInput` returned: the worklet node exists, and with loss concealment the libopus decoder. */
  addedUs: number;
  /** The first frame was pushed. */
  firstPushUs: number | null;
  /** The first decoded audio was handed to the worklet. */
  firstDecodedUs: number | null;
  /** When the worklet started playing for the first time: the render time of that quantum's first sample. */
  firstPlayUs: number | null;
  /** When that first sample reaches the speaker: `firstPlayUs` plus the output delay (as clock reports count it). */
  firstAudibleUs: number | null;
}

/** When a player's shared parts were ready, in `performance.now()` microseconds. */
export interface AudioPlayerJoinPhases {
  /** The jitter buffer's worklet module was loaded on the context (by `warmAudioPlayer` or by the player). */
  workletLoadedUs: number;
  /** The libopus WebAssembly module was compiled; `null` when the player decodes with WebCodecs only. */
  opusLoadedUs: number | null;
}

/** Plays any number of inputs into one output node. */
export interface AudioPlayer<Output extends AudioPlayerGainNode = AudioPlayerGainNode> {
  /** The context every input plays through. */
  readonly context: AudioPlayerContext;
  /**
   * The mix of every input. Connect it to the context's destination, or route it through
   * `createEchoCancellationLoopback` so Chromium's echo canceller hears it.
   */
  readonly output: Output;
  /**
   * Delay after the output that the context does not report, in microseconds, such as an echo-cancellation loopback.
   * Added to every input's audible time. Default 0.
   */
  outputDelayUs: number;
  /** Add an input. */
  addInput(options?: AudioInputOptions): AudioPlayerInput;
  /** The inputs not yet removed. */
  readonly inputs: readonly AudioPlayerInput[];
  /** Remove every input and disconnect the output. The context stays the caller's to close. */
  close(): void;
  /** When the worklet module and the libopus module were ready, for measuring a join. */
  readonly joinPhases: Readonly<AudioPlayerJoinPhases>;
}

const DEFAULT_DECODER_CONFIG: AudioDecoderConfig = { codec: 'opus', sampleRate: 48_000, numberOfChannels: 2 };

/**
 * The playout defaults for one audio codec: the jitter buffer's an input takes for each option the application leaves
 * unset, and the reorder window to give the track's frame sequencer. Durations are microseconds.
 */
export interface AudioPlayoutDefaults {
  /** {@link AudioInputOptions.jitterTargetUs}. */
  jitterTargetUs: number;
  /** {@link AudioInputOptions.minJitterTargetUs}. */
  minJitterTargetUs: number;
  /** {@link AudioInputOptions.maxJitterTargetUs}. */
  maxJitterTargetUs: number;
  /** {@link AudioInputOptions.trimLatency}. */
  trimLatency: boolean;
  /**
   * The frame sequencer's `reorderWindowUs` (frame grouping) for this codec. The player does not own the sequencer, so
   * pass it where the sequencer is created; the sequencer's own default stays 0.
   */
  reorderWindowUs: number;
}

/** Opus: voice, with loss concealment; the numbers the voice benchmark measured. */
const OPUS_PLAYOUT: AudioPlayoutDefaults = {
  jitterTargetUs: 60_000,
  minJitterTargetUs: 20_000,
  maxJitterTargetUs: 400_000,
  trimLatency: true,
  reorderWindowUs: 0,
};
/**
 * Any other codec, such as AAC: no loss concealment, so every frame dropped or audio trimmed is heard. A deeper buffer
 * that holds its delay rather than cut it, and a reorder window to keep frames that arrive swapped, which the buffer
 * absorbs. From a customer's AAC test: clean at a 150 ms window and a fixed 250 ms buffer on desktop.
 */
const OTHER_PLAYOUT: AudioPlayoutDefaults = {
  jitterTargetUs: 250_000,
  minJitterTargetUs: 250_000,
  maxJitterTargetUs: 400_000,
  trimLatency: false,
  reorderWindowUs: 150_000,
};

/**
 * The audio player's playout defaults for a WebCodecs codec string (an `AudioDecoderConfig`'s `codec`, as
 * `audioDecoderConfigFromTrack` gives from the catalog). Opus (`opus`) keeps the voice defaults: a 60 ms jitter
 * buffer that shrinks to 20 ms by trimming, and no reorder window. Any other codec (AAC's `mp4a.40.2`, FLAC, ...)
 * has no loss concealment, so it gets a 250 ms buffer that does not shrink below its start or drop audio to shed
 * latency, and a 150 ms reorder window. `addInput` applies them for each option the application leaves unset; the
 * reorder window is for the frame sequencer you create:
 *
 * ```ts
 * const decoderConfig = audioDecoderConfigFromTrack(audioTrack);
 * const { reorderWindowUs } = audioPlayoutDefaults(decoderConfig.codec);
 * const sequencer = createFrameSequencer({ clock, grouping: 'frame', reorderWindowUs });
 * ```
 */
export function audioPlayoutDefaults(codec: string): AudioPlayoutDefaults {
  return { ...(isOpus(codec) ? OPUS_PLAYOUT : OTHER_PLAYOUT) };
}

const isOpus = (codec: string) => codec.trim().toLowerCase() === 'opus';
/** Decoded timestamps closer than this to the expected one are contiguous. */
const TIMESTAMP_TOLERANCE_US = 1_000;
/** Bounded cuts an input keeps checking arriving frames against; older ones are forgotten. */
const MAX_ARRIVAL_CUTS = 16;
/** Room kept under the clock's target latency for the frame in flight and the decoder. */
const BUDGET_MARGIN_US = 40_000;
/** The rate the WebAssembly Opus decoder decodes at: Opus's own. */
const OPUS_RATE = 48_000;
/**
 * The most audio packet-loss concealment synthesizes for one gap. libopus fades what it synthesizes, so past this the
 * worklet's silence costs nothing more, and the next frame starts from a decoder still in step.
 */
const MAX_SYNTHESIZED_US = 120_000;
/**
 * A gap longer than this is a new start, not a loss (the worklet's longest silence fill): the decoder resets. A shorter
 * one keeps it, with libopus and with WebCodecs alike.
 */
const MAX_FILLED_GAP_US = 1_000_000;

/** A frame on its way to a WebCodecs decoder. */
interface Pending {
  timestampUs: number;
  payload: Uint8Array;
  /** The frame does not follow on: it starts a new decoder. */
  jumps: boolean;
  /** Microseconds of timeline missing before it: frames that never came, or were dropped. */
  gapUs: number;
}

/** One WebCodecs decoder's input timeline, which leaves out the gaps; see `timeline` in the input. */
interface DecoderTimeline {
  /** Whether a frame was sent: a gap before the first is not the decoder's. */
  started: boolean;
  /** The decoder timestamp of its first input, which a counting decoder counts on from. */
  firstUs: number;
  /** The exact length of the frames sent whose length was known when sent (an Opus packet's). */
  sentUs: number;
  /** Frames sent whose length was not known then: they count at the length the outputs give. */
  sentFrames: number;
  /** The gaps taken out so far: a frame's timestamp less this is the decoder's. */
  shiftUs: number;
  /** From each decoder timestamp on, the shift that maps it back, oldest first; the first applies before the second. */
  shifts: { fromUs: number; shiftUs: number }[];
}

interface WorkletPort {
  onmessage: ((event: { data: AudioPlayerProcessorReport }) => void) | null;
  postMessage(message: AudioPlayerProcessorCommand, transfer?: Transferable[]): void;
  close(): void;
}
interface WorkletNode extends AudioPlayerNode {
  readonly port: WorkletPort;
}
type WorkletNodeConstructor = new (
  context: AudioPlayerContext,
  name: string,
  options: {
    numberOfInputs: number;
    numberOfOutputs: number;
    outputChannelCount: number[];
    processorOptions: AudioPlayerProcessorOptions;
  }
) => WorkletNode;

const performanceUs = () => Math.round(performance.now() * 1000);

// A processor name registers once per context: a second module defining it would throw. Each load resolves with when
// it finished, in performance.now() microseconds.
const loaded = new WeakMap<AudioPlayerContext, Promise<number>>();
function loadWorklet(context: AudioPlayerContext): Promise<number> {
  let loading = loaded.get(context);
  if (!loading) {
    const url = URL.createObjectURL(new Blob([AUDIO_PLAYER_WORKLET_SOURCE], { type: 'text/javascript' }));
    loading = context.audioWorklet
      .addModule(url)
      .then(performanceUs)
      .catch((error: unknown) => {
        loaded.delete(context);
        throw error;
      })
      .finally(() => URL.revokeObjectURL(url));
    loaded.set(context, loading);
  }
  return loading;
}

// The libopus module, once per realm, with when it was first ready; a failure is not kept, so a later call tries again.
let opusLoaded: Promise<{ module: WasmOpusModule; atUs: number }> | undefined;
function loadOpus(nativeBase64 = false): Promise<{ module: WasmOpusModule; atUs: number }> {
  opusLoaded ??= loadWasmOpus({ nativeBase64 }).then(
    (module) => ({ module, atUs: performanceUs() }),
    (error: unknown) => {
      opusLoaded = undefined;
      throw error;
    }
  );
  return opusLoaded;
}

/** Options for {@link warmAudioPlayer}. */
export interface WarmAudioPlayerOptions {
  /** As {@link AudioPlayerOptions.lossConcealment}: false skips the libopus module. Default true. */
  lossConcealment?: boolean;
}

/**
 * Start loading what {@link createAudioPlayer} waits for, both at once: the jitter buffer's worklet module on `context`
 * and, with loss concealment, the libopus WebAssembly module. A player created on the context later finds them loaded
 * or loading, and loads neither again. Call it as soon as the context exists, for example while the connection or the
 * catalog is on its way, so a join does not wait for them after the catalog. Resolves once both are ready; rejects
 * only when the worklet module fails (without libopus a player decodes with WebCodecs, as `createAudioPlayer` does).
 * Optional: a player created without it loads both itself, as before.
 */
export async function warmAudioPlayer(
  context: AudioPlayerContext,
  options: WarmAudioPlayerOptions = {}
): Promise<void> {
  // The worklet module first: its load runs off the main thread, while the libopus module's decode and compile start.
  const worklet = loadWorklet(context);
  const opus = options.lossConcealment === false ? undefined : loadOpus(true).catch(() => undefined);
  await Promise.all([worklet, opus]);
}

function duration(value: number | undefined, fallback: number, name: string): number {
  const result = value ?? fallback;
  if (!Number.isFinite(result) || result <= 0) throw new RangeError(`${name} must be positive`);
  return result;
}

function playbackRate(value: number): number {
  if (!Number.isFinite(value) || value < 0.5 || value > 2) throw new RangeError('playbackRate must be from 0.5 to 2');
  return value;
}

/**
 * How long an Opus packet plays, in microseconds, from its TOC byte (RFC 6716 §3.1); `undefined` when it cannot be
 * read.
 */
export function opusPacketDurationUs(packet: Uint8Array): number | undefined {
  const toc = packet[0];
  if (toc === undefined) return undefined;
  const config = toc >> 3;
  // SILK: 10, 20, 40, 60 ms; hybrid: 10, 20 ms; CELT: 2.5, 5, 10, 20 ms.
  const frameUs =
    config < 12
      ? ([10_000, 20_000, 40_000, 60_000][config % 4] as number)
      : config < 16
        ? ([10_000, 20_000][config % 2] as number)
        : ([2_500, 5_000, 10_000, 20_000][config % 4] as number);
  const code = toc & 3;
  if (code === 0) return frameUs;
  if (code !== 3) return 2 * frameUs;
  const count = packet[1];
  return count === undefined ? undefined : (count & 0x3f) * frameUs;
}

/** One Opus frame's duration in a packet, in microseconds, from its TOC byte (RFC 6716 §3.1). */
function opusFrameUs(packet: Uint8Array): number | undefined {
  const toc = packet[0];
  if (toc === undefined) return undefined;
  const config = toc >> 3;
  return config < 12
    ? ([10_000, 20_000, 40_000, 60_000][config % 4] as number)
    : config < 16
      ? ([10_000, 20_000][config % 2] as number)
      : ([2_500, 5_000, 10_000, 20_000][config % 4] as number);
}

/** A packet's Opus mode from its TOC byte: SILK-only, hybrid or CELT-only. */
function opusFrameMode(packet: Uint8Array): 'silk' | 'hybrid' | 'celt' | undefined {
  const toc = packet[0];
  if (toc === undefined) return undefined;
  const config = toc >> 3;
  return config < 12 ? 'silk' : config < 16 ? 'hybrid' : 'celt';
}

/** A linear resampler, for a context whose rate is not the decoder's. Keeps its phase across frames. */
function createResampler(channels: number) {
  // The input position of the next output sample, relative to the next frame's first sample: −1 ≤ phase < 0 means
  // between the previous frame's last sample and this one's first.
  let phase = 0;
  let previous: number[] | undefined;
  return {
    reset() {
      phase = 0;
      previous = undefined;
    },
    /** Resample one frame's planes; also returns the input offset of the first output sample, in input samples. */
    resample(planes: Float32Array[], fromRate: number, toRate: number): { planes: Float32Array[]; offset: number } {
      const length = planes[0]?.length ?? 0;
      if (fromRate === toRate || length === 0) return { planes, offset: 0 };
      const step = fromRate / toRate;
      if (previous === undefined) phase = 0;
      const offset = phase;
      const count = Math.max(0, Math.ceil((length - 1 - phase) / step));
      const out = Array.from({ length: channels }, () => new Float32Array(count));
      for (let channel = 0; channel < channels; channel++) {
        const input = planes[channel] ?? (planes[0] as Float32Array);
        const output = out[channel] as Float32Array;
        const before = previous?.[channel] ?? (input[0] as number);
        for (let index = 0; index < count; index++) {
          const at = phase + index * step;
          const whole = Math.floor(at);
          const fraction = at - whole;
          const a = whole < 0 ? before : (input[whole] as number);
          const b = input[whole + 1] as number;
          output[index] = a + (b - a) * fraction;
        }
      }
      phase = phase + count * step - length;
      previous = planes.map((plane) => plane[length - 1] as number);
      return { planes: out, offset };
    },
  };
}

/**
 * Create an audio player on `context`: it loads the jitter buffer's worklet once per context, so it resolves after
 * that. Connect `player.output` yourself.
 *
 * ```ts
 * const context = new AudioContext({ sampleRate: 48_000, latencyHint: 'interactive' });
 * const player = await createAudioPlayer({ context });
 * player.output.connect(context.destination);
 * const clock = createPlayoutClock({ targetLatencyUs: AUDIO_ONLY_TARGET_LATENCY_US });
 * const input = player.addInput({ clock, decoderConfig: audioDecoderConfigFromTrack(audioTrack) });
 * const reader = createFrameReader(createFrameSequencer({ clock, grouping: 'frame' }), { onFrame: input.push });
 * subscriber.subscribe({ namespace, track: 'audio' }, { ...reader, onError });
 * ```
 */
export async function createAudioPlayer<Context extends AudioPlayerContext>(
  options: AudioPlayerOptions<Context>
): Promise<AudioPlayer<ReturnType<Context['createGain']>>> {
  const { context } = options;
  const workletLoadedUs = await loadWorklet(context);
  // Without the module, inputs fall back to WebCodecs: concealment is an improvement, never a requirement.
  const loadedOpus = options.lossConcealment === false ? undefined : await loadOpus().catch(() => undefined);
  const opus = loadedOpus?.module;
  const joinPhases: AudioPlayerJoinPhases = { workletLoadedUs, opusLoadedUs: loadedOpus?.atUs ?? null };
  const output = context.createGain() as ReturnType<Context['createGain']>;
  const inputs: AudioPlayerInput[] = [];
  let outputDelayUs = 0;
  let closed = false;

  const player: AudioPlayer<ReturnType<Context['createGain']>> = {
    context,
    output,
    get outputDelayUs() {
      return outputDelayUs;
    },
    set outputDelayUs(value: number) {
      if (!Number.isFinite(value) || value < 0) throw new RangeError('outputDelayUs must not be negative');
      outputDelayUs = value;
    },
    get inputs() {
      return [...inputs];
    },
    addInput(inputOptions = {}) {
      if (closed) throw new Error('The audio player is closed');
      const input = createInput(context, inputOptions, {
        connect: (node) => node.connect(output),
        outputDelayUs: () => outputDelayUs,
        removed: (removed) => inputs.splice(inputs.indexOf(removed), 1),
        opus,
      });
      inputs.push(input);
      return input;
    },
    close() {
      closed = true;
      for (const input of [...inputs]) input.remove();
      output.disconnect();
    },
    joinPhases,
  };
  return player;
}

interface InputHost {
  connect(node: AudioPlayerNode): void;
  outputDelayUs(): number;
  removed(input: AudioPlayerInput): void;
  /** The WebAssembly Opus decoder's module, when the player conceals losses. */
  opus: WasmOpusModule | undefined;
}

function createInput(context: AudioPlayerContext, options: AudioInputOptions, host: InputHost): AudioPlayerInput {
  const { clock } = options;
  const decoderConfig = options.decoderConfig ?? DEFAULT_DECODER_CONFIG;
  const channels = Math.max(1, Math.min(2, decoderConfig.numberOfChannels));
  // Each option the application leaves unset takes its codec's default.
  const defaults = audioPlayoutDefaults(decoderConfig.codec);
  const startTargetUs = duration(options.jitterTargetUs, defaults.jitterTargetUs, 'jitterTargetUs');
  const maxTargetUs = duration(options.maxJitterTargetUs, defaults.maxJitterTargetUs, 'maxJitterTargetUs');
  // Without Opus the floor is where the buffer starts, which the application's own target or ceiling may move.
  const minDefaultUs = isOpus(decoderConfig.codec) ? defaults.minJitterTargetUs : Math.min(startTargetUs, maxTargetUs);
  const minTargetUs = duration(options.minJitterTargetUs, minDefaultUs, 'minJitterTargetUs');
  if (minTargetUs > maxTargetUs) throw new RangeError('minJitterTargetUs must not exceed maxJitterTargetUs');
  const trimLatency = options.trimLatency ?? defaults.trimLatency;
  let rate = playbackRate(options.playbackRate ?? 1);
  const { sampleRate } = context;
  const toFrames = (us: number) => Math.round((us * sampleRate) / MICROSECONDS_PER_SECOND);
  const toUs = (frames: number) => Math.round((frames * MICROSECONDS_PER_SECOND) / sampleRate);
  const outputLatencyUs = () =>
    ((context.baseLatency ?? 0) + (context.outputLatency ?? 0)) * MICROSECONDS_PER_SECOND + host.outputDelayUs();
  // A floor the application set holds even over the clock's budget. A default one gives way to it, down to Opus's
  // 20 ms, so a codec's deeper default never holds more than the clock allows.
  const floorYields = options.minJitterTargetUs === undefined;
  // The jitter buffer may hold no more than the clock's target latency allows, less what follows it.
  const ceilingUs = () => {
    const budgetUs = clock ? clock.targetLatencyUs - outputLatencyUs() - BUDGET_MARGIN_US : maxTargetUs;
    const floorUs = floorYields ? Math.min(minTargetUs, OPUS_PLAYOUT.minJitterTargetUs) : minTargetUs;
    return Math.max(floorUs, Math.min(maxTargetUs, budgetUs));
  };

  const Node = (globalThis as unknown as { AudioWorkletNode: WorkletNodeConstructor }).AudioWorkletNode;
  let ceiling = toFrames(ceilingUs());
  const node = new Node(context, AUDIO_PLAYER_PROCESSOR, {
    numberOfInputs: 0,
    numberOfOutputs: 1,
    outputChannelCount: [channels],
    processorOptions: {
      channels,
      targetFrames: toFrames(startTargetUs),
      minTargetFrames: toFrames(minTargetUs),
      maxTargetFrames: ceiling,
      playbackRate: rate,
      trim: trimLatency,
      floorYields,
    },
  });
  const gain = context.createGain();
  gain.gain.value = options.gain ?? 1;
  node.connect(gain);
  host.connect(gain);

  const stats: AudioInputStats = {
    decoded: 0,
    late: 0,
    decoderResets: 0,
    errors: 0,
    underruns: 0,
    playing: false,
    playStarts: 0,
    heldUntilUs: null,
    dryAtUs: null,
    bufferedUs: 0,
    jitterTargetUs: Math.min(startTargetUs, toUs(ceiling)),
    trimmedUs: 0,
    concealedUs: 0,
    synthesizedUs: 0,
    recoveredUs: 0,
    cutUs: 0,
    cutHeardAtUs: null,
    reports: 0,
  };
  const renders: RenderClock = createRenderClock();
  const localNow = () => (clock ? clock.localNow() : performance.now() * 1000);
  const joinPhases: AudioInputJoinPhases = {
    addedUs: 0,
    firstPushUs: null,
    firstDecodedUs: null,
    firstPlayUs: null,
    firstAudibleUs: null,
  };
  const resampler = createResampler(channels);
  let removed = false;
  let decoder: AudioDecoder | undefined;
  // A decoder replaced at a gap or a timestamp jump. It outputs what it was given before the next decoder starts, so
  // audio decoded but not yet output still plays, in order; frames that arrive meanwhile wait.
  let retiring: AudioDecoder | undefined;
  let waiting: Pending[] = [];
  // The current decoder's timeline. Decoders count output timestamps on from their first input (Chromium's do, see
  // spec/media-layer.md), so a decoder kept through a gap would stamp the frames after it as if they followed on. Each
  // frame goes to the decoder with the gaps before it taken out, so its input is contiguous, and each output is mapped
  // back by the shift in force from where it starts. A decoder that keeps its input's timestamps instead sees the same
  // contiguous ones, so either way the audio lands at its own timestamp.
  let timeline: DecoderTimeline | undefined;
  // Bumped wherever output still in a decoder belongs to audio that was dropped.
  let epoch = 0;
  // Where the next frame should start, and the end of the newest frame decoded: anything earlier arrived late.
  let expectedUs: number | undefined;
  let lastDurationUs: number | undefined;
  // The newest output's length unrounded, from its sample count: a 1,024-sample AAC frame at 48 kHz is 21,333 1/3 us,
  // and a decoder's position summed from rounded lengths would drift from the samples it counts.
  let exactDurationUs: number | undefined;
  // The newest frame's timestamp while its length is not known yet: a WebCodecs codec other than Opus learns frame
  // lengths from the first output, and the next frame's `expectedUs` follows from it once it has.
  let unmeasuredFromUs: number | undefined;
  // Frames arriving inside one of these ranges are inside a cut. A resync keeps them, since a talker's interrupted audio
  // can still arrive behind it; a restart clears them.
  let arrivalCuts: { fromUs: number; untilUs: number }[] = [];
  // Cuts that output still in the decoder may fall in: frames up to `throughUs` had been sent to it.
  let pendingCuts: { fromUs: number; untilUs: number; throughUs: number }[] = [];
  let lastSentUs: number | undefined;
  let cutOnArrivalUs = 0;
  let workletCutUs = 0;
  // The id the latest cut() posted, until a report says the worklet applied it.
  let cutIds = 0;
  let unheardCut: number | undefined;

  const post = (command: AudioPlayerProcessorCommand, transfer?: Transferable[]) => {
    if (transfer) node.port.postMessage(command, transfer);
    else node.port.postMessage(command);
  };

  // Resample decoded planes to the context's rate and hand them to the worklet. `source`: the frame that arrived, or
  // audio filled in for a lost one, which the worklet holds only where it continues held audio or playback.
  type Source = 'arrival' | 'recovered' | 'synthesized';
  const deliver = (timestamp: number, planes: Float32Array[], fromRate: number, source: Source) => {
    const { planes: resampled, offset } = resampler.resample(planes, fromRate, sampleRate);
    const timestampUs = timestamp + Math.round((offset * MICROSECONDS_PER_SECOND) / fromRate);
    if (resampled[0]?.length) {
      joinPhases.firstDecodedUs ??= localNow();
      if (source === 'synthesized') synthesizedSentFrames += resampled[0].length;
      else if (source === 'recovered') recoveredSentFrames += resampled[0].length;
      post(
        source === 'arrival'
          ? { type: 'pcm', timestampUs, planes: resampled }
          : { type: 'pcm', timestampUs, planes: resampled, fill: source },
        resampled.map((plane) => plane.buffer as ArrayBuffer)
      );
    }
  };
  // Filled audio sent to the worklet, in the context's frames as the worklet counts what it drops: the stats subtract
  // that at each report.
  let synthesizedSentFrames = 0;
  let recoveredSentFrames = 0;
  // With loss concealment, Opus decodes here, synchronously, with libopus: one decoder for the input's life, reset
  // rather than replaced, so a gap is filled from the decoder's own state instead of starting a new one after it.
  const wasm: WasmOpusDecoder | undefined =
    host.opus && decoderConfig.codec === 'opus' ? host.opus.createDecoder(OPUS_RATE, channels) : undefined;
  const opusSamples = (us: number) => {
    // libopus decodes and conceals whole 2.5 ms steps.
    const step = OPUS_RATE / 400;
    return Math.floor(Math.round((us * OPUS_RATE) / MICROSECONDS_PER_SECOND) / step) * step;
  };
  const opusUs = (samples: number) => Math.round((samples * MICROSECONDS_PER_SECOND) / OPUS_RATE);
  // Whether the last packet decoded was CELT-only, which libopus cannot follow with FEC.
  let previousCelt = false;
  // Reset the libopus decoder: it holds no CELT state after, so the next gap may use FEC again.
  const resetWasm = (decoderNow: WasmOpusDecoder) => {
    decoderNow.reset();
    previousCelt = false;
  };
  // Fill the audio missing from `fromUs` up to the frame at `untilUs`, whose packet is `next`. Its in-band FEC rebuilds
  // the last frame before it (one Opus frame of `next`'s duration: LBRR covers no more); packet-loss concealment fills
  // the rest, MAX_SYNTHESIZED_US at most for the whole gap. Past that the worklet plays silence, as for any gap.
  const conceal = (decoderNow: WasmOpusDecoder, fromUs: number, untilUs: number, next: Uint8Array, frameUs: number) => {
    const gapUs = untilUs - fromUs;
    // libopus decodes FEC only into a SILK or hybrid decoder, and only from a SILK or hybrid packet.
    const fecUs = previousCelt || opusFrameMode(next) === 'celt' ? 0 : Math.min(opusFrameUs(next) ?? frameUs, gapUs);
    let budgetUs = MAX_SYNTHESIZED_US;
    let atUs = fromUs;
    const synthesize = (us: number) => {
      const samples = opusSamples(Math.min(us, budgetUs));
      if (samples <= 0) return false;
      deliverOpus(atUs, decoderNow.conceal(samples), 'synthesized');
      stats.synthesizedUs += opusUs(samples);
      atUs += opusUs(samples);
      budgetUs -= opusUs(samples);
      return true;
    };
    while (atUs < untilUs - fecUs && synthesize(Math.min(frameUs, untilUs - fecUs - atUs)));
    const samples = opusSamples(fecUs);
    if (samples <= 0) return;
    const fecAtUs = untilUs - opusUs(samples);
    if (fecAtUs !== atUs) resampler.reset();
    atUs = fecAtUs;
    // FEC is optional: LBRR that does not decode is concealed instead.
    let recovered: OpusPlanes | undefined;
    try {
      recovered = decoderNow.recover(next, samples);
    } catch {
      recovered = undefined;
    }
    if (recovered) {
      deliverOpus(fecAtUs, recovered, 'recovered');
      stats.recoveredUs += opusUs(samples);
    } else synthesize(opusUs(samples));
  };
  const deliverOpus = (timestampUs: number, planes: OpusPlanes, source: Source) =>
    deliver(timestampUs, planes, OPUS_RATE, source);
  // Decode a frame with libopus, after filling any gap before it.
  const sendWasm = (
    decoderNow: WasmOpusDecoder,
    frame: { timestampUs: number; payload: Uint8Array },
    gapFromUs?: number,
    frameUs?: number
  ) => {
    // One frame counts one error and reports it once, after everything it does, since onError may remove the input.
    let error: unknown;
    let failed = false;
    if (gapFromUs !== undefined && frameUs !== undefined) {
      // A concealment that fails leaves the rest of the gap to the worklet's silence; the frame that came still plays,
      // from a decoder reset out of whatever state the failure left.
      try {
        conceal(decoderNow, gapFromUs, frame.timestampUs, frame.payload, frameUs);
      } catch (concealError) {
        failed = true;
        error = concealError;
        resetWasm(decoderNow);
        resampler.reset();
      }
    }
    try {
      deliverOpus(frame.timestampUs, decoderNow.decode(frame.payload), 'arrival');
      previousCelt = opusFrameMode(frame.payload) === 'celt';
      stats.decoded++;
    } catch (decodeError) {
      resetWasm(decoderNow);
      resampler.reset();
      failed = true;
      error = decodeError;
    }
    if (failed) {
      stats.errors++;
      stats.decoderResets++;
      options.onError?.(error);
    }
  };

  const closeDecoders = () => {
    for (const each of [decoder, retiring]) if (each && each.state !== 'closed') each.close();
    decoder = undefined;
    retiring = undefined;
    timeline = undefined;
    waiting = [];
  };
  // Drop what the decoders still hold: it belongs to audio that was dropped, or to a decoder that failed.
  const resetDecoder = () => {
    if (decoder) stats.decoderResets++;
    if (wasm) {
      if (stats.decoded > 0) stats.decoderResets++;
      resetWasm(wasm);
    }
    closeDecoders();
    epoch++;
    pendingCuts = [];
    resampler.reset();
  };
  const openDecoder = () => {
    const opened = epoch;
    const mapping: DecoderTimeline = {
      started: false,
      firstUs: 0,
      sentUs: 0,
      sentFrames: 0,
      shiftUs: 0,
      shifts: [{ fromUs: Number.NEGATIVE_INFINITY, shiftUs: 0 }],
    };
    timeline = mapping;
    const created = new AudioDecoder({
      output(data) {
        try {
          if (removed || opened !== epoch) return;
          if (data.duration > 0) lastDurationUs = data.duration;
          if (data.numberOfFrames > 0 && data.sampleRate > 0) {
            exactDurationUs = (data.numberOfFrames * MICROSECONDS_PER_SECOND) / data.sampleRate;
          }
          // Outputs come in order: the shifts before this one's are done with.
          const { shifts } = mapping;
          while ((shifts[1]?.fromUs ?? Number.POSITIVE_INFINITY) <= data.timestamp + TIMESTAMP_TOLERANCE_US)
            shifts.shift();
          const timestamp = data.timestamp + (shifts[0] as { shiftUs: number }).shiftUs;
          // Mapped back across a gap, a timestamp can be a rounding past the frame's own.
          pendingCuts = pendingCuts.filter((cut) => timestamp <= cut.throughUs + TIMESTAMP_TOLERANCE_US);
          if (pendingCuts.some((cut) => timestamp >= cut.fromUs && timestamp < cut.untilUs)) {
            cutOnArrivalUs += data.duration;
            stats.cutUs = workletCutUs + cutOnArrivalUs;
            return;
          }
          const planes: Float32Array[] = [];
          const decodedChannels = Math.max(1, data.numberOfChannels);
          for (let channel = 0; channel < Math.min(channels, decodedChannels); channel++) {
            const plane = new Float32Array(data.numberOfFrames);
            data.copyTo(plane, { planeIndex: channel, format: 'f32-planar' });
            planes.push(plane);
          }
          deliver(timestamp, planes, data.sampleRate, 'arrival');
        } finally {
          data.close();
        }
      },
      error(error) {
        if (opened !== epoch || removed) return;
        stats.errors++;
        // A retiring decoder that fails ends its flush, and the next decoder starts.
        if (created === decoder) resetDecoder();
        options.onError?.(error);
      },
    });
    created.configure(decoderConfig);
    decoder = created;
    return created;
  };
  // Replace the decoder, as decoders count samples from their first input; let it finish what it was given first.
  const retireDecoder = (retired: AudioDecoder) => {
    stats.decoderResets++;
    decoder = undefined;
    timeline = undefined;
    retiring = retired;
    const opened = epoch;
    const drained = () => {
      if (retired.state !== 'closed') retired.close();
      if (removed || opened !== epoch || retiring !== retired) return;
      retiring = undefined;
      resampler.reset();
      // An error on the way, or a callback that removes the input or replaces the timeline, ends the replay.
      for (const frame of waiting.splice(0)) {
        if (removed || opened !== epoch) break;
        send(frame);
      }
    };
    try {
      retired.flush().then(drained, drained);
    } catch {
      drained();
    }
  };
  // Decode a frame, unless a retiring decoder is still finishing: then it waits for the next decoder.
  const send = (frame: Pending) => {
    if (removed) return;
    if (frame.jumps && decoder) retireDecoder(decoder);
    if (retiring) {
      waiting.push({ ...frame, jumps: frame.jumps && waiting.length > 0 });
      return;
    }
    try {
      const current = decoder ?? openDecoder();
      const mapping = timeline as DecoderTimeline;
      if (!mapping.started) mapping.firstUs = frame.timestampUs;
      else if (frame.gapUs > TIMESTAMP_TOLERANCE_US) {
        // The frame goes where the decoder's count has reached, from the exact lengths sent: shifts summed from gaps
        // measured against rounded lengths drift a rounding per frame, and in time map outputs past pending cuts.
        const frameUs = exactDurationUs ?? lastDurationUs ?? 0;
        const decoderUs = Math.round(mapping.firstUs + mapping.sentUs + mapping.sentFrames * frameUs);
        mapping.shiftUs = frame.timestampUs - decoderUs;
        mapping.shifts.push({ fromUs: decoderUs, shiftUs: mapping.shiftUs });
      }
      mapping.started = true;
      const sentUs = decoderConfig.codec === 'opus' ? opusPacketDurationUs(frame.payload) : undefined;
      if (sentUs === undefined) mapping.sentFrames++;
      else mapping.sentUs += sentUs;
      current.decode(
        new EncodedAudioChunk({ type: 'key', timestamp: frame.timestampUs - mapping.shiftUs, data: frame.payload })
      );
      stats.decoded++;
    } catch (error) {
      stats.errors++;
      resetDecoder();
      options.onError?.(error);
    }
  };

  const flush = (id?: number) => {
    resetDecoder();
    expectedUs = undefined;
    unmeasuredFromUs = undefined;
    post(id === undefined ? { type: 'flush' } : { type: 'flush', id });
  };

  node.port.onmessage = ({ data: report }) => {
    if (removed) return;
    const nowUs = localNow();
    renders.observe((report.rendered * MICROSECONDS_PER_SECOND) / sampleRate, nowUs);
    stats.playing = report.playing;
    stats.playStarts = report.playStarts;
    stats.heldUntilUs = report.heldUntilUs;
    stats.dryAtUs = report.dryAtUs;
    stats.bufferedUs = toUs(report.bufferedFrames);
    stats.jitterTargetUs = toUs(report.targetFrames);
    stats.underruns = report.underruns;
    stats.trimmedUs = toUs(report.trimmedFrames);
    stats.concealedUs = toUs(report.concealedFrames);
    stats.synthesizedUs = toUs(synthesizedSentFrames - report.droppedSynthesizedFrames);
    stats.recoveredUs = toUs(recoveredSentFrames - report.droppedRecoveredFrames);
    workletCutUs = toUs(report.cutFrames);
    stats.cutUs = workletCutUs + cutOnArrivalUs;
    if (unheardCut !== undefined && report.cutId === unheardCut) {
      unheardCut = undefined;
      const renderedAtUs = renders.renderedAtUs((report.frame * MICROSECONDS_PER_SECOND) / sampleRate) ?? nowUs;
      stats.cutHeardAtUs = Math.round(renderedAtUs + outputLatencyUs());
      try {
        options.onCutHeard?.(stats.cutHeardAtUs);
      } catch (error) {
        // biome-ignore lint/suspicious/noConsole: the application's callback failed and has no caller to report to
        console.error(new Error('onCutHeard threw; the audio player carries on', { cause: error }));
      }
    }
    const next = toFrames(ceilingUs());
    if (Math.abs(next - ceiling) >= toFrames(5_000)) {
      ceiling = next;
      post({ type: 'ceiling', maxTargetFrames: ceiling });
    }
    if (report.firstPlayFrame !== null && joinPhases.firstPlayUs === null) {
      const firstPlayUs = renders.renderedAtUs((report.firstPlayFrame * MICROSECONDS_PER_SECOND) / sampleRate);
      if (firstPlayUs !== undefined) {
        joinPhases.firstPlayUs = firstPlayUs;
        joinPhases.firstAudibleUs = firstPlayUs + outputLatencyUs();
      }
    }
    if (clock && report.timestampUs !== null) {
      // When that sample renders, on the clock's own time source, and then reaches the speaker.
      const renderedAtUs = renders.renderedAtUs((report.frame * MICROSECONDS_PER_SECOND) / sampleRate);
      if (renderedAtUs !== undefined) {
        clock.reportAudio(report.timestampUs, renderedAtUs + outputLatencyUs(), stats);
        stats.reports++;
      }
    }
  };

  const input: AudioPlayerInput = {
    push(frame) {
      if (removed) return;
      joinPhases.firstPushUs ??= localNow();
      const { timestampUs, payload, discontinuity } = frame;
      if (discontinuity === 'resync' || discontinuity === 'restart') flush();
      if (discontinuity === 'restart') arrivalCuts = [];
      if (expectedUs === undefined && unmeasuredFromUs !== undefined && lastDurationUs !== undefined) {
        expectedUs = unmeasuredFromUs + lastDurationUs;
      }
      const behind = expectedUs !== undefined && timestampUs < expectedUs - TIMESTAMP_TOLERANCE_US;
      if (behind || arrivalCuts.some((cut) => timestampUs >= cut.fromUs && timestampUs < cut.untilUs)) {
        stats.late++;
        return;
      }
      if (wasm) {
        // An empty payload carries no audio (an Opus packet has at least its TOC byte): treat it as not received,
        // so the next frame conceals its slot. libopus would read it as a request for 120 ms of concealment.
        if (payload.byteLength === 0) return;
        const frameUs = opusPacketDurationUs(payload) ?? lastDurationUs;
        // A 'gap' is what concealment fills; a resync or restart flushed above and starts a new timeline.
        const fresh = discontinuity === 'resync' || discontinuity === 'restart';
        const gapUs = expectedUs === undefined || fresh ? 0 : timestampUs - expectedUs;
        let gapFromUs: number | undefined;
        // Audio cut out on purpose (an interruption) stays out: the worklet joins across a cut without silence.
        const cutInGap =
          expectedUs !== undefined &&
          arrivalCuts.some((cut) => cut.fromUs < timestampUs && cut.untilUs > (expectedUs as number));
        // Filled whatever the buffer's state: the worklet holds the fill only where it continues held audio or playback,
        // and drops it once the buffer ran dry, where it would add its length to the delay. Only the worklet knows
        // which in time; the main thread's reports are up to one interval old. The decoder synthesized the gap either
        // way, so its state follows on.
        const skipped = gapUs > TIMESTAMP_TOLERANCE_US;
        if (skipped && gapUs <= MAX_FILLED_GAP_US && !cutInGap) gapFromUs = expectedUs;
        else if (skipped || cutInGap) {
          // A gap left unfilled (over a cut, or over 1 s): the frame does not follow the last one decoded, so the
          // decoder starts afresh rather than decode it from state that belongs before the gap.
          if (stats.decoded > 0) stats.decoderResets++;
          resetWasm(wasm);
          resampler.reset();
        }
        const fillUs = lastDurationUs ?? frameUs ?? 20_000;
        if (frameUs !== undefined) lastDurationUs = frameUs;
        expectedUs = frameUs === undefined ? undefined : timestampUs + frameUs;
        lastSentUs = timestampUs;
        sendWasm(wasm, { timestampUs, payload }, gapFromUs, fillUs);
        return;
      }
      // A gap, such as frames dropped as behind, keeps the decoder: the frame goes to it on the decoder's own timeline
      // (see `timeline`), and the worklet fills the gap with silence. A new decoder starts only where the frame starts
      // a new timeline: a gap over 1 s, as for Opus with concealment, or a discontinuity whose size is not known yet
      // because no frame length is (an AAC frame's comes with the first output). A resync or a restart flushed above.
      const gapUs = expectedUs === undefined ? 0 : Math.max(0, timestampUs - expectedUs);
      const jumps =
        discontinuity === 'resync' ||
        discontinuity === 'restart' ||
        (expectedUs === undefined ? discontinuity !== undefined : gapUs > MAX_FILLED_GAP_US);
      const frameUs = (decoderConfig.codec === 'opus' ? opusPacketDurationUs(payload) : undefined) ?? lastDurationUs;
      expectedUs = frameUs === undefined ? undefined : timestampUs + frameUs;
      unmeasuredFromUs = frameUs === undefined ? timestampUs : undefined;
      lastSentUs = timestampUs;
      send({ timestampUs, payload, jumps, gapUs });
    },
    cut(range = {}) {
      if (removed) return;
      const { fromUs, untilUs } = range;
      unheardCut = ++cutIds;
      stats.cutHeardAtUs = null;
      if (fromUs === undefined && untilUs === undefined) {
        flush(unheardCut);
        return;
      }
      if (untilUs !== undefined) {
        // Cuts from the oldest audio held fold into one; bounded ones are kept, the newest MAX_ARRIVAL_CUTS of them.
        const start = fromUs ?? Number.NEGATIVE_INFINITY;
        const open = arrivalCuts.find((cut) => cut.fromUs === Number.NEGATIVE_INFINITY);
        if (open && start === Number.NEGATIVE_INFINITY) open.untilUs = Math.max(open.untilUs, untilUs);
        else arrivalCuts = [...arrivalCuts, { fromUs: start, untilUs }].slice(-MAX_ARRIVAL_CUTS);
      }
      // Output still in the decoder reaches the worklet after the cut does: it is checked against the cut on its way.
      if ((decoder || retiring) && lastSentUs !== undefined) {
        pendingCuts.push({
          fromUs: fromUs ?? Number.NEGATIVE_INFINITY,
          untilUs: untilUs ?? Number.POSITIVE_INFINITY,
          throughUs: lastSentUs,
        });
      }
      post({ type: 'cut', fromUs: fromUs ?? null, untilUs: untilUs ?? null, id: unheardCut });
    },
    get gain() {
      return gain.gain.value;
    },
    set gain(value: number) {
      if (!Number.isFinite(value)) throw new RangeError('gain must be finite');
      gain.gain.value = value;
    },
    get playbackRate() {
      return rate;
    },
    set playbackRate(value: number) {
      rate = playbackRate(value);
      if (!removed) post({ type: 'rate', playbackRate: rate });
    },
    get stats() {
      return stats;
    },
    get playoutLeadUs() {
      return Math.round(outputLatencyUs() + stats.jitterTargetUs);
    },
    get removed() {
      return removed;
    },
    joinPhases,
    remove() {
      if (removed) return;
      removed = true;
      closeDecoders();
      wasm?.close();
      post({ type: 'stop' });
      node.port.onmessage = null;
      node.port.close();
      node.disconnect();
      gain.disconnect();
      clock?.stopAudio();
      host.removed(input);
    },
  };
  // A frame reader's onFrame can be the method itself.
  input.push = input.push.bind(input);
  joinPhases.addedUs = localNow();
  return input;
}
