/**
 * Client-side audio processing before the encoder: an `AudioWorklet` that runs the microphone through a pluggable
 * engine (neural noise suppression, echo cancellation), the same in every browser. See spec/media-layer.md, "Audio
 * processing".
 */

import type { AudioPlayerNode } from './audio-player.js';
import {
  AUDIO_PROCESSOR,
  AUDIO_PROCESSOR_WORKLET_SOURCE,
  type AudioKernelFactory,
  type AudioProcessorCommand,
  type AudioProcessorProcessorOptions,
  type AudioProcessorReport,
  type AudioProcessorState,
  audioKernelModuleSource,
} from './audio-processing-worklet.js';
import { MICROSECONDS_PER_SECOND } from './loc.js';

export type {
  AudioKernel,
  AudioKernelFactory,
  AudioKernelInit,
  AudioProcessorState,
} from './audio-processing-worklet.js';

/** The mode that runs no engine: audio passes through unchanged, with no added delay. */
export const AUDIO_PROCESSING_OFF = 'off';

/**
 * The processor node's input that takes the reference: the far-end audio the page plays, for an echo canceller.
 * `player.output.connect(processor.node, 0, AUDIO_PROCESSOR_REFERENCE_INPUT)`.
 */
export const AUDIO_PROCESSOR_REFERENCE_INPUT = 1;

/** What an engine's `load()` resolves with, handed to its kernel factory in the worklet. */
export interface AudioEngineAssets {
  /**
   * The engine's WebAssembly bytes, fetched on the main thread (the worklet scope cannot fetch) and compiled in the
   * worklet scope for the kernel. Copied to each processor that selects the engine.
   */
  wasm?: ArrayBuffer | Uint8Array<ArrayBuffer>;
  /** Anything else the kernel needs: anything structured clone carries. */
  options?: unknown;
}

/**
 * An audio processing algorithm the processor can run, built in or supplied by the application: a kernel factory that
 * runs in the worklet scope, and what it loads. Its assets load only when a processor first selects it, so an engine
 * passed but never selected costs nothing.
 */
export interface AudioProcessingEngine {
  /** The mode that selects it. Unique among a processor's engines, and not `off`. */
  readonly id: string;
  /** What it does, for diagnostics. */
  readonly kind: 'noise-suppression' | 'echo-cancellation' | 'echo-cancellation-and-noise-suppression';
  /**
   * Whether it reads the reference input: the far-end audio the page plays, which an echo canceller removes from the
   * microphone. Connect the audio player's output to the processor node's reference input for one.
   */
  readonly usesReference: boolean;
  /**
   * The source of its {@link AudioKernelFactory}: a function expression that references nothing outside itself, since
   * it is evaluated in the worklet scope. A function's `toString()` qualifies.
   */
  readonly kernelSource: string;
  /** Fetch what the kernel needs. Called each time a processor selects it: cache what it fetched. */
  load(): Promise<AudioEngineAssets>;
}

/** The part of a Web Audio `AudioContext` the processor uses. */
export interface AudioProcessingContext {
  /** The rate audio is processed at: an engine that cannot run at it fails. 48 kHz is the rate Opus encodes at. */
  readonly sampleRate: number;
  /** Where the processor's and the engines' worklet modules are loaded. */
  readonly audioWorklet: {
    /** Load a worklet module from a URL. */
    addModule(url: string): Promise<void>;
  };
}

/** Options for {@link createAudioProcessor}. */
export interface AudioProcessorOptions {
  /** The engines it can switch to. Default none: only `off`. */
  engines?: readonly AudioProcessingEngine[];
  /** The mode to start in: an engine's id, or `off`. Default `off`. A failing engine leaves it passing audio through. */
  mode?: string;
  /** Called with every report from the worklet: every `reportIntervalMs`, and at each state change. */
  onstats?: (stats: AudioProcessorStats) => void;
  /** How often the worklet reports its figures, in milliseconds. Default 250. */
  reportIntervalMs?: number;
}

/** Where a processor stands, from its latest report. */
export interface AudioProcessorStats {
  /** The mode asked for last: an engine's id, or `off`. */
  mode: string;
  /** Whether that engine runs (`active`), is starting (`loading`), could not run (`failed`), or none was asked (`off`). */
  state: AudioProcessorState;
  /**
   * How much later than the microphone the output is, in microseconds: the engine's own delay and the processor's
   * frame buffering; 0 when passing through. Add it to the capture latency the source timeline subtracts.
   */
  latencyUs: number;
  /** Microseconds of audio rendered. */
  renderedUs: number;
  /** Microseconds of audio an engine processed. */
  processedUs: number;
  /** Engine frames processed. */
  blocks: number;
  /** Microseconds rendered while something was connected to the reference input. */
  referenceUs: number;
  /** The 95th percentile of the time one engine frame took, in milliseconds, over the latest frames. */
  processingMsP95: number | null;
  /** The longest time one engine frame took over the latest frames, in milliseconds. */
  processingMsMax: number | null;
  /**
   * The share of one core the engine has taken, in all: its processing time over the audio it processed (0.02 is 2%).
   * `null` before it processed any. With `date` timing each frame's time is whole milliseconds, but over many frames
   * the share stays close.
   */
  load: number | null;
  /** The clock those were measured with: `date` (whole milliseconds) in a worklet scope without `performance`. */
  timing: 'performance' | 'date';
  /** Render quanta in which the engine took longer than the quantum lasts: the device is too slow for it. */
  overruns: number;
  /** Why the engine failed, while `state` is `failed`. */
  error: string | null;
  /** Reports received. */
  reports: number;
}

/**
 * A running processor. Connect the microphone's source node to `node`, and `node` to whatever encodes (a capture
 * worklet). For an engine that cancels echo, connect the far-end playback to the node's reference input too
 * ({@link AUDIO_PROCESSOR_REFERENCE_INPUT}).
 */
export interface AudioProcessor<Node extends AudioPlayerNode = AudioPlayerNode> {
  /**
   * The `AudioWorkletNode`: input 0 is the microphone, input 1 the reference, and its one output the processed mono
   * audio. Both inputs mix down to mono.
   */
  readonly node: Node;
  /** The mode asked for last. */
  readonly mode: string;
  /** The modes it can switch to: `off` and each engine's id. */
  readonly modes: readonly string[];
  /**
   * Switch engines, or to `off`. The previous engine stops at once, and audio passes through while the next one
   * loads. Resolves once the worklet runs it (a later switch, or `close`, resolves an earlier one at once); rejects
   * when the engine fails, leaving audio passing through. The output jumps by the change in delay: a switch is a gap or
   * a skip of up to a few tens of milliseconds, so switch at a user's request, not continuously.
   */
  setMode(mode: string): Promise<void>;
  /** The latest report's figures. */
  readonly stats: Readonly<AudioProcessorStats>;
  /** Shorthand for `stats.latencyUs`. */
  readonly latencyUs: number;
  /** Stop processing and disconnect. The context stays the caller's to close. */
  close(): void;
}

interface WorkletPort {
  onmessage: ((event: { data: AudioProcessorReport }) => void) | null;
  postMessage(message: AudioProcessorCommand): void;
  close(): void;
}
interface WorkletNode extends AudioPlayerNode {
  readonly port: WorkletPort;
}
type WorkletNodeConstructor = new (
  context: AudioProcessingContext,
  name: string,
  options: {
    numberOfInputs: number;
    numberOfOutputs: number;
    outputChannelCount: number[];
    channelCount: number;
    channelCountMode: 'explicit';
    channelInterpretation: 'speakers';
    processorOptions: AudioProcessorProcessorOptions;
  }
) => WorkletNode;

const TIMING_WINDOW = 500;
const DEFAULT_REPORT_MS = 250;

// A module registers once per context: the processor's under its name, an engine's kernel under its id.
const loaded = new WeakMap<AudioProcessingContext, Map<string, { source: string; loading: Promise<void> }>>();
function loadModule(context: AudioProcessingContext, key: string, source: string): Promise<void> {
  let modules = loaded.get(context);
  if (!modules) {
    modules = new Map();
    loaded.set(context, modules);
  }
  const known = modules.get(key);
  if (known) {
    if (known.source !== source) {
      return Promise.reject(new Error(`Another engine is already registered as ${key} on this context`));
    }
    return known.loading;
  }
  const url = URL.createObjectURL(new Blob([source], { type: 'text/javascript' }));
  const loading = context.audioWorklet
    .addModule(url)
    .catch((error: unknown) => {
      modules.delete(key);
      throw error;
    })
    .finally(() => URL.revokeObjectURL(url));
  modules.set(key, { source, loading });
  return loading;
}

/**
 * Run microphone audio through an engine before it is encoded: neural noise suppression, echo cancellation, or
 * nothing (`off`), switchable while it runs. The processing runs in an `AudioWorklet` on the context's rendering
 * thread, so it works the same in every browser with Web Audio worklets.
 *
 * With a noise-suppression engine, open the microphone with the browser's own suppression off
 * (`getUserMedia({ audio: { noiseSuppression: false } })`): stacking the browser's Wiener filter in front of a neural
 * suppressor only adds artefacts. With an echo-cancellation engine, turn the browser's off too (`echoCancellation:
 * false`), connect the far-end playback to the node's reference input (it must play on the same context) and play
 * it directly: the Chromium loopback (`createEchoCancellationLoopback`) is not needed. `Node` is the node's type
 * (`AudioWorkletNode` in a browser).
 *
 * ```ts
 * const processor = await createAudioProcessor<AudioWorkletNode>(context, {
 *   engines: [noiseSuppressionEngine({ wasm: gtcrnWasmUrl })],
 * });
 * context.createMediaStreamSource(stream).connect(processor.node);
 * processor.node.connect(captureNode);
 * await processor.setMode('noise-suppression');
 * // latencyUs is the running engine's delay: read it again after every setMode.
 * timeline.captureLatencyUs = deviceLatencyUs + processor.latencyUs;
 * ```
 *
 * Resolves once the processor's worklet module is loaded; the starting engine loads after, passing audio through
 * meanwhile (await `setMode` to wait for one).
 */
export async function createAudioProcessor<Node extends AudioPlayerNode = AudioPlayerNode>(
  context: AudioProcessingContext,
  options: AudioProcessorOptions = {}
): Promise<AudioProcessor<Node>> {
  const engines = new Map<string, AudioProcessingEngine>();
  for (const engine of options.engines ?? []) {
    if (engine.id === AUDIO_PROCESSING_OFF || engine.id === '') throw new RangeError(`Invalid engine id: ${engine.id}`);
    if (engines.has(engine.id)) throw new RangeError(`Two engines share the id ${engine.id}`);
    engines.set(engine.id, engine);
  }
  const first = options.mode ?? AUDIO_PROCESSING_OFF;
  if (first !== AUDIO_PROCESSING_OFF && !engines.has(first))
    throw new RangeError(`Unknown audio processing mode: ${first}`);
  await loadModule(context, AUDIO_PROCESSOR, AUDIO_PROCESSOR_WORKLET_SOURCE);

  const { sampleRate } = context;
  const reportMs = options.reportIntervalMs ?? DEFAULT_REPORT_MS;
  if (!(reportMs > 0)) throw new RangeError('reportIntervalMs must be positive');
  const toUs = (frames: number) => Math.round((frames * MICROSECONDS_PER_SECOND) / sampleRate);
  const Node = (globalThis as unknown as { AudioWorkletNode: WorkletNodeConstructor }).AudioWorkletNode;
  const node = new Node(context, AUDIO_PROCESSOR, {
    numberOfInputs: 2,
    numberOfOutputs: 1,
    outputChannelCount: [1],
    // Both inputs mix down to mono: engines process one channel.
    channelCount: 1,
    channelCountMode: 'explicit',
    channelInterpretation: 'speakers',
    processorOptions: {
      timingWindow: TIMING_WINDOW,
      reportFrames: Math.max(1, Math.round((sampleRate * reportMs) / 1000)),
    },
  });
  let mode = AUDIO_PROCESSING_OFF;
  let generation = 0;
  let closed = false;
  /** Why the latest switch failed before it reached the worklet, which then reports passing through. */
  let localError: string | null = null;
  const stats: AudioProcessorStats = {
    mode,
    state: 'off',
    latencyUs: 0,
    renderedUs: 0,
    processedUs: 0,
    blocks: 0,
    referenceUs: 0,
    processingMsP95: null,
    processingMsMax: null,
    load: null,
    timing: 'performance',
    overruns: 0,
    error: null,
    reports: 0,
  };
  /** The latest setMode call waiting for the worklet, by generation: a later call settles the earlier ones. */
  const waiting = new Map<number, { resolve(): void; reject(error: Error): void }>();
  const settle = (at: number, error?: Error) => {
    const waiter = waiting.get(at);
    if (!waiter) return;
    waiting.delete(at);
    if (error) waiter.reject(error);
    else waiter.resolve();
  };

  node.port.onmessage = ({ data }) => {
    if (closed) return;
    // A report from before the latest switch reached the worklet describes the engine that switch dropped: its
    // counters still count, but its state, delay and error are no longer the processor's.
    const current = data.generation === generation;
    if (localError !== null) stats.state = 'failed';
    else if (current) stats.state = data.state;
    else stats.state = mode === AUDIO_PROCESSING_OFF ? 'off' : 'loading';
    if (current) stats.latencyUs = toUs(data.latencyFrames);
    stats.renderedUs = toUs(data.frames);
    stats.processedUs = toUs(data.processedFrames);
    stats.blocks = data.blocks;
    stats.referenceUs = toUs(data.referenceFrames);
    stats.processingMsP95 = data.processingMsP95;
    stats.processingMsMax = data.processingMsMax;
    stats.load = data.processedFrames > 0 ? (data.processingMs * sampleRate) / 1000 / data.processedFrames : null;
    stats.timing = data.timing;
    stats.overruns = data.overruns;
    stats.error = localError ?? (current ? data.error : null);
    stats.reports++;
    if (data.state === 'active' || data.state === 'off') settle(data.generation);
    else if (data.state === 'failed')
      settle(data.generation, new Error(data.error ?? 'The audio processing engine failed'));
    options.onstats?.({ ...stats });
  };

  const setMode = (next: string): Promise<void> => {
    if (closed) return Promise.reject(new Error('The audio processor is closed'));
    const engine = engines.get(next);
    if (next !== AUDIO_PROCESSING_OFF && !engine) {
      return Promise.reject(new RangeError(`Unknown audio processing mode: ${next}`));
    }
    mode = next;
    stats.mode = next;
    localError = null;
    stats.error = null;
    const at = ++generation;
    stats.state = engine ? 'loading' : 'off';
    // The worklet drops the current engine on this switch's first message, so audio passes through with no delay
    // until the next one runs: say so now, not when its report comes back.
    stats.latencyUs = 0;
    // A later switch settles every earlier one at once: they ran, or were replaced, which the caller asked for.
    for (const waiter of waiting.values()) waiter.resolve();
    waiting.clear();
    const ran = new Promise<void>((resolve, reject) => waiting.set(at, { resolve, reject }));
    if (!engine) {
      node.port.postMessage({ type: 'use', mode: null, generation: at });
      return ran;
    }
    // The previous engine stops now, not once this one has loaded: audio passes through meanwhile.
    node.port.postMessage({ type: 'pending', mode: engine.id, generation: at });
    const current = () => at === generation && !closed;
    (async () => {
      await loadModule(context, engine.id, audioKernelModuleSource(engine.id, engine.kernelSource));
      return engine.load();
    })().then(
      (assets) => {
        if (!current()) return;
        const command: AudioProcessorCommand = { type: 'use', mode: engine.id, generation: at };
        if (assets.wasm) command.wasm = assets.wasm;
        if (assets.options !== undefined) command.options = assets.options;
        node.port.postMessage(command);
      },
      (error: unknown) => {
        if (!current()) return;
        // Nothing reached the worklet but the switch: report the failure here, and reject the caller.
        const failure = error instanceof Error ? error : new Error(String(error));
        localError = failure.message;
        stats.state = 'failed';
        stats.error = failure.message;
        stats.latencyUs = 0;
        waiting.get(at)?.reject(failure);
        waiting.delete(at);
        node.port.postMessage({ type: 'use', mode: null, generation: at });
      }
    );
    return ran;
  };

  const processor: AudioProcessor<Node> = {
    node: node as unknown as Node,
    get mode() {
      return mode;
    },
    modes: [AUDIO_PROCESSING_OFF, ...engines.keys()],
    setMode,
    stats,
    get latencyUs() {
      return stats.latencyUs;
    },
    close() {
      if (closed) return;
      closed = true;
      for (const waiter of waiting.values()) waiter.resolve();
      waiting.clear();
      node.port.onmessage = null;
      node.port.postMessage({ type: 'stop' });
      node.port.close();
      node.disconnect();
    },
  };
  if (first !== AUDIO_PROCESSING_OFF) {
    // The processor is usable at once, passing audio through until the engine runs; a failure shows in its stats.
    setMode(first).catch(() => {});
  }
  return processor;
}
