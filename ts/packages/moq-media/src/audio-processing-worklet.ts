/**
 * The audio processor: an `AudioWorkletProcessor` that runs microphone audio through a pluggable kernel (neural noise
 * suppression, echo cancellation) before it is encoded. Shipped as a function's source, as the audio player's jitter
 * buffer is (see audio-worklet.ts): the function references nothing outside itself, and the tests run the same source.
 *
 * Kernels come from engine modules: each engine's own worklet module puts a kernel factory into a registry on the
 * worklet scope's global object, keyed by the engine's id, so the processor's module never changes when an engine is
 * added. A kernel works on fixed frames; the processor buffers the render quanta into them and delays its output by
 * just enough that a frame is always ready when its samples are due.
 */

/** The processor name `AUDIO_PROCESSOR_WORKLET_SOURCE` registers. */
export const AUDIO_PROCESSOR = 'caprid-audio-processor';

/** The `Symbol.for` key of the kernel registry on the worklet scope's global object: a `Map` from engine id to factory. */
export const AUDIO_KERNEL_REGISTRY = 'caprid.audio-kernels';

/**
 * One instance of an engine's algorithm, running on the audio rendering thread. It owns its state (a WebAssembly
 * instance, usually) and processes one fixed-size frame of mono audio at a time, at the context's sample rate.
 */
export interface AudioKernel {
  /** Samples in every frame `process` takes and writes. */
  readonly frameSize: number;
  /**
   * The delay the algorithm itself adds, in samples: output sample `n` answers input sample `n − latencyFrames`. The
   * processor adds its own frame buffering on top, and reports the sum as its latency.
   */
  readonly latencyFrames: number;
  /**
   * Process one frame. `reference` is the far-end audio for the same frame (what the page played) when something is
   * connected to the processor's reference input, else `undefined`; an echo canceller removes it from `input`. Write
   * exactly `frameSize` samples to `output`. The arrays are reused: copy what must outlive the call.
   */
  process(input: Float32Array, reference: Float32Array | undefined, output: Float32Array): void;
  /** Release what the kernel holds. Called when the processor switches away from it or stops. */
  destroy?(): void;
}

/** What a kernel factory gets. */
export interface AudioKernelInit {
  /** The context's sample rate. A factory that cannot run at it throws. */
  sampleRate: number;
  /**
   * The engine's WebAssembly, from its `load()`, compiled in the worklet scope; `undefined` for an engine without one.
   * (Chromium cannot post a compiled module to a worklet, so the bytes travel and the worklet compiles them.)
   */
  module: WebAssembly.Module | undefined;
  /** The engine's options, from its `load()`: anything structured clone carries. */
  options: unknown;
}

/** Creates a kernel. Runs in the worklet scope; it may return a promise (WebAssembly instantiation usually does). */
export type AudioKernelFactory = (init: AudioKernelInit) => AudioKernel | Promise<AudioKernel>;

/** The processor's options. */
export interface AudioProcessorProcessorOptions {
  /** Processing-time samples kept for the percentiles. */
  timingWindow: number;
  /** Frames between reports. */
  reportFrames: number;
}

/** What the main thread sends. */
export type AudioProcessorCommand =
  /**
   * Run the engine `mode`, or pass audio through unchanged with `null`. `generation` counts the commands, and every
   * report names the latest one it reflects.
   */
  | { type: 'use'; mode: string | null; generation: number; wasm?: ArrayBuffer | Uint8Array; options?: unknown }
  /** The engine `mode` is loading on the main thread: stop the current one, and pass audio through meanwhile. */
  | { type: 'pending'; mode: string; generation: number }
  | { type: 'stop' };

/** Where the processor stands. */
export type AudioProcessorState =
  /** Passing audio through unchanged, as asked. */
  | 'off'
  /** Creating the asked engine's kernel; audio passes through unchanged meanwhile. */
  | 'loading'
  /** The engine's kernel processes the audio. */
  | 'active'
  /** The engine could not start, or its kernel threw: audio passes through unchanged, and `error` says why. */
  | 'failed';

/**
 * What the processor reports: every `reportFrames` (a quarter second by default), and at once when its state changes. Counters are cumulative
 * over the processor's life, in frames of the context's sample rate.
 */
export interface AudioProcessorReport {
  /** The engine asked for, or `null` for none. */
  mode: string | null;
  /** The latest command this report reflects. */
  generation: number;
  state: AudioProcessorState;
  /**
   * The delay between the microphone input and the output, in frames: the kernel's own plus the processor's frame
   * buffering. 0 while audio passes through.
   */
  latencyFrames: number;
  /** Frames rendered. */
  frames: number;
  /** Frames a kernel processed, and the frames it processed them in. */
  processedFrames: number;
  blocks: number;
  /** Frames rendered while something was connected to the reference input. */
  referenceFrames: number;
  /**
   * The 95th percentile and the longest time one kernel frame took, in milliseconds, over the latest frames (the
   * window in the options); `null` before any. Measured with `performance.now()` where the worklet scope has it, else
   * `Date.now()`, whose whole milliseconds make these coarse: `timing` says which.
   */
  processingMsP95: number | null;
  processingMsMax: number | null;
  /** Milliseconds kernels have spent processing, in all: over `processedFrames`, the share of a core they take. */
  processingMs: number;
  timing: 'performance' | 'date';
  /**
   * Render quanta in which the kernel took longer than the quantum lasts: the rendering thread missed its deadline, or
   * came close, and the output may have glitched. A device that keeps adding these is too slow for the engine. With
   * `date` timing, only quanta whose whole-millisecond time is more than a millisecond over count, so a few are missed.
   */
  overruns: number;
  /** Why the engine failed, while `state` is `failed`. */
  error: string | null;
}

declare const sampleRate: number;
declare class AudioWorkletProcessor {
  readonly port: MessagePort;
}
declare function registerProcessor(name: string, processor: unknown): void;

function audioProcessorWorklet(name: string, registryKey: string): void {
  const registry = (): Map<string, AudioKernelFactory> | undefined =>
    (globalThis as unknown as Record<symbol, Map<string, AudioKernelFactory> | undefined>)[Symbol.for(registryKey)];
  const clock = (globalThis as unknown as { performance?: { now(): number } }).performance;
  const precise = clock !== undefined && typeof clock.now === 'function';
  const now = precise ? () => (clock as { now(): number }).now() : () => Date.now();
  /** How far a measured time can exceed the real one, in milliseconds. */
  const resolution = precise ? 0 : 1;
  const gcd = (a: number, b: number): number => (b === 0 ? a : gcd(b, a % b));

  /** A kernel with its frame buffering: input and reference fill a frame, output retains its unplayed tail. */
  interface Running {
    kernel: AudioKernel;
    input: Float32Array;
    reference: Float32Array;
    /** Whether anything came on the reference input during the frame being filled. */
    referenced: boolean;
    output: Float32Array;
    filled: number;
    /** Until the first active render, the reported delay is based on the last known quantum. */
    started: boolean;
    delay: number;
  }

  class AudioProcessor extends AudioWorkletProcessor {
    // Declared here and assigned in the constructor, not class fields: a bundler targeting es2020 (Vite 5's default)
    // lowers those to calls of a helper outside this function, which the worklet scope does not have.
    declare mode: string | null;
    declare generation: number;
    declare state: AudioProcessorState;
    declare error: string | null;
    declare running: Running | undefined;
    /** The render quantum's length, from the latest `process` call: the frame buffering's delay depends on it. */
    declare quantum: number;
    declare frames: number;
    declare processedFrames: number;
    declare blocks: number;
    declare referenceFrames: number;
    declare overruns: number;
    declare processingMs: number;
    declare readonly timings: Float32Array;
    /** Where `report` sorts the timings, allocated once: nothing is allocated on the rendering thread per report. */
    declare readonly sorted: Float32Array;
    declare timed: number;
    declare readonly reportFrames: number;
    declare sinceReport: number;
    declare stopped: boolean;

    constructor(options: { processorOptions: AudioProcessorProcessorOptions }) {
      super();
      this.mode = null;
      this.generation = 0;
      this.state = 'off';
      this.error = null;
      this.running = undefined;
      this.quantum = 128;
      this.frames = 0;
      this.processedFrames = 0;
      this.blocks = 0;
      this.referenceFrames = 0;
      this.overruns = 0;
      this.processingMs = 0;
      this.timed = 0;
      this.sinceReport = 0;
      this.stopped = false;
      this.timings = new Float32Array(Math.max(1, options.processorOptions.timingWindow));
      this.sorted = new Float32Array(this.timings.length);
      this.reportFrames = options.processorOptions.reportFrames;
      this.port.onmessage = (event: MessageEvent<AudioProcessorCommand>) => this.command(event.data);
      this.report();
    }

    command(command: AudioProcessorCommand) {
      if (command.type === 'stop') {
        this.stopped = true;
        this.release();
        return;
      }
      this.release();
      this.mode = command.mode;
      this.generation = command.generation;
      this.error = null;
      if (command.type === 'pending') {
        this.state = 'loading';
        this.report();
        return;
      }
      if (command.mode === null) {
        this.state = 'off';
        this.report();
        return;
      }
      this.state = 'loading';
      this.report();
      const generation = command.generation;
      const factory = registry()?.get(command.mode);
      if (!factory) {
        this.fail(`No kernel is registered for the engine ${command.mode}`);
        return;
      }
      // A newer command, or a stop, while the kernel is created makes it stale: it is destroyed unused.
      const current = () => !this.stopped && this.generation === generation;
      const { wasm, options } = command;
      // Compiled off the rendering thread's critical path: a synchronous compile would stall a quantum.
      (wasm ? WebAssembly.compile(wasm as Uint8Array<ArrayBuffer>) : Promise.resolve(undefined))
        .then((module) => (current() ? factory({ sampleRate, module, options }) : undefined))
        .then(
          (kernel) => {
            if (!kernel) return;
            if (current()) this.start(kernel);
            else kernel.destroy?.();
          },
          (error: unknown) => {
            if (current()) this.fail(error);
          }
        );
    }

    start(kernel: AudioKernel) {
      const size = kernel.frameSize;
      if (!Number.isInteger(size) || size <= 0 || !(kernel.latencyFrames >= 0)) {
        kernel.destroy?.();
        this.fail('The kernel has no valid frameSize and latencyFrames');
        return;
      }
      // Over every quantum, frames processed ≥ frames due: the shortfall peaks at size − gcd(size, quantum).
      const delay = size - gcd(size, this.quantum);
      this.running = {
        kernel,
        input: new Float32Array(size),
        reference: new Float32Array(size),
        referenced: false,
        output: new Float32Array(size),
        filled: 0,
        started: false,
        delay,
      };
      this.state = 'active';
      this.timed = 0;
      this.report();
    }

    fail(error: unknown) {
      this.release();
      this.state = 'failed';
      this.error = error instanceof Error ? error.message : String(error);
      this.report();
    }

    release() {
      const running = this.running;
      this.running = undefined;
      try {
        running?.kernel.destroy?.();
      } catch {
        // A kernel that cannot clean up leaves nothing the processor uses.
      }
    }

    /** Run `frames` samples of `input` through the kernel into `output`; false when the kernel threw. */
    run(running: Running, input: Float32Array | undefined, reference: Float32Array | undefined, output: Float32Array) {
      const frames = output.length;
      const { kernel } = running;
      const size = kernel.frameSize;
      if (!running.started) {
        running.delay = size - gcd(size, frames);
        running.started = true;
      }
      // Of the delayed samples, `filled` are still in the input. The rest are the previous output's tail
      // (initially zeros). Since delay < size, this tail always drains before the next frame completes.
      const tail = running.delay - running.filled;
      let written = 0;
      while (written < tail && written < frames) {
        output[written] = running.output[size - tail + written] as number;
        written++;
      }
      let spent = 0;
      for (let offset = 0; offset < frames; ) {
        const count = Math.min(frames - offset, size - running.filled);
        // Indexed copies: a subarray() per fragment would allocate on the rendering thread.
        const at = running.filled - offset;
        for (let index = offset; index < offset + count; index++) {
          running.input[at + index] = input ? (input[index] as number) : 0;
          running.reference[at + index] = reference ? (reference[index] as number) : 0;
        }
        if (reference) running.referenced = true;
        running.filled += count;
        offset += count;
        if (running.filled < size) continue;
        running.filled = 0;
        const started = now();
        kernel.process(running.input, running.referenced ? running.reference : undefined, running.output);
        const took = now() - started;
        spent += took;
        this.processingMs += took;
        running.referenced = false;
        this.timings[this.timed % this.timings.length] = took;
        this.timed++;
        this.blocks++;
        this.processedFrames += size;
        // Play as much as fits directly, leaving only the last frame's tail for the next quantum.
        for (let index = 0; index < size && written < frames; index++) {
          output[written++] = running.output[index] as number;
        }
      }
      // A changed quantum can leave more input unfinished than before. Cover only the shortfall with
      // silence and retain the resulting delay: shortening it would discard queued audio.
      if (written < frames) {
        output.fill(0, written);
        running.delay += frames - written;
      }
      // Date.now() reads whole milliseconds: a quantum counts only when it surely took longer than it lasts.
      if (((spent - resolution) * sampleRate) / 1000 > frames) this.overruns++;
    }

    /** Post a report: every `reportFrames`, and at once when the state changes. */
    report() {
      this.sinceReport = 0;
      let p95: number | null = null;
      let max: number | null = null;
      const count = Math.min(this.timed, this.timings.length);
      if (count > 0) {
        // Slots past `count` may hold a previous engine's timings: they sort last as Infinity.
        const sorted = this.sorted;
        for (let index = 0; index < sorted.length; index++)
          sorted[index] = index < count ? (this.timings[index] as number) : Number.POSITIVE_INFINITY;
        sorted.sort();
        p95 = sorted[Math.min(count - 1, Math.ceil(count * 0.95) - 1)] as number;
        max = sorted[count - 1] as number;
      }
      const running = this.running;
      const report: AudioProcessorReport = {
        mode: this.mode,
        generation: this.generation,
        state: this.state,
        latencyFrames: running ? running.delay + running.kernel.latencyFrames : 0,
        frames: this.frames,
        processedFrames: this.processedFrames,
        blocks: this.blocks,
        referenceFrames: this.referenceFrames,
        processingMsP95: p95,
        processingMsMax: max,
        processingMs: this.processingMs,
        timing: precise ? 'performance' : 'date',
        overruns: this.overruns,
        error: this.error,
      };
      this.port.postMessage(report);
    }

    process(inputs: Float32Array[][], outputs: Float32Array[][]): boolean {
      if (this.stopped) return false;
      const output = (outputs[0] ?? [])[0];
      if (!output) return true;
      const frames = output.length;
      this.quantum = frames;
      const input = inputs[0]?.[0];
      const reference = inputs[1]?.[0];
      if (reference) this.referenceFrames += frames;
      const running = this.running;
      const delay = running?.delay;
      let passed = !running;
      if (running) {
        try {
          this.run(running, input, reference, output);
        } catch (error) {
          this.fail(error);
          passed = true;
        }
      }
      if (passed) {
        if (input) output.set(input);
        else output.fill(0);
      }
      // Any further output channels carry the same audio.
      const channels = outputs[0] ?? [];
      for (let channel = 1; channel < channels.length; channel++) (channels[channel] as Float32Array).set(output);
      this.frames += frames;
      this.sinceReport += frames;
      if (this.sinceReport >= this.reportFrames || running?.delay !== delay) this.report();
      return true;
    }
  }

  registerProcessor(name, AudioProcessor);
}

/** The processor's worklet module source. */
export const AUDIO_PROCESSOR_WORKLET_SOURCE = `(${audioProcessorWorklet.toString()})(${JSON.stringify(AUDIO_PROCESSOR)}, ${JSON.stringify(AUDIO_KERNEL_REGISTRY)});`;

/**
 * The worklet module source that registers an engine's kernel factory under `id`. `kernelSource` is the factory's
 * source: a function expression that references nothing outside itself.
 */
export function audioKernelModuleSource(id: string, kernelSource: string): string {
  const key = JSON.stringify(AUDIO_KERNEL_REGISTRY);
  return `{ const kernels = (globalThis[Symbol.for(${key})] ??= new Map()); kernels.set(${JSON.stringify(id)}, (${kernelSource})); }`;
}
