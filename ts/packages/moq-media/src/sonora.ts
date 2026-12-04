/**
 * Echo cancellation for the audio processor, the same in every browser: sonora, WebRTC's audio processing module
 * (AEC3, its high-pass filter, and optionally its noise suppressor and AGC2) ported to Rust (BSD-3-Clause), compiled to
 * WebAssembly with SIMD (src/sonora-wasm.ts, built by scripts/build-sonora-wasm.sh). The module is about 508 KB (181 KB
 * gzipped): `load()` imports it dynamically, so a bundler splits it into a chunk of its own, fetched only when a
 * processor first selects the engine.
 */

import type { AudioEngineAssets, AudioKernel, AudioKernelInit, AudioProcessingEngine } from './audio-processing.js';

/** Options for {@link sonoraEngine}. */
export interface SonoraEngineOptions {
  /** The engine's mode id. Default `sonora`. */
  id?: string;
  /**
   * Run WebRTC's own noise suppressor (a Wiener filter) after the echo canceller. Default false: a neural suppressor
   * does better, and the browser's suppression should stay off either way.
   */
  noiseSuppression?: boolean;
  /** Run AGC2's adaptive digital gain and limiter after it. Default false. */
  gainControl?: boolean;
}

/** What the kernel gets from `load()`. */
interface SonoraOptions {
  flags: number;
}

/**
 * The kernel: sonora at 48 kHz on 480-sample (10 ms) frames. The reference frame goes in first, then the microphone
 * frame. Its own delay, by cross-correlation of its output against white-noise bursts: 238 samples (5.0 ms), or 526
 * (11.0 ms) with its noise suppressor. Evaluated in the worklet scope, so it references nothing outside itself.
 */
async function sonoraKernel(init: AudioKernelInit): Promise<AudioKernel> {
  if (init.sampleRate !== 48_000) throw new Error(`sonora runs at 48 kHz, not ${init.sampleRate} Hz`);
  if (!init.module) throw new Error('sonora needs its WebAssembly module');
  interface Exports {
    memory: WebAssembly.Memory;
    sonora_create(rate: number, flags: number): number;
    sonora_capture(engine: number): number;
    sonora_render(engine: number): number;
    sonora_output(engine: number): number;
    sonora_process(engine: number, hasRender: number): number;
    sonora_destroy(engine: number): void;
  }
  const flags = (init.options as SonoraOptions).flags;
  const wasm = (await WebAssembly.instantiate(init.module, {})).exports as unknown as Exports;
  const size = 480;
  const engine = wasm.sonora_create(48_000, flags);
  if (!engine) throw new Error('sonora: could not create the engine');
  const capture = wasm.sonora_capture(engine);
  const render = wasm.sonora_render(engine);
  const output = wasm.sonora_output(engine);
  // Views over the module's memory, made again only when it grows (which replaces its buffer).
  let buffer: ArrayBuffer | undefined;
  let captureView = new Float32Array(0);
  let renderView = new Float32Array(0);
  let outputView = new Float32Array(0);
  const views = () => {
    const current = wasm.memory.buffer;
    if (current === buffer) return;
    buffer = current;
    captureView = new Float32Array(current, capture, size);
    renderView = new Float32Array(current, render, size);
    outputView = new Float32Array(current, output, size);
  };
  let destroyed = false;
  return {
    frameSize: size,
    latencyFrames: flags & 1 ? 526 : 238,
    process(input: Float32Array, reference: Float32Array | undefined, out: Float32Array) {
      views();
      captureView.set(input);
      if (reference) renderView.set(reference);
      const result = wasm.sonora_process(engine, reference ? 1 : 0);
      if (result !== 0) throw new Error(`sonora refused a frame (${result})`);
      views();
      out.set(outputView);
    },
    destroy() {
      if (destroyed) return;
      destroyed = true;
      wasm.sonora_destroy(engine);
    },
  };
}

function base64Bytes(base64: string): Uint8Array<ArrayBuffer> {
  const native = (Uint8Array as unknown as { fromBase64?: (value: string) => Uint8Array<ArrayBuffer> }).fromBase64;
  if (typeof native === 'function') return native(base64);
  const binary = atob(base64);
  const bytes = new Uint8Array(binary.length);
  for (let index = 0; index < binary.length; index++) bytes[index] = binary.charCodeAt(index);
  return bytes;
}

let bytes: Promise<Uint8Array<ArrayBuffer>> | undefined;
function loadSonora(): Promise<Uint8Array<ArrayBuffer>> {
  bytes ??= import('./sonora-wasm.js').then(
    ({ SONORA_WASM_BASE64 }) => base64Bytes(SONORA_WASM_BASE64),
    (error: unknown) => {
      bytes = undefined;
      throw error;
    }
  );
  return bytes;
}

/**
 * The sonora echo-cancellation engine, for `createAudioProcessor`: WebRTC's AEC3, which removes from the microphone
 * the far-end audio the page plays. Connect that audio to the processor node's reference input
 * (`player.output.connect(processor.node, 0, AUDIO_PROCESSOR_REFERENCE_INPUT)`) and play it directly: unlike the
 * browser's echo canceller, it needs no WebRTC loopback in Chromium. Open the microphone with `echoCancellation: false`.
 * Without a reference it only high-pass filters. It runs at 48 kHz, on 10 ms frames, adding 14.3 ms in the processor
 * (20.3 ms with its noise suppressor); AEC3 finds the delay between the reference and its echo itself.
 *
 * To chain a neural suppressor after it, run a second processor with that engine on its output.
 */
export function sonoraEngine(options: SonoraEngineOptions = {}): AudioProcessingEngine {
  const flags = (options.noiseSuppression ? 1 : 0) | (options.gainControl ? 2 : 0);
  return {
    id: options.id ?? 'sonora',
    kind: options.noiseSuppression ? 'echo-cancellation-and-noise-suppression' : 'echo-cancellation',
    usesReference: true,
    kernelSource: sonoraKernel.toString(),
    async load(): Promise<AudioEngineAssets> {
      return { wasm: await loadSonora(), options: { flags } satisfies SonoraOptions };
    },
  };
}
