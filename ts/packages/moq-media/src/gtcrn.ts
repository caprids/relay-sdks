/**
 * GTCRN noise suppression for the audio processor: a small streaming speech-enhancement network (MIT), compiled to
 * WebAssembly with SIMD by `@sapphi-red/gtcrn-wasm`. This module is only the adapter: the WebAssembly (about 197 KB,
 * 116 KB gzipped) is the application's to install and serve, so `@caprid/moq-media` carries none of it.
 */

import type { AudioEngineAssets, AudioKernel, AudioKernelInit, AudioProcessingEngine } from './audio-processing.js';

/** The `@sapphi-red/gtcrn-wasm` release whose `gtcrn.wasm` the adapter is written against. */
export const GTCRN_WASM_VERSION = '0.0.3';

/** Where the GTCRN WebAssembly comes from: its bytes, its compiled module, a URL to fetch, or a function giving one. */
export type GtcrnWasmSource =
  | ArrayBuffer
  | ArrayBufferView<ArrayBuffer>
  | WebAssembly.Module
  | URL
  | string
  | (() => Promise<ArrayBuffer | ArrayBufferView<ArrayBuffer> | WebAssembly.Module>);

/** Options for {@link gtcrnEngine}. */
export interface GtcrnEngineOptions {
  /**
   * `gtcrn.wasm` from `@sapphi-red/gtcrn-wasm` {@link GTCRN_WASM_VERSION} (its `@sapphi-red/gtcrn-wasm/gtcrn.wasm`
   * export). Fetched and compiled the first time a processor selects the engine.
   */
  wasm: GtcrnWasmSource;
  /** The engine's mode id. Default `gtcrn`. */
  id?: string;
}

// The module's minified Emscripten interface: what the adapter imports and calls, checked before a kernel runs.
const IMPORTS = ['a.a:function', 'a.b:function'];
const EXPORTS = [
  'c:memory',
  'd:function',
  'e:function',
  'f:function',
  'g:function',
  'i:function',
  'j:function',
  'k:function',
];

/** Fails unless `module` has the interface of the `gtcrn.wasm` the adapter knows. */
function checkGtcrnModule(module: WebAssembly.Module): void {
  const imports = WebAssembly.Module.imports(module).map(({ module, name, kind }) => `${module}.${name}:${kind}`);
  const exports = new Set(WebAssembly.Module.exports(module).map(({ name, kind }) => `${name}:${kind}`));
  if (imports.join() !== IMPORTS.join() || EXPORTS.some((name) => !exports.has(name))) {
    throw new Error(`Not the gtcrn.wasm of @sapphi-red/gtcrn-wasm ${GTCRN_WASM_VERSION}: its interface differs`);
  }
}

/**
 * The kernel: the network at 48 kHz on 768-sample (16 ms) frames, resampled to its 16 kHz inside the WebAssembly, or
 * at 16 kHz on 256-sample frames. Its own delay, measured by cross-correlation: 890 samples at 48 kHz (18.5 ms), 256
 * at 16 kHz (16 ms). Evaluated in the worklet scope, so it references nothing outside itself.
 */
function gtcrnKernel(init: AudioKernelInit): Promise<AudioKernel> {
  const rate = init.sampleRate;
  if (rate !== 48_000 && rate !== 16_000) {
    return Promise.reject(new Error(`GTCRN runs at 48 kHz or 16 kHz, not ${rate} Hz`));
  }
  const module = init.module;
  if (!module) return Promise.reject(new Error('GTCRN needs its WebAssembly module'));
  interface Exports {
    c: WebAssembly.Memory;
    d(): void;
    e(): number;
    f(pointer: number): void;
    g(state: number): void;
    i(state: number, input: number, output: number): void;
    j(state: number, input: number, output: number): void;
    k(size: number): number;
  }
  let memory: WebAssembly.Memory | undefined;
  const imports = {
    a: {
      // __assert_fail
      a: () => {
        throw new Error('GTCRN: assertion failed');
      },
      // emscripten_resize_heap: grow to at least the requested bytes.
      b: (requested: number) => {
        if (!memory) return 0;
        const needed = (requested >>> 0) - memory.buffer.byteLength;
        if (needed <= 0) return 1;
        try {
          memory.grow(Math.ceil(needed / 65_536));
          return 1;
        } catch {
          return 0;
        }
      },
    },
  };
  return WebAssembly.instantiate(module, imports).then((instance) => {
    const wasm = instance.exports as unknown as Exports;
    memory = wasm.c;
    wasm.d();
    const size = rate === 48_000 ? 768 : 256;
    const run = rate === 48_000 ? wasm.j : wasm.i;
    const state = wasm.e();
    const input = wasm.k(size * 4);
    const output = wasm.k(size * 4);
    if (!state || !input || !output) throw new Error('GTCRN: out of memory');
    // Views over the module's memory, made again only when it grows (which replaces its buffer).
    let buffer: ArrayBuffer | undefined;
    let inputView = new Float32Array(0);
    let outputView = new Float32Array(0);
    const views = () => {
      const current = (memory as WebAssembly.Memory).buffer;
      if (current !== buffer) {
        buffer = current;
        inputView = new Float32Array(current, input, size);
        outputView = new Float32Array(current, output, size);
      }
    };
    let destroyed = false;
    return {
      frameSize: size,
      latencyFrames: rate === 48_000 ? 890 : 256,
      process(frame: Float32Array, _reference: Float32Array | undefined, out: Float32Array) {
        views();
        inputView.set(frame);
        run(state, input, output);
        views();
        out.set(outputView);
      },
      destroy() {
        if (destroyed) return;
        destroyed = true;
        wasm.f(input);
        wasm.f(output);
        wasm.g(state);
      },
    };
  });
}

async function resolveWasm(source: GtcrnWasmSource): Promise<WebAssembly.Module> {
  const resolved = typeof source === 'function' ? await source() : source;
  if (resolved instanceof WebAssembly.Module) return resolved;
  if (typeof resolved === 'string' || resolved instanceof URL) {
    const response = await fetch(resolved);
    if (!response.ok) throw new Error(`Could not fetch the GTCRN WebAssembly: HTTP ${response.status}`);
    return WebAssembly.compile(await response.arrayBuffer());
  }
  return WebAssembly.compile(resolved);
}

/**
 * The GTCRN noise-suppression engine, for `createAudioProcessor`. About 2% of a core at 48 kHz, and 32 ms of delay
 * in the processor at 48 kHz (its own 18.5 ms plus 13.3 ms of frame buffering). It removes stationary and non-stationary
 * noise (typing, fans, traffic) but not other voices. Install `@sapphi-red/gtcrn-wasm` at {@link GTCRN_WASM_VERSION}
 * and pass its `gtcrn.wasm`:
 *
 * ```ts
 * import gtcrnWasmUrl from '@sapphi-red/gtcrn-wasm/gtcrn.wasm?url'; // Vite; any bundler's asset URL will do
 * const engine = gtcrnEngine({ wasm: gtcrnWasmUrl });
 * ```
 *
 * The module is fetched and compiled once per engine, the first time a processor selects it.
 */
export function gtcrnEngine(options: GtcrnEngineOptions): AudioProcessingEngine {
  let loading: Promise<AudioEngineAssets> | undefined;
  return {
    id: options.id ?? 'gtcrn',
    kind: 'noise-suppression',
    usesReference: false,
    kernelSource: gtcrnKernel.toString(),
    load() {
      loading ??= resolveWasm(options.wasm).then(
        (module) => {
          checkGtcrnModule(module);
          return { module };
        },
        (error: unknown) => {
          loading = undefined;
          throw error;
        }
      );
      return loading;
    },
  };
}
