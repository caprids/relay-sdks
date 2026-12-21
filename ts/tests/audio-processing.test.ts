import { resolveObjectURL } from 'node:buffer';
import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { pathToFileURL } from 'node:url';
import {
  AUDIO_PROCESSOR_REFERENCE_INPUT,
  type AudioEngineAssets,
  type AudioKernelInit,
  type AudioProcessingEngine,
  type AudioProcessor,
  type AudioProcessorStats,
  createAudioProcessor,
  echoCancellationEngine,
  GTCRN_WASM_VERSION,
  gtcrnEngine,
  noiseSuppressionEngine,
  sonoraEngine,
} from '@caprid/moq-media';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

// A fake Web Audio graph that runs the processor's real worklet source and each engine's real kernel module: the
// context renders configurable quanta through the node, with what the test puts on its microphone and reference inputs,
// and ports deliver messages synchronously.
const RATE = 48_000;
const QUANTUM = 128;
const REGISTRY = Symbol.for('caprid.audio-kernels');

type ProcessorInstance = {
  port: { onmessage: ((event: { data: unknown }) => void) | null; postMessage(message: unknown): void };
  process(inputs: Float32Array[][], outputs: Float32Array[][]): boolean;
};
type ProcessorClass = new (options: unknown) => ProcessorInstance;

class FakeContext {
  sampleRate: number;
  processors = new Map<string, ProcessorClass>();
  modules: string[] = [];
  audioWorklet = {
    addModule: vi.fn(async (url: string) => {
      const blob = resolveObjectURL(url);
      if (!blob) throw new Error('Not a blob URL');
      const source = await blob.text();
      this.modules.push(source);
      class Base {
        port = { onmessage: null as ((event: { data: unknown }) => void) | null, postMessage: (_: unknown) => {} };
      }
      vi.stubGlobal('sampleRate', this.sampleRate);
      new Function('AudioWorkletProcessor', 'registerProcessor', source)(
        Base,
        (name: string, processor: ProcessorClass) => this.processors.set(name, processor),
      );
    }),
  };
  constructor(sampleRate = RATE) {
    this.sampleRate = sampleRate;
  }
}

let context: FakeContext;
let node: FakeWorkletNode;
class FakeWorkletNode {
  processor: ProcessorInstance;
  alive = true;
  quantum = QUANTUM;
  latencyFrames = 0;
  options: { numberOfInputs: number; outputChannelCount: number[]; channelCount: number };
  connections: unknown[][] = [];
  connect = vi.fn((...args: unknown[]) => this.connections.push(args));
  disconnect = vi.fn();
  port: { onmessage: ((event: { data: unknown }) => void) | null; postMessage(message: unknown): void; close(): void };
  constructor(fake: FakeContext, name: string, options: FakeWorkletNode['options']) {
    const Processor = fake.processors.get(name);
    if (!Processor) throw new Error(`No processor ${name}`);
    this.options = options;
    this.processor = new Processor(options);
    this.port = {
      onmessage: null,
      postMessage: (message) => this.processor.port.onmessage?.({ data: message }),
      close: vi.fn(),
    };
    this.processor.port.postMessage = (message) => {
      this.latencyFrames = (message as { latencyFrames: number }).latencyFrames;
      this.port.onmessage?.({ data: message });
    };
    node = this;
  }
  /** Render `input` (and `reference`, when given) through the processor, quantum by quantum; returns the output. */
  render(input: Float32Array | null, reference?: Float32Array, frames = input?.length ?? 0): Float32Array {
    const out = new Float32Array(frames);
    const { quantum } = this;
    for (let at = 0; at + quantum <= frames; at += quantum) {
      const channel = new Float32Array(quantum);
      const inputs = [
        input ? [input.slice(at, at + quantum)] : [],
        reference ? [reference.slice(at, at + quantum)] : [],
      ];
      this.alive = this.processor.process(inputs, [[channel]]);
      out.set(channel, at);
    }
    return out;
  }
}

beforeEach(() => {
  context = new FakeContext();
  vi.stubGlobal('AudioWorkletNode', FakeWorkletNode);
});
afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
  delete (globalThis as Record<symbol, unknown>)[REGISTRY];
});

/** Let the kernel factory's promise and the reports it causes settle. */
const settle = () => new Promise((resolve) => setTimeout(resolve, 0));

/** A JavaScript engine: scales the microphone and subtracts `reference × subtract`, on frames of `frameSize`. */
function scaleEngine(options: { id?: string; frameSize?: number; latencyFrames?: number; fail?: string } = {}) {
  const kernel = (init: AudioKernelInit) => {
    const { frameSize, latencyFrames, scale, subtract, fail, throwAfter } = init.options as {
      frameSize: number;
      latencyFrames: number;
      scale: number;
      subtract: number;
      fail?: string;
      throwAfter?: number;
    };
    if (fail) throw new Error(fail);
    let calls = 0;
    return Promise.resolve({
      frameSize,
      latencyFrames,
      process(input: Float32Array, reference: Float32Array | undefined, output: Float32Array) {
        if (throwAfter !== undefined && ++calls > throwAfter) throw new Error('kernel broke');
        for (let index = 0; index < frameSize; index++) {
          output[index] = (input[index] as number) * scale - (reference ? (reference[index] as number) * subtract : 0);
        }
      },
    });
  };
  const load = vi.fn(
    async (): Promise<AudioEngineAssets> => ({
      options: {
        frameSize: options.frameSize ?? 480,
        latencyFrames: options.latencyFrames ?? 0,
        scale: 0.5,
        subtract: 1,
        fail: options.fail,
      },
    }),
  );
  return {
    id: options.id ?? 'scale',
    kind: 'echo-cancellation',
    usesReference: true,
    kernelSource: kernel.toString(),
    load,
  } satisfies AudioProcessingEngine;
}

/** A processor that reports after every quantum, so its stats are always current. */
const create = (options: Parameters<typeof createAudioProcessor>[1] = {}) =>
  createAudioProcessor(context, { reportIntervalMs: 1, ...options });

const ramp = (frames: number) => Float32Array.from({ length: frames }, (_, index) => ((index % 1000) + 1) / 1000);

describe('createAudioProcessor', () => {
  it('passes audio through unchanged, with no delay, while off', async () => {
    const processor = await create();
    expect(processor.mode).toBe('off');
    expect(processor.modes).toEqual(['off']);
    expect(node.options).toMatchObject({ numberOfInputs: 2, outputChannelCount: [1], channelCount: 1 });
    const input = ramp(QUANTUM * 10);
    expect(node.render(input)).toEqual(input);
    expect(processor.stats).toMatchObject({ state: 'off', latencyUs: 0, blocks: 0 });
    expect(processor.stats.renderedUs).toBeGreaterThan(0);
  });

  it('runs a kernel on its own frame size, delayed just enough that a frame is always ready', async () => {
    const engine = scaleEngine({ frameSize: 480, latencyFrames: 10 });
    const processor = await create({ engines: [engine] });
    node.render(null, undefined, QUANTUM);
    await processor.setMode('scale');
    expect(processor.stats.state).toBe('active');
    const input = ramp(QUANTUM * 60);
    const output = node.render(input);
    // 480 − gcd(480, 128): the shortfall a 480-frame kernel can leave over 128-frame quanta.
    const delay = 448;
    expect(Array.from(output.subarray(0, delay))).toEqual(new Array(delay).fill(0));
    for (let index = delay; index < output.length; index++) {
      expect(output[index]).toBeCloseTo((input[index - delay] as number) * 0.5, 6);
    }
    expect(processor.latencyUs).toBe(Math.round(((delay + 10) * 1e6) / RATE));
    expect(processor.stats.blocks).toBe(Math.floor(input.length / 480));
    expect(processor.stats.processingMsP95).not.toBeNull();
    expect(engine.load).toHaveBeenCalledTimes(1);
  });

  it('buffers a frame that is a whole number of quanta by one quantum less', async () => {
    const processor = await create({
      engines: [scaleEngine({ frameSize: 768, latencyFrames: 890 })],
    });
    await processor.setMode('scale');
    const input = ramp(QUANTUM * 30);
    const output = node.render(input);
    expect(output[639]).toBe(0);
    expect(output[640]).toBeCloseTo((input[0] as number) * 0.5, 6);
    expect(processor.latencyUs).toBe(Math.round(((640 + 890) * 1e6) / RATE));
  });

  it.each([
    // Kernel size, render quantum, expected buffering delay (size − gcd(size, quantum)).
    [256, 128, 128],
    [256, 512, 0],
    [256, 1024, 0],
    [480, 128, 448],
    [480, 512, 448],
    [480, 1024, 448],
    [768, 128, 640],
    [768, 512, 512],
    [768, 1024, 512],
  ])(
    'preserves samples when a %i-frame kernel starts before the first %i-frame render',
    async (frameSize, quantum, delay) => {
      const processor = await create({ engines: [scaleEngine({ frameSize, latencyFrames: 10 })] });
      await processor.setMode('scale');
      node.quantum = quantum;
      const input = ramp(quantum * 16);
      const output = node.render(input);
      const expected = new Float32Array(input.length);
      expected.set(
        input.subarray(0, input.length - delay).map((sample) => sample * 0.5),
        delay,
      );
      expect(output.findIndex((sample, i) => sample !== expected[i])).toBe(-1);
      expect(node.latencyFrames).toBe(delay + 10);
      expect(processor.latencyUs).toBe(Math.round(((delay + 10) * 1e6) / RATE));
    },
  );

  it('keeps queued output and partial input across quantum changes and reports any extra silence immediately', async () => {
    const processor = await create({
      engines: [scaleEngine({ frameSize: 768, latencyFrames: 10 })],
      reportIntervalMs: 1000,
    });
    await processor.setMode('scale');
    const input = ramp(1024 + 384 + 4096);
    node.quantum = 512;
    const first = node.render(input.slice(0, 1024));
    expect(node.latencyFrames).toBe(512 + 10);
    // 256 samples remain queued and 256 are in the next input frame. Three short quanta exhaust
    // the queue before the next frame completes, requiring 128 more samples of delay.
    node.quantum = 128;
    const short = node.render(input.slice(1024, 1408));
    expect(node.latencyFrames).toBe(640 + 10);
    node.quantum = 1024;
    const large = node.render(input.slice(1408));
    const scaled = input.map((sample) => sample * 0.5);
    expect(first.slice(0, 512)).toEqual(new Float32Array(512));
    expect(first.slice(512)).toEqual(scaled.slice(0, 512));
    expect(short.slice(0, 256)).toEqual(scaled.slice(512, 768));
    expect(short.slice(256)).toEqual(new Float32Array(128));
    expect(large).toEqual(scaled.slice(768, 768 + large.length));
    expect(node.latencyFrames).toBe(640 + 10);
  });

  it('hands the kernel the reference only while something feeds the reference input', async () => {
    const processor = await create({ engines: [scaleEngine({ frameSize: 128 })] });
    await processor.setMode('scale');
    const input = new Float32Array(QUANTUM * 4).fill(1);
    expect(Array.from(new Set(node.render(input)))).toEqual([0.5]);
    expect(Array.from(new Set(node.render(input, new Float32Array(input.length).fill(0.25))))).toEqual([0.25]);
    expect(processor.stats.referenceUs).toBe(Math.round((QUANTUM * 4 * 1e6) / RATE));
    expect(AUDIO_PROCESSOR_REFERENCE_INPUT).toBe(1);
  });

  it('starts in the asked mode, passing audio through until the engine runs', async () => {
    const reports: AudioProcessorStats[] = [];
    const processor = await create({
      engines: [scaleEngine({ frameSize: 128 })],
      mode: 'scale',
      onstats: (stats) => reports.push(stats),
    });
    expect(processor.mode).toBe('scale');
    expect(processor.stats.state).toBe('loading');
    const input = new Float32Array(QUANTUM).fill(1);
    expect(node.render(input)[0]).toBe(1);
    await settle();
    node.render(input);
    expect(processor.stats.state).toBe('active');
    expect(node.render(input)[0]).toBe(0.5);
    expect(reports.map((report) => report.state)).toContain('active');
  });

  it('switches back to off, dropping the delay', async () => {
    const processor = await create({ engines: [scaleEngine({ frameSize: 768 })] });
    await processor.setMode('scale');
    node.render(ramp(QUANTUM * 8));
    expect(processor.latencyUs).toBeGreaterThan(0);
    await processor.setMode('off');
    const input = ramp(QUANTUM * 2);
    expect(node.render(input)).toEqual(input);
    expect(processor.stats).toMatchObject({ mode: 'off', state: 'off', latencyUs: 0 });
  });

  it('settles an earlier switch with a later one', async () => {
    const processor = await create({
      engines: [scaleEngine({ id: 'a', frameSize: 128 }), scaleEngine({ id: 'b', frameSize: 256 })],
    });
    const first = processor.setMode('a');
    const second = processor.setMode('b');
    await expect(Promise.all([first, second])).resolves.toBeDefined();
    node.render(null, undefined, QUANTUM);
    expect(processor.stats).toMatchObject({ mode: 'b', state: 'active' });
  });

  it('stops the previous engine at once and passes audio through while the next one loads', async () => {
    const slow = scaleEngine({ id: 'slow', frameSize: 128 });
    let finish: (() => void) | undefined;
    slow.load.mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          finish = () => resolve({ options: { frameSize: 128, latencyFrames: 0, scale: 0.25, subtract: 0 } });
        }),
    );
    const processor = await create({ engines: [scaleEngine({ frameSize: 128 }), slow] });
    await processor.setMode('scale');
    const input = new Float32Array(QUANTUM).fill(1);
    expect(node.render(input)[0]).toBe(0.5);
    const switching = processor.setMode('slow');
    await settle();
    expect(processor.stats).toMatchObject({ mode: 'slow', state: 'loading', latencyUs: 0 });
    expect(node.render(input)[0]).toBe(1);
    finish?.();
    await switching;
    expect(processor.stats.state).toBe('active');
    expect(node.render(input)[0]).toBe(0.25);
  });

  it('settles a switch still loading when a later switch or close comes', async () => {
    const slow = scaleEngine({ id: 'slow', frameSize: 128 });
    let finish: (() => void) | undefined;
    slow.load.mockImplementation(
      () =>
        new Promise((resolve) => {
          finish = () => resolve({ options: { frameSize: 128, latencyFrames: 0, scale: 0.25, subtract: 0 } });
        }),
    );
    const processor = await create({ engines: [slow] });
    const loading = processor.setMode('slow');
    await settle();
    await processor.setMode('off');
    await expect(loading).resolves.toBeUndefined();
    // The load finishing late changes nothing.
    finish?.();
    await settle();
    expect(processor.stats).toMatchObject({ mode: 'off', state: 'off' });
    const input = ramp(QUANTUM);
    expect(node.render(input)).toEqual(input);
    const again = processor.setMode('slow');
    await settle();
    processor.close();
    await expect(again).resolves.toBeUndefined();
  });

  it('fails open when the kernel cannot start, and says why', async () => {
    const processor = await create({ engines: [scaleEngine({ fail: 'no SIMD' })] });
    await expect(processor.setMode('scale')).rejects.toThrow('no SIMD');
    expect(processor.stats).toMatchObject({ mode: 'scale', state: 'failed', error: 'no SIMD', latencyUs: 0 });
    const input = ramp(QUANTUM);
    expect(node.render(input)).toEqual(input);
  });

  it('fails open when the engine cannot load', async () => {
    const engine = scaleEngine();
    engine.load.mockRejectedValueOnce(new Error('HTTP 404'));
    const processor = await create({ engines: [engine] });
    await expect(processor.setMode('scale')).rejects.toThrow('HTTP 404');
    const input = ramp(QUANTUM);
    expect(node.render(input)).toEqual(input);
    expect(processor.stats).toMatchObject({ state: 'failed', error: 'HTTP 404' });
    await processor.setMode('scale');
    expect(processor.stats).toMatchObject({ state: 'active', error: null });
  });

  it('reports no delay once a switch away from a running engine fails, before the worklet reports', async () => {
    const failing = scaleEngine({ id: 'failing' });
    failing.load.mockRejectedValueOnce(new Error('HTTP 404'));
    const processor = await create({ engines: [scaleEngine({ frameSize: 768, latencyFrames: 890 }), failing] });
    await processor.setMode('scale');
    expect(processor.latencyUs).toBeGreaterThan(0);
    // Messages to the worklet arrive a task later, as across a real port: the load fails first.
    const deliver = node.port.postMessage;
    node.port.postMessage = (message) => setTimeout(() => deliver(message), 0);
    const switching = processor.setMode('failing');
    expect(processor.latencyUs).toBe(0);
    await expect(switching).rejects.toThrow('HTTP 404');
    expect(processor.stats).toMatchObject({ state: 'failed', error: 'HTTP 404', latencyUs: 0 });
    await settle();
    expect(processor.stats).toMatchObject({ state: 'failed', latencyUs: 0 });
    const input = ramp(QUANTUM);
    expect(node.render(input)).toEqual(input);
  });

  it('keeps no delay from a report the worklet sent before it took a switch', async () => {
    const reports: AudioProcessorStats[] = [];
    const processor = await create({
      engines: [scaleEngine({ frameSize: 768, latencyFrames: 890 })],
      onstats: (stats) => reports.push(stats),
    });
    await processor.setMode('scale');
    node.render(ramp(QUANTUM * 8));
    expect(processor.latencyUs).toBeGreaterThan(0);
    // Messages to the worklet arrive a task later, as across a real port: the worklet still runs the engine, and
    // reports it, after the switch to off.
    const deliver = node.port.postMessage;
    node.port.postMessage = (message) => setTimeout(() => deliver(message), 0);
    const switching = processor.setMode('off');
    reports.length = 0;
    node.render(ramp(QUANTUM * 2));
    expect(reports.length).toBeGreaterThan(0);
    expect(reports.every((report) => report.latencyUs === 0 && report.state === 'off')).toBe(true);
    expect(processor.latencyUs).toBe(0);
    await switching;
    expect(processor.stats).toMatchObject({ mode: 'off', state: 'off', latencyUs: 0 });
  });

  it('fails open when the kernel throws', async () => {
    const engine = scaleEngine({ frameSize: 128 });
    engine.load.mockResolvedValueOnce({
      options: { frameSize: 128, latencyFrames: 0, scale: 0.5, subtract: 0, throwAfter: 2 },
    });
    const processor = await create({ engines: [engine] });
    await processor.setMode('scale');
    const input = new Float32Array(QUANTUM * 4).fill(1);
    expect(Array.from(node.render(input))).toEqual([...new Array(256).fill(0.5), ...new Array(256).fill(1)]);
    expect(processor.stats).toMatchObject({ state: 'failed', error: 'kernel broke', latencyUs: 0 });
  });

  it('counts the quanta in which the kernel took longer than the quantum lasts', async () => {
    let nowMs = 0;
    vi.spyOn(performance, 'now').mockImplementation(() => {
      nowMs += 2;
      return nowMs;
    });
    const processor = await create({ engines: [scaleEngine({ frameSize: 128 })] });
    await processor.setMode('scale');
    node.render(new Float32Array(QUANTUM * 3));
    // Each frame "took" 2 ms, less than a 2.67 ms quantum.
    expect(processor.stats.overruns).toBe(0);
    vi.mocked(performance.now).mockImplementation(() => {
      nowMs += 3;
      return nowMs;
    });
    node.render(new Float32Array(QUANTUM * 4));
    expect(processor.stats.overruns).toBe(4);
    expect(processor.stats.processingMsMax).toBe(3);
    // 3 frames of 2 ms and 4 of 3 ms, over 7 × 128 frames.
    expect(processor.stats.load).toBeCloseTo((18 * RATE) / 1000 / (7 * QUANTUM), 6);
    expect(processor.stats.timing).toBe('performance');
  });

  it('refuses unknown modes and ambiguous engines', async () => {
    await expect(create({ mode: 'gtcrn' })).rejects.toThrow(RangeError);
    await expect(create({ engines: [scaleEngine(), scaleEngine()] })).rejects.toThrow('Two engines share the id scale');
    await expect(create({ engines: [scaleEngine({ id: 'off' })] })).rejects.toThrow(RangeError);
    const processor = await create();
    await expect(processor.setMode('scale')).rejects.toThrow(RangeError);
  });

  it('loads each module once per context', async () => {
    const engine = scaleEngine({ frameSize: 128 });
    const first = await create({ engines: [engine] });
    await first.setMode('scale');
    const second = await create({ engines: [engine] });
    await second.setMode('scale');
    expect(context.audioWorklet.addModule).toHaveBeenCalledTimes(2);
    const other = { ...scaleEngine({ frameSize: 128 }), kernelSource: '() => { throw new Error("other"); }' };
    const third = await create({ engines: [other] });
    await expect(third.setMode('scale')).rejects.toThrow('Another engine is already registered as scale');
  });

  it('stops the worklet on close', async () => {
    const processor = await create({ engines: [scaleEngine({ frameSize: 128 })] });
    await processor.setMode('scale');
    processor.close();
    node.render(new Float32Array(QUANTUM));
    expect(node.alive).toBe(false);
    expect(node.disconnect).toHaveBeenCalled();
    await expect(processor.setMode('off')).rejects.toThrow('closed');
  });
});

describe('gtcrnEngine', () => {
  const require = createRequire(import.meta.url);
  const wasmPath = require.resolve('@sapphi-red/gtcrn-wasm/gtcrn.wasm');

  // A voice-like harmonic series, on for 250 ms and off for 250 ms, under steady noise.
  function speechInNoise(seconds: number) {
    const clean = new Float32Array(RATE * seconds);
    const noisy = new Float32Array(clean.length);
    let seed = 1;
    for (let index = 0; index < clean.length; index++) {
      const t = index / RATE;
      let voice = 0;
      if (Math.floor(t * 4) % 2 === 0) for (let h = 1; h <= 8; h++) voice += Math.sin(2 * Math.PI * 150 * h * t) / h;
      seed = (seed * 1_103_515_245 + 12_345) & 0x7fffffff;
      clean[index] = 0.1 * voice;
      noisy[index] = (clean[index] as number) + 0.03 * ((seed / 0x7fffffff) * 2 - 1);
    }
    return { clean, noisy };
  }
  const rms = (samples: Float32Array) =>
    Math.sqrt(samples.reduce((sum, value) => sum + value * value, 0) / samples.length);

  it('is the version the adapter is written against', async () => {
    // The package exports no package.json: read the one beside its dist/gtcrn.wasm.
    const manifest = JSON.parse(await readFile(new URL('../package.json', pathToFileURL(wasmPath)), 'utf8'));
    expect(manifest).toMatchObject({ name: '@sapphi-red/gtcrn-wasm', version: GTCRN_WASM_VERSION });
  });

  it('suppresses noise at 48 kHz, as late as it reports', async () => {
    const wasm = new Uint8Array(await readFile(wasmPath));
    let processor: AudioProcessor | undefined;
    try {
      processor = await create({ engines: [gtcrnEngine({ wasm })] });
      await processor.setMode('gtcrn');
      const { clean, noisy } = speechInNoise(3);
      const output = node.render(noisy);
      expect(output.every(Number.isFinite)).toBe(true);
      // 768 − 128 frames of buffering, then GTCRN's own 890.
      const latency = 640 + 890;
      expect(processor.latencyUs).toBe(Math.round((latency * 1e6) / RATE));
      // The output lines up with the input best at that delay.
      let best = { lag: 0, score: Number.NEGATIVE_INFINITY };
      for (let lag = 1400; lag <= 1700; lag += 2) {
        let score = 0;
        for (let index = RATE; index < clean.length - 2_000; index++) {
          score += (clean[index] as number) * (output[index + lag] as number);
        }
        if (score > best.score) best = { lag, score };
      }
      expect(Math.abs(best.lag - latency)).toBeLessThanOrEqual(2);
      // A pause in the voice, 1.25 s to 1.5 s in: noise only. GTCRN takes it down by over 20 dB.
      const pause = (samples: Float32Array, shift: number) => samples.subarray(RATE * 1.3 + shift, RATE * 1.45 + shift);
      expect(20 * Math.log10(rms(pause(noisy, 0)) / rms(pause(output, latency)))).toBeGreaterThan(20);
      // The voice comes through.
      const voice = (samples: Float32Array, shift: number) => samples.subarray(RATE * 1.05 + shift, RATE * 1.2 + shift);
      expect(rms(voice(output, latency)) / rms(voice(clean, 0))).toBeGreaterThan(0.5);
      expect(processor.stats.state).toBe('active');
      expect(processor.stats.blocks).toBe(Math.floor((RATE * 3) / 768));
      expect(processor.stats.load).toBeGreaterThan(0);
      expect(processor.stats.load).toBeLessThan(1);
    } finally {
      processor?.close();
    }
  });

  it('refuses a module with another interface', async () => {
    // The smallest valid module: no imports, no exports.
    const empty = new Uint8Array([0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00]);
    const processor = await create({ engines: [gtcrnEngine({ wasm: empty, id: 'other' })] });
    await expect(processor.setMode('other')).rejects.toThrow(
      `gtcrn.wasm of @sapphi-red/gtcrn-wasm ${GTCRN_WASM_VERSION}`,
    );
    expect(processor.stats.state).toBe('failed');
  });

  it('refuses a sample rate GTCRN does not run at', async () => {
    context = new FakeContext(44_100);
    const wasm = new Uint8Array(await readFile(wasmPath));
    const processor = await create({ engines: [gtcrnEngine({ wasm })] });
    await expect(processor.setMode('gtcrn')).rejects.toThrow('not 44100 Hz');
  });
});

describe('sonoraEngine', () => {
  /** A voice-like far end: a gliding harmonic series with a slow envelope, plus a little noise. */
  function farEnd(seconds: number) {
    const samples = new Float32Array(RATE * seconds);
    let seed = 7;
    for (let index = 0; index < samples.length; index++) {
      const t = index / RATE;
      const pitch = 120 + 40 * Math.sin(t * 2.1);
      let voice = 0;
      for (let h = 1; h <= 10; h++) voice += Math.sin(2 * Math.PI * pitch * h * t + h) / h;
      seed = (seed * 1_103_515_245 + 12_345) & 0x7fffffff;
      samples[index] = 0.15 * voice * (0.6 + 0.4 * Math.sin(t * 5)) + 0.01 * ((seed / 0x7fffffff) * 2 - 1);
    }
    return samples;
  }
  const energy = (samples: Float32Array) => samples.reduce((sum, value) => sum + value * value, 0);

  it('embeds the module whose hash it records', async () => {
    const { SONORA_WASM_BASE64, SONORA_WASM_SHA256 } = await import('../packages/moq-media/src/sonora-wasm.js');
    const bytes = Buffer.from(SONORA_WASM_BASE64, 'base64');
    expect(createHash('sha256').update(bytes).digest('hex')).toBe(SONORA_WASM_SHA256);
    const module = await WebAssembly.compile(bytes);
    expect(WebAssembly.Module.imports(module)).toEqual([]);
  });

  it('cancels the echo of the reference, by over 25 dB once converged', async () => {
    const processor = await create({ engines: [sonoraEngine()] });
    await processor.setMode('sonora');
    expect(processor.stats).toMatchObject({ state: 'active', latencyUs: Math.round(((448 + 238) * 1e6) / RATE) });
    const far = farEnd(8);
    // The room: the far end back through the speakers 50 ms later, with a reflection 5 ms after that.
    const delay = RATE * 0.05;
    const microphone = far.map((_, index) => 0.5 * (far[index - delay] ?? 0) + 0.2 * (far[index - delay - 240] ?? 0));
    const output = node.render(microphone, far);
    expect(output.every(Number.isFinite)).toBe(true);
    const erle = 10 * Math.log10(energy(microphone.subarray(RATE * 4)) / energy(output.subarray(RATE * 4)));
    expect(erle).toBeGreaterThan(25);
    expect(processor.stats.referenceUs).toBe(8_000_000);
    processor.close();
  });

  it('keeps the near end, as late as it reports, with no reference', async () => {
    const processor = await create({ engines: [sonoraEngine()] });
    await processor.setMode('sonora');
    // White-noise bursts: a sharp cross-correlation peak at the delay.
    let seed = 3;
    const near = Float32Array.from({ length: RATE * 3 }, (_, index) => {
      seed = (seed * 1_103_515_245 + 12_345) & 0x7fffffff;
      return (Math.floor((index / RATE) * 7) % 2 ? 0.2 : 0.02) * ((seed / 0x7fffffff) * 2 - 1);
    });
    const output = node.render(near);
    const latency = 448 + 238;
    let best = { lag: 0, score: Number.NEGATIVE_INFINITY };
    for (let lag = 600; lag <= 800; lag++) {
      let score = 0;
      for (let index = RATE; index < near.length - 1_000; index++) {
        score += (near[index] as number) * (output[index + lag] as number);
      }
      if (score > best.score) best = { lag, score };
    }
    expect(Math.abs(best.lag - latency)).toBeLessThanOrEqual(3);
    // A voice above the high-pass filter's band comes through at its level. (White noise loses some of its top band:
    // sonora processes up to 32 kHz.)
    const voice = Float32Array.from({ length: RATE * 2 }, (_, index) => {
      let sum = 0;
      for (let h = 1; h <= 8; h++) sum += Math.sin((2 * Math.PI * 210 * h * index) / RATE) / h;
      return 0.1 * sum;
    });
    const heard = node.render(voice);
    const kept = energy(heard.subarray(RATE / 2 + latency)) / energy(voice.subarray(RATE / 2, voice.length - latency));
    expect(kept).toBeGreaterThan(0.8);
    expect(processor.stats.referenceUs).toBe(0);
    processor.close();
  });

  it('adds its noise suppressor on request, and refuses a rate it does not run at', async () => {
    const engine = sonoraEngine({ id: 'sonora-ns', noiseSuppression: true });
    expect(engine.kind).toBe('echo-cancellation-and-noise-suppression');
    const processor = await create({ engines: [engine] });
    await processor.setMode('sonora-ns');
    expect(processor.latencyUs).toBe(Math.round(((448 + 526) * 1e6) / RATE));
    context = new FakeContext(44_100);
    const other = await create({ engines: [sonoraEngine()] });
    await expect(other.setMode('sonora')).rejects.toThrow('not 44100 Hz');
  });
});

describe('engines by purpose', () => {
  const require = createRequire(import.meta.url);
  const wasmPath = require.resolve('@sapphi-red/gtcrn-wasm/gtcrn.wasm');

  it('names noise suppression and echo cancellation by what they do, run by today’s engines', async () => {
    const wasm = new Uint8Array(await readFile(wasmPath));
    const suppression = noiseSuppressionEngine({ wasm });
    const echo = echoCancellationEngine();
    expect(suppression).toMatchObject({ id: 'noise-suppression', kind: 'noise-suppression', usesReference: false });
    expect(echo).toMatchObject({ id: 'echo-cancellation', kind: 'echo-cancellation', usesReference: true });
    const processor = await create({ engines: [suppression, echo] });
    expect(processor.modes).toEqual(['off', 'noise-suppression', 'echo-cancellation']);
    await processor.setMode('noise-suppression');
    expect(processor.stats).toMatchObject({ state: 'active', latencyUs: Math.round(((640 + 890) * 1e6) / RATE) });
    await processor.setMode('echo-cancellation');
    expect(processor.stats).toMatchObject({ state: 'active', latencyUs: Math.round(((448 + 238) * 1e6) / RATE) });
    expect(noiseSuppressionEngine({ wasm, id: 'ns' }).id).toBe('ns');
    expect(echoCancellationEngine({ id: 'aec' }).id).toBe('aec');
    processor.close();
  });
});
