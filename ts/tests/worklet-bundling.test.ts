import { fileURLToPath } from 'node:url';
import vm from 'node:vm';
import { build } from 'esbuild';
import ts from 'typescript';
import { describe, expect, it } from 'vitest';

// The worklet modules are functions' sources, taken when the application runs: after its bundler rewrote them. Syntax a
// bundler lowers through a helper leaves the helper behind, in a module the worklet scope never sees. So these tests
// bundle the built package as an application would, load its worklet modules, and check nothing in them is missing.

const TARGETS = {
  es2020: ['es2020'],
  chrome87: ['chrome87'],
  safari14: ['safari14'],
  "Vite 5's default": ['es2020', 'edge88', 'firefox78', 'chrome87', 'safari14'],
};

interface Modules {
  player: string;
  processor: string;
  gtcrn: string;
  sonora: string;
}

/** Bundle the built package for `target`, and return the sources it would load into a worklet. */
async function workletModules(target: string[], minify: boolean): Promise<Modules> {
  const { outputFiles } = await build({
    stdin: {
      contents: `import { createAudioProcessor, gtcrnEngine, sonoraEngine, warmAudioPlayer } from '@caprid/moq-media';
        globalThis.load = async (context) => {
          await warmAudioPlayer(context, { lossConcealment: false });
          await createAudioProcessor(context);
          return { gtcrn: gtcrnEngine({ wasm: '' }).kernelSource, sonora: sonoraEngine().kernelSource };
        };`,
      resolveDir: fileURLToPath(new URL('..', import.meta.url)),
    },
    bundle: true,
    write: false,
    format: 'iife',
    external: ['*-wasm.js'],
    target,
    minify,
    // Safari 14.0 has a destructuring bug esbuild cannot lower around; without this it refuses the whole bundle.
    supported: { destructuring: true },
  });
  const loaded: string[] = [];
  const page = vm.createContext({
    Blob: class {
      constructor(parts: string[]) {
        loaded.push(parts.join(''));
      }
    },
    URL: { createObjectURL: () => 'blob:', revokeObjectURL: () => {} },
    AudioWorkletNode: class {
      port = { postMessage() {} };
    },
    performance,
    TextEncoder,
    TextDecoder,
  });
  vm.runInContext(outputFiles[0]?.text ?? '', page);
  const kernels = await page['load']({ sampleRate: 48_000, audioWorklet: { addModule: async () => {} } });
  expect(loaded).toHaveLength(2);
  return { player: loaded[0] as string, processor: loaded[1] as string, ...kernels };
}

/** The names each source uses that neither it nor the worklet scope defines, on any path, run or not. */
function missingNames(sources: Modules): string[] {
  const files = new Map([
    [
      '/scope.d.ts',
      // All of an AudioWorkletGlobalScope the modules may name beyond the language: not a worker's globals, which it lacks.
      `declare const sampleRate: number; declare const currentFrame: number; declare const WebAssembly: any;
       declare class AudioWorkletProcessor { readonly port: any; }
       declare function registerProcessor(name: string, processor: unknown): void;`,
    ],
    ...Object.entries(sources).map(([name, source]) => [`/${name}.js`, `(${source.replace(/;$/, '')});`] as const),
  ]);
  const options: ts.CompilerOptions = {
    allowJs: true,
    checkJs: true,
    noEmit: true,
    target: ts.ScriptTarget.ES2022,
    lib: ['lib.es2022.d.ts'],
    types: [],
  };
  const host = ts.createCompilerHost(options);
  const { getSourceFile, fileExists, readFile } = host;
  host.fileExists = (path) => files.has(path) || fileExists(path);
  host.readFile = (path) => files.get(path) ?? readFile(path);
  host.getSourceFile = (path, language) => {
    const text = files.get(path);
    return text === undefined ? getSourceFile(path, language) : ts.createSourceFile(path, text, language, true);
  };
  const program = ts.createProgram([...files.keys()], options, host);
  const missing = program.getSourceFiles().flatMap((file) => {
    if (!files.has(file.fileName)) return [];
    const syntax = program.getSyntacticDiagnostics(file);
    // 2304 and 2552: "Cannot find name", without and with a suggestion.
    const names = program.getSemanticDiagnostics(file).filter(({ code }) => code === 2304 || code === 2552);
    return [...syntax, ...names].map(
      ({ messageText }) => `${file.fileName}: ${ts.flattenDiagnosticMessageText(messageText, ' ')}`,
    );
  });
  return [...new Set(missing)];
}

interface Processor {
  port: { onmessage(event: { data: unknown }): void };
  process(inputs: Float32Array[][], outputs: Float32Array[][]): boolean;
}

/** Evaluate a module in a scope holding only what a worklet's has, and construct the processor it registers. */
function instantiate(source: string, processorOptions: object) {
  const reports: Record<string, unknown>[] = [];
  let Registered: (new (options: object) => Processor) | undefined;
  const scope = vm.createContext({
    sampleRate: 48_000,
    currentFrame: 0,
    AudioWorkletProcessor: class {
      port = { onmessage: null, postMessage: (report: Record<string, unknown>) => reports.push(report) };
    },
    registerProcessor: (_name: string, processor: new (options: object) => Processor) => {
      Registered = processor;
    },
  });
  vm.runInContext(source, scope);
  if (!Registered) throw new Error('Nothing was registered');
  return { processor: new Registered({ processorOptions }), reports };
}

describe.each(Object.entries(TARGETS))('worklet modules bundled for %s', (_name, target) => {
  it.each([
    ['unminified', false],
    ['minified', true],
  ])(
    'run with nothing from outside the worklet scope, %s',
    async (_label, minify) => {
      const modules = await workletModules(target, minify);
      expect(missingNames(modules)).toEqual([]);

      const samples = new Float32Array(128).fill(0.5);
      const player = instantiate(modules.player, {
        channels: 1,
        targetFrames: 128,
        minTargetFrames: 128,
        maxTargetFrames: 4800,
        playbackRate: 1,
      });
      // Eight quanta: the player reports every 20 ms.
      const planes = [new Float32Array(1024).fill(0.5)];
      player.processor.port.onmessage({ data: { type: 'pcm', timestampUs: 0, planes } });
      for (let quantum = 0; quantum < 8; quantum++) {
        const played = new Float32Array(128);
        expect(player.processor.process([], [[played]])).toBe(true);
        expect(played).toEqual(samples);
      }
      expect(player.reports).toHaveLength(1);
      expect(player.reports[0]).toMatchObject({ playing: true, playStarts: 1, bufferedFrames: 0, underruns: 0 });

      const processor = instantiate(modules.processor, { timingWindow: 4, reportFrames: 128 });
      const passed = new Float32Array(128);
      expect(processor.processor.process([[samples]], [[passed]])).toBe(true);
      expect(passed).toEqual(samples);
      expect(processor.reports.at(-1)).toMatchObject({ mode: null, generation: 0, state: 'off', frames: 128 });
    },
    30_000,
  );
});
