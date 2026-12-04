/**
 * The audio processing scenario, run inside one browser page: real PCM through `createAudioProcessor` in the browser's
 * own `AudioWorklet`, with the GTCRN engine on its real WebAssembly. A voice-like harmonic series, on for 250 ms and
 * off for 250 ms, under steady noise:
 *
 * - offline: rendered through an `OfflineAudioContext`, so the output can be compared sample by sample with the
 *   input: finite, not silent, the noise in the pauses taken down, and late by exactly the delay the processor reports;
 * - realtime: played through a running `AudioContext` for a few seconds, switching off, to GTCRN, to a stand-in that
 *   subtracts the reference input, and to sonora's AEC3 cancelling an echo of the reference (the signal delayed 50 ms
 *   and halved), with the processor's own figures (frames, processing time, overruns) and analysers on its input and
 *   output.
 */
import {
  AUDIO_PROCESSOR_REFERENCE_INPUT,
  type AudioKernelInit,
  type AudioProcessingEngine,
  type AudioProcessorStats,
  createAudioProcessor,
  gtcrnEngine,
  sonoraEngine,
} from '@caprid/moq-media';

const RATE = 48_000;

/** Options for {@link runAudioProcessingScenario}. */
export interface ScenarioOptions {
  /** `gtcrn.wasm`, base64. */
  gtcrnBase64: string;
  /** Seconds of realtime playback per mode. Default 3. */
  seconds?: number;
  report(value: object): unknown;
}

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
  Math.sqrt(samples.reduce((sum, value) => sum + value * value, 0) / Math.max(1, samples.length));
const db = (ratio: number) => Math.round(20 * Math.log10(ratio) * 10) / 10;
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * An echo canceller stand-in that subtracts the reference outright: enough to show the reference input reaches the
 * kernel, sample-aligned with the microphone, in a real worklet.
 */
function subtractKernel(_init: AudioKernelInit) {
  return {
    frameSize: 480,
    latencyFrames: 0,
    process(input: Float32Array, reference: Float32Array | undefined, output: Float32Array) {
      for (let index = 0; index < input.length; index++) {
        output[index] = (input[index] as number) - (reference ? (reference[index] as number) : 0);
      }
    },
  };
}
const subtractEngine: AudioProcessingEngine = {
  id: 'subtract',
  kind: 'echo-cancellation',
  usesReference: true,
  kernelSource: subtractKernel.toString(),
  load: async () => ({}),
};

/** Run the scenario; resolves with its measurements. */
export async function runAudioProcessingScenario(options: ScenarioOptions) {
  const seconds = options.seconds ?? 3;
  const wasm = Uint8Array.from(atob(options.gtcrnBase64), (char) => char.charCodeAt(0));
  const gtcrn = gtcrnEngine({ wasm });

  // Offline: the whole signal through GTCRN, sample-exact.
  const { clean, noisy } = speechInNoise(3);
  const offline = new OfflineAudioContext({ numberOfChannels: 1, length: noisy.length, sampleRate: RATE });
  const offlineProcessor = await createAudioProcessor<AudioWorkletNode>(offline, { engines: [gtcrn] });
  await offlineProcessor.setMode('gtcrn');
  const buffer = offline.createBuffer(1, noisy.length, RATE);
  buffer.copyToChannel(noisy, 0);
  const source = offline.createBufferSource();
  source.buffer = buffer;
  source.connect(offlineProcessor.node);
  offlineProcessor.node.connect(offline.destination);
  source.start();
  const rendered = (await offline.startRendering()).getChannelData(0);
  await sleep(100);
  const latencyFrames = Math.round((offlineProcessor.latencyUs * RATE) / 1_000_000);
  let best = { lag: 0, score: Number.NEGATIVE_INFINITY };
  for (let lag = 0; lag <= 4_800; lag++) {
    let score = 0;
    for (let index = RATE; index < clean.length - 5_000; index += 3) {
      score += (clean[index] as number) * (rendered[index + lag] as number);
    }
    if (score > best.score) best = { lag, score };
  }
  const pause = (samples: Float32Array, shift: number) => samples.subarray(RATE * 1.3 + shift, RATE * 1.45 + shift);
  const voice = (samples: Float32Array, shift: number) => samples.subarray(RATE * 1.05 + shift, RATE * 1.2 + shift);
  const offlineResult = {
    finite: rendered.every(Number.isFinite),
    rms: rms(rendered),
    latencyFrames,
    correlatedLagFrames: best.lag,
    pauseReductionDb: db(rms(pause(noisy, 0)) / rms(pause(rendered, latencyFrames))),
    voiceKept: Math.round((rms(voice(rendered, latencyFrames)) / rms(voice(clean, 0))) * 100) / 100,
    stats: { ...offlineProcessor.stats },
  };
  offlineProcessor.close();
  options.report({ phase: 'offline', ...offlineResult });

  // Realtime: the same signal looped through a running context, then the echo stand-in fed its own reference.
  const context = new AudioContext({ sampleRate: RATE });
  await context.resume();
  const stats: AudioProcessorStats[] = [];
  const processor = await createAudioProcessor<AudioWorkletNode>(context, {
    engines: [gtcrn, subtractEngine, sonoraEngine()],
    onstats: (value) => stats.push(value),
  });
  const loop = context.createBufferSource();
  const loopBuffer = context.createBuffer(1, noisy.length, RATE);
  loopBuffer.copyToChannel(noisy, 0);
  loop.buffer = loopBuffer;
  loop.loop = true;
  loop.connect(processor.node);
  const analyser = context.createAnalyser();
  analyser.fftSize = 2048;
  processor.node.connect(analyser);
  // Keep the graph pulled without making a sound.
  const mute = context.createGain();
  mute.gain.value = 0;
  analyser.connect(mute).connect(context.destination);
  loop.start();
  // An audio server can take a moment to start pulling the graph: start once it has rendered half a second.
  for (let waited = 0; context.currentTime < 0.5 && waited < 100; waited++) await sleep(50);

  const microphone = context.createAnalyser();
  microphone.fftSize = 2048;
  loop.connect(microphone);
  const level = (node: AnalyserNode, samples: Float32Array<ArrayBuffer>) => {
    node.getFloatTimeDomainData(samples);
    return samples.reduce((sum, value) => sum + value * value, 0);
  };

  const watch = async (mode: string) => {
    const started = performance.now();
    await processor.setMode(mode);
    const switchMs = Math.round(performance.now() - started);
    const before = { ...processor.stats };
    const samples = new Float32Array(analyser.fftSize);
    let finite = true;
    let peak = 0;
    let sumSquares = 0;
    let count = 0;
    // The microphone's and the output's energy over the phase's second half, once an echo canceller has converged.
    let inputEnergy = 0;
    let outputEnergy = 0;
    for (let at = 0; at < seconds * 10; at++) {
      await sleep(100);
      if (at >= seconds * 5) {
        inputEnergy += level(microphone, samples);
        outputEnergy += level(analyser, samples);
      }
      analyser.getFloatTimeDomainData(samples);
      for (const value of samples) {
        if (!Number.isFinite(value)) finite = false;
        peak = Math.max(peak, Math.abs(value));
        sumSquares += value * value;
        count++;
      }
    }
    const after = { ...processor.stats };
    const result = {
      mode,
      switchMs,
      finite,
      peak,
      rms: Math.sqrt(sumSquares / count),
      reductionDb: db(Math.sqrt(inputEnergy / Math.max(outputEnergy, 1e-20))),
      state: after.state,
      latencyUs: after.latencyUs,
      renderedMs: Math.round((after.renderedUs - before.renderedUs) / 1000),
      processedMs: Math.round((after.processedUs - before.processedUs) / 1000),
      blocks: after.blocks - before.blocks,
      referenceMs: Math.round((after.referenceUs - before.referenceUs) / 1000),
      processingMsP95: after.processingMsP95,
      processingMsMax: after.processingMsMax,
      timing: after.timing,
      overruns: after.overruns - before.overruns,
      error: after.error,
    };
    options.report({ phase: 'realtime', ...result });
    return result;
  };

  const realtime = [await watch('off'), await watch('gtcrn'), await watch('off')];
  // The echo stand-in: the reference is the microphone itself, so a kernel that gets it aligned outputs silence.
  loop.connect(processor.node, 0, AUDIO_PROCESSOR_REFERENCE_INPUT);
  realtime.push(await watch('subtract'));
  // An echo: the microphone hears the reference 50 ms later, at half its level.
  loop.disconnect(processor.node, 0, 0);
  loop.disconnect(microphone);
  const room = context.createDelay(1);
  room.delayTime.value = 0.05;
  const speaker = context.createGain();
  speaker.gain.value = 0.5;
  loop.connect(room).connect(speaker);
  speaker.connect(processor.node);
  speaker.connect(microphone);
  realtime.push(await watch('sonora'));
  loop.stop();
  processor.close();
  await context.close();
  return {
    userAgent: navigator.userAgent,
    offline: offlineResult,
    realtime,
    reports: stats.length,
    baseLatencyMs: Math.round(context.baseLatency * 1000 * 10) / 10,
  };
}
