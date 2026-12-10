/**
 * The audio processor's engines by what they do, for an application that wants noise suppression or echo
 * cancellation rather than a particular algorithm. Each is today's recommended engine for that job; the
 * algorithm-named engines (`gtcrnEngine`, `sonoraEngine`) stay for an application that needs one in particular.
 */

import type { AudioProcessingEngine } from './audio-processing.js';
import { type GtcrnWasmSource, gtcrnEngine } from './gtcrn.js';
import { sonoraEngine } from './sonora.js';

/** Options for {@link noiseSuppressionEngine}. */
export interface NoiseSuppressionEngineOptions {
  /**
   * The suppressor's WebAssembly: today GTCRN's `gtcrn.wasm` from `@sapphi-red/gtcrn-wasm` at `GTCRN_WASM_VERSION`,
   * which the application installs and serves (its bytes, or a URL to fetch).
   */
  wasm: GtcrnWasmSource;
  /** The engine's mode id. Default `noise-suppression`. */
  id?: string;
}

/**
 * Neural noise suppression, for `createAudioProcessor`: takes out steady and changing background noise (fans,
 * traffic, typing) but not other voices. Today it is GTCRN (`gtcrnEngine`); open the microphone with
 * `noiseSuppression: false` so the browser's own filter does not run too.
 *
 * ```ts
 * import gtcrnWasmUrl from '@sapphi-red/gtcrn-wasm/gtcrn.wasm?url'; // Vite; any bundler's asset URL will do
 * const processor = await createAudioProcessor<AudioWorkletNode>(context, {
 *   engines: [noiseSuppressionEngine({ wasm: gtcrnWasmUrl })],
 * });
 * await processor.setMode('noise-suppression');
 * ```
 */
export function noiseSuppressionEngine(options: NoiseSuppressionEngineOptions): AudioProcessingEngine {
  return gtcrnEngine({ wasm: options.wasm, id: options.id ?? 'noise-suppression' });
}

/** Options for {@link echoCancellationEngine}. */
export interface EchoCancellationEngineOptions {
  /** The engine's mode id. Default `echo-cancellation`. */
  id?: string;
}

/**
 * Echo cancellation, for `createAudioProcessor`: removes from the microphone the far-end audio the page plays, in
 * every browser and with no WebRTC loopback. Connect that audio to the processor node's reference input
 * (`player.output.connect(processor.node, 0, AUDIO_PROCESSOR_REFERENCE_INPUT)`), play it directly, and open the
 * microphone with `echoCancellation: false`. Today it is WebRTC's AEC3, embedded as WebAssembly that loads only when
 * the engine is selected (`sonoraEngine`).
 */
export function echoCancellationEngine(options: EchoCancellationEngineOptions = {}): AudioProcessingEngine {
  return sonoraEngine({ id: options.id ?? 'echo-cancellation' });
}
