import { execFileSync } from 'node:child_process';
import { readFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { startModuleServer } from './module-server.js';

// The browser test of the audio processor (relay-5bvsez): scripts/audio-processing/scenario.ts runs real PCM through
// createAudioProcessor in headless Chromium's own AudioWorklet, with the GTCRN engine on @sapphi-red/gtcrn-wasm's
// real WebAssembly and the sonora echo canceller on its embedded one: offline, sample-exact, and realtime, switching
// modes. AUDIO_PROCESSING_BROWSERS lists the
// engines, default "chromium" ("firefox" too, once Playwright's Firefox is installed). AUDIO_PROCESSING_SECONDS sets
// each realtime phase's length. Firefox's AudioContext stays suspended without an audio server: on Linux run
// PulseAudio (it falls back to a null sink), which this launcher starts when `pulseaudio` is installed.

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const seconds = Number(process.env.AUDIO_PROCESSING_SECONDS ?? 3);
const browsers = (process.env.AUDIO_PROCESSING_BROWSERS ?? 'chromium').split(',');
const report = (value) => console.log(typeof value === 'string' ? value : JSON.stringify(value));
const wasm = await readFile(createRequire(import.meta.url).resolve('@sapphi-red/gtcrn-wasm/gtcrn.wasm'));

if (browsers.includes('firefox')) {
  try {
    execFileSync('pulseaudio', ['--check']);
  } catch {
    try {
      execFileSync('pulseaudio', ['--start', '--exit-idle-time=-1']);
    } catch {
      report('PulseAudio is not available; Firefox will keep its AudioContext suspended');
    }
  }
}

const server = await startModuleServer({
  modules: {
    '/packages/': resolve(root, 'packages'),
    '/scripts/': resolve(root, 'scripts'),
  },
  importMap: {
    '@caprid/moq-core': '/packages/moq-core/dist/index.js',
    '@caprid/moq-media': '/packages/moq-media/dist/index.js',
  },
  transpile: true,
});
const playwright = await import('playwright');

// What a pass needs. Offline: finite and not silent, the output late by the delay the processor reports (within a
// sample or two), the pauses' noise down by over 15 dB, and at least half the voice kept. Realtime, every mode: its
// state as asked, finite and not silent output, every rendered frame processed by GTCRN, the echo stand-in given
// the reference (it cancels its own input to near silence), and sonora taking an echo of the reference down by over
// 20 dB once converged. Overruns in no more than 5% of the engine's frames (or one): a slow machine misses a deadline
// now and then (GTCRN takes about 10% of this Sprite's core, in one burst per 16 ms), but not every frame.
const checks = (result) => {
  const failed = [];
  const check = (ok, name) => ok || failed.push(name);
  const { offline } = result;
  check(offline.finite && offline.rms > 0.01, `offline: output not finite or silent (rms ${offline.rms})`);
  check(
    Math.abs(offline.correlatedLagFrames - offline.latencyFrames) <= 2,
    `offline: late by ${offline.correlatedLagFrames} frames, reported ${offline.latencyFrames}`,
  );
  check(offline.stats.state === 'active', `offline: state ${offline.stats.state}`);
  check(offline.pauseReductionDb > 15, `offline: pause noise down only ${offline.pauseReductionDb} dB`);
  check(offline.voiceKept > 0.5, `offline: voice kept ${offline.voiceKept}`);
  for (const phase of result.realtime) {
    const name = `realtime ${phase.mode}`;
    const expected = phase.mode === 'off' ? 'off' : 'active';
    check(phase.state === expected, `${name}: state ${phase.state}, error ${phase.error}`);
    check(phase.finite, `${name}: output not finite`);
    check(phase.renderedMs >= seconds * 900, `${name}: rendered ${phase.renderedMs} ms`);
    check(phase.overruns <= Math.max(1, phase.blocks * 0.05), `${name}: ${phase.overruns} overruns`);
    if (phase.mode === 'off') {
      check(phase.rms > 0.01 && phase.latencyUs === 0 && phase.blocks === 0, `${name}: ${JSON.stringify(phase)}`);
    } else if (phase.mode === 'gtcrn') {
      check(phase.rms > 0.005, `${name}: silent (rms ${phase.rms})`);
      check(Math.abs(phase.processedMs - phase.renderedMs) <= 40, `${name}: processed ${phase.processedMs} ms`);
      check(phase.latencyUs === 31_875, `${name}: latency ${phase.latencyUs} µs`);
      check(phase.processingMsP95 !== null, `${name}: no processing time`);
    } else if (phase.mode === 'subtract') {
      check(phase.referenceMs >= seconds * 900, `${name}: reference ${phase.referenceMs} ms`);
      check(phase.peak < 1e-6, `${name}: reference not aligned (peak ${phase.peak})`);
    } else {
      check(phase.referenceMs >= seconds * 900, `${name}: reference ${phase.referenceMs} ms`);
      check(phase.reductionDb > 20, `${name}: echo down only ${phase.reductionDb} dB`);
      check(phase.latencyUs === 14_292, `${name}: latency ${phase.latencyUs} µs`);
    }
  }
  return failed;
};

let failed = false;
try {
  for (const name of browsers) {
    const browser = await playwright[name].launch({
      headless: true,
      ...(name === 'chromium' ? { args: ['--autoplay-policy=no-user-gesture-required'] } : {}),
      ...(name === 'firefox'
        ? { firefoxUserPrefs: { 'media.autoplay.default': 0, 'media.autoplay.block-webaudio': false } }
        : {}),
    });
    try {
      const page = await browser.newPage();
      page.on('pageerror', (error) => report({ browser: name, pageerror: error.message }));
      page.on('crash', () => report({ browser: name, crash: true }));
      await page.exposeFunction('reportPhase', (value) => report({ browser: name, ...value }));
      await page.goto(`http://127.0.0.1:${server.address().port}/`);
      const result = await page.evaluate(
        async ({ gtcrnBase64, seconds }) => {
          const { runAudioProcessingScenario } = await import('/scripts/audio-processing/scenario.js');
          try {
            return await runAudioProcessingScenario({ gtcrnBase64, seconds, report: window.reportPhase });
          } catch (error) {
            throw new Error(error instanceof Error ? `${error.name}: ${error.message}` : String(error));
          }
        },
        { gtcrnBase64: wasm.toString('base64'), seconds },
      );
      const failures = checks(result);
      failed ||= failures.length > 0;
      report({ browser: name, result: failures.length === 0 ? 'PASS' : 'FAIL', failures, ...result });
    } catch (error) {
      failed = true;
      report({ browser: name, result: 'FAIL', error: error instanceof Error ? error.message : String(error) });
    } finally {
      await browser.close();
    }
  }
} finally {
  await new Promise((resolve) => server.close(resolve));
}
process.exitCode = failed ? 1 : 0;
