// Run after pnpm build. Bundle each consumer independently so shared dependencies count in every budget.
import { relative } from 'node:path';
import { gzipSync } from 'node:zlib';
import { build } from 'esbuild';

const core = `export * from '@caprid/relay';`;
const helpers = `${core}
  export * from '@caprid/relay/media';
  export * from '@caprid/relay/diagnostics';`;
const consumers = [
  {
    name: 'JSON subscriber',
    budget: 25_000,
    subscriber: true,
    contents: `import { connectRelaySubscriber, readJSON } from '@caprid/relay';
      export async function start(getToken, namespace, track, receive) {
        const subscriber = await connectRelaySubscriber({ getToken });
        subscriber.subscribe({ namespace, track }, {
          onObject(object) { if (object.status === 'normal') receive(readJSON(object)); }
        });
        return subscriber;
      }`,
  },
  {
    name: 'Supervised JSON subscriber',
    budget: 42_000,
    subscriber: true,
    contents: `import { connectSupervisedSubscriber, readJSON } from '@caprid/relay';
      export async function start(getToken, namespace, track, receive) {
        const subscriber = await connectSupervisedSubscriber({ getToken });
        subscriber.want('data', { namespace, track }, {
          onObject(object) { if (object.status === 'normal') receive(readJSON(object)); }
        });
        return subscriber;
      }`,
  },
  { name: 'Core', budget: 60_000, contents: core },
  { name: 'Core + helpers', budget: 75_000, contents: helpers },
  {
    name: 'Audio/video application',
    budget: 80_000,
    players: true,
    contents: `export { connectSupervisedRelay, readJSON } from '@caprid/relay';
      export { createFrameReader, createFrameWriter, createPresenceView, publishPresence } from '@caprid/relay/media';
      export { createDiagnostics, publishDiagnostics } from '@caprid/relay/diagnostics';
      export { createAudioPlayer, createVideoPlayer, canvasRenderer, parseMsfCatalog } from '@caprid/moq-media';`,
  },
  {
    // The browser tier's watch half alone (ADR 0010): no encoder, capture or publishing code. WebAssembly stays lazy,
    // as everywhere. (esbuild keeps the audio player in the initial chunk: it splits the media package's index as one
    // module, so the package's dynamic import of it saves nothing here.)
    name: 'Watch-only browser application',
    budget: 64_000,
    players: true,
    watchOnly: true,
    contents: `export { connectSupervisedSubscriber } from '@caprid/relay';
      export { canvasRenderer } from '@caprid/moq-media';
      export { watchBroadcast } from './packages/relay-browser/dist/index.js';`,
  },
  {
    // The browser tier's publish half alone (ADR 0010): capture, encoders and publishing, but no player, decoder or
    // watcher. Through its own entry point: esbuild turns every dynamic import it finds into an entry, even one in a
    // module it then drops, so the watch half's lazy audio player would land in a chunk this bundle loads.
    name: 'Publish-only browser application',
    budget: 54_000,
    players: true,
    publishOnly: true,
    contents: `export { connectSupervisedPublisher } from '@caprid/relay';
      export { publishBroadcast, voiceConstraints } from './packages/relay-browser/dist/publish.js';`,
  },
];

// What a watch-only bundle must not hold: the browser tier's publish and capture modules, the media formats' capture
// side (audio processing and its engines), and the SDK's publishing path.
const PUBLISHING = /\/(publish|publish-session|write-slot|subgroup-writer|frame-writer|document-service)\.js$/;
const CAPTURE =
  /\/relay-browser\/dist\/(publish|capture|encode)[\w-]*\.js$|\/moq-media\/dist\/(audio-processing|gtcrn|sonora)[\w-]*\.js$/;
const ENCODERS = /\b(VideoEncoder|AudioEncoder|getUserMedia|MediaStreamTrackProcessor)\b/;
// What a publish-only bundle must not hold: the browser tier's watch modules, the media formats' players and
// sequencer, and the SDK's frame and latest-value readers.
const PLAYBACK =
  /\/relay-browser\/dist\/(watch|feeds|audio-output|audio-sync|audio-modules|want-scope)\.js$|\/moq-media\/dist\/(audio-player|video-player|sequencer|opus-decoder|frame-hold|echo-loopback|parse-catalog)[\w-]*\.js$|\/(frame-reader|latest-value-reader)\.js$/;
const DECODERS = /\b(VideoDecoder|AudioDecoder)\b/;

for (const { name, budget, contents, subscriber, players, watchOnly, publishOnly } of consumers) {
  const { metafile, outputFiles } = await build({
    stdin: { contents, resolveDir: process.cwd() },
    bundle: true,
    platform: 'browser',
    target: 'es2022',
    format: 'esm',
    minify: true,
    legalComments: 'none',
    splitting: true,
    outdir: 'out',
    write: false,
    metafile: true,
  });
  // Count the entry and its static imports, not lazy chunks (or unused dynamic imports esbuild emitted).
  const initial = new Set();
  function visit(path) {
    if (initial.has(path)) return;
    initial.add(path);
    for (const dependency of metafile.outputs[path].imports) {
      if (dependency.kind !== 'dynamic-import') visit(dependency.path);
    }
  }
  for (const [path, output] of Object.entries(metafile.outputs)) {
    if (output.entryPoint === '<stdin>') visit(path);
  }
  let gzip = 0;
  const violations = [];
  for (const file of outputFiles) {
    const path = relative(process.cwd(), file.path).replaceAll('\\', '/');
    if (!initial.has(path)) continue;
    gzip += gzipSync(file.contents, { level: 9 }).length;
    for (const [input, { bytesInOutput }] of Object.entries(metafile.outputs[path].inputs)) {
      if (!bytesInOutput) continue;
      if (input.endsWith('-wasm.js') || (!players && input.includes('/moq-media/'))) violations.push(input);
      if (subscriber && /\/(publish|publish-session|write-slot|subgroup-writer)\.js$/.test(input))
        violations.push(input);
      if (watchOnly && (PUBLISHING.test(input) || CAPTURE.test(input))) violations.push(input);
      if (publishOnly && PLAYBACK.test(input)) violations.push(input);
    }
    if (watchOnly && ENCODERS.test(file.text)) violations.push(`${path} (names ${file.text.match(ENCODERS)[0]})`);
    if (publishOnly && DECODERS.test(file.text)) violations.push(`${path} (names ${file.text.match(DECODERS)[0]})`);
  }
  if (!gzip) throw new Error(`${name}: missing entry bundle`);
  console.log(`${name}: ${gzip} / ${budget} gzip bytes`);
  if (gzip > budget || violations.length > 0) {
    process.exitCode = 1;
    if (gzip > budget) console.error(`${name}: over budget by ${gzip - budget} bytes`);
    if (violations.length > 0) console.error(`${name}: unexpected initial modules: ${violations.join(', ')}`);
  }
}
