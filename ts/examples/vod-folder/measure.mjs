#!/usr/bin/env node
/**
 * Measure the folder mapper through a relay: one process runs the mapper (publisher, `serveNamespace`) and a subscriber,
 * and FETCHes files nobody has asked for, so every number is a first access. Prints one JSON line per measurement and
 * a summary object at the end. The token comes from RELAY_TOKEN and is never printed.
 *
 *   RELAY_TOKEN=... node examples/vod-folder/measure.mjs <dir> --room <token root> [--files a.mp4,b.mp4]
 *       [--http-latency-ms 20] [--failures] [--concurrent] [--memory hour.mp4]
 *
 * With --http-latency-ms the mapper reads through a local HTTP range server (range-server.mjs) that waits that long
 * before each answer; without it, from the folder.
 */
import { copyFile, rename, rm, stat, utimes } from 'node:fs/promises';
import { join } from 'node:path';
import { parseArgs } from 'node:util';
import { ControlMessageDeframer, decodeControlMessage } from '@caprid/moq-core/wire';
import { connectRelayPublisher, connectRelaySubscriber, DEFAULT_ENDPOINT, roomEndpoint } from '@caprid/relay/node';
import { nativeQuicTransport } from '@caprid/relay-quic';
import { ALL_FORMATS, EncodedPacketSink, FilePathSource, Input } from 'mediabunny';
import { addressOf, createFolderMapper, openMediaFile } from './mapper.js';
import { startRangeServer } from './range-server.js';
import { fileRangeSource, httpRangeSource, versionOf } from './range-source.js';

const { values: args, positionals } = parseArgs({
  allowPositionals: true,
  options: {
    url: { type: 'string' },
    room: { type: 'string' },
    files: { type: 'string' },
    'http-latency-ms': { type: 'string' },
    failures: { type: 'boolean' },
    concurrent: { type: 'boolean' },
    memory: { type: 'string' },
    'request-timeout-ms': { type: 'string', default: '30000' },
  },
});
const dir = positionals[0];
if (!dir) throw new Error('Give the media folder');
const token = process.env.RELAY_TOKEN;
const fields = (value) => value.split('/').filter(Boolean);
const endpoint = args.url ?? process.env.RELAY_URL ?? DEFAULT_ENDPOINT;
const url = args.room ? roomEndpoint(endpoint, fields(args.room)) : endpoint;
const requestTimeoutMs = Number(args['request-timeout-ms']);
const summary = { url, startedAt: new Date().toISOString(), results: [] };

function emit(event, details) {
  const line = { event, ...details };
  summary.results.push(line);
  console.log(JSON.stringify(line));
}

const round = (value, digits = 1) => Math.round(value * 10 ** digits) / 10 ** digits;

// =============================================================================
// Memory per opened file (local, no relay)
// =============================================================================

if (args.memory) {
  const source = fileRangeSource(dir);
  const relPath = args.memory;
  const version = versionOf(await stat(join(dir, relPath)));
  const sample = () => {
    global.gc?.();
    const usage = process.memoryUsage();
    return { heapUsed: usage.heapUsed, external: usage.external, arrayBuffers: usage.arrayBuffers, rss: usage.rss };
  };
  const before = sample();
  const opened = [];
  for (let copy = 0; copy < 3; copy += 1)
    opened.push(await openMediaFile(source, relPath, version, { namespace: ['m'] }));
  const after = sample();
  const media = opened[0];
  const frames = media.map.video.pts.length + (media.map.audio?.pts.length ?? 0);
  emit('memory per opened file', {
    file: relPath,
    sizeBytes: version.size,
    groups: media.map.video.groups.length,
    videoFrames: media.map.video.pts.length,
    audioFrames: media.map.audio?.pts.length ?? 0,
    header: media.header,
    summaryBytes: media.summaryBytes.length,
    catalogBytes: media.catalogBytes.length,
    ptsArrayBytes: frames * 8,
    perFileHeapMB: round((after.heapUsed - before.heapUsed) / 3 / 1e6, 2),
    perFileExternalMB: round((after.external - before.external) / 3 / 1e6, 2),
    perFileRssMB: round((after.rss - before.rss) / 3 / 1e6, 2),
    gcExposed: typeof global.gc === 'function',
  });
  for (const media of opened) await media.close();
  if (!args.files) {
    console.log(JSON.stringify({ summary }));
    process.exit(0);
  }
}

// =============================================================================
// The mapper and the subscriber
// =============================================================================

const run = `zzdb29-m-${Date.now().toString(36)}`;
const prefix = [run, 'lib'];
const latency = args['http-latency-ms'] === undefined ? undefined : Number(args['http-latency-ms']);
let rangeServer;
let source;
if (latency === undefined) source = fileRangeSource(dir);
else {
  rangeServer = await startRangeServer({ dir, port: 0, host: '127.0.0.1', latency });
  source = httpRangeSource(rangeServer.url);
}
/** A file's version as the store reports it: the HTTP source has whole seconds where the folder has milliseconds. */
async function storeVersion(relPath) {
  const version = await source.stat(relPath);
  if (!version) throw new Error(`${relPath} is not in the store`);
  return version;
}
const events = [];
const mapper = createFolderMapper({
  source,
  namespaceOf: (path) => [...prefix, ...path],
  onEvent: (event) => events.push({ at: performance.now(), ...event }),
});

/** Every request the relay sends the publisher, by kind and track: what first access costs upstream. */
const relayRequests = [];
function tappedTransport() {
  const create = nativeQuicTransport();
  return (target, protocols) => {
    const connecting = create(target, protocols);
    const { transport } = connecting;
    const tap = (stream) => {
      const deframer = new ControlMessageDeframer();
      const readable = stream.readable.pipeThrough(
        new TransformStream({
          transform(chunk, controller) {
            try {
              for (const frame of deframer.push(chunk)) {
                const message = decodeControlMessage(frame, transport.protocol);
                const request = message.request ?? message;
                if (message.kind === 'subscribe' || message.kind === 'fetch' || message.kind === 'track-status') {
                  relayRequests.push({
                    at: performance.now(),
                    kind: message.kind,
                    file: request.trackNamespace?.slice(prefix.length).join('/'),
                    track: request.trackName,
                    filter: request.parameters?.locationFilter,
                    fill: request.parameters?.fillParameters !== undefined,
                  });
                }
              }
            } catch {
              // Not a request this script counts.
            }
            controller.enqueue(chunk);
          },
        }),
      );
      return { readable, writable: stream.writable };
    };
    const incoming = transport.incomingBidirectionalStreams.pipeThrough(
      new TransformStream({ transform: (stream, controller) => controller.enqueue(tap(stream)) }),
    );
    const proxy = new Proxy(transport, {
      get(target, key) {
        if (key === 'incomingBidirectionalStreams') return incoming;
        const value = Reflect.get(target, key, target);
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });
    return { ...connecting, transport: proxy };
  };
}

const publisher = await connectRelayPublisher({
  url,
  namespace: prefix,
  getToken: () => token,
  createTransport: tappedTransport(),
});
publisher.serveNamespace({ resolve: mapper.resolve });
await publisher.announced;
// The relay routes a namespace about a round trip after its announce (spec/behavior.md, "Announce race").
await new Promise((done) => setTimeout(done, 1000));
const subscriber = await connectRelaySubscriber({ url, getToken: () => token });

/** FETCH one whole group; resolves with timing, the objects, and how it ended. */
function fetchGroup(namespace, track, group) {
  return new Promise((resolve) => {
    const started = performance.now();
    const objects = [];
    let firstMs;
    let settled = false;
    const finish = (result) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve({ ...result, objects, firstMs, totalMs: performance.now() - started, started });
    };
    const timer = setTimeout(() => finish({ error: 'timeout' }), requestTimeoutMs);
    subscriber.trackSource.fetch(
      {
        trackNamespace: namespace,
        trackName: track,
        parameters: { locationFilter: { type: 'absolute', start: { group, object: 0 }, endGroupDelta: 0 } },
      },
      {
        onEntry: (entry) => {
          firstMs ??= performance.now() - started;
          if (entry.kind === 'object') objects.push(entry);
        },
        onEnd: () => finish({ ok: true }),
        onReset: ({ error }) => finish({ error: `reset: ${error?.message ?? error}` }),
        onError: (error) => finish({ error: `${error.errorCode} ${error.reason}` }),
      },
    );
  });
}

/** The packets of one group, read independently of the mapper (Mediabunny's own file source), for comparison. */
async function referenceGroup(path, trackName, keyTimestamp, frames) {
  const input = new Input({ source: new FilePathSource(path), formats: ALL_FORMATS });
  try {
    const track = trackName === 'video' ? await input.getPrimaryVideoTrack() : await input.getPrimaryAudioTrack();
    const sink = new EncodedPacketSink(track);
    let packet = trackName === 'video' ? await sink.getKeyPacket(keyTimestamp) : await sink.getPacket(keyTimestamp);
    const packets = [];
    while (packet && packets.length < frames) {
      packets.push(packet);
      packet = await sink.getNextPacket(packet);
    }
    return packets;
  } finally {
    input.dispose();
  }
}

function sameBytes(a, b) {
  return a.length === b.length && Buffer.compare(Buffer.from(a), Buffer.from(b)) === 0;
}

const eventsSince = (since, filter) => events.filter((event) => event.at >= since && filter(event));
const requestsSince = (since, file) => relayRequests.filter((request) => request.at >= since && request.file === file);

// =============================================================================
// First access per file
// =============================================================================

let copies = 0;
async function freshCopy(name) {
  copies += 1;
  const copy = `zzdb29-copy-${run}-${copies}-${name}`;
  await copyFile(join(dir, name), join(dir, copy));
  return copy;
}

// Warm both QUIC connections' congestion windows first, so the first file measured does not pay for it alone: fetch
// two groups of a throwaway copy, which also exercises the whole path once.
{
  const files = (args.files ?? '').split(',').filter(Boolean);
  const warm = await freshCopy(files[0] ?? 'header-end.mp4');
  const warmPath = [...prefix, ...addressOf(warm, await storeVersion(warm))];
  await fetchGroup(warmPath, 'video', 0);
  await fetchGroup(warmPath, 'video', 1);
  await rm(join(dir, warm));
}

const decoder = new TextDecoder();
const files = (args.files ? args.files.split(',') : []).filter(Boolean);
for (const relPath of files) {
  const version = await storeVersion(relPath);
  const path = addressOf(relPath, version);
  const namespace = [...prefix, ...path];
  const file = path.join('/');

  // 1. The catalog: what a player asks for first. Its first access opens the file (the header read).
  const catalogStart = performance.now();
  const catalog = await fetchGroup(namespace, 'catalog', 0);
  const opened = eventsSince(catalogStart, (event) => event.event === 'file opened' && event.file === file);
  const catalogJson = catalog.objects[0] ? JSON.parse(decoder.decode(catalog.objects[0].payload)) : undefined;

  // 2. The index summary.
  const index = await fetchGroup(namespace, 'index', 0);
  const indexSummary = index.objects[0] ? JSON.parse(decoder.decode(index.objects[0].payload)) : undefined;
  const groups = indexSummary?.groups ?? 0;
  const middle = Math.floor(groups / 2);

  // 3. A middle video group of a track nobody has touched: the relay SUBSCRIBEs (and fills the newest group) first.
  const videoStart = performance.now();
  const video = await fetchGroup(namespace, 'video', middle);
  const videoReads = eventsSince(
    videoStart,
    (event) => event.event === 'group read' && event.file === file && event.track === 'video',
  );
  const media = await mapper.media(path);
  const newestGroup = media.map.video.groups.length - 1;
  const fill = videoReads.find((event) => event.group === newestGroup);
  const middleRead = videoReads.find((event) => event.group === middle);

  // 4. The index entry of that group, and the bytes compared with the file's packets.
  const indexGroup = await fetchGroup(namespace, 'index', middle + 1);
  const pts = indexGroup.objects[0] ? JSON.parse(decoder.decode(indexGroup.objects[0].payload)).pts : [];
  const entry = media.map.video.groups[middle];
  const reference = await referenceGroup(join(dir, relPath), 'video', entry.keyTimestamp, entry.frames);
  const identical =
    video.objects.length === reference.length &&
    video.objects.every((object, i) => object.objectId === i && sameBytes(object.payload, reference[i].data));
  const ptsMatch =
    pts.length === reference.length &&
    pts.every((value, i) => value === reference[i].microsecondTimestamp + media.offsetUs);

  let audio;
  if (media.map.audio) {
    const audioFetch = await fetchGroup(namespace, 'audio', middle);
    const audioEntry = media.map.audio.groups[middle];
    const audioReference = await referenceGroup(
      join(dir, relPath),
      'audio',
      audioEntry.firstTimestamp,
      audioEntry.frames,
    );
    audio = {
      objects: audioFetch.objects.length,
      firstMs: round(audioFetch.firstMs ?? -1),
      identical:
        audioFetch.objects.length === audioReference.length &&
        audioFetch.objects.every((object, i) => sameBytes(object.payload, audioReference[i].data)),
    };
  }

  emit('first access', {
    source: latency === undefined ? 'local' : `http +${latency} ms/request`,
    file: relPath,
    sizeBytes: version.size,
    catalog: {
      firstMs: round(catalog.firstMs ?? -1),
      totalMs: round(catalog.totalMs),
      error: catalog.error,
      audioListed: catalogJson?.tracks.some((track) => track.role === 'audio') ?? false,
    },
    header: opened[0]?.header && {
      reads: opened[0].header.reads,
      bytes: opened[0].header.bytes,
      ms: round(opened[0].header.ms),
    },
    headerOpens: opened.length,
    index: { firstMs: round(index.firstMs ?? -1), bytes: index.objects[0]?.payload.length, groups },
    middleVideo: {
      group: middle,
      firstMs: round(video.firstMs ?? -1),
      totalMs: round(video.totalMs),
      objects: video.objects.length,
      error: video.error,
      read: middleRead && { reads: middleRead.reads, bytes: middleRead.bytes, payloadBytes: entry.bytes },
    },
    newestGroupFill: fill && {
      group: fill.group,
      reads: fill.reads,
      bytes: fill.bytes,
      payloadBytes: media.map.video.groups[newestGroup].bytes,
    },
    relayRequestsForVideo: requestsSince(videoStart, file)
      .filter((request) => request.track === 'video')
      .map(
        (request) =>
          `${request.kind}${request.fill ? '+fill' : ''} ${request.filter?.start ? `g${request.filter.start.group}` : (request.filter?.type ?? '')}`,
      ),
    identicalToFilePackets: identical,
    indexPtsMatchFile: ptsMatch,
    audio,
    audioLeftOut: media.audioLeftOut,
  });
}

// =============================================================================
// Ten simultaneous first requests for one file
// =============================================================================

if (args.concurrent) {
  const copy = await freshCopy('header-start.mp4');
  const path = addressOf(copy, await storeVersion(copy));
  const namespace = [...prefix, ...path];
  const started = performance.now();
  const requests = [
    ['catalog', 0],
    ['index', 0],
    ['video', 0],
    ['video', 1],
    ['video', 2],
    ['video', 3],
    ['video', 4],
    ['video', 5],
    ['audio', 0],
    ['audio', 1],
  ];
  const results = await Promise.all(requests.map(([track, group]) => fetchGroup(namespace, track, group)));
  const opened = eventsSince(started, (event) => event.event === 'file opened' && event.file === path.join('/'));
  emit('ten simultaneous first requests', {
    requests: requests.map(([track, group]) => `${track} g${group}`),
    ok: results.filter((result) => result.ok).length,
    errors: results
      .map((result, i) => (result.error ? `${requests[i].join(' g')}: ${result.error}` : undefined))
      .filter(Boolean),
    mapperErrors: eventsSince(started, (event) => event.event !== 'group read' && event.event !== 'file opened'),
    headerOpens: opened.length,
    header: opened[0]?.header,
    slowestMs: round(Math.max(...results.map((result) => result.totalMs))),
    relayRequests: requestsSince(started, path.join('/')).map((request) => `${request.kind} ${request.track}`),
  });
  await rm(join(dir, copy));
}

// =============================================================================
// Failures
// =============================================================================

if (args.failures) {
  // A moved file: its address was valid, then the file moved before anyone asked.
  const moved = await freshCopy('header-end.mp4');
  const movedPath = addressOf(moved, await storeVersion(moved));
  await rename(join(dir, moved), join(dir, `${moved}.moved`));
  const movedResult = await fetchGroup([...prefix, ...movedPath], 'catalog', 0);

  // A changed file: same name, new modification time.
  const changed = await freshCopy('header-end.mp4');
  const changedPath = addressOf(changed, await storeVersion(changed));
  const later = new Date(Date.now() + 5000);
  await utimes(join(dir, changed), later, later);
  const changedResult = await fetchGroup([...prefix, ...changedPath], 'catalog', 0);

  // A file that moves after it was opened: the next group read fails.
  const vanishing = await freshCopy('header-end.mp4');
  const vanishingPath = addressOf(vanishing, await storeVersion(vanishing));
  const before = await fetchGroup([...prefix, ...vanishingPath], 'video', 1);
  await rename(join(dir, vanishing), join(dir, `${vanishing}.moved`));
  const after = await fetchGroup([...prefix, ...vanishingPath], 'video', 5);

  // A name outside the prefix: nothing announced covers it.
  const outside = await fetchGroup([`${run}-elsewhere`, ...movedPath], 'catalog', 0);
  // A name inside the prefix that is no address at all.
  const garbage = await fetchGroup([...prefix, 'not-an-address'], 'catalog', 0);

  emit('failures', {
    movedBeforeRequest: { error: movedResult.error, ms: round(movedResult.totalMs) },
    changedBeforeRequest: { error: changedResult.error, ms: round(changedResult.totalMs) },
    movedAfterOpen: { before: before.ok ? 'ok' : before.error, after: after.error ?? 'ok', ms: round(after.totalMs) },
    outsidePrefix: { error: outside.error, ms: round(outside.totalMs) },
    notAnAddress: { error: garbage.error, ms: round(garbage.totalMs) },
  });
  await rm(join(dir, `${moved}.moved`));
  await rm(join(dir, changed));
  await rm(join(dir, `${vanishing}.moved`));
}

if (rangeServer) summary.rangeServer = rangeServer.counts;
summary.relayRequests = relayRequests.length;
console.log(
  JSON.stringify({ summary: { url, run, rangeServer: summary.rangeServer, relayRequests: relayRequests.length } }),
);
await publisher.close();
await subscriber.close();
await mapper.close();
rangeServer?.server.close();
process.exit(0);
