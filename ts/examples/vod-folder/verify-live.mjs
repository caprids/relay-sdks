#!/usr/bin/env node
/**
 * Serve files through a relay with the folder mapper and check every group a viewer can fetch against the file: one
 * process runs the mapper (publisher, `serveNamespace`) and a subscriber, which FETCHes each file's catalog and parses
 * it with `parseMsfCatalog`, the index summary, then every video, audio and index group, comparing each object's bytes
 * with the file's own packets as Mediabunny reads them (not through the mapper) and each index timestamp with the
 * packet's. Prints one JSON line per file and exits non-zero on any mismatch. The token comes from RELAY_TOKEN and is
 * never printed.
 *
 *   RELAY_TOKEN=... node examples/vod-folder/verify-live.mjs <dir> --room <token root> --files a.mp4,b.mp4
 */
import { lookup } from 'node:dns/promises';
import { join } from 'node:path';
import { parseArgs } from 'node:util';
import { parseMsfCatalog } from '@caprid/moq-media';
import { connectRelayPublisher, connectRelaySubscriber, DEFAULT_ENDPOINT, roomEndpoint } from '@caprid/relay/node';
import { ALL_FORMATS, EncodedPacketSink, FilePathSource, Input } from 'mediabunny';
import { addressOf, createFolderMapper } from './mapper.js';
import { fileRangeSource } from './range-source.js';

const { values: args, positionals } = parseArgs({
  allowPositionals: true,
  options: {
    url: { type: 'string' },
    room: { type: 'string' },
    files: { type: 'string' },
    'request-timeout-ms': { type: 'string', default: '30000' },
  },
});
const dir = positionals[0];
if (!dir || !args.files) throw new Error('Give the media folder and --files');
const token = process.env.RELAY_TOKEN;
if (!token) throw new Error('Set RELAY_TOKEN');
const fields = (value) => value.split('/').filter(Boolean);
const endpoint = args.url ?? process.env.RELAY_URL ?? DEFAULT_ENDPOINT;
const url = args.room ? roomEndpoint(endpoint, fields(args.room)) : endpoint;
const requestTimeoutMs = Number(args['request-timeout-ms']);
const decoder = new TextDecoder();

const run = `verify-${Date.now().toString(36)}`;
const prefix = [run, 'lib'];
const source = fileRangeSource(dir);
const mapper = createFolderMapper({ source, namespaceOf: (path) => [...prefix, ...path] });
const host = new URL(url).hostname;
const resolved = await lookup(host).catch(() => undefined);
console.log(
  JSON.stringify({ event: 'start', url, resolved: resolved?.address, run, startedAt: new Date().toISOString() }),
);

const publisher = await connectRelayPublisher({ url, namespace: prefix, getToken: () => token });
publisher.serveNamespace({ resolve: mapper.resolve });
await publisher.announced;
// The relay routes a namespace about a round trip after its announce (spec/behavior.md, "Announce race").
await new Promise((done) => setTimeout(done, 1000));
const subscriber = await connectRelaySubscriber({ url, getToken: () => token });

/** FETCH one whole group; resolves with its objects, or an error. */
function fetchGroup(namespace, track, group) {
  return new Promise((resolve) => {
    const objects = [];
    let settled = false;
    const finish = (result) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve({ ...result, objects });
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
          if (entry.kind === 'object') objects.push(entry);
        },
        onEnd: () => finish({ ok: true }),
        onReset: ({ error }) => finish({ error: `reset: ${error?.message ?? error}` }),
        onError: (error) => finish({ error: `${error.errorCode} ${error.reason}` }),
      },
    );
  });
}

/** The file read independently of the mapper: each track's packets in decode order and its decoder config. */
async function reference(path) {
  const input = new Input({ source: new FilePathSource(path), formats: ALL_FORMATS });
  try {
    const read = async (track) => {
      if (!track) return undefined;
      const packets = [];
      for await (const packet of new EncodedPacketSink(track).packets()) packets.push(packet);
      return { packets, config: await track.getDecoderConfig() };
    };
    return {
      video: await read(await input.getPrimaryVideoTrack()),
      audio: await read(await input.getPrimaryAudioTrack()),
    };
  } finally {
    input.dispose();
  }
}

const bytesOf = (source) =>
  ArrayBuffer.isView(source)
    ? new Uint8Array(source.buffer, source.byteOffset, source.byteLength)
    : new Uint8Array(source ?? []);
const same = (a, b) => a.length === b.length && Buffer.compare(Buffer.from(a), Buffer.from(b)) === 0;

let failures = 0;
for (const relPath of args.files.split(',').filter(Boolean)) {
  const version = await source.stat(relPath);
  if (!version) throw new Error(`${relPath} is not in the folder`);
  const namespace = [...prefix, ...addressOf(relPath, version)];
  const problems = [];
  const file = await reference(join(dir, relPath));

  // The catalog, parsed back as a consumer would.
  const catalogFetch = await fetchGroup(namespace, 'catalog', 0);
  if (catalogFetch.error || catalogFetch.objects.length !== 1) problems.push(`catalog: ${catalogFetch.error}`);
  const catalog = parseMsfCatalog(catalogFetch.objects[0]?.payload ?? new Uint8Array(), {
    catalogNamespace: namespace,
  });
  const tracks = Object.fromEntries(catalog.tracks.map((track) => [track.name, track]));
  for (const [name, kind] of [
    ['video', 'video'],
    ['audio', 'audio'],
  ]) {
    const track = tracks[name];
    const expected = file[kind];
    if (!expected) continue;
    if (!track) {
      problems.push(`catalog lists no ${name}`);
      continue;
    }
    if (track.isLive) problems.push(`${name} says isLive`);
    if (track.namespace.join('/') !== namespace.join('/')) problems.push(`${name} namespace ${track.namespace}`);
    if (!track.initData || !same(track.initData, bytesOf(expected.config.description)))
      problems.push(`${name} initData differs from the file's decoder config`);
  }

  // The index summary, then every group of every media track and its index entry.
  const indexFetch = await fetchGroup(namespace, 'index', 0);
  const summary = indexFetch.objects[0] ? JSON.parse(decoder.decode(indexFetch.objects[0].payload)) : undefined;
  if (!summary) problems.push(`index summary: ${indexFetch.error}`);
  const counts = { video: { groups: 0, objects: 0, bytes: 0 }, audio: { groups: 0, objects: 0, bytes: 0 } };
  for (const name of ['video', 'audio']) {
    const column = summary?.tracks[name];
    if (!column || !file[name]) continue;
    let next = 0;
    for (let group = 0; group < summary.groups; group += 1) {
      const frames = column.frames[group];
      const expected = file[name].packets.slice(next, next + frames);
      next += frames;
      if (frames === 0) continue;
      const [media, index] = await Promise.all([
        fetchGroup(namespace, name, group),
        fetchGroup(namespace, 'index', group + 1),
      ]);
      if (media.error) problems.push(`${name} group ${group}: ${media.error}`);
      if (name === 'video' && expected[0]?.type !== 'key')
        problems.push(`video group ${group} does not start on a key`);
      if (
        media.objects.length !== expected.length ||
        !media.objects.every((object, i) => object.objectId === i && same(object.payload, expected[i].data))
      )
        problems.push(`${name} group ${group}: objects differ from the file's packets`);
      const pts = index.objects
        .map((object) => JSON.parse(decoder.decode(object.payload)))
        .find((entry) => entry.track === name)?.pts;
      if (index.error) problems.push(`index group ${group + 1}: ${index.error}`);
      if (
        pts?.length !== expected.length ||
        !pts.every((value, i) => value === expected[i].microsecondTimestamp + summary.offsetUs)
      )
        problems.push(`index group ${group + 1}: ${name} timestamps differ from the file's`);
      counts[name].groups += 1;
      counts[name].objects += media.objects.length;
      counts[name].bytes += media.objects.reduce((total, object) => total + object.payload.length, 0);
    }
    if (next !== file[name].packets.length)
      problems.push(`${name}: the index covers ${next} of ${file[name].packets.length} packets`);
  }

  failures += problems.length;
  console.log(
    JSON.stringify({
      event: 'file',
      file: relPath,
      sizeBytes: version.size,
      catalog: catalog.tracks.map(
        ({ name, role, codec, width, height, framerate, samplerate, channelConfig, isLive }) => ({
          name,
          role,
          codec,
          width,
          height,
          framerate,
          samplerate,
          channelConfig,
          isLive,
        }),
      ),
      groups: summary?.groups,
      offsetUs: summary?.offsetUs,
      fetched: counts,
      identical: problems.length === 0,
      problems,
    }),
  );
}

await publisher.close();
await subscriber.close();
await mapper.close();
console.log(JSON.stringify({ event: 'done', failures }));
process.exit(failures === 0 ? 0 : 1);
