#!/usr/bin/env node
/**
 * Video on demand over MoQ FETCH, in Node: record a live broadcast to disk, serve the recording as stored tracks, and
 * fetch it back through the relay. See README.md for the layout on disk and what each mode logs.
 *
 *   cd ts && pnpm build && pnpm --filter @caprid/relay-quic build:native
 *   RELAY_TOKEN=... node examples/vod/vod.mjs record --namespace live/tv --dir /tmp/tv
 *   RELAY_TOKEN=... node examples/vod/vod.mjs serve  --namespace vod/tv --dir /tmp/tv
 *   RELAY_TOKEN=... node examples/vod/vod.mjs fetch  --namespace vod/tv --dir /tmp/tv
 */
import { appendFileSync } from 'node:fs';
import { createInterface } from 'node:readline/promises';
import { parseArgs } from 'node:util';
import { ControlMessageDeframer, decodeControlMessage } from '@caprid/moq-core/wire';
import { connectRelayPublisher, connectRelaySubscriber, DEFAULT_ENDPOINT, roomEndpoint } from '@caprid/relay/node';
import { nativeQuicTransport } from '@caprid/relay-quic';
import {
  catalogForNamespace,
  propertiesFromJson,
  propertiesToJson,
  readGroup,
  readManifest,
  writeGroup,
  writeManifest,
} from './layout.js';

const usage = `Usage: node examples/vod/vod.mjs <record|serve|fetch> [options]

  --url <https url>     Relay endpoint (default RELAY_URL, or the default relay at the token's root)
  --room <a/b/c>        Append these slash-separated fields to --url with roomEndpoint, or with no URL to the bare
                        default relay, where they must start with the token's root
  --namespace <a/b/c>   The broadcast's namespace, relative to the endpoint's path (required)
  --dir <path>          The recording's directory (required)
  --catalog <name>      The catalog track (default catalog): serve and fetch give its catalog --namespace

record: subscribe to a live broadcast and write each complete group to --dir
  --duration <s>        How long to record (default 20)
  --tracks <a,b>        Tracks to record (default: the catalog track and every track its MSF catalog lists)

serve: publish the recording in --dir as a broadcast of stored tracks, until Ctrl-C or --duration
  --duration <s>        Stop after this long (default: run until interrupted)
  --log <file>          Append every request the relay sends, and every group read, as JSON lines
  --no-end-of-track     Do not say the recording is the whole track (endOfTrack: false)

fetch: FETCH every recorded group through the relay and compare it with --dir, byte for byte
  --tracks <a,b>        Tracks to fetch (default: every track in the manifest)
  --rounds <n>          Fetch everything this many times (default 1)
  --http <n>            Also GET this many groups per track from the relay's HTTP /fetch (default 0)
  --concurrency <n>     FETCHes in flight at once (default 4)

The token comes from RELAY_TOKEN or a hidden prompt. It is never logged or written to disk.`;

function fail(message) {
  console.error(`${message}\n\n${usage}`);
  process.exit(2);
}

/** One log line: an event name and its fields, as JSON. */
function log(event, fields = {}) {
  console.log(JSON.stringify({ t: new Date().toISOString(), event, ...fields }));
}

let parsed;
try {
  parsed = parseArgs({
    allowPositionals: true,
    allowNegative: true,
    options: {
      url: { type: 'string' },
      room: { type: 'string' },
      namespace: { type: 'string' },
      dir: { type: 'string' },
      duration: { type: 'string' },
      tracks: { type: 'string' },
      catalog: { type: 'string', default: 'catalog' },
      log: { type: 'string' },
      'end-of-track': { type: 'boolean', default: true },
      rounds: { type: 'string', default: '1' },
      http: { type: 'string', default: '0' },
      concurrency: { type: 'string', default: '4' },
      help: { type: 'boolean' },
    },
  });
} catch (error) {
  fail(error.message);
}
const { values: args, positionals } = parsed;
if (args.help) {
  console.log(usage);
  process.exit(0);
}
const mode = positionals[0];
if (!['record', 'serve', 'fetch'].includes(mode)) fail('Give a mode: record, serve or fetch');
if (!args.namespace) fail('--namespace is required');
if (!args.dir) fail('--dir is required');

const fields = (value) => value.split('/').filter(Boolean);
const namespace = fields(args.namespace);
// Undefined, with no --url, RELAY_URL or --room, has the SDK root its default endpoint at the token's root.
const endpoint = args.url ?? process.env.RELAY_URL;
const url = args.room ? roomEndpoint(endpoint ?? DEFAULT_ENDPOINT, fields(args.room)) : endpoint;
const number = (name, value, { integer = true, min = 0 } = {}) => {
  const result = Number(value);
  if (!Number.isFinite(result) || result < min || (integer && !Number.isInteger(result)))
    fail(`--${name} must be a number of at least ${min}, got "${value}"`);
  return result;
};

async function readToken() {
  if (process.env.RELAY_TOKEN) return process.env.RELAY_TOKEN;
  if (!process.stdin.isTTY) fail('Set RELAY_TOKEN, or run in a terminal to be prompted');
  const prompt = createInterface({ input: process.stdin, output: process.stdout, terminal: true });
  prompt._writeToOutput = () => {};
  process.stdout.write('Relay token: ');
  const token = (await prompt.question('')).trim();
  prompt.close();
  process.stdout.write('\n');
  return token;
}
const token = await readToken();
const getToken = () => token;

// =============================================================================
// record
// =============================================================================

/**
 * Subscribe to one track and collect its complete groups: those whose objects start at 0, have no gaps, and whose
 * subgroup stream ended cleanly. Each is written to disk as it completes.
 */
function recordTrack(subscriber, track, writes) {
  const recording = { track, trackProperties: [], groups: [], pending: new Map(), objects: 0 };
  const parameters = track === args.catalog ? {} : { locationFilter: { type: 'relative-group', groupsBeforeNext: 1 } };
  const complete = (groupId) => {
    const objects = recording.pending.get(groupId);
    recording.pending.delete(groupId);
    if (!objects || objects.length === 0) return;
    objects.sort((a, b) => a.objectId - b.objectId);
    if (objects.some((object, index) => object.objectId !== index)) {
      log('group skipped', { track, group: groupId, reason: 'does not start at object 0 or has a gap' });
      return;
    }
    recording.groups.push({ group: groupId, last: objects.at(-1).objectId });
    recording.objects += objects.length;
    writes.push(writeGroup(args.dir, track, groupId, objects));
  };
  recording.subscription = subscriber.subscribe(
    { namespace, track, parameters },
    {
      onSubscribed: (info) => {
        recording.trackProperties = propertiesToJson(info.trackProperties);
        log('subscribed', { track, largestObject: info.parameters.largestObject });
      },
      onError: (error) => log('subscribe failed', { track, code: error.errorCode, reason: error.reason }),
      onObject: (object) => {
        if (object.status !== 'normal') {
          log('end marker', { track, group: object.groupId, object: object.objectId, status: object.status });
          return;
        }
        const objects = recording.pending.get(object.groupId) ?? [];
        objects.push({ objectId: object.objectId, properties: object.properties, payload: object.payload });
        recording.pending.set(object.groupId, objects);
      },
      onPublisherDone: (done) => log('publisher done', { track, status: done.statusCode, reason: done.reason }),
      onSubgroupEnd: ({ groupId }) => complete(groupId),
      onSubgroupReset: ({ groupId }) => recording.pending.delete(groupId),
    },
  );
  return recording;
}

/** The track names an MSF catalog lists. */
function catalogTracks(payload) {
  const catalog = JSON.parse(new TextDecoder().decode(payload));
  return (catalog.tracks ?? []).map((entry) => entry.name).filter((name) => typeof name === 'string');
}

async function record() {
  const duration = number('duration', args.duration ?? '20', { integer: false, min: 1 });
  const subscriber = await connectRelaySubscriber({ url, getToken });
  log('connected', { url, mode });
  try {
    let tracks = args.tracks?.split(',').filter(Boolean);
    if (!tracks) {
      // The catalog names the media tracks; its first object is the whole catalog.
      const first = await new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error('no catalog within 15 s')), 15_000);
        const subscription = subscriber.subscribe(
          { namespace, track: args.catalog },
          {
            onObject: (object) => {
              if (object.status !== 'normal') return;
              clearTimeout(timer);
              subscription.cancel();
              resolve(object.payload);
            },
            onError: (error) => {
              clearTimeout(timer);
              reject(new Error(`catalog subscription refused: ${error.errorCode} ${error.reason}`));
            },
          },
        );
      });
      tracks = [args.catalog, ...catalogTracks(first)];
    }
    log('recording', { tracks, seconds: duration });
    const writes = [];
    const recordings = tracks.map((track) => recordTrack(subscriber, track, writes));
    await new Promise((resolve) => setTimeout(resolve, duration * 1000));
    for (const recording of recordings) recording.subscription.cancel();
    await Promise.all(writes);

    const manifest = { format: 'caprid-vod/1', namespace, recordedAt: new Date().toISOString(), tracks: {} };
    for (const { track, trackProperties, groups, objects } of recordings) {
      if (groups.length === 0) {
        log('track not recorded', { track, reason: 'no complete group arrived' });
        continue;
      }
      groups.sort((a, b) => a.group - b.group);
      const last = groups.at(-1);
      manifest.tracks[track] = {
        trackProperties,
        groups: groups.map(({ group }) => group),
        largestObject: { group: last.group, object: last.last },
      };
      log('track recorded', {
        track,
        groups: groups.length,
        objects,
        largestObject: manifest.tracks[track].largestObject,
      });
    }
    await writeManifest(args.dir, manifest);
    log('recorded', { dir: args.dir, tracks: Object.keys(manifest.tracks) });
  } finally {
    subscriber.close();
    await subscriber.closed;
  }
}

// =============================================================================
// serve
// =============================================================================

/** Append one line to the --log file, if there is one, and to stdout. */
function logRequest(event, fields) {
  const line = { t: new Date().toISOString(), event, ...fields };
  if (args.log) appendFileSync(args.log, `${JSON.stringify(line)}\n`);
  console.log(JSON.stringify(line));
}

/** A JSON-safe copy of decoded message parameters (byte values as base64, filters as they decode). */
function jsonParameters(parameters) {
  return JSON.parse(
    JSON.stringify(parameters, (_key, value) =>
      value instanceof Uint8Array ? { base64: Buffer.from(value).toString('base64') } : value,
    ),
  );
}

/**
 * The native QUIC transport, with every request stream the relay opens tapped on the way in: each control message on
 * it is decoded and logged, and the bytes go on to the SDK unchanged. Observation only, for the measurements in
 * spec/relay-interop.md; the SDK needs none of it.
 */
function tappedTransport() {
  const inner = nativeQuicTransport();
  return (endpointUrl, protocols) => {
    const connecting = inner(endpointUrl, protocols);
    const { transport } = connecting;
    let streams = 0;
    const tap = (stream) => {
      const index = ++streams;
      const deframer = new ControlMessageDeframer();
      const readable = stream.readable.pipeThrough(
        new TransformStream({
          transform(chunk, controller) {
            try {
              for (const frame of deframer.push(chunk)) {
                const message = decodeControlMessage(frame, transport.protocol);
                const { kind } = message;
                const request = message.request ?? message;
                logRequest('relay request', {
                  stream: index,
                  kind,
                  ...(request.requestId === undefined ? {} : { requestId: request.requestId }),
                  ...(request.trackName === undefined ? {} : { track: request.trackName }),
                  ...(request.trackNamespacePrefix ? { prefix: request.trackNamespacePrefix } : {}),
                  ...(request.parameters ? { parameters: jsonParameters(request.parameters) } : {}),
                });
              }
            } catch (error) {
              logRequest('relay request undecoded', { stream: index, error: String(error) });
            }
            controller.enqueue(chunk);
          },
          flush() {
            logRequest('relay request stream ended', { stream: index });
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

/**
 * A recorded group's objects as this broadcast serves them: the catalog track's catalog names `--namespace`, not the
 * namespace it was recorded from. `undefined` when the recording has no file for the group.
 */
async function servedGroup(track, group) {
  const objects = await readGroup(args.dir, track, group);
  if (objects === undefined || track !== args.catalog) return objects;
  return objects.map((object) => ({ ...object, payload: catalogForNamespace(object.payload, namespace) }));
}

async function serve() {
  const manifest = await readManifest(args.dir);
  const publisher = await connectRelayPublisher({ url, namespace, getToken, createTransport: tappedTransport() });
  log('connected', { url, mode, namespace });
  const stored = [];
  for (const [track, entry] of Object.entries(manifest.tracks)) {
    const recorded = new Set(entry.groups);
    const first = entry.groups[0];
    stored.push(
      publisher.registerStoredTrack({
        track,
        trackProperties: propertiesFromJson(entry.trackProperties),
        largestObject: entry.largestObject,
        endOfTrack: args['end-of-track'],
        readObjects: async ({ group, startObject, endObject }) => {
          // Groups before the recording began do not exist in it; a group it missed inside its span is unknown.
          if (!recorded.has(group)) {
            logRequest('group read', { track, group, startObject, endObject, objects: group < first ? 0 : 'unknown' });
            return group < first ? [] : undefined;
          }
          const objects = await servedGroup(track, group);
          if (objects === undefined) {
            logRequest('group read', { track, group, startObject, endObject, objects: 'unknown' });
            return undefined;
          }
          const range = objects.filter(
            ({ objectId }) => objectId >= startObject && (endObject === undefined || objectId <= endObject),
          );
          logRequest('group read', { track, group, startObject, endObject, objects: range.length });
          return range;
        },
      }),
    );
    log('stored track', { track, groups: entry.groups.length, largestObject: entry.largestObject });
  }
  await publisher.announced;
  log('announced', { namespace });

  const stop = new Promise((resolve) => {
    process.once('SIGINT', resolve);
    process.once('SIGTERM', resolve);
    if (args.duration) setTimeout(resolve, number('duration', args.duration, { integer: false }) * 1000);
  });
  const ended = await Promise.race([stop.then(() => undefined), publisher.closed]);
  if (ended?.error) log('connection ended', { error: String(ended.error) });
  for (const track of stored) track.close();
  await publisher.close();
  log('closed');
}

// =============================================================================
// fetch
// =============================================================================

/** FETCH one whole group: Absolute Start {group, 0}, Group End (one group, which is what moq-relay serves). */
function fetchGroup(subscriber, track, group) {
  return new Promise((resolve) => {
    const entries = [];
    let ok;
    subscriber.trackSource.fetch(
      {
        trackNamespace: namespace,
        trackName: track,
        parameters: { locationFilter: { type: 'absolute', start: { group, object: 0 }, endGroupDelta: 0 } },
      },
      {
        onOk: (info) => {
          ok = info;
        },
        onEntry: (entry) => entries.push(entry),
        onEnd: () => resolve({ ok, entries }),
        onReset: ({ error }) => resolve({ ok, entries, reset: String(error?.message ?? error) }),
        onError: (error) => resolve({ ok, entries, error: `${error.errorCode} ${error.reason}` }),
      },
    );
  });
}

const sameBytes = (a, b) => a.length === b.length && Buffer.compare(Buffer.from(a), Buffer.from(b)) === 0;
const sameProperties = (a, b) => JSON.stringify(propertiesToJson(a)) === JSON.stringify(propertiesToJson(b));

/** Compare a fetched group with the recording: the same Object IDs, each payload byte for byte. */
function compareGroup(disk, fetched) {
  const objects = fetched.entries.filter((entry) => entry.kind === 'object');
  if (objects.length !== disk.length)
    return { identical: false, why: `${objects.length} objects, ${disk.length} on disk` };
  for (const [index, object] of objects.entries()) {
    const stored = disk[index];
    if (object.objectId !== stored.objectId)
      return { identical: false, why: `object ${index} is ${object.objectId}, ${stored.objectId} on disk` };
    if (!sameBytes(object.payload, stored.payload))
      return { identical: false, why: `object ${object.objectId} payload differs` };
  }
  return {
    identical: true,
    propertiesIdentical: objects.every((object, index) => sameProperties(object.properties, disk[index].properties)),
    fetchedProperties: [...new Set(objects.flatMap((object) => object.properties.map(({ type }) => type)))],
  };
}

/** Run `task` over `items`, `limit` at a time. */
async function pool(items, limit, task) {
  const results = [];
  let next = 0;
  await Promise.all(
    Array.from({ length: Math.min(limit, items.length) }, async () => {
      while (next < items.length) {
        const index = next++;
        results[index] = await task(items[index]);
      }
    }),
  );
  return results;
}

async function fetchAll() {
  const manifest = await readManifest(args.dir);
  const tracks = args.tracks?.split(',').filter(Boolean) ?? Object.keys(manifest.tracks);
  const rounds = number('rounds', args.rounds, { min: 1 });
  const httpGroups = number('http', args.http);
  const concurrency = number('concurrency', args.concurrency, { min: 1 });
  const subscriber = await connectRelaySubscriber({ url, getToken });
  log('connected', { url, mode, namespace });
  let failures = 0;
  try {
    for (let round = 1; round <= rounds; round += 1) {
      log('round started', { round });
      for (const track of tracks) {
        const entry = manifest.tracks[track];
        if (!entry) fail(`${track} is not in the manifest`);
        const started = performance.now();
        const results = await pool(entry.groups, concurrency, async (group) => {
          const begun = performance.now();
          const fetched = await fetchGroup(subscriber, track, group);
          const disk = await servedGroup(track, group);
          const ms = Math.round(performance.now() - begun);
          if (fetched.error || fetched.reset)
            return { group, identical: false, why: fetched.error ?? fetched.reset, ms };
          return {
            group,
            ms,
            endOfTrack: fetched.ok?.endOfTrack,
            endLocation: fetched.ok?.endLocation,
            ...compareGroup(disk, fetched),
          };
        });
        const different = results.filter((result) => !result.identical);
        failures += different.length;
        log('track fetched', {
          round,
          track,
          groups: results.length,
          identical: results.length - different.length,
          propertiesIdentical: results.filter((result) => result.propertiesIdentical).length,
          fetchedPropertyTypes: [...new Set(results.flatMap((result) => result.fetchedProperties ?? []))],
          endOfTrack: results.filter((result) => result.endOfTrack).map((result) => result.group),
          ms: Math.round(performance.now() - started),
          slowestMs: Math.max(...results.map((result) => result.ms)),
          different: different.slice(0, 10),
        });
      }
    }

    if (httpGroups > 0) {
      const base = new URL(url ?? DEFAULT_ENDPOINT);
      // This path starts at the relay's root. With no URL, the SDK connected at the token's root, so read it from there.
      const root = url === undefined ? JSON.parse(Buffer.from(token.split('.')[1], 'base64url')).root : base.pathname;
      const broadcast = [...fields(root), ...namespace].map(encodeURIComponent).join('/');
      for (const track of tracks) {
        for (const group of manifest.tracks[track].groups.slice(0, httpGroups)) {
          const request = new URL(`/fetch/${broadcast}/${encodeURIComponent(track)}`, base.origin);
          request.searchParams.set('group', String(group));
          // The token rides in the query, as on a MoQ connection; the URL is never logged with it.
          request.searchParams.set('jwt', token);
          const response = await fetch(request);
          const body = new Uint8Array(await response.arrayBuffer());
          const disk = Buffer.concat(((await servedGroup(track, group)) ?? []).map(({ payload }) => payload));
          const identical = response.ok && sameBytes(body, disk);
          if (!identical) failures += 1;
          log('http fetched', { track, group, status: response.status, bytes: body.length, identical });
        }
      }
    }
  } finally {
    subscriber.close();
    await subscriber.closed;
  }
  log('fetched', { failures });
  if (failures > 0) process.exitCode = 1;
}

try {
  if (mode === 'record') await record();
  else if (mode === 'serve') await serve();
  else await fetchAll();
} catch (error) {
  log('failed', { error: String(error?.message ?? error) });
  process.exitCode = 1;
}
