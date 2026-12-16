#!/usr/bin/env node
/**
 * Serve every MP4 under a folder over MoQ, on demand: one announcement, nothing registered per file. A request for `<prefix>/<relative path>@m=<mtimeMs>-<size>` and one of the
 * tracks `catalog`, `video`, `audio`, `index` is answered from the file. See README.md.
 *
 *   cd ts && pnpm build && pnpm --filter @caprid/relay-quic build:native
 *   RELAY_TOKEN=... node examples/vod-folder/serve-dir.mjs /srv/videos --prefix vod/library
 *   node examples/vod-folder/serve-dir.mjs /srv/videos --prefix vod/library --print-addresses
 */
import { appendFileSync } from 'node:fs';
import { readdir, stat } from 'node:fs/promises';
import { join, relative, sep } from 'node:path';
import { createInterface } from 'node:readline/promises';
import { parseArgs } from 'node:util';
import { connectRelayPublisher, DEFAULT_ENDPOINT, roomEndpoint } from '@caprid/relay/node';
import { addressOf, createFolderMapper } from './mapper.js';
import { fileRangeSource, versionOf } from './range-source.js';

const usage = `Usage: node examples/vod-folder/serve-dir.mjs <dir> --prefix <a/b> [options]

  --prefix <a/b>        The namespace to announce, relative to the endpoint's path (required)
  --url <https url>     Relay endpoint (default RELAY_URL, or the default relay at the token's root)
  --room <a/b/c>        Append these slash-separated fields to --url with roomEndpoint, or with no URL to the bare
                        default relay, where they must start with the token's root
  --duration <s>        Stop after this long (default: run until interrupted)
  --log <file>          Append every event (file opened, group read, not found, eviction) as JSON lines
  --max-files <n>       Opened files to keep (default 256)
  --print-addresses     Print the address of every .mp4 under <dir> and exit, without connecting

The token comes from RELAY_TOKEN or a hidden prompt. It is never logged or written to disk.`;

function fail(message) {
  console.error(`${message}\n\n${usage}`);
  process.exit(2);
}

let parsed;
try {
  parsed = parseArgs({
    allowPositionals: true,
    options: {
      prefix: { type: 'string' },
      url: { type: 'string' },
      room: { type: 'string' },
      duration: { type: 'string' },
      log: { type: 'string' },
      'max-files': { type: 'string', default: '256' },
      'print-addresses': { type: 'boolean' },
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
const location = positionals[0];
if (!location) fail('Give the folder to serve');
if (!args.prefix) fail('--prefix is required');
const fields = (value) => value.split('/').filter(Boolean);
const prefix = fields(args.prefix);
const maxFiles = Number(args['max-files']);
if (!Number.isSafeInteger(maxFiles) || maxFiles < 1) fail('--max-files must be a positive integer');

function log(event, details = {}) {
  const line = JSON.stringify({ t: new Date().toISOString(), event, ...details });
  console.log(line);
  if (args.log) appendFileSync(args.log, `${line}\n`);
}

/** Every .mp4 under `dir`, as paths relative to it with `/` separators. */
async function mp4Files(dir) {
  const found = [];
  for (const entry of await readdir(dir, { recursive: true, withFileTypes: true })) {
    if (entry.isFile() && entry.name.toLowerCase().endsWith('.mp4')) {
      found.push(relative(dir, join(entry.parentPath, entry.name)).split(sep).join('/'));
    }
  }
  return found.sort();
}

if (args['print-addresses']) {
  for (const relPath of await mp4Files(location)) {
    const address = [...prefix, ...addressOf(relPath, versionOf(await stat(join(location, relPath))))];
    console.log(address.join('/'));
  }
  process.exit(0);
}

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
// Undefined, with no --url, RELAY_URL or --room, has the SDK root its default endpoint at the token's root.
const endpoint = args.url ?? process.env.RELAY_URL;
const url = args.room ? roomEndpoint(endpoint ?? DEFAULT_ENDPOINT, fields(args.room)) : endpoint;

const source = fileRangeSource(location);
const mapper = createFolderMapper({
  source,
  maxFiles,
  namespaceOf: (path) => [...prefix, ...path],
  onEvent: ({ event, ...details }) => log(event, details),
});
const publisher = await connectRelayPublisher({ url, namespace: prefix, getToken: () => token });
const served = publisher.serveNamespace({ resolve: mapper.resolve });
log('serving', { url, prefix, source: source.describe() });
void publisher.announced.then(() => log('announced', { prefix }));

let stopping = false;
async function stop(reason) {
  if (stopping) return;
  stopping = true;
  log('stopping', { reason });
  served.close();
  await publisher.close();
  await mapper.close();
  process.exit(0);
}
process.on('SIGINT', () => void stop('SIGINT'));
process.on('SIGTERM', () => void stop('SIGTERM'));
if (args.duration) setTimeout(() => void stop('duration'), Number(args.duration) * 1000).unref();
const { error } = await publisher.closed;
if (!stopping) {
  log('connection ended', { error: error === undefined ? undefined : String(error?.message ?? error) });
  await mapper.close();
  process.exit(1);
}
