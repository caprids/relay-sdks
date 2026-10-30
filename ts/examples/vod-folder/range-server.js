#!/usr/bin/env node
/**
 * A stand-in for object storage: serves a folder over HTTP with HEAD and single-range GETs (206 with Content-Range,
 * Last-Modified on every answer), and adds a fixed delay before each answer, so the folder mapper can be measured over a
 * high-latency range source. It counts requests and bytes and prints them on exit. Not a production server: it binds
 * 127.0.0.1 by default and serves only regular files whose real path lies under the folder.
 *
 *   node examples/vod-folder/range-server.js /srv/videos --port 8787 --latency-ms 20
 *   node examples/vod-folder/serve-dir.mjs http://127.0.0.1:8787/ --prefix vod/library ...
 */
import { open, realpath, stat } from 'node:fs/promises';
import { createServer } from 'node:http';
import { resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { isInside } from './range-source.js';

const totals = { requests: 0, ranges: 0, bytes: 0 };

/** Start the server; resolves with it once it listens. Exported for the measurement script. */
export function startRangeServer({ dir, port = 8787, host = '127.0.0.1', latency = 0 }) {
  const base = resolve(dir);
  const counts = { requests: 0, ranges: 0, bytes: 0 };
  const server = createServer(async (request, response) => {
    counts.requests += 1;
    totals.requests += 1;
    if (latency > 0) await new Promise((done) => setTimeout(done, latency));
    try {
      const path = decodeURIComponent(new URL(request.url, 'http://x').pathname).split('/').filter(Boolean);
      const full = await realpath(resolve(base, ...path));
      // The real path, so a symbolic link cannot lead outside the folder either.
      if (!isInside(await realpath(base), full)) throw new Error('outside');
      const info = await stat(full);
      if (!info.isFile()) throw new Error('not a file');
      const headers = { 'last-modified': info.mtime.toUTCString(), 'accept-ranges': 'bytes' };
      if (request.method === 'HEAD') {
        response.writeHead(200, { ...headers, 'content-length': info.size });
        response.end();
        return;
      }
      const range = /^bytes=(\d+)-(\d*)$/.exec(request.headers.range ?? '');
      const start = range ? Number(range[1]) : 0;
      const end = range && range[2] !== '' ? Math.min(Number(range[2]), info.size - 1) : info.size - 1;
      if (start > end) {
        response.writeHead(416, { 'content-range': `bytes */${info.size}` });
        response.end();
        return;
      }
      const handle = await open(full, 'r');
      const bytes = Buffer.alloc(end - start + 1);
      await handle.read(bytes, 0, bytes.length, start);
      await handle.close();
      counts.ranges += 1;
      counts.bytes += bytes.length;
      totals.ranges += 1;
      totals.bytes += bytes.length;
      response.writeHead(range ? 206 : 200, {
        ...headers,
        'content-length': bytes.length,
        ...(range ? { 'content-range': `bytes ${start}-${end}/${info.size}` } : {}),
      });
      response.end(bytes);
    } catch {
      response.writeHead(404);
      response.end();
    }
  });
  return new Promise((done) =>
    server.listen(port, host, () => done({ server, counts, url: `http://${host}:${server.address().port}/` })),
  );
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const { values: args, positionals } = parseArgs({
    allowPositionals: true,
    options: {
      port: { type: 'string', default: '8787' },
      host: { type: 'string', default: '127.0.0.1' },
      'latency-ms': { type: 'string', default: '0' },
    },
  });
  const root = resolve(positionals[0] ?? '.');
  const latencyMs = Number(args['latency-ms']);
  const { url } = await startRangeServer({ dir: root, port: Number(args.port), host: args.host, latency: latencyMs });
  console.log(JSON.stringify({ event: 'listening', url, root, latencyMs }));
  const report = () => {
    console.log(JSON.stringify({ event: 'totals', ...totals }));
    process.exit(0);
  };
  process.on('SIGINT', report);
  process.on('SIGTERM', report);
}
