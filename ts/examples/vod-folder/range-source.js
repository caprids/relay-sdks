/**
 * Where the folder mapper's files live, read by byte range only. A range source opens a file by its path relative to
 * the store's root and answers `read(start, end)` (end exclusive) for it; nothing is read whole and nothing is chunked
 * ahead of time. Two sources ship: a local folder, and an HTTP server that honours Range requests, which stands in for
 * object storage (S3 answers the same requests). Both check that the file is still the version the address names.
 *
 * An opened file:
 *   { size, mtimeMs, read(start, end) -> Promise<Uint8Array>, check() -> Promise<boolean>, close() }
 * `check()` says whether the file at the path is still that version (the local source stats it; the HTTP source answers
 * true and checks every range response instead); a read of a changed file throws.
 */
import { open, stat } from 'node:fs/promises';
import { isAbsolute, relative, resolve, sep } from 'node:path';

/** Thrown when the file at a path is no longer the version the reader opened. */
export class FileChangedError extends Error {
  constructor(path) {
    super(`${path} moved or changed`);
    this.name = 'FileChangedError';
  }
}

/** A file's version as the address carries it: whole milliseconds of its modification time, and its size. */
export function versionOf({ mtimeMs, size }) {
  return { mtimeMs: Math.trunc(mtimeMs), size };
}

/**
 * Files under a local directory. `relPath` uses `/` and may not leave the directory.
 */
export function fileRangeSource(root) {
  const base = resolve(root);
  const pathOf = (relPath) => {
    const full = resolve(base, ...relPath.split('/'));
    const inside = relative(base, full);
    if (inside === '' || inside.startsWith(`..${sep}`) || inside === '..' || isAbsolute(inside)) return undefined;
    return full;
  };
  return {
    kind: 'file',
    describe: () => base,
    /** The version of the file at `relPath`, or undefined when there is none (or it is not a regular file). */
    async stat(relPath) {
      const full = pathOf(relPath);
      if (!full) return undefined;
      try {
        const info = await stat(full);
        return info.isFile() ? versionOf(info) : undefined;
      } catch {
        return undefined;
      }
    },
    /** Open the file at `relPath`; undefined when it does not exist. */
    async open(relPath) {
      const full = pathOf(relPath);
      if (!full) return undefined;
      let handle;
      try {
        handle = await open(full, 'r');
      } catch {
        return undefined;
      }
      const info = await handle.stat();
      if (!info.isFile()) {
        await handle.close();
        return undefined;
      }
      const version = versionOf(info);
      const check = async () => {
        try {
          const now = versionOf(await stat(full));
          return now.mtimeMs === version.mtimeMs && now.size === version.size;
        } catch {
          return false;
        }
      };
      return {
        ...version,
        async read(start, end) {
          const bytes = new Uint8Array(end - start);
          let done = 0;
          while (done < bytes.length) {
            const { bytesRead } = await handle.read(bytes, done, bytes.length - done, start + done);
            if (bytesRead === 0) throw new FileChangedError(relPath);
            done += bytesRead;
          }
          return bytes;
        },
        check,
        close: () => handle.close().catch(() => {}),
      };
    },
  };
}

/** A Last-Modified header as whole milliseconds; HTTP dates have whole seconds. */
function lastModifiedMs(response) {
  const value = response.headers.get('last-modified');
  const ms = value ? Date.parse(value) : Number.NaN;
  return Number.isFinite(ms) ? ms : 0;
}

/**
 * Files behind an HTTP base URL that answers HEAD and `Range: bytes=a-b` GETs (206 with Content-Range). The version is
 * Last-Modified (whole seconds, as milliseconds) and the size; every range response is checked against it, so a file
 * changed while being served fails its read. `relPath` segments are percent-encoded.
 */
export function httpRangeSource(baseUrl) {
  const base = new URL(baseUrl.endsWith('/') ? baseUrl : `${baseUrl}/`);
  const urlOf = (relPath) => new URL(relPath.split('/').map(encodeURIComponent).join('/'), base);
  const head = async (relPath) => {
    const response = await fetch(urlOf(relPath), { method: 'HEAD' });
    if (!response.ok) return undefined;
    const size = Number(response.headers.get('content-length'));
    if (!Number.isSafeInteger(size)) return undefined;
    return { mtimeMs: lastModifiedMs(response), size };
  };
  return {
    kind: 'http',
    describe: () => base.href,
    stat: head,
    async open(relPath) {
      const version = await head(relPath);
      if (!version) return undefined;
      const url = urlOf(relPath);
      return {
        ...version,
        async read(start, end) {
          const response = await fetch(url, { headers: { range: `bytes=${start}-${end - 1}` } });
          const range = /^bytes (\d+)-(\d+)\/(\d+)$/.exec(response.headers.get('content-range') ?? '');
          if (
            response.status !== 206 ||
            !range ||
            Number(range[1]) !== start ||
            Number(range[3]) !== version.size ||
            lastModifiedMs(response) !== version.mtimeMs
          ) {
            await response.body?.cancel();
            throw new FileChangedError(relPath);
          }
          const bytes = new Uint8Array(await response.arrayBuffer());
          if (bytes.length !== end - start) throw new FileChangedError(relPath);
          return bytes;
        },
        // Every range response is checked instead: a HEAD per group would cost a round trip each.
        check: async () => true,
        close: () => {},
      };
    },
  };
}

/** A range source for a CLI argument: an http(s) URL, or a local directory. */
export function rangeSourceFor(location) {
  return /^https?:\/\//.test(location) ? httpRangeSource(location) : fileRangeSource(location);
}
