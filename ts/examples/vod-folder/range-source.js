/**
 * Where the folder mapper's files live, read by byte range only: a local folder. A range source opens a file by its
 * path relative to the store's root and answers `read(start, end)` (end exclusive) for it; nothing is read whole and
 * nothing is chunked ahead of time. Another store, such as object storage read with HTTP Range requests, fits behind the
 * same shape.
 *
 * An opened file:
 *   { size, mtimeMs, read(start, end) -> Promise<Uint8Array>, check() -> Promise<boolean>, close() }
 * `check()` says whether the file at the path is still that version (it stats the path); a read past the end of a file
 * that shrank throws.
 */
import { open, realpath, stat } from 'node:fs/promises';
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

/** Whether `full` lies strictly inside `base` (both absolute). */
export function isInside(base, full) {
  const inside = relative(base, full);
  return inside !== '' && inside !== '..' && !inside.startsWith(`..${sep}`) && !isAbsolute(inside);
}

/**
 * Files under a local directory. `relPath` uses `/` and may not leave the directory, by its segments or through a
 * symbolic link: the file's real path must lie inside the directory's.
 */
export function fileRangeSource(root) {
  const base = resolve(root);
  let realBase;
  const pathOf = async (relPath) => {
    const full = resolve(base, ...relPath.split('/'));
    if (!isInside(base, full)) return undefined;
    try {
      realBase ??= await realpath(base);
      const real = await realpath(full);
      return isInside(realBase, real) ? real : undefined;
    } catch {
      return undefined;
    }
  };
  return {
    kind: 'file',
    describe: () => base,
    /** The version of the file at `relPath`, or undefined when there is none (or it is not a regular file). */
    async stat(relPath) {
      const full = await pathOf(relPath);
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
      const full = await pathOf(relPath);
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
