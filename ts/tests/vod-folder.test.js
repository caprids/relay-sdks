/**
 * The `vod-folder` example's folder mapper over four tiny real MP4s (see tests/fixtures/README.md): addresses, the GOP
 * map, group reads against Mediabunny's own packets, the catalog and index tracks, version checks, the open-file cache,
 * and the file range source. Everything is real; the files are copied to a temp folder so their mtimes are ours.
 */
import { copyFile, mkdir, mkdtemp, readFile, rm, stat, symlink, utimes } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { ALL_FORMATS, BufferSource, EncodedPacketSink, Input } from 'mediabunny';
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import {
  addressOf,
  createFolderMapper,
  groupsForRange,
  INDEX_FORMAT,
  openMediaFile,
  parseAddress,
  readMediaGroup,
} from '../examples/vod-folder/mapper.js';
import { fileRangeSource, versionOf } from '../examples/vod-folder/range-source.js';

const FIXTURES = new URL('./fixtures/vod-folder/', import.meta.url);
const NAMES = ['header-start.mp4', 'header-end.mp4', 'frag-mfra.mp4', 'frag-nomfra.mp4'];
const OPUS = 'header-start.mp4';
const AAC = NAMES.filter((name) => name !== OPUS);
const GROUPS = 3;
const FRAMES = 30;
const decoder = new TextDecoder();

let dir;
let source;
/** Everything a test opened, closed after it. */
let toClose = [];

beforeAll(async () => {
  dir = await mkdtemp(join(tmpdir(), 'vod-folder-test-'));
  source = fileRangeSource(dir);
  await mkdir(join(dir, 'sub'));
  for (const name of NAMES) await copyFile(new URL(name, FIXTURES), join(dir, name));
  // Fixed mtimes, the same on every run.
  const time = new Date('2024-05-06T07:08:09.000Z');
  for (const name of NAMES) await utimes(join(dir, name), time, time);
});

afterEach(async () => {
  await Promise.all(toClose.map((close) => close()));
  toClose = [];
});

afterAll(async () => {
  await rm(dir, { recursive: true, force: true });
});

const versionFor = async (name, from = source) => (await from.stat(name)) ?? expect.fail(`${name} missing`);

async function open(name, from = source) {
  const media = await openMediaFile(from, name, await versionFor(name, from), { namespace: ['test'] });
  expect(media).toBeDefined();
  toClose.push(() => media.close());
  return media;
}

function mapper(options = {}) {
  const events = [];
  const folder = createFolderMapper({ source, onEvent: (event) => events.push(event), ...options });
  toClose.push(() => folder.close());
  return { folder, events };
}

const request = async (name, track, kind = 'subscribe') => ({
  path: addressOf(name, await versionFor(name)),
  track,
  kind,
});

const read = (definition, group, startObject = 0, endObject = undefined) =>
  definition.readObjects({ group, startObject, endObject, signal: new AbortController().signal });

const json = (object) => JSON.parse(decoder.decode(object.payload));

/** Mediabunny's own view of a file: every packet of a track, in decode order. */
async function packetsOf(name, kind) {
  const bytes = new Uint8Array(await readFile(join(dir, name)));
  const input = new Input({ source: new BufferSource(bytes), formats: ALL_FORMATS });
  const track = kind === 'video' ? await input.getPrimaryVideoTrack() : await input.getPrimaryAudioTrack();
  const packets = [];
  for await (const packet of new EncodedPacketSink(track).packets()) packets.push(packet);
  input.dispose();
  return packets;
}

const sum = (values) => values.reduce((total, value) => total + value, 0);

describe('addresses', () => {
  it('carries the version in the last field, truncating the mtime', () => {
    expect(addressOf('a/b/c.mp4', { mtimeMs: 1234.9, size: 5 })).toEqual(['a', 'b', 'c.mp4@m=1234-5']);
    expect(addressOf('c.mp4', { mtimeMs: 0, size: 0 })).toEqual(['c.mp4@m=0-0']);
  });

  it('round-trips through parseAddress', () => {
    const version = { mtimeMs: 1715000000123, size: 98765 };
    expect(parseAddress(addressOf('lib/a b/c@d.mp4', version))).toEqual({ relPath: 'lib/a b/c@d.mp4', version });
  });

  it('refuses what is not an address', () => {
    expect(parseAddress([])).toBeUndefined();
    expect(parseAddress(['a', 'c.mp4'])).toBeUndefined();
    expect(parseAddress(['c.mp4@m=12'])).toBeUndefined();
    expect(parseAddress(['c.mp4@m=x-5'])).toBeUndefined();
    expect(parseAddress(['@m=1-5'])).toBeUndefined();
    expect(parseAddress(['..', 'c.mp4@m=1-5'])).toBeUndefined();
    expect(parseAddress(['a', '.', 'c.mp4@m=1-5'])).toBeUndefined();
    expect(parseAddress(['a', '', 'c.mp4@m=1-5'])).toBeUndefined();
    expect(parseAddress(['a', '..@m=1-5'])).toBeUndefined();
    expect(parseAddress(['a\\b', 'c.mp4@m=1-5'])).toBeUndefined();
    // A field holding a slash could climb out of the store once the fields are joined into a path.
    expect(parseAddress(['../outside.mp4@m=1-5'])).toBeUndefined();
    expect(parseAddress(['//other-host', 'c.mp4@m=1-5'])).toBeUndefined();
  });

  it('refuses to address a path that cannot be served', () => {
    const version = { mtimeMs: 1, size: 1 };
    expect(() => addressOf('a/../c.mp4', version)).toThrow(RangeError);
    expect(() => addressOf('a//c.mp4', version)).toThrow(RangeError);
    expect(() => addressOf('./c.mp4', version)).toThrow(RangeError);
  });
});

describe.each(NAMES)('GOP map and group reads of %s', (name) => {
  it('finds three groups of keyframe-led frames that cover the track', async () => {
    const media = await open(name);
    const { groups, pts } = media.map.video;
    expect(groups).toHaveLength(GROUPS);
    expect(pts).toHaveLength(FRAMES);
    expect(sum(groups.map((group) => group.frames))).toBe(FRAMES);
    expect(groups.map((group) => group.firstFrame)).toEqual([0, 10, 20]);
    for (let i = 1; i < groups.length; i += 1) expect(groups[i].startUs).toBeGreaterThan(groups[i - 1].startUs);
    expect(media.summary.groups).toBe(GROUPS);
  });

  it('has B-frames: presentation order differs from decode order in a group', async () => {
    const { groups, pts } = (await open(name)).map.video;
    const reordered = groups.filter((group) => {
      const timestamps = Array.from(pts.subarray(group.firstFrame, group.firstFrame + group.frames));
      return timestamps.some((value, i) => i > 0 && value < timestamps[i - 1]);
    });
    expect(reordered.length).toBeGreaterThan(0);
  });

  it('reads every group as its keyframe then the rest, with LOC properties and Mediabunny’s bytes', async () => {
    const media = await open(name);
    const packets = await packetsOf(name, 'video');
    expect(packets).toHaveLength(FRAMES);
    let next = 0;
    for (const [group, entry] of media.map.video.groups.entries()) {
      const objects = await readMediaGroup(media, 'video', group);
      expect(objects).toHaveLength(entry.frames);
      expect(objects.map((object) => object.objectId)).toEqual(objects.map((_, i) => i));
      // The first frame in decode order is a keyframe: it alone carries the decoder config.
      expect(objects[0].properties).toHaveLength(3);
      for (const object of objects.slice(1)) expect(object.properties).toHaveLength(2);
      expect(packets[next].type).toBe('key');
      for (const object of objects) {
        const packet = packets[next++];
        expect(object.payload).toEqual(packet.data);
        expect(object.properties[0].value).toBe(packet.microsecondTimestamp + media.offsetUs);
      }
    }
    expect(next).toBe(FRAMES);
  });

  it('reads a range of objects within a group', async () => {
    const media = await open(name);
    const whole = await readMediaGroup(media, 'video', 1);
    const part = await readMediaGroup(media, 'video', 1, 3, 5);
    expect(part.map((object) => object.objectId)).toEqual([3, 4, 5]);
    expect(part.map((object) => object.payload)).toEqual(whole.slice(3, 6).map((object) => object.payload));
    expect(await readMediaGroup(media, 'video', 1, 50)).toEqual([]);
    expect(await readMediaGroup(media, 'video', 9)).toEqual([]);
  });
});

describe('audio', () => {
  it('maps Opus, shifting past the pre-skip so no timestamp is negative', async () => {
    const media = await open(OPUS);
    expect(media.audioLeftOut).toBeUndefined();
    expect(media.map.audio).toBeDefined();
    expect(media.offsetUs).toBeGreaterThan(0);
    expect(media.summary.offsetUs).toBe(media.offsetUs);
    expect(Math.min(...media.map.audio.pts)).toBeGreaterThanOrEqual(0);
    expect(Math.min(...media.map.video.pts)).toBeGreaterThanOrEqual(0);
    expect(media.summary.tracks.audio.starts).toHaveLength(GROUPS);
  });

  it('reads the Opus groups as Mediabunny’s packets, in order, shifted by the offset', async () => {
    const media = await open(OPUS);
    const packets = await packetsOf(OPUS, 'audio');
    const { groups } = media.map.audio;
    expect(sum(groups.map((group) => group.frames))).toBe(packets.length);
    let next = 0;
    for (const [group, entry] of groups.entries()) {
      const objects = await readMediaGroup(media, 'audio', group);
      expect(objects).toHaveLength(entry.frames);
      for (const object of objects) {
        const packet = packets[next++];
        expect(object.payload).toEqual(packet.data);
        expect(object.properties[0].value).toBe(packet.microsecondTimestamp + media.offsetUs);
      }
    }
    expect(next).toBe(packets.length);
  });

  it.each(AAC)('leaves AAC out of %s and says why', async (name) => {
    const media = await open(name);
    expect(media.map.audio).toBeUndefined();
    expect(media.audioSink).toBeUndefined();
    expect(media.audioLeftOut).toMatch(/mp4a/);
    expect(media.offsetUs).toBe(0);
    expect(media.summary.tracks.audio).toBeUndefined();
    expect(await readMediaGroup(media, 'audio', 0)).toEqual([]);
  });

  it.each(NAMES)('writes a catalog for %s that is not live and lists the index', async (name) => {
    const media = await open(name);
    const catalog = JSON.parse(decoder.decode(media.catalogBytes));
    const byName = Object.fromEntries(catalog.tracks.map((track) => [track.name, track]));
    expect(Object.keys(byName)).toEqual(name === OPUS ? ['video', 'audio', 'index'] : ['video', 'index']);
    expect(catalog.tracks.every((track) => track.isLive === false)).toBe(true);
    expect(byName.video.codec).toMatch(/^avc1/);
    if (name === OPUS) expect(byName.audio.codec).toBe('opus');
  });
});

describe('what a mapper refuses', () => {
  it('opens only the version the address names', async () => {
    const version = await versionFor('header-end.mp4');
    expect(await openMediaFile(source, 'header-end.mp4', { ...version, size: version.size + 1 })).toBeUndefined();
    expect(await openMediaFile(source, 'header-end.mp4', { ...version, mtimeMs: version.mtimeMs + 1 })).toBeUndefined();
    expect(await openMediaFile(source, 'nothing.mp4', version)).toBeUndefined();
    expect(await openMediaFile(source, '../x.mp4', version)).toBeUndefined();
  });

  it('resolves to null for a wrong version, a missing file, a non-address and an unmapped track', async () => {
    const { folder, events } = mapper();
    const version = await versionFor('header-end.mp4');
    const resolveNull = async (path, track) =>
      expect(await folder.resolve({ path, track, kind: 'subscribe' })).toBeNull();
    await resolveNull(addressOf('header-end.mp4', { ...version, size: version.size + 1 }), 'video');
    await resolveNull(addressOf('header-end.mp4', { ...version, mtimeMs: version.mtimeMs - 1 }), 'video');
    await resolveNull(addressOf('missing.mp4', version), 'video');
    await resolveNull(['header-end.mp4'], 'video');
    await resolveNull([], 'catalog');
    await resolveNull(addressOf('header-end.mp4', version), 'subtitles');
    await resolveNull(addressOf('header-end.mp4', version), 'audio');
    expect(events.filter((event) => event.event === 'not found')).toHaveLength(7);
    expect(await folder.resolve(await request('header-end.mp4', 'video'))).not.toBeNull();
  });

  it('serves audio for the Opus file', async () => {
    const { folder } = mapper();
    expect(await folder.resolve(await request(OPUS, 'audio'))).not.toBeNull();
  });

  it('fails the reads of a file that changed after it was opened', async () => {
    await copyFile(new URL('header-end.mp4', FIXTURES), join(dir, 'changing.mp4'));
    const { folder, events } = mapper();
    const definition = await folder.resolve(await request('changing.mp4', 'video'));
    expect(definition).not.toBeNull();
    expect(await read(definition, 1)).toHaveLength(10);
    const later = new Date(Date.now() + 60_000);
    await utimes(join(dir, 'changing.mp4'), later, later);
    await expect(read(definition, 1, 0)).rejects.toThrow(/moved or changed/);
    expect(events.some((event) => event.event === 'file evicted')).toBe(true);
    expect(folder.openFiles).toBe(0);
  });

  it('fails a group read when the file changes while the group is read (#421)', async () => {
    await copyFile(new URL('header-end.mp4', FIXTURES), join(dir, 'rewritten.mp4'));
    // A store whose file is rewritten in place just after the check before a group read passes: the read then runs on
    // a changed file, as when a rewrite lands between two of a group's reads.
    let rewrite = false;
    const rewriting = {
      ...source,
      async open(relPath) {
        const file = await source.open(relPath);
        return (
          file && {
            ...file,
            async check() {
              const unchanged = await file.check();
              if (rewrite) {
                rewrite = false;
                const later = new Date(Date.now() + 60_000);
                await utimes(join(dir, 'rewritten.mp4'), later, later);
              }
              return unchanged;
            },
          }
        );
      },
    };
    const events = [];
    const folder = createFolderMapper({ source: rewriting, onEvent: (event) => events.push(event) });
    toClose.push(() => folder.close());
    const definition = await folder.resolve(await request('rewritten.mp4', 'video'));
    rewrite = true;
    await expect(read(definition, 1)).rejects.toThrow(/moved or changed/);
    expect(rewrite).toBe(false);
    expect(events.filter((event) => event.event === 'group read')).toEqual([]);
    expect(events.some((event) => event.event === 'file evicted' && event.reason === 'moved or changed')).toBe(true);
  });

  it('refuses a new request for a kept file that changed since it was opened', async () => {
    await copyFile(new URL('header-end.mp4', FIXTURES), join(dir, 'kept.mp4'));
    const { folder, events } = mapper();
    const asked = await request('kept.mp4', 'video');
    expect(await folder.resolve(asked)).not.toBeNull();
    expect(folder.openFiles).toBe(1);
    const later = new Date(Date.now() + 60_000);
    await utimes(join(dir, 'kept.mp4'), later, later);
    // The old address, for another track: the file is still kept open, but no longer the version it names.
    expect(await folder.resolve({ ...asked, track: 'index' })).toBeNull();
    expect(events.at(-1)).toMatchObject({ event: 'not found', track: 'index' });
    expect(events.some((event) => event.event === 'file evicted' && event.reason === 'moved or changed')).toBe(true);
    expect(folder.openFiles).toBe(0);
  });

  it('drops only the open a failed check was made on, never a later open of the same address', async () => {
    // A store whose next checks answer as scripted (a transient failure, say), and whose reads wait while `held`.
    const scripted = [];
    let release;
    let held = false;
    const scriptedSource = {
      ...source,
      async open(relPath) {
        const file = await source.open(relPath);
        return (
          file && {
            ...file,
            check: async () => (scripted.length > 0 ? scripted.shift() : file.check()),
            read: async (start, end) => {
              if (held) await new Promise((resolve) => (release = resolve));
              return file.read(start, end);
            },
          }
        );
      },
    };
    const events = [];
    const folder = createFolderMapper({ source: scriptedSource, onEvent: (event) => events.push(event) });
    toClose.push(() => folder.close());
    const video = await folder.resolve(await request(OPUS, 'video'));
    // A group read holds the first open: its check before the read passes, then the read waits.
    scripted.push(true);
    held = true;
    const reading = read(video, 2);
    await vi.waitFor(() => expect(release).toBeDefined());
    held = false;
    // A check on another request fails once: the first open is dropped.
    scripted.push(false);
    expect(await folder.resolve(await request(OPUS, 'index'))).toBeNull();
    // The next request opens the file again, and its check passes.
    scripted.push(true);
    const catalog = await folder.resolve(await request(OPUS, 'catalog'));
    expect(catalog).not.toBeNull();
    expect(folder.openFiles).toBe(1);
    // The held read's check after the read fails: it fails that read, and drops nothing else.
    scripted.push(false);
    release();
    await expect(reading).rejects.toThrow(/moved or changed/);
    expect(folder.openFiles).toBe(1);
    expect(events.filter((event) => event.event === 'file evicted')).toHaveLength(1);
    expect(await read(catalog, 0)).toHaveLength(1);
  });

  it('fails the reads of a file that was removed after it was opened', async () => {
    await copyFile(new URL('header-end.mp4', FIXTURES), join(dir, 'removed.mp4'));
    const { folder } = mapper();
    const definition = await folder.resolve(await request('removed.mp4', 'video'));
    await rm(join(dir, 'removed.mp4'));
    await expect(read(definition, 0)).rejects.toThrow(/moved or changed/);
  });
});

describe('sharing and caching opened files', () => {
  it('opens a file once for requests that arrive together', async () => {
    const { folder, events } = mapper();
    const tracks = ['catalog', 'video', 'audio', 'index', 'video', 'index', 'catalog', 'audio', 'video', 'index'];
    const path = addressOf(OPUS, await versionFor(OPUS));
    const definitions = await Promise.all(tracks.map((track) => folder.resolve({ path, track, kind: 'subscribe' })));
    expect(definitions.every((definition) => definition !== null)).toBe(true);
    const opened = events.filter((event) => event.event === 'file opened');
    expect(opened).toHaveLength(1);
    expect(opened[0].file).toBe(path.join('/'));
    expect(opened[0].header.reads).toBeGreaterThan(0);
    expect(folder.openFiles).toBe(1);
  });

  it('keeps at most maxFiles open, evicting the least recently used', async () => {
    const { folder, events } = mapper({ maxFiles: 1 });
    const first = await request('header-start.mp4', 'video');
    const second = await request('header-end.mp4', 'video');
    expect(await folder.resolve(first)).not.toBeNull();
    expect(folder.openFiles).toBe(1);
    expect(await folder.resolve(second)).not.toBeNull();
    expect(folder.openFiles).toBe(1);
    expect(events.filter((event) => event.event === 'file evicted').map((event) => event.file)).toEqual([
      first.path.join('/'),
    ]);
    // The first file opens again on demand.
    expect(await folder.resolve(first)).not.toBeNull();
    expect(events.filter((event) => event.event === 'file opened')).toHaveLength(3);
  });

  it('close() resolves once every file is closed, after the group reads in flight end', async () => {
    // A store whose file handles close slowly, and whose reads wait until released once `slow` is set.
    const open = new Set();
    let hold;
    const held = new Promise((resolve) => {
      hold = resolve;
    });
    let slow = false;
    const slowSource = {
      ...source,
      async open(relPath) {
        const file = await source.open(relPath);
        if (!file) return undefined;
        open.add(relPath);
        return {
          ...file,
          read: async (start, end) => (slow ? held.then(() => file.read(start, end)) : file.read(start, end)),
          close: async () => {
            await new Promise((resolve) => setTimeout(resolve, 20));
            await file.close();
            open.delete(relPath);
          },
        };
      },
    };
    const folder = createFolderMapper({ source: slowSource });
    expect(await folder.resolve(await request('header-end.mp4', 'video'))).not.toBeNull();
    const reading = await folder.resolve(await request(OPUS, 'video'));
    expect([...open].sort()).toEqual(['header-end.mp4', OPUS].sort());
    slow = true;
    const read = reading.readObjects({ group: 2, startObject: 0, signal: new AbortController().signal });
    await new Promise((resolve) => setTimeout(resolve, 20));
    let closed = false;
    const closing = folder.close().then(() => {
      closed = true;
    });
    await new Promise((resolve) => setTimeout(resolve, 60));
    // The idle file is closed; the one a read holds stays open, and close() waits for it.
    expect([...open]).toEqual([OPUS]);
    expect(closed).toBe(false);
    hold();
    expect((await read).length).toBeGreaterThan(0);
    await closing;
    expect(open.size).toBe(0);
    expect(folder.openFiles).toBe(0);
  });

  it('does not close a file while a group is being read from it, however small the bound', async () => {
    // A store whose reads wait until released, so a group read is in flight while another file opens.
    let hold;
    const held = new Promise((resolve) => {
      hold = resolve;
    });
    let slow = false;
    const slowSource = {
      ...source,
      async open(relPath) {
        const file = await source.open(relPath);
        return (
          file && {
            ...file,
            read: async (start, end) => (slow ? held.then(() => file.read(start, end)) : file.read(start, end)),
          }
        );
      },
    };
    const events = [];
    const folder = createFolderMapper({ source: slowSource, maxFiles: 1, onEvent: (event) => events.push(event) });
    toClose.push(() => folder.close());
    const first = await folder.resolve(await request('header-end.mp4', 'video'));
    slow = true;
    const reading = read(first, 2);
    await new Promise((resolve) => setTimeout(resolve, 20));
    slow = false;
    expect(await folder.resolve(await request('header-start.mp4', 'video'))).not.toBeNull();
    hold();
    expect(await reading).toHaveLength(10);
  });

  it('reports each group read with its read and byte counts', async () => {
    const { folder, events } = mapper();
    const definition = await folder.resolve(await request('header-end.mp4', 'video'));
    await read(definition, 2);
    const groupRead = events.find((event) => event.event === 'group read');
    expect(groupRead).toMatchObject({ track: 'video', group: 2, objects: 10 });
    // A small file may be served wholly from reads already made.
    expect(groupRead.reads).toBeGreaterThanOrEqual(0);
    expect(groupRead.bytes).toBeGreaterThanOrEqual(0);
    expect(groupRead.ms).toBeGreaterThanOrEqual(0);
  });

  it('counts only its own store reads for a group read while another group of the file is read', async () => {
    // A store that holds its reads until two wait or 50 ms pass, so the two group reads overlap.
    let waiting = [];
    let gated = false;
    const releaseAll = () => {
      gated = false;
      for (const release of waiting) release();
      waiting = [];
    };
    const gatedSource = {
      ...source,
      async open(relPath) {
        const file = await source.open(relPath);
        return (
          file && {
            ...file,
            async read(start, end) {
              if (gated) {
                await new Promise((resolve) => {
                  waiting.push(resolve);
                  if (waiting.length === 2) releaseAll();
                  else setTimeout(releaseAll, 50);
                });
              }
              return file.read(start, end);
            },
          }
        );
      },
    };
    const events = [];
    const folder = createFolderMapper({ source: gatedSource, onEvent: (event) => events.push(event) });
    toClose.push(() => folder.close());
    // The file whose group reads go to the store (the others are small enough to be read whole with their header).
    const asked = await request(OPUS, 'video');
    const definition = await folder.resolve(asked);
    const media = await folder.media(asked.path);
    gated = true;
    const [first, last] = await Promise.all([read(definition, 0), read(definition, GROUPS - 1)]);
    expect(first.length + last.length).toBeGreaterThan(0);
    const groupReads = events.filter((event) => event.event === 'group read');
    expect(groupReads.map((event) => event.group).sort()).toEqual([0, GROUPS - 1]);
    // Each store read is counted once, by the group read that made it; one that also served the other group read (both
    // wait on Mediabunny's same read) is not counted again there.
    expect(sum(groupReads.map((event) => event.reads))).toBeGreaterThan(0);
    expect(sum(groupReads.map((event) => event.reads))).toBe(media.counters.reads - media.header.reads);
    expect(sum(groupReads.map((event) => event.bytes))).toBe(media.counters.bytes - media.header.bytes);
  });

  it('reads a group in a handful of store reads, not one per frame', async () => {
    const { folder, events } = mapper();
    const definition = await folder.resolve(await request(OPUS, 'video'));
    const media = await folder.media((await request(OPUS, 'video')).path);
    for (let group = 0; group < GROUPS; group += 1) await read(definition, group);
    const reads = sum(events.filter((event) => event.event === 'group read').map((event) => event.reads));
    // Three group reads of 30 frames between them, through read-ahead windows of an average group's span.
    expect(reads).toBeGreaterThan(0);
    expect(reads).toBeLessThan(10);
    expect(media.header.reads).toBeLessThan(15);
  });
});

describe.each(NAMES)('the tracks %s serves', (name) => {
  it('serves the catalog as one object in one group', async () => {
    const { folder } = mapper();
    const definition = await folder.resolve(await request(name, 'catalog'));
    expect(definition.largestObject).toEqual({ group: 0, object: 0 });
    const [object] = await read(definition, 0);
    const media = await folder.media((await request(name, 'catalog')).path);
    expect(object.payload).toEqual(media.catalogBytes);
    expect(await read(definition, 1)).toEqual([]);
  });

  it('serves video groups with the last group as Largest Object', async () => {
    const { folder } = mapper();
    const definition = await folder.resolve(await request(name, 'video'));
    const media = await folder.media((await request(name, 'video')).path);
    const lastFrames = media.map.video.groups.at(-1).frames;
    expect(definition.largestObject).toEqual({ group: GROUPS - 1, object: lastFrames - 1 });
    expect(definition.trackProperties).toBeDefined();
    const objects = await read(definition, GROUPS - 1);
    expect(objects).toHaveLength(lastFrames);
    expect(await read(definition, 1, 2, 3)).toHaveLength(2);
  });

  it('serves the index: a summary, then per-group timestamps', async () => {
    const { folder } = mapper();
    const definition = await folder.resolve(await request(name, 'index'));
    const media = await folder.media((await request(name, 'index')).path);
    expect(definition.largestObject).toEqual({ group: GROUPS, object: name === OPUS ? 1 : 0 });

    const [summaryObject, ...rest] = await read(definition, 0);
    expect(rest).toEqual([]);
    const summary = json(summaryObject);
    expect(summary.format).toBe(INDEX_FORMAT);
    expect(summary.groups).toBe(GROUPS);
    const { video } = summary.tracks;
    for (const column of ['starts', 'durations', 'frames', 'bytes']) expect(video[column]).toHaveLength(GROUPS);
    expect(sum(video.frames)).toBe(FRAMES);
    expect(Object.keys(summary.tracks)).toEqual(name === OPUS ? ['video', 'audio'] : ['video']);
    expect(summary.durationUs).toBeGreaterThan(2_900_000);

    for (let i = 0; i < GROUPS; i += 1) {
      const objects = await read(definition, 1 + i);
      expect(objects).toHaveLength(name === OPUS ? 2 : 1);
      const { firstFrame, frames } = media.map.video.groups[i];
      expect(json(objects[0])).toEqual({
        track: 'video',
        group: i,
        pts: Array.from(media.map.video.pts.subarray(firstFrame, firstFrame + frames)),
      });
      if (name === OPUS) {
        const entry = media.map.audio.groups[i];
        expect(json(objects[1])).toEqual({
          track: 'audio',
          group: i,
          pts: Array.from(media.map.audio.pts.subarray(entry.firstFrame, entry.firstFrame + entry.frames)),
        });
      }
    }
    // A reader's object range applies within the group.
    expect(await read(definition, 1, 1)).toHaveLength(name === OPUS ? 1 : 0);
  });
});

/** Cases for a summary of three one-second groups starting at 1 s: `[label, fromUs, toUs, expected]`. */
const rangeCases = () => {
  const at = (offset) => 1_000_000 + offset;
  return [
    ['inside group 1', at(1_200_000), at(1_800_000), { first: 1, last: 1 }],
    ['spanning groups 0 to 2', at(100_000), at(2_900_000), { first: 0, last: 2 }],
    ['ending exactly at group 2’s start', at(1_100_000), at(2_000_000), { first: 1, last: 1 }],
    ['ending just after group 2’s start', at(1_100_000), at(2_000_001), { first: 1, last: 2 }],
    ['starting exactly at group 1’s start', at(1_000_000), at(1_500_000), { first: 1, last: 1 }],
    ['starting before the first start', at(-5_000_000), at(500_000), { first: 0, last: 0 }],
    ['ending past the end', at(2_500_000), at(99_000_000), { first: 2, last: 2 }],
    ['starting past the end', at(9_000_000), at(10_000_000), undefined],
    ['starting exactly at the end', at(3_000_000), at(4_000_000), undefined],
    ['empty', at(1_500_000), at(1_500_000), undefined],
    ['inverted', at(2_500_000), at(1_500_000), undefined],
    ['wholly before the first start', at(-5_000_000), at(-4_000_000), undefined],
  ];
};

describe('time range to groups', () => {
  it.each(NAMES)('maps ranges on the index summary of %s', async (name) => {
    const media = await open(name);
    const summary = JSON.parse(JSON.stringify(media.summary));
    const { starts, durations } = summary.tracks.video;
    // The groups are about a second each.
    for (const duration of durations) expect(duration).toBeGreaterThan(900_000);
    const start = (i) => starts[i];
    const end = starts[2] + durations[2];
    expect(groupsForRange(summary, start(1) + 200_000, start(1) + 800_000)).toEqual({ first: 1, last: 1 });
    expect(groupsForRange(summary, start(0) + 1, end - 1)).toEqual({ first: 0, last: 2 });
    expect(groupsForRange(summary, start(0), end)).toEqual({ first: 0, last: 2 });
    expect(groupsForRange(summary, start(1) + 1, start(2))).toEqual({ first: 1, last: 1 });
    expect(groupsForRange(summary, start(1), start(2) + 1)).toEqual({ first: 1, last: 2 });
    expect(groupsForRange(summary, start(0) - 5_000_000, start(0) + 1)).toEqual({ first: 0, last: 0 });
    expect(groupsForRange(summary, end, end + 1_000_000)).toBeUndefined();
    expect(groupsForRange(summary, end + 5_000_000, end + 6_000_000)).toBeUndefined();
    expect(groupsForRange(summary, start(1), start(1))).toBeUndefined();
    expect(groupsForRange(summary, start(2), start(1))).toBeUndefined();
  });

  it('maps ranges on a hand-built summary', () => {
    const summary = {
      tracks: {
        video: { starts: [1_000_000, 2_000_000, 3_000_000], durations: [1_000_000, 1_000_000, 1_000_000] },
        audio: { starts: [0, 2_000_000, 2_500_000], durations: [2_000_000, 500_000, 500_000] },
      },
    };
    for (const [label, from, to, expected] of rangeCases()) {
      expect(groupsForRange(summary, from, to), label).toEqual(expected);
    }
    // Audio: the same rule on that track's own columns.
    expect(groupsForRange(summary, 2_100_000, 2_200_000, 'audio')).toEqual({ first: 1, last: 1 });
    expect(groupsForRange(summary, 3_100_000, 3_200_000, 'audio')).toBeUndefined();
    expect(groupsForRange({ tracks: { video: { starts: [], durations: [] } } }, 0, 1)).toBeUndefined();
  });
});

describe('time range to groups with an audio group that has no frames', () => {
  // An audio group with no frames keeps its video group's start and a duration of 0, so the starts stay sorted.
  it('maps ranges on an audio summary whose last group is empty', () => {
    const summary = {
      tracks: {
        video: { starts: [0, 1_000_000, 2_000_000], durations: [1_000_000, 1_000_000, 1_000_000] },
        audio: { starts: [0, 1_000_000, 2_000_000], durations: [1_000_000, 1_000_000, 0] },
      },
    };
    expect(groupsForRange(summary, 100_000, 200_000, 'audio')).toEqual({ first: 0, last: 0 });
    expect(groupsForRange(summary, 1_100_000, 1_200_000, 'audio')).toEqual({ first: 1, last: 1 });
    expect(groupsForRange(summary, 2_100_000, 2_200_000, 'audio')).toBeUndefined();
  });
});

describe('the file range source', () => {
  it('stats whole milliseconds and stays inside its folder', async () => {
    const info = await stat(join(dir, OPUS));
    expect(await source.stat(OPUS)).toEqual(versionOf(info));
    expect(await source.stat('../x')).toBeUndefined();
    expect(await source.stat('sub')).toBeUndefined();
    expect(await source.stat('nothing.mp4')).toBeUndefined();
  });

  it('does not follow a symbolic link out of its folder', async () => {
    const outside = await mkdtemp(join(tmpdir(), 'vod-folder-outside-'));
    try {
      await copyFile(join(dir, OPUS), join(outside, 'secret.mp4'));
      await symlink(join(outside, 'secret.mp4'), join(dir, 'link.mp4'));
      expect(await source.stat('link.mp4')).toBeUndefined();
      expect(await source.open('link.mp4')).toBeUndefined();
    } finally {
      await rm(join(dir, 'link.mp4'), { force: true });
      await rm(outside, { recursive: true, force: true });
    }
  });
});
