/**
 * The `vod-folder` example's folder mapper over four tiny real MP4s (see tests/fixtures/README.md): addresses, the GOP
 * map, group reads against Mediabunny's own packets, the catalog and index tracks, version checks, the open-file cache,
 * and the file range source. Everything is real; the files are copied to a temp folder so their mtimes are ours.
 */
import { copyFile, mkdir, mkdtemp, readFile, rm, stat, symlink, utimes } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { LOC_AUDIO_CONFIG, LOC_VIDEO_CONFIG, parseMsfCatalog } from '@caprid/moq-media';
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
  videoOrientation,
} from '../examples/vod-folder/mapper.js';
import { fileRangeSource, versionOf } from '../examples/vod-folder/range-source.js';

const FIXTURES = new URL('./fixtures/vod-folder/', import.meta.url);
const HEVC_FIXTURES = new URL('./fixtures/hevc/', import.meta.url);
const NAMES = ['header-start.mp4', 'header-end.mp4', 'frag-mfra.mp4', 'frag-nomfra.mp4'];
const OPUS = 'header-start.mp4';
const AAC = NAMES.filter((name) => name !== OPUS);
/** AVC with AC-3 audio, a codec the mapper does not map: copied on its own, so the cases over NAMES stay as they are. */
const AC3 = 'ac3-audio.mp4';
/** The HEVC files, copied under `hevc/`: relative path, codec string the catalog should carry, and luma bit depth. */
const HEVC = [
  { name: 'main-hvc1.mp4', codec: 'hvc1.1.6.L30.90' },
  { name: 'main10-hlg-hev1.mp4', codec: 'hev1.2.4.L30.90' },
  { name: 'main10-hlg-hvc1.mp4', codec: 'hvc1.2.4.L30.90' },
  { name: 'main10-hlg-dv84.mp4', codec: 'hvc1.2.4.L30.90' },
].map((entry) => ({ ...entry, path: `hevc/${entry.name}` }));
/** AAC-LC at 48 kHz: the vod-folder fixtures' tone is mono, the HEVC fixtures' is stereo. */
const MONO_ASC = new Uint8Array(Buffer.from('118856e500', 'hex'));
const STEREO_ASC = new Uint8Array(Buffer.from('119056e500', 'hex'));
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
  await mkdir(join(dir, 'hevc'));
  for (const name of [...NAMES, AC3]) await copyFile(new URL(name, FIXTURES), join(dir, name));
  for (const { name, path } of HEVC) await copyFile(new URL(name, HEVC_FIXTURES), join(dir, path));
  // Fixed mtimes, the same on every run.
  const time = new Date('2024-05-06T07:08:09.000Z');
  for (const name of [...NAMES, AC3, ...HEVC.map(({ path }) => path)]) await utimes(join(dir, name), time, time);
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

/** The value of the LOC property of `type` on an object, or undefined. */
const property = (object, type) => object.properties.find((entry) => entry.type === type)?.value;

/** The catalog of an opened file, as a player reads it. */
const parsedCatalog = (media) => parseMsfCatalog(media.catalogBytes, { catalogNamespace: ['test'] });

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

  it('reads the Opus groups with the OpusHead on the first object of each group only', async () => {
    const media = await open(OPUS);
    const description = media.audioInitData;
    expect(Buffer.from(description).subarray(0, 8).toString()).toBe('OpusHead');
    for (const group of media.map.audio.groups.keys()) {
      const objects = await readMediaGroup(media, 'audio', group);
      expect(property(objects[0], LOC_AUDIO_CONFIG)).toEqual(description);
      for (const object of objects.slice(1)) expect(property(object, LOC_AUDIO_CONFIG)).toBeUndefined();
      expect(objects.map((object) => property(object, LOC_VIDEO_CONFIG))).toEqual(objects.map(() => undefined));
    }
  });

  it.each(AAC)('serves the AAC of %s: mapped, not left out', async (name) => {
    const media = await open(name);
    expect(media.audioLeftOut).toBeUndefined();
    expect(media.map.audio).toBeDefined();
    expect(media.audioSink).toBeDefined();
    expect(media.audioInitData).toEqual(MONO_ASC);
    // The encoder delay puts the first AAC frame before the first video frame; one offset shifts both tracks.
    const earliest = Math.min(
      ...(await packetsOf(name, 'audio')).map((packet) => packet.microsecondTimestamp),
      ...(await packetsOf(name, 'video')).map((packet) => packet.microsecondTimestamp),
    );
    expect(media.offsetUs).toBe(earliest < 0 ? -earliest : 0);
    expect(Math.min(...media.map.audio.pts)).toBeGreaterThanOrEqual(0);
    expect(Math.min(...media.map.video.pts)).toBeGreaterThanOrEqual(0);
    expect(media.summary.tracks.audio.starts).toHaveLength(GROUPS);
    expect(media.summary.tracks.audio.frames.every((frames) => frames > 0)).toBe(true);
    const catalog = JSON.parse(decoder.decode(media.catalogBytes));
    const audio = catalog.tracks.find((track) => track.name === 'audio');
    expect(audio).toMatchObject({ role: 'audio', codec: 'mp4a.40.2', samplerate: 48000, channelConfig: '1' });
  });

  it.each(AAC)('reads the AAC groups of %s as Mediabunny’s packets, with the config on object 0', async (name) => {
    const media = await open(name);
    const packets = await packetsOf(name, 'audio');
    const { groups } = media.map.audio;
    expect(sum(groups.map((group) => group.frames))).toBe(packets.length);
    let next = 0;
    for (const [group, entry] of groups.entries()) {
      const objects = await readMediaGroup(media, 'audio', group);
      expect(objects).toHaveLength(entry.frames);
      expect(objects.map((object) => object.objectId)).toEqual(objects.map((_, i) => i));
      // Only the first object of each group carries the AudioSpecificConfig.
      expect(property(objects[0], LOC_AUDIO_CONFIG)).toEqual(MONO_ASC);
      expect(objects[0].properties).toHaveLength(3);
      for (const object of objects.slice(1)) {
        expect(property(object, LOC_AUDIO_CONFIG)).toBeUndefined();
        expect(object.properties).toHaveLength(2);
      }
      for (const object of objects) {
        const packet = packets[next++];
        expect(object.payload).toEqual(packet.data);
        expect(object.properties[0].value).toBe(packet.microsecondTimestamp + media.offsetUs);
      }
    }
    expect(next).toBe(packets.length);
  });

  it('leaves AC-3 out of the file and says why', async () => {
    const media = await open(AC3);
    expect(media.map.audio).toBeUndefined();
    expect(media.audioSink).toBeUndefined();
    expect(media.audioInitData).toBeUndefined();
    expect(media.audioLeftOut).toMatch(/ac-3/);
    expect(media.offsetUs).toBe(0);
    expect(media.summary.tracks.audio).toBeUndefined();
    expect(await readMediaGroup(media, 'audio', 0)).toEqual([]);
    // The video is served as before.
    expect(media.map.video.groups).toHaveLength(GROUPS);
    expect((await readMediaGroup(media, 'video', 0)).length).toBe(media.map.video.groups[0].frames);
    const catalog = JSON.parse(decoder.decode(media.catalogBytes));
    expect(catalog.tracks.map((track) => track.name)).toEqual(['video', 'index']);
    expect(catalog.tracks.every((track) => track.isLive === false)).toBe(true);
    expect(catalog.tracks[0].codec).toMatch(/^avc1/);
  });

  it('resolves the audio track of the AC-3 file to null, and serves its other tracks', async () => {
    const { folder, events } = mapper();
    expect(await folder.resolve(await request(AC3, 'audio'))).toBeNull();
    expect(events.filter((event) => event.event === 'not found')).toHaveLength(1);
    expect(events.find((event) => event.event === 'file opened')?.audioLeftOut).toMatch(/ac-3/);
    for (const track of ['catalog', 'video', 'index']) {
      expect(await folder.resolve(await request(AC3, track)), track).not.toBeNull();
    }
    const index = await folder.resolve(await request(AC3, 'index'));
    expect(index.largestObject).toEqual({ group: GROUPS, object: 0 });
    expect(await read(index, 1)).toHaveLength(1);
  });

  it.each(NAMES)('writes a catalog for %s that is not live and lists the audio and the index', async (name) => {
    const media = await open(name);
    const catalog = JSON.parse(decoder.decode(media.catalogBytes));
    const byName = Object.fromEntries(catalog.tracks.map((track) => [track.name, track]));
    expect(Object.keys(byName)).toEqual(['video', 'audio', 'index']);
    expect(catalog.tracks.every((track) => track.isLive === false)).toBe(true);
    expect(byName.video.codec).toMatch(/^avc1/);
    expect(byName.video).toMatchObject({ width: 64, height: 64, framerate: 10 });
    expect(byName.audio.codec).toBe(name === OPUS ? 'opus' : 'mp4a.40.2');
    expect(byName.audio.samplerate).toBe(48000);
    expect(byName.audio.channelConfig).toBe('1');
    expect(byName.index.role).toBe('metadata');
    // The init data round-trips through the catalog's initDataList.
    const parsed = Object.fromEntries(parsedCatalog(media).tracks.map((track) => [track.name, track]));
    expect(parsed.video.initData).toEqual(media.videoInitData);
    expect(parsed.audio.initData).toEqual(media.audioInitData);
    if (name !== OPUS) expect(parsed.audio.initData).toEqual(MONO_ASC);
    expect(parsed.video.framerate).toBe(10);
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
    // AC-3 audio is a codec the mapper leaves out, so its audio track is one that does not exist.
    const ac3Version = await versionFor(AC3);
    const resolveNull = async (path, track) =>
      expect(await folder.resolve({ path, track, kind: 'subscribe' })).toBeNull();
    await resolveNull(addressOf('header-end.mp4', { ...version, size: version.size + 1 }), 'video');
    await resolveNull(addressOf('header-end.mp4', { ...version, mtimeMs: version.mtimeMs - 1 }), 'video');
    await resolveNull(addressOf('missing.mp4', version), 'video');
    await resolveNull(['header-end.mp4'], 'video');
    await resolveNull([], 'catalog');
    await resolveNull(addressOf('header-end.mp4', version), 'subtitles');
    await resolveNull(addressOf(AC3, ac3Version), 'audio');
    expect(events.filter((event) => event.event === 'not found')).toHaveLength(7);
    expect(await folder.resolve(await request('header-end.mp4', 'video'))).not.toBeNull();
  });

  it.each(NAMES)('serves audio for %s', async (name) => {
    const { folder } = mapper();
    expect(await folder.resolve(await request(name, 'audio'))).not.toBeNull();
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

  it('serves audio groups with the last group as Largest Object and the config on each first object', async () => {
    const { folder } = mapper();
    const definition = await folder.resolve(await request(name, 'audio'));
    const media = await folder.media((await request(name, 'audio')).path);
    const lastFrames = media.map.audio.groups.at(-1).frames;
    expect(definition.largestObject).toEqual({ group: GROUPS - 1, object: lastFrames - 1 });
    expect(definition.trackProperties).toBeDefined();
    for (let group = 0; group < GROUPS; group += 1) {
      const objects = await read(definition, group);
      expect(objects).toHaveLength(media.map.audio.groups[group].frames);
      expect(property(objects[0], LOC_AUDIO_CONFIG)).toEqual(media.audioInitData);
      expect(objects.slice(1).some((object) => property(object, LOC_AUDIO_CONFIG) !== undefined)).toBe(false);
    }
    // A range that starts after object 0 carries no config.
    const later = await read(definition, 1, 2, 3);
    expect(later.map((object) => object.objectId)).toEqual([2, 3]);
    expect(later.every((object) => property(object, LOC_AUDIO_CONFIG) === undefined)).toBe(true);
  });

  it('serves the index: a summary, then per-group timestamps', async () => {
    const { folder } = mapper();
    const definition = await folder.resolve(await request(name, 'index'));
    const media = await folder.media((await request(name, 'index')).path);
    expect(definition.largestObject).toEqual({ group: GROUPS, object: 1 });

    const [summaryObject, ...rest] = await read(definition, 0);
    expect(rest).toEqual([]);
    const summary = json(summaryObject);
    expect(summary.format).toBe(INDEX_FORMAT);
    expect(summary.groups).toBe(GROUPS);
    const { video } = summary.tracks;
    for (const column of ['starts', 'durations', 'frames', 'bytes']) expect(video[column]).toHaveLength(GROUPS);
    expect(sum(video.frames)).toBe(FRAMES);
    expect(Object.keys(summary.tracks)).toEqual(['video', 'audio']);
    expect(sum(summary.tracks.audio.frames)).toBe(media.map.audio.pts.length);
    expect(summary.durationUs).toBeGreaterThan(2_900_000);

    for (let i = 0; i < GROUPS; i += 1) {
      const objects = await read(definition, 1 + i);
      expect(objects).toHaveLength(2);
      const { firstFrame, frames } = media.map.video.groups[i];
      expect(json(objects[0])).toEqual({
        track: 'video',
        group: i,
        pts: Array.from(media.map.video.pts.subarray(firstFrame, firstFrame + frames)),
      });
      const entry = media.map.audio.groups[i];
      expect(json(objects[1])).toEqual({
        track: 'audio',
        group: i,
        pts: Array.from(media.map.audio.pts.subarray(entry.firstFrame, entry.firstFrame + entry.frames)),
      });
    }
    // A reader's object range applies within the group.
    expect(await read(definition, 1, 1)).toHaveLength(1);
    expect(await read(definition, 1, 2)).toEqual([]);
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

/** The payload of the first `hvcC` box in an MP4's bytes, read straight from the file. */
async function hvccOfFile(name) {
  const bytes = await readFile(join(dir, name));
  const at = bytes.indexOf('hvcC');
  expect(at).toBeGreaterThanOrEqual(4);
  const size = bytes.readUInt32BE(at - 4);
  return new Uint8Array(bytes.subarray(at + 4, at - 4 + size));
}

describe.each(HEVC)('HEVC file $name', ({ path, codec }) => {
  it('lists HEVC video and AAC audio in a catalog that is not live', async () => {
    const media = await open(path);
    expect(media.audioLeftOut).toBeUndefined();
    const { tracks } = parsedCatalog(media);
    expect(tracks.map((track) => track.name)).toEqual(['video', 'audio', 'index']);
    expect(tracks.every((track) => track.isLive === false)).toBe(true);
    const [video, audio] = tracks;
    expect(video).toMatchObject({ role: 'video', codec, width: 64, height: 64, framerate: 10 });
    expect(video.initData).toEqual(await hvccOfFile(path));
    expect(video.initData).toEqual(media.videoInitData);
    expect(audio).toMatchObject({ role: 'audio', codec: 'mp4a.40.2', samplerate: 48000, channelConfig: '2' });
    expect(audio.initData).toEqual(STEREO_ASC);
    // msf-01 has no field for bit depth or colour: the catalog says neither.
    const text = decoder.decode(media.catalogBytes);
    expect(text).not.toContain('bitDepth');
    expect(text).not.toContain('colorSpace');
    expect(JSON.parse(text).tracks.every((track) => track.isLive === false)).toBe(true);
  });

  it('finds three keyframe-led groups with B-frame reordering', async () => {
    const media = await open(path);
    const { groups, pts } = media.map.video;
    expect(groups).toHaveLength(GROUPS);
    expect(groups.map((group) => group.frames)).toEqual([10, 10, 10]);
    // The AAC encoder delay (1024 samples at 48 kHz) puts the first audio frame at -21333 µs: every track shifts by it.
    expect(media.offsetUs).toBe(21333);
    expect(media.summary.offsetUs).toBe(21333);
    expect(Array.from(pts.subarray(0, 10), (value) => value - media.offsetUs)).toEqual([
      0, 300000, 200000, 100000, 600000, 500000, 400000, 900000, 800000, 700000,
    ]);
    expect(Math.min(...media.map.audio.pts)).toBe(0);
  });

  it('reads every video group as Mediabunny’s packets, with the hvcC on each keyframe', async () => {
    const media = await open(path);
    const hvcc = await hvccOfFile(path);
    const packets = await packetsOf(path, 'video');
    expect(packets).toHaveLength(FRAMES);
    let next = 0;
    for (const [group, entry] of media.map.video.groups.entries()) {
      const objects = await readMediaGroup(media, 'video', group);
      expect(objects).toHaveLength(entry.frames);
      expect(objects.map((object) => object.objectId)).toEqual(objects.map((_, i) => i));
      expect(packets[next].type).toBe('key');
      expect(property(objects[0], LOC_VIDEO_CONFIG)).toEqual(hvcc);
      for (const object of objects.slice(1)) expect(property(object, LOC_VIDEO_CONFIG)).toBeUndefined();
      for (const object of objects) {
        const packet = packets[next++];
        expect(object.payload).toEqual(packet.data);
        expect(object.properties[0].value).toBe(packet.microsecondTimestamp + media.offsetUs);
      }
    }
    expect(next).toBe(FRAMES);
  });

  it('reads every audio group as Mediabunny’s packets, with the AudioSpecificConfig on object 0', async () => {
    const media = await open(path);
    const packets = await packetsOf(path, 'audio');
    const { groups } = media.map.audio;
    expect(groups).toHaveLength(GROUPS);
    expect(sum(groups.map((group) => group.frames))).toBe(packets.length);
    let next = 0;
    for (const [group, entry] of groups.entries()) {
      const objects = await readMediaGroup(media, 'audio', group);
      expect(objects).toHaveLength(entry.frames);
      expect(property(objects[0], LOC_AUDIO_CONFIG)).toEqual(STEREO_ASC);
      for (const object of objects.slice(1)) expect(property(object, LOC_AUDIO_CONFIG)).toBeUndefined();
      for (const object of objects) {
        const packet = packets[next++];
        expect(object.payload).toEqual(packet.data);
        expect(object.properties[0].value).toBe(packet.microsecondTimestamp + media.offsetUs);
      }
    }
    expect(next).toBe(packets.length);
  });

  it('serves the same groups through the mapper’s resolve', async () => {
    const { folder } = mapper();
    const media = await folder.media((await request(path, 'video')).path);
    for (const track of ['video', 'audio']) {
      const definition = await folder.resolve(await request(path, track));
      expect(definition).not.toBeNull();
      expect(definition.largestObject).toEqual({
        group: GROUPS - 1,
        object: media.map[track].groups.at(-1).frames - 1,
      });
      for (let group = 0; group < GROUPS; group += 1) {
        const served = await read(definition, group);
        const direct = await readMediaGroup(media, track, group);
        expect(served.map((object) => object.payload)).toEqual(direct.map((object) => object.payload));
        expect(served.map((object) => object.properties)).toEqual(direct.map((object) => object.properties));
      }
    }
  });

  it('serves an index whose timestamps are the packets’, in decode order', async () => {
    const { folder } = mapper();
    const definition = await folder.resolve(await request(path, 'index'));
    const media = await folder.media((await request(path, 'index')).path);
    expect(definition.largestObject).toEqual({ group: GROUPS, object: 1 });
    const [summaryObject] = await read(definition, 0);
    const summary = json(summaryObject);
    expect(summary.format).toBe(INDEX_FORMAT);
    expect(summary.format).toBe('caprid-vod-index/1');
    expect(summary.groups).toBe(GROUPS);
    expect(Object.keys(summary.tracks)).toEqual(['video', 'audio']);
    expect(summary.tracks.video.frames).toEqual([10, 10, 10]);
    expect(summary.tracks.audio.starts).toHaveLength(GROUPS);
    expect(summary.durationUs).toBeGreaterThan(2_900_000);
    const video = await packetsOf(path, 'video');
    const audio = await packetsOf(path, 'audio');
    let nextVideo = 0;
    let nextAudio = 0;
    for (let group = 0; group < GROUPS; group += 1) {
      const [videoObject, audioObject] = await read(definition, 1 + group);
      const videoIndex = json(videoObject);
      expect(videoIndex).toMatchObject({ track: 'video', group });
      expect(videoIndex.pts).toEqual(
        video.slice(nextVideo, nextVideo + 10).map((packet) => packet.microsecondTimestamp + media.offsetUs),
      );
      nextVideo += 10;
      // B-frames: the first group's timestamps are not ascending.
      if (group === 0) {
        expect(videoIndex.pts.map((value) => value - media.offsetUs)).toEqual([
          0, 300000, 200000, 100000, 600000, 500000, 400000, 900000, 800000, 700000,
        ]);
      }
      const audioIndex = json(audioObject);
      expect(audioIndex).toMatchObject({ track: 'audio', group });
      expect(audioIndex.pts).toEqual(
        audio
          .slice(nextAudio, nextAudio + audioIndex.pts.length)
          .map((packet) => packet.microsecondTimestamp + media.offsetUs),
      );
      nextAudio += audioIndex.pts.length;
    }
    expect(nextVideo).toBe(FRAMES);
    expect(nextAudio).toBe(audio.length);
  });
});

describe('HEVC with Dolby Vision metadata', () => {
  it('serves the same catalog, index and group bytes as the file without it', async () => {
    const plain = await open('hevc/main10-hlg-hvc1.mp4');
    const dv = await open('hevc/main10-hlg-dv84.mp4');
    expect(decoder.decode(dv.catalogBytes)).toBe(decoder.decode(plain.catalogBytes));
    expect(parsedCatalog(dv)).toEqual(parsedCatalog(plain));
    expect(decoder.decode(dv.summaryBytes)).toBe(decoder.decode(plain.summaryBytes));
    for (const track of ['video', 'audio']) {
      for (let group = 0; group < GROUPS; group += 1) {
        const fromDv = await readMediaGroup(dv, track, group);
        const fromPlain = await readMediaGroup(plain, track, group);
        expect(fromDv).toEqual(fromPlain);
      }
    }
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

describe('orientation', () => {
  const ORIENTATION = 'orientation';
  /** Files with the same stream, with and without a display matrix; the catalog's rotation and flip come from it. */
  const UPRIGHT = `${ORIENTATION}/upright.mp4`;
  const TURNED = [
    ['rotate-90.mp4', 90, false],
    ['rotate-180.mp4', 180, false],
    ['rotate-270.mp4', 270, false],
    ['mirror.mp4', 0, true],
    ['mirror-rotate-90.mp4', 90, true],
  ].map(([file, rotation, flip]) => [`${ORIENTATION}/${file}`, rotation, flip]);
  const REFUSED = `${ORIENTATION}/rotate-45.mp4`;
  const FIXTURE_FILES = [UPRIGHT, REFUSED, ...TURNED.map(([name]) => name)];

  beforeAll(async () => {
    await mkdir(join(dir, ORIENTATION));
    const time = new Date('2024-05-06T07:08:09.000Z');
    const orientationFixtures = new URL(`${ORIENTATION}/`, FIXTURES);
    for (const name of FIXTURE_FILES) {
      await copyFile(new URL(name.slice(ORIENTATION.length + 1), orientationFixtures), join(dir, name));
      await utimes(join(dir, name), time, time);
    }
  });

  const catalogOf = (media) => JSON.parse(decoder.decode(media.catalogBytes));
  const videoOf = (catalog) => catalog.tracks.find((track) => track.name === 'video');
  const parsedVideo = (media) =>
    parseMsfCatalog(media.catalogBytes, { catalogNamespace: ['test'] }).tracks.find((track) => track.name === 'video');

  it('has no rotation or flip in the catalog of an upright file', async () => {
    const video = videoOf(catalogOf(await open(UPRIGHT)));
    expect(video).toBeDefined();
    expect(video.codec).toMatch(/^avc1/);
    expect(video.width).toBe(64);
    expect(video.height).toBe(36);
    expect('rotation' in video).toBe(false);
    expect('flip' in video).toBe(false);
  });

  it.each(NAMES)('has no rotation or flip in the catalog of %s', async (name) => {
    const video = videoOf(catalogOf(await open(name)));
    expect('rotation' in video).toBe(false);
    expect('flip' in video).toBe(false);
  });

  it.each(TURNED)(
    'says %s is turned by %i degrees, mirrored: %s, and changes nothing else',
    async (name, rotation, flip) => {
      const upright = catalogOf(await open(UPRIGHT));
      const catalog = catalogOf(await open(name));
      const video = videoOf(catalog);
      if (rotation === 0) expect('rotation' in video).toBe(false);
      else expect(video.rotation).toBe(rotation);
      if (flip) expect(video.flip).toBe(true);
      else expect('flip' in video).toBe(false);
      // The coded size stays: the catalog never swaps width and height.
      expect(video.width).toBe(64);
      expect(video.height).toBe(36);
      delete video.rotation;
      delete video.flip;
      expect(video).toEqual(videoOf(upright));
      expect(catalog).toEqual(upright);
    },
  );

  it.each(TURNED)('round-trips the orientation of %s through the catalog reader', async (name, rotation, flip) => {
    const parsed = parsedVideo(await open(name));
    expect(parsed).toBeDefined();
    expect(parsed.rotation).toBe(rotation === 0 ? undefined : rotation);
    expect(parsed.flip).toBe(flip ? true : undefined);
    expect(parsed.width).toBe(64);
    expect(parsed.height).toBe(36);
  });

  it('reads no rotation or flip back from an upright file', async () => {
    const parsed = parsedVideo(await open(UPRIGHT));
    expect(parsed.rotation).toBeUndefined();
    expect(parsed.flip).toBeUndefined();
    expect(parsed.width).toBe(64);
    expect(parsed.height).toBe(36);
  });

  it.each(TURNED)('reads the groups of %s as it reads the upright stream', async (name) => {
    const upright = await open(UPRIGHT);
    const media = await open(name);
    expect(media.map.video.groups).toEqual(upright.map.video.groups);
    expect(media.map.video.groups).toHaveLength(2);
    for (const group of [0, 1]) {
      const objects = await readMediaGroup(media, 'video', group);
      const expected = await readMediaGroup(upright, 'video', group);
      expect(objects.length).toBeGreaterThan(0);
      expect(objects.map((object) => object.payload)).toEqual(expected.map((object) => object.payload));
      expect(objects.map((object) => object.properties[0].value)).toEqual(
        expected.map((object) => object.properties[0].value),
      );
    }
  });

  it('refuses to open a file turned by 45 degrees, naming the file', async () => {
    const error = await openMediaFile(source, REFUSED, await versionFor(REFUSED), { namespace: ['test'] }).then(
      () => undefined,
      (reason) => reason,
    );
    expect(error).toBeInstanceOf(Error);
    expect(error.message).toContain(REFUSED);
    expect(error.message).toMatch(/not a rotation by 0, 90, 180 or 270 degrees/);
  });

  it('fails the requests for such a file instead of serving it sideways', async () => {
    const { folder, events } = mapper();
    for (const track of ['catalog', 'video']) {
      await expect(folder.resolve(await request(REFUSED, track))).rejects.toThrow(
        /not a rotation by 0, 90, 180 or 270 degrees/,
      );
    }
    const evicted = events.find((event) => event.event === 'file evicted' && event.reason === 'failed to open');
    expect(evicted?.error).toMatch(/rotate-45\.mp4: its display matrix .* is not a rotation by 0, 90, 180 or 270/);
    expect(events.some((event) => event.event === 'file opened')).toBe(false);
    expect(folder.openFiles).toBe(0);
    // The folder still serves the other files.
    expect(await folder.resolve(await request(UPRIGHT, 'catalog'))).not.toBeNull();
    expect(await folder.resolve(await request(TURNED[0][0], 'catalog'))).not.toBeNull();
  });

  describe('videoOrientation', () => {
    const upright = { rotation: 0, flip: false };
    it.each([
      ['identity', [1, 0, 0, 0, 1, 0, 0, 0, 1], { rotation: 0, flip: false }],
      ['90 degrees clockwise', [0, 1, 0, -1, 0, 0, 0, 0, 1], { rotation: 90, flip: false }],
      ['180 degrees', [-1, 0, 0, 0, -1, 0, 0, 0, 1], { rotation: 180, flip: false }],
      ['270 degrees clockwise', [0, -1, 0, 1, 0, 0, 0, 0, 1], { rotation: 270, flip: false }],
      ['a horizontal mirror', [-1, 0, 0, 0, 1, 0, 0, 0, 1], { rotation: 0, flip: true }],
      ['a vertical mirror', [1, 0, 0, 0, -1, 0, 0, 0, 1], { rotation: 180, flip: true }],
      ['a mirror turned 270 degrees', [0, -1, 0, -1, 0, 0, 0, 0, 1], { rotation: 270, flip: true }],
      ['a mirror turned 90 degrees', [0, 1, 0, 1, 0, 0, 0, 0, 1], { rotation: 90, flip: true }],
      ['a turn with a translation', [0, 1, 0, -1, 0, 0, 36, 0, 1], { rotation: 90, flip: false }],
      ['an identity with a translation', [1, 0, 0, 0, 1, 0, 10, -20, 1], upright],
      ['a mirror with a translation', [-1, 0, 0, 0, 1, 0, 64, 0, 1], { rotation: 0, flip: true }],
      ['values off by float noise', [1e-9, 1 - 1e-9, 0, -1 + 1e-9, 1e-9, 0, 0, 0, 1], { rotation: 90, flip: false }],
    ])('reads %s', (_, matrix, expected) => {
      expect(videoOrientation(matrix)).toEqual(expected);
    });

    const angle = (degrees) => {
      const radians = (degrees * Math.PI) / 180;
      return [Math.cos(radians), Math.sin(radians), 0, -Math.sin(radians), Math.cos(radians), 0, 0, 0, 1];
    };
    it.each([
      ['a 45 degree turn', angle(45)],
      ['a 30 degree turn', angle(30)],
      ['a 100 degree turn', angle(100)],
      ['a scale', [2, 0, 0, 0, 2, 0, 0, 0, 1]],
      ['a scale of one axis', [1, 0, 0, 0, 2, 0, 0, 0, 1]],
      ['a quarter turn that scales', [0, 2, 0, -2, 0, 0, 0, 0, 1]],
      ['a shear', [1, 1, 0, 0, 1, 0, 0, 0, 1]],
      ['a singular matrix', [0, 0, 0, 0, 0, 0, 0, 0, 1]],
      ['a matrix that flattens one axis', [1, 0, 0, 0, 0, 0, 0, 0, 1]],
      ['a matrix that maps both axes onto one', [1, 1, 0, 1, 1, 0, 0, 0, 1]],
      ['a perspective transform', [1, 0, 0.5, 0, 1, 0, 0, 0, 1]],
      ['a perspective transform in the second column', [1, 0, 0, 0, 1, 0.5, 0, 0, 1]],
      ['a w that is not 1', [1, 0, 0, 0, 1, 0, 0, 0, 2]],
      ['a w of 0', [1, 0, 0, 0, 1, 0, 0, 0, 0]],
    ])('refuses %s', (_, matrix) => {
      const result = videoOrientation(matrix);
      expect(typeof result.refused).toBe('string');
      expect(result.refused.length).toBeGreaterThan(0);
      expect('rotation' in result).toBe(false);
      expect('flip' in result).toBe(false);
    });

    it('says why it refuses an angle that is not a quarter turn', () => {
      expect(videoOrientation(angle(45)).refused).toMatch(/not a rotation by 0, 90, 180 or 270 degrees/);
    });
  });
});
