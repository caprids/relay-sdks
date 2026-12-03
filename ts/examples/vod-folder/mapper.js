/**
 * The folder mapper: serves the MP4 files of a store (a range source, such as a local folder) as stored tracks, on
 * demand, through `publisher.serveNamespace`. Nothing per file is announced or registered: the publisher announces one
 * namespace, and a relay request for a file's address beneath it is resolved here.
 *
 * Addresses. A file at `<relative path>` with modification time `mtimeMs` (whole milliseconds) and `size` bytes has
 * the address `<prefix>/<relative path>@m=<mtimeMs>-<size>`: one namespace field per path segment, the last carrying
 * the version. A request for a file that is missing, or whose version differs, resolves to null, so a moved or changed
 * file fails its request instead of serving other bytes under an old name.
 *
 * Tracks per file, all stored, all ending with End of Track:
 * - `catalog`: one group, one object, the MSF catalog built from the file header (decoder config from the header). A
 *   video track the file says to display turned or mirrored carries `rotation` and `flip` (see videoOrientation).
 * - `video`: AVC or HEVC (`hvc1` or `hev1`, Dolby Vision metadata ignored). Group N is the frames from the Nth keyframe
 *   up to the next one, in decode order, one frame per object, each with its LOC properties (Timestamp, and the decoder
 *   config on the keyframe).
 * - `audio`: only when `@caprid/moq-media` maps the codec (Opus and AAC); otherwise the catalog leaves audio out. Group
 *   N holds the audio frames whose presentation time falls in video group N's span, one frame per object, the decoder
 *   config (an AAC AudioSpecificConfig) on the first.
 * - `index`: maps time to groups and carries every frame's presentation timestamp (FETCH answers from moq-relay 0.17.9
 *   carry no object properties). Layout `caprid-vod-index/1`, documented in spec/media-layer.md and indexLayout below.
 *
 * Reads. Every byte comes through a Mediabunny `CustomSource` whose `read(start, end)` asks the range source for that
 * range. Opening a file reads its header (the `moov`, or for fragmented MP4 every `moof`) and builds the GOP map from
 * packet metadata, without payloads; a group read asks Mediabunny for that group's packets, which reads their bytes.
 */
import { AsyncLocalStorage } from 'node:async_hooks';
import { buildMsfCatalog, locTrackProperties } from '@caprid/moq-media';
import { audioTrackFromInputTrack, packetToLocFrame, videoTrackFromInputTrack } from '@caprid/moq-mediabunny';
import { ALL_FORMATS, CustomSource, EncodedPacketSink, Input } from 'mediabunny';

export const INDEX_FORMAT = 'caprid-vod-index/1';
export const TRACKS = Object.freeze({ catalog: 'catalog', video: 'video', audio: 'audio', index: 'index' });

const VERSION_FIELD = /^(.+)@m=(\d+)-(\d+)$/;
const encoder = new TextEncoder();
/** The store reads and bytes of the group read in progress, so concurrent group reads of one file count their own. */
const groupReads = new AsyncLocalStorage();

// =============================================================================
// Addresses
// =============================================================================

/** The namespace fields beneath the prefix that address the file at `relPath` (segments joined by `/`) at `version`. */
export function addressOf(relPath, { mtimeMs, size }) {
  const segments = relPath.split('/');
  if (segments.some((segment) => !validSegment(segment))) throw new RangeError(`cannot address ${relPath}`);
  segments[segments.length - 1] = `${segments.at(-1)}@m=${Math.trunc(mtimeMs)}-${size}`;
  return segments;
}

function validSegment(segment) {
  return (
    segment.length > 0 &&
    segment !== '.' &&
    segment !== '..' &&
    !segment.includes('/') &&
    !segment.includes('\\') &&
    !segment.includes('\0')
  );
}

/** The relative path and version an address names, or undefined when it names none. */
export function parseAddress(path) {
  if (path.length === 0) return undefined;
  const last = VERSION_FIELD.exec(path.at(-1));
  if (!last) return undefined;
  const segments = [...path.slice(0, -1), last[1]];
  if (!segments.every(validSegment)) return undefined;
  const mtimeMs = Number(last[2]);
  const size = Number(last[3]);
  if (!Number.isSafeInteger(mtimeMs) || !Number.isSafeInteger(size)) return undefined;
  return { relPath: segments.join('/'), version: { mtimeMs, size } };
}

// =============================================================================
// The GOP map and the index
// =============================================================================

/**
 * The GOP map of a video track: one entry per group in decode order. Built from packet metadata alone. Each entry is
 * `{ keyTimestamp, firstFrame, frames, bytes, startUs, endUs }`; `pts` holds every frame's presentation timestamp in
 * microseconds, in decode order, and `firstFrame` indexes it.
 */
export async function videoGopMap(sink) {
  const pts = [];
  const groups = [];
  let group;
  for await (const packet of sink.packets(undefined, undefined, { metadataOnly: true })) {
    const timestampUs = packet.microsecondTimestamp;
    const endUs = timestampUs + packet.microsecondDuration;
    if (packet.type === 'key' || group === undefined) {
      if (packet.type !== 'key') throw new Error('the video track does not start with a keyframe');
      group = {
        keyTimestamp: packet.timestamp,
        firstFrame: pts.length,
        frames: 0,
        bytes: 0,
        startUs: timestampUs,
        endUs,
      };
      groups.push(group);
    }
    pts.push(timestampUs);
    group.frames += 1;
    group.bytes += packet.byteLength;
    group.startUs = Math.min(group.startUs, timestampUs);
    group.endUs = Math.max(group.endUs, endUs);
  }
  if (groups.length === 0) throw new Error('the video track has no frames');
  return { groups, pts: Float64Array.from(pts) };
}

/**
 * Audio frames assigned to video groups: group N gets the frames whose presentation time is at or after video group
 * N's start and before group N+1's (the first group also takes anything earlier). Same entry shape as the video map.
 */
export async function audioGroupMap(sink, videoGroups) {
  const starts = videoGroups.map((group) => group.startUs);
  const pts = [];
  // A group with no audio frames keeps its video group's start and a duration of 0, so the starts stay sorted.
  const groups = videoGroups.map((video) => ({
    firstTimestamp: undefined,
    firstFrame: 0,
    frames: 0,
    bytes: 0,
    startUs: video.startUs,
    endUs: video.startUs,
  }));
  let current = 0;
  for await (const packet of sink.packets(undefined, undefined, { metadataOnly: true })) {
    const timestampUs = packet.microsecondTimestamp;
    while (current + 1 < starts.length && timestampUs >= starts[current + 1]) current += 1;
    const group = groups[current];
    if (group.frames === 0) {
      Object.assign(group, { firstTimestamp: packet.timestamp, firstFrame: pts.length, startUs: timestampUs });
    }
    pts.push(timestampUs);
    group.frames += 1;
    group.bytes += packet.byteLength;
    group.endUs = Math.max(group.endUs, timestampUs + packet.microsecondDuration);
  }
  return { groups, pts: Float64Array.from(pts) };
}

/**
 * The index track's layout (`caprid-vod-index/1`), all JSON objects, times in microseconds on the file's presentation
 * timeline:
 *
 * - Group 0, object 0, the summary:
 *   `{ format, timescale: 1000000, groups, durationUs, tracks: { video: { starts, durations, frames, bytes },
 *   audio?: {...} } }`. Entry i of each array describes media group i of that track; an audio group with no frames has
 *   its video group's start and a duration of 0, so every `starts` array is sorted.
 * - Group 1 + i, object 0: `{ track: 'video', group: i, pts: [...] }`, the presentation timestamp of each object of
 *   video group i, in Object ID (decode) order; object 1, when the file has an audio track: the same for audio group i.
 *
 * A reader fetches group 0 once, maps a time range to media groups with {@link groupsForRange}, and fetches index group
 * 1 + i only for the groups it plays.
 */
export function indexSummary(map, offsetUs = 0) {
  const column = (groups) => ({
    starts: groups.map((group) => group.startUs),
    durations: groups.map((group) => group.endUs - group.startUs),
    frames: groups.map((group) => group.frames),
    bytes: groups.map((group) => group.bytes),
  });
  const video = map.video.groups;
  return {
    format: INDEX_FORMAT,
    timescale: 1_000_000,
    offsetUs,
    groups: video.length,
    durationUs: video.at(-1).endUs - video[0].startUs,
    tracks: { video: column(video), ...(map.audio ? { audio: column(map.audio.groups) } : {}) },
  };
}

/**
 * Shift a file's maps so no timestamp is negative (an Opus track's pre-skip or an AAC track's priming frame puts its
 * first frame before zero), the same for every track so they stay in sync. Returns the offset added, in microseconds;
 * 0 for a file without such audio.
 */
export function shiftToNonnegative(map) {
  const tracks = [map.video, map.audio].filter(Boolean);
  const earliest = Math.min(
    ...tracks.flatMap((track) => (track.pts.length > 0 ? [Math.min(...track.pts.subarray(0, 64))] : [])),
  );
  const offsetUs = earliest < 0 ? -earliest : 0;
  if (offsetUs === 0) return 0;
  for (const track of tracks) {
    for (let i = 0; i < track.pts.length; i += 1) track.pts[i] += offsetUs;
    for (const group of track.groups) {
      group.startUs += offsetUs;
      group.endUs += offsetUs;
    }
  }
  return offsetUs;
}

/** Index group 1 + `group`: the frame timestamps of that media group, one object per track. */
export function indexGroupObjects(map, group) {
  const timestamps = (track, name) => {
    const entry = track.groups[group];
    return {
      track: name,
      group,
      pts: Array.from(track.pts.subarray(entry.firstFrame, entry.firstFrame + entry.frames)),
    };
  };
  return [timestamps(map.video, 'video'), ...(map.audio ? [timestamps(map.audio, 'audio')] : [])];
}

/**
 * The media groups that cover `[fromUs, toUs)` according to an index summary: from the last group starting at or
 * before `fromUs` (the first group, before the start) through the last group starting before `toUs`. Undefined when the
 * range is empty or lies past the end.
 */
export function groupsForRange(summary, fromUs, toUs, track = 'video') {
  const { starts, durations } = summary.tracks[track];
  const count = starts.length;
  if (!(toUs > fromUs) || count === 0) return undefined;
  const lastStartingAtOrBefore = (time) => {
    let low = 0;
    let high = count - 1;
    let found = -1;
    while (low <= high) {
      const middle = (low + high) >> 1;
      if (starts[middle] <= time) {
        found = middle;
        low = middle + 1;
      } else high = middle - 1;
    }
    return found;
  };
  if (fromUs >= starts[count - 1] + durations[count - 1]) return undefined;
  const first = Math.max(0, lastStartingAtOrBefore(fromUs));
  let last = lastStartingAtOrBefore(toUs);
  if (last >= 0 && starts[last] === toUs) last -= 1;
  if (last < first) return undefined;
  return { first, last };
}

// =============================================================================
// Orientation
// =============================================================================

/**
 * How a video track is to be displayed, from its display matrix: the catalog's `rotation` (clockwise degrees: 0, 90,
 * 180 or 270) and `flip` (mirror horizontally after rotating), with WebCodecs' `VideoDecoderConfig` meaning, or
 * `{ refused }` with the reason when the matrix is something else.
 *
 * `matrix` is Mediabunny's `getTransformationMatrix()`: the MP4 track header's matrix times the movie header's, row
 * major, row vectors (`[a, b, u, c, d, v, x, y, w]`, a point `(p, q)` displays at `(a p + c q + x, b p + d q + y)`).
 * The translation `x, y` only places the frame and is ignored. The linear part must be a quarter turn, optionally
 * mirrored, with no scaling or shear, and `u, v, w` must be `0, 0, 1`. Mediabunny's own `getRotation()` rounds any
 * angle to the nearest quarter turn, so a 45° file would be served sideways; this refuses it instead.
 */
export function videoOrientation(matrix) {
  const [a, b, u, c, d, v, , , w] = matrix;
  const exact = (value, expected) => Math.abs(value - expected) < 1e-6;
  const unit = (value) => exact(value, 0) || exact(value, 1) || exact(value, -1);
  const shown = `[${matrix.map((value) => +value.toFixed(5)).join(', ')}]`;
  if (!exact(u, 0) || !exact(v, 0) || !exact(w, 1)) {
    return { refused: `its display matrix ${shown} is a perspective transform, not a rotation` };
  }
  // A quarter turn, mirrored or not, maps each axis onto one axis: one of a, b and one of c, d is ±1, the other 0.
  const quarterTurn =
    [a, b, c, d].every(unit) &&
    ((exact(a, 0) && exact(d, 0) && !exact(b, 0) && !exact(c, 0)) ||
      (exact(b, 0) && exact(c, 0) && !exact(a, 0) && !exact(d, 0)));
  if (!quarterTurn) {
    return {
      refused: `its display matrix ${shown} is not a rotation by 0, 90, 180 or 270 degrees with an optional mirror`,
    };
  }
  // Rotate clockwise by r, then mirror: (1, 0) lands on (±cos r, sin r), and a mirror makes the determinant negative.
  const flip = a * d - b * c < 0;
  const cos = Math.round(flip ? -a : a);
  const sin = Math.round(b);
  const rotation = cos === 1 ? 0 : sin === 1 ? 90 : cos === -1 ? 180 : 270;
  return { rotation, flip };
}

// =============================================================================
// Opening a file
// =============================================================================

/** How many bytes of read-ahead windows a file keeps at most, enough for the group reads a relay has in flight at once. */
const WINDOW_BYTES = 16 << 20;
/** The widest read-ahead: a file with few keyframes reads more often rather than in huge pieces. */
const MAX_READ_AHEAD = 4 << 20;
/** Windows are dropped this long after the file's last read, so an idle cached file holds none. */
const WINDOW_IDLE_MS = 5000;

/**
 * Wrap an opened file as a Mediabunny source, counting every read the store sees. Mediabunny asks for exactly what it
 * parses (prefetch profile `none`): while the header is read that is what the store is asked for, so the header costs
 * only its own bytes, however the file is laid out. Mediabunny reads a group one frame at a time, which would be one
 * store round trip per frame, so once the GOP map is known each read the store sees is widened to `readAhead` bytes
 * (the file's average group span) and kept as a window that the next frames are served from. Windows are kept least
 * recently used first, up to {@link WINDOW_BYTES}, so concurrent group reads each keep theirs, and dropped once the
 * file is idle.
 */
function countedSource(file, counters, state, maxCacheSize) {
  let windows = [];
  let held = 0;
  let idle;
  const drop = () => {
    windows = [];
    held = 0;
  };
  return new CustomSource({
    getSize: () => file.size,
    read: async (start, end) => {
      clearTimeout(idle);
      idle = setTimeout(drop, WINDOW_IDLE_MS);
      idle.unref?.();
      const index = windows.findIndex((window) => start >= window.start && end <= window.start + window.bytes.length);
      if (index >= 0) {
        const [hit] = windows.splice(index, 1);
        windows.push(hit);
        return hit.bytes.subarray(start - hit.start, end - hit.start);
      }
      const stop = Math.min(file.size, Math.max(end, start + state.readAhead));
      counters.reads += 1;
      counters.bytes += stop - start;
      const group = groupReads.getStore();
      if (group) {
        group.reads += 1;
        group.bytes += stop - start;
      }
      const bytes = await file.read(start, stop);
      if (state.readAhead > 0 && bytes.length <= WINDOW_BYTES) {
        windows.push({ start, bytes });
        held += bytes.length;
        while (held > WINDOW_BYTES) held -= windows.shift().bytes.length;
      }
      return stop === end ? bytes : bytes.subarray(0, end - start);
    },
    prefetchProfile: 'none',
    maxCacheSize,
  });
}

/**
 * Open one file: read its header through the range source, build the GOP map, the catalog and the index summary.
 * Resolves undefined when the file is missing or is not at `version`. The result holds Mediabunny's demuxer for the
 * group reads; `close()` releases it.
 */
export async function openMediaFile(source, relPath, version, { namespace, maxCacheSize = 1 << 20 } = {}) {
  const started = performance.now();
  const file = await source.open(relPath);
  if (!file) return undefined;
  if (file.mtimeMs !== version.mtimeMs || file.size !== version.size) {
    await file.close();
    return undefined;
  }
  const counters = { reads: 0, bytes: 0 };
  const readState = { readAhead: 0 };
  const input = new Input({ source: countedSource(file, counters, readState, maxCacheSize), formats: ALL_FORMATS });
  try {
    const videoTrack = await input.getPrimaryVideoTrack();
    if (!videoTrack) throw new Error(`${relPath} has no video track`);
    // Refuse an unmapped codec before reading the sample tables.
    let video = await videoTrackFromInputTrack(videoTrack);
    const orientation = videoOrientation(await videoTrack.getTransformationMatrix());
    if (orientation.refused) throw new Error(`${relPath}: ${orientation.refused}`);
    // A turned or mirrored track keeps its coded size and says how to display it: the catalog never drops it.
    if (orientation.rotation) video = { ...video, rotation: orientation.rotation };
    if (orientation.flip) video = { ...video, flip: true };
    const videoSink = new EncodedPacketSink(videoTrack);
    const map = { video: await videoGopMap(videoSink) };
    // Frames per second over the file: frame count over presentation span, to a thousandth (29.97, 23.976).
    const spanUs = map.video.groups.at(-1).endUs - map.video.groups[0].startUs;
    if (spanUs > 0) video = { ...video, framerate: Math.round((map.video.pts.length * 1e9) / spanUs) / 1000 };

    const audioTrack = await input.getPrimaryAudioTrack();
    let audio;
    let audioSink;
    let audioLeftOut;
    if (audioTrack) {
      try {
        audio = await audioTrackFromInputTrack(audioTrack);
      } catch (error) {
        audioLeftOut = `${(await audioTrack.getDecoderConfig().catch(() => null))?.codec ?? audioTrack.codec}: ${error.message}`;
      }
      if (audio) {
        audioSink = new EncodedPacketSink(audioTrack);
        map.audio = await audioGroupMap(audioSink, map.video.groups);
      }
    }

    // LOC timestamps are nonnegative, and an Opus pre-skip or AAC priming starts before zero: shift every track by one
    // offset.
    const offsetUs = shiftToNonnegative(map);
    const summary = indexSummary(map, offsetUs);
    // From here on, reads are group reads: widen each to an average group's span (see countedSource).
    readState.readAhead = Math.min(MAX_READ_AHEAD, Math.ceil(file.size / map.video.groups.length));
    const catalog = JSON.parse(
      new TextDecoder().decode(
        buildMsfCatalog({
          namespace,
          video: { ...video, name: TRACKS.video },
          ...(audio ? { audio: { ...audio, name: TRACKS.audio } } : {}),
          data: [{ name: TRACKS.index, role: 'metadata' }],
        }),
      ),
    );
    // A file is not live: MSF's isLive false says so.
    for (const track of catalog.tracks) track.isLive = false;
    const header = { reads: counters.reads, bytes: counters.bytes, ms: performance.now() - started };
    return {
      relPath,
      version,
      file,
      input,
      counters,
      header,
      map,
      offsetUs,
      summary,
      videoSink,
      audioSink,
      videoInitData: video.initData,
      audioInitData: audio?.initData,
      audioLeftOut,
      catalogBytes: encoder.encode(JSON.stringify(catalog)),
      summaryBytes: encoder.encode(JSON.stringify(summary)),
      close() {
        input.dispose();
        return file.close();
      },
    };
  } catch (error) {
    input.dispose();
    await file.close();
    throw error;
  }
}

/** Read a media group's objects, `startObject` through `endObject` (undefined: the end of the group). */
export async function readMediaGroup(media, trackName, group, startObject = 0, endObject = undefined) {
  const isVideo = trackName === TRACKS.video;
  const track = isVideo ? media.map.video : media.map.audio;
  const sink = isVideo ? media.videoSink : media.audioSink;
  const entry = track?.groups[group];
  if (!entry) return [];
  const last = Math.min(entry.frames - 1, endObject ?? entry.frames - 1);
  if (entry.frames === 0 || startObject > last) return [];
  let packet = isVideo ? await sink.getKeyPacket(entry.keyTimestamp) : await sink.getPacket(entry.firstTimestamp);
  const objects = [];
  for (let objectId = 0; objectId <= last; objectId += 1) {
    if (objectId > 0) packet = await sink.getNextPacket(packet);
    const expected = track.pts[entry.firstFrame + objectId] - media.offsetUs;
    if (!packet || packet.microsecondTimestamp !== expected || (objectId === 0 && isVideo && packet.type !== 'key')) {
      throw new Error(
        `${media.relPath}: ${trackName} group ${group} object ${objectId} is not the frame the map holds`,
      );
    }
    if (objectId < startObject) continue;
    // The decoder config rides on each group's first object: the video keyframe, and the first audio frame.
    const frame = packetToLocFrame(packet, {
      timestampOffsetUs: media.offsetUs,
      ...(isVideo && media.videoInitData ? { videoConfig: media.videoInitData } : {}),
      ...(!isVideo && objectId === 0 && media.audioInitData ? { audioConfig: media.audioInitData } : {}),
    });
    objects.push({ objectId, payload: frame.payload, properties: frame.properties });
  }
  return objects;
}

// =============================================================================
// The mapper
// =============================================================================

/**
 * Resolve requests beneath the served prefix to files of `source`. Opened files are kept (at most `maxFiles`, each for
 * `idleMs` after its last use) and requests that arrive together for one file share one header read. `onEvent` gets
 * `{ event, ...fields }` for each file opened (`file opened`, with the header's reads and bytes), each group read (`group
 * read`), each refusal (`not found`) and each eviction (`file evicted`, with the error when a file failed to open, such as
 * a display matrix the mapper refuses).
 */
export function createFolderMapper({
  source,
  namespaceOf = (path) => path,
  maxFiles = 256,
  idleMs = 120_000,
  onEvent = () => {},
}) {
  /**
   * Opened (or opening) files by address, least recently used first. An entry is held (`pins`) while it opens and
   * while a group is read from it, and only an entry nobody holds is evicted: by the size bound, or `idleMs` after its
   * last use. An entry dropped while held (its file moved) is closed once the last holder lets go.
   */
  const files = new Map();
  /** Every entry whose file is not closed yet, in `files` or dropped while held: what `close()` waits for. */
  const unclosed = new Set();

  const close = (entry) => {
    if (entry.closed) return;
    entry.closed = true;
    void entry.opening
      .then((media) => media?.close())
      .catch(() => {})
      .then(() => {
        unclosed.delete(entry);
        entry.markClosed();
      });
  };

  const drop = (key, entry, reason, error = undefined) => {
    if (files.get(key) === entry) files.delete(key);
    clearTimeout(entry.timer);
    entry.dropped = true;
    if (entry.pins === 0) close(entry);
    onEvent({ event: 'file evicted', file: key, reason, ...(error ? { error: error.message } : {}) });
  };

  const trim = () => {
    for (const [key, entry] of files) {
      if (files.size <= maxFiles) break;
      if (entry.pins === 0) drop(key, entry, 'max files');
    }
  };

  const release = (key, entry) => {
    entry.pins -= 1;
    if (entry.pins > 0) return;
    if (entry.dropped) {
      close(entry);
      return;
    }
    clearTimeout(entry.timer);
    entry.timer = setTimeout(() => {
      if (entry.pins === 0) drop(key, entry, 'idle');
    }, idleMs);
    entry.timer.unref?.();
    trim();
  };

  /**
   * Run `use` with the opened file an address names (undefined when there is none), holding it meanwhile, and with the
   * entry it holds, so a check on that file drops this open and never a later one at the same address. Concurrent
   * callers share one open, which is the one header read.
   */
  async function withMedia(path, use) {
    const address = parseAddress(path);
    if (!address) return use(undefined);
    const key = path.join('/');
    let entry = files.get(key);
    if (!entry) {
      let markClosed;
      entry = {
        opening: openMediaFile(source, address.relPath, address.version, { namespace: namespaceOf(path) }),
        pins: 0,
        timer: undefined,
        dropped: false,
        closed: false,
        /** Settles once the file is closed (its handle and Mediabunny's input released). */
        whenClosed: new Promise((resolve) => {
          markClosed = resolve;
        }),
        markClosed: () => markClosed(),
      };
      unclosed.add(entry);
      const opened = entry;
      opened.opening.then(
        (result) => {
          if (result)
            onEvent({ event: 'file opened', file: key, header: result.header, audioLeftOut: result.audioLeftOut });
          else drop(key, opened, 'not found');
        },
        (error) => drop(key, opened, 'failed to open', error),
      );
    }
    files.delete(key);
    files.set(key, entry);
    clearTimeout(entry.timer);
    entry.pins += 1;
    trim();
    try {
      return await use(await entry.opening, entry);
    } finally {
      release(key, entry);
    }
  }

  /** The opened file an address names, or undefined, for inspection: it is not held once this resolves. */
  const media = (path) => withMedia(path, (opened) => opened);

  /**
   * Read a group through `read`, holding the file, after checking it against the store, and again after the read: a
   * moved or changed file fails the read, and a file rewritten in place while its group was read would otherwise serve
   * a group mixing two versions (#421). Reports the store reads and bytes this group read made: each store read is
   * counted once, by the group read that made it, even while other groups of the file are read at the same time, so
   * a group served from reads already made (a read-ahead window, or a read another group read is waiting on too)
   * reports none.
   */
  function counted(path, track, group, read) {
    return withMedia(path, async (opened, held) => {
      const key = path.join('/');
      const changed = () => {
        if (held && !held.dropped) drop(key, held, 'moved or changed');
        return new Error(`${key} moved or changed`);
      };
      if (!opened || !(await opened.file.check())) throw changed();
      const own = { reads: 0, bytes: 0 };
      const started = performance.now();
      const objects = await groupReads.run(own, () => read(opened));
      if (!(await opened.file.check())) throw changed();
      onEvent({
        event: 'group read',
        file: key,
        track,
        group,
        objects: objects.length,
        reads: own.reads,
        bytes: own.bytes,
        ms: performance.now() - started,
      });
      return objects;
    });
  }

  /** `serveNamespace`'s resolve: a stored-track definition for the track the request names, or null. */
  async function resolve({ path, track, kind }) {
    // A file kept open may have changed since: check it against the store, so a request for its old address is
    // refused (not found) rather than accepted and then failed on its first group read.
    const opened = await withMedia(path, async (media, held) => {
      if (!media || (await media.file.check())) return media;
      if (held && !held.dropped) drop(path.join('/'), held, 'moved or changed');
      return undefined;
    });
    if (!opened) {
      onEvent({ event: 'not found', file: path.join('/'), track, kind });
      return null;
    }
    const { map } = opened;
    const lastGroup = map.video.groups.length - 1;
    switch (track) {
      case TRACKS.catalog:
        return {
          largestObject: { group: 0, object: 0 },
          readObjects: async ({ group }) =>
            counted(path, track, group, async (file) =>
              group === 0 ? [{ objectId: 0, payload: file.catalogBytes }] : [],
            ),
        };
      case TRACKS.index:
        return {
          largestObject: { group: lastGroup + 1, object: map.audio ? 1 : 0 },
          readObjects: async ({ group, startObject, endObject }) =>
            counted(path, track, group, async (file) => {
              const objects =
                group === 0
                  ? [{ objectId: 0, payload: file.summaryBytes }]
                  : indexGroupObjects(file.map, group - 1).map((value, objectId) => ({
                      objectId,
                      payload: encoder.encode(JSON.stringify(value)),
                    }));
              return objects.filter(
                ({ objectId }) => objectId >= startObject && (endObject === undefined || objectId <= endObject),
              );
            }),
        };
      case TRACKS.video:
      case TRACKS.audio: {
        const media = track === TRACKS.video ? map.video : map.audio;
        if (!media) break;
        // The last group with frames holds Largest Object (an audio group past the audio's end has none).
        let last = media.groups.length - 1;
        while (last > 0 && media.groups[last].frames === 0) last -= 1;
        return {
          trackProperties: locTrackProperties(),
          largestObject: { group: last, object: Math.max(0, media.groups[last].frames - 1) },
          readObjects: async ({ group, startObject, endObject }) =>
            counted(path, track, group, (file) => readMediaGroup(file, track, group, startObject, endObject)),
        };
      }
    }
    onEvent({ event: 'not found', file: path.join('/'), track, kind });
    return null;
  }

  return {
    resolve,
    media,
    /** How many files are open or opening. */
    get openFiles() {
      return files.size;
    },
    /**
     * Close every open file. Resolves once each is closed: its handle and Mediabunny's input released. A file a group
     * read holds closes when that read ends, so this waits for the reads in flight.
     */
    async close() {
      for (const [key, entry] of [...files]) drop(key, entry, 'mapper closed');
      await Promise.all([...unclosed].map((entry) => entry.whenClosed));
    },
  };
}
