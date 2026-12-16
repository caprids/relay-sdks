import { readFileSync } from 'node:fs';
import * as media from '@caprid/moq-media';
import { describe, expect, expectTypeOf, it } from 'vitest';

interface RawTrack {
  name?: string;
  codec?: string;
  width?: string;
  height?: string;
  framerate?: string;
  bitrate?: string;
  initData?: string;
  samplerate?: string;
  channelConfig?: string;
  label?: string;
  renderGroup?: string;
  altGroup?: string;
}
interface RawCatalog {
  namespace: string[];
  video?: RawTrack & { codec: string };
  audio?: RawTrack;
  media?: (RawTrack & { role: 'video' | 'audio' })[];
  data?: media.DataTrackInfo[];
  mediaTimeline?: media.MediaTimelineTrackInfo;
  generatedAt?: string;
}
type TimelineRecord = [number, [number, number], number];
type RawTimelineAdd = { timestampUs: string; group: string; object?: string; wallclockUs?: string };
interface RawTimelineEntry {
  name: string;
  timestampUs: string;
  group: string;
  object?: string;
  wallclockUs?: string;
}
interface Vectors {
  catalogs: { name: string; input: RawCatalog; json: string; parsed: unknown }[];
  catalogErrors: { name: string; input: RawCatalog }[];
  endCatalogs: { name: string; input: { generatedAt?: string }; json: string; parsed: unknown }[];
  endCatalogErrors: { name: string; input: { generatedAt?: string } }[];
  catalogReads: {
    name: string;
    catalogNamespace: string[];
    json: string;
    parsed: unknown;
    groups?: { renderGroup?: number; altGroup?: number; tracks: string[] }[];
  }[];
  catalogReadErrors: { name: string; catalogNamespace: string[]; json: string }[];
  loc: {
    name: string;
    timestampUs: string;
    timescale?: string;
    videoConfig?: string;
    audioConfig?: string;
    properties: [number, string][];
  }[];
  locTimestamps: {
    name: string;
    properties: [number, string][];
    trackProperties?: [number, string][];
    timestampUs: string | null;
  }[];
  urls: { name: string; origin: string; namespace: string[]; token?: string; trackName?: string; url: string }[];
  urlErrors: { origin: string; namespace: string[] }[];
  h264: { name: string; avcc: string; codec: string }[];
  timelineEntries: (RawTimelineEntry & { entry: TimelineRecord })[];
  timelineEntryErrors: RawTimelineEntry[];
  timelines: { name: string; entries: TimelineRecord[]; json: string }[];
  timelineErrors: { name: string; entries: TimelineRecord[] }[];
  timelineReads: { name: string; json: string; entries: TimelineRecord[] }[];
  timelineReadErrors: { name: string; json: string }[];
  timelineRetention: {
    name: string;
    maxEntries: string;
    adds: RawTimelineAdd[];
    json: string;
  }[];
  timelineRetentionErrors: { name: string; maxEntries: string }[];
  opusPacketDurations: { name: string; packet: string; durationUs: string | null }[];
  interrupts: { name: string; input: RawInterrupt; json: string }[];
  interruptErrors: { name: string; input: RawInterrupt }[];
  interruptReads: { name: string; json: string; parsed: RawInterrupt & { track: string } }[];
  interruptReadErrors: { name: string; json: string }[];
  transcriptSegments: { name: string; input: RawSegment; json: string }[];
  transcriptSegmentErrors: { name: string; input: RawSegment }[];
  transcriptSegmentReads: { name: string; json: string; parsed: RawSegment & { track: string } }[];
  transcriptSegmentReadErrors: { name: string; json: string }[];
  transcripts: {
    name: string;
    steps: (
      | { apply: RawSegment; applied: boolean }
      | { cut: { fromUs?: string; untilUs: string }; positionUs?: string }
    )[];
    lines: (RawSegment & { track: string; cut: boolean })[];
    linesAt: { positionUs: string | null; seqs: string[] }[];
  }[];
  transcriptCutErrors: { name: string; cut: { fromUs?: string; untilUs: string }; positionUs?: string }[];
  trackReplacements: {
    name: string;
    current: RawReplacementTrack;
    tracks: RawReplacementTrack[];
    replacement: number | null;
  }[];
}
interface RawReplacementTrack {
  namespace: string[];
  name: string;
  role?: string;
  renderGroup?: number;
  altGroup?: number;
}
interface RawSegment {
  seq: string;
  track?: string | null;
  fromUs: string;
  untilUs?: string;
  text: string | null;
  final: boolean | string;
}
interface RawInterrupt {
  track?: string | null;
  fromUs?: string;
  untilUs: string;
}
const vectors = JSON.parse(readFileSync(new URL('../../spec/vectors/media.json', import.meta.url), 'utf8')) as Vectors;
const hex = (bytes: Uint8Array) => Buffer.from(bytes).toString('hex');
const bytes = (value: string) => new Uint8Array(Buffer.from(value, 'hex'));
/** The vectors' `parsed` form: init data as hex, everything else as the reader returns it. */
const readable = (catalog: media.MsfCatalog) => ({
  ...catalog,
  tracks: catalog.tracks.map(({ initData, ...fields }) => ({
    ...fields,
    ...(initData === undefined ? {} : { initData: hex(initData) }),
  })),
});
function track(raw: RawTrack): Record<string, unknown> {
  const result: Record<string, unknown> = { ...raw };
  for (const key of ['width', 'height', 'framerate', 'bitrate', 'samplerate', 'renderGroup', 'altGroup'] as const) {
    if (raw[key] !== undefined) result[key] = Number(raw[key]);
  }
  if (raw.initData !== undefined) Object.assign(result, { initData: bytes(raw.initData) });
  return result;
}
function input(raw: RawCatalog): media.MsfCatalogInput {
  return {
    namespace: raw.namespace,
    ...(raw.video ? { video: track(raw.video) as unknown as media.VideoTrackInfo } : {}),
    ...(raw.audio ? { audio: track(raw.audio) as media.AudioTrackInfo } : {}),
    ...(raw.media ? { media: raw.media.map((entry) => track(entry) as unknown as media.MediaTrackInfo) } : {}),
    ...(raw.data ? { data: raw.data } : {}),
    ...(raw.mediaTimeline ? { mediaTimeline: raw.mediaTimeline } : {}),
    ...(raw.generatedAt !== undefined ? { generatedAt: Number(raw.generatedAt) } : {}),
  };
}

/** The vectors' form of an entry: msf-01's `[mediaTimeMs, [group, object], wallclockMs]`. */
const record = (entry: media.MediaTimelineEntry): TimelineRecord => [
  entry.mediaTimeMs,
  [entry.group, entry.object],
  entry.wallclockMs,
];
const entry = ([mediaTimeMs, [group, object], wallclockMs]: TimelineRecord): media.MediaTimelineEntry => ({
  mediaTimeMs,
  group,
  object,
  wallclockMs,
});
const timelineEntry = (raw: RawTimelineEntry) =>
  media.mediaTimelineEntry({
    timestampUs: Number(raw.timestampUs),
    group: Number(raw.group),
    ...(raw.object !== undefined ? { object: Number(raw.object) } : {}),
    ...(raw.wallclockUs !== undefined ? { wallclockUs: Number(raw.wallclockUs) } : {}),
  });

const mediaTimeline = (raw: { maxEntries: string }) =>
  media.createMediaTimeline({ maxEntries: Number(raw.maxEntries) });

describe('shared media timeline vectors', () => {
  for (const vector of vectors.timelineEntries) {
    it(`entry ${vector.name}`, () => expect(record(timelineEntry(vector))).toEqual(vector.entry));
  }
  for (const vector of vectors.timelineEntryErrors) {
    it(`rejects entry ${vector.name}`, () => expect(() => timelineEntry(vector)).toThrow(RangeError));
  }
  for (const vector of vectors.timelines) {
    it(`timeline ${vector.name}: exact bytes and reader round trip`, () => {
      const document = media.buildMediaTimeline(vector.entries.map(entry));
      expect(hex(document)).toBe(hex(new TextEncoder().encode(vector.json)));
      expect(media.parseMediaTimeline(document).map(record)).toEqual(vector.entries);
    });
  }
  for (const vector of vectors.timelineErrors) {
    it(`rejects timeline ${vector.name}`, () =>
      expect(() => media.buildMediaTimeline(vector.entries.map(entry))).toThrow(RangeError));
  }
  for (const vector of vectors.timelineReads) {
    it(`reads timeline ${vector.name}`, () =>
      expect(media.parseMediaTimeline(new TextEncoder().encode(vector.json)).map(record)).toEqual(vector.entries));
  }
  for (const vector of vectors.timelineReadErrors) {
    it(`rejects reading timeline ${vector.name}`, () =>
      expect(() => media.parseMediaTimeline(new TextEncoder().encode(vector.json))).toThrow());
  }
  it('rejects a timeline payload that is not UTF-8', () => {
    const payload = new Uint8Array([...new TextEncoder().encode('[[0,[0,0],0],"'), 0xff, 0x22, 0x5d]);
    expect(() => media.parseMediaTimeline(payload)).toThrow();
  });
  for (const vector of vectors.timelineRetention) {
    it(`retains ${vector.name}`, () => {
      const timeline = mediaTimeline(vector);
      let document = timeline.document;
      for (const add of vector.adds) {
        document = timeline.add({
          timestampUs: Number(add.timestampUs),
          group: Number(add.group),
          ...(add.object !== undefined ? { object: Number(add.object) } : {}),
          ...(add.wallclockUs !== undefined ? { wallclockUs: Number(add.wallclockUs) } : {}),
        });
      }
      const expected = hex(new TextEncoder().encode(vector.json));
      expect(hex(document)).toBe(expected);
      expect(hex(timeline.document)).toBe(expected);
      expect(timeline.entries.map(record)).toEqual(JSON.parse(vector.json));
    });
  }
  for (const vector of vectors.timelineRetentionErrors) {
    it(`rejects retention ${vector.name}`, () => expect(() => mediaTimeline(vector)).toThrow(RangeError));
  }
  it('leaves the timeline unchanged after a rejected entry', () => {
    const timeline = media.createMediaTimeline({ maxEntries: 1 });
    timeline.add({ timestampUs: 1_000, group: 0 });
    expect(() => timeline.add({ timestampUs: -1, group: 1 })).toThrow(RangeError);
    expect(new TextDecoder().decode(timeline.document)).toBe('[[1,[0,0],1]]');
  });
  it('starts each broadcast with an empty timeline', () => {
    // A supervised publisher's next generation is a new broadcast: it makes a new timeline, not a cleared one.
    media.createMediaTimeline().add({ timestampUs: 1_000, group: 0 });
    expect(new TextDecoder().decode(media.createMediaTimeline().document)).toBe('[]');
  });
  it('stamps entries from a broadcast clock', () => {
    const clock = media.createBroadcastClock({
      now: () => 2_002_000,
      originUs: 0,
      originEpochUs: 1_759_924_158_381_000,
    });
    const timeline = media.mediaTimelineEntry({ timestampUs: clock.now(), group: 1 });
    expect(record(timeline)).toEqual([1_759_924_160_383, [1, 0], 1_759_924_160_383]);
  });
});

describe('shared media vectors', () => {
  for (const vector of vectors.catalogs) {
    it(`catalog ${vector.name}: exact bytes and reader round trip`, () => {
      const document = media.buildMsfCatalog(input(vector.input));
      expect(hex(document)).toBe(hex(new TextEncoder().encode(vector.json)));
      expect(readable(media.parseMsfCatalog(document, { catalogNamespace: vector.input.namespace }))).toEqual(
        vector.parsed,
      );
    });
  }
  for (const vector of vectors.catalogErrors) {
    it(`rejects catalog ${vector.name}`, () => expect(() => media.buildMsfCatalog(input(vector.input))).toThrow());
  }
  const endInput = (raw: { generatedAt?: string }): media.MsfEndCatalogInput =>
    raw.generatedAt !== undefined ? { generatedAt: Number(raw.generatedAt) } : {};
  for (const vector of vectors.endCatalogs) {
    it(`end catalog ${vector.name}: exact bytes and reader round trip`, () => {
      const document = media.buildMsfEndCatalog(endInput(vector.input));
      expect(hex(document)).toBe(hex(new TextEncoder().encode(vector.json)));
      expect(readable(media.parseMsfCatalog(document, { catalogNamespace: ['room'] }))).toEqual(vector.parsed);
    });
  }
  for (const vector of vectors.endCatalogErrors) {
    it(`rejects end catalog ${vector.name}`, () =>
      expect(() => media.buildMsfEndCatalog(endInput(vector.input))).toThrow());
  }
  for (const vector of vectors.catalogReads) {
    it(`reads catalog ${vector.name}`, () => {
      const payload = new TextEncoder().encode(vector.json);
      const catalog = media.parseMsfCatalog(payload, vector);
      expect(readable(catalog)).toEqual(vector.parsed);
      if (vector.groups) {
        const groups = media.groupMsfTracks(catalog.tracks);
        expect(groups.map(({ tracks, ...group }) => ({ ...group, tracks: tracks.map(({ name }) => name) }))).toEqual(
          vector.groups,
        );
      }
    });
  }
  for (const vector of vectors.catalogReadErrors) {
    it(`rejects reading catalog ${vector.name}`, () =>
      expect(() => media.parseMsfCatalog(new TextEncoder().encode(vector.json), vector)).toThrow());
  }
  for (const vector of vectors.loc) {
    it(`LOC ${vector.name}`, () => {
      const properties = media.locProperties(Number(vector.timestampUs), {
        ...(vector.timescale !== undefined ? { timescale: Number(vector.timescale) } : {}),
        ...(vector.videoConfig !== undefined ? { videoConfig: bytes(vector.videoConfig) } : {}),
        ...(vector.audioConfig !== undefined ? { audioConfig: bytes(vector.audioConfig) } : {}),
      });
      expect(properties.map((p) => [p.type, typeof p.value === 'number' ? String(p.value) : hex(p.value)])).toEqual(
        vector.properties,
      );
      expect(media.locTrackProperties(Number(vector.timescale ?? '1000000'))).toEqual([properties[1]]);
    });
  }
  const pairs = (raw: [number, string][]) =>
    raw.map(([type, value]) => ({ type, value: type % 2 === 0 ? Number(value) : bytes(value) }));
  for (const vector of vectors.locTimestamps) {
    it(`LOC timestamp ${vector.name}`, () =>
      expect(
        media.locTimestampUs(pairs(vector.properties), {
          ...(vector.trackProperties ? { trackProperties: pairs(vector.trackProperties) } : {}),
        }),
      ).toBe(vector.timestampUs === null ? undefined : Number(vector.timestampUs)));
  }
  const interrupt = (raw: RawInterrupt) => ({
    ...(raw.track === undefined ? {} : { track: raw.track as string }) /* null in an error vector */,
    ...(raw.fromUs === undefined ? {} : { fromUs: Number(raw.fromUs) }),
    untilUs: Number(raw.untilUs),
  });
  const utf8 = (text: string) => new TextEncoder().encode(text);
  for (const vector of vectors.interrupts) {
    it(`interrupt ${vector.name}`, () =>
      expect(new TextDecoder().decode(media.buildInterrupt(interrupt(vector.input)))).toBe(vector.json));
  }
  for (const vector of vectors.interruptErrors) {
    it(`rejects interrupt ${vector.name}`, () =>
      expect(() => media.buildInterrupt(interrupt(vector.input))).toThrow(RangeError));
  }
  for (const vector of vectors.interruptReads) {
    it(`reads interrupt ${vector.name}`, () =>
      expect(media.parseInterrupt(utf8(vector.json))).toEqual(interrupt(vector.parsed)));
  }
  for (const vector of vectors.interruptReadErrors) {
    it(`rejects interrupt payload ${vector.name}`, () =>
      expect(() => media.parseInterrupt(utf8(vector.json))).toThrow());
  }
  const segment = (raw: RawSegment) =>
    ({
      seq: Number(raw.seq),
      ...(raw.track === undefined ? {} : { track: raw.track }),
      fromUs: Number(raw.fromUs),
      ...(raw.untilUs === undefined ? {} : { untilUs: Number(raw.untilUs) }),
      text: raw.text,
      final: raw.final,
    }) as media.TranscriptSegmentInput /* null and string values in error vectors */;
  for (const vector of vectors.transcriptSegments) {
    it(`transcript segment ${vector.name}`, () =>
      expect(new TextDecoder().decode(media.buildTranscriptSegment(segment(vector.input)))).toBe(vector.json));
  }
  for (const vector of vectors.transcriptSegmentErrors) {
    it(`rejects transcript segment ${vector.name}`, () =>
      expect(() => media.buildTranscriptSegment(segment(vector.input))).toThrow(RangeError));
  }
  for (const vector of vectors.transcriptSegmentReads) {
    it(`reads transcript segment ${vector.name}`, () =>
      expect(media.parseTranscriptSegment(utf8(vector.json))).toEqual(segment(vector.parsed)));
  }
  for (const vector of vectors.transcriptSegmentReadErrors) {
    it(`rejects transcript payload ${vector.name}`, () =>
      expect(() => media.parseTranscriptSegment(utf8(vector.json))).toThrow());
  }
  it('refuses a final transcript segment without untilUs in its type, as at runtime', () => {
    // @ts-expect-error a final segment needs untilUs.
    expect(() => media.buildTranscriptSegment({ seq: 0, fromUs: 0, text: 'hi', final: true })).toThrow(RangeError);
  });
  it('takes an interim transcript segment without untilUs, and a computed final flag with untilUs', () => {
    const build = (final: boolean, untilUs: number) =>
      media.buildTranscriptSegment({ seq: 0, fromUs: 0, untilUs, text: 'hi', final });
    expect(media.buildTranscriptSegment({ seq: 0, fromUs: 0, text: 'hi', final: false })).toBeInstanceOf(Uint8Array);
    expect(build(true, 10)).toBeInstanceOf(Uint8Array);
  });
  const cutRange = (raw: { fromUs?: string; untilUs: string }) => ({
    ...(raw.fromUs === undefined ? {} : { fromUs: Number(raw.fromUs) }),
    untilUs: Number(raw.untilUs),
  });
  for (const vector of vectors.transcripts) {
    it(`transcript ${vector.name}`, () => {
      const transcript = media.createTranscript();
      for (const step of vector.steps) {
        if ('apply' in step)
          expect(
            transcript.apply(media.parseTranscriptSegment(media.buildTranscriptSegment(segment(step.apply)))),
          ).toBe(step.applied);
        else transcript.cut(cutRange(step.cut), step.positionUs === undefined ? undefined : Number(step.positionUs));
      }
      expect(transcript.lines).toEqual(vector.lines.map((line) => ({ ...segment(line), cut: line.cut })));
      for (const shown of vector.linesAt)
        expect(
          transcript.linesAt(shown.positionUs === null ? undefined : Number(shown.positionUs)).map((line) => line.seq),
        ).toEqual(shown.seqs.map(Number));
    });
  }
  for (const vector of vectors.transcriptCutErrors) {
    it(`rejects transcript cut ${vector.name}`, () =>
      expect(() =>
        media
          .createTranscript()
          .cut(cutRange(vector.cut), vector.positionUs === undefined ? undefined : Number(vector.positionUs)),
      ).toThrow(RangeError));
  }
  for (const vector of vectors.opusPacketDurations) {
    it(`Opus packet duration ${vector.name}`, () =>
      expect(media.opusPacketDurationUs(bytes(vector.packet))).toBe(
        vector.durationUs === null ? undefined : Number(vector.durationUs),
      ));
  }
  for (const vector of vectors.urls) {
    it(`URL ${vector.name}`, () =>
      expect(media.composeMoqSource(vector.origin, vector.namespace, vector)).toBe(vector.url));
  }
  for (const vector of vectors.urlErrors) {
    it(`rejects URL ${JSON.stringify(vector)}`, () =>
      expect(() => media.composeMoqSource(vector.origin, vector.namespace)).toThrow());
  }
  for (const vector of vectors.h264) {
    it(`AVC codec string ${vector.name}`, () => {
      expect(media.avcCodecString(bytes(vector.avcc))).toBe(vector.codec);
    });
  }
});

it.each([
  [-1, 1000000],
  [0, 0],
  [0, -1],
  [2 ** 53, 1000000],
  [2 ** 53 - 1, 2 ** 53 - 1],
])('rejects LOC timestamp %s and timescale %s', (timestamp, timescale) => {
  expect(() => media.locProperties(timestamp, { timescale })).toThrow();
});
it.each(['', '0142', '0242c014'])('rejects invalid avcC header %s', (record) => {
  expect(() => media.avcCodecString(bytes(record))).toThrow();
});
it('rejects a catalog payload that is not UTF-8', () => {
  const payload = new Uint8Array([
    ...new TextEncoder().encode('{"version":"draft-01","tracks":[],"x":"'),
    0xff,
    0x22,
    0x7d,
  ]);
  expect(() => media.parseMsfCatalog(payload, { catalogNamespace: ['room'] })).toThrow();
});
it('pins every media constant', () => {
  const spec = JSON.parse(readFileSync(new URL('../../spec/protocol.json', import.meta.url), 'utf8')) as {
    media: unknown;
  };
  expect(spec.media).toEqual({
    locDocument: media.LOC_DOCUMENT,
    msfDocument: media.MSF_DOCUMENT,
    catalogVersion: media.MSF_CATALOG_VERSION,
    defaultTimescale: media.MICROSECONDS_PER_SECOND,
    tracks: {
      catalog: media.CATALOG_TRACK,
      video: media.VIDEO_TRACK,
      audio: media.AUDIO_TRACK,
      mediaTimeline: media.MEDIA_TIMELINE_TRACK,
      interrupt: media.INTERRUPT_TRACK,
      transcript: media.TRANSCRIPT_TRACK,
    },
    properties: {
      timestamp: media.LOC_TIMESTAMP,
      timescale: media.LOC_TIMESCALE,
      videoConfig: media.LOC_VIDEO_CONFIG,
      audioConfig: media.LOC_AUDIO_CONFIG,
    },
  });
});

describe('MsfCatalogTrack', () => {
  const catalog = new TextEncoder().encode(
    JSON.stringify({
      version: 'draft-01',
      tracks: [
        { name: 'video', role: 'video', codec: 'vp8', width: 640 },
        { name: 'audio', role: 'audio', codec: 'opus', samplerate: 48_000 },
        { name: 'uncoded', role: 'video' },
      ],
    }),
  );
  const { tracks } = media.parseMsfCatalog(catalog, { catalogNamespace: ['room'] });

  it('narrows on kind to a track that has a codec', () => {
    expect(tracks.map(({ kind, role }) => [kind, role])).toEqual([
      ['video', 'video'],
      ['audio', 'audio'],
      ['other', 'video'],
    ]);
    const [track] = tracks;
    if (track?.kind === 'video') {
      expectTypeOf(track).toEqualTypeOf<media.MsfVideoCatalogTrack>();
      expectTypeOf(track.codec).toEqualTypeOf<string>();
    }
    if (track?.kind === 'audio') expectTypeOf(track.codec).toEqualTypeOf<string>();
    if (track?.kind === 'other') expectTypeOf(track.codec).toEqualTypeOf<string | undefined>();
    expectTypeOf(tracks.find((candidate) => candidate.kind === 'video')).toEqualTypeOf<
      media.MsfVideoCatalogTrack | undefined
    >();
  });

  it('does not narrow on role, which a track without a codec may also declare', () => {
    const [track] = tracks;
    if (track?.role === 'video') {
      // @ts-expect-error role 'video' includes an 'other' track without a codec.
      expectTypeOf(track.codec).toEqualTypeOf<string>();
    }
  });

  it("reads a field of any role's without narrowing", () => {
    expectTypeOf<media.MsfCatalogTrack['width']>().toEqualTypeOf<number | undefined>();
    expectTypeOf<media.MsfCatalogTrack['samplerate']>().toEqualTypeOf<number | undefined>();
    expectTypeOf<media.MsfCatalogTrack['codec']>().toEqualTypeOf<string | undefined>();
  });
});

describe('findReplacementTrack', () => {
  const track = (name: string, extra: Partial<media.MsfOtherCatalogTrack> = {}): media.MsfOtherCatalogTrack => ({
    kind: 'other',
    namespace: ['room'],
    name,
    packaging: 'loc',
    isLive: true,
    role: 'audio',
    renderGroup: 1,
    ...extra,
  });
  const ungrouped = (name: string): media.MsfOtherCatalogTrack => ({
    kind: 'other',
    namespace: ['room'],
    name,
    packaging: 'loc',
    isLive: true,
    role: 'audio',
  });
  const current = track('audio');

  it('finds nothing while the catalog still lists the track', () => {
    expect(media.findReplacementTrack(current, [track('audio'), track('audio-2')])).toBeUndefined();
  });

  it('finds the track listed in its place, with the same role and render group', () => {
    const replacement = track('audio-2');
    expect(media.findReplacementTrack(current, [track('video', { role: 'video' }), replacement])).toBe(replacement);
  });

  it('takes the first of several candidates', () => {
    const [first, second] = [track('audio-2'), track('audio-3')];
    expect(media.findReplacementTrack(current, [first, second])).toBe(first);
  });

  it('finds nothing when the other tracks differ in role, render group or namespace, or there are none', () => {
    expect(media.findReplacementTrack(current, [track('video', { role: 'video' })])).toBeUndefined();
    expect(media.findReplacementTrack(current, [track('speech', { renderGroup: 2 })])).toBeUndefined();
    expect(media.findReplacementTrack(current, [ungrouped('speech')])).toBeUndefined();
    expect(media.findReplacementTrack(current, [track('audio-2', { namespace: ['other'] })])).toBeUndefined();
    expect(media.findReplacementTrack(current, [track('audio-2', { namespace: ['room', 'x'] })])).toBeUndefined();
    expect(media.findReplacementTrack(current, [])).toBeUndefined();
  });

  it('does not count a track of the same name in another namespace as the current track still listed', () => {
    const replacement = track('audio-2');
    expect(media.findReplacementTrack(current, [track('audio', { namespace: ['other'] }), replacement])).toBe(
      replacement,
    );
  });

  it('matches a track without a render group to another without one', () => {
    const noGroup = ungrouped('audio');
    const replacement = ungrouped('audio-2');
    expect(media.findReplacementTrack(noGroup, [replacement])).toBe(replacement);
  });

  const catalogTrack = (raw: RawReplacementTrack): media.MsfOtherCatalogTrack => ({
    kind: 'other',
    packaging: 'loc',
    isLive: true,
    ...raw,
  });
  it.each(vectors.trackReplacements.map((vector) => [vector.name, vector] as const))('vector: %s', (_, vector) => {
    const tracks = vector.tracks.map(catalogTrack);
    const found = media.findReplacementTrack(catalogTrack(vector.current), tracks);
    expect(found).toBe(vector.replacement === null ? undefined : tracks[vector.replacement]);
  });
});

describe('video orientation in the catalog', () => {
  const namespace = ['test'];
  const text = new TextDecoder();
  const upright = { codec: 'vp8', width: 64, height: 36 };
  const build = (video: Record<string, unknown>) =>
    media.buildMsfCatalog({ namespace, video: video as unknown as media.VideoTrackInfo });
  const buildViaMedia = (video: Record<string, unknown>) =>
    media.buildMsfCatalog({ namespace, media: [{ role: 'video', ...video } as unknown as media.MediaTrackInfo] });
  interface VideoEntry {
    role: string;
    rotation?: unknown;
    flip?: unknown;
  }
  const videoEntry = (bytes: Uint8Array) =>
    (JSON.parse(text.decode(bytes)) as { tracks: VideoEntry[] }).tracks.find(
      (entry) => entry.role === 'video',
    ) as VideoEntry;
  const parsedVideo = (bytes: Uint8Array) =>
    media.parseMsfCatalog(bytes, { catalogNamespace: namespace }).tracks.find((entry) => entry.kind === 'video');
  const builders = { video: build, media: buildViaMedia } as const;

  describe.each(Object.entries(builders))('through %s', (_, builder) => {
    it('emits rotation then flip after the other video fields, and parses them back', () => {
      const bytes = builder({ ...upright, framerate: 30, rotation: 90, flip: true });
      const entry = videoEntry(bytes);
      expect(Object.keys(entry).slice(-5)).toEqual(['width', 'height', 'framerate', 'rotation', 'flip']);
      expect(entry.rotation).toBe(90);
      expect(entry.flip).toBe(true);
      expect(text.decode(bytes)).toContain('"rotation":90,"flip":true');
      const parsed = parsedVideo(bytes);
      expect(parsed?.rotation).toBe(90);
      expect(parsed?.flip).toBe(true);
      expect(parsed?.width).toBe(64);
      expect(parsed?.height).toBe(36);
    });

    it('puts the fields after bitrate', () => {
      const keys = Object.keys(videoEntry(builder({ ...upright, bitrate: 1000, rotation: 270 })));
      expect(keys.slice(-3)).toEqual(['height', 'bitrate', 'rotation']);
      expect(Object.keys(videoEntry(builder({ ...upright, bitrate: 1000, flip: true }))).slice(-3)).toEqual([
        'height',
        'bitrate',
        'flip',
      ]);
    });

    it.each([90, 180, 270] as const)('keeps rotation %i alone, without a flip key', (rotation) => {
      const entry = videoEntry(builder({ ...upright, rotation }));
      expect(entry.rotation).toBe(rotation);
      expect('flip' in entry).toBe(false);
      expect(parsedVideo(builder({ ...upright, rotation }))?.rotation).toBe(rotation);
    });

    it('keeps a flip alone, without a rotation key', () => {
      const bytes = builder({ ...upright, flip: true });
      const entry = videoEntry(bytes);
      expect(entry.flip).toBe(true);
      expect('rotation' in entry).toBe(false);
      expect(parsedVideo(bytes)?.flip).toBe(true);
      expect(parsedVideo(bytes)?.rotation).toBeUndefined();
    });

    it('leaves out rotation 0 and flip false: the bytes are those of a track without them', () => {
      const plain = hex(builder(upright));
      expect(hex(builder({ ...upright, rotation: 0 }))).toBe(plain);
      expect(hex(builder({ ...upright, flip: false }))).toBe(plain);
      expect(hex(builder({ ...upright, rotation: 0, flip: false }))).toBe(plain);
      expect(text.decode(builder({ ...upright, rotation: 0, flip: false }))).not.toMatch(/rotation|flip/);
      const parsed = parsedVideo(builder({ ...upright, rotation: 0, flip: false }));
      expect(parsed?.rotation).toBeUndefined();
      expect(parsed?.flip).toBeUndefined();
    });

    it.each([45, -90, 360, 91, 0.5, 1.5, Number.NaN, '90', null])('throws for rotation %j', (rotation) => {
      expect(() => builder({ ...upright, rotation })).toThrow(
        'video rotation must be 0, 90, 180 or 270 and flip a boolean',
      );
    });

    it.each(['yes', 1, 0, null, 'true'])('throws for flip %j', (flip) => {
      expect(() => builder({ ...upright, flip })).toThrow(
        'video rotation must be 0, 90, 180 or 270 and flip a boolean',
      );
    });
  });

  it('gives the same bytes through video and through media', () => {
    const video = { ...upright, rotation: 180, flip: true };
    expect(hex(build(video))).toBe(hex(buildViaMedia(video)));
  });

  it('does not check an audio track for rotation or flip', () => {
    const bytes = media.buildMsfCatalog({
      namespace,
      media: [{ role: 'audio', codec: 'opus', rotation: 45, flip: 'yes' } as unknown as media.MediaTrackInfo],
    });
    expect(text.decode(bytes)).not.toMatch(/rotation|flip/);
  });

  describe('reading', () => {
    /** A catalog with one video track whose extra fields are as given. */
    const catalogWith = (fields: Record<string, unknown>) =>
      new TextEncoder().encode(
        JSON.stringify({
          version: 'draft-01',
          generatedAt: 1,
          tracks: [
            {
              namespace: 'test',
              name: 'video',
              packaging: 'loc',
              isLive: true,
              role: 'video',
              codec: 'vp8',
              width: 64,
              height: 36,
              ...fields,
            },
          ],
        }),
      );
    const read = (fields: Record<string, unknown>) => {
      const parsed = parsedVideo(catalogWith(fields));
      expect(parsed).toBeDefined();
      return parsed as media.MsfVideoCatalogTrack;
    };

    it.each([0, 90, 180, 270])('reads rotation %i', (rotation) => {
      expect(read({ rotation }).rotation).toBe(rotation);
    });

    it.each([45, -90, 360, 90.5, '90', null, true, [90], {}].map((value) => [value]))(
      'ignores rotation %j',
      (rotation) => {
        const track = read({ rotation });
        expect(track.rotation).toBeUndefined();
        expect(track.width).toBe(64);
        expect(track.height).toBe(36);
      },
    );

    it('reads flip true and flip false as declared', () => {
      expect(read({ flip: true }).flip).toBe(true);
      expect(read({ flip: false }).flip).toBe(false);
    });

    it.each(['yes', 'true', 1, 0, null, [], {}].map((value) => [value]))('ignores flip %j', (flip) => {
      expect(read({ flip }).flip).toBeUndefined();
    });

    it('keeps a good field beside an ignored one', () => {
      const track = read({ rotation: 45, flip: true });
      expect(track.rotation).toBeUndefined();
      expect(track.flip).toBe(true);
      const other = read({ rotation: 270, flip: 'yes' });
      expect(other.rotation).toBe(270);
      expect(other.flip).toBeUndefined();
    });

    it('reads neither from a track that declares neither', () => {
      const track = read({});
      expect('rotation' in track && track.rotation !== undefined).toBe(false);
      expect('flip' in track && track.flip !== undefined).toBe(false);
    });
  });
});

describe('catalog inputs that would publish a wrong catalog', () => {
  const namespace = ['test'];
  const tracksOf = (bytes: Uint8Array) =>
    (JSON.parse(new TextDecoder().decode(bytes)) as { tracks: Record<string, unknown>[] }).tracks;

  it('throws for H.264 without initData instead of leaving the track out', () => {
    expect(() =>
      media.buildMsfCatalog({ namespace, video: { codec: 'avc1.42E01F', width: 640, height: 360 } }),
    ).toThrow(TypeError);
    expect(() =>
      media.buildMsfCatalog({
        namespace,
        media: [{ role: 'video', codec: 'avc3.42E01F', initData: new Uint8Array() }],
      }),
    ).toThrow(TypeError);
  });

  it('gives only Opus the 48 kHz stereo defaults', () => {
    expect(tracksOf(media.buildMsfCatalog({ namespace, audio: {} }))[0]).toMatchObject({
      codec: 'opus',
      samplerate: 48000,
      channelConfig: '2',
    });
    expect(
      tracksOf(
        media.buildMsfCatalog({ namespace, audio: { codec: 'mp4a.40.2', samplerate: 44100, channelConfig: '1' } }),
      )[0],
    ).toMatchObject({ codec: 'mp4a.40.2', samplerate: 44100, channelConfig: '1' });
  });

  it('requires samplerate and channelConfig for any other audio codec, in the type and at run time', () => {
    // @ts-expect-error AAC has no defaults: samplerate and channelConfig are required.
    expect(() => media.buildMsfCatalog({ namespace, audio: { codec: 'mp4a.40.2' } })).toThrow(TypeError);
    // @ts-expect-error channelConfig is required for a codec other than Opus.
    expect(() => media.buildMsfCatalog({ namespace, audio: { codec: 'mp4a.40.2', samplerate: 44100 } })).toThrow(
      TypeError,
    );
    expect(() =>
      // @ts-expect-error the same holds in the media list.
      media.buildMsfCatalog({ namespace, media: [{ role: 'audio', codec: 'mp4a.40.2', channelConfig: '2' }] }),
    ).toThrow(TypeError);
  });
});
