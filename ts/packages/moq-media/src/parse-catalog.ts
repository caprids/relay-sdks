// biome-ignore-all lint/complexity/useLiteralKeys: TypeScript requires bracket access for index signatures.
/** Independent MSF catalog reader, extracted from Video.js parse-catalog.ts. */
function isString(value: unknown): value is string {
  return typeof value === 'string';
}
function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
function pruneUndefined<T extends object>(value: T): { [K in keyof T]?: Exclude<T[K], undefined> } {
  return Object.fromEntries(Object.entries(value).filter(([, entry]) => entry !== undefined)) as {
    [K in keyof T]?: Exclude<T[K], undefined>;
  };
}

/** The fields every track object of an independent MSF catalog (msf-01 §5.2) has, whatever its {@link MsfCatalogTrack.kind}. */
interface MsfCatalogTrackFields {
  /** Namespace tuple: the track's own slash-joined `namespace` split into fields, else the catalog track's. */
  namespace: string[];
  /** Track name, as declared. */
  name: string;
  /** Payload encapsulation as declared (`'loc'`, or e.g. moq-rs `'cmaf'`/`'legacy'`); `''` when absent. */
  packaging: string;
  /** `false` when absent. */
  isLive: boolean;
  /** Bits per second; integral values only. */
  bitrate?: number;
  /** Human-readable label (§5.2.10), as declared. `publishBroadcast` writes the track's feed name here. */
  label?: string;
  /** Render group (§5.2.11): tracks sharing one are meant to play together; integral values only. */
  renderGroup?: number;
  /** Alternate group (§5.2.12): tracks sharing one are alternate versions of one content; integral values only. */
  altGroup?: number;
  /** MIME type (§5.2.19), e.g. `'application/json'` on a media timeline track. */
  mimetype?: string;
  /** Names of the tracks this one depends on (§5.2.14), its string items only. */
  depends?: string[];
  /** Decoder init data, resolved from `initRef` through the catalog's inline `initDataList`. */
  initData?: Uint8Array;
}

/** The video fields of a catalog track, as `parseMsfCatalog` reads them. */
interface MsfVideoFields {
  /** Width in pixels; integral values only. */
  width?: number;
  /** Height in pixels; integral values only. */
  height?: number;
  /** Frames per second. */
  framerate?: number;
  /**
   * Clockwise degrees a player turns the decoded frame by to display it, before {@link flip}: the custom catalog field
   * `rotation` (spec/media-layer.md, "Video orientation"), read only when it is 0, 90, 180 or 270. Absent means 0.
   * `width` and `height` are the coded size: at 90 or 270 the frame is displayed `height` wide and `width` tall.
   */
  rotation?: 0 | 90 | 180 | 270;
  /**
   * Whether a player mirrors the frame horizontally after {@link rotation}: the custom catalog field `flip`, read only
   * when it is a boolean. Absent means false.
   */
  flip?: boolean;
}

/** The audio fields of a catalog track, as `parseMsfCatalog` reads them. */
interface MsfAudioFields {
  /** Audio sample rate in hertz; integral values only. */
  samplerate?: number;
  /** Channel config string, e.g. `'2'` or `'5.1'`. */
  channelConfig?: string;
}

/** The other role's fields, never set on a media track, so they can be read without narrowing first. */
type Absent<T> = { [K in keyof T]?: undefined };

/** A catalog track with role `'video'` and a codec: one a player can build a video decoder for. */
export interface MsfVideoCatalogTrack extends MsfCatalogTrackFields, MsfVideoFields, Absent<MsfAudioFields> {
  /** Which arm of {@link MsfCatalogTrack} this is. */
  kind: 'video';
  /** MSF role (§5.2.6). */
  role: 'video';
  /** WebCodecs registry codec string; never empty. */
  codec: string;
}

/** A catalog track with role `'audio'` and a codec: one a player can build an audio decoder for. */
export interface MsfAudioCatalogTrack extends MsfCatalogTrackFields, MsfAudioFields, Absent<MsfVideoFields> {
  /** Which arm of {@link MsfCatalogTrack} this is. */
  kind: 'audio';
  /** MSF role (§5.2.6). */
  role: 'audio';
  /** WebCodecs registry codec string; never empty. */
  codec: string;
}

/**
 * Any other catalog track: a data track, a track with another role or none, or a `'video'` or `'audio'` track that
 * declares no codec (or an empty one), which no decoder can be built for. Every field the reader understands is kept.
 */
export interface MsfOtherCatalogTrack extends MsfCatalogTrackFields, MsfVideoFields, MsfAudioFields {
  /** Which arm of {@link MsfCatalogTrack} this is. */
  kind: 'other';
  /** MSF role (§5.2.6) as declared, e.g. `'data'`; may be `'video'` or `'audio'` on a track without a codec. */
  role?: string;
  /** Codec string as declared. */
  codec?: string;
}

/**
 * One track object of an independent MSF catalog (msf-01 §5.2), as `parseMsfCatalog` reads it. Narrow on `kind`, not
 * `role`: a `'video'` or `'audio'` track that declares a codec is an {@link MsfVideoCatalogTrack} or
 * {@link MsfAudioCatalogTrack}, with the codec typed as present; every other track, including a media track without a
 * codec, is an {@link MsfOtherCatalogTrack} with its declared `role`.
 */
export type MsfCatalogTrack = MsfVideoCatalogTrack | MsfAudioCatalogTrack | MsfOtherCatalogTrack;

/** An independent MSF catalog (msf-01 §5.1), as `parseMsfCatalog` reads it. */
export interface MsfCatalog {
  /** The catalog's declared version: `'draft-01'`, or the lenient alias `'1'`. */
  version: string;
  /** Catalog generation time (§5.1.2), epoch milliseconds. */
  generatedAt?: number;
  /** `true` only when the catalog declares the broadcast complete (§5.1.3). */
  isComplete: boolean;
  /** The track entries that have a string `name`, in catalog order. */
  tracks: MsfCatalogTrack[];
}

/** Options for {@link parseMsfCatalog}. */
export interface ParseMsfCatalogOptions {
  /** Namespace of the catalog track itself — inherited by tracks that omit one (§5.2.2). */
  catalogNamespace: readonly string[];
}

function base64ToBytes(base64: string): Uint8Array {
  const binary = atob(base64);
  const bytes = new Uint8Array(binary.length);

  for (let i = 0; i < binary.length; i++) bytes[i] = binary.charCodeAt(i);

  return bytes;
}

/**
 * Split a catalog namespace string into its tuple fields. msf-01 does not say how a tuple is spelled in catalog
 * JSON; this dialect (Video.js, and `buildMsfCatalog`) joins the fields with `/`, which the builder therefore
 * rejects inside a field. Empty fields are dropped.
 */
function parseNamespaceString(namespace: string): string[] {
  return namespace.split('/').filter((field) => field.length > 0);
}

function parseInitDataList(raw: unknown): Map<string, Uint8Array> {
  const initData = new Map<string, Uint8Array>();

  if (!Array.isArray(raw)) return initData;

  for (const entry of raw) {
    if (!isPlainObject(entry)) continue;

    const { id, type, data } = entry;
    if (!isString(id) || !isString(data)) continue;

    if (type !== undefined && type !== 'inline') continue;

    initData.set(id, base64ToBytes(data));
  }

  return initData;
}

const number = (value: unknown): number | undefined => (typeof value === 'number' ? value : undefined);
/** Counts (pixels, bits per second, hertz, milliseconds) are read only when integral. */
const integer = (value: unknown): number | undefined => (Number.isInteger(value) ? (value as number) : undefined);
const string = (value: unknown): string | undefined => (isString(value) ? value : undefined);
const boolean = (value: unknown): boolean | undefined => (typeof value === 'boolean' ? value : undefined);
/** A video rotation is read only when it is a whole quarter turn, as the builder writes it. */
const rotation = (value: unknown): 0 | 90 | 180 | 270 | undefined =>
  value === 0 || value === 90 || value === 180 || value === 270 ? value : undefined;

function parseCatalogTrack(
  raw: Record<string, unknown>,
  catalogNamespace: readonly string[],
  initDataList: Map<string, Uint8Array>
): MsfCatalogTrack | null {
  const name = raw['name'];
  if (!isString(name)) return null;

  const initRef = string(raw['initRef']);
  const fields: MsfCatalogTrackFields = {
    namespace: isString(raw['namespace']) ? parseNamespaceString(raw['namespace']) : [...catalogNamespace],
    name,
    packaging: string(raw['packaging']) ?? '',
    isLive: raw['isLive'] === true,
    ...pruneUndefined({
      bitrate: integer(raw['bitrate']),
      label: string(raw['label']),
      renderGroup: integer(raw['renderGroup']),
      altGroup: integer(raw['altGroup']),
      mimetype: string(raw['mimetype']),
      depends: Array.isArray(raw['depends']) ? raw['depends'].filter(isString) : undefined,
      initData: initRef === undefined ? undefined : initDataList.get(initRef),
    }),
  };
  const video: MsfVideoFields = pruneUndefined({
    width: integer(raw['width']),
    height: integer(raw['height']),
    framerate: number(raw['framerate']),
    rotation: rotation(raw['rotation']),
    flip: boolean(raw['flip']),
  });
  const audio: MsfAudioFields = pruneUndefined({
    samplerate: integer(raw['samplerate']),
    channelConfig: string(raw['channelConfig']),
  });
  const role = string(raw['role']);
  const codec = string(raw['codec']);

  // A media track is typed as one only when a decoder can be built for it; without a codec it is kept as 'other'.
  if (codec) {
    if (role === 'video') return { kind: 'video', ...fields, role, codec, ...video };
    if (role === 'audio') return { kind: 'audio', ...fields, role, codec, ...audio };
  }
  return { kind: 'other', ...fields, ...pruneUndefined({ role, codec }), ...video, ...audio };
}

// §5.1.1: a subscriber MUST NOT parse a catalog version it does not understand. Versions follow the 'draft-XX'
// convention; the bare '1' is a lenient alias deployed producers emit.
const SUPPORTED_MSF_VERSIONS = new Set(['draft-01', '1']);

/**
 * Read an independent MSF catalog object's payload into its track descriptions.
 *
 * Throws on a payload that is not a UTF-8 JSON object, a missing or unsupported `version`, a missing `tracks` array,
 * or a delta update (`deltaUpdate`, not supported). Everything else is lenient, as msf-01 requires: unknown fields
 * and fields of the wrong type are ignored, track entries without a string `name` are skipped, and packaging is
 * returned as declared, not interpreted.
 */
export function parseMsfCatalog(payload: Uint8Array, options: ParseMsfCatalogOptions): MsfCatalog {
  const raw: unknown = JSON.parse(new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(payload));
  if (!isPlainObject(raw)) throw new Error('MSF catalog is not a JSON object');

  if (raw['deltaUpdate'] !== undefined) throw new Error('MSF delta updates are not supported');

  if (!isString(raw['version'])) throw new Error('MSF catalog is missing its version');

  if (!SUPPORTED_MSF_VERSIONS.has(raw['version'])) {
    throw new Error(`unsupported MSF catalog version ${raw['version']}`);
  }

  if (!Array.isArray(raw['tracks'])) throw new Error('MSF catalog is missing its tracks array');

  const initDataList = parseInitDataList(raw['initDataList']);
  const tracks = raw['tracks']
    .filter(isPlainObject)
    .map((entry) => parseCatalogTrack(entry, options.catalogNamespace, initDataList))
    .filter((track): track is MsfCatalogTrack => track !== null);

  const generatedAt = integer(raw['generatedAt']);

  return {
    version: raw['version'],
    ...(generatedAt === undefined ? {} : { generatedAt }),
    isComplete: raw['isComplete'] === true,
    tracks,
  };
}

/**
 * A set of catalog tracks a viewer picks one of: the members of one alternate group (§5.2.12) within one render group,
 * or a single track that names no alternate group.
 */
export interface MsfTrackGroup {
  /** The members' render group (§5.2.11), if declared. */
  renderGroup?: number;
  /** The members' alternate group, if declared. A group without one holds exactly one track. */
  altGroup?: number;
  /** The members, in catalog order. */
  tracks: MsfCatalogTrack[];
}

/**
 * Group catalog tracks into the sets a viewer picks one track from, in order of each set's first track: tracks
 * sharing a render group and an alternate group form one set, and every other track is a set of its own. A viewer
 * plays one track from each set of a render group, and moves between alternates with `want(..., { until })`.
 */
export function groupMsfTracks(tracks: readonly MsfCatalogTrack[]): MsfTrackGroup[] {
  const groups: MsfTrackGroup[] = [];
  const alternates = new Map<string, MsfTrackGroup>();

  for (const track of tracks) {
    const { renderGroup, altGroup } = track;
    const key = altGroup === undefined ? undefined : `${renderGroup ?? ''}/${altGroup}`;
    const existing = key === undefined ? undefined : alternates.get(key);
    if (existing) {
      existing.tracks.push(track);
      continue;
    }
    const group: MsfTrackGroup = { ...pruneUndefined({ renderGroup, altGroup }), tracks: [track] };
    groups.push(group);
    if (key !== undefined) alternates.set(key, group);
  }

  return groups;
}

/**
 * Return a track name's base name and revision. For example, `video-360p-2` is revision 2 of `video-360p`, and a name
 * without a trailing `-<n>` is revision 1 of itself.
 */
function trackRevision(name: string): { base: string; revision: bigint } {
  const match = /^(.+)-([0-9]+)$/s.exec(name);
  return match ? { base: match[1]!, revision: BigInt(match[2]!) } : { base: name, revision: 1n };
}

/**
 * The track in a newer catalog that replaces `current`, a track of an older one. A publisher that replaces a track
 * lists a new name in its place (msf-01 §5.3 says a changed track is a new Namespace|Name tuple), as a voice agent
 * does to interrupt its own reply. Returns `undefined` while the catalog still lists `current`'s namespace and name.
 * Otherwise, checks in this order:
 *
 * 1. the first track listed with `current`'s namespace and role whose name is `current`'s base name (its name without
 *    a trailing `-<n>`) followed by a higher revision, such as `video-360p` to `video-360p-2` or `audio-2` to `audio-3`;
 * 2. when `current` has no `altGroup`, the first track listed with `current`'s namespace, role and render group, for
 *    publishers that name replacements another way;
 * 3. otherwise `undefined`, meaning the track was removed rather than replaced. A rendition (a track with an
 *    `altGroup`) never resolves to a sibling.
 */
export function findReplacementTrack(
  current: MsfCatalogTrack,
  tracks: readonly MsfCatalogTrack[]
): MsfCatalogTrack | undefined {
  const here = tracks.filter(
    (track) =>
      track.namespace.length === current.namespace.length &&
      track.namespace.every((field, index) => field === current.namespace[index])
  );
  if (here.some((track) => track.name === current.name)) return undefined;
  const { base, revision } = trackRevision(current.name);
  const revised = here.find((track) => {
    if (track.role !== current.role) return false;
    const next = trackRevision(track.name);
    return next.base === base && next.revision > revision;
  });
  if (revised !== undefined || current.altGroup !== undefined) return revised;
  return here.find((track) => track.role === current.role && track.renderGroup === current.renderGroup);
}
