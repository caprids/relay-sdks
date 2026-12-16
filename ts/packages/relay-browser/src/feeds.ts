import {
  audioDecoderConfigFromTrack,
  groupMsfTracks,
  type MsfAudioCatalogTrack,
  type MsfCatalogTrack,
  type MsfVideoCatalogTrack,
  videoDecoderConfigFromTrack,
} from '@caprid/moq-media';

/** A video track of a feed and the decoder config it plays with. */
export interface VideoChoice {
  readonly track: MsfVideoCatalogTrack;
  readonly config: VideoDecoderConfig;
}

/** An audio track of a feed and the decoder config it plays with. */
export interface AudioChoice {
  readonly track: MsfAudioCatalogTrack;
  readonly config: AudioDecoderConfig;
}

/** One feed as a catalog lists it: its render group's video alternates, which are its renditions, and its audio. */
export interface FeedLayout {
  readonly name: string;
  readonly renderGroup: number | undefined;
  readonly video: readonly VideoChoice[];
  readonly audio: AudioChoice | undefined;
}

/** The track names `main`'s tracks take, and the kinds a name's field can be. */
const KINDS = new Set(['video', 'audio']);

/**
 * The feed a track name belongs to under spec/media-layer.md's naming convention, or `undefined` when it does not
 * follow it: `video`, `audio` and their renditions and revisions are `main`'s; `F-video` and `F-audio` are `F`'s.
 */
export function feedOfTrackName(name: string): string | undefined {
  const fields = name.split('-');
  if (fields.length > 1 && /^\d+$/.test(fields.at(-1) as string)) fields.pop();
  if (KINDS.has(fields[0] as string)) return 'main';
  if (fields.length >= 2 && KINDS.has(fields[1] as string) && /^(?!\d+$)[a-z0-9]+$/.test(fields[0] as string)) {
    return fields[0];
  }
  return undefined;
}

function videoChoice(track: MsfVideoCatalogTrack): VideoChoice {
  return { track, config: videoDecoderConfigFromTrack(track) };
}

function audioChoice(track: MsfAudioCatalogTrack): AudioChoice | undefined {
  try {
    return { track, config: audioDecoderConfigFromTrack(track) };
  } catch {
    // A channel layout that is not a channel count: the feed still plays without its audio.
    return undefined;
  }
}

/**
 * A feed's name: the label its render group's tracks share, else the feed the names of its played `tracks` say, else
 * `undefined`.
 */
function feedName(group: readonly MsfCatalogTrack[], tracks: readonly MsfCatalogTrack[]): string | undefined {
  // A publisher may label each track for itself ("1080p", "English"): such labels name no feed.
  const labels = new Set(group.map((track) => track.label).filter(Boolean));
  if (labels.size === 1) return [...labels][0];
  return tracks.map((track) => feedOfTrackName(track.name)).find((name) => name !== undefined);
}

/**
 * The feeds a catalog lists, one per render group that has a video or an audio track with a codec, in order of each
 * group's first track. A feed's video is its first set of video alternates; its audio is its first audio track a
 * decoder can be configured for. A feed is named by the one `label` its tracks have, else by their names (see
 * {@link feedOfTrackName}), else `group-<renderGroup>`, and a name already taken gets its render group appended.
 */
export function feedsOf(tracks: readonly MsfCatalogTrack[]): FeedLayout[] {
  const byGroup = new Map<
    number | undefined,
    { all: MsfCatalogTrack[]; video?: MsfVideoCatalogTrack[]; audio?: MsfAudioCatalogTrack }
  >();
  for (const set of groupMsfTracks(tracks)) {
    const media = set.tracks.filter((track) => track.kind === 'video' || track.kind === 'audio');
    if (media.length === 0) continue;
    let feed = byGroup.get(set.renderGroup);
    if (!feed) {
      feed = { all: [] };
      byGroup.set(set.renderGroup, feed);
    }
    feed.all.push(...media);
    const video = media.filter((track): track is MsfVideoCatalogTrack => track.kind === 'video');
    if (video.length > 0 && !feed.video) feed.video = video;
    // The first audio track a decoder can be configured for: an alternate the browser cannot play does not hide the next.
    const audio = media.find(
      (track): track is MsfAudioCatalogTrack => track.kind === 'audio' && audioChoice(track) !== undefined,
    );
    if (audio && !feed.audio) feed.audio = audio;
  }
  const feeds: FeedLayout[] = [];
  const taken = new Set<string>();
  for (const [renderGroup, { all, video = [], audio }] of byGroup) {
    if (video.length === 0 && !audio) continue;
    const group = renderGroup ?? feeds.length;
    let name = feedName(all, [...video, ...(audio ? [audio] : [])]) ?? `group-${group}`;
    while (taken.has(name)) name = `${name}-${group}`;
    taken.add(name);
    feeds.push({
      name,
      renderGroup,
      video: video.map(videoChoice),
      audio: audio && audioChoice(audio),
    });
  }
  return feeds;
}

function sameNamespace(a: readonly string[], b: readonly string[]): boolean {
  return a.length === b.length && a.every((field, index) => field === b[index]);
}

/** Whether two catalog entries name the same track: its namespace and its name. */
export function sameTrack(a: MsfCatalogTrack, b: MsfCatalogTrack): boolean {
  return a.name === b.name && sameNamespace(a.namespace, b.namespace);
}

function sameBytes(a: Uint8Array | undefined, b: Uint8Array | undefined): boolean {
  if (!a || !b) return a === b;
  return a.length === b.length && a.every((byte, index) => byte === b[index]);
}

/** Whether two catalog entries of the same track decode with the same config. */
export function sameDecoding(a: MsfCatalogTrack, b: MsfCatalogTrack): boolean {
  return (
    a.codec === b.codec &&
    a.width === b.width &&
    a.height === b.height &&
    a.rotation === b.rotation &&
    a.flip === b.flip &&
    a.samplerate === b.samplerate &&
    a.channelConfig === b.channelConfig &&
    sameBytes(a.initData, b.initData)
  );
}
