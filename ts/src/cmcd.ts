import {
  DIAGNOSTICS_TRACKS,
  type DiagnosticEvent,
  type Diagnostics,
  type DiagnosticsPublication,
  type DiagnosticsPublisher,
  diagnosticsPriority,
} from './client-diagnostics.js';
import { createUnwarnedFrameWriter } from './frame-writer.js';
import { encodeTelemetryJSON } from './payload.js';
import { DEFAULT_PUBLISHER_PRIORITY } from './validation.js';

/**
 * CMCD v2 (CTA-5004-B) on `diag.cmcd` (spec/behavior.md, "Client diagnostics", "CMCD"; TypeScript only): records in
 * the shape draft-wilaw-moq-cmcd-event-timeline-00 gives them, each group's payload an MSF Event Timeline (§8) array.
 * Derived from what a recorder already holds: its frame readers' `receive` sections, its audio inputs' `audio`
 * sections, its `page` section and its events.
 */

/** The CMCD events (`e`) the SDK can see, and so the ones {@link publishCmcd} sends. */
export type CmcdEventType =
  /** Time interval: every `intervalMs`. */
  | 't'
  /** Play state change: a remote track's `sta` changed. */
  | 'ps'
  /** Error: a want failed for good, or the connection ended with an error. */
  | 'e'
  /** Backgrounded: the page went to the background, or came back. */
  | 'b';

/**
 * A CMCD value in a record's `data`: a number for CTA-5004-B's Integer and Decimal, `true` for a Boolean, a string for
 * a String or a Token (its bare value, unquoted), and for an Inner List the list's Structured Field text, such as
 * `(5000;v)`.
 */
export type CmcdValue = number | string | boolean;

/** One CMCD record, as an MSF Event Timeline record with the `T` (wall clock) index. */
export interface CmcdRecord {
  /** When it was triggered: wall clock, milliseconds since the epoch. CMCD's `ts`, which `data` never carries. */
  T: number;
  /** The CMCD keys, in alphabetical order; `v` is always 2. */
  data: Record<string, CmcdValue>;
}

/** A remote media track as {@link PublishCmcdOptions.keys} sees it, for one record. */
export interface CmcdTrack {
  /** The record's `cid`: the namespace and the track, joined with `/`. */
  readonly cid: string;
  /** The namespace the reader's current subscription was made on, joined with `/`: the generation's, when following one. */
  readonly namespace: string;
  /** The track name. */
  readonly track: string;
  /** `a` for a reader with an audio input watched beside it, `v` otherwise. */
  readonly type: 'a' | 'v';
  /** The scope the reader reports under, such as `p2/audio`; empty for the recorder itself. */
  readonly scope: string;
  /** What triggered the record. */
  readonly event: CmcdEventType;
}

/** Options for {@link publishCmcd}, after draft-wilaw-moq-cmcd-event-timeline-00's `cmcdConfig`. */
export interface PublishCmcdOptions {
  /** The events that trigger records. A non-empty array; default all four, `['t', 'ps', 'e', 'b']`. */
  events?: readonly CmcdEventType[];
  /**
   * How often a `t` record goes, in milliseconds. Default 30000. Below 5000 counts as 5000, as the draft asks, so a
   * configuration cannot set the report rate high.
   */
  intervalMs?: number;
  /**
   * The keys records may carry. Default every key the SDK derives: `bg`, `bl`, `br`, `bs`, `bsa`, `bsd`, `bsda`,
   * `cid`, `dfa`, `ec`, `msd`, `mtp`, `sid`, `sn`, `st`, `sta`, `tbl`. `v` and `e` go in every record whatever the
   * list says, and a key CTA-5004-B requires beside an event too: `sta` with `ps`, `ec` with `e`. A key the draft
   * bans (`ab`, `d`, `ot`, `url` and the rest) is a RangeError. Application keys from `keys` must be listed too.
   */
  enabledKeys?: readonly string[];
  /** The session ID, `sid`: 1 to 64 characters. Default the recorder's `instance`. */
  sid?: string;
  /** Records to gather into one group before writing it. A positive integer; default one record per group. */
  batchCount?: number;
  /**
   * How long a group may gather records before it is written, in milliseconds, from its first record. A positive
   * integer. With `batchCount` too, a group is written when either is reached first.
   */
  batchIntervalMs?: number;
  /**
   * The Default Publisher Priority (0x0E) of `diag.cmcd`, an integer from 0 to 255, lower being more urgent. Default
   * 232: behind every media track and behind `diag.events` (224), ahead of `diag.stats` (240).
   */
  priority?: number;
  /**
   * Add keys to a track's record, or override the SDK's, such as a video freeze count the application keeps: return
   * the keys, `undefined` for a key to leave it out. Called synchronously for each record. `v`, `e`, `sn` and `sid`
   * stay the SDK's, and `sta` on a `ps` record and `ec` on an `e` record, left out, go back in. A value that is not a {@link CmcdValue}, or an application key that is neither one of the draft's
   * allowed keys nor a custom key (with a `-`, a string of at most 64 characters, as CTA-5004-B asks), is left out.
   */
  keys?(track: CmcdTrack): Readonly<Record<string, CmcdValue | undefined>> | undefined;
}

/** Keys draft-wilaw-moq-cmcd-event-timeline-00 (§3) bans: they carry HTTP request semantics. */
const BANNED_KEYS: ReadonlySet<string> = new Set([
  'ab',
  'cmsdd',
  'cmsds',
  'd',
  'dl',
  'h',
  'lab',
  'nor',
  'nr',
  'ot',
  'rc',
  'rtp',
  'sf',
  'smrt',
  'su',
  'tab',
  'ttfb',
  'ttfbb',
  'ttlb',
  'url',
  // `ts` is the record's `T`, never a key of its data.
  'ts',
]);

/** Keys the draft allows in a record, `v` included. */
const ALLOWED_KEYS: ReadonlySet<string> = new Set([
  'bl',
  'bg',
  'br',
  'bs',
  'bsa',
  'bsd',
  'bsda',
  'cen',
  'cid',
  'cs',
  'dfa',
  'e',
  'ec',
  'lb',
  'ltc',
  'msd',
  'mtp',
  'pb',
  'pr',
  'pt',
  'sid',
  'sn',
  'st',
  'sta',
  'tb',
  'tbl',
  'tpb',
  'v',
]);

/** Every key the SDK derives. */
const DEFAULT_KEYS: readonly string[] = [
  'bg',
  'bl',
  'br',
  'bs',
  'bsa',
  'bsd',
  'bsda',
  'cid',
  'dfa',
  'ec',
  'msd',
  'mtp',
  'sid',
  'sn',
  'st',
  'sta',
  'tbl',
];

const EVENT_TYPES: readonly CmcdEventType[] = ['t', 'ps', 'e', 'b'];
/** Keys an application's `keys` cannot set. */
const SDK_KEYS: ReadonlySet<string> = new Set(['v', 'e', 'sn', 'sid']);

const DEFAULT_INTERVAL_MS = 30_000;
/** The least `t` interval: the draft (§6) asks a client to coerce lower ones up. */
const MIN_INTERVAL_MS = 5_000;
/** Between a want's errors and those of the connection, the most error codes held for one record. */
const MAX_PENDING = 32;
/** How often the remote tracks are looked at while `diag.cmcd` has demand: play states and byte rates. */
const LOOK_MS = 1_000;
/** The window byte rates are measured over, and the least span that gives one. */
const RATE_WINDOW_MS = 10_000;
const RATE_MIN_SPAN_MS = 1_000;
/** A video track that has read no object for longer than this is rebuffering. */
const VIDEO_STALL_MS = 1_000;
/** The Default Publisher Priority of `diag.cmcd`, between `diag.events` (224) and `diag.stats` (240). */
const CMCD_PRIORITY = 232;
/** CTA-5004-B's longest `cid`. */
const MAX_CID = 128;

type PlayState = 's' | 'p' | 'r' | 'f';

/** What {@link publishCmcd} keeps of one remote track between looks. */
interface TrackState {
  cid: string;
  namespace: string;
  track: string;
  type: 'a' | 'v';
  scope: string;
  /** Cumulative payload bytes at each look, newest last, over the rate window. */
  samples: { at: number; bytes: number }[];
  objects: number;
  /** Error codes of the connection not yet in one of this track's records. */
  linkCodes: string[];
  sta: PlayState | undefined;
  /** The receive and audio sections at the last look. */
  receive: Record<string, unknown>;
  audio: Record<string, unknown> | undefined;
}

/** Starvations under one scope: counted since the session's start, each duration reported once. */
interface Starvations {
  count: number;
  totalMs: number;
  pending: number[];
}

/**
 * Publish CMCD v2 records on `diag.cmcd` of the publication, derived from what the recorder holds: one record per
 * remote media track (a frame reader that reads a want, with `cid` its namespace and track) at each trigger, or one
 * without `cid` while there is none. Nothing is sent while the relay has no subscription to the track. Each group
 * carries one record, or a batch, as an MSF Event Timeline array; group IDs start at 0. Publish it beside
 * {@link publishDiagnostics}, on the same publication.
 *
 * ```ts
 * const publication = publishCmcd(diagnostics, relay.publish(['diag', 'player', id, viewer]), {
 *   events: ['t', 'ps', 'e'],
 *   intervalMs: 10_000,
 * });
 * ```
 */
export function publishCmcd(
  diagnostics: Diagnostics,
  publisher: DiagnosticsPublisher,
  options: PublishCmcdOptions = {},
): DiagnosticsPublication {
  if (typeof options !== 'object' || options === null) throw new TypeError('options must be an object');
  const events = eventsOption(options.events);
  const intervalMs = intervalOption(options.intervalMs);
  const enabled = keysOption(options.enabledKeys);
  const sid = options.sid ?? diagnostics.instance;
  if (typeof sid !== 'string' || sid.length === 0 || sid.length > 64) {
    throw new TypeError('sid must be a string of 1 to 64 characters');
  }
  const batchCount = positiveInteger(options.batchCount, 'batchCount');
  const batchIntervalMs = positiveInteger(options.batchIntervalMs, 'batchIntervalMs');
  const priority = diagnosticsPriority(options.priority, CMCD_PRIORITY, 'priority');
  const appKeys = options.keys;
  if (appKeys !== undefined && typeof appKeys !== 'function') throw new TypeError('keys must be a function');

  const track = publisher.registerTrack({
    track: DIAGNOSTICS_TRACKS.cmcd,
    trackProperties: [{ type: DEFAULT_PUBLISHER_PRIORITY, value: priority }],
  });
  // Records carry no delivery timeout: a starvation's duration and an error code are reported once.
  const writer = createUnwarnedFrameWriter(track, { maxBacklog: 64 });

  const tracks = new Map<string, TrackState>();
  const gaps = new Map<string, Starvations>();
  const dropouts = new Map<string, Starvations>();
  /** Which cid each want reads, by the scope that reported it and its key. */
  const wantCids = new Map<string, string>();
  /**
   * Error codes not yet reported: a want's, by cid; the connection's, held by each track until its own record, and
   * here while there is no track, for the tracks the next look finds or else the next record without one.
   */
  const wantErrors = new Map<string, string[]>();
  let linkErrors: string[] = [];
  const linkError = (code: string) => {
    if (tracks.size === 0) pushCapped(linkErrors, code);
    for (const state of tracks.values()) pushCapped(state.linkCodes, code);
  };
  /** The cids whose want failed for good, until a want subscribes to one again. */
  const failed = new Set<string>();
  /** The session's first `first-object`: how long the first want took to its first object. */
  let mediaStartMs: number | undefined;
  let msdSent = false;
  let looked = false;
  let sn = 0;
  let batch: CmcdRecord[] = [];
  let batchTimer: ReturnType<typeof setTimeout> | undefined;
  let closed = false;

  const starvationsOf = (map: Map<string, Starvations>, scope: string) => {
    let found = map.get(scope);
    if (!found) {
      found = { count: 0, totalMs: 0, pending: [] };
      map.set(scope, found);
    }
    return found;
  };
  const pushCapped = (list: string[], code: string) => {
    if (list.includes(code)) return;
    list.push(code);
    if (list.length > MAX_PENDING) list.shift();
  };

  /** Take in one recorder event. Returns the trigger it makes, if any, and the cid it is for. */
  const consume = (event: DiagnosticEvent): { type: CmcdEventType; cid?: string } | undefined => {
    const scope = event.source ?? '';
    if (event.kind === 'arrival-gap' || event.kind === 'audio-dropout') {
      const ms = event['ms'];
      if (typeof ms !== 'number' || !Number.isFinite(ms)) return undefined;
      const starvation = starvationsOf(event.kind === 'arrival-gap' ? gaps : dropouts, scope);
      starvation.count++;
      starvation.totalMs += Math.round(ms);
      starvation.pending.push(Math.round(ms));
      if (starvation.pending.length > MAX_PENDING) starvation.pending.shift();
      return undefined;
    }
    if (event.kind === 'want') {
      const key = `${scope}\u0000${String(event['want'])}`;
      const what = event['what'];
      if (what === 'subscribed' && typeof event['namespace'] === 'string' && typeof event['track'] === 'string') {
        const cid = cidOf(event['namespace'], event['track']);
        wantCids.set(key, cid);
        failed.delete(cid);
      } else if (what === 'switched' && typeof event['to'] === 'string') {
        const cid = event['to'].slice(-MAX_CID);
        wantCids.set(key, cid);
        failed.delete(cid);
      } else if (what === 'first-object' && mediaStartMs === undefined && typeof event['firstObjectMs'] === 'number') {
        mediaStartMs = Math.round(event['firstObjectMs']);
      } else if (what === 'error') {
        const cid = wantCids.get(key);
        const code = typeof event['code'] === 'string' ? event['code'] : 'error';
        if (cid === undefined) {
          linkError(code);
          return { type: 'e' };
        }
        let list = wantErrors.get(cid);
        if (!list) {
          list = [];
          wantErrors.set(cid, list);
        }
        pushCapped(list, code);
        failed.add(cid);
        return { type: 'e', cid };
      }
      return undefined;
    }
    if (event.kind === 'link' && typeof event['error'] === 'string') {
      linkError(typeof event['code'] === 'string' ? event['code'] : 'error');
      return { type: 'e' };
    }
    if (event.kind === 'page' && (event['what'] === 'hidden' || event['what'] === 'visible')) return { type: 'b' };
    return undefined;
  };
  // What the recorder already holds counts: starvations since the session's start, errors not yet reported.
  for (const event of diagnostics.events()) consume(event);

  /** Look at the recorder now: the remote tracks, their byte counts and play states. Returns the snapshot. */
  const look = () => {
    const now = performance.now();
    const snapshot = diagnostics.snapshot();
    const seen = new Set<string>();
    const changed: TrackState[] = [];
    for (const [name, value] of Object.entries(snapshot)) {
      if (name !== 'receive' && !name.endsWith('.receive')) continue;
      if (typeof value !== 'object' || value === null) continue;
      const receive = value as Record<string, unknown>;
      const { namespace, track: trackName } = receive;
      if (typeof namespace !== 'string' || typeof trackName !== 'string') continue;
      const scope = name === 'receive' ? '' : name.slice(0, -'.receive'.length);
      const audioValue = snapshot[scope === '' ? 'audio' : `${scope}.audio`];
      const audio =
        typeof audioValue === 'object' && audioValue !== null ? (audioValue as Record<string, unknown>) : undefined;
      const objects = finite(receive['objects']) ?? 0;
      const bytes = finite(receive['bytes']) ?? 0;
      const cid = cidOf(namespace, trackName);
      let state = tracks.get(scope);
      if (!state || state.cid !== cid || bytes < (state.samples.at(-1)?.bytes ?? 0)) {
        // A move or a new reader under the same scope: the codes the scope's track still holds go with it.
        state = {
          cid,
          namespace,
          track: trackName,
          type: 'v',
          scope,
          samples: [],
          objects,
          linkCodes: state ? state.linkCodes : [],
          sta: undefined,
          receive,
          audio,
        };
        tracks.set(scope, state);
      }
      seen.add(scope);
      state.type = audio ? 'a' : 'v';
      state.receive = receive;
      state.audio = audio;
      state.objects = objects;
      // Only samples inside the window: after a stretch without demand, unlooked at, the rate starts again.
      while (state.samples.length > 0 && (state.samples[0] as { at: number }).at < now - RATE_WINDOW_MS) {
        state.samples.shift();
      }
      state.samples.push({ at: now, bytes });
      const sta = failed.has(cid) ? 'f' : playState(state);
      if (sta !== state.sta && (state.sta !== undefined || looked)) changed.push(state);
      state.sta = sta;
    }
    for (const scope of [...tracks.keys()]) if (!seen.has(scope)) tracks.delete(scope);
    // The connection's codes from while there was no track go to the tracks found now, once.
    if (linkErrors.length > 0 && tracks.size > 0) {
      for (const state of tracks.values()) for (const code of linkErrors) pushCapped(state.linkCodes, code);
      linkErrors = [];
    }
    looked = true;
    return { snapshot, changed };
  };

  /** The byte rate of a track over the window, in kilobits per second, or `undefined` before a second of samples. */
  const kbps = (state: TrackState): number | undefined => {
    const first = state.samples[0];
    const last = state.samples.at(-1);
    if (!first || !last || last.at - first.at < RATE_MIN_SPAN_MS) return undefined;
    // Bytes per millisecond, times 8, is kilobits per second.
    return ((last.bytes - first.bytes) * 8) / (last.at - first.at);
  };

  /**
   * The record for one track; or, when `state` is absent, for the session, or for `cid` alone (a want that failed and
   * whose reader is gone).
   */
  const recordFor = (
    T: number,
    type: CmcdEventType,
    state: TrackState | undefined,
    snapshot: Record<string, unknown>,
    throughput: string | undefined,
    cid?: string,
  ): CmcdRecord => {
    const derived: Record<string, CmcdValue> = { st: 'll', sid };
    if (throughput !== undefined) derived['mtp'] = throughput;
    if (backgrounded(snapshot)) derived['bg'] = true;
    if (mediaStartMs !== undefined && !msdSent) derived['msd'] = mediaStartMs;
    const codes = state ? [...state.linkCodes] : [...linkErrors];
    if (state) {
      derived['cid'] = state.cid;
      const token = state.type;
      if (state.sta !== undefined) derived['sta'] = state.sta;
      const rate = kbps(state);
      // Nothing arrived in the window says nothing of the encoded bitrate.
      if (rate !== undefined && rate > 0) derived['br'] = `(${Math.round(rate)};${token})`;
      if (state.audio) {
        const buffered = finite(state.audio['bufferedUs']);
        if (buffered !== undefined) derived['bl'] = `(${hundreds(buffered / 1000)};a)`;
        const target = finite(state.audio['jitterTargetUs']);
        if (target !== undefined) derived['tbl'] = `(${hundreds(target / 1000)};a)`;
      } else {
        const sequencer = state.receive['sequencer'];
        if (typeof sequencer === 'object' && sequencer !== null) {
          const { late, behind } = sequencer as Record<string, unknown>;
          derived['dfa'] = (finite(late) ?? 0) + (finite(behind) ?? 0);
        }
      }
      const starvation = (token === 'a' ? dropouts : gaps).get(state.scope);
      if (starvation && starvation.count > 0) {
        derived['bsa'] = `(${starvation.count};${token})`;
        derived['bsda'] = `(${starvation.totalMs};${token})`;
        if (starvation.pending.length > 0) {
          derived['bsd'] = `(${starvation.pending.map((ms) => `${ms};${token}`).join(' ')})`;
        }
      }
      if (state.sta === 'r' || (starvation?.pending.length ?? 0) > 0) derived['bs'] = true;
      for (const code of wantErrors.get(state.cid) ?? []) if (!codes.includes(code)) codes.push(code);
    } else if (cid !== undefined) {
      derived['cid'] = cid;
      if (failed.has(cid)) derived['sta'] = 'f';
      for (const code of wantErrors.get(cid) ?? []) if (!codes.includes(code)) codes.push(code);
    }
    if (codes.length > 0) derived['ec'] = `(${codes.map(sfString).join(' ')})`;

    const data: Record<string, CmcdValue> = {};
    for (const [key, value] of Object.entries(derived)) if (enabled.has(key)) data[key] = value;
    if (state && appKeys) {
      let added: Readonly<Record<string, CmcdValue | undefined>> | undefined;
      try {
        const { cid: trackCid, namespace, track: trackName, type: token, scope } = state;
        added = appKeys({ cid: trackCid, namespace, track: trackName, type: token, scope, event: type });
      } catch (error) {
        // biome-ignore lint/suspicious/noConsole: the application's callback failed and has no caller to report to
        console.error(new Error('A CMCD keys callback threw; the record goes without its keys', { cause: error }));
      }
      if (typeof added === 'object' && added !== null) {
        for (const [key, value] of Object.entries(added)) {
          if (SDK_KEYS.has(key) || !enabled.has(key)) continue;
          if (value === undefined) delete data[key];
          else if (appValue(key, value)) data[key] = value;
        }
      }
    }
    // CTA-5004-B: `e` on every event report, `sta` with `ps`, `ec` with `e`; the draft: `v` on every record.
    data['e'] = type;
    data['v'] = 2;
    // An application's own value stands; one it left out is put back, since CTA-5004-B requires it.
    if (type === 'ps' && data['sta'] === undefined && derived['sta'] !== undefined) data['sta'] = derived['sta'];
    if (type === 'e' && data['ec'] === undefined && derived['ec'] !== undefined) data['ec'] = derived['ec'];
    if (enabled.has('sn')) data['sn'] = sn;
    sn++;
    // Once per session ID: on this record, and no other.
    if ('msd' in data) msdSent = true;
    return { T, data: sorted(data) };
  };

  const write = (records: CmcdRecord[]) => {
    // The writer reports what became of the group; a closed writer's rejection only means publishing has stopped.
    writer.write({ payload: encodeTelemetryJSON(records), key: true }).catch(() => {});
  };
  const flush = () => {
    if (batchTimer !== undefined) clearTimeout(batchTimer);
    batchTimer = undefined;
    if (batch.length > 0 && !closed && track.hasDemand) write(batch);
    batch = [];
  };
  const emit = (records: CmcdRecord[]) => {
    if (batchCount === undefined && batchIntervalMs === undefined) {
      for (const record of records) write([record]);
      return;
    }
    batch.push(...records);
    let wrote = false;
    if (batchCount !== undefined) {
      while (batch.length >= batchCount) {
        write(batch.splice(0, batchCount));
        wrote = true;
      }
    }
    // A group written ends its interval: what is left starts a group of its own, timed from now.
    if (wrote || batch.length === 0) {
      if (batchTimer !== undefined) clearTimeout(batchTimer);
      batchTimer = undefined;
    }
    if (batch.length > 0 && batchIntervalMs !== undefined && batchTimer === undefined) {
      batchTimer = setTimeout(flush, batchIntervalMs);
    }
  };

  /** Records for a trigger: one per remote track (or for `only`), or one for the session while there is none. */
  const trigger = (
    type: CmcdEventType,
    only?: { cid?: string; states?: TrackState[] },
    seen?: ReturnType<typeof look>,
  ) => {
    if (closed || !track.hasDemand || !events.has(type)) return;
    const view = seen ?? look();
    const { snapshot } = view;
    const T = Date.now();
    const all = [...tracks.values()];
    const chosen = only?.states ?? (only?.cid === undefined ? all : all.filter((state) => state.cid === only.cid));
    // Measured throughput: what arrived, summed by type over every remote track that has a rate yet.
    const sums = new Map<'v' | 'a', number>();
    for (const state of all) {
      const rate = kbps(state);
      if (rate !== undefined) sums.set(state.type, (sums.get(state.type) ?? 0) + rate);
    }
    const measured = (['v', 'a'] as const).filter((token) => sums.has(token));
    const throughput =
      measured.length > 0
        ? `(${measured.map((token) => `${hundreds(sums.get(token) ?? 0)};${token}`).join(' ')})`
        : undefined;
    let records: CmcdRecord[];
    if (chosen.length > 0) records = chosen.map((state) => recordFor(T, type, state, snapshot, throughput));
    else if (only?.states) records = [];
    else records = [recordFor(T, type, undefined, snapshot, throughput, only?.cid)];
    if (records.length === 0) return;
    // Reported once: starvation durations and errors for the tracks that had a record, the connection's for all.
    for (const state of chosen) {
      (state.type === 'a' ? dropouts : gaps).get(state.scope)?.pending.splice(0);
      wantErrors.delete(state.cid);
    }
    if (only?.cid !== undefined) wantErrors.delete(only.cid);
    for (const state of chosen) state.linkCodes = [];
    // Each track holds the connection's codes itself; these went in the record without one.
    if (chosen.length === 0) linkErrors = [];
    emit(records);
    // A change this trigger's own look saw first is still a ps, after its records.
    if (type !== 'ps' && !seen && view.changed.length > 0) trigger('ps', { states: view.changed }, view);
  };

  const unlisten = diagnostics.listen((event) => {
    const made = consume(event);
    if (!made || closed) return;
    // Out of the recorder's call: a record reads every section, and an event may be recorded from inside one.
    queueMicrotask(() => trigger(made.type, made.cid === undefined ? undefined : { cid: made.cid }));
  });
  const changes = track.demandChanges();
  const watching = (async () => {
    for await (const demanded of changes) {
      if (!demanded) {
        batch = [];
        if (batchTimer !== undefined) clearTimeout(batchTimer);
        batchTimer = undefined;
      }
    }
  })().catch(() => {});
  const looking = setInterval(() => {
    if (closed || !track.hasDemand) return;
    const seen = look();
    if (seen.changed.length > 0) trigger('ps', { states: seen.changed }, seen);
  }, LOOK_MS);
  const interval = setInterval(() => trigger('t'), intervalMs);

  return {
    async close() {
      if (closed) return;
      closed = true;
      clearInterval(looking);
      clearInterval(interval);
      if (batchTimer !== undefined) clearTimeout(batchTimer);
      unlisten();
      await changes.return?.();
      await watching;
      await writer.close();
      track.close();
    },
  };
}

/** A track's play state now, from its audio input when it has one, else from its reader's arrivals. */
function playState(state: TrackState): PlayState {
  if (state.audio) {
    if (state.audio['playing'] === true) return 'p';
    return (finite(state.audio['playStarts']) ?? 0) > 0 ? 'r' : 's';
  }
  if (state.objects === 0) return 's';
  const since = finite(state.receive['sinceObjectMs']);
  return since !== undefined && since > VIDEO_STALL_MS ? 'r' : 'p';
}

/** Whether a `page` section says the page is hidden. */
function backgrounded(snapshot: Record<string, unknown>): boolean {
  for (const [name, value] of Object.entries(snapshot)) {
    if (name !== 'page' && !name.endsWith('.page')) continue;
    if (typeof value === 'object' && value !== null && (value as { visibility?: unknown }).visibility === 'hidden') {
      return true;
    }
  }
  return false;
}

/** A content ID: the namespace and the track joined with `/`, its last 128 characters when longer. */
function cidOf(namespace: string, track: string): string {
  return `${namespace}/${track}`.slice(-MAX_CID);
}

function finite(value: unknown): number | undefined {
  return typeof value === 'number' && Number.isFinite(value) ? value : undefined;
}

/** Rounded to the nearest 100, as CTA-5004-B asks of `bl`, `tbl` and `mtp`. */
function hundreds(value: number): number {
  return Math.round(value / 100) * 100;
}

/** A Structured Field String (RFC 8941 §3.3.3): quoted, with `"` and `\` escaped. */
function sfString(value: string): string {
  return `"${value.replace(/[\\"]/g, (match) => `\\${match}`)}"`;
}

function sorted(data: Record<string, CmcdValue>): Record<string, CmcdValue> {
  return Object.fromEntries(Object.entries(data).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)));
}

/** Whether an application's value may go in a record under `key`. */
function appValue(key: string, value: unknown): value is CmcdValue {
  if (BANNED_KEYS.has(key)) return false;
  if (!ALLOWED_KEYS.has(key)) return key.includes('-') && typeof value === 'string' && value.length <= 64;
  if (typeof value === 'number') return Number.isFinite(value);
  return typeof value === 'string' || typeof value === 'boolean';
}

function eventsOption(value: unknown): ReadonlySet<CmcdEventType> {
  if (value === undefined) return new Set(EVENT_TYPES);
  if (!Array.isArray(value) || value.length === 0) throw new TypeError('events must be a non-empty array');
  for (const type of value) {
    if (!EVENT_TYPES.includes(type)) {
      throw new RangeError(`events must be among ${EVENT_TYPES.join(', ')}: the SDK cannot see ${String(type)}`);
    }
  }
  return new Set(value as CmcdEventType[]);
}

function intervalOption(value: unknown): number {
  if (value === undefined) return DEFAULT_INTERVAL_MS;
  if (typeof value !== 'number' || !Number.isFinite(value) || value <= 0 || value > 2_147_483_647) {
    throw new RangeError('intervalMs must be a positive number of milliseconds, at most 2147483647');
  }
  return Math.max(MIN_INTERVAL_MS, Math.round(value));
}

function keysOption(value: unknown): ReadonlySet<string> {
  if (value === undefined) return new Set(DEFAULT_KEYS);
  if (!Array.isArray(value) || value.some((key) => typeof key !== 'string')) {
    throw new TypeError('enabledKeys must be an array of strings');
  }
  const banned = value.filter((key) => BANNED_KEYS.has(key));
  if (banned.length > 0) throw new RangeError(`enabledKeys has keys the draft bans: ${banned.join(', ')}`);
  return new Set(value as string[]);
}

function positiveInteger(value: unknown, name: string): number | undefined {
  if (value === undefined) return undefined;
  if (!Number.isSafeInteger(value) || (value as number) < 1 || (value as number) > 2_147_483_647) {
    throw new RangeError(`${name} must be an integer from 1 to 2147483647`);
  }
  return value as number;
}
