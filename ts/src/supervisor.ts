/**
 * The one supervision loop every supervised connection runs: one connection at a time, replaced with backoff whenever
 * it ends, and replaced make-before-break before its credential expires. Each connection is a generation. What it
 * carries moves with it: every publication's tracks (registered once, rebound to each generation's namespace, or to
 * the same namespace on every connection for a publication that keeps its root) and, on
 * a connection that subscribes, every want and publishing-roots view. `connectSupervisedRelay`,
 * `connectSupervisedPublisher` and `connectSupervisedSubscriber` are views over this loop that differ only in the
 * connection they open. See spec/behavior.md, "Supervised connections".
 */
import type { Goaway } from '@caprid/moq-core';
import type { Diagnostics } from './client-diagnostics.js';
import type { RelaySubscriber } from './connect.js';
import type {
  ConnectRelayOptions,
  DialReport,
  RelayCredential,
  RelaySessionHooks,
  TransportFraming,
} from './connect-session.js';
import { assertTimeoutMs, onSessionGoaway, reportDial, reportEndpoint } from './connect-session.js';
import { linkDiagnostics } from './diagnostics-report.js';
import { createDiscoveryIndex, DISCOVERY_CAPACITY } from './discovery.js';
import { RelayError } from './errors.js';
import type { RegisterTrackOptions, RelayPublication, RelayTrackWriter } from './publish.js';
import { endpointUrl } from './room-endpoint.js';
import type { Connection } from './supervised-subscriber.js';
import { idle, SupervisedTrack, type TrackGeneration } from './supervised-track.js';
import {
  backoffDelay,
  goawayPacer,
  goawaySpreadDelay,
  isSetupFailure,
  newGeneration,
  ROTATION_OVERLAP_MS,
  rotationDeadline,
  rotationDue,
  type SupervisedStatus,
  sleep,
} from './supervision.js';
import { type RegisterTrack, typedRegister } from './typed-track.js';
import { trackName, trackPropertyPairs } from './validation.js';

/** One connection as a supervisor sees it, whatever opened it. */
/** A publication on one connection, as supervised tracks use it: they register by name on each generation. */
type GenerationPublication = Pick<RelayPublication, 'closed' | 'close'> & {
  registerTrack(options: RegisterTrackOptions): RelayTrackWriter;
};

export interface SupervisedConnection {
  /** The subscribing side; absent on a connection that only publishes. */
  readonly subscriber?: RelaySubscriber | undefined;
  /** Announce `namespace` on this connection; absent on a connection that only subscribes. */
  publish?(namespace: string[]): GenerationPublication;
  readonly closed: Promise<{ error?: unknown }>;
  readonly expiresAt: Date | undefined;
  /** Which transport carries the connection: the connection's own `framing`. */
  readonly framing: TransportFraming;
  /** Close the connection: a promise when it drains publications first. */
  close(): Promise<void> | void;
}

/** How a supervisor opens the connection for `generation`. */
export type ConnectSupervised<O> = (
  options: O & RelaySessionHooks & { signal: AbortSignal },
  generation: string,
) => Promise<SupervisedConnection>;

/** What a supervisor is configured with. */
export interface SupervisorConfig<O extends ConnectRelayOptions> {
  /** Names the supervisor in its errors: `Supervised publisher is closed`. */
  what: string;
  /** The options every connection attempt is made with. */
  connection: O;
  signal?: AbortSignal | undefined;
  backoff: { initialDelayMs: number; maxDelayMs: number };
  rotateBeforeMs: number;
  onStatus?: ((status: SupervisedStatus, error?: unknown) => void) | undefined;
  /** Called once a generation is up and every publication's tracks are registered on it. */
  onGeneration?: ((generation: string) => void) | undefined;
  /** Dial a GOAWAY's New Session URI that names another host than the live connection's; same host only otherwise. */
  allowGoawayHostChange?: boolean | undefined;
  /**
   * The scope the supervisor reports its link into (spec/behavior.md, "Client diagnostics"): a `link` event on each
   * status change, with the framing once live, a `dial` event per connection attempt (and a `fallback` event when its
   * transport fell back), a `generation` event for each generation a publishing connection serves, a `publication`
   * event per root, the `link` section, and the `transport` section while a connection is live. Nothing is reported
   * without it.
   */
  diagnostics?: Diagnostics | undefined;
}

/** What the token provider returned for one connection. */
type Issued = string | RelayCredential | undefined;

/** How one attempt dials, when it differs from the configured options: a GOAWAY's rotation. */
interface Dial {
  /** The New Session URI the relay named, in place of the endpoint. */
  url?: string;
  /** The live connection's token, reused instead of calling the provider. */
  credential?: { value: Issued };
}

/** One publication across generations: its root, its tracks, and its namespace on each connection. */
export interface SupervisedPublicationState {
  readonly root: readonly string[];
  /** The namespace this publication serves on the live generation, or `undefined` between connections. */
  readonly namespace: string[] | undefined;
  readonly registerTrack: RegisterTrack;
  /** End the publication's tracks and withdraw it from every connection, draining as a publication's close does. */
  close(): Promise<void>;
}

/** The loop's handle, which the public views wrap. */
export interface Supervisor {
  readonly status: SupervisedStatus;
  /** The live generation's field, or `undefined` between connections and after closing. */
  readonly generation: string | undefined;
  /** The live connection's framing, or `undefined` between connections and after closing. Changes with `generation`. */
  readonly framing: TransportFraming | undefined;
  readonly closed: Promise<{ error?: unknown }>;
  /** Resolves once the first generation is up; rejects as `connectSupervised*` does. Call once. */
  start(): Promise<void>;
  /** The live connection's subscribing state, for wants and views. */
  current(): Connection | undefined;
  /** The live connection, waiting for one while reconnecting; `undefined` once `scope` aborts or the loop stops. */
  liveConnection(scope: AbortSignal): Promise<Connection | undefined>;
  /**
   * Serve `root` plus each generation's field on every connection, or with `generations` false the root itself on
   * every connection. Throws once stopped.
   */
  publish(root: string[], generations?: boolean): SupervisedPublicationState;
  rotate(): void;
  /** Stop reconnecting and close every connection; settles once their publications drained. */
  stop(result: { error?: unknown }): Promise<void>;
  /** Whether `namespace` is published here, or ever was: under a root, or a root kept across connections. */
  ownsNamespace(namespace: readonly string[]): boolean;
  /** Whether the loop has stopped. */
  readonly stopped: boolean;
  /** The error a call after stopping throws. */
  closedError(): RelayError;
  /** Stop everything subscribing on a connection: called first when the loop stops. */
  onStop(listener: () => void): void;
}

/** A subscriber stand-in for a connection that only publishes: nothing subscribes on it. */
const NO_SUBSCRIBER = new Proxy({} as RelaySubscriber, {
  get(_target, property) {
    if (property === 'then') return undefined;
    throw new Error(`This supervised connection does not subscribe (${String(property)})`);
  },
});

/** One connection the loop holds: the subscribing state wants use, plus what publishes on it. */
interface Live extends Connection {
  session: SupervisedConnection;
  generation: string;
  /** The transport under it, as the connection attempt reported it, for the diagnostics' transport stats. */
  transport: unknown;
  /** What the attempt reached, as the connection reported it: the link diagnostics take it once this one serves. */
  reached: { framing: TransportFraming; endpoint: string } | undefined;
  /** When it went live, for resetting the backoff. */
  upAt: number;
  ended: AbortController;
  retire: AbortController;
  /** Each publication's state on this connection. */
  publications: Map<Publication, PublicationGeneration>;
  /** Settles once the connection ended, or once a publication was lost under it (its `error`). */
  over: Promise<{ error?: unknown }>;
  fault(error: unknown): void;
  /** Set once the loop closes it on purpose: a publication ending then is no fault. */
  closing: boolean;
  /** Set in the turn the session reports its end, before a publication's end that shares its promise is seen. */
  sessionEnded: boolean;
  /** Set once a lost publication ended it while the session was still open. */
  faulted: boolean;
  /** The endpoint it dialed, before the provider's token was added. */
  endpoint: string | undefined;
  /** What the token provider returned for it; absent when the provider was not called. */
  credential: { value: Issued } | undefined;
  /** The relay's GOAWAY, once one arrived: the connection serves on until it is replaced or the relay ends it. */
  goaway: Goaway | undefined;
  /** Its GOAWAY's rotation is due and has not started: the serve loop starts it once this connection is current. */
  goawayDue: boolean;
}

interface PublicationGeneration extends TrackGeneration {
  namespace: string[];
  publisher: GenerationPublication;
}

interface Publication {
  root: string[];
  /**
   * Whether each connection serves the root followed by its generation field (the default), or the root itself: then
   * every connection announces the same namespace, a rotation's replacement announces it beside the connection it
   * replaces (draft-22 §7.6.1), and each track numbers its groups on across connections.
   */
  generations: boolean;
  tracks: Map<string, SupervisedTrack>;
  /** Every name ever registered: a closed track's name stays taken, as on a single connection. */
  names: Set<string>;
  closed: boolean;
}

/**
 * Create the loop. Nothing connects until `start()`; publications made before it are served from the first
 * generation on.
 */
export function createSupervisor<O extends ConnectRelayOptions>(
  connect: ConnectSupervised<O>,
  config: SupervisorConfig<O>,
): Supervisor {
  const { what, connection, signal, backoff, rotateBeforeMs, onStatus, onGeneration, allowGoawayHostChange } = config;
  const paceGoaway = goawayPacer(backoff);
  const linkReport = config.diagnostics && linkDiagnostics(config.diagnostics);
  const publications = new Set<Publication>();
  /** Every root ever published, by key and as given: a closed publication's root stays taken. */
  const roots = new Set<string>();
  const published: { root: string[]; generations: boolean }[] = [];
  const stopListeners: (() => void)[] = [];
  let current: Live | undefined;
  /** The connection a rotation is replacing, while what it carries moves off it. */
  let retiring: Live | undefined;
  /**
   * Connections ended or given up and still closing: draining groups the relay has not acknowledged. `stop()` waits for
   * them, and a publication's `close()` for those that carry it.
   */
  const draining = new Map<Live, Promise<void>>();
  const connectionWaiters: (() => void)[] = [];
  let status: SupervisedStatus = 'connecting';
  let stopped = false;
  let shutdown: Promise<void> | undefined;
  let resolveClosed: (value: { error?: unknown }) => void = () => {};
  const closed = new Promise<{ error?: unknown }>((resolve) => {
    resolveClosed = resolve;
  });
  // Aborts the attempt in progress and the waits between attempts; a live connection is closed cleanly instead.
  const lifetime = new AbortController();
  /** Aborts the connection attempt in progress only: once connected, a connection is closed, not aborted. */
  let attemptInProgress: AbortController | undefined;
  /**
   * The attempt in progress, until the connection it brings back is taken (made current, or discarded): `stop()` closes
   * a connection that comes back, or was not taken, before it ran.
   */
  let connecting: Promise<SupervisedConnection> | undefined;
  /**
   * Set by `rotate()` while a connection is up, and consumed by the rotation that answers it: the next one to start, or
   * one whose replacement is still connecting or being discarded.
   */
  let rotateRequested = false;
  /** Wakes a serve loop waiting for its rotation; replaced for each wait. */
  let wakeRotation: () => void = () => {};

  const closedError = () => new RelayError('CLOSED', `${what} is closed`, 'connection');
  const allTracks = () => [...publications].flatMap((publication) => [...publication.tracks.values()]);
  const wakeWaiters = () => {
    for (const wake of connectionWaiters.splice(0)) wake();
  };

  const setStatus = (next: SupervisedStatus, error?: unknown) => {
    if (status === next && error === undefined) return;
    status = next;
    linkReport?.status(next, error);
    onStatus?.(next, error);
  };

  let first: { resolve(): void; reject(error: unknown): void } | undefined;
  const started = new Promise<void>((resolve, reject) => {
    first = { resolve, reject };
  });
  // Observed here: `start()` hands it to the caller, and a stop before then must not go unhandled.
  started.catch(() => {});

  /** Close `live` on purpose: the promise its session's close returns, if it drains. */
  const closeLive = (live: Live): Promise<void> | undefined => {
    live.closing = true;
    for (const generation of live.publications.values()) generation.ended = true;
    let closing: Promise<void> | void;
    try {
      closing = live.session.close();
    } catch {
      closing = undefined;
    }
    return closing ? closing.catch(() => {}) : undefined;
  };

  /**
   * Close a connection ended or given up while the loop runs on, draining in the background; `after` runs once it
   * closed. The connection is closed once: a later call only adds its `after`.
   */
  const drainLive = (live: Live, after?: () => void) => {
    const already = draining.get(live);
    if (already) {
      // Started when the connection ended, or for a lost root, before a rotation gave it up: its clean-up still runs
      // once it closed.
      if (after) void already.then(after);
      return;
    }
    let drained!: { resolve(): void; reject(error: unknown): void };
    // Registered before the close runs: a close that stops the supervisor finds it among the drains to wait for.
    draining.set(
      live,
      new Promise<void>((resolve, reject) => {
        drained = { resolve, reject };
      }),
    );
    const closing = live.closing ? undefined : closeLive(live);
    if (!closing) {
      draining.delete(live);
      drained.resolve();
      after?.();
      return;
    }
    closing
      .then(() => {
        draining.delete(live);
        after?.();
      })
      .then(drained.resolve, drained.reject);
  };

  /** The connection ended or was given up: release what it ran and stop anything still waiting on it. */
  const settleEnded = (live: Live) => {
    live.ended.abort();
    live.discovery.close();
  };

  const stop = (result: { error?: unknown }): Promise<void> => {
    if (shutdown) return shutdown;
    stopped = true;
    // Set first: a `close()` made while this one runs (from a session's close, or onStatus) is the same stop, keeps
    // this one's result, and waits for what this one waits for.
    let settle!: { resolve(): void; reject(error: unknown): void };
    shutdown = new Promise<void>((resolve, reject) => {
      settle = { resolve, reject };
    });
    // A throwing onStatus fails `close()` for the caller that made it; a stop nobody awaits leaves it observed.
    shutdown.catch(() => {});
    const reason = result.error ?? closedError();
    lifetime.abort(reason);
    attemptInProgress?.abort(reason);
    // An abort while the first connection is still being made rejects the call that is waiting for it.
    first?.reject(reason);
    first = undefined;
    for (const listener of stopListeners.splice(0)) listener();
    const open = [current, retiring].filter((live) => live !== undefined);
    current = undefined;
    retiring = undefined;
    for (const track of allTracks()) track.retire();
    for (const live of open) {
      // Registered as drains, so a publication's `close()` after this one waits for its groups too.
      // One the loop already closed, and that closed at once, needs no second close.
      if (!draining.has(live) && !live.closing) {
        const closing = closeLive(live);
        if (closing) draining.set(live, closing);
      }
      settleEnded(live);
    }
    const pending: Promise<void>[] = [...draining.values()];
    // A connection still on its way back to the loop, or not yet taken: only this stop sees it.
    if (connecting) {
      pending.push(
        connecting.then(
          (session) => {
            try {
              return Promise.resolve(session.close()).catch(() => {});
            } catch {
              // A close that throws at once has nothing left to wait for.
              return undefined;
            }
          },
          () => {},
        ),
      );
    }
    wakeWaiters();
    const finish = () => {
      try {
        setStatus('closed');
      } finally {
        resolveClosed(result);
      }
    };
    if (pending.length === 0) {
      // Nothing drains: report `closed` now, so a throwing onStatus reaches the caller of `close()` as it runs.
      try {
        finish();
      } catch (error) {
        // Every later `close()` reports the same failure.
        settle.reject(error);
        throw error;
      }
      settle.resolve();
      return shutdown;
    }
    Promise.all(pending).then(finish).then(settle.resolve, settle.reject);
    return shutdown;
  };
  /** Stop from a place with no caller to tell: a throwing onStatus reporting `closed` settles `closed` regardless. */
  const stopQuietly = (result: { error?: unknown }) => {
    try {
      void stop(result).catch(() => {});
    } catch {
      // A throwing onStatus while reporting `closed`: `closed` is settled either way.
    }
  };
  const onAbort = () => stopQuietly({ error: signal?.reason });
  signal?.addEventListener('abort', onAbort, { once: true });

  const liveConnection = async (scope: AbortSignal): Promise<Connection | undefined> => {
    while (!scope.aborted && !stopped) {
      if (current && !current.signal.aborted) return current;
      const woken = new Promise<void>((resolve) => connectionWaiters.push(resolve));
      await Promise.race([
        woken,
        new Promise<void>((resolve) => {
          if (scope.aborted) resolve();
          else scope.addEventListener('abort', () => resolve(), { once: true });
        }),
      ]);
    }
    return undefined;
  };

  /**
   * The relay sent GOAWAY on `live` (draft-22 §6.6.1): it keeps serving, and a rotation replaces it make-before-break,
   * paced by {@link goawayPacer}. A GOAWAY on a replacement that is not current yet rotates it once it is.
   */
  const onGoaway = (live: Live, goaway: Goaway) => {
    // A connection a rotation already replaced is on its way out: its GOAWAY asks for nothing, and must not move the
    // pacing streak of the connection that replaced it.
    if (live.goaway || stopped || live.signal.aborted || live.retire.signal.aborted) return;
    live.goaway = goaway;
    paceGoaway(
      live.upAt,
      () => {
        if (stopped || live.signal.aborted || live.retire.signal.aborted) return;
        live.goawayDue = true;
        if (current === live) wakeRotation();
      },
      lifetime.signal,
    );
  };

  /** Open one connection, or `undefined` if the loop stopped first. Throws the attempt's failure. */
  const connectOnce = async (dial: Dial = {}): Promise<Live | undefined> => {
    const generation = newGeneration();
    let session: SupervisedConnection;
    let endpoint: string | undefined;
    let credential: { value: Issued } | undefined;
    // The connection is up before it is held here: a GOAWAY in between is kept for it.
    let held: Live | undefined;
    let early: Goaway | undefined;
    const { getToken } = connection;
    const reused = dial.credential;
    const issue =
      typeof getToken !== 'function'
        ? {}
        : reused
          ? {
              getToken: () => {
                credential = reused;
                return reused.value;
              },
            }
          : {
              getToken: async () => {
                const value = await getToken();
                credential = { value };
                return value;
              },
            };
    // Registered before the connector runs: a `close()` it makes before returning is a `stop()` that must see it.
    let arrived!: { resolve(session: SupervisedConnection): void; reject(error: unknown): void };
    connecting = new Promise<SupervisedConnection>((resolve, reject) => {
      arrived = { resolve, reject };
    });
    connecting.catch(() => {});
    const startedAt = performance.now();
    let dialed: DialReport | undefined;
    // What the attempt reached; the link takes it only once the attempt is a connection the loop keeps.
    let reached: { framing: TransportFraming; endpoint: string } | undefined;
    try {
      attemptInProgress = new AbortController();
      session = await connect(
        {
          ...connection,
          ...(dial.url === undefined ? {} : { url: dial.url }),
          ...issue,
          signal: signal ? AbortSignal.any([signal, attemptInProgress.signal]) : attemptInProgress.signal,
          [reportEndpoint]: (reported: string, framing: TransportFraming) => {
            endpoint = reported;
            connection.url ??= reported;
            reached = { framing, endpoint: reported };
          },
          [onSessionGoaway]: (goaway: Goaway) => {
            if (held) onGoaway(held, goaway);
            else early ??= goaway;
          },
          ...(linkReport
            ? {
                [reportDial]: (report: DialReport) => {
                  dialed = report;
                },
              }
            : {}),
        },
        generation,
      );
    } catch (error) {
      // An attempt `stop()` cut short is no failure of the dial.
      if (!stopped) linkReport?.dial(startedAt, dialed, error);
      arrived.reject(error);
      connecting = undefined;
      throw error;
    } finally {
      attemptInProgress = undefined;
    }
    // An attempt `stop()` cut short is no dial, whatever it brought back, and its connection never goes live.
    if (!stopped) linkReport?.dial(startedAt, dialed);
    arrived.resolve(session);
    // `stop()` ran while the attempt was in progress: it closes what the attempt brought back.
    if (stopped) return undefined;
    const ended = new AbortController();
    const retire = new AbortController();
    let fault: (error: unknown) => void = () => {};
    const faulted = new Promise<{ error?: unknown }>((resolve) => {
      fault = (error) => {
        live.faulted = true;
        resolve({ error });
      };
    });
    const subscriber = session.subscriber ?? NO_SUBSCRIBER;
    const live: Live = {
      session,
      generation,
      transport: dialed?.transport,
      reached,
      subscriber,
      signal: ended.signal,
      retiring: retire.signal,
      discovery: createDiscoveryIndex((prefix) => subscriber.namespaceEvents({ prefix, capacity: DISCOVERY_CAPACITY })),
      wakes: new Map(),
      holds: 0,
      rotateAt: rotationDeadline(session.expiresAt, rotateBeforeMs),
      upAt: performance.now(),
      ended,
      retire,
      publications: new Map(),
      over: Promise.race([session.closed, faulted]),
      fault: (error) => fault(error),
      closing: false,
      sessionEnded: false,
      faulted: false,
      endpoint,
      credential,
      goaway: undefined,
      goawayDue: false,
    };
    void session.closed.then(() => {
      live.sessionEnded = true;
    });
    // Marked in the turn the connection reports its end, before anything awaiting `over` resumes: a rotation in
    // progress sees it and falls back to reconnecting.
    void live.over.then(() => {
      ended.abort();
      if (!stopped) {
        // Given up for a lost publication while the session is still open, whichever path was serving it: close it.
        // Its wants move to the next connection once that is up, as on a rotation (`run`).
        if (live.faulted) drainLive(live, () => settleEnded(live));
        // A session can report its end before it drained: after a GOAWAY a duplex session's publisher still waits for
        // the relay to read its tracks' ends. Closing it waits for that, and `stop()` for the close.
        else drainLive(live);
      }
      for (const publication of live.publications.values()) {
        publication.ended = true;
        // The connection's end closed its groups under the application, which may never close them itself.
        for (const release of [...publication.groupHolds.keys()]) release();
      }
    });
    held = live;
    if (early) onGoaway(live, early);
    return live;
  };

  /**
   * Announce `publication` on `live` and register its tracks there: bound at once on a fresh connection, or handed
   * over on a rotation. Returns the hand-overs. A connection that refuses the announce is ending: nothing is bound.
   */
  const attach = (live: Live, publication: Publication, handOver: boolean): Promise<void>[] => {
    if (!live.session.publish) return [];
    const namespace = publication.generations ? [...publication.root, live.generation] : [...publication.root];
    let publisher: PublicationGeneration['publisher'];
    try {
      publisher = live.session.publish(namespace);
    } catch {
      return [];
    }
    const state: PublicationGeneration = { namespace, publisher, ended: false, busy: 0, groupHolds: new Map() };
    live.publications.set(publication, state);
    void publisher.closed.then(({ error }) => {
      state.ended = true;
      for (const release of [...state.groupHolds.keys()]) release();
      // The relay stopped soliciting the namespace while the connection lives: a generation serves every root it
      // carries or none, so the connection ends and the next generation announces them all again.
      if (
        error !== undefined &&
        !live.closing &&
        !live.sessionEnded &&
        !publication.closed &&
        live.publications.get(publication) === state
      )
        live.fault(error);
    });
    return [...publication.tracks.values()].map((track) => {
      if (handOver) return track.handOver(state);
      track.bind(state);
      return Promise.resolve();
    });
  };

  /** Every track bound to `live` loses its binding: writes fail with RECONNECTING until the next generation binds. */
  const unbindAll = (live: Live) => {
    for (const [publication, state] of live.publications) {
      for (const track of publication.tracks.values()) track.unbind(state);
    }
  };

  /** The link diagnostics take what carries `live`, now current, before its status is reported. */
  const serving = (live: Live) => {
    if (live.reached) linkReport?.serving(live.reached.framing, live.reached.endpoint);
  };

  const report = (live: Live) => {
    // A generation is a namespace field: one that only subscribes serves none, so there is nothing to report.
    if (live.session.publish) linkReport?.generation(live.generation);
    linkReport?.watch(live.transport, live.signal);
    onGeneration?.(live.generation);
  };

  /**
   * How a GOAWAY's rotation dials `live`'s replacement. A non-empty New Session URI is dialed in place of the endpoint
   * when it names the same host, or any host with `allowGoawayHostChange` ({@link sessionUri}). On the same host, the
   * live connection's token is reused while more than the rotation's overlap is left of it, so a draining relay does
   * not send every client to its token provider at once; a `rotate()` asks for a fresh one, and so does another host.
   */
  const goawayDial = (live: Live, goaway: Goaway, manual: boolean): Dial => {
    const dial: Dial = {};
    const url = sessionUri(goaway.newSessionUri, live.endpoint, allowGoawayHostChange === true);
    if (url !== undefined) dial.url = url;
    // The live token goes only to the host it was issued for: another host gets the provider's. Without a URI the
    // replacement dials the configured endpoint, which is another host for a connection an earlier GOAWAY moved.
    const destination = url ?? connection.url;
    if (!manual && live.credential && destination !== undefined && sameHost(destination, live.endpoint)) {
      const expiresAt = live.session.expiresAt?.getTime();
      if (expiresAt === undefined || expiresAt - Date.now() > ROTATION_OVERLAP_MS) dial.credential = live.credential;
    }
    return dial;
  };

  /**
   * Bring up the connection that replaces `live` and move what it carries, make-before-break. Returns it, or
   * `undefined` when `live` ended or the loop stopped before a replacement was up, or when an automatic rotation found
   * no fresher credential. `goaway` is the relay's GOAWAY when it started this rotation.
   */
  const rotateFrom = async (live: Live, manual: () => boolean, goaway?: Goaway): Promise<Live | undefined> => {
    let failures = 0;
    let next: Live | undefined;
    let dial: Dial = {};
    // The live connection ending while its replacement is still connecting is a reconnect: report it at once.
    void live.over.then(({ error }) => {
      if (stopped || current !== live) return;
      current = undefined;
      unbindAll(live);
      try {
        setStatus('reconnecting', error);
      } catch (thrown) {
        stopQuietly({ error: thrown });
      }
    });
    if (goaway) {
      // Spread over a moment, inside the GOAWAY's timeout: the old connection serves meanwhile.
      const spread = goawaySpreadDelay(goaway.timeout);
      if (spread > 0) await Promise.race([sleep(spread, lifetime.signal).catch(() => {}), live.over]);
      dial = goawayDial(live, goaway, manual());
    }
    while (!stopped && !live.signal.aborted) {
      try {
        next = await connectOnce(dial);
        break;
      } catch {
        if (stopped) return undefined;
        // What a GOAWAY changed did not connect: the retries dial the configured endpoint, and the provider runs, as
        // for any rotation. A New Session URI that never answers would otherwise be redialed until the drain ends.
        dial = {};
        // The live connection keeps serving; try again after the backoff unless it ends first.
        await Promise.race([sleep(backoffDelay(failures++, backoff), lifetime.signal).catch(() => {}), live.over]);
      }
    }
    // `stop()` may have run while the helper's result was on its way here: it closed this connection.
    if (!next || stopped) return undefined;
    // Consulted whatever happened to the old connection: a queued `rotate()` is answered by this replacement. Not by
    // one that reused the live token, though: a `rotate()` asks for a fresh one, so it stays queued, and the
    // replacement rotates again once it is current.
    const asked = dial.credential && rotateRequested ? false : manual();
    // A connection the relay is draining is replaced whatever the replacement's credential.
    if (!live.signal.aborted && !asked && !live.goaway) {
      // A credential that expires no later than the live one replaces nothing: the relay would end both together.
      const was = live.session.expiresAt?.getTime();
      const now = next.session.expiresAt?.getTime();
      if (was !== undefined && (now === undefined || now <= was)) {
        if (stopped) return undefined;
        connecting = undefined;
        drainLive(next);
        return undefined;
      }
    }
    // Checked again just before taking it: an application callback above may have stopped the loop.
    if (stopped) return undefined;
    connecting = undefined;
    current = next;
    retiring = live;
    const moved = [...publications].flatMap((publication) => attach(next, publication, true));
    serving(next);
    setStatus('live');
    report(next);
    wakeWaiters();
    const wantsMoved = new Promise<void>((resolve) => {
      live.onIdle = resolve;
    });
    // Every want on the old connection ends its attempt there and subscribes on the new one.
    live.retire.abort();
    if (live.holds === 0) live.onIdle?.();
    // A group can close without the wrapper hearing of it (its signal, the relay resetting demand): release its hold
    // once it is closed, whatever closed it.
    const sweep = () => {
      for (const state of live.publications.values()) {
        for (const [release, group] of [...state.groupHolds]) if (group.closed) release();
      }
    };
    const sweeper = setInterval(sweep, 50);
    // Every track and want moved and every write or group still on the old connection finished, or the overlap ran
    // out. The replacement ending cuts the overlap short too: what it carries needs the connection after it now. So does
    // its own rotation falling due, for a credential shorter than the overlap.
    const overlap = new AbortController();
    await Promise.race([
      Promise.all([
        wantsMoved,
        Promise.all(moved).then(() => {
          sweep();
          return Promise.all([...live.publications.values()].map(idle));
        }),
      ]),
      sleep(ROTATION_OVERLAP_MS, lifetime.signal).catch(() => {}),
      live.over,
      next.over,
      rotationDue(next.rotateAt, new Promise<void>(() => {}), AbortSignal.any([lifetime.signal, overlap.signal])),
    ]);
    overlap.abort();
    clearInterval(sweeper);
    live.onIdle = undefined;
    for (const state of live.publications.values()) state.onIdle = undefined;
    for (const track of allTracks()) track.settle();
    // A track whose next generation ended before it moved is still bound here: it has no generation now.
    for (const state of live.publications.values()) state.ended = true;
    unbindAll(live);
    if (retiring === live) retiring = undefined;
    // Closing drains the old connection's unacknowledged groups for up to a write deadline; the next one is served
    // meanwhile, and `stop()` waits for the drain.
    drainLive(live, () => {
      for (const [publication, state] of live.publications) {
        for (const track of publication.tracks.values()) track.forget(state);
      }
    });
    settleEnded(live);
    return next;
  };

  /** Serve `live` until it ends, or until a rotation replaced it with the connection returned. */
  const serve = async (live: Live): Promise<{ error?: unknown } | { next: Live }> => {
    const scope = new AbortController();
    /** Cleared once an automatic rotation found no fresher credential: only `rotate()` tries again. */
    let automatic = true;
    try {
      for (;;) {
        const asked = new Promise<void>((resolve) => {
          wakeRotation = resolve;
        });
        // A GOAWAY that came while this connection was still a rotation's replacement rotates it now.
        if (rotateRequested || live.goawayDue) wakeRotation();
        const due = rotationDue(
          automatic ? live.rotateAt : undefined,
          asked,
          AbortSignal.any([lifetime.signal, scope.signal]),
        ).then(() => undefined);
        const outcome = await Promise.race([live.over, due]);
        if (outcome !== undefined || stopped) return outcome ?? {};
        // A `rotate()` before the replacement is current makes this rotation a manual one: it takes the replacement.
        let manual = false;
        const isManual = () => {
          if (rotateRequested) {
            rotateRequested = false;
            manual = true;
          }
          return manual;
        };
        isManual();
        // A rotation the relay's GOAWAY asked for always takes the replacement: the live connection is draining.
        const goaway = live.goawayDue ? live.goaway : undefined;
        live.goawayDue = false;
        const next = await rotateFrom(live, isManual, goaway);
        if (next) return { next };
        if (live.signal.aborted || stopped) return await live.over;
        if (!manual) automatic = false;
      }
    } finally {
      scope.abort();
      wakeRotation = () => {};
    }
  };

  const run = async () => {
    let attempt = 0;
    /** A connection a rotation already brought up, reported and moved everything to. */
    let next: Live | undefined;
    /**
     * A connection given up for a lost root, still draining: its wants are still subscribed there, and move to the next
     * connection once it is up, make-before-break, rather than wait out the drain.
     */
    let givenUp: Live | undefined;
    while (!stopped) {
      let live = next;
      next = undefined;
      if (!live) {
        try {
          live = await connectOnce();
        } catch (error) {
          if (stopped) return;
          if (first && isSetupFailure(error)) {
            first.reject(error);
            first = undefined;
            await stop({ error });
            return;
          }
          setStatus('reconnecting', error);
          await sleep(backoffDelay(attempt++, backoff), lifetime.signal).catch(() => {});
          continue;
        }
        // `stop()` may have run while the helper's result was on its way here: it closed this connection.
        if (!live || stopped) return;
        connecting = undefined;
        current = live;
        for (const publication of publications) attach(live, publication, false);
        serving(live);
        setStatus('live');
        report(live);
        first?.resolve();
        first = undefined;
        wakeWaiters();
        givenUp?.retire.abort();
        givenUp = undefined;
      }

      const outcome = await serve(live);
      if (stopped) return;
      if ('next' in outcome) {
        next = outcome.next;
        attempt = 0;
        continue;
      }
      current = undefined;
      for (const state of live.publications.values()) state.ended = true;
      unbindAll(live);
      if (live.faulted) givenUp = live;
      else settleEnded(live);
      // Already reported if the connection ended while a rotation's replacement was connecting.
      if (status !== 'reconnecting') setStatus('reconnecting', outcome.error);
      // A connection that stayed up longer than the longest delay was a success: start the backoff over.
      if (performance.now() - live.upAt > backoff.maxDelayMs) attempt = 0;
      await sleep(backoffDelay(attempt++, backoff), lifetime.signal).catch(() => {});
    }
  };

  let startedOnce = false;
  const start = async () => {
    if (startedOnce) throw new Error('A supervisor starts once');
    startedOnce = true;
    void (async () => {
      try {
        await run();
      } catch (error) {
        // An application callback (onStatus, onGeneration) threw: stop rather than leave the loop neither
        // reconnecting nor closed, and fail a caller still waiting to connect.
        stopQuietly({ error });
      }
    })();
    try {
      await started;
    } catch (error) {
      signal?.removeEventListener('abort', onAbort);
      throw error;
    }
    if (stopped) throw signal?.reason ?? closedError();
  };

  const publish = (root: string[], generations = true): SupervisedPublicationState => {
    if (stopped) throw closedError();
    const key = JSON.stringify(root);
    if (roots.has(key)) throw new RangeError('Namespace is already published on this supervised connection');
    roots.add(key);
    published.push({ root, generations });
    const publication: Publication = { root, generations, tracks: new Map(), names: new Set(), closed: false };
    publications.add(publication);
    linkReport?.publication(root, 'published');
    if (current) attach(current, publication, false);
    let closing: Promise<void> | undefined;
    return {
      root,
      get namespace() {
        const state = current?.publications.get(publication);
        return state ? [...state.namespace] : undefined;
      },
      registerTrack: typedRegister((trackOptions) => {
        if (typeof trackOptions !== 'object' || trackOptions === null) {
          throw new TypeError('registerTrack takes an options object');
        }
        const { track, trackProperties, writeTimeoutMs = 10_000 } = trackOptions;
        const name = trackName(track);
        trackPropertyPairs(trackProperties);
        assertTimeoutMs('writeTimeoutMs', writeTimeoutMs);
        if (stopped || publication.closed) throw closedError();
        if (publication.names.has(name)) {
          throw new RangeError('Track name is already registered on this supervised publication');
        }
        const properties = trackProperties?.map(({ type, value }) => ({
          type,
          // Copied now: every generation registers the track again, after the caller may have reused its buffers.
          value:
            typeof value === 'number'
              ? value
              : new Uint8Array(value.buffer, value.byteOffset, value.byteLength).slice(),
        }));
        const supervised = new SupervisedTrack(
          { track: name, writeTimeoutMs, ...(properties ? { trackProperties: properties } : {}) },
          () => publication.tracks.delete(name),
          // One namespace across connections is one track to its subscribers: its Group IDs carry on.
          !publication.generations,
        );
        publication.tracks.set(name, supervised);
        publication.names.add(name);
        const state = current?.publications.get(publication);
        if (state) supervised.bind(state);
        return supervised.writer;
      }),
      close() {
        closing ??= (async () => {
          publication.closed = true;
          linkReport?.publication(root, 'closed');
          for (const track of [...publication.tracks.values()]) track.writer.close();
          publications.delete(publication);
          const ends: Promise<void>[] = [];
          for (const live of [current, retiring]) {
            const state = live?.publications.get(publication);
            if (!live || !state) continue;
            state.ended = true;
            ends.push(state.publisher.close().catch(() => {}));
          }
          // A connection a rotation or a lost root gave up still drains this publication's groups.
          for (const [live, drain] of draining) if (live.publications.has(publication)) ends.push(drain);
          await Promise.all(ends);
        })();
        return closing;
      },
    };
  };

  return {
    get status() {
      return status;
    },
    get generation() {
      return current?.generation;
    },
    get framing() {
      return current?.session.framing;
    },
    get stopped() {
      return stopped;
    },
    closed,
    start,
    current: () => current,
    liveConnection,
    publish,
    rotate() {
      if (stopped || !current) return;
      rotateRequested = true;
      wakeRotation();
    },
    stop: (result) => {
      signal?.removeEventListener('abort', onAbort);
      return stop(result);
    },
    closedError,
    ownsNamespace(namespace) {
      // A root kept across connections is announced itself; a root with generations only one field below.
      return published.some(
        ({ root, generations }) =>
          (generations ? root.length < namespace.length : root.length <= namespace.length) &&
          root.every((field, i) => namespace[i] === field),
      );
    },
    onStop(listener) {
      stopListeners.push(listener);
    },
  };
}

/**
 * The New Session URI a GOAWAY's rotation dials, or `undefined` to dial the endpoint again. An empty URI, which
 * moq-relay sends, means the same address. A URI that is not a valid relay endpoint is ignored, and so is one naming
 * another host than `endpoint` unless `anyHost`. The endpoint's `jwt` is carried over to a URI that has none only when
 * the URI names the same host and path.
 */
export function sessionUri(uri: string, endpoint: string | undefined, anyHost: boolean): string | undefined {
  if (uri.length === 0) return undefined;
  let next: URL;
  try {
    next = endpointUrl(uri);
  } catch {
    return undefined;
  }
  let from: URL | undefined;
  try {
    from = endpoint === undefined ? undefined : new URL(endpoint);
  } catch {
    from = undefined;
  }
  if (!anyHost && from?.host !== next.host) return undefined;
  // The endpoint's token was granted for its path on its host: it goes only to the same endpoint.
  const jwt = from?.host === next.host && from.pathname === next.pathname ? from.searchParams.get('jwt') : null;
  if (jwt && !next.searchParams.has('jwt')) next.searchParams.set('jwt', jwt);
  return next.href;
}

/** Whether `url` names the host and port `endpoint` does. */
function sameHost(url: string, endpoint: string | undefined): boolean {
  if (endpoint === undefined) return false;
  try {
    return new URL(url).host === new URL(endpoint).host;
  } catch {
    return false;
  }
}
