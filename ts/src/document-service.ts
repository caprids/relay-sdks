import { RelayError } from './errors.js';
import type { RelayTrackWriter } from './publish.js';
import { type TypedTrackWriter, typedTrackOf } from './typed-track.js';
import { payloadBytes } from './validation.js';

/**
 * Builds a document for one relay subscription from the namespace it arrived on, so each subscription gets a document
 * naming where it is served (under a supervised publisher, the generation its group goes out on). Called for each
 * write, synchronously, with the namespace of the group the document goes out in. A throw, or a result that is not an
 * `ArrayBufferView`, ends {@link CatalogService.serve} with that failure.
 */
export type DocumentBuilder = (namespace: readonly string[]) => ArrayBufferView;

/** Options for {@link createCatalogService}. */
export interface CatalogServiceOptions {
  /** Pause before retrying a write that failed while the track stayed open. Default 1000 ms. */
  retryDelayMs?: number;
}

/** Options for {@link createDocumentService}. */
export type DocumentServiceOptions = CatalogServiceOptions;

/** Options for {@link CatalogService.serve}. */
export interface ServeOptions {
  /** Aborting stops the service, cancelling a write in progress; `serve` then rejects with the signal's reason. */
  signal?: AbortSignal;
}

/**
 * Serves a state-shaped track: sends its document on every relay subscription. Create one with
 * {@link createCatalogService}.
 */
export interface CatalogService {
  /**
   * Run until the signal aborts or the track ends. Resolves when the track ends without a write having failed. Rejects
   * with the `RelayError` that ended the track when a write exposed it, so a retired catalog cannot go unnoticed.
   */
  serve(options?: ServeOptions): Promise<void>;
  /** Documents the transport accepted. */
  readonly sends: number;
  /** Writes that failed while the track stayed open, each followed by a retry or by lost demand. */
  readonly failures: number;
}

/**
 * Serves a state-shaped track whose document the application replaces, such as the media timeline. Create one with
 * {@link createDocumentService}.
 */
export interface DocumentService extends CatalogService {
  /**
   * Replace the document, and send it if the relay is subscribed. Returns at once. A {@link DocumentBuilder} builds each
   * subscription's document from the namespace it is served on.
   */
  update(document: ArrayBufferView | DocumentBuilder): void;
  /** The latest document, or `undefined` before the first and while the latest is a {@link DocumentBuilder}. */
  readonly document: Uint8Array | undefined;
}

/**
 * A {@link DocumentService} on a typed track's writer: it takes values and encodes each with the track's codec. Create
 * one by passing a `TypedTrackWriter` to {@link createDocumentService}.
 */
export interface TypedDocumentService<T> extends Omit<DocumentService, 'update'> {
  /**
   * Replace the value, and send it if the relay is subscribed. It is encoded at once: a throw from the codec leaves the
   * current value in place. Returns at once.
   */
  update: (value: T) => void;
  /** The latest value, or `undefined` before the first. */
  readonly value: T | undefined;
}

interface State {
  document: Uint8Array | DocumentBuilder | undefined;
  due: boolean;
  sends: number;
  failures: number;
  notify: (() => void) | undefined;
}

/** A document as the service keeps it: bytes copied now, a builder as given. */
function documentOf(document: unknown): Uint8Array | DocumentBuilder {
  return typeof document === 'function' ? (document as DocumentBuilder) : payloadBytes(document);
}

function retryDelay(options: CatalogServiceOptions): number {
  if (typeof options !== 'object' || options === null) throw new TypeError('options must be an object');
  const delay = options.retryDelayMs ?? 1000;
  if (typeof delay !== 'number' || Number.isNaN(delay)) throw new TypeError('retryDelayMs must be a number');
  if (delay < 0 || delay > 2147483647) throw new RangeError('retryDelayMs must be from 0 to 2147483647');
  return delay;
}

/** Wait `ms`, or until `cut` is called; reject with the signal's reason if it aborts. */
function sleep(
  ms: number,
  signal: AbortSignal | undefined,
  onCut: (cut: (() => void) | undefined) => void,
): Promise<void> {
  return new Promise((resolve, reject) => {
    const done = () => {
      clearTimeout(timer);
      signal?.removeEventListener('abort', abort);
      onCut(undefined);
      resolve();
    };
    const abort = () => {
      clearTimeout(timer);
      onCut(undefined);
      reject(signal?.reason);
    };
    const timer = setTimeout(done, ms);
    signal?.addEventListener('abort', abort, { once: true });
    onCut(done);
  });
}

/** A builder's own failure, which ends the service with the builder's error. */
class BuildFailure {
  readonly error: unknown;
  constructor(error: unknown) {
    this.error = error;
  }
}

/**
 * Send one document built for the namespace its group goes out on. Opens the group first because only the group says
 * where it goes; a supervised track can move to another generation between any check and the write.
 */
async function writeBuilt(track: RelayTrackWriter, build: DocumentBuilder, signal: AbortSignal | undefined) {
  const group = await track.openGroup(signal ? { signal } : {});
  try {
    let bytes: Uint8Array;
    try {
      bytes = payloadBytes(build(group.namespace));
    } catch (error) {
      // The application's failure, never retried as a transport one, even when it is a RelayError.
      throw new BuildFailure(error);
    }
    await group.write(bytes);
    await group.close();
  } catch (error) {
    group.abort();
    throw error;
  }
}

/** Send the latest document on every relay subscription and on every update while the relay is subscribed. */
async function serveDocument(
  track: RelayTrackWriter,
  state: State,
  delayMs: number,
  { signal }: ServeOptions,
): Promise<void> {
  signal?.throwIfAborted();
  const changes = track.demandChanges();
  let wake: (() => void) | undefined;
  /** Ends a retry pause early: set only while one runs. */
  let cutPause: (() => void) | undefined;
  let finished = false;
  const notify = () => {
    const woken = wake;
    wake = undefined;
    woken?.();
  };
  state.notify = notify;
  const watching = (async () => {
    try {
      // The current state first, then a repeated `true` for every new or replacement relay subscription.
      for await (const demanded of changes) {
        if (demanded) {
          state.due = true;
          notify();
        }
      }
    } finally {
      finished = true;
      notify();
      cutPause?.();
    }
  })();
  watching.catch(() => {});
  const abort = () => {
    void changes.return?.();
    notify();
  };
  signal?.addEventListener('abort', abort, { once: true });
  try {
    for (;;) {
      signal?.throwIfAborted();
      const document = state.document;
      if (!state.due || !document || !track.hasDemand) {
        // The track ended (or the demand iterator failed, which is raised here).
        if (finished) return await watching;
        await new Promise<void>((resolve) => {
          wake = resolve;
        });
        continue;
      }
      state.due = false;
      try {
        if (typeof document === 'function') await writeBuilt(track, document, signal);
        else await track.write(document, signal ? { signal } : {});
        state.sends++;
      } catch (error) {
        if (error instanceof BuildFailure) throw error.error;
        signal?.throwIfAborted();
        if (!(error instanceof RelayError) || error.code === 'CLOSED' || track.closed) throw error;
        state.failures++;
        // Losing demand ends the retries; the next relay subscription makes the document due again.
        if (!track.hasDemand) continue;
        state.due = true;
        // The track ending cuts the pause short: the loop then returns rather than wait out the delay.
        await sleep(delayMs, signal, (cut) => {
          cutPause = cut;
        });
      }
    }
  } finally {
    signal?.removeEventListener('abort', abort);
    state.notify = undefined;
    void changes.return?.();
  }
}

/**
 * Serve a state-shaped track, such as an MSF catalog: send `document` as one independent group on the relay's current
 * subscription and again on every later one, including a replacement (spec/behavior.md, "Media publishing"). Viewers
 * who join during one relay subscription get the relay's cached copy. A write that fails while the track stays open is
 * retried after `retryDelayMs` for as long as demand remains; a failure that ends the track ends the service.
 *
 * ```ts
 * const catalog = createCatalogService(publisher.registerTrack({ track: CATALOG_TRACK }), buildMsfCatalog(input));
 * void catalog.serve({ signal });
 * ```
 *
 * `document` may instead be a {@link DocumentBuilder}. Each relay subscription then gets the document it builds from
 * the namespace the subscription arrived on, such as a catalog naming a supervised publisher's generation:
 *
 * ```ts
 * createCatalogService(supervised.registerTrack({ track: CATALOG_TRACK }), (namespace) => buildMsfCatalog({ ...input, namespace }));
 * ```
 */
export function createCatalogService(
  track: RelayTrackWriter,
  document: ArrayBufferView | DocumentBuilder,
  options: CatalogServiceOptions = {},
): CatalogService {
  // Arguments first, as everywhere in the SDK: a bad document never reaches the track.
  const state: State = { document: documentOf(document), due: false, sends: 0, failures: 0, notify: undefined };
  const delayMs = retryDelay(options);
  return {
    serve: (serveOptions = {}) => serveDocument(track, state, delayMs, serveOptions),
    get sends() {
      return state.sends;
    },
    get failures() {
      return state.failures;
    },
  };
}

/**
 * Serve a state-shaped track whose document the application replaces, such as the msf-01 media timeline: the latest
 * document goes out as a new group on every relay subscription, as {@link createCatalogService} does, and again on
 * every `update()` while the relay is subscribed. Nothing is sent before the first document, and an update without
 * relay demand only replaces it.
 *
 * `document` and each `update()` may be a {@link DocumentBuilder} instead of bytes, as {@link createCatalogService}
 * accepts. Each relay subscription then gets the document it builds from the namespace the subscription arrived on.
 *
 * On the writer of a typed track the document is a value, encoded with the track's codec. An omitted or `undefined`
 * value means no document yet, as it does for bytes. The codec comes from the writer itself, so a typed writer
 * passed on as a plain `RelayTrackWriter` still encodes what it is given with its codec.
 */
export function createDocumentService<T>(
  track: TypedTrackWriter<T>,
  value?: T,
  options?: DocumentServiceOptions,
): TypedDocumentService<T>;
export function createDocumentService(
  track: RelayTrackWriter & { track?: never },
  document?: ArrayBufferView | DocumentBuilder,
  options?: DocumentServiceOptions,
): DocumentService;
export function createDocumentService(
  track: RelayTrackWriter | TypedTrackWriter<unknown>,
  document?: unknown,
  options: DocumentServiceOptions = {},
): DocumentService | TypedDocumentService<unknown> {
  // A typed track's writer carries its codec: the service then takes values, and keeps the latest beside its bytes.
  const typed = typedTrackOf((track as Partial<TypedTrackWriter<unknown>> | undefined)?.track);
  const encode = (next: unknown) => (typed ? payloadBytes(typed.codec.encode(next)) : documentOf(next));
  let value = document;
  const state: State = {
    document: document === undefined ? undefined : encode(document),
    due: false,
    sends: 0,
    failures: 0,
    notify: undefined,
  };
  const delayMs = retryDelay(options);
  const service = {
    serve: (serveOptions: ServeOptions = {}) => serveDocument(track, state, delayMs, serveOptions),
    update(next: unknown) {
      state.document = encode(next);
      value = next;
      state.due = true;
      state.notify?.();
    },
    get document() {
      return typeof state.document === 'function' ? undefined : state.document;
    },
    get sends() {
      return state.sends;
    },
    get failures() {
      return state.failures;
    },
  };
  // A getter, so it reads the latest value; only a typed service has one.
  return typed ? Object.defineProperty(service, 'value', { get: () => value, enumerable: true }) : service;
}
