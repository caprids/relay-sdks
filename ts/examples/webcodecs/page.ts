/**
 * The WebCodecs example page served by serve.mjs: a small room. Publish joins it with a test pattern (a sweeping bar
 * that flashes white once a second) and the microphone, through `publishBroadcast`; Watch lists who is in the room from
 * their presence and plays each of them with `watchBroadcast`. Both sides run on supervised connections, so a dropped
 * one comes back with nothing to do here. Watching starts on a click, or at once when the URL has `?watch`: without a
 * gesture the `AudioContext` starts suspended, so video plays and audio waits for the Sound click. serve.mjs puts the
 * endpoint, the room's namespace and, from RELAY_TOKEN, the token in `window.webcodecs`. It connects over WebSocket
 * in Safari, or with `?websocket`.
 */
import { canvasRenderer } from '@caprid/moq-media';
import { connectSupervisedPublisher, connectSupervisedSubscriber } from '@caprid/relay';
import { createPresenceView, type PresenceMember, type PresenceView } from '@caprid/relay/media';
import {
  type BroadcastPublisher,
  type BroadcastWatcher,
  type FeedKind,
  type FeedMediaState,
  publishBroadcast,
  voiceConstraints,
  watchBroadcast,
} from '@caprid/relay-browser';
import { createWebSocketTransport, withWebSocketFallback } from '@caprid/relay-websocket';
import { startTestPattern } from './test-pattern.js';

declare global {
  interface Window {
    webcodecs: { url?: string; namespace: string[]; token?: string };
  }
}

/** The presence document: this page's name, and the state of its tracks, which `publishBroadcast` fills in. */
interface Participant {
  name: string;
  media: Partial<Record<FeedKind, FeedMediaState>>;
}

const element = <T extends HTMLElement>(id: string) => document.getElementById(id) as T;
const token = element<HTMLInputElement>('token');
const name = element<HTMLInputElement>('name');
const publishButton = element<HTMLButtonElement>('publish');
const stopPublishing = element<HTMLButtonElement>('stop-publishing');
const microphoneButton = element<HTMLButtonElement>('microphone');
const videoButton = element<HTMLButtonElement>('video');
const watchButton = element<HTMLButtonElement>('watch');
const sound = element<HTMLButtonElement>('sound');
const stopWatching = element<HTMLButtonElement>('stop-watching');
const source = element<HTMLCanvasElement>('source');
const roster = element<HTMLElement>('roster');
const log = element<HTMLElement>('log');
const { url, namespace: room } = window.webcodecs;
const query = new URLSearchParams(location.search);
/** This tab's id in the room: its broadcast is at `[...room, me]`. */
const me = crypto.randomUUID().slice(0, 8);
name.value = `Guest ${me.slice(0, 4)}`;
token.value = window.webcodecs.token ?? '';
element<HTMLElement>('where').textContent = `${room.join('/')} on ${url ?? 'the default relay'}`;
element<HTMLAnchorElement>('watch-link').href = `?watch${query.has('websocket') ? '&websocket' : ''}`;

const say = (line: string) => {
  log.textContent = `${new Date().toLocaleTimeString()} ${line}\n${log.textContent}`;
};
const describe = (error: unknown) => (error instanceof Error ? `${error.name}: ${error.message}` : String(error));

/**
 * Safari's WebTransport stops receiving after some minutes, so Safari gets WebSocket, and so does every iOS browser,
 * since they all run on Safari's engine. `?websocket` asks for it anywhere. Other browsers get WebTransport, with
 * WebSocket where it is missing or cannot connect, as on a network that blocks UDP.
 */
const isSafari = /AppleWebKit\//.test(navigator.userAgent) && !/Chrom(e|ium)\//.test(navigator.userAgent);
const createTransport =
  isSafari || query.has('websocket')
    ? createWebSocketTransport()
    : withWebSocketFallback({ onFallback: ({ reason }) => say(`using WebSocket: WebTransport ${reason}`) });

const connection = (side: string, signal: AbortSignal) => ({
  // With no URL, the SDK uses its default relay at the token's root.
  ...(url === undefined ? {} : { url }),
  getToken: () => token.value || undefined,
  signal,
  onStatus(state: string, error?: unknown) {
    if (state === 'reconnecting') say(`${side} reconnecting${error === undefined ? '' : `: ${describe(error)}`}`);
    else if (state === 'live') say(`${side} connected`);
  },
  createTransport,
});

/** Run `release` steps in reverse, ignoring failures: what a stop or a failed start leaves to clean up. */
async function releaseAll(release: (() => unknown)[]) {
  for (const undo of release.reverse()) {
    try {
      await undo();
    } catch {}
  }
}
const aborted = (signal: AbortSignal) =>
  new Promise<void>((resolve) => {
    if (signal.aborted) resolve();
    signal.addEventListener('abort', () => resolve(), { once: true });
  });

// --- Publish -------------------------------------------------------------------------------------------------------

let publishing: AbortController | undefined;
let toggle: ((kind: FeedKind) => Promise<void>) | undefined;

publishButton.addEventListener('click', async () => {
  publishButton.disabled = true;
  stopPublishing.disabled = false;
  const stop = new AbortController();
  publishing = stop;
  // Created in the click, so the browser lets it run.
  const audioContext = new AudioContext({ sampleRate: 48_000 });
  const release: (() => unknown)[] = [() => audioContext.close()];
  try {
    const microphone = (await navigator.mediaDevices.getUserMedia({ audio: voiceConstraints })).getAudioTracks()[0];
    if (!microphone) throw new Error('No microphone');
    release.push(() => microphone.stop());
    const pattern = startTestPattern(source);
    const flashes = setInterval(() => pattern.flash(), 1000);
    release.push(() => {
      clearInterval(flashes);
      pattern.stop();
    });
    // A camera track from getUserMedia goes here in a real page.
    const picture = source.captureStream(30).getVideoTracks()[0];
    if (!picture) throw new Error('The canvas gave no video track');
    release.push(() => picture.stop());
    // The signal closes the publisher whenever it aborts, so Stop aborts it only until it has connected. After that
    // the broadcast closes first, and the end catalog it sends tells viewers that it ended.
    const connecting = new AbortController();
    const cancel = () => connecting.abort(stop.signal.reason);
    stop.signal.addEventListener('abort', cancel, { once: true });
    if (stop.signal.aborted) cancel();
    const publisher = await connectSupervisedPublisher({
      ...connection('publisher', connecting.signal),
      namespace: [...room, me],
    });
    stop.signal.removeEventListener('abort', cancel);
    release.push(() => publisher.close());
    const broadcast: BroadcastPublisher = publishBroadcast(publisher, {
      video: picture,
      audio: microphone,
      audioContext,
      presence: { name: name.value },
      onEvent: (event) => say(`publisher ${event.type}: ${event.kind}`),
    });
    release.push(() => broadcast.close());
    say(`publishing as ${name.value} over ${publisher.framing}`);

    const tracks = { video: picture, audio: microphone };
    const showMuted = () => {
      const { video, audio } = broadcast.feed('main')?.media ?? {};
      videoButton.textContent = video === 'muted' ? 'Start video' : 'Stop video';
      microphoneButton.textContent = audio === 'muted' ? 'Unmute microphone' : 'Mute microphone';
    };
    // Muting keeps the track in the catalog and stops encoding; presence tells the others.
    toggle = async (kind) => {
      const main = broadcast.feed('main');
      await main?.replace(kind, main.media[kind] === 'muted' ? tracks[kind] : null);
      showMuted();
    };
    showMuted();
    videoButton.disabled = false;
    microphoneButton.disabled = false;
    const { error } = await Promise.race([broadcast.closed, aborted(stop.signal).then(() => ({ error: undefined }))]);
    if (error !== undefined) throw error;
  } catch (error) {
    if (!stop.signal.aborted) say(`publishing stopped: ${describe(error)}`);
  } finally {
    toggle = undefined;
    await releaseAll(release);
    say('stopped publishing');
    videoButton.disabled = true;
    microphoneButton.disabled = true;
    publishButton.disabled = false;
    stopPublishing.disabled = true;
  }
});
stopPublishing.addEventListener('click', () => publishing?.abort(new Error('Stopped')));
for (const [button, kind] of [
  [videoButton, 'video'],
  [microphoneButton, 'audio'],
] as const) {
  button.addEventListener('click', () => toggle?.(kind).catch((error) => say(`${kind}: ${describe(error)}`)));
}

// --- Watch ---------------------------------------------------------------------------------------------------------

/** One participant in the roster: a tile that plays their broadcast. */
interface Tile {
  readonly watcher: BroadcastWatcher;
  show(member: PresenceMember<Participant>): void;
  tick(): void;
  remove(): void;
}

interface Watching {
  readonly stop: AbortController;
  readonly context: AudioContext;
  readonly tiles: Map<string, Tile>;
  muted: boolean;
}
let watching: Watching | undefined;

/** Check a presence document: anyone whose token reaches the room can write one. */
function parseParticipant(value: unknown): Participant {
  const document = value as { name?: unknown; media?: { main?: Participant['media'] } } | null;
  if (typeof document?.name !== 'string') throw new TypeError('not a participant');
  return { name: document.name.slice(0, 40), media: { ...document.media?.main } };
}

/** The options a tile plays its audio with. The watcher reads `gain` when it starts to play, after the catalog. */
function roomAudio(room: Watching) {
  return {
    context: room.context,
    echoCancellation: true,
    get gain() {
      return room.muted ? 0 : 1;
    },
  };
}

function createTile(
  subscriber: Parameters<typeof watchBroadcast>[0],
  first: PresenceMember<Participant>,
  room: Watching,
): Tile {
  let member = first;
  const root = document.createElement('article');
  root.dataset['id'] = member.id;
  const canvas = document.createElement('canvas');
  const label = document.createElement('p');
  const state = document.createElement('p');
  state.className = 'state';
  root.append(canvas, label, state);
  roster.append(root);
  const own = member.id === me;
  const watcher = watchBroadcast(subscriber, member.namespace, {
    render: canvasRenderer(canvas),
    // Your own tile shows what the others see, without your own voice. The loopback lets Chromium's echo canceller hear
    // the others, so they do not hear themselves back through this page's microphone.
    ...(own ? {} : { audio: roomAudio(room) }),
    onEvent(event) {
      const who = member.document.name;
      // The publisher said goodbye, which is not the same as frames that stop arriving (a stall).
      if (event.type === 'state' && event.state === 'ended') say(`${who}'s broadcast ended`);
      else if (event.type === 'restart') say(`${who}'s ${event.media} restarted (${event.reason})`);
      else if (event.type === 'error') say(`${who}: ${event.kind} error: ${describe(event.error)}`);
      tile.tick();
    },
  });
  const tile: Tile = {
    watcher,
    show(next) {
      member = next;
      const { video, audio } = member.document.media;
      const notes = [
        ...(own ? ['you'] : []),
        ...(audio === 'muted' ? ['muted'] : []),
        ...(video === 'muted' ? ['video off'] : []),
      ];
      label.textContent = member.document.name + (notes.length > 0 ? ` (${notes.join(', ')})` : '');
      root.classList.toggle('video-off', video === 'muted');
      root.classList.toggle('stale', member.stale);
      tile.tick();
    },
    tick() {
      const feed = watcher.feed('main');
      const { video, audio } = feed?.stats ?? {};
      const parts = [
        watcher.state === 'ready' ? (feed?.state ?? 'no media') : watcher.state,
        ...(member.stale ? ['not responding'] : []),
        ...(video ? [`shown ${video.shown}`] : []),
        ...(audio ? [`heard ${(audio.decoded * 0.02).toFixed(1)} s`] : []),
        ...(feed?.waitingForGesture ? ['click Sound to hear'] : []),
      ];
      // Video that is switched off looks like a stall to the player; presence says which it is.
      if (feed?.state === 'stalled' && member.document.media.video === 'muted') parts[0] = 'video off';
      state.textContent = parts.join(' · ');
    },
    remove() {
      watcher.close();
      root.remove();
    },
  };
  tile.show(member);
  return tile;
}

/** Give every playing feed the room's gain. */
function setSound({ tiles, muted }: Watching) {
  for (const tile of tiles.values()) for (const feed of tile.watcher.feeds) feed.gain = muted ? 0 : 1;
}

function showSound({ context, muted }: Watching) {
  sound.textContent = context.state === 'running' && !muted ? 'Mute sound' : 'Sound';
}

async function watch() {
  watchButton.disabled = true;
  stopWatching.disabled = false;
  sound.disabled = false;
  const stop = new AbortController();
  // Without a user gesture (?watch), the context starts suspended.
  const context = new AudioContext({ sampleRate: 48_000, latencyHint: 'interactive' });
  const current: Watching = { stop, context, tiles: new Map(), muted: false };
  watching = current;
  const { tiles } = current;
  const release: (() => unknown)[] = [() => context.close()];
  context.addEventListener('statechange', () => showSound(current));
  showSound(current);
  try {
    const subscriber = await connectSupervisedSubscriber(connection('subscriber', stop.signal));
    release.push(() => subscriber.close());
    release.push(() => {
      for (const tile of tiles.values()) tile.remove();
      tiles.clear();
    });
    const failed = new Promise<never>((_, reject) => {
      const view: PresenceView<Participant> = createPresenceView(
        subscriber,
        { prefix: room, parse: parseParticipant },
        {
          onChanged({ joined, left, updated, stale, resumed, initial }) {
            for (const member of left) {
              say(`${member.document.name} left`);
              tiles.get(member.id)?.remove();
              tiles.delete(member.id);
            }
            for (const member of joined) {
              say(`${member.document.name} ${initial ? 'is here' : 'joined'}`);
              tiles.set(member.id, createTile(subscriber, member, current));
            }
            for (const member of [...updated, ...stale, ...resumed]) tiles.get(member.id)?.show(member);
          },
          onError: reject,
        },
      );
      release.push(() => view.close());
    });
    const ticker = setInterval(() => {
      for (const tile of tiles.values()) tile.tick();
    }, 500);
    release.push(() => clearInterval(ticker));
    say(`watching the room over ${subscriber.framing}`);
    await Promise.race([
      failed,
      aborted(stop.signal),
      subscriber.closed.then(({ error }) => {
        throw error ?? new Error('The subscriber closed');
      }),
    ]);
  } catch (error) {
    if (!stop.signal.aborted) say(`watching stopped: ${describe(error)}`);
  } finally {
    await releaseAll(release);
    say('stopped watching');
    watching = undefined;
    watchButton.disabled = false;
    sound.disabled = true;
    stopWatching.disabled = true;
  }
}

watchButton.addEventListener('click', watch);
stopWatching.addEventListener('click', () => watching?.stop.abort(new Error('Stopped')));
// A suspended context needs a gesture to run. After that the button mutes by gain, so audio still drives the clock.
sound.addEventListener('click', async () => {
  if (!watching) return;
  const { context } = watching;
  const running = context.state === 'running';
  watching.muted = running && !watching.muted;
  setSound(watching);
  if (!running) await context.resume();
  if (watching) showSound(watching);
});
if (query.has('watch')) watch();
