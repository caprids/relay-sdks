/**
 * The voice bot page served by serve.mjs: a Talk button that connects to the Relay, publishes the microphone and plays
 * the bot, and a log of what happens. serve.mjs puts the endpoint, the conversation's namespace and, from RELAY_TOKEN,
 * the token in `window.voiceBot`. It connects over WebSocket in Safari, or with `?websocket`.
 */
import { warmAudioPlayer } from '@caprid/moq-media';
import { connectSupervisedPublisher, connectSupervisedSubscriber } from '@caprid/relay';
import { voiceConstraints } from '@caprid/relay-browser/publish';
import { createWebSocketTransport, withWebSocketFallback } from '@caprid/relay-websocket';
import type { AudioListener } from './listen-audio.js';
import { talkToBot } from './talk-to-bot.js';

declare global {
  interface Window {
    voiceBot: { url?: string; namespace: string[]; token?: string };
  }
}

const element = <T extends HTMLElement>(id: string) => document.getElementById(id) as T;
const talk = element<HTMLButtonElement>('talk');
const hangUp = element<HTMLButtonElement>('hang-up');
const token = element<HTMLInputElement>('token');
const status = element<HTMLElement>('status');
const said = element<HTMLElement>('said');
const log = element<HTMLElement>('log');
const { url, namespace } = window.voiceBot;
token.value = window.voiceBot.token ?? '';
element<HTMLElement>('where').textContent = `${namespace.join('/')} on ${url ?? 'the default relay'}`;

const say = (line: string) => {
  log.textContent = `${new Date().toLocaleTimeString()} ${line}\n${log.textContent}`;
};
const describe = (error: unknown) => {
  if (error instanceof Error) return `${error.name}: ${error.message}`;
  // Not every failure is an Error, and "[object Object]" says nothing.
  try {
    return typeof error === 'object' && error !== null ? JSON.stringify(error) : String(error);
  } catch {
    return String(error);
  }
};

/**
 * Safari's WebTransport stops receiving after some minutes, so Safari gets WebSocket, and so does every iOS browser,
 * since they all run on Safari's engine. `?websocket` asks for it anywhere. Other browsers get WebTransport, with
 * WebSocket where it is missing or cannot connect, as on a network that blocks UDP.
 */
const isSafari = /AppleWebKit\//.test(navigator.userAgent) && !/Chrom(e|ium)\//.test(navigator.userAgent);
const createTransport =
  isSafari || new URLSearchParams(location.search).has('websocket')
    ? createWebSocketTransport()
    : withWebSocketFallback({ onFallback: ({ reason }) => say(`using WebSocket: WebTransport ${reason}`) });

let call: AbortController | undefined;

talk.addEventListener('click', async () => {
  talk.disabled = true;
  hangUp.disabled = false;
  const stop = new AbortController();
  call = stop;
  // Created in the click, so the browser lets it play.
  const context = new AudioContext({ sampleRate: 48_000, latencyHint: 'interactive' });
  // Load the player's worklet module and libopus while the microphone prompt and the connects go on; the listener finds
  // them loaded. A failure shows when the listener creates its player.
  warmAudioPlayer(context).catch(() => {});
  let stats: ReturnType<typeof setInterval> | undefined;
  const release: (() => unknown)[] = [() => context.close()];
  try {
    const stream = await navigator.mediaDevices.getUserMedia({ audio: voiceConstraints });
    release.push(() => {
      for (const track of stream.getTracks()) track.stop();
    });
    stop.signal.throwIfAborted();
    const connection = {
      // With no URL, the SDK uses its default relay at the token's root.
      ...(url === undefined ? {} : { url }),
      getToken: () => token.value || undefined,
      signal: stop.signal,
      createTransport,
    };
    const userNamespace = [...namespace, 'user'];
    const reconnecting = (side: string) => (state: string, error: unknown) => {
      if (state === 'reconnecting') say(`${side} reconnecting${error === undefined ? '' : `: ${describe(error)}`}`);
    };
    // Hanging up while connecting ends the attempts. The bot wants the user's tracks on this namespace itself, so each
    // connection serves it rather than a generation below it.
    const publisher = await connectSupervisedPublisher({
      ...connection,
      namespace: userNamespace,
      generations: false,
      onStatus: reconnecting('publisher'),
    });
    release.push(() => publisher.close());
    // Supervised: it reconnects, and its wants follow the bot's newest generation.
    const subscriber = await connectSupervisedSubscriber({
      ...connection,
      onStatus: reconnecting('subscriber'),
    });
    release.push(() => subscriber.close());
    say(`talking over ${publisher.framing}, listening over ${subscriber.framing}; waiting for the bot`);
    let interrupts = 0;
    let playing: AudioListener | undefined;
    await talkToBot(publisher, subscriber, {
      signal: stop.signal,
      botNamespace: [...namespace, 'bot'],
      context,
      microphone: stream.getAudioTracks()[0] as MediaStreamTrack,
      onListening(listener: AudioListener) {
        playing = listener;
        say('the bot is on: say something, pause, and it answers; talk over it and it stops');
        stats = setInterval(() => {
          const { decoded, bufferedUs, underruns, cutUs } = listener.input.stats;
          status.textContent =
            `heard ${(decoded * 0.02).toFixed(1)} s · buffered ${Math.round(bufferedUs / 1000)} ms · ` +
            `underruns ${underruns} · interrupts ${interrupts} · cut ${Math.round(cutUs / 1000)} ms`;
          // What the bot has said so far: each segment once its audio plays, marked where it was talked over.
          said.textContent = listener.transcript
            .linesAt(listener.clock.position())
            .map((line) => `bot: ${line.text}${line.cut ? ' —' : ''}`)
            .join('\n');
        }, 250);
      },
      onRestarted({ reason, namespace: from }) {
        // The same listener plays on: the bot came back as a newer generation, or the subscriber reconnected.
        say(`the bot's audio restarted (${reason}) after ${from.at(-1)}; playing the new one`);
      },
      onInterrupt(interrupt) {
        interrupts++;
        // untilUs is about when the bot stopped, on its clock: how long the interrupt took to land, give or take skew.
        const lateMs = Math.round(Date.now() - interrupt.untilUs / 1000);
        say(`interrupted: the bot stopped and the player dropped what it held, ${lateMs} ms after its last audio`);
      },
      onTranscript(segment) {
        // How far ahead of its audio the text arrived: the margin it has to show on time.
        const position = playing?.clock.position();
        if (segment.final || position === undefined) return;
        say(`text arrived ${Math.round((segment.fromUs - position) / 1000)} ms before its audio played`);
      },
      onError: (error) => say(describe(error)),
    });
  } catch (error) {
    if (!stop.signal.aborted) say(`stopped: ${describe(error)}`);
  } finally {
    clearInterval(stats);
    for (const undo of release.reverse()) {
      try {
        await undo();
      } catch {}
    }
    say('hung up');
    talk.disabled = false;
    hangUp.disabled = true;
  }
});

hangUp.addEventListener('click', () => call?.abort(new Error('Hung up')));
