import type { AudioPlayer, EchoCancellationLoopback } from '@caprid/moq-media';

/** Where one context's output stands: loading the player, playing through it, or failed to load it. */
export type AudioOutputState =
  | { readonly state: 'loading' }
  | { readonly state: 'ready'; readonly player: AudioPlayer }
  | { readonly state: 'failed'; readonly error: unknown };

/** One `AudioContext`'s player, shared by every feed a watcher plays through that context. */
export interface AudioOutput {
  readonly context: AudioContext;
  readonly status: AudioOutputState;
  /** Whether the context runs. Until it does, feeds hold their audio back. */
  readonly running: boolean;
  /** Start loading the player, once: call it when the context runs. */
  start(): void;
  close(): void;
}

export interface AudioOutputOptions {
  /** Route the player through Chromium's echo-cancellation loopback instead of straight to the destination. */
  echoCancellation: boolean;
  /** The context's state or the player's changed. */
  onChange(): void;
  /** The loopback failed; the player plays straight to the destination instead. */
  onLoopbackError(error: unknown): void;
}

/** Whether this is Chromium, whose echo canceller hears only audio that WebRTC plays. */
function isChromium(): boolean {
  const brands = (globalThis.navigator as { userAgentData?: { brands?: { brand: string }[] } } | undefined)
    ?.userAgentData?.brands;
  return brands?.some(({ brand }) => brand === 'Chromium') ?? false;
}

export function createAudioOutput(context: AudioContext, options: AudioOutputOptions): AudioOutput {
  let status: AudioOutputState = { state: 'loading' };
  let started = false;
  let closed = false;
  let player: AudioPlayer | undefined;
  let loopback: EchoCancellationLoopback | undefined;
  const onStateChange = () => {
    if (!closed) options.onChange();
  };
  context.addEventListener('statechange', onStateChange);

  const route = async (loaded: AudioPlayer) => {
    if (options.echoCancellation && isChromium()) {
      try {
        const { createEchoCancellationLoopback } = await import('./audio-modules.js');
        const opened = await createEchoCancellationLoopback(context, loaded.output);
        if (closed) {
          opened.close();
          return;
        }
        loopback = opened;
        return;
      } catch (error) {
        if (closed) return;
        options.onLoopbackError(error);
      }
    }
    loaded.output.connect(context.destination);
  };

  return {
    context,
    get status() {
      return status;
    },
    get running() {
      return context.state === 'running';
    },
    start() {
      if (started || closed) return;
      started = true;
      import('./audio-modules.js')
        .then(({ createAudioPlayer }) => createAudioPlayer({ context }))
        .then(
          async (loaded) => {
            if (closed) {
              loaded.close();
              return;
            }
            player = loaded;
            await route(loaded);
            if (closed) return;
            status = { state: 'ready', player: loaded };
            options.onChange();
          },
          (error: unknown) => {
            if (closed) return;
            status = { state: 'failed', error };
            options.onChange();
          },
        );
    },
    close() {
      if (closed) return;
      closed = true;
      context.removeEventListener('statechange', onStateChange);
      loopback?.close();
      player?.close();
    },
  };
}
