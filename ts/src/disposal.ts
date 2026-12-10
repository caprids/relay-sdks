/// <reference lib="esnext.disposable" preserve="true" />
/**
 * Scoped release (`using` and `await using`) for connections, supervisors, and event views. Each disposer calls
 * `close()`, matching Python's `__aexit__`. See spec/behavior.md, "Scoped release".
 *
 * These helpers install a disposer only where the runtime defines the symbol and never polyfill it. The package has
 * no side effects and does not patch `Symbol` in host apps. The property is non-enumerable, so spreading an object
 * (as `connectRelay` spreads its subscriber) does not copy it.
 */

/** The well-known symbols this runtime defines, as `Symbol` itself carries them; injectable so tests can omit them. */
export interface DisposalSymbols {
  readonly dispose?: symbol | undefined;
  readonly asyncDispose?: symbol | undefined;
}

const runtimeSymbols = (): DisposalSymbols => Symbol as DisposalSymbols;

function install(target: object, key: symbol | undefined, value: () => unknown): void {
  if (typeof key !== 'symbol') return;
  Object.defineProperty(target, key, { value, writable: true, configurable: true, enumerable: false });
}

/**
 * Give `target` a `[Symbol.dispose]` that calls its `close()`, and return it as `T`. Name `T` (the interface being
 * built) so the object literal keeps its contextual types.
 */
export function disposable<T extends Disposable & { close(): unknown }>(
  target: Omit<T, typeof Symbol.dispose>,
  symbols: DisposalSymbols = runtimeSymbols(),
): T {
  install(target, symbols.dispose, () => {
    // A close() that returns a promise (RelaySession's) settles on its own; this only starts it.
    void target.close();
  });
  return target as T;
}

/** Give `target` a `[Symbol.asyncDispose]` that returns its `close()`, and return it as `T`; see {@link disposable}. */
export function asyncDisposable<T extends AsyncDisposable & { close(): Promise<void> }>(
  target: Omit<T, typeof Symbol.asyncDispose>,
  symbols: DisposalSymbols = runtimeSymbols(),
): T {
  install(target, symbols.asyncDispose, () => target.close());
  return target as T;
}
