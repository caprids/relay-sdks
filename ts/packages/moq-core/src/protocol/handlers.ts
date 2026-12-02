/** The arguments of an optional handler property `K` on `T`. */
type HandlerArgs<T, K extends keyof T> = NonNullable<T[K]> extends (...args: infer A) => unknown ? A : never;

/**
 * Call the application's handler `owner[name]`, if it has one, and contain what it throws (spec/behavior.md,
 * "Synchronous callback policy").
 *
 * A handler is the application's code, so its throw is never a stream reset, a protocol violation or a reason to
 * cancel the request: it is logged, with the thrown value as the `cause`, and the session carries on delivering,
 * to the same handler as to the rest.
 */
export function callHandler<T extends object, K extends keyof T>(owner: T, name: K, ...args: HandlerArgs<T, K>): void {
  const handler = owner[name];
  if (typeof handler !== 'function') return;

  try {
    Reflect.apply(handler, owner, args);
  } catch (error) {
    // biome-ignore lint/suspicious/noConsole: the application's handler failed and has no caller to report to
    console.error(new Error(`${String(name)} threw; the session carries on`, { cause: error }));
  }
}
