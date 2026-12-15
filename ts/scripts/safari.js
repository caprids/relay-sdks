import { spawn } from 'node:child_process';
import { createServer } from 'node:net';

const POLL_MS = 500;
const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/** A port nothing listens on at the time of asking. */
async function freePort() {
  const probe = createServer();
  await new Promise((resolve, reject) => {
    probe.once('error', reject);
    probe.listen(0, '127.0.0.1', resolve);
  });
  const { port } = probe.address();
  await new Promise((resolve) => probe.close(resolve));
  return port;
}

/**
 * Drive the Safari installed on this Mac through `safaridriver`, speaking W3C WebDriver over fetch. Playwright's WebKit
 * build is not Safari: it has neither Safari's media stack nor its network stack, so a "Safari run" means this.
 * Safari must allow it once: Settings, Developer, "Allow remote automation" (or `safaridriver --enable`).
 * The automation window opens on screen; Safari has no headless mode. Autoplay is allowed in it, so an `AudioContext`
 * runs without a user gesture.
 *
 * Resolves with `evaluate`, which loads `url` and runs `inPage(argument)` there, and `close`. Inside the page,
 * `window.reportPhase(value)` hands `value` to `report`, as Playwright's `exposeFunction` does for the other browsers;
 * uncaught page errors arrive as `{ pageerror }`. `evaluate` resolves with what `inPage` resolves with and rejects
 * with its error's message.
 */
export async function launchSafari({ report }) {
  const port = await freePort();
  const driver = spawn('/usr/bin/safaridriver', ['-p', String(port)], { stdio: 'ignore' });
  // A driver that never started emits `error` and need not emit `exit`, so it counts as gone too.
  let exited = false;
  const failed = new Promise((_, reject) => {
    driver.once('error', (error) => {
      if (driver.pid === undefined) exited = true;
      reject(new Error(`safaridriver did not start: ${error.message}`));
    });
    driver.once('exit', (code) => {
      exited = true;
      reject(new Error(`safaridriver exited with code ${code}`));
    });
  });
  failed.catch(() => {});

  const command = async (method, path, body, signal) => {
    const response = await fetch(`http://127.0.0.1:${port}${path}`, {
      method,
      headers: { 'Content-Type': 'application/json' },
      body: body === undefined ? undefined : JSON.stringify(body),
      signal,
    });
    const { value } = await response.json();
    if (!response.ok) throw new Error(`safaridriver: ${value?.error}: ${value?.message}`);
    return value;
  };

  let session;
  // Shutdown is bounded: a driver that stalls the session's deletion or ignores SIGTERM must not hang the test run.
  const exitWithin = (ms) =>
    new Promise((resolve) => {
      const timer = setTimeout(() => resolve(false), ms);
      timer.unref();
      driver.once('exit', () => {
        clearTimeout(timer);
        resolve(true);
      });
    });
  const close = async () => {
    if (session) await command('DELETE', `/session/${session}`, undefined, AbortSignal.timeout(5_000)).catch(() => {});
    if (!exited && driver.pid !== undefined && driver.exitCode === null && driver.signalCode === null) {
      const gone = exitWithin(5_000);
      // kill() returns false, and may emit 'error', when the signal cannot be sent.
      if (driver.kill() && (await gone)) return;
      const killed = exitWithin(2_000);
      if (driver.kill('SIGKILL') && (await killed)) return;
      console.error(`safaridriver (pid ${driver.pid}) did not exit; leaving it`);
      driver.unref();
    }
  };

  try {
    // safaridriver prints nothing when it starts listening, so ask until it answers.
    // The loop ends with the driver too, or it would keep the process alive after a failed start.
    const listening = async () => {
      while (!exited) {
        try {
          await command('GET', '/status');
          return;
        } catch {
          await pause(100);
        }
      }
    };
    await Promise.race([listening(), failed]);
    const created = await command('POST', '/session', {
      capabilities: { alwaysMatch: { browserName: 'safari', 'webkit:alwaysAllowAutoplay': true } },
    });
    session = created.sessionId;
  } catch (error) {
    await close();
    throw error;
  }

  const evaluate = async (url, inPage, argument) => {
    const base = `/session/${session}`;
    await command('POST', `${base}/url`, { url });
    // The run is started and then polled, not awaited in one async script: progress reaches the launcher as it
    // happens, and a run that never finishes still shows how far it got.
    await command('POST', `${base}/execute/sync`, {
      script: `
        const run = (window.__run = { reports: [] });
        window.reportPhase = (value) => void run.reports.push(value);
        window.addEventListener('error', (event) => run.reports.push({ pageerror: String(event.message) }));
        window.addEventListener('unhandledrejection', (event) =>
          run.reports.push({ pageerror: String(event.reason?.message ?? event.reason) }),
        );
        (${inPage})(arguments[0]).then(
          (result) => { run.done = { result }; },
          (error) => { run.done = { error: String(error?.message ?? error) }; },
        );
      `,
      args: [argument],
    });
    let seen = 0;
    for (;;) {
      const run = await command('POST', `${base}/execute/sync`, { script: 'return window.__run;', args: [] });
      for (const value of run.reports.slice(seen)) report(value);
      seen = run.reports.length;
      if (run.done?.error !== undefined) throw new Error(run.done.error);
      if (run.done) return run.done.result;
      await pause(POLL_MS);
    }
  };

  return { evaluate, close };
}
