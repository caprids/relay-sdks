import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { dirname, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';

// The WebCodecs example page, end to end: examples/webcodecs/serve.mjs serves it, and two tabs, Ada and Bob, meet in one
// room on the Relay. RELAY_TOKEN is required. RELAY_URL defaults to relay.mux.global at the token's root; set it to test
// one region, as https://ord.relay.mux.global/<root>. With a bare-host RELAY_URL, RELAY_NAMESPACE_PREFIX has to start
// with the token's root, or the tabs connect and never see each other. Both publish and watch. The test clicks the page's own buttons and reads its roster, through a
// mute and an unmute of each kind, both tabs' connections dropped, and Ada leaving. It needs a relay that serves
// namespace discovery, which the in-memory hub does not. WEBCODECS_PAGE_BROWSER is chromium (default) or firefox.
// WEBCODECS_PAGE_WIRE is what the page has to connect with, for publishing and watching alike:
//   webtransport (default)  the page as a browser with WebTransport opens it
//   websocket               the page opened with ?websocket
//   missing                 no WebTransport in the browser: the page has to fall back
//   blocked                 WebTransport dials an address that never answers, as where UDP is blocked: likewise
//   safari                  Safari's user agent: the page has to pick WebSocket and never open a WebTransport
// Only the first may end up on WebTransport. It may not have to: a slow handshake loses to WebSocket there too.

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const token = process.env.RELAY_TOKEN;
assert(token, 'RELAY_TOKEN is required');
const browserName = process.env.WEBCODECS_PAGE_BROWSER ?? 'chromium';
assert(['chromium', 'firefox'].includes(browserName), `Unknown WEBCODECS_PAGE_BROWSER: ${browserName}`);
const wire = process.env.WEBCODECS_PAGE_WIRE ?? 'webtransport';
assert(
  ['webtransport', 'websocket', 'missing', 'blocked', 'safari'].includes(wire),
  `Unknown WEBCODECS_PAGE_WIRE: ${wire}`,
);
const report = (value) => console.log(JSON.stringify(value).replaceAll(token, '[redacted]'));
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const room = `${process.env.RELAY_NAMESPACE_PREFIX ?? 'relay-sdk-smoke'}/webcodecs-page-${randomUUID()}`;
const server = spawn(
  process.execPath,
  [resolve(root, 'examples/webcodecs/serve.mjs'), '--namespace', room, '--port', '0'],
  { stdio: ['ignore', 'pipe', 'inherit'] },
);
const url = await new Promise((resolve, reject) => {
  server.once('exit', (code) => reject(new Error(`serve.mjs exited with ${code}`)));
  createInterface({ input: server.stdout }).once('line', (line) => resolve(line.match(/http:\S+/)?.[0]));
});
const { chromium, firefox } = await import('playwright');
// The autoplay policy stays the browser's own, so the watcher that opens with ?watch has to wait for its click.
const browser = await (browserName === 'chromium'
  ? chromium.launch({
      headless: true,
      args: ['--use-fake-ui-for-media-stream', '--use-fake-device-for-media-stream'],
    })
  : firefox.launch({
      headless: true,
      firefoxUserPrefs: { 'media.navigator.streams.fake': true, 'media.navigator.permission.disabled': true },
    }));

/** Keep every transport the page opens, so the test can drop them as a network change would, and break WebTransport. */
const trackTransports = (wire) => {
  const open = [];
  globalThis.webTransports = 0;
  if (wire === 'missing') delete globalThis.WebTransport;
  for (const name of ['WebTransport', 'WebSocketStream', 'WebSocket']) {
    const Native = globalThis[name];
    if (!Native) continue;
    globalThis[name] = class extends Native {
      constructor(...args) {
        // 192.0.2.0/24 is reserved for documentation: nothing answers there.
        if (wire === 'blocked' && name === 'WebTransport') args[0] = 'https://192.0.2.1/';
        super(...args);
        open.push(this);
        if (name === 'WebTransport') globalThis.webTransports++;
      }
    };
  }
  globalThis.dropTransports = () => {
    for (const transport of open.splice(0)) transport.close();
  };
};

const SAFARI =
  'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/27.2 Safari/605.1.15';

async function openTab(name, query) {
  const context = await browser.newContext(wire === 'safari' ? { userAgent: SAFARI } : {});
  const page = await context.newPage();
  page.on('pageerror', (error) => {
    report({ tab: name, pageerror: error.message });
    errors.push(error.message);
  });
  await page.addInitScript(trackTransports, wire);
  const search = new URLSearchParams(
    [...query, ...(wire === 'websocket' ? ['websocket'] : [])].map((key) => [key, '']),
  );
  await page.goto(`${url}?${search}`);
  await page.fill('#name', name);
  return {
    name,
    page,
    click: (id) => page.click(`#${id}:not([disabled])`),
    /** What this tab's roster says about a participant, or `undefined` when it lists none of that name. */
    sees: (who) =>
      page.evaluate((who) => {
        for (const tile of document.querySelectorAll('#roster article')) {
          const [label, state] = [...tile.querySelectorAll('p')].map((line) => line.textContent ?? '');
          if (!label.startsWith(who)) continue;
          const shown = Number(/shown (\d+)/.exec(state)?.[1] ?? 0);
          const heard = Number(/heard ([\d.]+)/.exec(state)?.[1] ?? 0);
          return { label, state, shown, heard };
        }
        return undefined;
      }, who),
    log: () => page.locator('#log').textContent(),
    drop: () => page.evaluate(() => globalThis.dropTransports()),
  };
}

const errors = [];
async function until(what, condition, timeoutMs = 20_000) {
  const startedAt = performance.now();
  for (;;) {
    const value = await condition();
    if (value) {
      report({ step: what, result: 'PASS', ms: Math.round(performance.now() - startedAt) });
      return;
    }
    if (performance.now() - startedAt > timeoutMs) {
      for (const tab of tabs) {
        report({ tab: tab.name, log: await tab.log(), sees: [await tab.sees('Ada'), await tab.sees('Bob')] });
      }
      throw new Error(`Timed out: ${what}`);
    }
    await sleep(200);
  }
}
/** Whether the counter moved by `least` over the next second: media arrives now, not only at some time before. */
async function moving(tab, who, counter, least) {
  const before = await tab.sees(who);
  await sleep(1_000);
  const after = await tab.sees(who);
  return Boolean(before && after && after[counter] - before[counter] >= least);
}
const plays = async (tab, who) => (await moving(tab, who, 'shown', 15)) && (await moving(tab, who, 'heard', 0.5));

const tabs = [];
let failed = true;
try {
  const ada = await openTab('Ada', []);
  const bob = await openTab('Bob', ['watch']);
  tabs.push(ada, bob);
  await ada.click('publish');
  await until('Bob sees Ada', async () => (await moving(bob, 'Ada', 'shown', 15)) && bob.sees('Ada'));
  await until('audio waits for the click', async () => (await bob.sees('Ada'))?.state.includes('click Sound'));
  await bob.click('sound');
  await until('Bob hears Ada', () => moving(bob, 'Ada', 'heard', 0.5));
  await bob.click('publish');
  await ada.click('watch');
  await until('Ada sees and hears Bob', () => plays(ada, 'Bob'));
  await until('Ada sees herself', async () => (await ada.sees('Ada'))?.label.includes('you'));

  const overs = await Promise.all(
    tabs.map(async (tab) => ({
      tab: tab.name,
      publishing: /publishing as .* over (\S+)/.exec(await tab.log())?.[1],
      watching: /watching the room over (\S+)/.exec(await tab.log())?.[1],
      fallback: /using WebSocket: (.*)/.exec(await tab.log())?.[1],
      webTransports: await tab.page.evaluate(() => globalThis.webTransports),
    })),
  );
  for (const over of overs) {
    report({ step: 'transports', ...over });
    if (wire === 'webtransport') continue;
    assert.deepEqual([over.publishing, over.watching], ['websocket', 'websocket']);
    if (wire === 'missing') assert.equal(over.fallback, 'WebTransport unavailable');
    else if (wire === 'blocked') assert(over.fallback && over.webTransports >= 2, 'No fallback from WebTransport');
    else assert(!over.fallback && over.webTransports === 0, 'The page opened a WebTransport');
  }

  await ada.click('microphone');
  await until('Bob sees Ada muted', async () => (await bob.sees('Ada'))?.label.includes('muted'));
  await until('Ada goes quiet', async () => !(await moving(bob, 'Ada', 'heard', 0.1)));
  await ada.click('microphone');
  await until('Ada unmutes', async () => !(await bob.sees('Ada'))?.label.includes('muted') && plays(bob, 'Ada'));
  await ada.click('video');
  await until('Bob sees Ada’s video off', async () => {
    const seen = await bob.sees('Ada');
    return seen?.label.includes('video off') && seen.state.startsWith('video off');
  });
  await ada.click('video');
  await until('Ada’s video is back', async () => !(await bob.sees('Ada'))?.label.includes('off') && plays(bob, 'Ada'));

  await Promise.all([ada.drop(), bob.drop()]);
  await until('both tabs reconnect', async () =>
    (await Promise.all(tabs.map((tab) => tab.log()))).every(
      (log) => log.includes('publisher reconnecting') && log.includes('subscriber reconnecting'),
    ),
  );
  await until('Bob plays Ada after the reconnect', () => plays(bob, 'Ada'), 40_000);
  await until('Ada plays Bob after the reconnect', () => plays(ada, 'Bob'), 40_000);

  await ada.click('stop-publishing');
  await until('Bob sees Ada leave', async () => !(await bob.sees('Ada')) && (await bob.log()).includes('Ada left'));
  assert((await bob.log()).includes("Ada's broadcast ended"), 'Bob heard no end of the broadcast');
  assert.deepEqual(errors, []);
  failed = false;
} catch (error) {
  report({ error: error instanceof Error ? error.message : String(error) });
} finally {
  await browser.close();
  server.kill();
}
report({ browser: browserName, wire, result: failed ? 'FAIL' : 'PASS' });
process.exitCode = failed ? 1 : 0;
