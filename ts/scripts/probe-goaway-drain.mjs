// Opt-in live check of a supervised publisher and subscriber across a relay drain (spec/behavior.md, "Rotation": a
// GOAWAY rotates). In Node over native QUIC; run after `pnpm build` and `pnpm --filter @caprid/relay-quic build:native`.
//
// It starts two moq-relay processes on loopback, relay-1 on 127.0.0.1:RELAY_PORT and relay-2 on the next port, each
// meshed to the other, with a fresh self-signed certificate and anonymous access. The clients dial the region name
// `https://relay.test:RELAY_PORT`, which a resolver the probe controls points at relay-1: the clients' transport
// factory dials whichever relay the name points at, as a regional load balancer or DNS would. A supervised publisher
// writes one object every FRAME_MS (a group every GROUP_MS) on one track, and a supervised subscriber in the same
// process wants it, following generations. After WARMUP_MS the name is pointed at relay-2, and STEER_LEAD_MS later
// relay-1 gets SIGTERM with `--drain-timeout DRAIN_TIMEOUT`: it sends GOAWAY and serves on until the timeout. The
// probe prints, as JSON, the longest gap between objects received around the drain, the objects lost, every status
// change and generation, and exits 1 if the gap reaches MAX_GAP_MS or more than MAX_LOST objects are lost.
//
// SIGNAL=SIGKILL makes it a crash instead: relay-1 dies without a GOAWAY or a CONNECTION_CLOSE, and the clients on it
// notice only when their QUIC idle timeout passes; `detectionMs` is the time from the kill to the subscriber's
// `reconnecting`. PUBLISHER_RELAY=2 puts the publisher on relay-2 from the start, so the crash takes only the
// subscriber's connection, as when a publisher and its subscriber sit on different relays of a region. For a crash
// run, set MAX_GAP_MS and MAX_LOST to what it may lose, or read the numbers and ignore the exit code.
//
// Environment: MOQ_RELAY (path to the moq-relay binary, required; measured with 0.17.18), RELAY_PORT (default 14443),
// WARMUP_MS (3000), STEER_LEAD_MS (500), DRAIN_TIMEOUT (10s), AFTER_MS (time to run after the signal, default 13000),
// FRAME_MS (20), GROUP_MS (1000), MAX_GAP_MS (100), MESH (1; 0 runs the relays unmeshed), RELAY_LOG (a directory for
// the relays' logs; default the temporary directory, which is removed unless the run fails), SIGNAL (SIGTERM),
// PUBLISHER_RELAY (1), MAX_LOST (0).
//
//   MOQ_RELAY=~/.cargo/bin/moq-relay node scripts/probe-goaway-drain.mjs
import { execFileSync, spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { createWriteStream, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { connectSupervisedPublisher, connectSupervisedSubscriber } from '@caprid/relay/node';
import { nativeQuicTransport } from '@caprid/relay-quic';

const env = process.env;
const relayBinary = env.MOQ_RELAY;
if (!relayBinary) throw new Error('MOQ_RELAY (the moq-relay binary) is required');
const port = Number(env.RELAY_PORT ?? 14443);
const warmupMs = Number(env.WARMUP_MS ?? 3000);
const steerLeadMs = Number(env.STEER_LEAD_MS ?? 500);
const drainTimeout = env.DRAIN_TIMEOUT ?? '10s';
const afterMs = Number(env.AFTER_MS ?? 13000);
const frameMs = Number(env.FRAME_MS ?? 20);
const groupMs = Number(env.GROUP_MS ?? 1000);
const maxGapMs = Number(env.MAX_GAP_MS ?? 100);
const mesh = env.MESH !== '0';
const signal = env.SIGNAL ?? 'SIGTERM';
const publisherRelay = Number(env.PUBLISHER_RELAY ?? 1);
if (publisherRelay !== 1 && publisherRelay !== 2) throw new Error('PUBLISHER_RELAY must be 1 or 2');
const maxLost = Number(env.MAX_LOST ?? 0);

const dir = mkdtempSync(join(tmpdir(), 'goaway-drain-'));
const logDir = env.RELAY_LOG ?? dir;
const ca = join(dir, 'ca.pem');
const cert = join(dir, 'cert.pem');
const key = join(dir, 'key.pem');
// A throwaway CA and a leaf it signs: rustls refuses a self-signed CA certificate as the server's own.
const ec = ['-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:P-256', '-nodes'];
const openssl = (args) => execFileSync('openssl', args, { stdio: 'ignore' });
openssl(['req', '-x509', ...ec, '-keyout', join(dir, 'ca-key.pem'), '-out', ca, '-days', '7', '-subj', '/CN=probe-ca']);
openssl(['req', ...ec, '-keyout', key, '-out', join(dir, 'leaf.csr'), '-subj', '/CN=relay.test']);
writeFileSync(
  join(dir, 'leaf.ext'),
  'subjectAltName=DNS:relay.test,DNS:localhost,IP:127.0.0.1\nbasicConstraints=CA:FALSE\nextendedKeyUsage=serverAuth\n',
);
openssl([
  'x509',
  '-req',
  '-in',
  join(dir, 'leaf.csr'),
  '-CA',
  ca,
  '-CAkey',
  join(dir, 'ca-key.pem'),
  '-CAcreateserial',
  '-out',
  cert,
  '-days',
  '7',
  '-extfile',
  join(dir, 'leaf.ext'),
]);

const startMs = performance.now();
const at = () => Math.round(performance.now() - startMs);
const events = [];
const note = (what, detail) => events.push(detail === undefined ? [at(), what] : [at(), what, detail]);

const relays = [port, port + 1].map((listen, index) => {
  const peer = index === 0 ? port + 1 : port;
  const args = [
    '--listen',
    `127.0.0.1:${listen}`,
    '--listen-tls-cert',
    cert,
    '--listen-tls-key',
    key,
    '--auth-public',
    '**',
    '--drain-timeout',
    drainTimeout,
    '--log-level',
    'info',
  ];
  if (mesh) {
    args.push(
      '--cluster-connect',
      `https://127.0.0.1:${peer}/`,
      '--connect-tls-root',
      ca,
      '--connect-version',
      'moq-transport-22',
    );
  }
  const log = createWriteStream(join(logDir, `relay-${index + 1}.log`));
  const child = spawn(relayBinary, args, { stdio: ['ignore', 'pipe', 'pipe'] });
  child.stdout.pipe(log);
  child.stderr.pipe(log);
  child.on('exit', (code, signal) => note(`relay-${index + 1} exited`, { code, signal }));
  return { child, port: listen };
});
const stopRelays = () => {
  for (const { child } of relays) if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
};
process.on('exit', stopRelays);
for (const name of ['SIGINT', 'SIGTERM']) {
  process.on(name, () => {
    stopRelays();
    process.exit(1);
  });
}
// Nothing here should take long: a run that hangs fails, with the relays stopped.
setTimeout(
  () => {
    console.error(`timed out; relay logs in ${logDir}`);
    process.exit(1);
  },
  warmupMs + steerLeadMs + afterMs + 30_000,
).unref();

// The region name: the relay `relay.test` points at, which the transport factory dials.
let routed = relays[0].port;
const dials = [];
const quic = nativeQuicTransport({ ca: readFileSync(ca) });
/** A transport factory that dials `relay.test` at the relay `route()` names. */
const dialing = (route) => (url, protocols) => {
  const target = new URL(url);
  if (target.hostname === 'relay.test') {
    target.hostname = '127.0.0.1';
    target.port = String(route());
  }
  dials.push([at(), target.port]);
  return quic(target.href, protocols);
};
const createTransport = dialing(() => routed);

await new Promise((resolve) => setTimeout(resolve, 500));
const url = `https://relay.test:${port}/`;
const root = ['goaway-drain', randomUUID()];
const getToken = () => undefined;

const publisher = await connectSupervisedPublisher({
  url,
  namespace: root,
  getToken,
  // On relay-2 throughout with PUBLISHER_RELAY=2, else wherever the name points.
  createTransport: publisherRelay === 2 ? dialing(() => relays[1].port) : createTransport,
  onStatus: (status, error) => note(`publisher ${status}`, error && String(error)),
  onGeneration: ({ generation }) => note('publisher generation', generation),
});
const track = publisher.registerTrack({ track: 'frames' });

const arrivals = [];
/** When the subscriber first went `reconnecting` after the signal. */
let reconnectingAt;
let drainAt;
const subscriber = await connectSupervisedSubscriber({
  url,
  getToken,
  createTransport,
  onStatus: (status, error) => {
    note(`subscriber ${status}`, error && String(error));
    if (status === 'reconnecting' && drainAt !== undefined && reconnectingAt === undefined) {
      reconnectingAt = performance.now();
    }
  },
});
subscriber.want(
  'frames',
  { namespace: root, track: 'frames', generations: true },
  {
    onObject: (object) => {
      const view = new DataView(object.payload.buffer, object.payload.byteOffset, object.payload.byteLength);
      arrivals.push([performance.now(), view.getUint32(0)]);
    },
    onSwitched: () => note('subscriber switched'),
    onRestarted: ({ reason }) => note('subscriber restarted', reason),
    onError: (error) => note('want error', String(error)),
  },
);

let sequence = 0;
/** When each sequence number was sent, by sequence number. */
const sentAt = [];
let group;
let groupStarted = Number.NEGATIVE_INFINITY;
let sending = Promise.resolve();
const outcomes = {};
const send = async () => {
  const payload = new Uint8Array(200);
  sentAt.push(performance.now());
  new DataView(payload.buffer).setUint32(0, sequence++);
  try {
    const now = performance.now();
    if (!group || group.closed || now - groupStarted >= groupMs) {
      if (group && !group.closed) await group.close().catch(() => {});
      group = await track.openGroup({ payload });
      groupStarted = now;
    } else {
      await group.write(payload);
    }
    outcomes.sent = (outcomes.sent ?? 0) + 1;
  } catch (error) {
    group = undefined;
    const kind = error?.code ?? 'error';
    outcomes[kind] = (outcomes[kind] ?? 0) + 1;
  }
};
const timer = setInterval(() => {
  sending = sending.then(send);
}, frameMs);

await new Promise((resolve) => setTimeout(resolve, warmupMs));
const steeredAt = performance.now();
routed = relays[1].port;
note('steered to relay-2');
await new Promise((resolve) => setTimeout(resolve, steerLeadMs));
drainAt = performance.now();
relays[0].child.kill(signal);
note(`relay-1 ${signal}`);
await new Promise((resolve) => setTimeout(resolve, afterMs));
clearInterval(timer);
await sending;
const stoppedAt = performance.now();
const sent = sequence;
await new Promise((resolve) => setTimeout(resolve, 500));

// Around the drain: from a second before steering to the end. The longest gap between arrivals, the silence from the
// last arrival to when the writer stopped included (delivery that never resumed is a gap too), and every sequence
// number sent in that window that never arrived.
const windowStart = steeredAt - 1000;
const inWindow = arrivals.filter(([time]) => time >= windowStart);
const marks = [windowStart, ...inWindow.map(([time]) => time), stoppedAt];
let longestGap = 0;
let gapAt;
for (let i = 1; i < marks.length; i++) {
  const gap = marks[i] - marks[i - 1];
  if (gap > longestGap) {
    longestGap = gap;
    gapAt = Math.round(marks[i - 1] - drainAt);
  }
}
const received = new Set(arrivals.map(([, seq]) => seq));
// The first object sent in the window, not the first received: one lost at the window's start counts too.
const firstSent = sentAt.findIndex((time) => time >= windowStart);
const firstInWindow = firstSent === -1 ? sent : firstSent;
const lost = [];
// Every object sent from the window's start counts, up to the last: the probe waited half a second after the writer
// stopped for those in flight, so delivery that stopped during the drain counts as lost, not as a short run.
const lastReceived = received.size === 0 ? -1 : Math.max(...received);
for (let seq = firstInWindow; seq < sent; seq++) if (!received.has(seq)) lost.push(seq);
const duplicates = arrivals.length - received.size;

const summary = {
  relay: execFileSync(relayBinary, ['--version']).toString().trim(),
  mesh,
  signal,
  publisherRelay,
  drainTimeout,
  steerLeadMs,
  frameMs,
  sent,
  received: received.size,
  duplicates,
  longestGapMs: Math.round(longestGap),
  longestGapStartsMsAfterSignal: gapAt,
  detectionMs: reconnectingAt === undefined ? null : Math.round(reconnectingAt - drainAt),
  lost: lost.length,
  lostSequences: lost.slice(0, 50),
  lastReceived,
  writes: outcomes,
  publisherStatus: publisher.status,
  subscriberStatus: subscriber.status,
  dials,
  events,
};
const pass =
  longestGap < maxGapMs && lost.length <= maxLost && publisher.status === 'live' && subscriber.status === 'live';
console.log(JSON.stringify({ result: pass ? 'PASS' : 'FAIL', ...summary }, null, 2));
subscriber.close();
await publisher.close().catch(() => {});
stopRelays();
if (pass && env.RELAY_LOG === undefined) rmSync(dir, { recursive: true, force: true });
else console.error(`relay logs in ${logDir}`);
process.exit(pass ? 0 : 1);
