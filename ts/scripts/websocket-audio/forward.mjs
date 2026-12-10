// A plain TCP forwarder for the bench's shaped-link mode (bench.run.ts, WS_AUDIO_NETNS): run inside the network
// namespace at the far end of a veth pair, it accepts on LISTEN_PORT and connects each client on to TARGET_HOST:
// TARGET_PORT, reading eagerly both ways, so the only queue on the path is the qdisc shaping the veth.
// Usage: node forward.mjs LISTEN_PORT TARGET_HOST TARGET_PORT
import { createConnection, createServer } from 'node:net';

const [listenPort, targetHost, targetPort] = process.argv.slice(2);
const server = createServer((client) => {
  client.setNoDelay(true);
  const upstream = createConnection({ host: targetHost, port: Number(targetPort) });
  upstream.setNoDelay(true);
  client.pipe(upstream);
  upstream.pipe(client);
  const end = () => {
    client.destroy();
    upstream.destroy();
  };
  client.on('error', end);
  upstream.on('error', end);
  client.on('close', end);
  upstream.on('close', end);
});
server.listen(Number(listenPort), '0.0.0.0', () =>
  console.log(`forwarding ${listenPort} to ${targetHost}:${targetPort}`),
);
process.on('SIGTERM', () => process.exit(0));
