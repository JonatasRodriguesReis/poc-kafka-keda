// Mock "external API": waits LATENCY_MS, then answers 200. Waiting here costs the consumer no CPU.
import { createServer } from 'node:http';
import { setTimeout as sleep } from 'node:timers/promises';
import { readPositiveInt } from './config.mjs';

const latencyMs = readPositiveInt(process.env, 'LATENCY_MS', 250);
const port = readPositiveInt(process.env, 'PORT', 8080);

// A stopping pod can still receive requests until the Service stops routing to it.
const DRAIN_MS = 2000;
let stopping = false;

const server = createServer(async (_req, res) => {
  await sleep(latencyMs);
  // Without this, the client would reuse the connection to a pod that is going away.
  if (stopping) res.setHeader('Connection', 'close');
  res.end('ok\n');
}).listen(port, () => console.log(`slow-api listening on ${port}, latency ${latencyMs} ms`));

// Changing LATENCY_MS during a demo replaces this pod under load, so open requests must finish.
process.once('SIGTERM', async () => {
  stopping = true;
  await sleep(DRAIN_MS);
  server.close(() => process.exit(0));
});
