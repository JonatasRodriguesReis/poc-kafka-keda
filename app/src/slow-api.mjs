// Mock "external API": waits LATENCY_MS, then answers 200. Waiting here costs the consumer no CPU.
import { createServer } from 'node:http';
import { setTimeout as sleep } from 'node:timers/promises';
import { readPositiveInt } from './config.mjs';

const latencyMs = readPositiveInt(process.env, 'LATENCY_MS', 250);

createServer(async (_req, res) => {
  await sleep(latencyMs);
  res.end('ok\n');
}).listen(8080, () => console.log(`slow-api listening on 8080, latency ${latencyMs} ms`));

// PID 1 ignores SIGTERM unless it is handled, which would delay every pod deletion by 30 s.
process.on('SIGTERM', () => process.exit(0));
