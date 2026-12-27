import { setTimeout as sleep } from 'node:timers/promises';
import { Partitioners } from 'kafkajs';
import { loadConfig } from './config.mjs';
import { createKafka } from './kafka.mjs';
import { messagesDue } from './schedule.mjs';

const TICK_MS = 100;

process.on('SIGTERM', () => process.exit(143));

const config = loadConfig(process.env);
const { topic, partitions, rate, durationSec } = config;
const total = rate * durationSec;

// The partitioner is unused because every message names its partition; setting it silences a warning.
const producer = createKafka(config).producer({ createPartitioner: Partitioners.DefaultPartitioner });
await producer.connect();
console.log(`sending ${total} messages to ${topic} at ${rate} msg/s for ${durationSec} s`);

const startedAt = Date.now();
let sent = 0;
while (sent < total) {
  const due = messagesDue(Date.now() - startedAt, rate, durationSec, sent);
  if (due > 0) {
    const messages = Array.from({ length: due }, (_, i) => {
      const id = sent + i;
      return { partition: id % partitions, value: JSON.stringify({ id }) };
    });
    await producer.send({ topic, messages });
    sent += due;
  }
  await sleep(TICK_MS);
}

await producer.disconnect();
console.log(`sent ${sent}`);
