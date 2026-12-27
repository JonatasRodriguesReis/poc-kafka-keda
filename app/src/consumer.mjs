import { loadConfig } from './config.mjs';
import { createHandler } from './handler.mjs';
import { createKafka } from './kafka.mjs';
import { doWork } from './work.mjs';

const config = loadConfig(process.env);

const consumer = createKafka(config).consumer({
  groupId: config.groupId,
  sessionTimeout: 15000,
  // Small fetches: a pod finishes one partition's batch before the next, so large batches
  // would drain the partitions unevenly.
  maxBytesPerPartition: 2048,
});

const handle = createHandler({
  work: () => doWork(config),
  commit: (offsets) => consumer.commitOffsets(offsets),
  log: ({ id, partition, offset, ms }) =>
    console.log(`pod=${config.clientId} id=${id} partition=${partition} offset=${offset} ms=${ms}`),
});

// kafkajs restarts the consumer after retriable failures. After any other crash the process
// would stay up without consuming, so exit and let Kubernetes restart it.
consumer.on(consumer.events.CRASH, ({ payload }) => {
  if (!payload.restart) process.exit(1);
});

// disconnect() waits for the current message, then leaves the group, so the partitions are released
// at once instead of after sessionTimeout. kafkajs ignores commits once it is stopping, so the next
// owner processes that one message again: redelivered, never lost.
process.once('SIGTERM', async () => {
  await consumer.disconnect();
  process.exit(0);
});

await consumer.connect();
await consumer.subscribe({ topic: config.topic, fromBeginning: true });
console.log(`pod=${config.clientId} consuming ${config.topic} in ${config.workMode} mode`);

// The committed offset is the scaling signal. By default kafkajs commits once per fetched batch,
// so lag would move in jumps; one commit per message keeps it accurate. The cost is more commit
// requests, and a crash between work and commit delivers that message again.
await consumer.run({ autoCommit: false, eachMessage: handle });
