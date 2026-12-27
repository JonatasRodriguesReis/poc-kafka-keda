// Moves the group to the end of the topic, so the next run starts with zero lag.
// kafkajs rejects this while the group has running consumers: scale the consumer to 0 first.
import { loadConfig } from './config.mjs';
import { createKafka } from './kafka.mjs';

const config = loadConfig(process.env);
const { topic, groupId } = config;
const admin = createKafka(config).admin();

await admin.connect();
try {
  // Not admin.resetOffsets({ earliest: false }): it commits a literal -1, which means "never
  // committed", so the consumer (fromBeginning: true) would read the whole topic again.
  const partitions = (await admin.fetchTopicOffsets(topic)).map(({ partition, offset }) => ({ partition, offset }));
  await admin.setOffsets({ groupId, topic, partitions });
  console.log(`group ${groupId} moved to the end of ${topic}`);
} finally {
  await admin.disconnect();
}
