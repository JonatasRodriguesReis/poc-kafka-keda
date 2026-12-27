import { loadConfig } from './config.mjs';
import { createKafka } from './kafka.mjs';

const config = loadConfig(process.env);
const admin = createKafka(config).admin();

await admin.connect();
try {
  // Checked first because kafkajs logs an ERROR when asked to create an existing topic.
  if ((await admin.listTopics()).includes(config.topic)) {
    console.log(`topic ${config.topic} already exists`);
  } else {
    await admin.createTopics({
      waitForLeaders: true,
      topics: [{ topic: config.topic, numPartitions: config.partitions, replicationFactor: 1 }],
    });
    console.log(`topic ${config.topic} created with ${config.partitions} partitions`);
  }
} finally {
  await admin.disconnect();
}
