// Replaces kafka-consumer-groups.sh, which the kafka-native image does not ship.
// Usage: node src/lag.mjs [--json]
import { AssignerProtocol } from 'kafkajs';
import { loadConfig } from './config.mjs';
import { createKafka } from './kafka.mjs';
import { computeLag } from './lag-math.mjs';

const config = loadConfig(process.env);
const { topic, groupId } = config;
const admin = createKafka(config).admin();

await admin.connect();
let endOffsets, committed, members;
try {
  const [offsets, groupOffsets, described] = await Promise.all([
    admin.fetchTopicOffsets(topic),
    admin.fetchOffsets({ groupId, topics: [topic] }),
    admin.describeGroups([groupId]),
  ]);
  endOffsets = offsets;
  committed = groupOffsets[0].partitions;
  members = described.groups[0].members;
} finally {
  await admin.disconnect();
}

// Each clientId is the pod name. The assignment is empty while the group rebalances.
const consumers = members.map(({ clientId, memberAssignment }) => ({
  pod: clientId,
  partitions: memberAssignment.length
    ? (AssignerProtocol.MemberAssignment.decode(memberAssignment)?.assignment[topic] ?? [])
    : [],
}));

const { total, committedTotal, perPartition } = computeLag(endOffsets, committed);
const partitions = perPartition.map(({ partition, lag }) => ({
  partition,
  lag,
  owner: consumers.find((c) => c.partitions.includes(partition))?.pod ?? null,
}));
const idle = consumers.filter((c) => c.partitions.length === 0).map((c) => c.pod);

if (process.argv.includes('--json')) {
  console.log(JSON.stringify({ total, committedTotal, partitions, idle }));
} else {
  console.log(`total lag ${total}  committed ${committedTotal}  (topic ${topic}, group ${groupId})`);
  for (const { partition, lag, owner } of partitions) {
    console.log(`  partition ${partition}  lag ${String(lag).padStart(5)}  owner ${owner ?? '-'}`);
  }
  if (idle.length > 0) console.log(`  no partition: ${idle.join(', ')}`);
}
