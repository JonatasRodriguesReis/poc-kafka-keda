// Process, then commit. If the work throws, the offset stays uncommitted and kafkajs fetches
// the message again.
export function createHandler({ work, commit, log }) {
  return async ({ topic, partition, message }) => {
    const { offset } = message;
    const { id } = JSON.parse(message.value);
    const startedAt = performance.now();

    await work();
    // A committed offset names the next message to read, not the last one processed.
    await commit([{ topic, partition, offset: String(BigInt(offset) + 1n) }]);

    log({ id, partition, offset, ms: Math.round(performance.now() - startedAt) });
  };
}
