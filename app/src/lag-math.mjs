// Both inputs are [{ partition, offset, low? }] with string offsets, as kafkajs returns them.
// A group that never committed has offset "-1". Its position is the earliest retained message
// (`low`), because the consumer starts with fromBeginning: true.
export function computeLag(endOffsets, committed) {
  const committedByPartition = new Map(committed.map((c) => [c.partition, Number(c.offset)]));

  let total = 0;
  let committedTotal = 0;
  const perPartition = [...endOffsets]
    .sort((a, b) => a.partition - b.partition)
    .map(({ partition, offset, low = '0' }) => {
      const position = Math.max(committedByPartition.get(partition) ?? -1, Number(low));
      const lag = Math.max(Number(offset) - position, 0);
      total += lag;
      committedTotal += position;
      return { partition, lag };
    });

  return { total, committedTotal, perPartition };
}
