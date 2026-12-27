import { Kafka, logLevel } from 'kafkajs';
import RequestQueue from 'kafkajs/src/network/requestQueue/index.js';

// kafkajs 2.2.4 re-arms this timer even when no request is waiting, with a negative delay that
// Node runs as 1 ms. Every open connection then wakes about 1000 times a second, and an idle
// consumer uses over 50m CPU: enough to distort the CPU HPA demo. Arm it only when needed.
// The version is pinned; check this patch again before changing it.
const scheduleCheck = RequestQueue.prototype.scheduleCheckPendingRequests;
RequestQueue.prototype.scheduleCheckPendingRequests = function () {
  if (this.pending.length > 0 || this.throttledUntil > Date.now()) scheduleCheck.call(this);
};

export function createKafka({ brokers, clientId }) {
  // WARN and ERROR go to stderr, so stdout carries only our own lines and `lag.mjs --json`.
  return new Kafka({ brokers, clientId, logLevel: logLevel.WARN });
}

// kafkajs wraps a rejected commit in an error without the broker's `type`. Its run loop then
// cannot see that the group only needs rejoining, for example after an API stall longer than
// sessionTimeout, and crashes. Rethrow the original error instead.
export function createCommit(consumer) {
  return async (offsets) => {
    try {
      await consumer.commitOffsets(offsets);
    } catch (error) {
      throw error.cause ?? error;
    }
  };
}
