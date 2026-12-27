import assert from 'node:assert/strict';
import { test } from 'node:test';
import kafkajs from 'kafkajs';
import RequestQueue from 'kafkajs/src/network/requestQueue/index.js';
import { createCommit } from '../src/kafka.mjs';

function createQueue() {
  const logger = { debug() {} };
  return new RequestQueue({
    maxInFlightRequests: 1,
    requestTimeout: 1000,
    enforceRequestTimeout: false,
    clientId: 'test',
    broker: 'test:9092',
    logger: { namespace: () => logger },
  });
}

test('an idle connection schedules no timer', () => {
  const queue = createQueue();
  queue.checkPendingRequests();
  const timer = queue.throttleCheckTimeoutId;
  queue.destroy();
  assert.equal(timer, null);
});

test('a waiting request still schedules a check', () => {
  const queue = createQueue();
  queue.inflight.set(1, {}); // the only slot is taken
  queue.pending.push({});
  queue.checkPendingRequests();
  const timer = queue.throttleCheckTimeoutId;
  queue.destroy();
  assert.notEqual(timer, null);
});

test('a rejected commit surfaces the broker error, so kafkajs can rejoin the group', async () => {
  const brokerError = Object.assign(new Error('unknown member'), { type: 'UNKNOWN_MEMBER_ID' });
  const commit = createCommit({
    commitOffsets: async () => { throw new kafkajs.KafkaJSNonRetriableError(brokerError, { cause: brokerError }); },
  });
  await assert.rejects(commit([]), { type: 'UNKNOWN_MEMBER_ID' });
});
