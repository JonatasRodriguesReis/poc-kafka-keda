import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createHandler } from '../src/handler.mjs';

const message = { offset: '41', value: Buffer.from('{"id":7}') };

test('commits the next offset, after the work is done', async () => {
  const calls = [];
  const handle = createHandler({
    work: async () => calls.push('work'),
    commit: async (offsets) => calls.push(offsets),
    log: () => {},
  });
  await handle({ topic: 'orders', partition: 2, message });
  assert.deepEqual(calls, ['work', [{ topic: 'orders', partition: 2, offset: '42' }]]);
});

test('failed work is rethrown and never commits', async () => {
  let committed = false;
  const handle = createHandler({
    work: async () => { throw new Error('api down'); },
    commit: async () => { committed = true; },
    log: () => {},
  });
  await assert.rejects(handle({ topic: 'orders', partition: 0, message }), /api down/);
  assert.equal(committed, false);
});

test('logs the message once it is committed', async () => {
  const lines = [];
  const handle = createHandler({ work: async () => {}, commit: async () => {}, log: (entry) => lines.push(entry) });
  await handle({ topic: 'orders', partition: 2, message });
  assert.equal(lines.length, 1);
  const { ms, ...rest } = lines[0];
  assert.deepEqual(rest, { id: 7, partition: 2, offset: '41' });
  assert.ok(ms >= 0);
});
