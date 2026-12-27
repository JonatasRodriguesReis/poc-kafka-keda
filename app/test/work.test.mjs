import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { test } from 'node:test';
import { doWork } from '../src/work.mjs';

async function withServer(respond, run) {
  const server = createServer(respond);
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  try {
    await run(`http://127.0.0.1:${server.address().port}/work`);
  } finally {
    server.closeAllConnections();
    server.close();
  }
}

test('io mode waits for the API response', async () => {
  let answered = false;
  const respond = (_req, res) => setTimeout(() => { answered = true; res.end('ok'); }, 50);
  await withServer(respond, async (apiUrl) => {
    await doWork({ workMode: 'io', workMs: 1, apiUrl });
    assert.equal(answered, true);
  });
});

test('io mode rejects on a non-2xx response', async () => {
  await assert.rejects(
    doWork({ workMode: 'io', workMs: 1, apiUrl: 'http://x' }, async () => ({ ok: false, status: 503 })),
    /503/,
  );
});

test('io mode rejects when the API does not answer in time', async () => {
  await withServer(() => {}, async (apiUrl) => {
    await assert.rejects(doWork({ workMode: 'io', workMs: 1, apiUrl, timeoutMs: 50 }), /timeout/);
  });
});

test('an unreachable API is not reported as a TypeError, which kafkajs never retries', async () => {
  let closedUrl;
  await withServer(() => {}, async (apiUrl) => { closedUrl = apiUrl; });
  await assert.rejects(doWork({ workMode: 'io', workMs: 1, apiUrl: closedUrl }), (error) => {
    assert.equal(error.name, 'Error');
    assert.match(error.message, /ECONNREFUSED/);
    return true;
  });
});

test('cpu mode burns CPU for workMs and never calls the API', async () => {
  const before = process.cpuUsage();
  await doWork({ workMode: 'cpu', workMs: 100, apiUrl: 'http://x' }, () => assert.fail('called the API'));
  const { user, system } = process.cpuUsage(before);
  assert.ok((user + system) / 1000 >= 50, 'used too little CPU to be a busy loop');
});
