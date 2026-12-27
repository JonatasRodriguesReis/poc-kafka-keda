import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { createServer } from 'node:net';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

const entryPoint = fileURLToPath(new URL('../src/slow-api.mjs', import.meta.url));

async function freePort() {
  const server = createServer().listen(0, '127.0.0.1');
  await once(server, 'listening');
  const { port } = server.address();
  server.close();
  await once(server, 'close');
  return port;
}

test('SIGTERM lets an open request finish, then the process exits cleanly', { timeout: 10_000 }, async (t) => {
  const port = await freePort();
  const child = spawn(process.execPath, [entryPoint], {
    env: { ...process.env, PORT: String(port), LATENCY_MS: '400' },
    stdio: ['ignore', 'pipe', 'inherit'],
  });
  t.after(() => child.kill('SIGKILL'));
  const exited = once(child, 'exit');
  await once(child.stdout, 'data'); // printed once it listens

  const open = fetch(`http://127.0.0.1:${port}/work`);
  setTimeout(() => child.kill('SIGTERM'), 100);

  const response = await open;
  assert.equal(response.status, 200);
  // Otherwise the client would send its next request to the pod that is going away.
  assert.equal(response.headers.get('connection'), 'close');
  await response.arrayBuffer();
  assert.deepEqual(await exited, [0, null]);
});
