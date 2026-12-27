import assert from 'node:assert/strict';
import { test } from 'node:test';
import { loadConfig } from '../src/config.mjs';

test('defaults match the lab environment', () => {
  assert.deepEqual(loadConfig({ HOSTNAME: 'pod-a' }), {
    brokers: ['kafka.keda-lab.svc.cluster.local:9092'],
    topic: 'orders',
    groupId: 'orders-consumers',
    clientId: 'pod-a',
    partitions: 3,
    workMode: 'io',
    workMs: 250,
    apiUrl: 'http://slow-api:8080/work',
    rate: 8,
    durationSec: 120,
  });
});

test('environment values override defaults', () => {
  const config = loadConfig({
    BROKERS: 'a:9092,b:9092', WORK_MODE: 'cpu', WORK_MS: '10', RATE: '4', DURATION_SEC: '30',
  });
  assert.deepEqual(config.brokers, ['a:9092', 'b:9092']);
  assert.equal(config.workMode, 'cpu');
  assert.equal(config.workMs, 10);
  assert.equal(config.rate, 4);
  assert.equal(config.durationSec, 30);
});

test('an unknown WORK_MODE is rejected by name', () => {
  assert.throws(() => loadConfig({ WORK_MODE: 'i/o' }), /WORK_MODE/);
});

test('numbers that are not positive integers are rejected by name', () => {
  assert.throws(() => loadConfig({ WORK_MS: 'fast' }), /WORK_MS/);
  assert.throws(() => loadConfig({ WORK_MS: '' }), /WORK_MS/);
  assert.throws(() => loadConfig({ RATE: '0' }), /RATE/);
  assert.throws(() => loadConfig({ DURATION_SEC: '-5' }), /DURATION_SEC/);
  assert.throws(() => loadConfig({ PARTITIONS: '1.5' }), /PARTITIONS/);
});
