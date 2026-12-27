import assert from 'node:assert/strict';
import { test } from 'node:test';
import { messagesDue } from '../src/schedule.mjs';

test('sends at the configured rate', () => {
  assert.equal(messagesDue(1000, 8, 120, 0), 8);
});

test('a late timer catches up', () => {
  assert.equal(messagesDue(5000, 8, 120, 8), 32);
});

test('never exceeds rate * duration', () => {
  assert.equal(messagesDue(999999, 8, 120, 950), 10);
  assert.equal(messagesDue(999999, 8, 120, 960), 0);
});

test('nothing is due when already ahead of schedule', () => {
  assert.equal(messagesDue(100, 8, 120, 5), 0);
});
