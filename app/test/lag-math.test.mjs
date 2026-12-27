import assert from 'node:assert/strict';
import { test } from 'node:test';
import { computeLag } from '../src/lag-math.mjs';

const end = [
  { partition: 0, offset: '100', low: '0' },
  { partition: 1, offset: '50', low: '10' },
];

test('lag is the end offset minus the committed offset', () => {
  assert.deepEqual(
    computeLag(end, [{ partition: 0, offset: '40' }, { partition: 1, offset: '50' }]),
    { total: 60, committedTotal: 90, perPartition: [{ partition: 0, lag: 60 }, { partition: 1, lag: 0 }] },
  );
});

test('a group that never committed lags by the whole retained backlog', () => {
  assert.equal(computeLag(end, [{ partition: 0, offset: '-1' }, { partition: 1, offset: '-1' }]).total, 140);
});

test('a partition missing from the committed offsets counts as never committed', () => {
  assert.equal(computeLag(end, []).total, 140);
});

test('partitions are matched by number and reported in order', () => {
  const { perPartition } = computeLag(
    [end[1], end[0]],
    [{ partition: 0, offset: '99' }, { partition: 1, offset: '20' }],
  );
  assert.deepEqual(perPartition, [{ partition: 0, lag: 1 }, { partition: 1, lag: 30 }]);
});

test('lag is never negative when a commit lands between the two reads', () => {
  assert.equal(computeLag([{ partition: 0, offset: '5' }], [{ partition: 0, offset: '7' }]).total, 0);
});
