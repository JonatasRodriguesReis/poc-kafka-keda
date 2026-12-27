import assert from 'node:assert/strict';
import { test } from 'node:test';
import { summarize } from '../src/summary.mjs';

const csv = `elapsed_s,total_lag,committed_total,replicas_ready,replicas_desired,cpu_millicores_avg
0,0,0,1,1,5
30,120,110,1,3,9
60,40,350,3,3,8
90,2,480,3,3,7`;

test('summarizes peak lag, replicas, CPU, drain time and throughput', () => {
  assert.deepEqual(summarize(csv), {
    peakLag: 120,
    maxReplicas: 3,
    maxCpuMillicores: 9,
    drainedAtSec: 90,
    peakThroughput: 8,
  });
});

test('drainedAtSec is null when the run never gets lag to 10 or less', () => {
  assert.equal(summarize(csv.split('\n').slice(0, 3).join('\n')).drainedAtSec, null);
});
