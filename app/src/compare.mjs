// Side-by-side summary of two recorded runs.
// Usage: node app/src/compare.mjs evidence/hpa.csv evidence/keda.csv
import { readFileSync } from 'node:fs';
import { basename } from 'node:path';
import { summarize } from './summary.mjs';

const [leftPath, rightPath] = process.argv.slice(2);
if (!leftPath || !rightPath) {
  console.error('usage: node app/src/compare.mjs <left.csv> <right.csv>');
  process.exit(2);
}

const left = summarize(readFileSync(leftPath, 'utf8'));
const right = summarize(readFileSync(rightPath, 'utf8'));
const leftName = basename(leftPath, '.csv');
const rightName = basename(rightPath, '.csv');

const rows = [
  ['peakLag', left.peakLag, right.peakLag],
  ['maxReplicas', left.maxReplicas, right.maxReplicas],
  ['maxCpuMillicores', left.maxCpuMillicores, right.maxCpuMillicores],
  ['drainedAtSec', formatDrain(left.drainedAtSec), formatDrain(right.drainedAtSec)],
  ['peakThroughput', formatRate(left.peakThroughput), formatRate(right.peakThroughput)],
];

const col0 = Math.max('metric'.length, ...rows.map((r) => String(r[0]).length));
const col1 = Math.max(leftName.length, ...rows.map((r) => String(r[1]).length));
const col2 = Math.max(rightName.length, ...rows.map((r) => String(r[2]).length));

console.log(`${pad('metric', col0)}  ${pad(leftName, col1)}  ${pad(rightName, col2)}`);
for (const [metric, a, b] of rows) {
  console.log(`${pad(metric, col0)}  ${pad(String(a), col1)}  ${pad(String(b), col2)}`);
}

function formatDrain(value) {
  return value === null ? 'never' : String(value);
}

function formatRate(value) {
  return Number.isInteger(value) ? String(value) : value.toFixed(2);
}

function pad(text, width) {
  return text + ' '.repeat(Math.max(width - text.length, 0));
}
