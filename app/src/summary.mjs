// Pure summary of one recorded run. csvText is the file record.sh writes:
// elapsed_s,total_lag,committed_total,replicas_ready,replicas_desired,cpu_millicores_avg

const HEADER = 'elapsed_s,total_lag,committed_total,replicas_ready,replicas_desired,cpu_millicores_avg';
const DRAIN_LAG = 10;
const WINDOW_SEC = 30;

function parseRows(csvText) {
  const lines = csvText.trim().split(/\r?\n/).filter((line) => line.length > 0);
  if (lines.length === 0 || lines[0] !== HEADER) {
    throw new Error(`CSV must start with ${HEADER}`);
  }
  return lines.slice(1).map((line, index) => {
    const parts = line.split(',');
    if (parts.length !== 6) {
      throw new Error(`row ${index + 2} must have 6 columns, got ${parts.length}`);
    }
    const nums = parts.map(Number);
    if (nums.some((n) => !Number.isFinite(n))) {
      throw new Error(`row ${index + 2} has a non-numeric value: ${line}`);
    }
    const [elapsed_s, total_lag, committed_total, replicas_ready, replicas_desired, cpu_millicores_avg] = nums;
    return { elapsed_s, total_lag, committed_total, replicas_ready, replicas_desired, cpu_millicores_avg };
  });
}

function drainedAtSec(rows) {
  let lastAbove = -1;
  for (let i = 0; i < rows.length; i++) {
    if (rows[i].total_lag > DRAIN_LAG) lastAbove = i;
  }
  if (lastAbove === -1) return rows[0]?.elapsed_s ?? null;
  if (lastAbove === rows.length - 1) return null;
  return rows[lastAbove + 1].elapsed_s;
}

// Messages committed per second over the best window of at least 30 s.
function peakThroughput(rows) {
  let peak = 0;
  for (let i = 0; i < rows.length; i++) {
    for (let j = i + 1; j < rows.length; j++) {
      const dt = rows[j].elapsed_s - rows[i].elapsed_s;
      if (dt < WINDOW_SEC) continue;
      const rate = (rows[j].committed_total - rows[i].committed_total) / dt;
      if (rate > peak) peak = rate;
      break;
    }
  }
  return peak;
}

export function summarize(csvText) {
  const rows = parseRows(csvText);
  if (rows.length === 0) {
    return { peakLag: 0, maxReplicas: 0, maxCpuMillicores: 0, drainedAtSec: null, peakThroughput: 0 };
  }
  return {
    peakLag: Math.max(...rows.map((r) => r.total_lag)),
    maxReplicas: Math.max(...rows.map((r) => r.replicas_desired)),
    maxCpuMillicores: Math.max(...rows.map((r) => r.cpu_millicores_avg)),
    drainedAtSec: drainedAtSec(rows),
    peakThroughput: peakThroughput(rows),
  };
}
