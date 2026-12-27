const WORK_MODES = ['io', 'cpu'];

export function readPositiveInt(env, name, fallback) {
  const raw = env[name];
  if (raw === undefined) return fallback;
  if (!/^[1-9]\d*$/.test(raw)) {
    throw new Error(`${name} must be a positive integer, got "${raw}"`);
  }
  return Number(raw);
}

function readWorkMode(env) {
  const mode = env.WORK_MODE ?? 'io';
  if (!WORK_MODES.includes(mode)) {
    throw new Error(`WORK_MODE must be one of ${WORK_MODES.join(', ')}, got "${mode}"`);
  }
  return mode;
}

export function loadConfig(env) {
  return {
    brokers: (env.BROKERS ?? 'kafka.keda-lab.svc.cluster.local:9092').split(','),
    topic: env.TOPIC ?? 'orders',
    groupId: env.GROUP_ID ?? 'orders-consumers',
    // Kubernetes sets HOSTNAME to the pod name, so lag.mjs can show which pod owns a partition.
    clientId: env.HOSTNAME ?? 'local',
    partitions: readPositiveInt(env, 'PARTITIONS', 3),
    workMode: readWorkMode(env),
    workMs: readPositiveInt(env, 'WORK_MS', 250),
    apiUrl: env.API_URL ?? 'http://slow-api:8080/work',
    rate: readPositiveInt(env, 'RATE', 8),
    durationSec: readPositiveInt(env, 'DURATION_SEC', 120),
  };
}
