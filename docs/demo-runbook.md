# Demo runbook

Measured results for each act. Phase 7 turns this into the full script for the talk.

All runs use the default load: 8 msg/s for 120 s, 960 messages. Values are from single runs on 2026-12-26; Phase 6 records three runs of each.

## Act 1: CPU HPA, consumer waits on the API

```bash
./scripts/mode.sh hpa
./scripts/load.sh
```

| What | Measured |
|---|---|
| Highest CPU | **32%** of the request, against a 70% target; usually 19-26% |
| Replicas | 1 for the whole run |
| Lag | grew by about 4 per second, to 479 when the load ended |

### Slower API during the run

```bash
source scripts/env.sh
kubectl -n $NS set env deploy/slow-api LATENCY_MS=500
```

| What | At 250 ms | At 500 ms |
|---|---|---|
| CPU | 22-25% | down to 13% |
| Lag growth | about 4 per second | about 6 per second |
| Replicas | 1 | 1 |

The lag change is visible at once. The CPU drop takes about 40 s to show, because metrics arrive late. `mode.sh` sets the latency back to 250.

## Act 1b: the same HPA, consumer burns CPU

```bash
./scripts/mode.sh hpa-cpu-work
./scripts/load.sh
```

| What | Measured |
|---|---|
| Highest CPU | 301%, which is the pod's 300m limit |
| Replicas | 1 to 3 in one step, about 35 s after the load started |
| Lag | peaked near 130, back to 0 about 95 s after the load started |
| Scale-down | back to 1 about 85 s after the load ended |

## Act 2: KEDA, consumer waits on the API

```bash
./scripts/mode.sh keda
./scripts/load.sh
```

| What | Run 1 | Run 2 |
|---|---|---|
| Replicas | 1, 2, 3 | 1, 3 |
| Third pod requested | about 70 s after the load started | about 30 s |
| Peak lag | 126 | 126 |
| Lag first back to 0 | about 125 s | about 90 s |
| Scale-down | to 1, about 50 s after the load ended | to 1 **during** the load, then 2, then 1 |

Three pods own one partition each. No consumer pod restarted, and the node used at most 1.32 GiB of 3 GiB.

### Why the two runs differ

- **The HPA checks every 15 s, and the timing of that check matters.** From one pod, a lag above 100 gives 3 pods at once, and a lag between 55 and 100 gives 2. From two pods, the third needs a lag above 110, because the HPA ignores differences within 10%. Two pods almost keep up with 8 msg/s, so that takes a while.
- **A lag of 50 or less means "one pod is enough", even while messages still arrive.** Run 2 got there early, so 60 s later (the scale-down window) it went back to 1 pod, lag grew again to about 60, and it scaled to 2. This is how lag-based scaling behaves, not a fault. A longer `stabilizationWindowSeconds` hides it; change it in both `k8s/hpa-cpu.yaml` and `k8s/keda/scaled-object.yaml` to keep the comparison fair.

### Do not combine the two autoscalers

```bash
source scripts/env.sh
./scripts/mode.sh hpa
kubectl apply -f k8s/keda/scaled-object.yaml
./scripts/mode.sh none
```

KEDA rejects the `kubectl apply`: `the workload 'orders-consumer' of type 'apps/v1.Deployment' is already managed by the hpa 'orders-consumer-cpu'`.

## Good to know

- `keda-operator` shows one restart after the first install. It creates its certificates, then exits once to load them.
- Run one `mode.sh` at a time. Two at once undo each other's changes.
