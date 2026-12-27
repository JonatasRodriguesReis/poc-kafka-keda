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
