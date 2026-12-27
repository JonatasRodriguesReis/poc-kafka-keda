# poc-keda

Proof of concept that a CPU-based HPA does not scale an I/O-bound Kafka consumer, while KEDA scales the same consumer from consumer lag.

## Prerequisites

- Docker with cgroup v2
- Kind v0.31.0
- kubectl
- Helm 4
- Node.js 22 (for unit tests)
- About 4 GB of free RAM; the Kind node is hard-capped at 3 GiB

This machine may already run other Kind clusters. Every script sources `scripts/env.sh`, which points `KUBECONFIG` at `.kube/config` in this repository. Do not use `~/.kube/config` for this lab.

On Linux, Kind create needs `fs.inotify.max_user_instances` of at least 512. `up.sh` fails fast if the value is lower.

## Quick start

```bash
./scripts/up.sh                 # cluster, Kafka, KEDA, consumer
./scripts/mode.sh hpa           # Act 1: CPU HPA
./scripts/load.sh               # 8 msg/s for 120 s
./scripts/lag.sh                # lag, partitions, owners

./scripts/mode.sh keda          # Act 2: KEDA
./scripts/load.sh
./scripts/record.sh keda-demo   # optional: write evidence/keda-demo.csv

node app/src/compare.mjs evidence/hpa-1.csv evidence/keda-1.csv
```

Talk script: [docs/demo-runbook.md](docs/demo-runbook.md). Diagram: [docs/architecture.md](docs/architecture.md). Plan: [docs/superpowers/plans/2026-12-26-keda-kafka-poc.md](docs/superpowers/plans/2026-12-26-keda-kafka-poc.md).

```bash
cd app && npm install && npm test
```

## Cleanup

```bash
./scripts/down.sh
```

That deletes only the `keda-lab` Kind cluster.
