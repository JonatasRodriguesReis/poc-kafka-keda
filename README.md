# poc-keda

This lab shows that a CPU-based Horizontal Pod Autoscaler does not scale an I/O-bound Kafka consumer, while KEDA scales the same consumer from consumer lag.

The same load runs twice:

| Act | Autoscaler | Consumer | What you should see |
|---|---|---|---|
| 1 | CPU HPA | waits on `slow-api` | Lag climbs, CPU stays low, replicas stay at 1 |
| 1b | CPU HPA | burns CPU | The same HPA scales to 3, so the HPA works; CPU was the wrong signal |
| 2 | KEDA | waits on `slow-api` | Same load as Act 1, three pods, lag drains, throughput rises |

KEDA does not replace the HPA. It publishes lag as a metric; the HPA still changes the replica count.

## What was built

One Kind cluster named `keda-lab`, hard-capped at 3 GiB:

- Kafka in KRaft mode, topic `orders`, 3 partitions
- `slow-api`: waits `LATENCY_MS` (250) and returns 200, so "waiting on an external API" is real
- `orders-consumer`: one message at a time, commit after processing
- a producer Job: default 8 msg/s for 120 s (960 messages)
- CPU HPA `orders-consumer-cpu` and KEDA ScaledObject `orders-consumer`

Measured on 2026-12-26 (`evidence/hpa-{1,2,3}.csv`, `evidence/keda-{1,2,3}.csv`):

| | CPU HPA | KEDA |
|---|---|---|
| Peak lag | 484-490 | 123-134 |
| Drain (`lag <= 10`) | 245-246 s | 130-140 s |
| Max replicas | 1 | 3 |
| Peak throughput | 4.0 msg/s | 11.2-11.6 msg/s |

Diagram: [docs/architecture.md](docs/architecture.md). Commands: [docs/runbook.md](docs/runbook.md). Talk script: [docs/demo-runbook.md](docs/demo-runbook.md). Full implementation plan: [docs/superpowers/plans/2026-12-26-keda-kafka-poc.md](docs/superpowers/plans/2026-12-26-keda-kafka-poc.md).

## Prerequisites

- Docker with cgroup v2
- Kind v0.31.0
- kubectl
- Helm 4
- Node.js 22 (unit tests and local reading of `compare.mjs`)
- About 4 GB of free RAM

Pinned images and versions:

| Component | Version |
|---|---|
| Kind node | `kindest/node:v1.35.0` |
| KEDA | 2.21.2 |
| metrics-server | v0.9.2 |
| Kafka | `apache/kafka-native:4.4.0` |
| App image | `keda-lab-app:1.0.0` from `node:22.18.0-alpine3.22` |
| `kafkajs` | 2.2.4 |

This machine may already run other Kind clusters and EKS contexts. Every script sources `scripts/env.sh`, which sets `KUBECONFIG` to `.kube/config` in this repository. Do not point this lab at `~/.kube/config`. For a manual `kubectl` command, source the file first:

```bash
source scripts/env.sh
kubectl -n "$NS" get pods
```

On Linux, Kind create needs `fs.inotify.max_user_instances` of at least 512. `up.sh` fails fast if the value is lower. Raise it with:

```bash
sudo sysctl -w fs.inotify.max_user_instances=512
```

That change is not saved across reboot.

`up.sh` needs the network: it pulls images, the metrics-server manifest, and the KEDA chart. After the lab is up, `mode.sh`, `load.sh`, `lag.sh`, and `record.sh` use images already in the cluster.

## Quick start

From the repository root:

```bash
./scripts/up.sh                 # cluster, Kafka, KEDA, consumer
./scripts/mode.sh hpa           # Act 1 starting state
./scripts/load.sh               # 8 msg/s for 120 s; returns while load runs
./scripts/lag.sh                # lag, partitions, owners

./scripts/mode.sh keda          # Act 2 starting state
./scripts/load.sh

node app/src/compare.mjs evidence/hpa-1.csv evidence/keda-1.csv
```

`record.sh` starts the default load itself. Do not run `load.sh` and then `record.sh` for the same act.

```bash
cd app && npm install && npm test
```

## Reproduce the lab, phase by phase

The repository already contains every file. These steps rebuild the running lab and check the result of each phase. Run them in order.

### Phase 0 — repository and isolated kubeconfig

What was made: `.gitignore`, `scripts/env.sh`, this README. `env.sh` exports `KUBECONFIG`, `CLUSTER=keda-lab`, `NS=keda-lab`, `APP_IMAGE=keda-lab-app:1.0.0`, and a Helm cache under `.kube/`.

```bash
free -h
docker info
kind version          # v0.31.0
kubectl version --client
helm version
node --version        # v22.x
source scripts/env.sh
echo "$KUBECONFIG"    # .../poc-keda/.kube/config
```

In a second shell that did not source `env.sh`, `kubectl config current-context` should still show your original context.

### Phase 1 — capped cluster and metrics-server

What was made: `k8s/kind-config.yaml`, `k8s/namespace.yaml`, `k8s/metrics-server/`, the cluster half of `scripts/up.sh`, and `scripts/down.sh`. The Kind node is limited with:

```bash
docker update --memory 3g --memory-swap 3g keda-lab-control-plane
```

`up.sh` now also installs everything from later phases. After it finishes, check the Phase 1 result:

```bash
./scripts/up.sh
source scripts/env.sh
kubectl get nodes                                 # one node, Ready
kubectl top node                                  # numbers, not an error
docker stats --no-stream keda-lab-control-plane   # LIMIT 3GiB
kind get clusters                                 # keda-lab, and any other cluster you already had
```

Without metrics-server, the CPU HPA shows `<unknown>` and Act 1 is a false result.

### Phase 2 — Kafka, producer, lag

What was made: `k8s/kafka.yaml`, `k8s/slow-api.yaml`, `k8s/producer-job.yaml`, the app image, `scripts/build.sh`, `scripts/load.sh`, `scripts/lag.sh`. The `kafka-native` image has no `kafka-consumer-groups.sh`, so `lag.mjs` computes lag and runs inside the `slow-api` pod.

```bash
source scripts/env.sh
kubectl -n "$NS" get deploy,pods
./scripts/load.sh 8 10
kubectl -n "$NS" wait --for=condition=complete job/orders-producer --timeout=60s
kubectl -n "$NS" logs job/orders-producer | tail -1    # sent 80
./scripts/lag.sh                                      # total 80, three partitions
kubectl -n "$NS" top pod                              # Kafka below 512Mi
```

If a consumer from `up.sh` is already running, lag may already be falling. That is fine: the producer still sent 80 messages.

Deleting the Kafka pod deletes the topic. Run `./scripts/up.sh` to create it again.

### Phase 3 — I/O-bound consumer

What was made: `app/src/work.mjs`, `handler.mjs`, `consumer.mjs`, `reset-offsets.mjs`, `k8s/consumer.yaml`. The consumer commits after each message (`autoCommit: false`). That commit is the lag signal KEDA later reads. A failed API call does not commit; the message is retried.

```bash
./scripts/mode.sh none
./scripts/load.sh 8 30
./scripts/lag.sh      # lag above 0; one pod owns partitions 0, 1 and 2
```

One pod handles a little under 4 msg/s. At 8 msg/s, lag grows by about 4 per second.

Optional loss check: during the load, `kubectl -n keda-lab delete pod -l app=orders-consumer`. After drain, lag is 0 on every partition. Duplicate processing is acceptable; a missing ID is not.

### Phase 4 — CPU HPA does not scale the I/O workload

What was made: `k8s/hpa-cpu.yaml`, `scripts/mode.sh`. `mode.sh` always starts from the same state: no autoscaler, no producer Job, offsets at the end of the topic, `LATENCY_MS=250`, one consumer replica. Then it applies the chosen autoscaler and waits until the HPA has a real metric.

Act 1:

```bash
./scripts/mode.sh hpa
./scripts/load.sh
# watch:
source scripts/env.sh
kubectl -n "$NS" get hpa -w
```

In another terminal:

```bash
source scripts/env.sh
while true; do ./scripts/lag.sh; echo; sleep 5; done
```

Expected: HPA `TARGETS` around 20-30% of the 70% target, `REPLICAS` stays 1, lag rises for the full 120 s. Recorded peak lag was 484-490.

Act 1b, the control:

```bash
./scripts/mode.sh hpa-cpu-work
./scripts/load.sh
```

Expected: CPU reaches the 300 m limit and replicas go to 3. The recorded run is `evidence/hpa-cpu-work.csv`.

Optional: during Act 1, slow the API down. Lag grows faster while CPU falls.

```bash
source scripts/env.sh
kubectl -n "$NS" set env deploy/slow-api LATENCY_MS=500
# mode.sh sets LATENCY_MS back to 250
```

HPA can use external metrics. Something still has to supply them. That is the move to KEDA.

### Phase 5 — KEDA scales from lag

What was made: `k8s/keda/values.yaml` (memory limits), `k8s/keda/scaled-object.yaml`, Helm install in `up.sh`, `keda` mode in `mode.sh`. `lagThreshold: 50` means desired replicas are about `ceil(total lag / 50)`, capped at 3 because the topic has 3 partitions.

```bash
source scripts/env.sh
kubectl -n keda get pods                        # 3 pods Running
./scripts/mode.sh keda
kubectl -n "$NS" get scaledobject               # READY True
kubectl -n "$NS" get hpa                        # keda-hpa-orders-consumer, TARGETS not <unknown>
./scripts/load.sh
./scripts/lag.sh
```

Expected: replicas go from 1 to 3 within about a minute, three pods own one partition each, lag peaks around 123-134, lag drains, replicas return to 1.

HPA `TARGETS` is average lag per replica, not the true backlog. After three pods start, Kubernetes may print `29334m/50 (avg)`, which means `29.334`. Use `lag.sh` for the real number.

`ACTIVE` on the ScaledObject can read `False` while `minReplicaCount` is 1. That flag is about scaling from zero.

Do not attach both autoscalers to the same Deployment:

```bash
./scripts/mode.sh hpa
source scripts/env.sh
kubectl apply -f k8s/keda/scaled-object.yaml
# rejected: already managed by the hpa 'orders-consumer-cpu'
./scripts/mode.sh none
```

### Phase 6 — record and compare

What was made: `scripts/record.sh`, `app/src/summary.mjs`, `app/src/compare.mjs`. `record.sh <label>` starts the default load and writes `evidence/<label>.csv` every 5 s. It stops when the load has ended, lag is 10 or less, and one replica remains, or after 420 s.

The committed evidence is already in `evidence/`. To record a fresh pair:

```bash
./scripts/mode.sh hpa  && ./scripts/record.sh hpa-demo
./scripts/mode.sh keda && ./scripts/record.sh keda-demo
node app/src/compare.mjs evidence/hpa-demo.csv evidence/keda-demo.csv
```

Pass conditions used for the three committed pairs:

- HPA `maxReplicas` is 1
- KEDA `maxReplicas` is 3, with lower `peakLag` and an earlier `drainedAtSec`
- KEDA `peakThroughput` is at least twice the HPA run

Compare the committed pairs:

```bash
node app/src/compare.mjs evidence/hpa-1.csv evidence/keda-1.csv
node app/src/compare.mjs evidence/hpa-2.csv evidence/keda-2.csv
node app/src/compare.mjs evidence/hpa-3.csv evidence/keda-3.csv
```

During a KEDA run, `docker stats --no-stream keda-lab-control-plane` should stay at or below 2.5 GiB. The recorded runs used 1.33-1.46 GiB.

### Phase 7 — talk material and fallback

What was made: [docs/architecture.md](docs/architecture.md), [docs/demo-runbook.md](docs/demo-runbook.md), captures and terminal recordings under `evidence/`.

If the live cluster is gone, deliver the demo from the recordings:

```bash
less evidence/captures/act1-fallback.typescript
less evidence/captures/act2-fallback.typescript
less evidence/hpa-cpu-work.csv
node app/src/compare.mjs evidence/hpa-1.csv evidence/keda-1.csv
```

The 17-minute talk order is in the runbook.

## Scripts

| Script | What it does |
|---|---|
| `scripts/env.sh` | Source this. Sets isolated `KUBECONFIG` and names. |
| `scripts/up.sh` | Create or reuse the cluster, cap memory, install metrics-server, KEDA, Kafka, apps. Safe to re-run. Needs the network. |
| `scripts/build.sh` | Build `keda-lab-app:1.0.0`, load it into Kind, restart app Deployments. |
| `scripts/mode.sh` | Reset to one replica and enable `none`, `hpa`, `hpa-cpu-work`, or `keda`. |
| `scripts/load.sh [rate] [seconds]` | Start the producer Job and return. Default `8 120`. |
| `scripts/lag.sh` | Print total lag, lag per partition, and the pod that owns each partition. |
| `scripts/record.sh <label>` | Start the default load and write `evidence/<label>.csv`. |
| `scripts/down.sh` | Delete only the `keda-lab` Kind cluster. |

After changing files under `app/`, run `./scripts/build.sh`. The image tag does not change, so pods keep the old code until they restart.

Do not run `up.sh` in the middle of a recorded act: it rebuilds the image and resets the consumer to `io` mode.

Run one `mode.sh` at a time.

## Names

| Item | Value |
|---|---|
| Cluster / namespace | `keda-lab` |
| Topic / partitions | `orders` / 3 |
| Consumer group | `orders-consumers` |
| Deployment and ScaledObject | `orders-consumer` |
| CPU HPA | `orders-consumer-cpu` |
| KEDA-managed HPA | `keda-hpa-orders-consumer` |
| App image | `keda-lab-app:1.0.0` |

## Cleanup

```bash
./scripts/down.sh
```

That deletes only the `keda-lab` Kind cluster. Other clusters and `~/.kube/config` stay untouched.
