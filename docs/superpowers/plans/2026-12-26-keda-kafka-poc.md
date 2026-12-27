# KEDA + Kafka Autoscaling POC Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Show live that a CPU-based HPA does not scale an I/O-bound Kafka consumer while its backlog grows, and that KEDA scales the same consumer correctly from consumer lag.

**Architecture:** One single-node Kind cluster runs one Kafka broker, one consumer Deployment, a tiny mock "external API" that the consumer waits on, and a load-producing Job. The same consumer and the same load run twice: first behind a CPU HPA, then behind a KEDA ScaledObject. A recorder writes one CSV per run so the two can be compared.

**Tech Stack:** Kind, Kubernetes, Kafka (KRaft, native image), KEDA, metrics-server, Node.js 22 (plain JavaScript, `kafkajs`), bash.

**Spec:** [`tech-talk-keda-kafka-plan.md`](../../../tech-talk-keda-kafka-plan.md)

## The story the POC has to prove

| Act | Autoscaler | Workload | What the audience sees |
|---|---|---|---|
| 1 | CPU HPA | waits on external API | Lag climbs, CPU stays low, replicas stay at 1 |
| 1b (control) | CPU HPA | burns CPU | The same HPA scales to 3, so the HPA works; the *signal* was wrong |
| 2 | KEDA | waits on external API | Same load as Act 1, scales to 3, lag drains |

Act 1b answers the first question a skeptical audience will ask: "is your HPA even configured correctly?"

## Phase map

| This plan | Spec phase | Result |
|---|---|---|
| Phase 0 | 0 | Versions pinned, repository ready |
| Phase 1 | 1 | Cluster running under a hard memory cap |
| Phase 2 | 2 | Kafka with `orders` (3 partitions), lag visible |
| Phase 3 | 3 | I/O-bound consumer running with one replica |
| Phase 4 | **new** | CPU HPA fails to scale the I/O workload |
| Phase 5 | 4 | KEDA scales the same workload |
| Phase 6 | 5 | Both runs recorded, compared, repeatable |
| Phase 7 | 6 | Runbook, diagram, fallback recording |

The spec had no phase for the HPA limitation. Phase 4 adds it.

## Global Constraints

- **Memory:** the whole cluster is hard-capped at 3 GiB, leaving about 1 GiB of a 4 GB machine for the OS and Docker. Target usage is 2.5 GiB or less.
- **Pinned versions** (never `latest`):

| Component | Version | Why |
|---|---|---|
| Kind | v0.31.0 | Already installed |
| Node image | `kindest/node:v1.35.0@sha256:452d707d4862f52530247495d180205e029056831160e22870e37e3f6c1ac31f` | Kind 0.31 default; inside KEDA 2.21's supported range (1.34 to 1.36) |
| KEDA chart and app | 2.21.2 | Current release |
| metrics-server | v0.9.2 | Supports Kubernetes 1.34+ |
| Kafka | `apache/kafka-native:4.4.0` | About 58 MB compressed, against 240 MB for the JVM image |
| Node base image | `node:22.18.0-alpine3.22` | Matches the installed Node |
| `kafkajs` | 2.2.4 | Pure JavaScript, no native build; protocol versions overlap with Kafka 4.4 |

- **Names:** cluster `keda-lab`, namespace `keda-lab`, topic `orders`, 3 partitions, group `orders-consumers`, Deployment and ScaledObject `orders-consumer`, CPU HPA `orders-consumer-cpu`, app image `keda-lab-app:1.0.0`.
- **Cluster safety:** this machine's kubeconfig contains several EKS contexts and a running `cicd-lab` cluster. Every script sources `scripts/env.sh`, which exports `KUBECONFIG=<repo>/.kube/config`. Nothing may read or write `~/.kube/config`.
- **Out of scope:** Grafana, Prometheus, Kafka UI, databases, multiple brokers, TLS/SASL, scale-to-zero.
- **Fair comparison:** both autoscalers use min 1, max 3 and the same scale-down behavior.

## Memory budget

Limits are pinned. Measured on 2026-12-26 from `kubectl top` and `docker stats` during the Phase 6 KEDA runs.

| Component | Request | Limit | Measured |
|---|---|---|---|
| Kind control plane (kube-system + local-path) | n/a | n/a | about 550 MiB |
| Kafka (`-Xmx256m`) | 384Mi | 512Mi | 249 MiB idle |
| KEDA operator, metrics API, webhooks | 64Mi each | 256Mi each | 75 MiB total (30+31+14) |
| metrics-server | 64Mi | 128Mi | 26 MiB |
| `slow-api` | 64Mi | 192Mi | 15 MiB |
| Consumers, 1 pod / 3 pods | 64Mi each | 128Mi each | 24 MiB / about 72 MiB |
| Producer Job | 64Mi | 128Mi | present only during load |
| **Whole node (`docker stats`)** | | | **1.33-1.46 GiB of 3 GiB** |

If usage passes 2.5 GiB, in this order: set `webhooks.enabled: false` in the KEDA values, lower Kafka to `-Xmx192m`, then move Kafka to a separate machine as the spec suggests.

## Demo numbers

| Setting | Value | Effect |
|---|---|---|
| `LATENCY_MS` on `slow-api` | 250 | One pod handles a little under 4 msg/s |
| `WORK_MS` on the consumer | 250 | CPU burn per message, used only in Act 1b |
| Producer rate, duration | 8 msg/s, 120 s | 960 messages, twice what one pod can handle |
| CPU request, HPA target | 100m, 70% | A waiting consumer should stay far below 70m |
| `lagThreshold` | 50 | 3 replicas requested once lag passes 100 |

Measured over three recorded pairs on 2026-12-26 (`evidence/hpa-{1,2,3}.csv`, `evidence/keda-{1,2,3}.csv`):

| | CPU HPA | KEDA |
|---|---|---|
| Peak lag | 484-490 | 123-134 |
| Drain (`lag <= 10`) | 245-246 s | 130-140 s |
| Max replicas | 1 | 3 |
| Peak throughput (best 30 s) | 4.0 msg/s | 11.2-11.6 msg/s |
| Max CPU | 35-42 m | 43-72 m |

## Review Focus

1. The external API fails or times out: the offset is not committed and the message is retried. (Phase 3)
2. A group that has never committed (offset `-1`): lag is the full retained backlog, not 0 or a negative number. (Phase 2)
3. A typo in `WORK_MODE` or a non-numeric `WORK_MS`: the process exits at startup naming the variable. (Phase 2)
4. A pod is removed during scale-down while handling a message: the message is redelivered, never lost. (Phase 3)
5. The producer's timer runs late under CPU pressure: it catches up and sends exactly `rate * duration` messages. (Phase 2)

## File structure

```text
poc-keda/
├── README.md                     quick start and links
├── app/                          one image, several entry points
│   ├── Dockerfile
│   ├── package.json
│   ├── src/
│   │   ├── config.mjs            environment parsing and validation
│   │   ├── kafka.mjs             shared Kafka client factory
│   │   ├── work.mjs              "io" and "cpu" work modes
│   │   ├── handler.mjs           process, then commit
│   │   ├── lag-math.mjs          pure lag calculation
│   │   ├── schedule.mjs          pure producer pacing
│   │   ├── summary.mjs           pure CSV summary
│   │   ├── consumer.mjs  producer.mjs  slow-api.mjs
│   │   └── create-topic.mjs  reset-offsets.mjs  lag.mjs  compare.mjs
│   └── test/                     node:test unit tests for the pure modules
├── k8s/
│   ├── kind-config.yaml  namespace.yaml
│   ├── metrics-server/kustomization.yaml
│   ├── kafka.yaml  slow-api.yaml  consumer.yaml  producer-job.yaml
│   ├── hpa-cpu.yaml              Act 1
│   └── keda/values.yaml  keda/scaled-object.yaml    Act 2
├── scripts/                      env, up, build, mode, load, lag, record, down
├── evidence/                     recorded CSVs and captures
└── docs/architecture.md  docs/demo-runbook.md
```

---

## Phase 0: Environment and repository

**Files:** Create `.gitignore`, `README.md`, `scripts/env.sh`

**Interfaces:** Produces `scripts/env.sh`, which exports `KUBECONFIG`, `CLUSTER=keda-lab`, `NS=keda-lab`, `APP_IMAGE=keda-lab-app:1.0.0`. All later scripts source it.

Already confirmed on this machine: Docker 29.10 with cgroup v2, Kind 0.31.0, kubectl 1.34.1, Helm 4.3.0, Node 22.18.0. Ports 8080 and 8443 are taken by `cicd-lab`; this POC publishes no host ports.

- [ ] **Step 1:** Run `git init`. Ignore `.kube/` and `node_modules/`.
- [ ] **Step 2:** Write `scripts/env.sh` with the exports above, resolving the repository root from the script's own path so it works from any directory.
- [ ] **Step 3:** On the **company machine**, run `free -h`, `docker info`, `kind version`, `kubectl version --client`, `helm version`. Confirm that Docker Hub, `ghcr.io`, `registry.k8s.io`, `registry.npmjs.org` and `kedacore.github.io` are reachable.
- [ ] **Step 4:** Commit: `chore: scaffold repository`.

**Exit criterion:** The tools exist on the machine used for the talk, and any blocked registry is known now rather than on demo day.

---

## Phase 1: Kubernetes foundation

**Files:** Create `k8s/kind-config.yaml`, `k8s/namespace.yaml`, `k8s/metrics-server/kustomization.yaml`, `scripts/up.sh`, `scripts/down.sh`

**Interfaces:** Produces a Ready cluster with working `kubectl top`. `scripts/up.sh` is safe to re-run.

- [ ] **Step 1:** Write `kind-config.yaml`: one `control-plane` node using the pinned image digest.
- [ ] **Step 2:** Write the metrics-server kustomization: resource `https://github.com/kubernetes-sigs/metrics-server/releases/download/v0.9.2/components.yaml`, with a patch adding `--kubelet-insecure-tls` (Kind's kubelet certificates are self-signed) and the memory values from the budget.
- [ ] **Step 3:** Write `up.sh`: create the cluster if it is missing, apply the memory cap, then apply the namespace and metrics-server and wait for the rollout. The cap is:

```bash
docker update --memory 3g --memory-swap 3g "${CLUSTER}-control-plane"
```

- [ ] **Step 4:** Write `down.sh`: `kind delete cluster --name "$CLUSTER"`, nothing else.
- [ ] **Step 5:** Verify the cluster:

```bash
source scripts/env.sh
kubectl get nodes                                   # one node, Ready
kubectl top node                                    # numbers, not an error
docker stats --no-stream keda-lab-control-plane     # limit shows 3GiB
```

- [ ] **Step 6:** Verify isolation. In a new shell, `kubectl config current-context` still prints the original context, and `kind get clusters` still lists `cicd-lab`.
- [ ] **Step 7:** Verify manual scaling with a throwaway `registry.k8s.io/pause:3.10` Deployment scaled from 1 to 3, then delete it.
- [ ] **Step 8:** Commit: `feat: add capped single-node cluster`.

**Exit criterion:** `kubectl scale` works, `kubectl top` returns values, and the cap is active. Without metrics-server the CPU HPA shows `<unknown>`, which would make Act 1 a false result.

---

## Phase 2: Kafka foundation

**Files:** Create `k8s/kafka.yaml`, `k8s/slow-api.yaml`, `k8s/producer-job.yaml`, `app/Dockerfile`, `app/package.json`, `app/src/{config,kafka,lag-math,schedule,slow-api,create-topic,producer,lag}.mjs`, `scripts/{build,load,lag}.sh`. Test `app/test/{config,lag-math,schedule}.test.mjs`

**Interfaces — Produces:**
- `loadConfig(env) -> { brokers, topic, groupId, clientId, partitions, workMode, workMs, apiUrl, rate, durationSec }`. Defaults: `kafka.keda-lab.svc.cluster.local:9092`, `orders`, `orders-consumers`, `HOSTNAME`, 3, `io`, 250, `http://slow-api:8080/work`, 8, 120.
- `createKafka(config) -> Kafka`
- `computeLag(endOffsets, committed) -> { total, committedTotal, perPartition: [{ partition, lag }] }`. Both inputs are `[{ partition, offset, low? }]` with string offsets, as `kafkajs` returns them.
- `messagesDue(elapsedMs, rate, durationSec, alreadySent) -> number`
- `node src/lag.mjs [--json]` prints total lag, lag per partition, and the pod that owns each partition
- `scripts/load.sh [rate] [seconds]`, `scripts/lag.sh`, `scripts/build.sh`

**Decisions:**
- `kafka-native` ships **no Kafka command-line tools**, so `kafka-consumer-groups.sh` is not available. `lag.mjs` replaces it and runs through `kubectl exec deploy/slow-api`, which avoids an extra pod.
- The native image also does not support SASL. That is fine here because authentication is out of scope, but it matters if someone extends the POC.
- `slow-api` is about 15 lines: wait `LATENCY_MS`, return 200. It makes "waiting on an external API" real rather than a `sleep` inside the consumer.

- [ ] **Step 1: Write the failing tests**

```js
// config.test.mjs
assert.throws(() => loadConfig({ WORK_MODE: 'i/o' }), /WORK_MODE/);
assert.throws(() => loadConfig({ WORK_MS: 'fast' }), /WORK_MS/);
assert.equal(loadConfig({}).workMode, 'io');

// lag-math.test.mjs
const end = [{ partition: 0, offset: '100', low: '0' }, { partition: 1, offset: '50', low: '10' }];
assert.equal(computeLag(end, [{ partition: 0, offset: '40' }, { partition: 1, offset: '50' }]).total, 60);
// never committed: count from the earliest retained message
assert.equal(computeLag(end, [{ partition: 0, offset: '-1' }, { partition: 1, offset: '-1' }]).total, 140);

// schedule.test.mjs
assert.equal(messagesDue(1000, 8, 120, 0), 8);
assert.equal(messagesDue(5000, 8, 120, 8), 32);       // late timer catches up
assert.equal(messagesDue(999999, 8, 120, 950), 10);   // never exceeds 960
```

- [ ] **Step 2:** Run `cd app && npm install && node --test`. Expected: FAIL, modules not found.
- [ ] **Step 3:** Implement the three pure modules and `kafka.mjs`. Run `node --test`. Expected: PASS.
- [ ] **Step 4:** Write `k8s/kafka.yaml`: a one-replica Deployment (`strategy: Recreate`), a Service `kafka` on 9092, an `emptyDir` for data with `fsGroup: 1000`, a TCP readiness probe on 9092, and `enableServiceLinks: false`. That last setting matters because Kubernetes would otherwise inject `KAFKA_PORT` and similar variables, and the image turns every `KAFKA_*` variable into broker configuration. Setting any variable replaces the image's default configuration, so the full set is required:

```yaml
CLUSTER_ID: 4L6g3nShT-eMCtK--X86sw
KAFKA_NODE_ID: "1"
KAFKA_PROCESS_ROLES: broker,controller
KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka.keda-lab.svc.cluster.local:9092
KAFKA_CONTROLLER_QUORUM_VOTERS: 1@localhost:9093
KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: "1"
KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS: "1"
KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: "1"
KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: "1"
KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: "0"
KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
KAFKA_LOG_DIRS: /var/lib/kafka/data
KAFKA_OPTS: -Xmx256m
```

  The advertised address must be the full DNS name because KEDA connects from another namespace.
- [ ] **Step 5:** Write the entry points. The producer sets `partition: i % 3` explicitly so load is even, and logs its final count. `create-topic.mjs` succeeds if the topic already exists. `lag.mjs` decodes owners with `AssignerProtocol.MemberAssignment.decode`; each `clientId` is the pod name.
- [ ] **Step 6:** Write the Dockerfile (`npm ci --omit=dev`, `USER node`) and `build.sh`: `docker build --provenance=false`, then `kind load docker-image`, then restart any app Deployments that already exist, because the tag does not change between builds.
- [ ] **Step 7:** Write `slow-api.yaml` and `producer-job.yaml` (`backoffLimit: 0`, with `__RATE__` and `__DURATION__` placeholders). `load.sh` deletes the previous Job, substitutes with `sed`, and applies.
- [ ] **Step 8:** Extend `up.sh` to run in this order: cluster, `build.sh`, Kafka, `slow-api`, topic creation. The image must be loaded before `slow-api` starts.
- [ ] **Step 9:** Verify:

```bash
./scripts/up.sh
./scripts/load.sh 8 10
kubectl -n keda-lab logs job/orders-producer | tail -1    # sent 80
./scripts/lag.sh                                          # total 80, 3 partitions, no owners
kubectl -n keda-lab top pod                               # Kafka below 512Mi
```

- [ ] **Step 10:** Commit: `feat: add Kafka, producer and lag tool`.

**Exit criterion:** 80 messages sent, a lag of 80 reported over three partitions, and Kafka stable with no restarts.

**If `kafka-native` is unstable:** switch the image to `apache/kafka:4.4.0`, set `KAFKA_HEAP_OPTS=-Xms256m -Xmx256m`, and raise the limit to 768Mi. The rest of the manifest stays the same.

---

## Phase 3: Consumer application

**Files:** Create `app/src/{work,handler,consumer,reset-offsets}.mjs`, `k8s/consumer.yaml`. Test `app/test/{work,handler}.test.mjs`

**Interfaces:**
- Consumes: `loadConfig`, `createKafka`.
- Produces: `doWork({ workMode, workMs, apiUrl }, fetchImpl = fetch) -> Promise<void>`, which throws on a non-2xx response or after 5 s. `createHandler({ work, commit, log }) -> async ({ topic, partition, message })`. Deployment `orders-consumer` with label `app=orders-consumer`.

**Decisions:**
- **Commit after processing, once per message** (`autoCommit: false`, then `commitOffsets` with `offset + 1`). By default `kafkajs` commits only after a whole fetched batch, which would make lag move in jumps and mislead KEDA. The cost is more commit requests and possible duplicates after a crash. Say this on stage: the commit strategy *is* the scaling signal.
- **`maxBytesPerPartition: 2048`**. One pod processes a partition's fetched batch before moving to the next. Small fetches keep the three partitions draining evenly and illustrate the spec's buffering point.
- **One message at a time per pod.** Raising concurrency inside the pod is a valid alternative to more pods. Mention it, but do not build it.

- [ ] **Step 1: Write the failing tests**

```js
// handler.test.mjs: commit happens after work, with the next offset
const calls = [];
const handle = createHandler({
  work: async () => calls.push('work'),
  commit: async (o) => calls.push(o),
  log: () => {},
});
await handle({ topic: 'orders', partition: 2, message: { offset: '41', value: Buffer.from('{"id":7}') } });
assert.deepEqual(calls, ['work', [{ topic: 'orders', partition: 2, offset: '42' }]]);

// failed work never commits
let committed = false;
const failing = createHandler({
  work: async () => { throw new Error('api down'); },
  commit: async () => { committed = true; },
  log: () => {},
});
await assert.rejects(failing({ topic: 'orders', partition: 0, message: { offset: '1', value: Buffer.from('{}') } }));
assert.equal(committed, false);

// work.test.mjs
await assert.rejects(
  doWork({ workMode: 'io', workMs: 1, apiUrl: 'http://x' }, async () => ({ ok: false, status: 503 })),
  /503/,
);
```

- [ ] **Step 2:** Run `node --test`. Expected: FAIL. Implement `work.mjs` (`io` mode calls `apiUrl` and waits for the response, so its duration comes from `LATENCY_MS`; `cpu` mode is a busy loop until `workMs` has elapsed) and `handler.mjs`. Expected: PASS.
- [ ] **Step 3:** Write `consumer.mjs`: `fromBeginning: true`, `sessionTimeout: 15000`, and `consumer.disconnect()` on SIGTERM so partitions are released at once. Log one line per message: `pod=… id=… partition=… offset=… ms=…`.
- [ ] **Step 4:** Write `reset-offsets.mjs` using `admin.resetOffsets({ groupId, topic, earliest: false })`. It requires zero running consumers.
- [ ] **Step 5:** Write `consumer.yaml`: 1 replica, CPU request `100m` and limit `300m`, memory from the budget, `terminationGracePeriodSeconds: 20`, env `WORK_MODE=io` and `WORK_MS=250`. Add it to `up.sh`.
- [ ] **Step 6:** Verify that lag grows and then drains with one pod:

```bash
./scripts/up.sh
./scripts/load.sh 8 30
./scripts/lag.sh      # lag above 0; one pod owns partitions 0, 1 and 2
```

- [ ] **Step 7:** Verify nothing is lost. During a load run, delete the consumer pod. After draining, `lag.sh` reports 0 on every partition and the logs of the old and new pods together contain every produced ID. Duplicates are acceptable.
- [ ] **Step 8:** Verify that an outage does not skip messages. Scale `slow-api` to 0 for 20 s during load: lag grows and no offsets advance. Scale it back to 1 and lag drains. Run `lag.mjs` from the consumer pod during this check, because `lag.sh` uses `slow-api`.
- [ ] **Step 9:** Commit: `feat: add I/O-bound consumer`.

**Exit criterion:** One replica processes just under 4 msg/s, lag grows at 8 msg/s, and no messages are lost.

---

## Phase 4: The CPU HPA and its limitation (Act 1)

**Files:** Create `k8s/hpa-cpu.yaml`, `scripts/mode.sh`

**Interfaces:** Produces `scripts/mode.sh <none|hpa|hpa-cpu-work|keda>`. It removes both autoscalers and the producer Job, scales the consumer to 0 and waits for its pods to go, resets offsets, sets `WORK_MODE` (`cpu` only for `hpa-cpu-work`, otherwise `io`), scales to 1, waits for the rollout, then applies the chosen autoscaler. Every run therefore starts from an identical state.

- [ ] **Step 1:** Write `hpa-cpu.yaml`:

```yaml
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: orders-consumer-cpu
  namespace: keda-lab
spec:
  scaleTargetRef: { apiVersion: apps/v1, kind: Deployment, name: orders-consumer }
  minReplicas: 1
  maxReplicas: 3
  metrics:
    - type: Resource
      resource:
        name: cpu
        target: { type: Utilization, averageUtilization: 70 }
  behavior:
    scaleDown: { stabilizationWindowSeconds: 60 }
```

- [ ] **Step 2:** Write `mode.sh` as described. `keda` prints "not installed yet" until Phase 5.
- [ ] **Step 3: Act 1.** Run `./scripts/mode.sh hpa && ./scripts/load.sh`, then watch `kubectl -n keda-lab get hpa -w` and `./scripts/lag.sh`.
  Expected: CPU shows a real percentage well below 70%, `REPLICAS` stays 1, and lag rises for the full 120 s.
- [ ] **Step 4: Act 1b.** Run `./scripts/mode.sh hpa-cpu-work && ./scripts/load.sh`.
  Expected: CPU goes above 70% and replicas reach 3.
- [ ] **Step 5: The strongest version of the argument.** During an Act 1 run, make the API slower with `kubectl -n keda-lab set env deploy/slow-api LATENCY_MS=500`. Lag grows *faster* while CPU goes *down*, because each pod does less work per second. Set it back to 250 afterwards.
- [ ] **Step 6:** Record the highest CPU percentage seen in Act 1 in `docs/demo-runbook.md`. If it exceeds 40%, find out why before continuing; do not raise the target to hide it.
- [ ] **Step 7:** Commit: `feat: demonstrate CPU HPA limitation`.

**Exit criterion:** The same HPA does not scale under I/O load and does scale under CPU load.

**Say it carefully:** HPA is not limited to CPU. It can use external metrics, but something has to supply them. That is the transition to KEDA.

---

## Phase 5: KEDA integration (Act 2)

**Files:** Create `k8s/keda/values.yaml`, `k8s/keda/scaled-object.yaml`. Modify `scripts/up.sh`, `scripts/mode.sh`

**Interfaces:** Consumes the Deployment, topic and group. Produces the KEDA-managed HPA `keda-hpa-orders-consumer`.

- [ ] **Step 1:** Write `values.yaml` with `resources.operator`, `resources.metricServer` and `resources.webhooks` set to the budget. The chart's default limit is 1000Mi each.
- [ ] **Step 2:** Add to `up.sh`:

```bash
helm upgrade --install keda keda --repo https://kedacore.github.io/charts \
  --version 2.21.2 --namespace keda --create-namespace -f k8s/keda/values.yaml --wait
```

- [ ] **Step 3:** Write `scaled-object.yaml`:

```yaml
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: orders-consumer
  namespace: keda-lab
spec:
  scaleTargetRef: { name: orders-consumer }
  minReplicaCount: 1
  maxReplicaCount: 3
  advanced:
    horizontalPodAutoscalerConfig:
      behavior:
        scaleDown: { stabilizationWindowSeconds: 60 }
  triggers:
    - type: kafka
      metadata:
        bootstrapServers: kafka.keda-lab.svc.cluster.local:9092
        consumerGroup: orders-consumers
        topic: orders
        lagThreshold: "50"
        offsetResetPolicy: earliest
        version: 3.6.0
```

  `offsetResetPolicy` matches the consumer's `fromBeginning: true`. `version` is the protocol level KEDA's client uses, not the broker version.
- [ ] **Step 4:** Enable `keda` in `mode.sh`.
- [ ] **Step 5:** Check KEDA before applying load:

```bash
kubectl -n keda get pods                        # 3 pods Running
./scripts/mode.sh keda
kubectl -n keda-lab get scaledobject            # READY True
kubectl -n keda-lab get hpa                     # keda-hpa-orders-consumer, TARGETS not <unknown>
kubectl -n keda logs deploy/keda-operator       # no Kafka connection errors
```

- [ ] **Step 6: Act 2.** Run `./scripts/load.sh`, the same load as Act 1.
  Expected: replicas go from 1 to 3 within about a minute, `lag.sh` shows three pods owning one partition each, lag drains, and replicas return to 1.
- [ ] **Step 7:** Show why the two autoscalers must not be combined. Run `mode.sh hpa`, then `kubectl apply -f k8s/keda/scaled-object.yaml`. Expected: KEDA's webhook rejects it with "already managed by the hpa". Then run `mode.sh none`.
- [ ] **Step 8:** Commit: `feat: scale consumer with KEDA`.

**Exit criterion:** KEDA creates the HPA, and the Deployment scales from 1 to 3 and back using only Kafka lag.

---

## Phase 6: Repeatable demonstration

**Files:** Create `scripts/record.sh`, `app/src/{summary,compare}.mjs`. Test `app/test/summary.test.mjs`

**Interfaces — Produces:**
- `scripts/record.sh <label>` starts the default load and samples every 5 s into `evidence/<label>.csv` with the header `elapsed_s,total_lag,committed_total,replicas_ready,replicas_desired,cpu_millicores_avg`. It stops when the load has ended, lag is 10 or less and one replica remains, or after 420 s.
- `summarize(csvText) -> { peakLag, maxReplicas, maxCpuMillicores, drainedAtSec, peakThroughput }`. `drainedAtSec` is the time of the first sample after the last one with lag above 10, or `null` if it never drained. `peakThroughput` is messages committed per second over the best 30 s window.
- `node app/src/compare.mjs evidence/hpa.csv evidence/keda.csv` prints a side-by-side table.

- [ ] **Step 1: Write the failing test**

```js
const csv = `elapsed_s,total_lag,committed_total,replicas_ready,replicas_desired,cpu_millicores_avg
0,0,0,1,1,5
30,120,110,1,3,9
60,40,350,3,3,8
90,2,480,3,3,7`;
assert.deepEqual(summarize(csv), {
  peakLag: 120, maxReplicas: 3, maxCpuMillicores: 9, drainedAtSec: 90, peakThroughput: 8,
});
assert.equal(summarize(csv.split('\n').slice(0, 3).join('\n')).drainedAtSec, null);
```

- [ ] **Step 2:** Run `node --test` (FAIL), implement, run again (PASS). Write `record.sh`.
- [ ] **Step 3:** Record three runs of each act:

```bash
for i in 1 2 3; do
  ./scripts/mode.sh hpa  && ./scripts/record.sh "hpa-$i"
  ./scripts/mode.sh keda && ./scripts/record.sh "keda-$i"
done
```

- [ ] **Step 4:** Run `compare.mjs` on each pair. Pass conditions for all three:
  - HPA run: `maxReplicas` is 1.
  - KEDA run: `maxReplicas` is 3, with lower `peakLag` and an earlier `drainedAtSec`.
  - KEDA `peakThroughput` is at least twice the HPA run's. This is what shows that the extra pods did useful work.
- [ ] **Step 5:** During a KEDA run, `docker stats --no-stream keda-lab-control-plane` stays at 2.5 GiB or less and no pod restarts. Update the memory and demo tables in this plan with measured values.
- [ ] **Step 6 (optional): partition limit.** Set `allowIdleConsumers: "true"` and `maxReplicaCount: 5`, then run the load. `lag.sh` shows five pods, two of which own nothing. Restore the file afterwards.
- [ ] **Step 7:** Commit: `feat: add recorded comparison`.

**Exit criterion:** Three consecutive pairs meet every pass condition within the memory target.

---

## Phase 7: Presentation evidence

**Files:** Create `docs/architecture.md`, `docs/demo-runbook.md`, captures in `evidence/`. Modify `README.md`

- [ ] **Step 1:** Draw one Mermaid diagram in `architecture.md`: producer, Kafka, consumer, slow API, with the two signal paths (CPU to HPA, and lag to KEDA to HPA) visually distinct.
- [ ] **Step 2:** Write the runbook in the order below, with exact commands, expected output, and one line to say at each point. It must fit the 17-minute demo slot.

| Order | Action | Point to make |
|---|---|---|
| Before the talk | `up.sh`, `mode.sh hpa`, one warm-up run | Images are already in the cluster, so no network is needed |
| 1 | Show the Deployment, topic, HPA | One replica, three partitions |
| 2 | `load.sh` with the HPA | Lag rises and CPU does not |
| 3 | Show Act 1b from its recording | The HPA works; the signal was wrong |
| 4 | `mode.sh keda`, show the ScaledObject and generated HPA | KEDA feeds HPA and does not replace it |
| 5 | `load.sh` with KEDA | Same load, three pods, one partition each |
| 6 | Show the `compare.mjs` output | Throughput improved, not only pod count |

- [ ] **Step 3:** Use three terminals: `kubectl get hpa -w`, `kubectl get pods -w`, and `lag.sh` in a loop.
- [ ] **Step 4:** Capture HPA, pod and lag output before, during and after each act. Record both acts as a fallback video.
- [ ] **Step 5:** Do a full rehearsal on the company machine, with its network disconnected after `up.sh`.
- [ ] **Step 6:** Update the README with prerequisites, quick start and cleanup. Commit: `docs: add runbook and evidence`.

**Exit criterion:** The talk can be delivered from the recording alone.

---

## Corrections to make in the talk material

These came from checking the spec against KEDA 2.21 and the selected images.

1. **`pollingInterval` does not drive this demo.** With `minReplicaCount: 1`, the HPA queries the metric itself, every 15 s by default. `pollingInterval` and `cooldownPeriod` matter for scale-to-zero.
2. **KEDA already limits replicas to the partition count.** The spec's "six pods for three partitions" example needs `allowIdleConsumers: "true"`.
3. **The HPA's `TARGETS` column does not show the real backlog.** It shows an average per replica, and KEDA caps the metric near `partitions * lagThreshold`. Use `lag.sh` for the true number.
4. **The replica formula is simpler for this metric.** KEDA uses `AverageValue`, so desired replicas are roughly `ceil(total lag / lagThreshold)`, whatever the current count.

## Success criteria coverage

| Spec criterion | Proven in |
|---|---|
| 1, 2, 3: messages on three partitions, consumed, lag grows | Phases 2 and 3 |
| 4, 5: KEDA reads lag and exposes a metric to HPA | Phase 5, Step 5 |
| 6, 7: desired replicas change, pods start | Phase 5, Step 6 |
| 8: three consumers own three partitions | Phase 5, Step 6 (`lag.sh` owners) |
| 9: scales down after draining | Phase 5, Step 6 |
| Throughput actually improves | Phase 6, Step 4 |
| CPU HPA limitation (added requirement) | Phase 4 |
