# Handoff: starting Phases 4 and 5

Read this with Phases 4 and 5 of [the plan](superpowers/plans/2026-12-26-keda-kafka-poc.md). It holds only what the plan does not say or gets wrong. Facts are from 2026-12-26, after Phase 3.

Items marked **(untested)** are reasoning, not observations.

## Current state

- Phases 0 to 3 are done. Phases 2 and 3 are on branch `feat/kafka-and-consumer`, not merged into `master`.
- The cluster is running with Kafka, `slow-api` and one consumer in `io` mode, with zero lag. No HPA exists and KEDA is not installed.
- `k8s/hpa-cpu.yaml`, `scripts/mode.sh`, `k8s/keda/`, `docs/demo-runbook.md` and `evidence/` do not exist yet.
- Earlier decisions are in the git-ignored ledger, `.superpowers/sdd/2026-12-26-keda-kafka-poc/progress.md`.

Check the state before changing anything:

```bash
source scripts/env.sh          # sets KUBECONFIG; needed in every new shell
kubectl -n $NS get deploy,pods,hpa
./scripts/lag.sh               # total lag 0, one pod owns all three partitions
(cd app && node --test)        # 24 tests pass
```

## Fix these first

1. **Helm cannot read the KEDA chart on this machine.** The plan's `helm ... --repo https://kedacore.github.io/charts` will fail with `no cached repo found`. The user's Helm config already lists `kedacore` with that URL, but its cached index is missing. Reading the chart works with a separate Helm config, which also leaves the user's own config alone. Add this to `scripts/env.sh` (`.kube/` is already git-ignored):

   ```bash
   export HELM_REPOSITORY_CONFIG="${_REPO_ROOT}/.kube/helm/repositories.yaml"
   export HELM_REPOSITORY_CACHE="${_REPO_ROOT}/.kube/helm/cache"
   ```

   Put it before the `unset` line. Chart and app version 2.21.2 were confirmed this way. The value keys `resources.operator`, `resources.metricServer` and `resources.webhooks` exist as the plan says.

2. **`consumer.yaml` has no `minReadySeconds`.** `rollout status` can report success for a pod that is about to crash, for example after a typo in `WORK_MODE`. `mode.sh` depends on that check, so add `minReadySeconds: 5`.

3. **`slow-api` drops open requests when it restarts.** Phase 4 Step 5 changes `LATENCY_MS` under load, which restarts it. Expect a logged `ECONNREFUSED` or similar error and a short retry; no message is lost. To avoid it on stage, let `app/src/slow-api.mjs` finish open requests on SIGTERM.

## Measured numbers

| What | Value |
|---|---|
| One consumer pod, `io` mode, 250 ms | about 3.9 msg/s |
| Consumer CPU, idle | 3-8m |
| Consumer CPU, under load | about 20m, so about 20% of the 100m request |
| Lag growth, one pod at 8 msg/s | about 4 per second |
| Three pods at 8 msg/s | lag drains during the load; one partition each |
| Kafka memory | 190-240Mi of 512Mi |
| Whole node before KEDA | about 1.1 GiB of 3 GiB |

In Act 1 the HPA should therefore show about 20%. **If it shows 50% or more, the `kafkajs` timer patch in `app/src/kafka.mjs` is not active**: without it a waiting consumer used 52-60m, close to the 70m trigger.

`cpu` mode has unit tests but has never run in the cluster.

## Writing `mode.sh`

- **Order matters.** Delete the autoscaler first, or it can scale the consumer back up. Then delete the producer Job, scale to 0, wait for the pods to go, and reset the offsets.
- **Reset command:** `kubectl -n $NS exec deploy/slow-api -- node src/reset-offsets.mjs`. It fails while the group still has members. Do not replace it with `admin.resetOffsets({ earliest: false })`: that replays the whole topic.
- **Deleting a ScaledObject** also removes its generated HPA, but not instantly. Wait until `keda-hpa-orders-consumer` is gone **(untested)**.
- **`kubectl get scaledobject` fails until KEDA is installed**, even with `--ignore-not-found`. `mode.sh hpa` must work before Phase 5, so check that the CRD exists first.
- **Reset `LATENCY_MS` to 250** as well, or a run after Step 5 inherits the slower API and the comparison is unfair.
- **Wait for a real metric before the load.** A new pod shows `metrics not available yet` at first. Continue only when the HPA's `TARGETS` is not `<unknown>`.
- **Wait for old pods to finish terminating.** `kubectl exec deploy/...` and `.items[0]` can pick one of them after a rollout.

## Script behavior

- `load.sh` returns immediately, so you can watch lag during the run. To wait for the end: `kubectl -n $NS wait --for=condition=complete job/orders-producer --timeout=180s`.
- `up.sh` rebuilds the image, restarts `slow-api` and the consumer, and sets the consumer back to 1 replica in `io` mode. Do not run it during a recorded run.
- After changing code in `app/`, run `build.sh`. The image tag never changes, so pods keep the old code until they restart.
- `up.sh` needs internet access every time, because it fetches the metrics-server manifest from GitHub. The Helm step will add another download.
- Deleting the Kafka pod deletes the topic and offsets. Run `up.sh` to create the topic again.

## Phase 5 expectations

- **When it should scale (untested):** the HPA ignores differences within 10%, so expect 2 replicas once lag passes about 55 and 3 once it passes about 110. At about 4 per second, that is roughly 15 s and 30 s into the load, plus up to 15 s for the HPA to check.
- **Scaling itself works.** Manual 1→3→1 under load lost nothing, processed 2 of 640 messages twice, and restarted no pods.
- **Duplicates are normal.** Each removed pod can cause one, because `kafkajs` ignores commits while it is stopping. Count unique IDs, not log lines.
- **Rebalance messages are normal.** `The group is rebalancing` in the consumer log is not a failure. A pod restart is.
- **Memory:** KEDA adds three pods. Check `docker stats --no-stream keda-lab-control-plane` stays below 2.5 GiB.

## Environment

- The machine also runs the `cicd-lab` cluster, and `~/.kube/config` points to it and to EKS. Never run `kubectl` or `helm` without `scripts/env.sh`.
- `kubectl`, `docker`, `kind` and `helm` need to run outside the agent sandbox.
- `fs.inotify.max_user_instances` was raised to 512 by hand and is not saved, so a reboot resets it. If `up.sh` complains, the user must raise it again with `sudo`.
- The active Docker builder does not put images into Docker by default. `build.sh` handles this with `--load`; use the script rather than a plain `docker build`.
- In tests, use `import kafkajs from 'kafkajs'` for error classes. Some named imports fail because the package is CommonJS.

## Prompt for the new agent

> Read `docs/phase-4-5-handoff.md`, then implement Phases 4 and 5 of `docs/superpowers/plans/2026-12-26-keda-kafka-poc.md`. Start with the "Fix these first" section. Continue on branch `feat/kafka-and-consumer`.
