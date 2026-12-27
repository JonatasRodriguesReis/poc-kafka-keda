# Demo runbook

17-minute live demo. Images are already in the cluster after `up.sh`, so the talk itself needs no network.

Default load: 8 msg/s for 120 s, 960 messages. Source `scripts/env.sh` in every new shell.

Measured over three Phase 6 pairs on 2026-12-26 (`evidence/hpa-{1,2,3}.csv`, `evidence/keda-{1,2,3}.csv`):

| | CPU HPA | KEDA |
|---|---|---|
| Peak lag | 484-490 | 123-134 |
| Drain (`lag <= 10`) | 245-246 s | 130-140 s |
| Max replicas | 1 | 3 |
| Peak throughput | 4.0 msg/s | 11.2-11.6 msg/s |
| Max CPU | 35-42 m of 100 m | 43-72 m of 100 m |

If the live demo fails, use the fallback in [Fallback](#fallback).

## Before the talk

```bash
./scripts/up.sh
./scripts/mode.sh hpa
./scripts/load.sh          # warm-up; wait until lag is falling, then:
./scripts/mode.sh hpa      # reset to a clean Act 1 start
```

Say: the images are already in the cluster, so the demo does not need the network.

Open three terminals, each with `source scripts/env.sh`:

```bash
# terminal 1
kubectl -n "$NS" get hpa -w

# terminal 2
kubectl -n "$NS" get pods -w

# terminal 3
while true; do ./scripts/lag.sh; echo; sleep 5; done
```

## 1. Show the starting point (~1 min)

```bash
source scripts/env.sh
kubectl -n "$NS" get deploy/orders-consumer
kubectl -n "$NS" get hpa
./scripts/lag.sh
```

Expected: one replica, HPA `cpu: …%/70%` with `REPLICAS` 1, lag 0, that one pod owns partitions 0, 1 and 2.

Say: one consumer, three partitions, and an HPA that only watches CPU.

## 2. Act 1 — CPU HPA, I/O-bound consumer (~4 min)

```bash
./scripts/load.sh
```

Watch the three terminals. After about 90 s:

```text
HPA TARGETS around 20-30%/70%, REPLICAS 1
lag a few hundred, still climbing
one pod still owns all three partitions
```

You do not need to wait for the drain. Lag peaked at 484-490 in the recorded runs and took about four minutes to clear, with replicas stuck at 1.

Say: lag is climbing and CPU is not, so the HPA is doing what it was asked; CPU was the wrong signal.

Optional, if time remains: make the API slower and show lag grow faster while CPU falls.

```bash
kubectl -n "$NS" set env deploy/slow-api LATENCY_MS=500
# afterwards, mode.sh puts LATENCY_MS back to 250
```

## 3. Act 1b — same HPA, CPU-bound consumer (~1 min, from the recording)

Do not run this live unless Act 1 finished early. Show `evidence/hpa-cpu-work.csv` or the Act 1b capture.

```bash
# only if you are running it live
./scripts/mode.sh hpa-cpu-work
./scripts/load.sh
```

Expected from `evidence/hpa-cpu-work.csv`: CPU reaches about 300 m, replicas go from 1 to 3 about 30 s after the load starts, lag peaks near 137 and is back to 0 when the 120 s load ends.

Say: the HPA works; the signal was wrong.

## 4. Switch to KEDA (~2 min)

```bash
./scripts/mode.sh keda
kubectl -n "$NS" get scaledobject
kubectl -n "$NS" get hpa
kubectl -n keda get pods
```

Expected: ScaledObject `READY True`, HPA `keda-hpa-orders-consumer` with `TARGETS` like `0/50 (avg)`, three KEDA pods Running.

Say: KEDA feeds the HPA; it does not replace it.

`ACTIVE` on the ScaledObject can read `False` while `minReplicaCount` is 1. That flag is about scaling from zero. Watch HPA `TARGETS` and replica count instead.

The HPA `TARGETS` column is average lag per replica, and KEDA caps it near `partitions * lagThreshold`. Use `lag.sh` for the true backlog.

Once three replicas are up, Kubernetes may print that average in milli-units. `29334m/50 (avg)` means `29.334 / 50`, not a broken metric. Say that if the column shows an `m` suffix, then point back at `lag.sh`.

## 5. Act 2 — KEDA, same I/O-bound consumer (~4 min)

```bash
./scripts/load.sh
```

Expected: replicas go to 3 within about a minute, `lag.sh` shows three pods owning one partition each, lag peaks around 123-134, drains, then replicas return to 1. HPA `TARGETS` may switch from `95/50 (avg)` to values like `29334m/50 (avg)` after the third pod starts; that is `29.334`, the per-replica average.

Say: same load as Act 1, three pods, one partition each.

KEDA can scale back to 1 while the producer is still sending, if lag falls to 50 or less. Sixty seconds later lag grows again and it scales back up. That is lag-based scaling, not a fault. The recorded KEDA runs still finished with lower peak lag, earlier drain, and about 2.8× the HPA throughput.

## 6. Compare the recordings (~2 min)

```bash
node app/src/compare.mjs evidence/hpa-1.csv evidence/keda-1.csv
node app/src/compare.mjs evidence/hpa-2.csv evidence/keda-2.csv
node app/src/compare.mjs evidence/hpa-3.csv evidence/keda-3.csv
```

Say: throughput improved, not only the pod count.

## Fallback

If the cluster is gone or a live act fails, deliver the talk from the files below. There is no video and no `scriptreplay` timing file; open the typescripts with `less`.

```bash
less evidence/captures/act1-fallback.typescript
less evidence/captures/act2-fallback.typescript
less evidence/captures/act1-during.txt evidence/captures/act2-during.txt
node app/src/compare.mjs evidence/hpa-1.csv evidence/keda-1.csv
```

Walkthrough:

1. Act 1 typescript, about sample 12: lag near 479, HPA still `REPLICAS 1`, CPU around 20-29%. Say lag climbed and CPU did not.
2. Act 1b: `column -s, -t < evidence/hpa-cpu-work.csv` or `less evidence/hpa-cpu-work.csv`. CPU near 300 m, replicas 3 from about 30 s.
3. Act 2 typescript, about sample 5: three consumer pods, `lag.sh` shows one partition each. If `TARGETS` shows `29334m`, say that is `29.334`.
4. `compare.mjs` on pair 1: KEDA peak lag 123 against HPA 484, drain 140 s against 246 s, throughput 11.40 against 4.

The CSVs and `evidence/captures/act*-{before,during,after}.txt` are the same story in shorter form. `docs/architecture.md` is the diagram.

## Do not combine the two autoscalers

```bash
./scripts/mode.sh hpa
kubectl apply -f k8s/keda/scaled-object.yaml
./scripts/mode.sh none
```

KEDA rejects the apply: `the workload 'orders-consumer' of type 'apps/v1.Deployment' is already managed by the hpa 'orders-consumer-cpu'`.

## Good to know

- `keda-operator` shows one restart after the first install. It creates its certificates, then exits once to load them.
- Run one `mode.sh` at a time. Two at once undo each other's changes.
- `up.sh` rebuilds the image and needs the network. Do not run it during the talk.
- After changing `app/`, run `./scripts/build.sh`. The image tag does not change, so pods keep the old code until they restart.
- The whole node stayed between 1.33 and 1.46 GiB of the 3 GiB cap during the recorded KEDA runs.
