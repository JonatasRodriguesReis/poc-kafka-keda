# Runbook

Commands only. Details: [README.md](../README.md).

## Setup

```bash
sudo sysctl -w fs.inotify.max_user_instances=512
cd /home/jonatas/Documents/Learning/poc-keda
source scripts/env.sh
kind version
kubectl version --client
helm version
docker info
```

## Bring up

```bash
./scripts/up.sh
source scripts/env.sh
kubectl get nodes
kubectl top node
docker stats --no-stream keda-lab-control-plane
kubectl -n keda get pods
kubectl -n "$NS" get deploy,pods
./scripts/lag.sh
```

## Watch terminals

Terminal 1:

```bash
source scripts/env.sh
kubectl -n "$NS" get hpa -w
```

Terminal 2:

```bash
source scripts/env.sh
kubectl -n "$NS" get pods -w
```

Terminal 3:

```bash
source scripts/env.sh
while true; do ./scripts/lag.sh; echo; sleep 5; done
```

## Warm-up

```bash
./scripts/mode.sh hpa
./scripts/load.sh
./scripts/lag.sh
./scripts/mode.sh hpa
```

## Act 1

```bash
./scripts/mode.sh hpa
source scripts/env.sh
kubectl -n "$NS" get deploy/orders-consumer
kubectl -n "$NS" get hpa
./scripts/lag.sh
./scripts/load.sh
./scripts/lag.sh
kubectl -n "$NS" get hpa
kubectl -n "$NS" top pod -l app=orders-consumer
```

Optional:

```bash
source scripts/env.sh
kubectl -n "$NS" set env deploy/slow-api LATENCY_MS=500
./scripts/lag.sh
kubectl -n "$NS" get hpa
```

## Act 1b

Live:

```bash
./scripts/mode.sh hpa-cpu-work
./scripts/load.sh
./scripts/lag.sh
kubectl -n "$NS" get hpa
```

Recording:

```bash
less evidence/hpa-cpu-work.csv
```

## Act 2

```bash
./scripts/mode.sh keda
source scripts/env.sh
kubectl -n "$NS" get scaledobject
kubectl -n "$NS" get hpa
kubectl -n keda get pods
./scripts/lag.sh
./scripts/load.sh
./scripts/lag.sh
kubectl -n "$NS" get hpa
kubectl -n "$NS" get pods -l app=orders-consumer
```

## Record

```bash
./scripts/mode.sh hpa  && ./scripts/record.sh hpa-demo
./scripts/mode.sh keda && ./scripts/record.sh keda-demo
node app/src/compare.mjs evidence/hpa-demo.csv evidence/keda-demo.csv
```

## Compare committed runs

```bash
node app/src/compare.mjs evidence/hpa-1.csv evidence/keda-1.csv
node app/src/compare.mjs evidence/hpa-2.csv evidence/keda-2.csv
node app/src/compare.mjs evidence/hpa-3.csv evidence/keda-3.csv
```

## Fallback

```bash
less evidence/captures/act1-fallback.typescript
less evidence/captures/act2-fallback.typescript
less evidence/hpa-cpu-work.csv
less evidence/captures/act1-during.txt
less evidence/captures/act2-during.txt
node app/src/compare.mjs evidence/hpa-1.csv evidence/keda-1.csv
```

## Reset

```bash
./scripts/mode.sh none
```

## After app changes

```bash
./scripts/build.sh
```

## Tests

```bash
cd app && npm install && npm test
```

## Tear down

```bash
./scripts/down.sh
```
