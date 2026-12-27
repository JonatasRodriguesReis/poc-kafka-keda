#!/usr/bin/env bash
# Reset the lab to one identical starting state, then enable one autoscaler.
# Usage: mode.sh <none|hpa|hpa-cpu-work|keda>
#   none          no autoscaler, consumer waits on the API
#   hpa           Act 1:  CPU HPA, consumer waits on the API
#   hpa-cpu-work  Act 1b: CPU HPA, consumer burns CPU
#   keda          Act 2:  KEDA,    consumer waits on the API
set -euo pipefail

_SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=env.sh
source "${_SCRIPT_DIR}/env.sh"
K8S_DIR="${_SCRIPT_DIR}/../k8s"

CPU_HPA=orders-consumer-cpu
KEDA_HPA=keda-hpa-orders-consumer

# retry <attempts> <seconds between attempts> <command...>
retry() {
  local attempts="$1" delay="$2" i
  shift 2
  for ((i = 1; i <= attempts; i++)); do
    if "$@"; then return 0; fi
    if ((i < attempts)); then sleep "${delay}"; fi
  done
  return 1
}

# Counts terminating pods too: `kubectl exec deploy/...` can pick one of them. Skips finished pods,
# such as evicted ones, because Kubernetes keeps them after a scale-down.
has_pod_count() {
  local app="$1" expected="$2" pods
  pods="$(kubectl -n "${NS}" get pods -l "app=${app}" -o name \
    --field-selector=status.phase!=Failed,status.phase!=Succeeded)" || return 1
  [ "$(grep -c . <<<"${pods}")" -eq "${expected}" ]
}

wait_for_pod_count() {
  if ! retry 45 2 has_pod_count "$1" "$2"; then
    echo "Timed out waiting for $1 to have $2 pod(s)." >&2
    return 1
  fi
}

remove_autoscalers() {
  kubectl -n "${NS}" delete hpa "${CPU_HPA}" --ignore-not-found
  if [ -n "${keda_crd}" ]; then
    kubectl -n "${NS}" delete scaledobject orders-consumer --ignore-not-found --timeout=60s
    # KEDA owns this HPA; Kubernetes removes it shortly after the ScaledObject.
    kubectl -n "${NS}" wait --for=delete "hpa/${KEDA_HPA}" --timeout=60s
  fi
}

reset_offsets() {
  kubectl -n "${NS}" exec deploy/slow-api -- node src/reset-offsets.mjs
}

hpa_has_metric() {
  local hpa="$1" jsonpath="$2"
  [ -n "$(kubectl -n "${NS}" get hpa "${hpa}" -o "jsonpath=${jsonpath}")" ]
}

# Without a metric the HPA cannot scale, which would make the run a false result.
wait_for_hpa_metric() {
  echo "Waiting for ${1} to read its metric."
  if ! retry 60 3 hpa_has_metric "$1" "$2"; then
    echo "${1} has no metric after 3 minutes; TARGETS is <unknown>." >&2
    kubectl -n "${NS}" describe hpa "$1" >&2
    return 1
  fi
}

mode="${1:-}"
work_mode=io
case "${mode}" in
  none | hpa | keda) ;;
  hpa-cpu-work) work_mode=cpu ;;
  *)
    echo "usage: mode.sh <none|hpa|hpa-cpu-work|keda>" >&2
    exit 2
    ;;
esac

# `kubectl get scaledobject` fails while the CRD is missing, even with --ignore-not-found, so look
# for the CRD. A failed lookup stops the script here instead of looking like "not installed".
keda_crd="$(kubectl get crd scaledobjects.keda.sh --ignore-not-found -o name)"
if [ "${mode}" = keda ] && [ -z "${keda_crd}" ]; then
  echo "KEDA is not installed yet. Run ./scripts/up.sh first." >&2
  exit 1
fi

# Autoscalers go first: they would scale the consumer back up.
remove_autoscalers
# Foreground: also wait for the producer pod, which could still be sending.
kubectl -n "${NS}" delete job orders-producer --ignore-not-found --cascade=foreground

kubectl -n "${NS}" scale deployment/orders-consumer --replicas=0
wait_for_pod_count orders-consumer 0

# Outage checks stop the API and a demo step raises its latency; the next run must inherit neither.
kubectl -n "${NS}" set env deployment/slow-api LATENCY_MS=250
kubectl -n "${NS}" scale deployment/slow-api --replicas=1
kubectl -n "${NS}" rollout status deployment/slow-api --timeout=120s
wait_for_pod_count slow-api 1

# Kafka rejects this while the group has members, and a consumer that was killed instead of
# stopped stays a member until its 15 s session timeout.
if ! retry 10 3 reset_offsets; then
  echo "Could not reset the offsets." >&2
  exit 1
fi

kubectl -n "${NS}" set env deployment/orders-consumer "WORK_MODE=${work_mode}"
kubectl -n "${NS}" scale deployment/orders-consumer --replicas=1
kubectl -n "${NS}" rollout status deployment/orders-consumer --timeout=120s

case "${mode}" in
  hpa | hpa-cpu-work)
    kubectl apply -f "${K8S_DIR}/hpa-cpu.yaml"
    wait_for_hpa_metric "${CPU_HPA}" '{.status.currentMetrics[0].resource.current.averageUtilization}'
    ;;
  keda)
    kubectl apply -f "${K8S_DIR}/keda/scaled-object.yaml"
    kubectl -n "${NS}" wait --for=condition=Ready scaledobject/orders-consumer --timeout=60s
    wait_for_hpa_metric "${KEDA_HPA}" '{.status.currentMetrics[0].external.current.averageValue}'
    ;;
esac

kubectl -n "${NS}" get deployment/orders-consumer
if [ "${mode}" != none ]; then
  kubectl -n "${NS}" get hpa
fi
echo "Mode ${mode} is ready (WORK_MODE=${work_mode}). Start the load with ./scripts/load.sh"
