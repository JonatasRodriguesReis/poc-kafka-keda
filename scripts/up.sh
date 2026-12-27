#!/usr/bin/env bash
# Create or reuse the keda-lab Kind cluster, apply the 3 GiB memory cap,
# then apply the namespace, metrics-server, KEDA, app image, Kafka, slow-api, topic and consumer. Safe to re-run.
set -euo pipefail

if [ -n "${BASH_VERSION:-}" ]; then
  _UP_SH_PATH="${BASH_SOURCE[0]}"
else
  _UP_SH_PATH="$0"
fi
_SCRIPT_DIR="$(cd "$(dirname "${_UP_SH_PATH}")" && pwd)"
# shellcheck source=env.sh
source "${_SCRIPT_DIR}/env.sh"
_REPO_ROOT="$(cd "${_SCRIPT_DIR}/.." && pwd)"

# Kind create needs more inotify instances than the Linux default of 128.
# Another Kind cluster such as cicd-lab can exhaust 128; the resulting
# kubelet/CRI error does not name inotify. This script does not change the host.
INOTIFY_MAX_USER_INSTANCES_MIN=512

read_inotify_max_user_instances() {
  sysctl -n fs.inotify.max_user_instances
}

# Optional first argument: a value to check instead of the live sysctl.
# Used so the failure path can be demonstrated without changing the host.
# Returns 1 when the value is below 512.
require_inotify_instances_for_create() {
  local current
  if [ "$#" -ge 1 ]; then
    current="$1"
  else
    current="$(read_inotify_max_user_instances)"
  fi
  if [ "${current}" -lt "${INOTIFY_MAX_USER_INSTANCES_MIN}" ]; then
    echo "fs.inotify.max_user_instances is ${current}; Kind cluster create requires at least ${INOTIFY_MAX_USER_INSTANCES_MIN}. Another Kind cluster such as cicd-lab can exhaust the default 128." >&2
    return 1
  fi
}

warn_if_inotify_instances_low() {
  local current
  current="$(read_inotify_max_user_instances)"
  if [ "${current}" -lt "${INOTIFY_MAX_USER_INSTANCES_MIN}" ]; then
    echo "Warning: fs.inotify.max_user_instances is ${current}; a later Kind create would require at least ${INOTIFY_MAX_USER_INSTANCES_MIN}. Another Kind cluster such as cicd-lab can exhaust the default 128." >&2
  fi
}

cluster_exists() {
  kind get clusters 2>/dev/null | grep -qx "${CLUSTER}"
}

up_main() {
  mkdir -p "$(dirname "${KUBECONFIG}")"

  if cluster_exists; then
    echo "Cluster ${CLUSTER} already exists; reusing it."
    warn_if_inotify_instances_low
    kind export kubeconfig --name "${CLUSTER}" --kubeconfig "${KUBECONFIG}"
  else
    require_inotify_instances_for_create
    kind create cluster \
      --name "${CLUSTER}" \
      --config "${_REPO_ROOT}/k8s/kind-config.yaml" \
      --kubeconfig "${KUBECONFIG}"
  fi

  docker update --memory 3g --memory-swap 3g "${CLUSTER}-control-plane"

  kubectl wait --for=condition=Ready node --all --timeout=180s
  kubectl apply -f "${_REPO_ROOT}/k8s/namespace.yaml"
  kubectl apply -k "${_REPO_ROOT}/k8s/metrics-server"
  kubectl -n kube-system rollout status deployment/metrics-server --timeout=180s
  kubectl wait --for=condition=Available apiservice/v1beta1.metrics.k8s.io --timeout=180s

  # Installs KEDA only; scripts/mode.sh applies the autoscalers.
  helm upgrade --install keda keda --repo https://kedacore.github.io/charts \
    --version 2.21.2 --namespace keda --create-namespace \
    -f "${_REPO_ROOT}/k8s/keda/values.yaml" --wait --timeout 5m

  # The image must be in the node before slow-api starts, and slow-api hosts the topic command.
  "${_SCRIPT_DIR}/build.sh"
  kubectl apply -f "${_REPO_ROOT}/k8s/kafka.yaml"
  kubectl -n "${NS}" rollout status deployment/kafka --timeout=180s
  kubectl apply -f "${_REPO_ROOT}/k8s/slow-api.yaml"
  kubectl -n "${NS}" rollout status deployment/slow-api --timeout=120s
  kubectl -n "${NS}" exec deploy/slow-api -- node src/create-topic.mjs
  kubectl apply -f "${_REPO_ROOT}/k8s/consumer.yaml"
  kubectl -n "${NS}" rollout status deployment/orders-consumer --timeout=120s

  # The consumer is back in io mode, but an autoscaler from an earlier run is still active.
  echo "Lab is up. Run ./scripts/mode.sh before the next load."

  unset _UP_SH_PATH _SCRIPT_DIR _REPO_ROOT
}

# When sourced, define the helpers only so the inotify check can be called
# with a fake value. When executed, create or reuse the cluster.
if [ -n "${BASH_VERSION:-}" ] && [ "${BASH_SOURCE[0]}" != "$0" ]; then
  :
else
  up_main
fi
