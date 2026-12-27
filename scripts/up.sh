#!/usr/bin/env bash
# Create or reuse the keda-lab Kind cluster, apply the 3 GiB memory cap,
# then apply the namespace and metrics-server. Safe to re-run.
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

mkdir -p "$(dirname "${KUBECONFIG}")"

cluster_exists() {
  kind get clusters 2>/dev/null | grep -qx "${CLUSTER}"
}

if cluster_exists; then
  echo "Cluster ${CLUSTER} already exists; reusing it."
  kind export kubeconfig --name "${CLUSTER}" --kubeconfig "${KUBECONFIG}"
else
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

unset _UP_SH_PATH _SCRIPT_DIR _REPO_ROOT
