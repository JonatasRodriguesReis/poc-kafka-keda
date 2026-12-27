#!/usr/bin/env bash
# Delete the keda-lab Kind cluster. Sources env.sh so KUBECONFIG stays isolated.
set -euo pipefail

if [ -n "${BASH_VERSION:-}" ]; then
  _DOWN_SH_PATH="${BASH_SOURCE[0]}"
else
  _DOWN_SH_PATH="$0"
fi
_SCRIPT_DIR="$(cd "$(dirname "${_DOWN_SH_PATH}")" && pwd)"
# shellcheck source=env.sh
source "${_SCRIPT_DIR}/env.sh"

kind delete cluster --name "${CLUSTER}"
