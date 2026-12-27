#!/usr/bin/env bash
# Print total lag, lag per partition, and the pod that owns each partition. Usage: lag.sh [--json]
set -euo pipefail

_SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=env.sh
source "${_SCRIPT_DIR}/env.sh"

kubectl -n "${NS}" exec deploy/slow-api -- node src/lag.mjs "$@"
