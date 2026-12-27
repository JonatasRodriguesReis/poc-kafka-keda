#!/usr/bin/env bash
# Start the producer Job and return while it runs. Usage: load.sh [rate] [seconds]
set -euo pipefail

_SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=env.sh
source "${_SCRIPT_DIR}/env.sh"

rate="${1:-8}"
duration="${2:-120}"
for value in "${rate}" "${duration}"; do
  if ! [[ "${value}" =~ ^[1-9][0-9]*$ ]]; then
    echo "usage: load.sh [rate] [seconds]; both must be positive integers, got '${value}'" >&2
    exit 2
  fi
done

kubectl -n "${NS}" delete job orders-producer --ignore-not-found
sed -e "s/__RATE__/${rate}/" -e "s/__DURATION__/${duration}/" \
  "${_SCRIPT_DIR}/../k8s/producer-job.yaml" | kubectl apply -f -
echo "Sending $((rate * duration)) messages: ${rate} msg/s for ${duration} s."
