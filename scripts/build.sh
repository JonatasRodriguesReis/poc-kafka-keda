#!/usr/bin/env bash
# Build the app image, load it into the Kind node, and restart the Deployments that use it.
set -euo pipefail

_SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=env.sh
source "${_SCRIPT_DIR}/env.sh"

# --provenance=false: kind load cannot import the attestation manifest.
# --load: a docker-container buildx builder otherwise leaves the image in its own cache.
docker build --provenance=false --load -t "${APP_IMAGE}" "${_SCRIPT_DIR}/../app"
kind load docker-image "${APP_IMAGE}" --name "${CLUSTER}"

# The tag does not change between builds, so running pods keep the old image until restarted.
for app in slow-api orders-consumer; do
  if [ -n "$(kubectl -n "${NS}" get deployment "${app}" --ignore-not-found -o name)" ]; then
    kubectl -n "${NS}" rollout restart "deployment/${app}"
  fi
done
