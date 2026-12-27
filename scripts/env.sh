#!/usr/bin/env bash
# Shared environment for every POC script. Source this file; do not execute it.
# Repository root is resolved from this script's location so sourcing works from any directory.

_ENV_SH_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
_REPO_ROOT="$(cd "${_ENV_SH_DIR}/.." && pwd)"

export KUBECONFIG="${_REPO_ROOT}/.kube/config"
export CLUSTER=keda-lab
export NS=keda-lab
export APP_IMAGE=keda-lab-app:1.0.0

unset _ENV_SH_DIR _REPO_ROOT
