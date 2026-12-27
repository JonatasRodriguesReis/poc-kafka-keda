#!/usr/bin/env bash
# Shared environment for every POC script. Source this file; do not execute it.
# Repository root is resolved from this script's location so sourcing works from any directory.
# bash exposes the sourced path in BASH_SOURCE; zsh sets $0 to the sourced file.

if [ -n "${BASH_VERSION:-}" ]; then
  _ENV_SH_PATH="${BASH_SOURCE[0]}"
else
  _ENV_SH_PATH="$0"
fi

_ENV_SH_DIR="$(cd "$(dirname "${_ENV_SH_PATH}")" && pwd)"
_REPO_ROOT="$(cd "${_ENV_SH_DIR}/.." && pwd)"

export KUBECONFIG="${_REPO_ROOT}/.kube/config"
export CLUSTER=keda-lab
export NS=keda-lab
export APP_IMAGE=keda-lab-app:1.0.0
# A separate Helm config: the POC neither depends on nor changes the user's own repositories.
export HELM_REPOSITORY_CONFIG="${_REPO_ROOT}/.kube/helm/repositories.yaml"
export HELM_REPOSITORY_CACHE="${_REPO_ROOT}/.kube/helm/cache"

unset _ENV_SH_PATH _ENV_SH_DIR _REPO_ROOT
