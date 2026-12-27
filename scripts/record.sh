#!/usr/bin/env bash
# Start the default load and sample lag, replicas and CPU every 5 s.
# Usage: record.sh <label>
# Writes evidence/<label>.csv. Stops when the load has ended, lag is 10 or less
# and one replica remains, or after 420 s.
set -euo pipefail

_SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=env.sh
source "${_SCRIPT_DIR}/env.sh"
_REPO_ROOT="$(cd "${_SCRIPT_DIR}/.." && pwd)"

label="${1:-}"
if ! [[ "${label}" =~ ^[A-Za-z0-9._-]+$ ]]; then
  echo "usage: record.sh <label>; label must be letters, digits, '.', '_' or '-'" >&2
  exit 2
fi

mkdir -p "${_REPO_ROOT}/evidence"
csv="${_REPO_ROOT}/evidence/${label}.csv"
header='elapsed_s,total_lag,committed_total,replicas_ready,replicas_desired,cpu_millicores_avg'
printf '%s\n' "${header}" > "${csv}"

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

lag_json=""
read_lag() {
  local out
  out="$(kubectl -n "${NS}" exec deploy/slow-api -- node src/lag.mjs --json)" || return 1
  lag_json="$(printf '%s\n' "${out}" | tail -1)"
  [[ "${lag_json}" == \{* ]]
}

replicas_ready=0
replicas_desired=0
read_replicas() {
  local ready desired
  ready="$(kubectl -n "${NS}" get deploy/orders-consumer -o jsonpath='{.status.readyReplicas}')" || return 1
  desired="$(kubectl -n "${NS}" get deploy/orders-consumer -o jsonpath='{.spec.replicas}')" || return 1
  replicas_ready="${ready:-0}"
  replicas_desired="${desired:-0}"
}

cpu_millicores_avg=0
read_cpu() {
  local top sum=0 count=0 cpu
  top="$(kubectl -n "${NS}" top pod -l app=orders-consumer --no-headers 2>/dev/null)" || return 1
  [ -n "${top}" ] || return 1
  while read -r _ cpu _; do
    [[ "${cpu}" == *m ]] || return 1
    sum=$((sum + ${cpu%m}))
    count=$((count + 1))
  done <<< "${top}"
  [ "${count}" -gt 0 ] || return 1
  cpu_millicores_avg=$(((sum + count / 2) / count))
}

load_ended() {
  [ "$(kubectl -n "${NS}" get job orders-producer -o jsonpath='{.status.conditions[?(@.type=="Complete")].status}')" = True ]
}

sample() {
  retry 8 1 read_lag
  retry 5 1 read_replicas
  if ! retry 5 1 read_cpu; then
    cpu_millicores_avg=0
  fi
  local total committed
  total="$(printf '%s\n' "${lag_json}" | sed -n 's/.*"total":\([0-9-]*\).*/\1/p')"
  committed="$(printf '%s\n' "${lag_json}" | sed -n 's/.*"committedTotal":\([0-9-]*\).*/\1/p')"
  printf '%s,%s,%s,%s,%s,%s\n' \
    "${elapsed}" "${total}" "${committed}" "${replicas_ready}" "${replicas_desired}" "${cpu_millicores_avg}" \
    | tee -a "${csv}"
}

echo "Recording ${label} to evidence/${label}.csv"
"${_SCRIPT_DIR}/load.sh"

start="${SECONDS}"
next_sample="${start}"
while true; do
  now="${SECONDS}"
  if ((now < next_sample)); then
    sleep $((next_sample - now))
  fi
  elapsed=$((SECONDS - start))
  sample
  total="$(printf '%s\n' "${lag_json}" | sed -n 's/.*"total":\([0-9-]*\).*/\1/p')"
  if ((elapsed >= 420)); then
    echo "Stopped after 420 s."
    break
  fi
  if load_ended && ((total <= 10)) && ((replicas_ready == 1)) && ((replicas_desired == 1)); then
    echo "Drained at ${elapsed} s with one replica."
    break
  fi
  next_sample=$((next_sample + 5))
  # Sampling itself can take longer than 5 s; skip missed slots rather than bunching.
  if ((SECONDS >= next_sample)); then
    next_sample=$((SECONDS + 5))
  fi
done

echo "Wrote ${csv}"
