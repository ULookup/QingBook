#!/usr/bin/env bash
# Each hosted Linux job has its own daemon. Use a fresh project and credentials
# even there, and never attach the fault drills to an existing stack.
set -euo pipefail
cd "$(dirname "$0")/../.."
suite=${1:?supply a topology}
project="qb-ci-$(openssl rand -hex 10)"
export COMPOSE_PROJECT_NAME="$project" QS_ASYNC_PROJECT="$project"
QS_WRITE_KEYS="ci:$(openssl rand -hex 32)"
export QS_WRITE_KEYS
unset COMPOSE_FILE COMPOSE_PROFILES QS_ASYNC_REPLICAS QS_ASYNC_ISOLATED QS_ASYNC_WRITERS
compose=(docker compose -p "$project" -f compose.yaml)
case "$suite" in
  sync|drill|full-group) ;;
  replicas) compose+=(-f compose.replicas.yaml) ;;
  async|async-drill|trace|performance)
    for overlay in async storage storage-async observe async-observe; do
      compose+=(-f "compose.$overlay.yaml")
    done
    ;;
  *) exit 2 ;;
esac
cleanup() {
  local rc=$?
  if ((rc != 0)); then
    docker ps -a --filter "label=com.docker.compose.project=$project" \
      --format '{{.Names}} {{.Status}}' | tee "$CI_REPORTS/containers.txt"
  fi
  "${compose[@]}" down --volumes --remove-orphans --timeout 30
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

run_tests() {
  GOFLAGS=-json make "$2" | python3 scripts/ci/results.py "$1"
}

# Thousands of distinct clients register from one loopback address. Only
# change the fixture signup quota and open file limit for the load jobs.
if [[ $suite == performance || $suite == full-group ]]; then
  export QS_REGISTER_LIMIT=3000
  if [[ $(ulimit -Sn) != unlimited ]] && (( $(ulimit -Sn) < 8192 )); then ulimit -Sn 8192; fi
fi

case "$suite" in
  sync) make stack; run_tests sync integration ;;
  replicas) run_tests sync replicas ;;
  async) make async-stack; run_tests async async-test ;;
  drill) make stack; run_tests drill drill ;;
  async-drill) make async-stack; run_tests async-drill async-drill ;;
  trace)
    QS_TRACE_SAMPLE=1 make async-stack
    curl -fsS --retry 20 --retry-delay 3 --retry-all-errors http://127.0.0.1:13000/api/health >/dev/null
    run_tests trace async-trace
    ;;
  performance)
    QS_TRACE_SAMPLE=0.05 make async-stack
    run_tests perf-rate async-rate
    run_tests perf-overview async-overview
    run_tests perf-burst async-burst
    ;;
  full-group) make stack; run_tests perf-fanout full-group ;;
esac
