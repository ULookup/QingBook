#!/usr/bin/env bash
# Isolated development stack. Use a persistent key for the lifetime of its topics.
set -euo pipefail
cd "$(dirname "$0")/.."
export COMPOSE_PROJECT_NAME=${QS_ASYNC_PROJECT:-qingbook-async}
[[ $COMPOSE_PROJECT_NAME =~ ^[a-z0-9][a-z0-9_-]*$ && $COMPOSE_PROJECT_NAME != qingbook ]] ||
  { echo 'Use a separate, valid QS_ASYNC_PROJECT for the sharded development stack.' >&2; exit 2; }
export QS_SUBNET=${QS_SUBNET:-10.204.52.0/24}
export QS_OTLP_ENDPOINT=${QS_OTLP_ENDPOINT:-http://otel:4318/v1/traces}
export QS_TRACE_SAMPLE=${QS_TRACE_SAMPLE:-1}
export COMPOSE_FILE="$PWD/compose.yaml"
unset COMPOSE_PROFILES
if [[ ${QS_ASYNC_REPLICAS:-0} == 1 ]]; then
  export COMPOSE_PROFILES=replicas
  COMPOSE_FILE+=":$PWD/compose.replicas.yaml"
fi
for overlay in async storage storage-async observe async-observe; do
  COMPOSE_FILE+=":$PWD/compose.$overlay.yaml"
done
if [[ ${QS_ASYNC_REPLICAS:-0} == 1 ]]; then
  COMPOSE_FILE+=":$PWD/compose.replicas-observe.yaml"
fi
if [[ ${QS_ASYNC_ISOLATED:-0} == 1 ]]; then
  COMPOSE_FILE+=":$PWD/compose.isolated.yaml"
fi
writers=${QS_ASYNC_WRITERS:-1}
[[ $writers =~ ^[1-8]$ ]] || { echo 'QS_ASYNC_WRITERS must be between 1 and 8.' >&2; exit 2; }

action=${1:-config}
if [[ $action == up ]]; then
  # Do not silently switch readers or relays to an empty database when a
  # caller forgets the layout used for the original project.
  layout=$(docker volume ls --filter "label=com.docker.compose.project=$COMPOSE_PROJECT_NAME" \
    --format '{{.Label "com.docker.compose.volume"}}')
  if grep -Fxq qs-mysql <<<"$layout"; then
    isolated=0
    if grep -Eq '^qs-(group|receipt)$' <<<"$layout"; then isolated=1; fi
    if [[ ${QS_ASYNC_ISOLATED:-0} != "$isolated" ]]; then
      echo "Existing database volumes require QS_ASYNC_ISOLATED=$isolated. Use a fresh project for another layout." >&2
      exit 1
    fi
  fi
fi
if [[ -z ${QS_WRITE_KEYS:-} ]]; then
  key_file=.data/"$COMPOSE_PROJECT_NAME".keys
  if [[ $action == config || $action == down ]]; then
    # Compose validates required interpolations even on down. Never start
    # a service or run a restart drill with this placeholder.
    QS_WRITE_KEYS=unused
  elif [[ ! -f $key_file && $action == up ]]; then
    volumes=$(docker volume ls --filter "label=com.docker.compose.project=$COMPOSE_PROJECT_NAME" -q)
    if [[ -n $volumes ]]; then
      echo "Existing volumes found. Restore $key_file or supply the original QS_WRITE_KEYS." >&2
      exit 1
    fi
    umask 077
    mkdir -p .data
    temp=$(mktemp "$key_file.XXXXXXXX")
    trap 'rm -- "$temp"' EXIT
    secret=$(openssl rand -hex 32)
    printf 'local:%s\n' "$secret" >"$temp"
    ln "$temp" "$key_file"
  fi
  if [[ -z ${QS_WRITE_KEYS:-} ]]; then
    [[ -s $key_file ]] || { echo "Missing $key_file or QS_WRITE_KEYS" >&2; exit 1; }
    QS_WRITE_KEYS=$(<"$key_file")
  fi
  export QS_WRITE_KEYS
fi
export QS_TEST_HTTP=http://127.0.0.1:18080 QS_TEST_HTTP2=http://127.0.0.1:18081 QS_TEST_ASYNC=1
metrics_for() {
  local ids
  local -a containers
  ids=$(docker compose ps -q "$1")
  [[ -n $ids ]] || { echo "No running $1" >&2; return 1; }
  # These isolated development containers have one private bridge address.
  mapfile -t containers <<<"$ids"
  docker inspect -f '{{range .NetworkSettings.Networks}}http://{{.IPAddress}}:9090/metrics{{end}}' "${containers[@]}" | paste -sd, -
}
performance_test() {
  go test -tags=load -timeout=45m -count=1 -run "^TestPerformance${1}$" -v ./tests
}
case "$action" in
  config) docker compose config -q ;;
  up) docker compose up -d --scale "message-writer=$writers" --wait --wait-timeout 300 ;;
  down) docker compose down --timeout 50 ;;
  test) go test -count=1 -v ./tests ;;
  trace) go test -tags=observe -timeout=5m -count=1 -run '^TestObserve' -v ./tests ;;
  load) go test -tags=load -timeout=15m -count=1 -run '^TestAsyncLoad' -v ./tests ;;
  rate)
    QS_RATE_WRITER_METRICS=${QS_RATE_WRITER_METRICS-$(metrics_for message-writer)}
    export QS_RATE_WRITER_METRICS
    performance_test Rate ;;
  overview)
    QS_OVERVIEW_METRICS=${QS_OVERVIEW_METRICS-$(metrics_for conversation),$(metrics_for receipt)}
    export QS_OVERVIEW_METRICS
    performance_test Overview ;;
  burst)
    QS_BURST_METRICS=${QS_BURST_METRICS-$(metrics_for gateway),$(metrics_for gateway2)}
    QS_BURST_PUSH_METRICS=${QS_BURST_PUSH_METRICS-$(metrics_for push)}
    export QS_BURST_METRICS QS_BURST_PUSH_METRICS
    performance_test Burst ;;
  drill) QS_TEST_WRITE_DRILL=1 go test -tags=drill -timeout=8m -count=1 -run '^TestAsync.*Outage$' -v ./tests ;;
  *) echo 'Usage: async-stack.sh {config|up|down|test|trace|load|rate|overview|burst|drill}' >&2; exit 2 ;;
esac
