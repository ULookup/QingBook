#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ -z ${QS_AUTH_REDIS_URL:-} ]]; then
  # A separate Compose project with fresh loopback ports. Keep its volume
  # between invocations just like the other local databases.
  project=${QS_LOCAL_PROJECT:-qingbook-local}
  [[ $project =~ ^[a-z0-9][a-z0-9_-]*$ && $project != qingbook &&
     $project != qingbook-async && $project != "${QS_ASYNC_PROJECT:-}" ]] ||
    { echo 'Use a separate, valid QS_LOCAL_PROJECT for the local Redis services.' >&2; exit 2; }
  local_redis() {
    docker compose -f compose.local.yaml -p "$project" "$@"
  }
  local_redis_address() {
    local address
    address=$(local_redis port "$1" 6379) || return 1
    if [[ ! $address =~ ^127\.0\.0\.1:([1-9][0-9]{0,4})$ ]] || (( BASH_REMATCH[1] > 65535 )); then
      echo "Missing or unexpected loopback address for $1." >&2
      return 1
    fi
    printf '%s\n' "$address"
  }
  local_redis up -d --wait
  auth_addr=$(local_redis_address local-auth-redis)
  export QS_AUTH_REDIS_URL="redis://:local-auth-redis-only@$auth_addr"
  if [[ ! -v QS_REDIS_URL ]]; then
    cache_addr=$(local_redis_address local-redis)
    QS_CACHE_KEY=${QS_CACHE_KEY:-$(openssl rand -hex 32)}
    export QS_REDIS_URL="redis://$cache_addr" QS_CACHE_KEY
  fi
fi
exec go run ./cmd/local
