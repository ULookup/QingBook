#!/usr/bin/env bash
# Exercise the real storage engines on private random loopback ports. No
# caller-supplied Redis URL, DSN, network or volume is used by these tests.
set -euo pipefail
cd "$(dirname "$0")/.."
password=$(openssl rand -hex 24)
case "${1:-}" in
  redis)
    port=6379
    image=(redis:7.2.5 redis-server --requirepass "$password" --maxmemory 128mb
      --maxmemory-policy noeviction --appendonly yes --appendfsync always --save "")
    ;;
  mysql)
    port=3306
    image=(-e MYSQL_DATABASE=bench -e MYSQL_USER=bench -e "MYSQL_PASSWORD=$password"
      -e MYSQL_RANDOM_ROOT_PASSWORD=1 -e MYSQL_INITDB_SKIP_TZINFO=1
      mysql:8.0.44 --innodb-buffer-pool-size=64M --performance-schema=OFF)
    ;;
  *) echo 'Usage: test-storage.sh redis|mysql' >&2; exit 2 ;;
esac
id=$(docker run --rm -d --publish "127.0.0.1::$port" "${image[@]}")
[[ $id =~ ^[0-9a-f]{64}$ ]]
trap 'docker rm --force --volumes "$id" >/dev/null 2>&1 || true' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
address=$(docker port "$id" "$port/tcp")
[[ $address =~ ^127\.0\.0\.1:[0-9]+$ ]]
ready() {
  if [[ $port == 6379 ]]; then
    docker exec -e "REDISCLI_AUTH=$password" "$id" redis-cli ping | grep -qx PONG
  else
    docker exec -e "MYSQL_PWD=$password" "$id" mysql -ubench -h127.0.0.1 -Nse 'SELECT 1' bench
  fi
}
for attempt in {1..90}; do
  if ready >/dev/null 2>&1; then break; fi
  if (( attempt == 90 )); then echo "Storage did not become ready" >&2; exit 1; fi
  sleep 1
done
if [[ $port == 6379 ]]; then
  QS_TEST_AUTH_REDIS_ADDR="$address" QS_TEST_AUTH_REDIS_PASSWORD="$password" \
    go test -race -count=1 -timeout=2m -v ./internal/services/auth
else
  GOMAXPROCS=2 QS_TEST_SUMMARY_MYSQL_DSN="bench:$password@tcp($address)/bench" \
    go test -count=1 -timeout=5m -v -run '^TestMySQL(BatchSummary|ConcurrentFirstAppend)$' ./internal/services/message-store
fi
