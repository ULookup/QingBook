#!/usr/bin/env bash
# The drill deletes records and rebalances the real writer group. Always
# provide a fresh broker on a private Docker network, never a caller's broker.
set -euo pipefail
cd "$(dirname "$0")/.."
project=qs-write-test-$(od -An -N8 -tx1 /dev/urandom | tr -d ' \n')
[[ $project =~ ^qs-write-test-[0-9a-f]{16}$ ]]
prefix=${QS_WRITE_TEST_PREFIX:-10.204.179}
[[ $prefix =~ ^10\.[0-9]{1,3}\.[0-9]{1,3}$ ]]
export QS_SUBNET="$prefix.0/24"
for kind in network volume; do
  [[ -z "$(docker "$kind" ls -q --filter "label=com.docker.compose.project=$project")" ]]
done
[[ -z "$(docker ps -aq --filter "label=com.docker.compose.project=$project")" ]]
# The Linux Go test connects via the bridge. Kafka metadata must advertise
# the same IP as the bootstrap address. No host port is opened.
queue_stack() {
  docker compose -p "$project" -f compose.yaml -f - "$@" <<YAML
services:
  kafka:
    networks:
      default: {ipv4_address: "$prefix.2"}
    environment:
      KAFKA_ADVERTISED_LISTENERS: "PLAINTEXT://$prefix.2:9092"
networks:
  default: {internal: true}
YAML
}
trap 'queue_stack down --volumes --timeout 40' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
queue_stack up -d --wait --wait-timeout 150 kafka
QS_TEST_WRITE_BROKER="$prefix.2:9092" go test -race -tags=drill -count=1 \
  -timeout=2m -v -run '^TestKafkaWriteDelivery$' ./internal/writequeue
