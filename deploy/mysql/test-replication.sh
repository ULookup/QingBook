#!/usr/bin/env bash
# Linux with access to Docker bridge addresses. All fault injection is confined
# to four dedicated MySQL instances in a fresh project. No app stack is needed.
set -euo pipefail
cd "$(dirname "$0")/../.."
export QS_SUBNET="${QS_REPLICATION_TEST_SUBNET:-10.204.177.0/24}"
project=qs-repl-$(od -An -N8 -tx1 /dev/urandom | tr -d ' \n')
[[ "$project" =~ ^qs-repl-[0-9a-f]{16}$ ]]
stack() { docker compose -p "$project" -f compose.yaml -f compose.storage.yaml "$@"; }
admin_sql() {
    stack exec -T "$1" sh -ec 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot -Nse "$1"' sh "$2"
}
app_sql() {
    stack exec -T "mysql-ms$1" sh -ec 'MYSQL_PWD="local-ms${MS_SHARD}-only" exec mysql -h127.0.0.1 -uqs_message_store "qs_message_store_${MS_SHARD}" -Nse "$1"' sh "$2"
}
ip_of() {
    docker inspect --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$(stack ps -q "$1")"
}
check_monitor() {
    local primary=$1 replica=$2 state=${3:-}
    QS_TEST_MYSQL_PRIMARY_DSN="qs_message_store:local-ms$primary-only@tcp($(ip_of "mysql-ms$primary"):3306)/qs_message_store_$primary" \
    QS_TEST_MYSQL_REPLICA_DSN="qs_monitor:local-monitor$replica-only@tcp(${4:-$(ip_of "mysql-ms$replica-replica")}:3306)/" \
    QS_TEST_MYSQL_REPLICA_STATE="$state" \
      go test -count=1 -v -run '^TestMySQLMonitor$' ./internal/replication
}
check_rows() {
    local i=$1 count=$2 mark target="mysql-ms$1-replica"
    mark=$(app_sql "$i" 'SELECT @@global.gtid_executed')
    [[ "$(admin_sql "$target" "SELECT WAIT_FOR_EXECUTED_GTID_SET('$mark',15)")" == 0 ]]
    [[ "$(admin_sql "$target" "SELECT COUNT(*) FROM qs_message_store_$i.replication_probe")" == "$count" ]]
    check_monitor "$i" "$i"
}
for kind in container network volume; do
    [[ -z "$(docker "$kind" ls -q --filter "label=com.docker.compose.project=$project")" ]]
done
[[ -z "$(docker ps -aq --filter "label=com.docker.compose.project=$project")" ]]
dsns=$(mktemp)
trap 'rm -- "$dsns"; stack down --volumes --timeout 40' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

stack up -d --wait --wait-timeout 180 mysql-ms0-replica mysql-ms1-replica
for i in 0 1; do
    app_sql "$i" 'CREATE TABLE replication_probe (id INT PRIMARY KEY); INSERT INTO replication_probe VALUES (1)'
    check_rows "$i" 1
    if failure=$(admin_sql "mysql-ms$i-replica" "INSERT INTO qs_message_store_$i.replication_probe VALUES (3)" 2>&1); then
        echo "Replica $i accepted a local write" >&2
        exit 1
    fi
    [[ "$failure" == *"ERROR 1290"* ]]
done
check_monitor 0 1 mismatched
admin_sql mysql-ms0-replica 'STOP REPLICA SQL_THREAD'
app_sql 0 'INSERT INTO replication_probe VALUES (2)'
# Wait for the receiver only. The applier must still be behind.
mark=$(app_sql 0 'SELECT @@global.gtid_executed')
for attempt in {1..20}; do
    retrieved=$(stack exec -T mysql-ms0-replica sh -ec 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot -se "SHOW REPLICA STATUS\G"' | awk '/Retrieved_Gtid_Set:/ {print $2}')
    [[ "$(admin_sql mysql-ms0-replica "SELECT GTID_SUBSET('$mark', '$retrieved')")" == 1 ]] && break
    sleep 0.5
done
check_monitor 0 0 paused
check_monitor 1 1
admin_sql mysql-ms0-replica 'START REPLICA SQL_THREAD'
check_rows 0 2
admin_sql mysql-ms0-replica 'STOP REPLICA IO_THREAD'
app_sql 0 'INSERT INTO replication_probe VALUES (3)'
check_monitor 0 0 receiver_paused
admin_sql mysql-ms0-replica 'START REPLICA IO_THREAD'
check_rows 0 3

uuid=$(admin_sql mysql-ms1-replica 'SELECT @@server_uuid')
address=$(ip_of mysql-ms1-replica)
stack stop mysql-ms1-replica
app_sql 1 'INSERT INTO replication_probe VALUES (2)'
check_monitor 1 1 down "$address"
stack up -d --wait --wait-timeout 120 mysql-ms1-replica
[[ "$(admin_sql mysql-ms1-replica 'SELECT @@server_uuid')" == "$uuid" ]]
check_rows 1 2
# Exercise unclean shutdown with unapplied relay data. Recovery must resume
# from durable GTIDs, including writes made while the replica was offline.
admin_sql mysql-ms1-replica 'STOP REPLICA SQL_THREAD'
app_sql 1 'INSERT INTO replication_probe VALUES (3)'
stack kill -s SIGKILL mysql-ms1-replica
app_sql 1 'INSERT INTO replication_probe VALUES (4)'
stack up -d --wait --wait-timeout 120 mysql-ms1-replica
check_rows 1 4
echo "Both shards reproduced all test rows, rejected standby writes and recovered."

# Exercise the offline tool on the same two isolated physical servers.
# Two empty source schemas (two table groups each), then two empty targets
# (four groups each). Verify the activated layout and data on both replicas.
for n in 0 1 2 3; do
    i=$((n % 2))
    schema=qsfixture$n
    admin_sql "mysql-ms$i" "CREATE DATABASE $schema CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;
        GRANT SELECT, INSERT, UPDATE, DELETE, CREATE ON $schema.* TO 'qs_message_store'@'%';"
    printf 'qs_message_store:local-ms%s-only@tcp(%s:3306)/%s\n' "$i" "$(ip_of "mysql-ms$i")" "$schema" >>"$dsns"
done
QS_TEST_RESHARD_DSN_FILE="$dsns" go test -race -count=1 -v -run '^TestMySQLReshard$' ./internal/services/message-store
for i in 0 1; do
    check_rows "$i" "$((3+i))"
    schema=qsfixture$((2+i))
    query="SELECT COUNT(*) FROM $schema.message_store_layout WHERE ready=1 AND db_index=$i AND db_count=2 AND table_count=4;"
    [[ "$(admin_sql "mysql-ms$i-replica" "$query")" == 1 ]]
    query=''
    for table in messages conversation_events send_failures reactions archive_segments timeline_heads; do
        for t in 00 01 02 03; do
            query+="SELECT COUNT(*) FROM $schema.${table}_$t;"
        done
    done
    rows=$(admin_sql "mysql-ms$i" "$query")
    [[ -n "$rows" && "$rows" == "$(admin_sql "mysql-ms$i-replica" "$query")" ]]
done
echo "Verified the resharded tables and ready layout on each replica."
