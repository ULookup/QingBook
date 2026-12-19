#!/bin/sh
# Observe only. Never restart a deliberately stopped replication channel.
set -eu
case "$MS_ROLE" in
primary)
    uuid=$(MYSQL_PWD="local-ms${MS_SHARD}-only" mysql -h127.0.0.1 -uqs_message_store "qs_message_store_${MS_SHARD}" \
        -Nse 'SELECT @@server_uuid WHERE NOT @@global.read_only AND NOT @@global.super_read_only AND @@global.gtid_mode="ON"')
    [ -n "$uuid" ] && [ "$uuid" = "$(cat /var/lib/mysql-files/source.uuid)" ]
    ;;
replica)
    export MYSQL_PWD="local-monitor${MS_SHARD}-only"
    record=$(mysql -h127.0.0.1 -uqs_monitor -Nse 'SELECT @@global.read_only AND @@global.super_read_only AND @@global.gtid_mode="ON"')
    [ "$record" = 1 ]
    status=$(mysql -h127.0.0.1 -uqs_monitor -e 'SHOW REPLICA STATUS\G')
    for field in "Source_UUID: $(cat /bootstrap/source.uuid)" "Replica_IO_Running: Yes" "Replica_SQL_Running: Yes" "Auto_Position: 1"; do
        printf '%s\n' "$status" | grep -Fq "$field"
    done
    ;;
*) exit 1 ;;
esac
