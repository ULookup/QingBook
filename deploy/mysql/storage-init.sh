#!/bin/sh
# Called once by the stock mysql entrypoint, while the server is socket-only.
# No RESET or in-place change of the source on an existing replica.
set -eu
umask 077
case "$MS_SHARD" in 0|1) ;; *) exit 1 ;; esac
export MYSQL_PWD="$MYSQL_ROOT_PASSWORD"
case "$MS_ROLE" in
primary)
    seed=/var/lib/mysql-files
    if [ -e "$seed/source.uuid" ] || [ -e "$seed/source.password" ]; then
        echo "Existing bootstrap volume on an empty primary. Restore its matching data volume." >&2
        exit 1
    fi
    password=$(openssl rand -hex 16)
    mysql -uroot <<SQL
CREATE DATABASE qs_message_store_${MS_SHARD} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;
CREATE USER 'qs_message_store'@'%' IDENTIFIED BY 'local-ms${MS_SHARD}-only';
GRANT SELECT,INSERT,UPDATE,DELETE,CREATE ON \`qs\_message\_store\_${MS_SHARD}\`.* TO 'qs_message_store'@'%';
SET SESSION sql_log_bin=0;
CREATE USER 'qs_replication'@'%' IDENTIFIED BY '${password}' REQUIRE SSL;
GRANT REPLICATION SLAVE ON *.* TO 'qs_replication'@'%';
SQL
    cp /var/lib/mysql/ca.pem "$seed/source-ca.pem"
    printf '%s\n' "$password" > "$seed/source.password"
    mysql -uroot -Nse 'SELECT @@server_uuid' > "$seed/source.uuid"
    ;;
replica)
    [ -s /bootstrap/source.uuid ] && [ -s /bootstrap/source-ca.pem ] || exit 1
    password=$(cat /bootstrap/source.password)
    case "$password" in ''|*[!0-9a-f]*) exit 1 ;; esac
    [ "${#password}" -eq 32 ]
    mysql -uroot <<SQL
SET SESSION sql_log_bin=0;
CREATE USER 'qs_monitor'@'%' IDENTIFIED BY 'local-monitor${MS_SHARD}-only';
GRANT REPLICATION CLIENT ON *.* TO 'qs_monitor'@'%';
SET PERSIST_ONLY super_read_only=ON;
CHANGE REPLICATION SOURCE TO
    SOURCE_HOST='mysql-ms${MS_SHARD}', SOURCE_PORT=3306,
    SOURCE_USER='qs_replication', SOURCE_PASSWORD='${password}',
    SOURCE_AUTO_POSITION=1, SOURCE_SSL=1, SOURCE_SSL_CA='/bootstrap/source-ca.pem',
    SOURCE_CONNECT_RETRY=2, SOURCE_HEARTBEAT_PERIOD=1;
SQL
    ;;
*) exit 1 ;;
esac
