#!/bin/sh
# Compose runs this on fresh volumes. It can also be rerun on existing dev volumes.
set -eu
core="user friend message_store conversation space recommendation calendar assistant config_center"
case "${QS_MYSQL_DOMAIN:-all}" in
  all) domains="$core group receipt" ;;
  core) domains="$core" ;;
  group|receipt) domains="$QS_MYSQL_DOMAIN" ;;
  *) echo "unknown QS_MYSQL_DOMAIN" >&2; exit 1 ;;
esac
for domain in $domains; do
 password="local-${domain}-only"
 if [ "${QS_MYSQL_PRIVATE_INIT:-0}" = 1 ]; then
  # The standalone stack supplies a separate random hex value for every schema.
  password=$(printenv "VM_DB_$(printf %s "$domain" | tr '[:lower:]' '[:upper:]')")
  case "$password" in ''|*[!0-9a-f]*) exit 1 ;; esac
  [ "${#password}" -eq 64 ] || exit 1
 fi
 MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot <<SQL
CREATE DATABASE IF NOT EXISTS qs_${domain} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;
CREATE USER IF NOT EXISTS 'qs_${domain}'@'%' IDENTIFIED BY '${password}';
GRANT SELECT,INSERT,UPDATE,DELETE,CREATE ON qs_${domain}.* TO 'qs_${domain}'@'%';
SQL
done
