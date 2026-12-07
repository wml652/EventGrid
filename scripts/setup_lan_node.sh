#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat <<USAGE
Usage: sudo $0 <role> --subnet <cidr> [--password <pw>] [--primary-host <ip>] [--port <port>]

Roles: coordinator | shard_intl | shard_apac_mena | read_replica | single_node_baseline
Example: sudo $0 shard_intl --subnet 192.168.1.0/24
         sudo $0 read_replica --subnet 192.168.1.0/24 --primary-host 192.168.1.23
USAGE
  exit 1
}

[ $# -ge 1 ] || usage
ROLE="$1"; shift
SUBNET=""
PASSWORD="eventgrid"
PRIMARY_HOST=""
PORT="5432"
DB_NAME="eventgrid"
SLOT="replica_slot"

while [ $# -gt 0 ]; do
  case "$1" in
    --subnet) SUBNET="$2"; shift 2 ;;
    --password) PASSWORD="$2"; shift 2 ;;
    --primary-host) PRIMARY_HOST="$2"; shift 2 ;;
    --port) PORT="$2"; shift 2 ;;
    *) usage ;;
  esac
done

case "$ROLE" in
  coordinator|shard_intl|shard_apac_mena|read_replica|single_node_baseline) ;;
  *) usage ;;
esac
[ -n "$SUBNET" ] || usage
if [ "$ROLE" = "read_replica" ] && [ -z "$PRIMARY_HOST" ]; then
  echo "read_replica requires --primary-host (the shard_apac_mena laptop IP)"
  exit 1
fi

if ! command -v pg_lsclusters >/dev/null 2>&1; then
  apt-get update
  apt-get install -y postgresql-16 postgresql-contrib-16
fi

PG_VERSION="$(pg_lsclusters --no-header | awk 'NR==1 {print $1}')"
PG_CLUSTER="$(pg_lsclusters --no-header | awk 'NR==1 {print $2}')"
CONF_DIR="/etc/postgresql/${PG_VERSION}/${PG_CLUSTER}"
DATA_DIR="$(pg_lsclusters --no-header | awk 'NR==1 {print $6}')"
BIN_DIR="/usr/lib/postgresql/${PG_VERSION}/bin"

case "$ROLE" in
  coordinator) WAL_LEVEL="logical"; EXTRA="enable_partitionwise_join = on
enable_partitionwise_aggregate = on" ;;
  shard_intl|shard_apac_mena) WAL_LEVEL="logical"; EXTRA="wal_keep_size = 256MB" ;;
  read_replica) WAL_LEVEL="logical"; EXTRA="hot_standby_feedback = on" ;;
  single_node_baseline) WAL_LEVEL="replica"; EXTRA="" ;;
esac

mkdir -p "${CONF_DIR}/conf.d"
cat > "${CONF_DIR}/conf.d/eventgrid.conf" <<CONF
listen_addresses = '*'
port = ${PORT}
max_connections = 200
wal_level = ${WAL_LEVEL}
max_wal_senders = 10
max_replication_slots = 10
max_prepared_transactions = 64
hot_standby = on
${EXTRA}
CONF

HBA="${CONF_DIR}/pg_hba.conf"
grep -q "eventgrid-lan" "$HBA" || cat >> "$HBA" <<HBA_LINES
host all all ${SUBNET} scram-sha-256 # eventgrid-lan
host replication all ${SUBNET} scram-sha-256 # eventgrid-lan
HBA_LINES

if [ "$ROLE" = "read_replica" ]; then
  systemctl stop "postgresql@${PG_VERSION}-${PG_CLUSTER}"
  rm -rf "${DATA_DIR:?}"/*
  sudo -u postgres env PGPASSWORD="$PASSWORD" "${BIN_DIR}/pg_basebackup" \
    -h "$PRIMARY_HOST" -p "$PORT" -U postgres -D "$DATA_DIR" -R -X stream -C -S "$SLOT" -c fast
  systemctl start "postgresql@${PG_VERSION}-${PG_CLUSTER}"
else
  systemctl restart "postgresql@${PG_VERSION}-${PG_CLUSTER}"
  sudo -u postgres psql -p "$PORT" -c "ALTER USER postgres PASSWORD '${PASSWORD}'" >/dev/null
  if ! sudo -u postgres psql -p "$PORT" -tAc "SELECT 1 FROM pg_database WHERE datname='${DB_NAME}'" | grep -q 1; then
    sudo -u postgres createdb -p "$PORT" "$DB_NAME"
  fi
fi

if command -v ufw >/dev/null 2>&1; then
  ufw allow from "$SUBNET" to any port "$PORT" proto tcp >/dev/null || true
fi

IP_ADDR="$(hostname -I 2>/dev/null | awk '{print $1}')"
echo "EventGrid ${ROLE} ready on ${IP_ADDR:-<this-host>}:${PORT} (PostgreSQL ${PG_VERSION})"
echo "On the coordinator laptop export: EVENTGRID_$(echo "$ROLE" | tr '[:lower:]' '[:upper:]')_HOST=${IP_ADDR} and _INTERNAL_HOST=${IP_ADDR}"
