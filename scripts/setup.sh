#!/usr/bin/env bash
# Create and start two local Postgres 17 clusters, A (5433) and B (5434), under ./data.
# Re-running wipes them.
set -euo pipefail
source "$(dirname "$0")/env.sh"
cd "$ROOT"
WROOT=$(cygpath -m "$ROOT")   # C:/projects/... form, safe inside postgresql.conf
mkdir -p logs

for n in A B; do
  port=$([ $n = A ] && echo $PORT_A || echo $PORT_B)
  pg_ctl -D "data/$n" stop -m fast >/dev/null 2>&1 || true
  rm -rf "data/$n" "data/archive_$n"
  initdb -D "data/$n" -U postgres -A trust -E UTF8 --no-locale >/dev/null
  cat >> "data/$n/postgresql.conf" <<EOF

# --- pg_replicant ---
port = $port
listen_addresses = 'localhost'
wal_level = logical
max_wal_senders = 10
max_replication_slots = 10
max_logical_replication_workers = 8
max_worker_processes = 32
shared_buffers = 512MB
max_wal_size = 8GB
checkpoint_timeout = 30min
wal_compression = off
logging_collector = off
log_min_messages = warning
# needed for the PITR rollback demo
archive_mode = on
archive_library = 'basic_archive'
basic_archive.archive_directory = '$WROOT/data/archive_$n'
EOF
  mkdir -p "data/archive_$n"
  start_node $n
  psql -X -q -p "$port" -d postgres -c "create database $DB"
  echo "started $n on port $port"
done
