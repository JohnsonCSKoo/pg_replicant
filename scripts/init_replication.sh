#!/usr/bin/env bash
# (Re)create schema on A and B, publish on A, subscribe on B. Wipes all VM state.
set -euo pipefail
source "$(dirname "$0")/env.sh"

qb "drop subscription if exists sub_os" || true
qa "drop publication if exists pub_os"
qa "drop publication if exists pub_fork_1"
qa "select pg_drop_replication_slot(slot_name) from pg_replication_slots where not active" >/dev/null
for q in qa qb; do
  $q "drop schema public cascade; create schema public;"
done
fa "$ROOT/sql/schema.sql"
fb "$ROOT/sql/schema.sql"
qa "insert into vm_node values ('A')"
qb "insert into vm_node values ('B')"

qa "create publication pub_os for table vm_program, vm_proc, vm_page, vm_output"

# Lag probe on B: the apply worker fires ALWAYS triggers. Records when each replicated
# vm_proc write became visible on B versus when A wrote it (same host, same clock).
qb "create table lag_log (pid int, steps bigint, src_ts timestamptz, applied_ts timestamptz);
    create function lag_probe() returns trigger language plpgsql as \$\$
    begin
      insert into public.lag_log values (new.pid, new.steps, new.ts, clock_timestamp());
      return new;
    end \$\$;
    create trigger lag_probe after insert or update on vm_proc
      for each row execute function lag_probe();
    alter table vm_proc enable always trigger lag_probe;"

qb "create subscription sub_os connection 'host=localhost port=$PORT_A dbname=$DB user=postgres'
    publication pub_os"
echo "replication A:$PORT_A -> B:$PORT_B ready"

# wait for initial table sync to finish so measurements see only streaming replication
for _ in $(seq 1 600); do
  [ "$(qb "select count(*) from pg_subscription_rel where srsubstate <> 'r'")" = 0 ] && break
  sleep 0.1
done
