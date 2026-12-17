#!/usr/bin/env bash
# (Re)create the pg_replicant extension on A and B, publish its tables on A, subscribe on B,
# and load the guest programs (prog_id 1 interp, 2 compress, 3 churn, 4 accum). Wipes state.
set -euo pipefail
source "$(dirname "$0")/env.sh"
W=$(cygpath -m "$ROOT/guests/target/wasm32-unknown-unknown/release")

# a synchronous standby left over from an aborted crash test would block every commit on A
psql -X -q -p $PORT_A -d postgres -c "alter system reset synchronous_standby_names" -c "select pg_reload_conf()" >/dev/null
qb "drop subscription if exists sub_rep" >/dev/null 2>&1 || true
psql -X -q -p $PORT_B -d postgres -c "drop database if exists child with (force)" >/dev/null 2>&1 || true
qa "drop publication if exists pub_rep; drop publication if exists pub_fork"
qa "select pg_drop_replication_slot(slot_name) from pg_replication_slots where not active" >/dev/null
for n in A B; do
  p=$(node_port $n)
  psql -X -q -At -v ON_ERROR_STOP=1 -p $p -d $DB \
    -c "alter system set pg_replicant.node_name = '$n'" \
    -c "alter system set pg_replicant.lease_ms = 5000" \
    -c "select pg_reload_conf()" \
    -c "set client_min_messages = warning" \
    -c "drop extension if exists pg_replicant cascade" \
    -c "drop schema if exists replicant cascade" \
    -c "drop schema public cascade" -c "create schema public" \
    -c "create extension pg_replicant" >/dev/null
done

qa "create publication pub_rep for table replicant.program, replicant.proc, replicant.page,
      replicant.output, replicant.input, replicant.syscall"

# lag probe on B: when each replicated proc write became visible versus when A wrote it
qb "create table public.lag_log (pid int, quantum bigint, src_ts timestamptz, applied_ts timestamptz);
    create function public.lag_probe() returns trigger language plpgsql as \$\$
    begin
      insert into public.lag_log values (new.pid, new.quantum, new.ts, clock_timestamp());
      return new;
    end \$\$;
    create trigger lag_probe after insert or update on replicant.proc
      for each row execute function public.lag_probe();
    alter table replicant.proc enable always trigger lag_probe;"

qb "create subscription sub_rep connection 'host=localhost port=$PORT_A dbname=$DB user=postgres'
    publication pub_rep with (streaming = parallel)" 2>/dev/null
for _ in $(seq 1 600); do
  [ "$(qb "select count(*) from pg_subscription_rel where srsubstate <> 'r'")" = 0 ] && break
  sleep 0.1
done

for g in interp compress churn accum; do
  qa "select replicant.load_program('$g', pg_read_binary_file('$W/$g.wasm'))" >/dev/null
done
for _ in $(seq 1 100); do [ "$(qb "select count(*) from replicant.program")" = 4 ] && break; sleep 0.1; done
echo "pg_replicant ready on A:$PORT_A -> B:$PORT_B"
