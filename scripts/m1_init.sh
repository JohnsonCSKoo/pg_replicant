#!/usr/bin/env bash
# SUBS=N (default 1) splits replication into N publication/subscription pairs with row filters
# on pid % N, so the subscriber applies with N workers in parallel instead of one.
# (Re)create the pg_replicant extension on A and B, publish its tables on A, subscribe on B,
# and load the guest programs (prog_id 1 interp, 2 compress, 3 churn, 4 accum). Wipes state.
set -euo pipefail
source "$(dirname "$0")/env.sh"
SUBS=${SUBS:-1}
W=$(cygpath -m "$ROOT/guests/target/wasm32-unknown-unknown/release")

# a synchronous standby left over from an aborted crash test would block every commit on A
psql -X -q -p $PORT_A -d postgres -c "alter system reset synchronous_standby_names" -c "select pg_reload_conf()" >/dev/null
for s in $(qb "select subname from pg_subscription" 2>/dev/null | tr -d ""); do qb "drop subscription $s" >/dev/null 2>&1 || true; done
psql -X -q -p $PORT_B -d postgres -c "drop database if exists child with (force)" >/dev/null 2>&1 || true
for p in $(qa "select pubname from pg_publication" | tr -d ""); do qa "drop publication $p"; done
qa "select pg_drop_replication_slot(slot_name) from pg_replication_slots where not active" >/dev/null
for n in A B; do
  p=$(node_port $n)
  psql -X -q -At -v ON_ERROR_STOP=1 -p $p -d $DB \
    -c "alter system set pg_replicant.node_name = '$n'" \
    -c "alter system set pg_replicant.lease_ms = 10000" \
    -c "select pg_reload_conf()" \
    -c "set client_min_messages = warning" \
    -c "drop extension if exists pg_replicant cascade" \
    -c "drop schema if exists replicant cascade" \
    -c "drop schema public cascade" -c "create schema public" \
    -c "create extension pg_replicant" >/dev/null
done

if [ "$SUBS" = 1 ]; then
  qa "create publication pub_rep for table replicant.program, replicant.proc, replicant.page,
        replicant.output, replicant.input, replicant.syscall"
else
  qa "create publication pub_prog for table replicant.program"
  for i in $(seq 0 $((SUBS - 1))); do
    f="where (pid % $SUBS = $i)"
    qa "create publication pub_rep_$i for table replicant.proc $f, replicant.page $f,
          replicant.output $f, replicant.input $f, replicant.syscall $f"
  done
fi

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

CONN="host=localhost port=$PORT_A dbname=$DB user=postgres"
if [ "$SUBS" = 1 ]; then
  qb "create subscription sub_rep connection '$CONN' publication pub_rep with (streaming = parallel)" 2>/dev/null
else
  qb "create subscription sub_prog connection '$CONN' publication pub_prog" 2>/dev/null
  for i in $(seq 0 $((SUBS - 1))); do
    qb "create subscription sub_rep_$i connection '$CONN' publication pub_rep_$i with (streaming = parallel)" 2>/dev/null
  done
fi
for _ in $(seq 1 600); do
  [ "$(qb "select count(*) from pg_subscription_rel where srsubstate <> 'r'")" = 0 ] && break
  sleep 0.1
done

for g in interp compress churn accum; do
  qa "select replicant.load_program('$g', pg_read_binary_file('$W/$g.wasm'))" >/dev/null
done
for _ in $(seq 1 100); do [ "$(qb "select count(*) from replicant.program")" = 4 ] && break; sleep 0.1; done
echo "pg_replicant ready on A:$PORT_A -> B:$PORT_B"
