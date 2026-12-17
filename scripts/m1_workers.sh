#!/usr/bin/env bash
# Background-worker scheduling: N processes on A served by N pg_replicant workers (worker i
# runs pids with pid % N = i, so instances stay hot). Measures aggregate throughput on A and
# replication lag on B. Writes results/m1_workers.csv.
set -euo pipefail
source "$(dirname "$0")/env.sh"
SECS=${SECS:-8}
SUBS=${SUBS:-1}
CSV="$ROOT/results/m1_workers_subs$SUBS.csv"
SUBS=$SUBS bash "$ROOT/scripts/m1_init.sh" >/dev/null
echo "subscriptions,guest,checkpoint_every,procs,workers,secs,quanta_per_s,winstr_per_s,wal_mb_per_s,lag_p50_ms,lag_p99_ms,b_catchup_s" > "$CSV"

stop_workers() {
  qa "select count(pg_terminate_backend(pid)) from pg_stat_activity where backend_type = 'pg_replicant'" >/dev/null
  for _ in $(seq 1 100); do
    [ "$(qa "select count(*) from pg_stat_activity where backend_type = 'pg_replicant'")" = 0 ] && return
    sleep 0.1
  done
}

BASE=1000
for spec in "compress 2 100" "interp 1 100"; do
  set -- $spec; guest=$1; prog=$2; k=$3
  args="'{1000000000}'"; [ $guest = interp ] && args="'{1000000000000000}'"
  for n in 1 2 4 8; do
    BASE=$((BASE + 100))
    qa "checkpoint"; qb "checkpoint"
    qa "select replicant.spawn($BASE + g, $prog, $args, 1000000, $k) from generate_series(0, $n - 1) g" >/dev/null
    qa "select replicant.start_workers($n)" >/dev/null
    sleep 1   # let workers start and build their instances
    S0=$(qa "select sum(quantum) || '|' || sum(fuel) || '|' || pg_current_wal_insert_lsn() || '|' || extract(epoch from clock_timestamp())
               from replicant.proc where pid between $BASE and $BASE + $n - 1")
    sleep $SECS
    S1=$(qa "select sum(quantum) || '|' || sum(fuel) || '|' || pg_current_wal_insert_lsn() || '|' || extract(epoch from clock_timestamp())
               from replicant.proc where pid between $BASE and $BASE + $n - 1")
    stop_workers
    IFS='|' read -r q0 f0 l0 t0 <<< "$(echo "$S0" | tr -d '\r')"
    IFS='|' read -r q1 f1 l1 t1 <<< "$(echo "$S1" | tr -d '\r')"
    WAL=$(qa "select '$l1'::pg_lsn - '$l0'::pg_lsn")
    T=$(date +%s.%N)
    QF=$(qa "select sum(quantum) from replicant.proc where pid between $BASE and $BASE + $n - 1")
    for _ in $(seq 1 6000); do
      [ "$(qb "select coalesce(sum(quantum), -1) from replicant.proc where pid between $BASE and $BASE + $n - 1")" = "$QF" ] && break
      sleep 0.05
    done
    C=$(awk "BEGIN{printf \"%.2f\", $(date +%s.%N) - $T}")
    LAG=$(qb "select round(percentile_cont(0.5) within group (order by ms)::numeric, 2) || ',' ||
                     round(percentile_cont(0.99) within group (order by ms)::numeric, 2)
                from (select extract(epoch from applied_ts - src_ts) * 1000 as ms from public.lag_log
                       where pid between $BASE and $BASE + $n - 1 and quantum > 0) s" | tr -d '\r')
    LINE=$(awk -v subs=$SUBS -v g=$guest -v k=$k -v n=$n -v q0=$q0 -v q1=$q1 -v f0=$f0 -v f1=$f1 -v t0=$t0 -v t1=$t1 -v w=$WAL -v lag="$LAG" -v c=$C 'BEGIN {
      d = t1 - t0; printf "%d,%s,%d,%d,%d,%.1f,%.0f,%.0f,%.1f,%s,%s\n", subs, g, k, n, n, d, (q1-q0)/d, (f1-f0)/d, w/d/1e6, lag, c }')
    echo "$LINE" | tee -a "$CSV"
    qa "update replicant.proc set status = 'halted' where pid between $BASE and $BASE + $n - 1" >/dev/null
  done
done
echo "wrote $CSV"
