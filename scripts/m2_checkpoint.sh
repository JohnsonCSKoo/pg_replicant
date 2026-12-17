#!/usr/bin/env bash
# M2 checkpoint policy: count-based (every K quanta) versus time-based (every T ms) checkpoints,
# with lz4 pages (the M2 default). Same method as m1_bench.sh: one process on A for SECS
# seconds, B subscribed, then hand off and time B's cold rebuild. Writes results/m2_checkpoint.csv.
#   MODES="K:T ..."  K = checkpoint_every (0 = off), T = checkpoint_ms (0 = off)
set -euo pipefail
source "$(dirname "$0")/env.sh"
SECS=${SECS:-10}
FUEL=${FUEL:-1000000}
GUESTS=${GUESTS:-interp compress churn}
MODES=${MODES:-1:0 100:0 0:250 0:1000}
CSV=${CSV:-$ROOT/results/m2_checkpoint.csv}
bash "$ROOT/scripts/m1_init.sh" >/dev/null
echo "guest,checkpoint_every,checkpoint_ms,secs,quanta,quanta_per_s,winstr_per_s,mem_kb,checkpoints,pages_per_checkpoint,wal_kb_per_quantum,wal_mb_per_s,lag_p50_ms,lag_p99_ms,lag_max_ms,b_catchup_s,b_rebuild_ms,b_replayed_steps" > "$CSV"

declare -A PROG=([interp]=1 [compress]=2 [churn]=3)
declare -A ARGS=([interp]="'{1000000000000000}'" [compress]="'{1000000000}'" [churn]="'{1000000000000000,20000}'")
PID=200
for guest in $GUESTS; do
  for mode in $MODES; do
    k=${mode%:*}; t=${mode#*:}
    PID=$((PID + 1))
    qa "checkpoint"; qb "checkpoint"
    L0=$(qa "select pg_current_wal_insert_lsn()")
    psql -X -q -At -v ON_ERROR_STOP=1 -p $PORT_A -d $DB \
      -c "select replicant.spawn($PID, ${PROG[$guest]}, ${ARGS[$guest]}, $FUEL, $k, $t)" \
      -c "call replicant.run($PID, max_secs => $SECS)" \
      -c "select replicant.handoff($PID, 'B')" >/dev/null
    T0=$(date +%s.%N)
    A=$(qa "select quantum, fuel, ck_mem_pages, pages_written, checkpoints from replicant.proc where pid = $PID" | tr -d '\r')
    L1=$(qa "select pg_current_wal_insert_lsn() - '$L0'::pg_lsn")
    IFS='|' read -r Q FUELSUM MEMP PAGES NCK <<< "$A"
    E=$(qa "select epoch from replicant.proc where pid = $PID")
    for _ in $(seq 1 6000); do
      [ "$(qb "select coalesce((select epoch from replicant.proc where pid = $PID), -1)")" = "$E" ] && break
      sleep 0.05
    done
    CATCH=$(awk "BEGIN{printf \"%.2f\", $(date +%s.%N) - $T0}")
    LAG=$(qb "select round(percentile_cont(0.5) within group (order by ms)::numeric, 2) || ',' ||
                     round(percentile_cont(0.99) within group (order by ms)::numeric, 2) || ',' || round(max(ms)::numeric, 2)
                from (select extract(epoch from applied_ts - src_ts) * 1000 as ms from public.lag_log
                       where pid = $PID and quantum > 0) s" | tr -d '\r')
    RB=$(psql -X -q -At -p $PORT_B -d $DB -c "select replicant.acquire($PID)" -c "select * from replicant.step($PID)" \
           -c "select round(rebuild_ms::numeric, 1) || ',' || replayed_steps from replicant.backend_stats()" | tail -1 | tr -d '\r')
    LINE=$(awk -v g=$guest -v k=$k -v t=$t -v s=$SECS -v q=$Q -v fu=$FUELSUM -v mp=$MEMP -v pg=$PAGES -v nck=$NCK \
               -v wal=$L1 -v lag="$LAG" -v c=$CATCH -v rb="$RB" 'BEGIN {
      printf "%s,%d,%d,%d,%d,%.0f,%.0f,%d,%d,%.1f,%.1f,%.1f,%s,%s,%s\n", g, k, t, s, q, q/s, fu/s, mp*4, nck,
             (nck > 0 ? pg/nck : 0), wal/q/1024, wal/s/1e6, lag, c, rb }')
    echo "$LINE" | tee -a "$CSV"
    qb "update replicant.proc set status = 'halted' where pid = $PID" >/dev/null
  done
done
echo "wrote $CSV"
