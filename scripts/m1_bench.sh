#!/usr/bin/env bash
# M1 efficiency: real Wasm guests through the pg_replicant extension, with B subscribed.
# For each guest x checkpoint mode: run one process on A for SECS seconds (one commit per
# quantum, 1M fuel per quantum), then measure B's lag and catch-up, then hand it off to B and
# time B's rebuild (restore pages + replay the log). Writes results/m1_bench.csv.
set -euo pipefail
source "$(dirname "$0")/env.sh"
SECS=${SECS:-10}
FUEL=${FUEL:-1000000}
GUESTS=${GUESTS:-interp compress churn}
PAGE_COMPRESSION=${PAGE_COMPRESSION:-none}   # none | lz4 | pglz
CSV=${CSV:-$ROOT/results/m1_bench.csv}
bash "$ROOT/scripts/m1_init.sh" >/dev/null
if [ "$PAGE_COMPRESSION" = none ]; then
  # the extension defaults to lz4 since M2; M1 measured uncompressed pages
  for q in qa qb; do $q "alter table replicant.page alter column data set storage external"; done
else
  for q in qa qb; do
    $q "alter table replicant.page alter column data set storage extended,
                                  alter column data set compression $PAGE_COMPRESSION"
  done
fi
echo "guest,checkpoint_every,fuel_per_quantum,secs,quanta,quanta_per_s,steps_per_s,winstr_per_s,mem_kb,pages_per_checkpoint,kb_per_checkpoint,wal_kb_per_quantum,wal_mb_per_s,lag_p50_ms,lag_p99_ms,lag_max_ms,b_catchup_s,b_rebuild_ms,b_replayed_steps" > "$CSV"

declare -A PROG=([interp]=1 [compress]=2 [churn]=3)
declare -A ARGS=([interp]="'{1000000000000000}'" [compress]="'{1000000000}'" [churn]="'{1000000000000000,20000}'")
PID=100
for guest in $GUESTS; do
  for k in 1 10 100; do
    PID=$((PID + 1))
    qa "checkpoint"; qb "checkpoint"   # same full-page-image state at the start of every run
    L0=$(qa "select pg_current_wal_insert_lsn()")
    psql -X -q -At -v ON_ERROR_STOP=1 -p $PORT_A -d $DB \
      -c "select replicant.spawn($PID, ${PROG[$guest]}, ${ARGS[$guest]}, $FUEL, $k)" \
      -c "call replicant.run($PID, max_secs => $SECS)" \
      -c "select replicant.handoff($PID, 'B')" >/dev/null   # hand off while the lease is live
    T0=$(date +%s.%N)
    A=$(qa "select quantum, steps, fuel, ck_mem_pages, pages_written, ck_quantum,
               extract(epoch from ts - (select min(ts) from replicant.proc where pid = $PID)) from replicant.proc where pid = $PID" | tr -d '\r')
    L1=$(qa "select pg_current_wal_insert_lsn() - '$L0'::pg_lsn")
    IFS='|' read -r Q STEPS FUELSUM MEMP PAGES CKQ _ <<< "$A"
    # B catch-up: until B has applied the handoff, which follows A's last quantum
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
    # takeover cost on B: it rebuilds the process from rows on its first quantum
    # (if B took longer to catch up than the handoff lease, the lease has expired: re-acquire it)
    RB=$(psql -X -q -At -p $PORT_B -d $DB -c "select replicant.acquire($PID)" -c "select * from replicant.step($PID)" \
           -c "select round(rebuild_ms::numeric, 1) || ',' || replayed_steps from replicant.backend_stats()" | tail -1 | tr -d '\r')
    LINE=$(awk -v g=$guest -v k=$k -v f=$FUEL -v s=$SECS -v q=$Q -v st=$STEPS -v fu=$FUELSUM -v mp=$MEMP \
               -v pg=$PAGES -v ckq=$CKQ -v wal=$L1 -v lag="$LAG" -v c=$CATCH -v rb="$RB" 'BEGIN {
      nck = (k == 1) ? q : int(ckq / k) + 0; if (nck < 1) nck = 1
      printf "%s,%d,%d,%d,%d,%.0f,%.0f,%.0f,%d,%.1f,%.1f,%.1f,%.1f,%s,%s,%s\n", g, k, f, s, q, q/s, st/s, fu/s, mp*4,
             pg/nck, pg*4/nck, wal/q/1024, wal/s/1e6, lag, c, rb }')
    echo "$LINE" | tee -a "$CSV"
    qb "update replicant.proc set status = 'halted' where pid = $PID" >/dev/null   # stop B's copy
  done
done
echo "wrote $CSV"
