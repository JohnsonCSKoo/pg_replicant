#!/usr/bin/env bash
# Efficiency benchmarks. Writes results/bench.csv. Wipes VM state first.
#   SECS : seconds per configuration (default 5)
set -euo pipefail
source "$(dirname "$0")/env.sh"
SECS=${SECS:-5}
CSV="$ROOT/results/bench.csv"

bash "$ROOT/scripts/init_replication.sh" >/dev/null 2>&1
qa "select vm_load_fib(2, 1000000000000000)" >/dev/null   # effectively endless program
sleep 1
echo "label,batch,sync,mode,mem_bytes,ident,steps,commits,secs,steps_per_s,commits_per_s,wal_bytes,wal_per_step,wal_per_commit,lag_n,lag_p50_ms,lag_p99_ms,lag_max_ms,catchup_s" > "$CSV"

PID=1000
run() {  # label batch sync mode mem_bytes ident
  local label=$1 batch=$2 sync=$3 mode=$4 mem=$5 ident=$6 paged=false t0 t1 a b
  [ "$mode" = paged ] && paged=true
  PID=$((PID + 1))
  qa "alter table vm_proc replica identity $ident"
  qa "select vm_spawn($PID, 2, 'A', $mem, $paged)" >/dev/null
  wait_caught_up $PID
  qa "checkpoint"
  PGOPTIONS="-c synchronous_commit=$sync" psql -X -q -At -v ON_ERROR_STOP=1 -p $PORT_A -d $DB \
    -c "call vm_run($PID, $batch, 9223372036854775807, $SECS, '$mode', '$label')"
  t0=$(date +%s.%N)
  wait_caught_up $PID
  t1=$(date +%s.%N)
  a=$(qa "select batch, sync, mode, mem_bytes, ident, steps, commits, round(secs::numeric,3),
                 round(steps/secs), round(commits/secs), wal_bytes,
                 round(wal_bytes::numeric/steps, 1), round(wal_bytes::numeric/commits)
            from bench_run where pid = $PID" | tr '|' ',' | tr -d '\r')
  b=$(qb "select count(*),
                 round(percentile_cont(0.5)  within group (order by ms)::numeric, 2),
                 round(percentile_cont(0.99) within group (order by ms)::numeric, 2),
                 round(max(ms)::numeric, 2)
            from (select extract(epoch from applied_ts - src_ts) * 1000 as ms
                    from lag_log where pid = $PID and steps > 0) s" | tr '|' ',' | tr -d '\r')
  local line="$label,$a,$b,$(awk "BEGIN{printf \"%.3f\", $t1 - $t0}")"
  echo "$line" >> "$CSV"
  echo "$line"
  qa "alter table vm_proc replica identity default"
}

# Pure interpretation cost: 2M instructions in a single transaction, one commit.
run interp-1txn 2000000 on none 0 default

# Checkpoint granularity x durability
for sync in on off; do
  for batch in 1 10 100 1000; do
    run "batch" $batch $sync none 0 default
  done
done

# State size x memory traffic x replica identity, at batch 100, durable commits
for mem in 64 4096 65536 1048576; do
  for ident in default full; do
    run "size" 100 on clean $mem $ident
    run "size" 100 on dirty $mem $ident
  done
  run "size" 100 on paged $mem default
done
echo "wrote $CSV"
