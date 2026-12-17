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

source "$ROOT/scripts/bench_lib.sh"

# Pure interpretation cost: 2M instructions in a single transaction, one commit.
run interp-1txn 2000000 on none 0 default

# Checkpoint granularity x durability
for sync in on off; do
  for batch in 1 10 100 1000; do
    run "batch" $batch $sync none 0 default
  done
done

# Same granularity sweep with wal_sync_method=fsync: this disk acks open_datasync from its
# volatile write cache (~28 us); fsync (~2 ms) is closer to a real flush-to-media cost.
qa "alter system set wal_sync_method = fsync" && qa "select pg_reload_conf()" >/dev/null
for batch in 1 10 100 1000; do
  run "batch-fsync" $batch on none 0 default
done
qa "alter system reset wal_sync_method" && qa "select pg_reload_conf()" >/dev/null

# State size x memory traffic x replica identity, at batch 100, durable commits
for mem in 64 4096 65536 1048576; do
  for ident in default full; do
    run "size" 100 on clean $mem $ident
    run "size" 100 on dirty $mem $ident
  done
  run "size" 100 on paged $mem default
done
echo "wrote $CSV"
