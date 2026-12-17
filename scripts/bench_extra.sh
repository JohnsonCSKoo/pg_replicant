#!/usr/bin/env bash
# Follow-up experiments to explain two surprises in bench.csv. Appends to results/bench.csv.
#  1. synchronous_commit=off made lag worse (~80 ms). Hypothesis: the walsender only ships
#     WAL that has been flushed, and async commits are flushed by the WAL writer every
#     wal_writer_delay (200 ms default). Test with wal_writer_delay = 10ms.
#  2. One huge transaction (2M steps, ~118k output rows) showed ~1 s lag because the
#     subscriber applies a transaction only after it commits. Test with streaming = parallel.
set -euo pipefail
source "$(dirname "$0")/env.sh"
SECS=${SECS:-5}
CSV="$ROOT/results/bench.csv"
bash "$ROOT/scripts/init_replication.sh" >/dev/null 2>&1
qa "select vm_load_fib(2, 1000000000000000)" >/dev/null
sleep 1
source "$ROOT/scripts/bench_lib.sh"
PID=5000

qa "alter system set wal_writer_delay = '10ms'" && qa "select pg_reload_conf()" >/dev/null
run "walwriter-10ms" 1 off none 0 default
run "walwriter-10ms" 100 off none 0 default
qa "alter system reset wal_writer_delay" && qa "select pg_reload_conf()" >/dev/null

qb "alter subscription sub_os set (streaming = parallel)"
qa "alter system set logical_decoding_work_mem = '64kB'" && qa "select pg_reload_conf()" >/dev/null
run "interp-1txn-streamed" 2000000 on none 0 default
qa "alter system reset logical_decoding_work_mem" && qa "select pg_reload_conf()" >/dev/null
qb "alter subscription sub_os set (streaming = off)"

# 3. Crash failover in test_correctness lost a committed step (async replication). Cost of
#    making A wait for B: synchronous replication to the subscriber (its application_name is
#    the subscription name). The subscriber's own synchronous_commit decides when it reports
#    a flush, so try it off (default) and on.
qa "alter system set synchronous_standby_names = 'sub_os'" && qa "select pg_reload_conf()" >/dev/null
for subsc in off on; do
  qb "alter subscription sub_os set (synchronous_commit = $subsc)"
  sleep 1
  for batch in 1 100 1000; do
    run "syncrep-sub-$subsc" $batch on none 0 default
  done
done
qa "alter system reset synchronous_standby_names" && qa "select pg_reload_conf()" >/dev/null
qb "alter subscription sub_os set (synchronous_commit = off)"
