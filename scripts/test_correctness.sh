#!/usr/bin/env bash
# Correctness: resume on B after (1) graceful fenced cutover while A is running,
# (2) hard crash of A, (3) what breaks with no fence. Each case starts from fresh state.
set -uo pipefail
source "$(dirname "$0")/env.sh"
COUNT=${COUNT:-20000}          # fib values; 17*COUNT+9 instructions
OUT="$ROOT/results/correctness.txt"
: > "$OUT"
log() { echo "$*" | tee -a "$OUT"; }

fresh() { bash "$ROOT/scripts/init_replication.sh" >/dev/null 2>&1; qa "select vm_load_fib(1, $COUNT)" >/dev/null; sleep 0.5; }
# fingerprint of a process's output: md5 over (seq, step, val), plus row count and seq gaps
fp() { local q=$1 pid=$2
  $q "select count(*) || ' rows, ' || (max(seq) - min(seq) + 1 - count(*)) || ' gaps, md5 ' ||
             md5(string_agg(seq || ':' || step || ':' || val, ',' order by seq))
        from vm_output where pid = $pid"; }

log "== reference: uninterrupted run on A =="
fresh
qa "select vm_spawn(100, 1, 'A')" >/dev/null
qa "call vm_run(100, 1000)"
REF=$(fp qa 100)
REF_STEPS=$(qa "select steps from vm_proc where pid=100")
JS=$(node "$ROOT/baseline/vm.js" $COUNT print | tr -d "\r" | md5sum | cut -c1-32)
SQLVALS=$(qa "select string_agg(val::text, ',' order by seq) from vm_output where pid=100" | tr -d "\r" | md5sum | cut -c1-32)
log "A reference: $REF, steps $REF_STEPS"
log "values identical to plain JS interpreter: $([ "$JS" = "$SQLVALS" ] && echo yes || echo NO)"

log ""
log "== case 1: graceful fenced cutover while A's scheduler is running (batch 1) =="
fresh
qa "select vm_spawn(101, 1, 'A')" >/dev/null
qa "call vm_run(101, 1)" &           # A runs in the background
RUNNER=$!
sleep 0.7
# Fence: ownership moves to B in a transaction on A. It waits for the row lock held by A's
# current quantum, then A's next vm_exec rechecks owner and stops. The change replicates.
FENCE_LSN=$(qa "update vm_proc set owner = 'B' where pid = 101; select pg_current_wal_lsn()")
wait $RUNNER
A_STEPS=$(qa "select steps from vm_proc where pid=101")
log "A fenced at step $A_STEPS (of $REF_STEPS), fence LSN $FENCE_LSN"
wait_caught_up 101
log "B caught up: steps=$(qb "select steps from vm_proc where pid=101"), owner=$(qb "select owner from vm_proc where pid=101")"
qb "alter subscription sub_os disable"      # promote: B stops following A
qa "call vm_run(101, 10)"                   # A tries again: must do nothing
log "A after fence, steps still $(qa "select steps from vm_proc where pid=101") (A runner executed $(qa "select steps from bench_run order by run_id desc limit 1") steps)"
qb "call vm_run(101, 1000)"
B1=$(fp qb 101)
log "B final: $B1, steps $(qb "select steps from vm_proc where pid=101")"
log "case 1 identical to reference: $([ "$B1" = "$REF" ] && echo PASS || echo FAIL)"

log ""
log "== case 2: hard crash of A (pg_ctl stop -m immediate) mid-run, one commit per step =="
fresh
qa "select vm_spawn(102, 1, 'A')" >/dev/null
qa "call vm_run(102, 1)" 2>/dev/null &
RUNNER=$!
sleep 1.5
pg_ctl -D "$ROOT/data/A" stop -m immediate >/dev/null
wait $RUNNER 2>/dev/null
B_SEEN=$(qb "select steps from vm_proc where pid=102")
qb "alter subscription sub_os disable"
qb "update vm_proc set owner = 'B' where pid = 102"   # B takes over its consistent prefix
qb "call vm_run(102, 1000)"
B2=$(fp qb 102)
start_node A
A_DURABLE=$(qa "select steps from vm_proc where pid=102")
log "B had replicated up to step $B_SEEN; A had durably committed up to step $A_DURABLE"
log "steps A committed that B never received (re-executed by B): $((A_DURABLE - B_SEEN))"
log "B final: $B2"
log "case 2 identical to reference: $([ "$B2" = "$REF" ] && echo PASS || echo FAIL)"
log "note: after restart A still believes it owns pid 102 at step $A_DURABLE. Without an external"
log "      fence (lease/epoch that A must check), restarting A's scheduler would fork history."

log ""
log "== case 3: no fence. B and A both run pid 103 while replication is on =="
fresh
qa "select vm_spawn(103, 1, 'A')" >/dev/null
qa "call vm_run(103, 10, 3000)"
wait_caught_up 103
qb "update vm_proc set owner = 'B' where pid = 103"   # B grabs it locally, A is not told
qa "call vm_run(103, 10, 3000)" & R3=$!
qb "call vm_run(103, 10, 3000)"
wait $R3
sleep 2
log "A steps $(qa "select steps from vm_proc where pid=103"), B steps $(qb "select steps from vm_proc where pid=103")"
log "B subscription worker errors: $(qb "select apply_error_count from pg_stat_subscription_stats")"
log "last apply error on B: $(grep -E 'ERROR' "$ROOT/logs/B.log" | tail -1 | sed 's/^.*ERROR: *//')"
qb "alter subscription sub_os disable" 2>/dev/null
