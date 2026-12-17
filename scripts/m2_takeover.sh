#!/usr/bin/env bash
# M2 takeover: how fast and how safely B takes over A's processes, and what the hot standby buys.
# Writes results/m2_takeover.txt and results/m2_takeover.csv.
#
# Setup for every scenario: 4 row-filtered subscriptions, all four synchronous
# (synchronous_standby_names = FIRST 4), 4 background workers on A running three guests with
# time-based checkpoints (checkpoint_every 0, checkpoint_ms 1000), 4 workers on B.
#
#  lease-cold  : A crashes; B waits out the 10 s lease (acquire), then rebuilds cold   (M1 path)
#  force-cold  : A crashes; B takes over at once (acquire force); cold rebuild
#  force-hot   : A crashes; B's workers follow as hot standbys; acquire force; no rebuild
#  auto-hot    : A crashes; B's standby workers detect the expired lease themselves
#  zombie      : A stays up and keeps running; B force-acquires one process under it
#
# Every process then runs to completion on B and must match an uninterrupted reference run.
set -uo pipefail
source "$(dirname "$0")/env.sh"
OUT="$ROOT/results/m2_takeover.txt"
CSV="$ROOT/results/m2_takeover.csv"
: > "$OUT"
log() { echo "$*" | tee -a "$OUT"; }
fp() { $1 "select count(*) || ' outputs, md5 ' || coalesce(md5(string_agg(val::text, ',' order by seq)), '-')
             from replicant.output_flat where pid = $2"; }
verdict() { [ "$1" = "$2" ] && echo PASS || echo FAIL; }
now() { date +%s.%N; }
CRASH_AT=${CRASH_AT:-3}
NAMES=(interp compress churn)
PROGS=(1 2 3)
ARGS=("'{6000000}'" "'{1000}'" "'{3000000,20000}'")
SPAWN_TAIL="1000000, 0, 1000"   # fuel per quantum, checkpoint_every, checkpoint_ms

stop_workers() {
  for q in qa qb; do
    $q "select count(pg_terminate_backend(pid)) from pg_stat_activity where backend_type = 'pg_replicant'" >/dev/null 2>&1
  done
  for _ in $(seq 1 100); do
    [ "$(qa "select count(*) from pg_stat_activity where backend_type = 'pg_replicant'" 2>/dev/null)$(qb "select count(*) from pg_stat_activity where backend_type = 'pg_replicant'")" = 00 ] && return
    sleep 0.1
  done
}

init() {  # wipe both nodes, 4 synchronous subscriptions, B workers in the given standby mode
  stop_workers
  SUBS=4 bash "$ROOT/scripts/m1_init.sh" >/dev/null
  qb "alter table public.lag_log add column owner text, add column epoch int;
      create or replace function public.lag_probe() returns trigger language plpgsql as \$\$
      begin
        insert into public.lag_log values (new.pid, new.quantum, new.ts, clock_timestamp(), new.owner, new.epoch);
        return new;
      end \$\$"
  qa "alter system set synchronous_standby_names = 'FIRST 4 (sub_rep_0, sub_rep_1, sub_rep_2, sub_rep_3)'" && qa "select pg_reload_conf()" >/dev/null
  for i in 0 1 2 3; do qb "alter subscription sub_rep_$i set (synchronous_commit = on)"; done
  psql -X -q -p $PORT_B -d $DB -c "alter system set pg_replicant.standby = $1" \
       -c "alter system set pg_replicant.auto_acquire = $2" -c "select pg_reload_conf()" >/dev/null
  sleep 1
  qb "select replicant.start_workers(4)" >/dev/null
}

spawn_all() {  # $1 = pid base; pids base+0..2 land on workers 0..2 on both nodes
  for j in 0 1 2; do
    qa "select replicant.spawn($1 + $j, ${PROGS[$j]}, ${ARGS[$j]}, $SPAWN_TAIL)" >/dev/null
  done
}

restart_a() {
  start_node A >/dev/null
  qa "alter system reset synchronous_standby_names" >/dev/null && qa "select pg_reload_conf()" >/dev/null
}

# ---- references: uninterrupted runs on A, workers, no subscriber waits
init off off
stop_workers
psql -X -q -p $PORT_A -d postgres -c "alter system reset synchronous_standby_names" -c "select pg_reload_conf()" >/dev/null
spawn_all 100
qa "select replicant.start_workers(4)" >/dev/null
for _ in $(seq 1 1200); do [ "$(qa "select count(*) from replicant.proc where pid between 100 and 102 and status = 'halted'")" = 3 ] && break; sleep 0.25; done
declare -a REF
log "== references: uninterrupted runs on A (4 workers, checkpoint every 1000 ms) =="
for j in 0 1 2; do
  REF[$j]=$(fp qa $((100 + j)))
  log "${NAMES[$j]}: ${REF[$j]}, $(qa "select steps || ' steps, ' || quantum || ' quanta, ' || checkpoints || ' checkpoints, ' || ck_mem_pages * 4 || ' KB memory' from replicant.proc where pid = $((100 + j))")"
done

echo "scenario,guest,takeover_quantum,first_b_quantum_after_crash_ms,first_b_quantum_after_acquire_ms,b_rebuilds,b_rebuild_ms,b_follow_steps,b_follow_ms,result" > "$CSV"

scenario() {  # name standby auto acquire_mode(lease|force|auto) pidbase
  local name=$1 standby=$2 auto=$3 mode=$4 base=$5
  log ""
  log "== $name: standby=$standby auto_acquire=$auto, takeover by $mode =="
  init $standby $auto
  spawn_all $base
  qa "select replicant.start_workers(4)" >/dev/null
  sleep $CRASH_AT
  local FENCE0; FENCE0=$(grep -c "pg_replicant fence" "$ROOT/logs/B.log")
  local T_CRASH; T_CRASH=$(now)
  pg_ctl -D "$ROOT/data/A" stop -m immediate >/dev/null
  case $mode in
    force) qb "select replicant.acquire(g, force => true) from generate_series($base, $base + 2) g" >/dev/null ;;
    lease) for j in 0 1 2; do until [ -n "$(qb "select replicant.acquire($((base + j)))")" ]; do sleep 0.02; done; done ;;
    auto)  : ;;
  esac
  # wait for B to finish all three
  for _ in $(seq 1 2400); do
    [ "$(qb "select count(*) from replicant.proc where pid between $base and $base + 2 and status = 'halted'")" = 3 ] && break
    sleep 0.25
  done
  local ST; ST=$(qb "select coalesce(sum(rebuilds), 0) || '|' || round(coalesce(sum(rebuild_ms), 0)::numeric, 1) || '|' ||
                            coalesce(sum(follow_steps), 0) || '|' || round(coalesce(sum(follow_ms), 0)::numeric, 1)
                       from replicant.worker_stat" | tr -d '\r')
  IFS='|' read -r RB RBMS FS FMS <<< "$ST"
  for j in 0 1 2; do
    local pid=$((base + j))
    # the acquire is the first row owned by B (logged with B's clock); B's first quantum follows
    local ACQ; ACQ=$(qb "select quantum || '|' || extract(epoch from applied_ts) from public.lag_log
                          where pid = $pid and owner = 'B' order by applied_ts limit 1" | tr -d '\r')
    local SEEN ACQ_T; IFS='|' read -r SEEN ACQ_T <<< "$ACQ"
    local TK; TK=$(qb "select round(((extract(epoch from min(src_ts)) - $T_CRASH) * 1000)::numeric, 0) || '|' ||
                              round(((extract(epoch from min(src_ts)) - $ACQ_T) * 1000)::numeric, 1)
                         from public.lag_log where pid = $pid and owner = 'B' and quantum > $SEEN" | tr -d '\r')
    local TKC TKA; IFS='|' read -r TKC TKA <<< "$TK"
    local F; F=$(fp qb $pid)
    local V; V=$(verdict "$F" "${REF[$j]}")
    log "${NAMES[$j]}: B took over at quantum $SEEN; B's first quantum $TKC ms after the crash, $TKA ms after the acquire; final $F -> $V"
    echo "$name,${NAMES[$j]},$SEEN,$TKC,$TKA,$RB,$RBMS,$FS,$FMS,$V" >> "$CSV"
  done
  log "B workers: $RB cold rebuilds ($RBMS ms total, including standbys' initial builds); standby replay $FS steps in $FMS ms"
  restart_a
  # A's in-doubt tail (committed locally, never acknowledged) now streams to B and is rejected
  sleep 3
  log "A restarted: B rejected $(( $(grep -c "pg_replicant fence" "$ROOT/logs/B.log") - FENCE0 )) stale replicated proc updates from A (apply fence)"
}

scenario lease-cold off off lease 1000
scenario force-cold off off force 2000
scenario force-hot  on  off force 3000
scenario auto-hot   on  on  auto  4000

# ---- zombie: A alive and running; B takes one process over under it
log ""
log "== zombie: A keeps running; B force-acquires churn (pid 5002) under it =="
init on off
spawn_all 5000
qa "select replicant.start_workers(4)" >/dev/null
sleep $CRASH_AT
FENCE0=$(grep -c "pg_replicant fence" "$ROOT/logs/B.log")
EB=$(qb "select replicant.acquire(5002, force => true)")
QACQ=$(qb "select min(quantum) from public.lag_log where pid = 5002 and epoch = $EB")
sleep 3
A_VIS=$(qa "select quantum || ' (epoch ' || epoch || ', owner ' || owner || ')' from replicant.proc where pid = 5002")
A_OTHERS0=$(qa "select string_agg(quantum::text, ',' order by pid) from replicant.proc where pid in (5000, 5001)")
WAITING=$(qa "select count(*) from pg_stat_activity where wait_event = 'SyncRep'")
sleep 2
A_OTHERS1=$(qa "select string_agg(quantum::text, ',' order by pid) from replicant.proc where pid in (5000, 5001)")
log "B acquired pid 5002 at quantum $QACQ (epoch $EB). 3 s later, A shows pid 5002 at quantum $A_VIS"
log "A's other processes (5000, 5001) visible at quanta $A_OTHERS0, 2 s later $A_OTHERS1; $WAITING A backends waiting in SyncRep"
log "B rejected $(( $(grep -c "pg_replicant fence" "$ROOT/logs/B.log") - FENCE0 )) stale proc updates from A so far (apply fence)"
for _ in $(seq 1 2400); do [ "$(qb "select status from replicant.proc where pid = 5002")" = halted ] && break; sleep 0.25; done
F=$(fp qb 5002)
log "B ran pid 5002 to completion: $F -> $(verdict "$F" "${REF[2]}")"
# caveat: cancelling a synchronous-commit wait makes the local commit visible on A
qa "select count(pg_terminate_backend(pid)) from pg_stat_activity where backend_type = 'pg_replicant'" >/dev/null
sleep 5
log "after terminating A's blocked workers, A shows pid 5002 at quantum $(qa "select quantum || ' (epoch ' || epoch || ')' from replicant.proc where pid = 5002") while B owns it at epoch $EB: a commit whose synchronous wait is cancelled becomes visible locally, so A has diverged and must be re-seeded"
stop_workers
qa "alter system reset synchronous_standby_names" >/dev/null && qa "select pg_reload_conf()" >/dev/null
for i in 0 1 2 3; do qb "alter subscription sub_rep_$i set (synchronous_commit = off)" >/dev/null; done
psql -X -q -p $PORT_B -d $DB -c "alter system reset pg_replicant.standby" -c "alter system reset pg_replicant.auto_acquire" -c "select pg_reload_conf()" >/dev/null
echo "wrote $OUT and $CSV"
