#!/usr/bin/env bash
# M1 correctness on real Wasm guests. Writes results/m1_correctness.txt.
#  ref    : each guest run uninterrupted on A
#  case 1 : live migration A -> B while running, replication on, state and replay modes
#  case 2 : crash of A under synchronous replication, replay mode, with live input; B takes
#           over after the lease expires; no acknowledged quantum lost; restarted A fenced out
#  case 3 : fork via a row-filtered publication into a child database
set -uo pipefail
source "$(dirname "$0")/env.sh"
OUT="$ROOT/results/m1_correctness.txt"
: > "$OUT"
log() { echo "$*" | tee -a "$OUT"; }
fp() { $1 "select count(*) || ' outputs, md5 ' || coalesce(md5(string_agg(val::text, ',' order by seq)), '-')
             from replicant.output_flat where pid = $2"; }
psqla() { psql -X -q -At -v ON_ERROR_STOP=1 -p $PORT_A -d $DB "$@"; }
psqlb() { psql -X -q -At -v ON_ERROR_STOP=1 -p $PORT_B -d $DB "$@"; }
verdict() { [ "$1" = "$2" ] && echo PASS || echo FAIL; }
wait_b() {  # wait until B's row for pid has A's quantum and epoch
  local t; t=$(qa "select quantum || ':' || epoch from replicant.proc where pid = $1")
  for _ in $(seq 1 1200); do
    [ "$(qb "select coalesce((select quantum || ':' || epoch from replicant.proc where pid = $1), '')")" = "$t" ] && return 0
    sleep 0.05
  done
  echo "B never caught up on pid $1" >&2; return 1
}
REBUILD_STATS="select rebuilds || ' rebuild, ' || replayed_steps || ' steps replayed, ' || round(rebuild_ms::numeric, 1) || ' ms' from replicant.backend_stats()"
CHURN="'{300000,2000}'"   # ~1.2 MB scattered heap, several seconds of work: handoffs and crashes land mid-run
N_IN=400

bash "$ROOT/scripts/m1_init.sh" >/dev/null

log "== reference: uninterrupted runs on A (state mode, 1M fuel per quantum) =="
# Spawn each right before running it: an owner that does not step a process for longer than
# the lease (10 s) loses it, by design.
sr() { psqla -c "select replicant.spawn($1, $2, $3)" -c "call replicant.run($1)" >/dev/null; }
sr 10 1 "'{2000}'"; sr 11 2 "'{3}'"; sr 12 3 "$CHURN"
psqla -c "select replicant.spawn(13, 4)" \
      -c "insert into replicant.input select 13, g, case when g <= $N_IN then g else 0 end from generate_series(1, $N_IN + 1) g" \
      -c "call replicant.run(13)" >/dev/null
REF_INTERP=$(fp qa 10); REF_COMPRESS=$(fp qa 11); REF_CHURN=$(fp qa 12); REF_ACCUM=$(fp qa 13)
JS=$(node "$ROOT/baseline/vm.js" 2000 print | tr -d '[:cntrl:]' | md5sum | cut -c1-32)
log "interp   $REF_INTERP (same VM in plain JS: md5 $JS -> $(echo "$REF_INTERP" | grep -q "$JS" && echo identical || echo DIFFERENT))"
log "compress $REF_COMPRESS"
log "churn    $REF_CHURN, $(qa "select steps || ' steps, ' || quantum || ' quanta, ' || ck_mem_pages * 4 || ' KB memory' from replicant.proc where pid = 12")"
log "accum    $REF_ACCUM, $(qa "select quantum || ' quanta, ' || sys_seq || ' syscalls logged' from replicant.proc where pid = 13")"

log ""
log "== case 1: live migration A -> B while running, replication stays on (churn) =="
# hand off once the process passes a quantum that is not a checkpoint boundary, so B has to
# replay the quanta logged since the last checkpoint
for spec in "20 1 15" "21 10 155" "22 100 250"; do
  set -- $spec; pid=$1; k=$2; at=$3
  psqla -c "select replicant.spawn($pid, 3, $CHURN, 1000000, $k)" -c "call replicant.run($pid)" >/dev/null &
  R=$!
  until [ "$(qa "select coalesce((select quantum from replicant.proc where pid = $pid), 0) >= $at")" = t ]; do sleep 0.02; done
  EPOCH=$(qa "select replicant.handoff($pid, 'B')")
  wait $R
  A_AT=$(qa "select quantum || ' quanta, ' || steps || ' steps' from replicant.proc where pid = $pid")
  wait_b $pid
  STATS=$(psqlb -c "call replicant.run($pid)" -c "$REBUILD_STATS" | tail -1)
  F=$(fp qb $pid)
  log "checkpoint_every=$k: A handed off at $A_AT (epoch $EPOCH); B: $STATS; final $F -> $(verdict "$F" "$REF_CHURN")"
done
log "A stepping pid 20 after handing it off: $(qa "select status from replicant.step(20)")"

log ""
log "== case 2: crash of A, synchronous replication, replay mode (checkpoint_every=10) =="
qa "alter system set synchronous_standby_names = 'sub_rep'" && qa "select pg_reload_conf()" >/dev/null
qb "alter subscription sub_rep set (synchronous_commit = on)"
sleep 1
psqla -c "select replicant.spawn(30, 3, $CHURN, 1000000, 10)" -c "call replicant.run(30)" >/dev/null 2>&1 &
R1=$!
psqla -c "select replicant.spawn(31, 4, '{}', 1000000, 10)" -c "call replicant.run(31)" >/dev/null 2>&1 &
R2=$!
# a client feeding input to pid 31 while it runs; arrival timing decides what each env.input() sees
( sleep 0.3; for i in $(seq 1 $N_IN); do qa "insert into replicant.input values (31, $i, $i)" 2>/dev/null || break; sleep 0.005; done ) &
F1=$!
sleep 3
pg_ctl -D "$ROOT/data/A" stop -m immediate >/dev/null
T_CRASH=$(date +%s.%N)
wait $R1 $R2 $F1 2>/dev/null
qb "alter subscription sub_rep disable"
B_SEEN_30=$(qb "select quantum from replicant.proc where pid = 30")
B_SEEN_31=$(qb "select quantum from replicant.proc where pid = 31")
B_INPUTS=$(qb "select coalesce(max(seq), 0) from replicant.input where pid = 31")
for p in 30 31; do
  until [ -n "$(qb "select replicant.acquire($p)")" ]; do sleep 0.05; done
done
T_ACQ=$(date +%s.%N)
log "B saw pid 30 at quantum $B_SEEN_30, pid 31 at quantum $B_SEEN_31 ($B_INPUTS inputs); acquired both $(awk "BEGIN{printf \"%.2f\", $T_ACQ - $T_CRASH}") s after the crash (lease 10 s)"
# the client reconnects to B and sends the inputs B has not seen, then the terminating 0
qb "insert into replicant.input select 31, g, case when g <= $N_IN then g else 0 end
      from generate_series($B_INPUTS + 1, $N_IN + 1) g"
# both run at once on B, so neither sits idle past its fresh lease
psqlb -c "call replicant.run(30)" -c "$REBUILD_STATS" > "$ROOT/results/.s30" &
B1=$!
psqlb -c "call replicant.run(31)" -c "$REBUILD_STATS" > "$ROOT/results/.s31" &
wait $B1 $!
S30=$(tail -1 "$ROOT/results/.s30"); S31=$(tail -1 "$ROOT/results/.s31"); rm -f "$ROOT/results/".s3?
F30=$(fp qb 30); F31=$(fp qb 31)
log "B pid 30 (churn): $S30; final $F30 -> $(verdict "$F30" "$REF_CHURN")"
log "B pid 31 (accum): $S31; final $F31 -> $(verdict "$F31" "$REF_ACCUM")"
start_node A
qa "alter system reset synchronous_standby_names" && qa "select pg_reload_conf()" >/dev/null
A_30=$(qa "select quantum from replicant.proc where pid = 30"); A_31=$(qa "select quantum from replicant.proc where pid = 31")
log "A after restart: local pid 30 quantum $A_30 (B saw $B_SEEN_30), pid 31 quantum $A_31 (B saw $B_SEEN_31): $((A_30 - B_SEEN_30)) and $((A_31 - B_SEEN_31)) quanta committed locally on A but never acknowledged"
log "A after restart, its row says owner A with lease until $(qa "select to_char(lease_until, 'HH24:MI:SS.MS') from replicant.proc where pid = 30") (now $(qa "select to_char(now(), 'HH24:MI:SS.MS')")); A stepping pid 30: $(qa "select status from replicant.step(30)")"
qb "alter subscription sub_rep set (synchronous_commit = off)"

log ""
log "== case 3: fork pid 40 into database 'child' with a row-filtered publication =="
bash "$ROOT/scripts/m1_init.sh" >/dev/null
qa "select replicant.spawn(41, 1, '{2000}')" >/dev/null
psqla -c "select replicant.spawn(40, 3, $CHURN)" -c "call replicant.run(40, 20)" >/dev/null
qa "create publication pub_fork for table replicant.program,
      replicant.proc where (pid = 40), replicant.page where (pid = 40), replicant.output where (pid = 40),
      replicant.syscall where (pid = 40), replicant.input where (pid = 40)"
psql -X -q -p $PORT_B -d postgres -c "create database child" -c "alter database child set pg_replicant.node_name = 'C'"
qc() { psql -X -q -At -v ON_ERROR_STOP=1 -p $PORT_B -d child -c "$1"; }
qc "create extension pg_replicant"
qc "create subscription sub_fork connection 'host=localhost port=$PORT_A dbname=$DB user=postgres' publication pub_fork" 2>/dev/null
qa "call replicant.run(40, 10)" >/dev/null   # parent keeps running while the child syncs
T=$(qa "select quantum from replicant.proc where pid = 40")
for _ in $(seq 1 400); do [ "$(qc "select coalesce((select quantum from replicant.proc where pid = 40), -1)")" = "$T" ] && break; sleep 0.05; done
log "child sees pids: $(qc "select string_agg(pid::text, ',') from replicant.proc") (parent has $(qa "select string_agg(pid::text, ',' order by pid) from replicant.proc")); fork point quantum $(qc "select quantum from replicant.proc where pid = 40")"
qc "alter subscription sub_fork disable"; qc "alter subscription sub_fork set (slot_name = none)"; qc "drop subscription sub_fork"
qa "select pg_drop_replication_slot('sub_fork')" >/dev/null
# the child becomes its own process 140, owned by node C; parent and child then run concurrently
qc "update replicant.page set pid = 140 where pid = 40; update replicant.output set pid = 140 where pid = 40;
    update replicant.syscall set pid = 140 where pid = 40"
qa "call replicant.run(40)" >/dev/null &
RP=$!
CS=$(psql -X -q -At -v ON_ERROR_STOP=1 -p $PORT_B -d child \
  -c "update replicant.proc set pid = 140, owner = 'C', epoch = 1, lease_incarnation = null,
             lease_until = now() + interval '10 s' where pid = 40" \
  -c "call replicant.run(140)" -c "$REBUILD_STATS" | tail -1)
wait $RP
P=$(fp qa 40); C=$(qc "select count(*) || ' outputs, md5 ' || md5(string_agg(val::text, ',' order by seq)) from replicant.output_flat where pid = 140")
log "parent pid 40 final: $P -> $(verdict "$P" "$REF_CHURN")"
log "child pid 140 final ($CS): $C -> $(verdict "$C" "$REF_CHURN")"
