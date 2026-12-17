#!/usr/bin/env bash
# Stretch demos. Wipes VM state.
#  1. fork(): a second publication with a PG15+ row filter peels one pid's rows into a
#     separate "child" database, which then detaches and runs independently.
#  2. rollback: physical point-in-time recovery of A to a named restore point, as node R (5435).
set -uo pipefail
source "$(dirname "$0")/env.sh"
OUT="$ROOT/results/stretch.txt"
: > "$OUT"
log() { echo "$*" | tee -a "$OUT"; }
COUNT=2000
fp() { $1 "select count(*) || ' rows, md5 ' || md5(string_agg(seq || ':' || step || ':' || val, ',' order by seq))
             from vm_output where pid = $2"; }
qc() { psql -X -q -At -v ON_ERROR_STOP=1 -p "$PORT_B" -d child -c "$1"; }

bash "$ROOT/scripts/init_replication.sh" >/dev/null 2>&1
qa "select vm_load_fib(1, $COUNT)" >/dev/null
qa "select vm_spawn(9, 1, 'A')" >/dev/null
qa "call vm_run(9, 1000)"
REF=$(fp qa 9)
log "reference fib($COUNT): $REF"

log ""
log "== fork(): row-filtered publication peels pid 1 into database 'child' on B =="
qa "select vm_spawn(1, 1, 'A'); select vm_spawn(2, 1, 'A')" >/dev/null
qa "call vm_run(1, 100, 5000)"
qa "call vm_run(2, 100, 3000)"
qa "drop publication if exists pub_fork_1"
qa "create publication pub_fork_1 for table vm_program,
      vm_proc where (pid = 1), vm_output where (pid = 1), vm_page where (pid = 1)"
psql -X -q -p "$PORT_B" -d postgres -c "drop database if exists child" -c "create database child"
psql -X -q -At -v ON_ERROR_STOP=1 -p "$PORT_B" -d child -f "$ROOT/sql/schema.sql"
qc "insert into vm_node values ('C')"
qc "create subscription sub_fork connection 'host=localhost port=$PORT_A dbname=$DB user=postgres'
    publication pub_fork_1"
# parent keeps running while the child subscription syncs and streams
qa "call vm_run(1, 100, 2000)"
for _ in $(seq 1 200); do
  [ "$(qc "select coalesce((select steps from vm_proc where pid=1),-1)")" = "$(qa "select steps from vm_proc where pid=1")" ] && break
  sleep 0.1
done
log "child sees pids: $(qc "select string_agg(pid::text, ',' order by pid) from vm_proc") (A has $(qa "select string_agg(pid::text, ',' order by pid) from vm_proc"))"
log "child output rows for pid 2: $(qc "select count(*) from vm_output where pid = 2")"
FORK_STEP=$(qc "select steps from vm_proc where pid=1")
log "fork point: pid 1 at step $FORK_STEP in both parent and child"
# detach: the child stops following the parent and becomes its own process 101 (ppid 1)
qc "alter subscription sub_fork disable"
qc "alter subscription sub_fork set (slot_name = none)"
qc "drop subscription sub_fork"
qa "select pg_drop_replication_slot('sub_fork')" >/dev/null
qc "update vm_output set pid = 101 where pid = 1"
qc "update vm_proc set pid = 101, ppid = 1, owner = 'C' where pid = 1"
qa "call vm_run(1, 1000)"     # parent finishes on A
qc "call vm_run(101, 1000)"   # child finishes in its own database
P=$(fp qa 1); C=$(fp qc 101)
log "parent pid 1 final: $P"
log "child pid 101 final: $C"
log "fork result: parent $([ "$P" = "$REF" ] && echo matches || echo DIFFERS) reference, child $([ "$C" = "$REF" ] && echo matches || echo DIFFERS) reference"

log ""
log "== rollback: point-in-time recovery of A to a named restore point =="
qa "select vm_spawn(5, 1, 'A')" >/dev/null
rm -rf "$ROOT/data/R" "$ROOT/data/base_A"
pg_basebackup -p "$PORT_A" -D "$ROOT/data/base_A" -X stream -c fast
qa "call vm_run(5, 100, 4000)"
RP_STEPS=$(qa "select steps from vm_proc where pid=5")
RP_LSN=$(qa "select pg_create_restore_point('before_bad_change')")
qa "call vm_run(5, 100, 6000)"
DELETED=$(qa "with d as (delete from vm_output where pid = 5 and seq % 2 = 0 returning 1) select count(*) from d")   # simulate a bad syscall
log "A: restore point at step $RP_STEPS (LSN $RP_LSN); A then ran to step $(qa "select steps from vm_proc where pid=5"), then a bad change deleted $DELETED of its output rows"
qa "select pg_switch_wal()" >/dev/null
sleep 2
cp -r "$ROOT/data/base_A" "$ROOT/data/R"
# postgresql.conf treats backslash as an escape, so double every backslash in the path
ARCH=$(cygpath -w "$ROOT/data/archive_A" | sed 's/\\/\\\\/g')
cat >> "$ROOT/data/R/postgresql.conf" <<EOF

# --- rollback node R ---
port = 5435
archive_mode = off
restore_command = 'copy "$ARCH\\\\%f" "%p"'
recovery_target_name = 'before_bad_change'
recovery_target_action = 'promote'
EOF
touch "$ROOT/data/R/recovery.signal"
# R must not take over A's logical slots or publication duties in this demo
start_node R
for _ in $(seq 1 100); do
  [ "$(psql -X -At -p 5435 -d $DB -c "select pg_is_in_recovery()" 2>/dev/null)" = f ] && break; sleep 0.2
done
qr() { psql -X -q -At -v ON_ERROR_STOP=1 -p 5435 -d "$DB" -c "$1"; }
log "R recovered to step $(qr "select steps from vm_proc where pid=5") with $(qr "select count(*) from vm_output where pid=5") output rows"
qr "call vm_run(5, 1000)"
R=$(fp qr 5)
log "R resumed pid 5 to completion: $R"
log "rollback result: $([ "$R" = "$REF" ] && echo matches || echo DIFFERS) reference"
pg_ctl -D "$ROOT/data/R" stop -m fast >/dev/null
