# Shared settings. Sourced by the other scripts (Git Bash on Windows, or any POSIX shell).
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# the relocatable copy in ./pgdist holds the pg_replicant extension; before the first
# build_ext.sh it does not exist yet, so fall back to the system install
if [ -z "${PGBIN:-}" ]; then
  if [ -x "$ROOT/pgdist/bin/pg_ctl.exe" ]; then PGBIN="$ROOT/pgdist/bin"; else PGBIN="/c/Program Files/PostgreSQL/17/bin"; fi
fi
export PATH="$PGBIN:$PATH"
export PGUSER=postgres PGHOST=localhost
PORT_A=5433
PORT_B=5434
DB=os

# psql against A or B: qa "sql" / qb "sql"   (unaligned, tuples only, stop on error)
qa() { psql -X -q -At -v ON_ERROR_STOP=1 -p "$PORT_A" -d "$DB" -c "$1"; }
qb() { psql -X -q -At -v ON_ERROR_STOP=1 -p "$PORT_B" -d "$DB" -c "$1"; }
fa() { psql -X -q -At -v ON_ERROR_STOP=1 -p "$PORT_A" -d "$DB" -f "$1"; }
fb() { psql -X -q -At -v ON_ERROR_STOP=1 -p "$PORT_B" -d "$DB" -f "$1"; }

# Block until B's copy of process $1 has reached A's step count (B caught up for that pid).
wait_caught_up() {
  local pid=$1 target
  target=$(qa "select steps from vm_proc where pid=$pid")
  for _ in $(seq 1 6000); do
    [ "$(qb "select coalesce((select steps from vm_proc where pid=$pid),-1)")" = "$target" ] && return 0
    sleep 0.05
  done
  echo "timed out waiting for B to catch up on pid $pid" >&2; return 1
}

# Start a node detached from this shell, so the server outlives the script that started it.
start_node() {
  local n=$1
  local exe datadir logfile
  exe="$(cygpath -w "$PGBIN/pg_ctl.exe")"
  datadir="$(cygpath -w "$ROOT/data/$n")"
  logfile="$(cygpath -w "$ROOT/logs/$n.log")"
  powershell.exe -NoProfile -Command "Start-Process -WindowStyle Hidden -FilePath '$exe' -ArgumentList 'start','-D','$datadir','-l','$logfile'"
  for _ in $(seq 1 600); do pg_isready -q -p "$(node_port $n)" && return 0; sleep 0.2; done
  echo "node $n did not start" >&2; return 1
}
node_port() { case $1 in A) echo $PORT_A;; B) echo $PORT_B;; R) echo 5435;; esac; }
