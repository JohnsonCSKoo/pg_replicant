# run(): one benchmark configuration on a fresh pid, appended to $CSV. Sourced by bench scripts.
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

