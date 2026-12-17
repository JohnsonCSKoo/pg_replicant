//! pg_replicant: Wasm processes whose state lives in Postgres rows.
//!
//! A process is a row in `replicant.proc`, plus 4 KB memory pages in `replicant.page`, an output
//! log in `replicant.output` (one array row per quantum), and a log of non-deterministic host-call results in
//! `replicant.syscall`. One quantum (a run of the guest's `step()` until a fuel budget is
//! spent) is one transaction. Logical replication of these tables gives migration, failover and
//! fork; see REPORT.md.
//!
//! Two checkpoint modes, chosen per process:
//! * `checkpoint_every = 1` ("state" mode): every quantum writes its dirty pages.
//! * `checkpoint_every = K > 1` ("replay" mode): quanta write only the proc row, outputs and
//!   syscall results; dirty pages are written every K quanta. A node rebuilding the process
//!   restores the last page checkpoint and re-executes the logged quanta deterministically,
//!   checking that the outputs match the log.
//!
//! Fencing: a node may step a process only if `owner = pg_replicant.node_name` and the lease
//! (`lease_until`) has not expired and was granted by this postmaster incarnation (so a node
//! that crashes and restarts has lost its lease). Every quantum renews the lease. Another node
//! takes over with `replicant.acquire`, and every ownership change bumps `epoch`. On the
//! subscriber, a trigger rejects any replicated proc update that would move the row back to an
//! older epoch or quantum (the apply fence), so under synchronous replication a fenced-out owner
//! never gets another commit acknowledged, and takeover need not wait for the lease.
//!
//! With `pg_replicant.standby = on`, background workers keep hot replicas of processes owned by
//! other nodes by replaying their logs as they arrive, so a takeover runs the next quantum
//! without a rebuild.

use pgrx::bgworkers::{BackgroundWorker, BackgroundWorkerBuilder, BgWorkerStartTime, SignalWakeFlags};
use pgrx::datum::DatumWithOid;
use pgrx::guc::{GucContext, GucFlags, GucRegistry, GucSetting};
use pgrx::prelude::*;
use pgrx::spi::SpiClient;
use replicant_core::{Program, Proc};
use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::CString;
use std::time::Duration;

::pgrx::pg_module_magic!(name, version);

static NODE_NAME: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
static LEASE_MS: GucSetting<i32> = GucSetting::<i32>::new(3000);
static WORKER_DB: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(Some(c"os"));
static STANDBY: GucSetting<bool> = GucSetting::<bool>::new(false);
static AUTO_ACQUIRE: GucSetting<bool> = GucSetting::<bool>::new(false);

#[pg_guard]
pub extern "C-unwind" fn _PG_init() {
    GucRegistry::define_string_guc(
        c"pg_replicant.node_name",
        c"Name of this node. Processes are stepped only where owner = node_name.",
        c"",
        &NODE_NAME,
        GucContext::Suset,
        GucFlags::default(),
    );
    GucRegistry::define_int_guc(
        c"pg_replicant.lease_ms",
        c"Ownership lease granted by each quantum, in milliseconds.",
        c"",
        &LEASE_MS,
        100,
        3_600_000,
        GucContext::Sighup,
        GucFlags::default(),
    );
    GucRegistry::define_string_guc(
        c"pg_replicant.database",
        c"Database the background workers connect to.",
        c"",
        &WORKER_DB,
        GucContext::Sighup,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"pg_replicant.standby",
        c"Background workers keep hot replicas of processes owned by other nodes.",
        c"Each worker replays the logged quanta of its pid % n share as they replicate in, so taking a process over needs no rebuild.",
        &STANDBY,
        GucContext::Sighup,
        GucFlags::default(),
    );
    GucRegistry::define_bool_guc(
        c"pg_replicant.auto_acquire",
        c"Standby workers take over processes whose owner's lease has expired.",
        c"Safe only when the owner replicates to this node synchronously: see replicant.acquire.",
        &AUTO_ACQUIRE,
        GucContext::Sighup,
        GucFlags::default(),
    );
}

extension_sql!(
    r#"
create table program (
  prog_id serial primary key,
  name    text not null,
  wasm    bytea not null
);

create table proc (
  pid              int primary key,
  prog_id          int not null,
  init_args        bigint[] not null default '{}',
  owner            text not null,
  epoch            int not null default 1,
  lease_until      timestamptz not null,
  -- postmaster start time of the node holding the lease, so a restarted node loses its lease.
  -- NULL = granted by handoff and not yet bound; the new owner binds it on its first quantum.
  lease_incarnation timestamptz default pg_postmaster_start_time(),
  status           text not null default 'running',   -- running | halted | failed
  waiting          boolean not null default false,       -- blocked in env.input() on an empty queue
  fuel_per_quantum bigint not null default 1000000,
  checkpoint_every int not null default 1,            -- checkpoint every K quanta (1 = state mode, 0 = off)
  checkpoint_ms    int not null default 0,            -- also checkpoint once the last one is this old (0 = off)
  quantum          bigint not null default 0,
  run_epoch        int not null default 1,              -- epoch under which the latest quantum ran
  steps           bigint not null default 0,
  fuel             bigint not null default 0,
  out_seq          bigint not null default 0,
  sys_seq          bigint not null default 0,
  in_seq           bigint not null default 0,
  -- position of the last page checkpoint: replay starts here
  ck_quantum       bigint not null default 0,
  ck_steps         bigint not null default 0,
  ck_out_seq       bigint not null default 0,
  ck_sys_seq       bigint not null default 0,
  ck_mem_pages     int not null default 0,              -- 0 = no checkpoint yet (rebuild = spawn)
  ck_globals       bytea not null default '',
  ck_time          timestamptz not null default clock_timestamp(),
  pages_written    bigint not null default 0,           -- dirty pages written by checkpoints
  checkpoints      bigint not null default 0,
  error            text,
  last_run         timestamptz,
  ts               timestamptz
);

create table page (
  pid    int not null,
  pageno int not null,
  data   bytea not null,
  primary key (pid, pageno)
);
-- M1 measured real heaps compressing 6-7x with lz4; it stored them uncompressed before
alter table page alter column data set compression lz4;

-- One row per quantum that produced output, holding all of that quantum's values. A row per
-- value made the subscriber's apply rate (rows/s) the bottleneck for chatty guests.
create table output (
  pid       int not null,
  quantum   bigint not null,
  first_seq bigint not null,          -- seq of vals[1]; seqs are 1-based and gapless per pid
  vals      bigint[] not null,
  primary key (pid, quantum)
);

create view output_flat as
  select o.pid, o.first_seq + u.ord - 1 as seq, o.quantum, u.val
    from output o, unnest(o.vals) with ordinality as u(val, ord);

-- input queue written by clients on the owner node; read by env.input()
create table input (
  pid int not null,
  seq bigint not null,
  val bigint not null check (val >= 0),
  primary key (pid, seq)
);

-- what env.input() returned, in call order: the syscall log replay is driven by
-- (one row per quantum, like output)
create table syscall (
  pid       int not null,
  quantum   bigint not null,
  first_seq bigint not null,
  vals      bigint[] not null,
  primary key (pid, quantum)
);

-- Epoch fence on the apply side. A replicated proc update that would move this node's row back
-- to an older epoch or an earlier quantum comes from a writer that has been fenced out: this
-- node took the process over. Rejecting it fails the apply worker, so it never acknowledges that
-- commit. Under synchronous replication the stale writer's commit then never completes, and
-- nothing it does after the takeover becomes visible.
create function apply_fence() returns trigger language plpgsql as $$
begin
  if new.epoch < old.epoch or new.quantum < old.quantum then
    raise exception 'pg_replicant fence: pid % update at epoch % quantum % rejected, this node has epoch % quantum %',
      new.pid, new.epoch, new.quantum, old.epoch, old.quantum;
  end if;
  return new;
end $$;
create trigger proc_apply_fence before update on proc for each row execute function apply_fence();
alter table proc enable replica trigger proc_apply_fence;

-- counters the background workers publish on this node (not replicated)
create table worker_stat (
  worker        int primary key,
  quanta        bigint not null,
  follows       bigint not null,     -- standby catch-ups that replayed at least one quantum
  follow_steps  bigint not null,
  follow_ms     float8 not null,
  rebuilds      bigint not null,
  rebuild_ms    float8 not null,
  ts            timestamptz not null
);
"#,
    name = "schema",
    bootstrap
);

// ---------------------------------------------------------------------------------------------
// per-backend caches: compiled programs and hot process instances

/// A live instance and the row position it corresponds to. It is valid for a row with the same
/// (run_epoch, quantum, steps): ownership changes do not touch run_epoch, so a standby replica
/// stays valid across a takeover, and the apply fence guarantees a node's rows never move back.
struct Hot {
    proc: Proc,
    run_epoch: i32,
    /// -1 while a quantum is in flight, so an error mid-run leaves the entry unusable
    quantum: i64,
    steps: i64,
    out_seq: i64,
    sys_seq: i64,
    /// the checkpoint the instance's dirty-page shadow copy corresponds to
    ck_quantum: i64,
}

#[derive(Clone, Copy)]
struct Pos {
    steps: i64,
    out_seq: i64,
    sys_seq: i64,
}

impl Hot {
    fn pos(&self) -> Pos {
        Pos { steps: self.steps, out_seq: self.out_seq, sys_seq: self.sys_seq }
    }
}

thread_local! {
    static ENGINE: wasmtime_engine::Engine = wasmtime_engine::new();
    static PROGRAMS: RefCell<HashMap<i32, std::rc::Rc<Program>>> = RefCell::new(HashMap::new());
    static HOT: RefCell<HashMap<i32, Hot>> = RefCell::new(HashMap::new());
    static STATS: RefCell<Stats> = RefCell::new(Stats::default());
}

/// Isolates the engine type so the thread_local above stays readable.
mod wasmtime_engine {
    pub type Engine = replicant_core::Engine;
    pub fn new() -> Engine {
        replicant_core::engine().expect("creating wasm engine")
    }
}

#[derive(Default, Clone)]
struct Stats {
    quanta: i64,
    rebuilds: i64,
    replayed_steps: i64,
    rebuild_ms: f64,
    follows: i64,
    follow_steps: i64,
    follow_ms: f64,
}

fn node_name() -> String {
    match NODE_NAME.get() {
        Some(c) if !c.as_bytes().is_empty() => c.into_string().unwrap(),
        _ => error!("pg_replicant.node_name is not set"),
    }
}

fn a<'a, T: IntoDatum>(v: T) -> DatumWithOid<'a> {
    v.into()
}

// ---------------------------------------------------------------------------------------------
// the proc row

struct Row {
    pid: i32,
    prog_id: i32,
    init_args: Vec<i64>,
    owner: String,
    epoch: i32,
    lease_ok: bool,
    status: String,
    waiting: bool,
    fuel_per_quantum: i64,
    checkpoint_every: i32,
    checkpoint_ms: i32,
    quantum: i64,
    run_epoch: i32,
    steps: i64,
    fuel: i64,
    out_seq: i64,
    sys_seq: i64,
    in_seq: i64,
    ck_quantum: i64,
    ck_steps: i64,
    ck_out_seq: i64,
    ck_sys_seq: i64,
    ck_mem_pages: i32,
    ck_globals: Vec<u8>,
    ck_age_ms: f64,
}

impl Row {
    fn pos(&self) -> Pos {
        Pos { steps: self.steps, out_seq: self.out_seq, sys_seq: self.sys_seq }
    }
    fn ck_pos(&self) -> Pos {
        Pos { steps: self.ck_steps, out_seq: self.ck_out_seq, sys_seq: self.ck_sys_seq }
    }
}

/// Read the proc row; `lock` takes it FOR UPDATE (the owner running a quantum).
fn read_row(c: &mut SpiClient<'_>, pid: i32, lock: bool) -> Option<Row> {
    let sql = format!(
        "select pid, prog_id, init_args, owner, epoch,
                (lease_until > now() and (lease_incarnation is null or lease_incarnation = pg_postmaster_start_time())) as lease_ok,
                status, waiting, fuel_per_quantum, checkpoint_every, checkpoint_ms, quantum, run_epoch, steps, fuel,
                out_seq, sys_seq, in_seq, ck_quantum, ck_steps, ck_out_seq, ck_sys_seq, ck_mem_pages, ck_globals,
                (extract(epoch from clock_timestamp() - ck_time) * 1000)::float8 as ck_age_ms
           from replicant.proc where pid = $1{}",
        if lock { " for update" } else { "" }
    );
    let t = c.update(&sql, Some(1), &[a(pid)]).unwrap_or_else(|e| error!("{e}"));
    if t.is_empty() {
        return None;
    }
    let r = t.first();
    macro_rules! g {
        ($name:literal) => {
            r.get_by_name($name).unwrap().unwrap()
        };
    }
    Some(Row {
        pid: g!("pid"),
        prog_id: g!("prog_id"),
        init_args: g!("init_args"),
        owner: g!("owner"),
        epoch: g!("epoch"),
        lease_ok: g!("lease_ok"),
        status: g!("status"),
        waiting: g!("waiting"),
        fuel_per_quantum: g!("fuel_per_quantum"),
        checkpoint_every: g!("checkpoint_every"),
        checkpoint_ms: g!("checkpoint_ms"),
        quantum: g!("quantum"),
        run_epoch: g!("run_epoch"),
        steps: g!("steps"),
        fuel: g!("fuel"),
        out_seq: g!("out_seq"),
        sys_seq: g!("sys_seq"),
        in_seq: g!("in_seq"),
        ck_quantum: g!("ck_quantum"),
        ck_steps: g!("ck_steps"),
        ck_out_seq: g!("ck_out_seq"),
        ck_sys_seq: g!("ck_sys_seq"),
        ck_mem_pages: g!("ck_mem_pages"),
        ck_globals: g!("ck_globals"),
        ck_age_ms: g!("ck_age_ms"),
    })
}

fn program(c: &mut SpiClient<'_>, prog_id: i32) -> std::rc::Rc<Program> {
    if let Some(p) = PROGRAMS.with(|m| m.borrow().get(&prog_id).cloned()) {
        return p;
    }
    let wasm: Vec<u8> = c
        .select("select wasm from replicant.program where prog_id = $1", Some(1), &[a(prog_id)])
        .unwrap_or_else(|e| error!("{e}"))
        .first()
        .get_one()
        .unwrap_or_else(|e| error!("{e}"))
        .unwrap_or_else(|| error!("no program {prog_id}"));
    let p = ENGINE.with(|e| Program::new(e, &wasm)).unwrap_or_else(|e| error!("{e:#}"));
    let p = std::rc::Rc::new(p);
    PROGRAMS.with(|m| m.borrow_mut().insert(prog_id, p.clone()));
    p
}

fn i64_array(c: &mut SpiClient<'_>, sql: &str, args: &[DatumWithOid<'_>]) -> Vec<i64> {
    c.select(sql, Some(1), args)
        .unwrap_or_else(|e| error!("{e}"))
        .first()
        .get_one::<Vec<i64>>()
        .unwrap_or_else(|e| error!("{e}"))
        .unwrap_or_default()
}

/// Re-execute the quanta logged between two positions of `pid`, checking that the guest emits
/// exactly the logged outputs. Returns the steps replayed.
fn replay(c: &mut SpiClient<'_>, p: &mut Proc, pid: i32, from: Pos, to: Pos) -> i64 {
    let n = to.steps - from.steps;
    if n <= 0 {
        return 0;
    }
    let sys = i64_array(
        c,
        "select coalesce(array_agg(u.v order by s.first_seq, u.o), '{}')
           from replicant.syscall s, unnest(s.vals) with ordinality as u(v, o)
          where s.pid = $1 and s.first_seq > $2 and s.first_seq <= $3",
        &[a(pid), a(from.sys_seq), a(to.sys_seq)],
    );
    let logged_out = i64_array(
        c,
        "select coalesce(array_agg(u.v order by s.first_seq, u.o), '{}')
           from replicant.output s, unnest(s.vals) with ordinality as u(v, o)
          where s.pid = $1 and s.first_seq > $2 and s.first_seq <= $3",
        &[a(pid), a(from.out_seq), a(to.out_seq)],
    );
    let nsys = sys.len();
    p.feed(sys);
    p.stop_on_block = false;
    let q = p.run(u64::MAX, n as u64, false).unwrap_or_else(|e| error!("replay: {e:#}"));
    p.stop_on_block = true;
    if q.steps != n as u64 || q.outputs != logged_out || q.sys.len() != nsys {
        error!(
            "pid {pid}: replay diverged from the log (steps {} vs {n}, outputs {} vs {}, syscalls {} vs {nsys})",
            q.steps,
            q.outputs.len(),
            logged_out.len(),
            q.sys.len(),
        );
    }
    n
}

/// Rebuild a process from its rows: last page checkpoint, then deterministic replay of the
/// quanta logged since, verified against the output log.
fn rebuild(c: &mut SpiClient<'_>, row: &Row) -> (Hot, i64) {
    let prog = program(c, row.prog_id);
    let mut p = if row.ck_mem_pages == 0 {
        prog.spawn(&row.init_args).unwrap_or_else(|e| error!("spawn: {e:#}"))
    } else {
        let t = c
            .select("select pageno, data from replicant.page where pid = $1", None, &[a(row.pid)])
            .unwrap_or_else(|e| error!("{e}"));
        let mut pages: Vec<(u32, Vec<u8>)> = Vec::with_capacity(t.len());
        for r in t {
            let n: i32 = r.get(1).unwrap().unwrap();
            let d: Vec<u8> = r.get(2).unwrap().unwrap();
            pages.push((n as u32, d));
        }
        prog.restore(row.ck_mem_pages as u32, pages.iter().map(|(n, d)| (*n, d.as_slice())), &row.ck_globals, false)
            .unwrap_or_else(|e| error!("restore: {e:#}"))
    };
    let replayed = replay(c, &mut p, row.pid, row.ck_pos(), row.pos());
    let hot = Hot {
        proc: p,
        run_epoch: row.run_epoch,
        quantum: row.quantum,
        steps: row.steps,
        out_seq: row.out_seq,
        sys_seq: row.sys_seq,
        ck_quantum: row.ck_quantum,
    };
    (hot, replayed)
}

/// Standby: bring this backend's replica of `pid` (owned by another node) up to date with the
/// row. Run it under REPEATABLE READ so the row, its logs and its pages come from one snapshot
/// while the apply worker keeps writing. Returns the steps replayed.
fn follow(c: &mut SpiClient<'_>, pid: i32) -> i64 {
    match read_row(c, pid, false) {
        Some(row) if row.status == "running" => sync_hot(c, &row).0,
        _ => {
            HOT.with(|h| h.borrow_mut().remove(&pid));
            0
        }
    }
}

/// Make this backend's instance of the process match `row`: replay the quanta logged since
/// the instance's position if it is behind on the same history (a standby replica, or an
/// owner that fell behind), otherwise rebuild from the last checkpoint. Valid because a node's
/// proc row never moves back (apply fence), so a position names one history.
/// Returns (steps replayed, rebuilt).
fn sync_hot(c: &mut SpiClient<'_>, row: &Row) -> (i64, bool) {
    let pid = row.pid;
    let t0 = std::time::Instant::now();
    // taken out of the map: if a replay errors, no half-advanced instance is left behind
    let entry = HOT.with(|h| h.borrow_mut().remove(&pid));
    let usable = |h: &Hot| {
        h.quantum >= 0
            && (h.quantum < row.quantum || (h.quantum == row.quantum && h.steps == row.steps))
            && (h.ck_quantum == row.ck_quantum || row.ck_quantum > h.quantum)
    };
    let (hot, replayed, rebuilt) = match entry {
        Some(mut h) if usable(&h) => {
            let mut n = 0;
            if h.ck_quantum != row.ck_quantum {
                // stop exactly at the newer checkpoint and reset the dirty-page shadow there, so
                // that after a takeover the next checkpoint writes every page that differs from
                // the stored ones
                let ck = row.ck_pos();
                let from = h.pos();
                n += replay(c, &mut h.proc, pid, from, ck);
                h.proc.diff();
                (h.steps, h.out_seq, h.sys_seq, h.ck_quantum) = (ck.steps, ck.out_seq, ck.sys_seq, row.ck_quantum);
            }
            let from = h.pos();
            n += replay(c, &mut h.proc, pid, from, row.pos());
            (h.run_epoch, h.quantum, h.steps, h.out_seq, h.sys_seq) =
                (row.run_epoch, row.quantum, row.steps, row.out_seq, row.sys_seq);
            (h, n, false)
        }
        _ => {
            let (h, n) = rebuild(c, &row);
            (h, n, true)
        }
    };
    HOT.with(|h| h.borrow_mut().insert(pid, hot));
    STATS.with(|s| {
        let mut s = s.borrow_mut();
        let ms = t0.elapsed().as_secs_f64() * 1e3;
        if rebuilt {
            s.rebuilds += 1;
            s.replayed_steps += replayed;
            s.rebuild_ms += ms;
        } else if replayed > 0 {
            s.follows += 1;
            s.follow_steps += replayed;
            s.follow_ms += ms;
        }
    });
    (replayed, rebuilt)
}

#[derive(Default)]
struct QResult {
    status: String,
    steps: i64,
    fuel: i64,
    outputs: i64,
    dirty_pages: i64,
    mem_pages: i64,
    checkpoint: bool,
    rebuilt: bool,
    replayed_steps: i64,
}

/// One quantum of `pid` in the caller's transaction.
fn quantum(c: &mut SpiClient<'_>, pid: i32, me: &str) -> QResult {
    let Some(row) = read_row(c, pid, true) else { error!("no process {pid}") };
    let mut res = QResult::default();
    if row.status != "running" {
        res.status = row.status;
        return res;
    }
    if row.owner != me {
        res.status = "not-owner".into();
        return res;
    }
    if !row.lease_ok {
        res.status = "lease-expired".into();
        return res;
    }

    let prog = program(c, row.prog_id);
    let inputs = if prog.imports_input() {
        i64_array(
            c,
            "select coalesce(array_agg(val order by seq), '{}') from
               (select seq, val from replicant.input where pid = $1 and seq > $2 order by seq limit 4096) s",
            &[a(pid), a(row.in_seq)],
        )
    } else {
        Vec::new()
    };
    // Blocked on an empty input queue and still nothing to read: keep the lease, run nothing.
    if row.waiting && inputs.is_empty() {
        c.update(
            "update replicant.proc set lease_until = clock_timestamp() + make_interval(secs => $2),
                    lease_incarnation = pg_postmaster_start_time() where pid = $1",
            None,
            &[a(pid), a(LEASE_MS.get() as f64 / 1000.0)],
        )
        .unwrap_or_else(|e| error!("{e}"));
        res.status = "waiting".into();
        return res;
    }

    let fresh = HOT.with(|h| {
        h.borrow()
            .get(&pid)
            .map(|x| x.run_epoch == row.run_epoch && x.quantum == row.quantum && x.steps == row.steps)
            .unwrap_or(false)
    });
    if !fresh {
        let (replayed, rebuilt) = sync_hot(c, &row);
        res.rebuilt = rebuilt;
        res.replayed_steps = replayed;
    }

    let (q, dirty, globals, pages_data) = HOT.with(|h| {
        let mut h = h.borrow_mut();
        let hot = h.get_mut(&pid).unwrap();
        hot.quantum = -1; // in flight: if anything below errors, the entry no longer matches any row
        hot.proc.feed(inputs);
        let q = hot
            .proc
            .run(row.fuel_per_quantum as u64, u64::MAX, false)
            .unwrap_or_else(|e| error!("pid {pid}: guest trapped: {e:#}"));
        let since = row.quantum + 1 - row.ck_quantum;
        let ck = q.halted
            || (row.checkpoint_every > 0 && since >= row.checkpoint_every as i64)
            || (row.checkpoint_ms > 0 && row.ck_age_ms >= row.checkpoint_ms as f64);
        if ck {
            let dirty = hot.proc.diff();
            let data: Vec<Vec<u8>> = dirty.iter().map(|&n| hot.proc.page(n).to_vec()).collect();
            let g = hot.proc.globals();
            (q, Some(dirty), g, data)
        } else {
            (q, None, Vec::new(), Vec::new())
        }
    });

    let new_quantum = row.quantum + 1;
    let new_steps = row.steps + q.steps as i64;
    let new_out = row.out_seq + q.outputs.len() as i64;
    let new_sys = row.sys_seq + q.sys.len() as i64;
    let new_in = row.in_seq + q.inputs_taken as i64;
    let status = if q.halted { "halted" } else { "running" };
    let waiting = q.blocked;
    let lease = LEASE_MS.get() as f64 / 1000.0;

    // The proc row first, then the log and page rows: a replicated quantum is applied in the
    // same order, so on a node that took the process over, the apply worker hits the proc row
    // (and the apply fence) before any row the local owner also writes. Writing pages first
    // deadlocked the apply worker against the local owner (M2 zombie test).
    let checkpoint = dirty.is_some();
    if let Some(dirty) = &dirty {
        c.update(
            "update replicant.proc set quantum = $2, steps = $3, fuel = $4, out_seq = $5, sys_seq = $6,
                    in_seq = $7, status = $8, lease_until = clock_timestamp() + make_interval(secs => $9), lease_incarnation = pg_postmaster_start_time(),
                    last_run = clock_timestamp(), ts = clock_timestamp(), waiting = $12, run_epoch = epoch,
                    ck_time = clock_timestamp(), ck_quantum = $2, ck_steps = $3, ck_out_seq = $5, ck_sys_seq = $6,
                    ck_mem_pages = $10, ck_globals = $11, pages_written = pages_written + $13, checkpoints = checkpoints + 1
              where pid = $1",
            None,
            &[
                a(pid), a(new_quantum), a(new_steps), a(row.fuel + q.fuel as i64), a(new_out), a(new_sys),
                a(new_in), a(status), a(lease), a(q.mem_pages as i32), a(globals), a(waiting), a(dirty.len() as i64),
            ],
        )
        .unwrap_or_else(|e| error!("{e}"));
    } else {
        c.update(
            "update replicant.proc set quantum = $2, steps = $3, fuel = $4, out_seq = $5, sys_seq = $6,
                    in_seq = $7, status = $8, lease_until = clock_timestamp() + make_interval(secs => $9), lease_incarnation = pg_postmaster_start_time(),
                    last_run = clock_timestamp(), ts = clock_timestamp(), waiting = $10, run_epoch = epoch
              where pid = $1",
            None,
            &[
                a(pid), a(new_quantum), a(new_steps), a(row.fuel + q.fuel as i64), a(new_out), a(new_sys),
                a(new_in), a(status), a(lease), a(waiting),
            ],
        )
        .unwrap_or_else(|e| error!("{e}"));
    }
    if !q.outputs.is_empty() {
        c.update(
            "insert into replicant.output(pid, quantum, first_seq, vals) values ($1, $2, $3, $4)",
            None,
            &[a(pid), a(new_quantum), a(row.out_seq + 1), a(q.outputs.clone())],
        )
        .unwrap_or_else(|e| error!("{e}"));
    }
    if !q.sys.is_empty() {
        c.update(
            "insert into replicant.syscall(pid, quantum, first_seq, vals) values ($1, $2, $3, $4)",
            None,
            &[a(pid), a(new_quantum), a(row.sys_seq + 1), a(q.sys.clone())],
        )
        .unwrap_or_else(|e| error!("{e}"));
    }
    if let Some(dirty) = &dirty {
        if !dirty.is_empty() {
            let nums: Vec<i32> = dirty.iter().map(|&n| n as i32).collect();
            c.update(
                "insert into replicant.page(pid, pageno, data)
                 select $1, n, d from unnest($2::int[], $3::bytea[]) as t(n, d)
                 on conflict (pid, pageno) do update set data = excluded.data",
                None,
                &[a(pid), a(nums), a(pages_data)],
            )
            .unwrap_or_else(|e| error!("{e}"));
        }
    }

    HOT.with(|h| {
        let mut h = h.borrow_mut();
        let hot = h.get_mut(&pid).unwrap();
        hot.run_epoch = row.epoch;
        hot.quantum = new_quantum;
        hot.steps = new_steps;
        hot.out_seq = new_out;
        hot.sys_seq = new_sys;
        if checkpoint {
            hot.ck_quantum = new_quantum;
        }
    });
    STATS.with(|s| s.borrow_mut().quanta += 1);

    res.status = if waiting { "waiting".into() } else { status.into() };
    res.steps = q.steps as i64;
    res.fuel = q.fuel as i64;
    res.outputs = q.outputs.len() as i64;
    res.dirty_pages = dirty.as_ref().map(|d| d.len() as i64).unwrap_or(0);
    res.mem_pages = q.mem_pages as i64;
    res.checkpoint = checkpoint;
    res
}

// ---------------------------------------------------------------------------------------------
// SQL API

#[pg_extern]
fn load_program(name: &str, wasm: Vec<u8>) -> i32 {
    // compile once now so a bad module fails here, not in a worker
    ENGINE.with(|e| Program::new(e, &wasm)).unwrap_or_else(|e| error!("{e:#}"));
    Spi::get_one_with_args::<i32>(
        "insert into replicant.program(name, wasm) values ($1, $2) returning prog_id",
        &[a(name), a(wasm)],
    )
    .unwrap_or_else(|e| error!("{e}"))
    .unwrap()
}

/// Create a process owned by this node. Pages are checkpointed every `checkpoint_every` quanta
/// (1 = state mode, 0 = never by count) and whenever the last checkpoint is `checkpoint_ms` old
/// (0 = never by time); quanta in between are logged and replayed on rebuild.
#[pg_extern]
fn spawn(
    pid: i32,
    prog_id: i32,
    init_args: default!(Vec<i64>, "'{}'"),
    fuel_per_quantum: default!(i64, 1000000),
    checkpoint_every: default!(i32, 1),
    checkpoint_ms: default!(i32, 0),
) -> i32 {
    Spi::run_with_args(
        "insert into replicant.proc(pid, prog_id, init_args, owner, lease_until, fuel_per_quantum, checkpoint_every, checkpoint_ms)
         values ($1, $2, $3, $4, clock_timestamp() + make_interval(secs => $5), $6, $7, $8)",
        &[
            a(pid), a(prog_id), a(init_args), a(node_name()), a(LEASE_MS.get() as f64 / 1000.0),
            a(fuel_per_quantum), a(checkpoint_every), a(checkpoint_ms),
        ],
    )
    .unwrap_or_else(|e| error!("{e}"));
    pid
}

/// Run one quantum of `pid` in the current transaction.
#[pg_extern]
fn step(
    pid: i32,
) -> TableIterator<
    'static,
    (
        name!(status, String),
        name!(steps, i64),
        name!(fuel, i64),
        name!(outputs, i64),
        name!(dirty_pages, i64),
        name!(mem_pages, i64),
        name!(checkpoint, bool),
        name!(rebuilt, bool),
        name!(replayed_steps, i64),
    ),
> {
    let me = node_name();
    let r = Spi::connect_mut(|c| quantum(c, pid, &me));
    TableIterator::once((
        r.status, r.steps, r.fuel, r.outputs, r.dirty_pages, r.mem_pages, r.checkpoint, r.rebuilt,
        r.replayed_steps,
    ))
}

/// Graceful handoff from this node (the owner, holding a live lease) to `target`.
#[pg_extern]
fn handoff(pid: i32, target: &str) -> i32 {
    let me = node_name();
    let epoch = update_returning_i32(
        "update replicant.proc set owner = $3, epoch = epoch + 1, lease_incarnation = null,
                lease_until = clock_timestamp() + make_interval(secs => $4)
          where pid = $1 and owner = $2 and lease_until > now()
            and (lease_incarnation is null or lease_incarnation = pg_postmaster_start_time())
          returning epoch",
        &[a(pid), a(me.as_str()), a(target), a(LEASE_MS.get() as f64 / 1000.0)],
    );
    HOT.with(|h| h.borrow_mut().remove(&pid));
    epoch.unwrap_or_else(|| error!("pid {pid}: not owned by {me} with a live lease"))
}

/// Take ownership (crash takeover). Returns the new epoch, or NULL if the lease is still live
/// (caller retries).
///
/// Without `force`, it waits out the owner's lease. With `force`, it takes over at once. That
/// is safe when the owner replicates to this node synchronously: the apply fence rejects every
/// later write of the old owner for this pid, so none of them is ever acknowledged. Under
/// asynchronous replication, neither form is safe against an owner that is alive but cut off,
/// since it keeps renewing its own lease.
#[pg_extern]
fn acquire(pid: i32, force: default!(bool, false)) -> Option<i32> {
    let me = node_name();
    let epoch = update_returning_i32(
        "update replicant.proc set owner = $2, epoch = epoch + 1,
                lease_until = clock_timestamp() + make_interval(secs => $3), lease_incarnation = pg_postmaster_start_time()
          where pid = $1 and (lease_until <= now() or $4)
          returning epoch",
        &[a(pid), a(me.as_str()), a(LEASE_MS.get() as f64 / 1000.0), a(force)],
    );
    epoch
}

/// Run an UPDATE ... RETURNING one int; None when no row matched.
fn update_returning_i32(sql: &str, args: &[DatumWithOid<'_>]) -> Option<i32> {
    Spi::connect_mut(|c| {
        let t = c.update(sql, Some(1), args).unwrap_or_else(|e| error!("{e}"));
        if t.is_empty() {
            None
        } else {
            t.first().get_one::<i32>().unwrap_or_else(|e| error!("{e}"))
        }
    })
}

/// Per-backend counters: quanta run, rebuilds (cache misses), steps replayed, rebuild time,
/// and standby catch-ups.
#[pg_extern]
fn backend_stats() -> TableIterator<
    'static,
    (
        name!(quanta, i64),
        name!(rebuilds, i64),
        name!(replayed_steps, i64),
        name!(rebuild_ms, f64),
        name!(follows, i64),
        name!(follow_steps, i64),
        name!(follow_ms, f64),
    ),
> {
    let s = STATS.with(|s| s.borrow().clone());
    TableIterator::once((s.quanta, s.rebuilds, s.replayed_steps, s.rebuild_ms, s.follows, s.follow_steps, s.follow_ms))
}

/// Bring this backend's replica of a process owned by another node up to date (what standby
/// workers do continuously). Returns the steps replayed.
#[pg_extern]
fn follow_once(pid: i32) -> i64 {
    Spi::connect_mut(|c| follow(c, pid))
}

/// Drop this backend's hot instances, forcing the next quantum to rebuild from rows.
#[pg_extern]
fn forget() -> i64 {
    HOT.with(|h| {
        let n = h.borrow().len() as i64;
        h.borrow_mut().clear();
        n
    })
}

/// Start `n` background workers. Worker i runs the processes with pid % n = i owned by this node,
/// so each process stays hot in one backend.
#[pg_extern]
fn start_workers(n: i32) -> i32 {
    for i in 0..n {
        BackgroundWorkerBuilder::new(&format!("pg_replicant worker {i}/{n}"))
            .set_type("pg_replicant")
            .set_library("pg_replicant")
            .set_function("pg_replicant_worker_main")
            .set_argument(Some(pg_sys::Datum::from(((n as i64) << 32) | i as i64)))
            .enable_spi_access()
            .set_start_time(BgWorkerStartTime::RecoveryFinished)
            .set_restart_time(None)
            .load_dynamic()
            .unwrap_or_else(|e| error!("starting worker: {e:?}"));
    }
    n
}

/// One worker transaction (REPEATABLE READ if `rr`, so the whole body sees one snapshot). An
/// ERROR inside it is logged and the transaction rolled back instead of killing the worker:
/// dynamic workers are not restarted, and a worker can lose a deadlock or a fence race.
fn worker_txn<R, F: FnOnce() -> R + std::panic::UnwindSafe + std::panic::RefUnwindSafe>(rr: bool, body: F) -> Option<R> {
    unsafe {
        pg_sys::SetCurrentStatementStartTimestamp();
        pg_sys::StartTransactionCommand();
        if rr {
            pg_sys::XactIsoLevel = pg_sys::XACT_REPEATABLE_READ as i32;
        }
        pg_sys::PushActiveSnapshot(pg_sys::GetTransactionSnapshot());
    }
    let r = pgrx::PgTryBuilder::new(move || {
        let r = body();
        unsafe {
            pg_sys::PopActiveSnapshot();
            pg_sys::CommitTransactionCommand();
        }
        Some(r)
    })
    .catch_others(|e| {
        let msg = match &e {
            pg_sys::panic::CaughtError::PostgresError(r) | pg_sys::panic::CaughtError::ErrorReport(r) => r.message().to_string(),
            pg_sys::panic::CaughtError::RustPanic { ereport, .. } => ereport.message().to_string(),
        };
        warning!("pg_replicant worker: {msg} (transaction rolled back, continuing)");
        None
    })
    .execute();
    if r.is_none() {
        unsafe { pg_sys::AbortCurrentTransaction() };
    }
    r
}

#[pg_guard]
#[no_mangle]
pub extern "C-unwind" fn pg_replicant_worker_main(arg: pg_sys::Datum) {
    let v = arg.value() as i64;
    let (n, i) = ((v >> 32) as i32, (v & 0xffff_ffff) as i32);
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGHUP | SignalWakeFlags::SIGTERM);
    let db = WORKER_DB.get().map(|c| c.into_string().unwrap()).unwrap_or_else(|| "os".into());
    BackgroundWorker::connect_worker_to_spi(Some(&db), None);
    log!("pg_replicant worker {i}/{n} started on database {db}");
    let ms = |m: i32| Duration::from_millis(m.max(1) as u64);
    let mut idle = false;
    let mut last_renew: Option<std::time::Instant> = None;
    let mut last_follow: Option<std::time::Instant> = None;
    let mut last_stat: Option<std::time::Instant> = None;
    while BackgroundWorker::wait_latch(Some(Duration::from_millis(if idle { 5 } else { 0 }))) {
        if BackgroundWorker::sighup_received() {
            unsafe { pg_sys::ProcessConfigFile(pg_sys::GucContext::PGC_SIGHUP) };
        }
        let me = match NODE_NAME.get() {
            Some(c) if !c.as_bytes().is_empty() => c.into_string().unwrap(),
            _ => {
                idle = true;
                continue;
            }
        };
        // keep leases of this worker's processes alive even while they wait for input
        if last_renew.map_or(true, |t| t.elapsed() > ms(LEASE_MS.get() / 3)) {
            let me2 = me.clone();
            worker_txn(false, move || {
                Spi::run_with_args(
                    "update replicant.proc set lease_until = clock_timestamp() + make_interval(secs => $4)
                      where owner = $1 and status = 'running' and pid % $2 = $3 and lease_until > now()
                        and (lease_incarnation is null or lease_incarnation = pg_postmaster_start_time())",
                    &[a(me2.as_str()), a(n), a(i), a(LEASE_MS.get() as f64 / 1000.0)],
                )
                .unwrap_or_else(|e| error!("{e}"))
            });
            last_renew = Some(std::time::Instant::now());
        }
        let me2 = me.clone();
        idle = worker_txn(false, move || {
            Spi::connect_mut(|c| {
                let pid = c
                    .update(
                        "select pid from replicant.proc
                          where owner = $1 and status = 'running' and lease_until > now()
                            and (lease_incarnation is null or lease_incarnation = pg_postmaster_start_time())
                            and pid % $2 = $3
                            and (not waiting or exists (select 1 from replicant.input i
                                                         where i.pid = proc.pid and i.seq > proc.in_seq))
                          order by last_run nulls first
                          limit 1 for update skip locked",
                        Some(1),
                        &[a(me2.as_str()), a(n), a(i)],
                    )
                    .unwrap_or_else(|e| error!("{e}"));
                if pid.is_empty() {
                    return true;
                }
                let pid: i32 = pid.first().get_one().unwrap().unwrap();
                quantum(c, pid, &me2);
                false
            })
        })
        .unwrap_or(true); // after an error, back off briefly
        // standby: follow the processes of this worker's share that other nodes own, at most
        // every 2 ms, from one snapshot per pass
        if STANDBY.get() && last_follow.map_or(true, |t| t.elapsed() >= Duration::from_millis(2)) {
            let me2 = me.clone();
            let (replayed, expired) = worker_txn(true, move || {
                Spi::connect_mut(|c| {
                    let t = c
                        .select(
                            "select pid, lease_until <= now() from replicant.proc
                              where owner <> $1 and status = 'running' and pid % $2 = $3",
                            None,
                            &[a(me2.as_str()), a(n), a(i)],
                        )
                        .unwrap_or_else(|e| error!("{e}"));
                    let mut todo: Vec<(i32, bool)> = Vec::with_capacity(t.len());
                    for r in t {
                        todo.push((r.get(1).unwrap().unwrap(), r.get(2).unwrap().unwrap()));
                    }
                    let mut replayed = 0;
                    let mut expired = Vec::new();
                    for (pid, exp) in todo {
                        replayed += follow(c, pid);
                        if exp {
                            expired.push(pid);
                        }
                    }
                    (replayed, expired)
                })
            })
            .unwrap_or((0, Vec::new()));
            last_follow = Some(std::time::Instant::now());
            if replayed > 0 {
                idle = false;
            }
            // failure detection: the owner stopped renewing; take over (see acquire())
            if AUTO_ACQUIRE.get() && !expired.is_empty() {
                worker_txn(false, move || {
                    for pid in expired {
                        if let Some(e) = acquire(pid, false) {
                            log!("pg_replicant worker {i}/{n}: owner's lease on pid {pid} expired, acquired at epoch {e}");
                        }
                    }
                });
                idle = false;
            }
        }
        if last_stat.map_or(true, |t| t.elapsed() >= Duration::from_millis(500)) {
            let s = STATS.with(|s| s.borrow().clone());
            worker_txn(false, move || {
                Spi::run_with_args(
                    "insert into replicant.worker_stat values ($1, $2, $3, $4, $5, $6, $7, clock_timestamp())
                     on conflict (worker) do update set quanta = excluded.quanta, follows = excluded.follows,
                       follow_steps = excluded.follow_steps, follow_ms = excluded.follow_ms,
                       rebuilds = excluded.rebuilds, rebuild_ms = excluded.rebuild_ms, ts = excluded.ts",
                    &[a(i), a(s.quanta), a(s.follows), a(s.follow_steps), a(s.follow_ms), a(s.rebuilds), a(s.rebuild_ms)],
                )
                .unwrap_or_else(|e| error!("{e}"))
            });
            last_stat = Some(std::time::Instant::now());
        }
    }
    log!("pg_replicant worker {i}/{n} exiting");
}

#[cfg(test)]
pub mod pg_test {
    pub fn setup(_options: Vec<&str>) {}
    pub fn postgresql_conf_options() -> Vec<&'static str> {
        vec![]
    }
}

extension_sql!(
    r#"
-- Drive one process from a session: one transaction per quantum. Stops when the process is no
-- longer runnable here, after max_quanta, or after max_secs. Returns quanta run.
create procedure run(p_pid int, max_quanta bigint default 9223372036854775807,
                     max_secs float8 default 1e9, inout quanta bigint default 0)
language plpgsql as $$
declare
  t0 timestamptz := clock_timestamp();
  st text;
begin
  commit;
  loop
    select status into st from replicant.step(p_pid);
    commit;
    exit when st not in ('running', 'waiting');
    if st = 'waiting' then perform pg_sleep(0.002); end if;
    quanta := quanta + 1;
    exit when quanta >= max_quanta;
    exit when extract(epoch from clock_timestamp() - t0) >= max_secs;
  end loop;
  if st not in ('running', 'waiting', 'halted') then
    raise notice 'replicant.run(%): stopped after % quanta: %', p_pid, quanta, st;
  end if;
end $$;
"#,
    name = "run_procedure",
    requires = [step]
);
