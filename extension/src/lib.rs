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
//! that crashes and restarts has lost its lease). Every quantum renews the lease. Another node may take over
//! only after the lease expires (`replicant.acquire`), and every ownership change bumps `epoch`.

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
  checkpoint_every int not null default 1,            -- 1 = state mode, K > 1 = replay mode
  quantum          bigint not null default 0,
  steps            bigint not null default 0,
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
  pages_written    bigint not null default 0,           -- dirty pages written by checkpoints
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
alter table page alter column data set storage external;  -- random data: skip pglz attempts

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
"#,
    name = "schema",
    bootstrap
);

// ---------------------------------------------------------------------------------------------
// per-backend caches: compiled programs and hot process instances

struct Hot {
    proc: Proc,
    epoch: i32,
    quantum: i64,
    steps: i64,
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
    quantum: i64,
    steps: i64,
    fuel: i64,
    out_seq: i64,
    sys_seq: i64,
    in_seq: i64,
    ck_steps: i64,
    ck_out_seq: i64,
    ck_sys_seq: i64,
    ck_mem_pages: i32,
    ck_globals: Vec<u8>,
}

fn lock_row(c: &mut SpiClient<'_>, pid: i32) -> Option<Row> {
    let t = c
        .update(
            "select pid, prog_id, init_args, owner, epoch, (lease_until > now() and (lease_incarnation is null or lease_incarnation = pg_postmaster_start_time())) as lease_ok, status, waiting,
                    fuel_per_quantum, checkpoint_every, quantum, steps, fuel, out_seq, sys_seq, in_seq,
                    ck_steps, ck_out_seq, ck_sys_seq, ck_mem_pages, ck_globals
               from replicant.proc where pid = $1 for update",
            Some(1),
            &[a(pid)],
        )
        .unwrap_or_else(|e| error!("{e}"));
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
        quantum: g!("quantum"),
        steps: g!("steps"),
        fuel: g!("fuel"),
        out_seq: g!("out_seq"),
        sys_seq: g!("sys_seq"),
        in_seq: g!("in_seq"),
        ck_steps: g!("ck_steps"),
        ck_out_seq: g!("ck_out_seq"),
        ck_sys_seq: g!("ck_sys_seq"),
        ck_mem_pages: g!("ck_mem_pages"),
        ck_globals: g!("ck_globals"),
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

/// Rebuild a process from its rows: last page checkpoint, then deterministic replay of the
/// quanta logged since, verified against the output log.
fn rebuild(c: &mut SpiClient<'_>, row: &Row) -> (Proc, i64) {
    let prog = program(c, row.prog_id);
    let mut p = if row.ck_mem_pages == 0 {
        prog.spawn(&row.init_args).unwrap_or_else(|e| error!("spawn: {e:#}"))
    } else {
        let t = c
            .select(
                "select pageno, data from replicant.page where pid = $1",
                None,
                &[a(row.pid)],
            )
            .unwrap_or_else(|e| error!("{e}"));
        let mut pages: Vec<(u32, Vec<u8>)> = Vec::with_capacity(t.len());
        for r in t {
            let n: i32 = r.get(1).unwrap().unwrap();
            let d: Vec<u8> = r.get(2).unwrap().unwrap();
            pages.push((n as u32, d));
        }
        prog.restore(
            row.ck_mem_pages as u32,
            pages.iter().map(|(n, d)| (*n, d.as_slice())),
            &row.ck_globals,
            false,
        )
        .unwrap_or_else(|e| error!("restore: {e:#}"))
    };
    let replay = row.steps - row.ck_steps;
    if replay > 0 {
        let sys = i64_array(
            c,
            "select coalesce(array_agg(u.v order by s.first_seq, u.o), '{}')
               from replicant.syscall s, unnest(s.vals) with ordinality as u(v, o)
              where s.pid = $1 and s.first_seq > $2 and s.first_seq <= $3",
            &[a(row.pid), a(row.ck_sys_seq), a(row.sys_seq)],
        );
        let logged_out = i64_array(
            c,
            "select coalesce(array_agg(u.v order by s.first_seq, u.o), '{}')
               from replicant.output s, unnest(s.vals) with ordinality as u(v, o)
              where s.pid = $1 and s.first_seq > $2 and s.first_seq <= $3",
            &[a(row.pid), a(row.ck_out_seq), a(row.out_seq)],
        );
        let nsys = sys.len();
        p.feed(sys);
        p.stop_on_block = false;
        let q = p.run(u64::MAX, replay as u64, false).unwrap_or_else(|e| error!("replay: {e:#}"));
        p.stop_on_block = true;
        if q.steps != replay as u64 || q.outputs != logged_out || q.sys.len() != nsys {
            error!(
                "pid {}: replay diverged from the log (steps {} vs {}, outputs {} vs {}, syscalls {} vs {})",
                row.pid,
                q.steps,
                replay,
                q.outputs.len(),
                logged_out.len(),
                q.sys.len(),
                nsys
            );
        }
    }
    (p, replay.max(0))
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
    let Some(row) = lock_row(c, pid) else { error!("no process {pid}") };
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
            .map(|x| x.epoch == row.epoch && x.quantum == row.quantum && x.steps == row.steps)
            .unwrap_or(false)
    });
    if !fresh {
        let t0 = std::time::Instant::now();
        let (p, replayed) = rebuild(c, &row);
        STATS.with(|s| {
            let mut s = s.borrow_mut();
            s.rebuilds += 1;
            s.replayed_steps += replayed;
            s.rebuild_ms += t0.elapsed().as_secs_f64() * 1e3;
        });
        res.rebuilt = true;
        res.replayed_steps = replayed;
        HOT.with(|h| {
            h.borrow_mut().insert(pid, Hot { proc: p, epoch: row.epoch, quantum: row.quantum, steps: row.steps })
        });
    }

    let (q, dirty, globals, pages_data) = HOT.with(|h| {
        let mut h = h.borrow_mut();
        let hot = h.get_mut(&pid).unwrap();
        hot.proc.feed(inputs);
        let q = hot
            .proc
            .run(row.fuel_per_quantum as u64, u64::MAX, false)
            .unwrap_or_else(|e| error!("pid {pid}: guest trapped: {e:#}"));
        let every = row.checkpoint_every.max(1) as i64;
        let ck = (row.quantum + 1) % every == 0 || q.halted;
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
    let checkpoint = dirty.is_some();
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
        c.update(
            "update replicant.proc set quantum = $2, steps = $3, fuel = $4, out_seq = $5, sys_seq = $6,
                    in_seq = $7, status = $8, lease_until = clock_timestamp() + make_interval(secs => $9), lease_incarnation = pg_postmaster_start_time(),
                    last_run = clock_timestamp(), ts = clock_timestamp(), waiting = $12,
                    ck_quantum = $2, ck_steps = $3, ck_out_seq = $5, ck_sys_seq = $6,
                    ck_mem_pages = $10, ck_globals = $11, pages_written = pages_written + $13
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
                    last_run = clock_timestamp(), ts = clock_timestamp(), waiting = $10
              where pid = $1",
            None,
            &[
                a(pid), a(new_quantum), a(new_steps), a(row.fuel + q.fuel as i64), a(new_out), a(new_sys),
                a(new_in), a(status), a(lease), a(waiting),
            ],
        )
        .unwrap_or_else(|e| error!("{e}"));
    }

    HOT.with(|h| {
        let mut h = h.borrow_mut();
        let hot = h.get_mut(&pid).unwrap();
        hot.quantum = new_quantum;
        hot.steps = new_steps;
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

/// Create a process owned by this node. checkpoint_every = 1 is state mode, > 1 replay mode.
#[pg_extern]
fn spawn(
    pid: i32,
    prog_id: i32,
    init_args: default!(Vec<i64>, "'{}'"),
    fuel_per_quantum: default!(i64, 1000000),
    checkpoint_every: default!(i32, 1),
) -> i32 {
    Spi::run_with_args(
        "insert into replicant.proc(pid, prog_id, init_args, owner, lease_until, fuel_per_quantum, checkpoint_every)
         values ($1, $2, $3, $4, clock_timestamp() + make_interval(secs => $5), $6, $7)",
        &[
            a(pid), a(prog_id), a(init_args), a(node_name()), a(LEASE_MS.get() as f64 / 1000.0),
            a(fuel_per_quantum), a(checkpoint_every),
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

/// Take ownership after the current owner's lease has expired (crash takeover).
/// Returns the new epoch, or NULL if the lease is still live (caller retries).
#[pg_extern]
fn acquire(pid: i32) -> Option<i32> {
    let me = node_name();
    update_returning_i32(
        "update replicant.proc set owner = $2, epoch = epoch + 1,
                lease_until = clock_timestamp() + make_interval(secs => $3), lease_incarnation = pg_postmaster_start_time()
          where pid = $1 and lease_until <= now()
          returning epoch",
        &[a(pid), a(me.as_str()), a(LEASE_MS.get() as f64 / 1000.0)],
    )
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

/// Per-backend counters: quanta run, rebuilds (cache misses), steps replayed, rebuild time.
#[pg_extern]
fn backend_stats() -> TableIterator<
    'static,
    (name!(quanta, i64), name!(rebuilds, i64), name!(replayed_steps, i64), name!(rebuild_ms, f64)),
> {
    let s = STATS.with(|s| s.borrow().clone());
    TableIterator::once((s.quanta, s.rebuilds, s.replayed_steps, s.rebuild_ms))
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

#[pg_guard]
#[no_mangle]
pub extern "C-unwind" fn pg_replicant_worker_main(arg: pg_sys::Datum) {
    let v = arg.value() as i64;
    let (n, i) = ((v >> 32) as i32, (v & 0xffff_ffff) as i32);
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGHUP | SignalWakeFlags::SIGTERM);
    let db = WORKER_DB.get().map(|c| c.into_string().unwrap()).unwrap_or_else(|| "os".into());
    BackgroundWorker::connect_worker_to_spi(Some(&db), None);
    log!("pg_replicant worker {i}/{n} started on database {db}");
    let mut idle = false;
    let mut last_renew: Option<std::time::Instant> = None;
    while BackgroundWorker::wait_latch(Some(Duration::from_millis(if idle { 20 } else { 0 }))) {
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
        if last_renew.map_or(true, |t| t.elapsed() > Duration::from_millis((LEASE_MS.get() / 3).max(50) as u64)) {
            let me2 = me.clone();
            BackgroundWorker::transaction(move || {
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
        idle = BackgroundWorker::transaction(|| {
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
                        &[a(me.as_str()), a(n), a(i)],
                    )
                    .unwrap_or_else(|e| error!("{e}"));
                if pid.is_empty() {
                    return true;
                }
                let pid: i32 = pid.first().get_one().unwrap().unwrap();
                quantum(c, pid, &me);
                false
            })
        });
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
