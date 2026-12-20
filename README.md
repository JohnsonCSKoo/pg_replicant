# pg_replicant

`pg_replicant` is a PostgreSQL 17 extension that keeps the entire state of a running WebAssembly program—its memory, progress, inputs, and outputs—inside ordinary Postgres tables. As the program runs on Machine A, Postgres copies that state to Machine B. If Machine A dies, Machine B continues the program from the last saved point. The same mechanism lets you move a running program to another machine on purpose or fork a copy of it.

The programs are WebAssembly programs, not arbitrary operating-system processes. This is a working proof of concept (developed and measured on Windows), not production software.

![High-level diagram showing a WebAssembly program running on Machine A, saving its state in Postgres, Postgres copying that state one-way to Machine B, and Machine B continuing the program on crash, move, or fork](docs/images/big-picture.svg)

*A WebAssembly program saves its state into Postgres on Machine A; Postgres copies it one-way to Machine B, which can continue the program.*

## Why this project exists

Systems that run durable, long-lived programs—such as workflow runners, agent runtimes, and sandboxed job executors—usually build their own storage, checkpointing, replication, and failover layers. `pg_replicant` tests how far stock PostgreSQL 17 can go on its own:

- **One database transaction keeps everything in sync.** Each slice commits everything needed to resume it together, so Machine B always sees a consistent point to resume from.
- **Standard Postgres replication moves and forks programs.** Planned handoff, crash recovery, and forking a copy of a running program all reuse Postgres's built-in replication instead of custom network protocols.
- **Safe takeover against a half-dead machine.** With synchronous replication enabled, Postgres on Machine B can refuse further updates from an old Machine A so two copies cannot both keep running.

The project was built and evaluated in three stages against pre-committed viability criteria ([THRESHOLDS.md](THRESHOLDS.md)):

1. **POC ([REPORT.md](REPORT.md))** — A small virtual machine written directly in SQL to measure save frequency, replication lag, forking, and point-in-time rollback.
2. **M1 ([M1_REPORT.md](M1_REPORT.md))** — The `pg_replicant` Rust extension running real WebAssembly programs, adding periodic memory snapshots, replay, leases, and background workers.
3. **M2 ([M2_REPORT.md](M2_REPORT.md))** — Time-based compressed memory snapshots, immediate safe takeover under synchronous replication, and hot standby replay.

## How it works

A WebAssembly program runs on **Machine A**. Instead of keeping its state only in RAM, `pg_replicant` saves everything needed to resume—memory, progress, inputs, and outputs—in Postgres, and Postgres copies those rows one-way from Machine A to **Machine B**.

### 1. Run, save, copy, repeat

Machine A runs the program in short slices (called *quanta*). At the end of each slice, Machine A saves the updated state and outputs in a single Postgres transaction, and Postgres copies that transaction to Machine B. To avoid writing all of memory every time, `pg_replicant` saves compressed memory snapshots (*checkpoints*) periodically and logs only small step records in between; another machine can restore the latest snapshot and replay the logged steps since then.

![Three-step loop diagram showing Machine A running a short slice of a WebAssembly program, saving state and outputs in one Postgres transaction, Postgres copying the changes one-way to Machine B, and repeating](docs/images/save-loop.svg)

*Each slice commits in one transaction; periodic memory snapshots plus small step logs keep replication fast.*

### 2. Moving, forking, or surviving a crash

Because Machine B holds a copy of the program's state, you can hand a running program over to B on purpose, or copy its state to fork a second independent run.

When Machine A crashes unexpectedly, Machine B does **not** notice instantly on its own:

- **With an outside monitor (fast path):** An external failure detector notices that A is gone and tells B to take over immediately. If B has been replaying incoming updates continuously in the background (*hot standby*), it continues the program 3–4 ms after being told (~0.2 s after the crash in the tests, where a script told B right away; a real monitor adds its own detection time). Without hot standby (*cold rebuild*), B first restores the latest snapshot and replays the logged steps since then.
- **With built-in timeouts (slow path):** Machine A periodically renews a time-limited ownership *lease* (10 seconds in the tests). If automatic takeover is switched on (it is off by default), B takes over once that lease expires (~10 s).

![Three-stage diagram showing before, crash, and after when Machine A dies: before, A runs and copies state to B; on crash, an outside monitor tells B to take over or a 10-second lease expires; after, B continues the program from the last saved point](docs/images/crash-takeover.svg)

*Fast failover relies on an outside monitor telling Machine B to take over; the built-in lease route waits 10 seconds in the tests.*

### 3. What if Machine A is not really dead?

Sometimes Machine A is still running—for example, cut off by a network glitch—when Machine B takes over. Two copies of the same program must not both carry on.

With **synchronous replication** enabled, Machine A cannot consider a save finished until Machine B acknowledges it. Once B takes over, B refuses any further updates from A and never acknowledges them, so every save on A freezes, including those of its other programs, while B continues safely. (Afterward, the fenced-out Machine A must be wiped and re-seeded from B; replication only runs from A to B.)

Both guarantees—that nothing acknowledged is lost and that an old owner cannot keep making progress—hold **only with synchronous replication**. Without it, Machine A does not wait for Machine B.

![Diagram showing Machine A still alive sending an outdated update after Machine B takes over, Machine B refusing it without sending an OK so Machine A freezes while Machine B carries on safely, noting that synchronous replication is required](docs/images/split-brain-block.svg)

*Synchronous replication lets Machine B block a still-running Machine A from getting any post-takeover save acknowledged.*

> **Want the technical details?** See [Architecture and implementation](docs/architecture.md) for the exact table mapping, sharded background workers, per-quantum transaction write order, checkpoint-and-replay mechanics, checkpoint-policy benchmarks, and detailed takeover and fencing sequences.

## Headline results

All measurements below are from single runs on one Windows 11 laptop (16 logical CPUs, one NVMe disk, both Postgres clusters local with no network latency). Run-to-run throughput noise is an estimated ±20%.

### Throughput and replication lag (M2, time-based checkpoints, lz4 pages)

One process on Node A for 10 s, 1M fuel per quantum (the per-slice instruction budget), `synchronous_commit = on`, one subscription on Node B ([results/m2_checkpoint.csv](results/m2_checkpoint.csv), [M2_REPORT.md](M2_REPORT.md); see [Checkpoint and replay](docs/architecture.md#checkpoint-and-replay) for the checkpoint-policy comparison chart):

| Guest | Workload profile | Checkpoint policy | Throughput (Wasm instr/s) | WAL / quantum | Replication lag p50 / p99 |
|---|---|---|---|---|---|
| `interp` | Small state (1,088 KB), chatty output | every 1000 ms | 1.16 G/s (M1 peak: 1.24 G/s, 38% of native JIT) | 7.5 KB | 0.56 / 1.0 ms |
| `compress` | 1.7 MB state, sequential LZ77 writes | every 250 ms | 3.96 G/s (M1 lz4 K=100: 3.3 G/s, 24% of native JIT) | 1.0 KB | 0.19 / 3.8 ms |
| `churn` | 12 MB heap, scattered BTreeMap churn | every 1000 ms | 1.82 G/s (25% of native JIT, up from 2.7% in M1) | 1.3 KB | 0.22 / 70 ms |

### Failover latency (M2, synchronous replication, 4 row-filtered subscriptions)

Three guests running concurrently under 4 workers on A, killed with `pg_ctl stop -m immediate` after 3 s ([results/m2_takeover.csv](results/m2_takeover.csv), [M2_REPORT.md](M2_REPORT.md)):

| Scenario | Takeover path | First B quantum after crash | First B quantum after `acquire` | Output match |
|---|---|---|---|---|
| `lease-cold` (M1 path) | Wait out 10 s lease, cold rebuild | 10,198–10,303 ms | 65–180 ms | 3/3 PASS |
| `force-cold` | `acquire(pid, force => true)`, cold rebuild | 274–357 ms | 73–157 ms | 3/3 PASS |
| `force-hot` | `acquire(pid, force => true)`, hot standby | **212 ms** | **3.0–3.9 ms** | 3/3 PASS |
| `auto-hot` | Standby detects expired 10 s lease | 10,050–10,054 ms | 6–11 ms | 3/3 PASS |

In `force-hot`, almost all of the 212 ms is `pg_ctl` shutdown and test `psql` round-trips; B itself runs its next quantum 3–4 ms after acquiring ownership.

![Logarithmic-scale bar chart comparing crash failover latency after crash and after acquire across lease-cold, force-cold, force-hot, and auto-hot scenarios for three concurrent guests from results/m2_takeover.csv](docs/images/takeover-latency-chart.svg)

*Takeover latency across the four crash scenarios on a log scale, showing min–max ranges across `interp`, `compress`, and `churn` (single runs on one laptop; [results/m2_takeover.csv](results/m2_takeover.csv)).*

### Correctness

On the final code of each stage, every takeover, migration and fork case produced output byte-identical (`md5`) to an uninterrupted run: live migration (`handoff`), crash takeover under synchronous replication with live client inputs, fencing of a restarted owner, deliberate split-brain against a still-running owner (zombie test), process `fork()` via row-filtered publications, and (in the POC) cluster-wide PITR rollback. The exception is the POC's unfenced split-brain case, which halted replication with a duplicate-key error, as [REPORT.md](REPORT.md) describes.

## Honest limits and caveats

- **Not production-ready; Windows-only setup.** All builds, scripts, and measurements are on Windows. `extension/vendor/pgrx` carries a local patch for a pgrx 0.20.1 Windows/MSVC compile bug (`CHECK_FOR_INTERRUPTS`), and the shell scripts rely on Git Bash, `cygpath`, and PowerShell `Start-Process`. Linux support has not been tested or verified.
- **Deterministic Wasm guests only.** Native OS processes cannot be represented this way; guests must conform to the `init`/`step`/`env.out`/`env.input` ABI so state is externalised at step boundaries.
- **The lease alone does not prevent split-brain.** An owner renews its own lease. Under asynchronous replication, an owner that is alive but cut off from B keeps renewing and running while B sees the lease expire and takes over. **Only synchronous replication plus the apply-side epoch fence makes takeover safe.** Under asynchronous replication, the lease is only a failure detector.
- **Fencing one process freezes all commits on the old owner.** When B's apply fence rejects a stale update, the synchronous subscription stops acknowledging, which blocks every commit on A—not just the fenced process.
- **A fenced-out node has diverged and must be re-seeded.** In Postgres, cancelling a `SyncRep` wait (by terminating backends or resetting `synchronous_standby_names`) makes the local commit visible on A. The old owner must be wiped and re-seeded from B, never resumed or read as current. There is no automatic re-seeding or B-to-A role reversal.
- **Fast takeover requires an external failure detector.** Automatic lease expiry (`pg_replicant.auto_acquire`) cannot be faster than the lease duration, which must exceed worst-case commit/fsync stalls (up to 9–12 s on the test laptop, so tests use a 10 s lease). Getting the ~200 ms takeover requires an external monitor calling `replicant.acquire(pid, force => true)`.
- **Hot standby costs replica CPU.** B replays everything A computes—up to roughly one replica CPU core per primary core in the worst case (measured at 1.9 s of B CPU per 3 s of A work across three guests, about half a core for `interp` and a quarter of a core for `compress` and `churn`).
- **Single-laptop measurements and volatile disk cache.** All benchmarks are single runs with both clusters on one host and one NVMe drive. The POC measured `open_datasync` (Windows default) at 28 µs/op (volatile write cache) versus `fsync` at 2.0 ms/op. The ±20% noise figure for `quanta/s` is an estimate, not a measured confidence interval.
- **No `O(dirty)` memory tracking.** Checkpoints diff the full linear memory against a shadow copy (`O(heap size)`). That measured 80 ms for a 1 GB heap (~8% of a core at 1 s checkpoints) and is deferred until heaps exceed ~1 GB.

## Requirements

- **OS & shell:** Windows with Git Bash (and PowerShell available for detaching Postgres via `Start-Process`).
- **PostgreSQL 17:** Installed locally (default `C:\Program Files\PostgreSQL\17`; override with `PGSRC` when building and `PGBIN` when running scripts). `build_ext.sh` copies `bin`, `lib`, `include`, and `share` into `./pgdist` so Program Files stays untouched.
- **Rust:** Stable toolchain (MSVC target) with the `wasm32-unknown-unknown` target installed (`rustup target add wasm32-unknown-unknown`).
- **Visual Studio / Build Tools:** C++ workload (MSVC + Windows SDK headers; `build_ext.sh` locates `vcvars64.bat`, overridable via `VCVARS`).
- **7-Zip:** Expected at `C:\Program Files\7-Zip\7z.exe` (used by `build_ext.sh` to unpack LLVM 18.1.8 into `./tools`).
- **Node.js:** Used for the plain-JS baseline (`baseline/vm.js`) and `interp` output cross-checks.
- **Automatically fetched by `build_ext.sh`:** LLVM 18.1.8 (into `./tools`) and `cargo-pgrx` 0.20.1.
- **Ports and disk:** Local ports `5433` (node A), `5434` (node B), and `5435` (PITR rollback node R) must be free. Each full run writes tens of GB of WAL under `./data`, and the WAL archive is never pruned: repeated runs reached 116 GB on the test machine. `scripts/teardown.sh` removes it.

## Build and run

All commands below run from the repository root in Git Bash.

> **These scripts are destructive to their own clusters.** `setup.sh` (and so `run_all.sh`) wipes and recreates `./data`. `m1_init.sh`, and every M1 and M2 test or cluster benchmark script that calls it, drops and recreates the extension, including all process state.

### Build the guests and install the extension

```bash
# If clusters A/B are already running, stop them first (Windows locks the loaded DLL)
bash scripts/build_ext.sh          # compiles guests/*.wasm and installs pg_replicant into ./pgdist (~15 min first run)
bash scripts/setup.sh              # initdb + start clusters A (port 5433) and B (port 5434) under ./data
```

### Initialize the extension and run suites

```bash
# Create extension, publications/subscriptions, and load the 4 guest programs (prog_id 1..4)
bash scripts/m1_init.sh            # SUBS=4 bash scripts/m1_init.sh for 4 row-filtered subscriptions

# Run individual stage suites:
bash scripts/m1_correctness.sh     # M1 correctness (also 7/7 regression on M2 code; crashes/restarts A)
bash scripts/m1_bench.sh           # M1 efficiency (uncompressed pages)
bash scripts/m2_takeover.sh        # M2 takeover & zombie fence tests (~8 min; crashes/restarts A)
bash scripts/m2_checkpoint.sh      # M2 count vs. time checkpoint policy (~4 min)
cargo run --release -p replicant-bench -- guests/target/wasm32-unknown-unknown/release 2
cargo run --release -p replicant-bench -- diffcost

# Or reproduce all three stages end-to-end (POC ~15 min, M1 ~20 min, M2 ~15 min):
bash scripts/run_all.sh

# Stop clusters A, B, R and delete ./data (including WAL archives):
bash scripts/teardown.sh
```

### Minimal SQL session example

Assuming `m1_init.sh` has created the extension on nodes A and B and loaded `interp` as `prog_id = 1`. That script sets up asynchronous replication; see the safety note below before using `acquire(force => true)`.

```sql
-- On node A (pg_replicant.node_name = 'A'):
-- Spawn pid 1 (effectively endless), 1M fuel/quantum, time-based checkpoints every 1000 ms
SELECT replicant.spawn(1, 1, '{1000000000000000}', 1000000, 0, 1000);

-- Run one quantum in a single transaction, or drive continuously in a loop:
SELECT * FROM replicant.step(1);
CALL replicant.run(1, max_quanta => 10);

-- Or let background workers schedule all processes owned by this node:
SELECT replicant.start_workers(4);

-- Graceful handoff to node B:
SELECT replicant.handoff(1, 'B');

-- On node B, once the handoff has replicated:
CALL replicant.run(1, max_quanta => 10);
```

If A crashes instead of handing off, take the process over from B:

```sql
SELECT replicant.acquire(1);                 -- NULL until A's lease has expired
SELECT replicant.acquire(1, force => true);  -- immediate
CALL replicant.run(1, max_quanta => 10);
```

Either form is safe against an owner that may still be alive only under synchronous replication. [scripts/m2_takeover.sh](scripts/m2_takeover.sh) shows the required `synchronous_standby_names` and subscription settings.

## Main SQL API, schema, and settings

The extension installs into the fixed schema `replicant` (`relocatable = false`, `superuser = true`, `trusted = false`).

### Schema objects

| Object | Kind | Purpose |
|---|---|---|
| `replicant.program` | table | Compiled Wasm binaries (`prog_id`, `name`, `wasm`). |
| `replicant.proc` | table | One row per process: ownership (`owner`, `epoch`, `lease_until`, `lease_incarnation`), checkpoint config (`fuel_per_quantum`, `checkpoint_every`, `checkpoint_ms`), execution counters (`quantum`, `run_epoch`, `steps`, `fuel`, `out_seq`, `sys_seq`, `in_seq`), and last checkpoint metadata (`ck_*`). |
| `replicant.page` | table | 4 KB linear-memory pages `(pid, pageno, data)`, with `lz4` TOAST compression by default. |
| `replicant.output` | table | Process outputs, one `bigint[]` row per quantum `(pid, quantum, first_seq, vals)`. |
| `replicant.output_flat` | view | Unnests `replicant.output` to `(pid, seq, quantum, val)`. |
| `replicant.input` | table | Client input queue `(pid, seq, val)` with `val >= 0`, read by `env.input()`. |
| `replicant.syscall` | table | Logged `env.input()` return values (including `-1`), one `bigint[]` row per quantum. |
| `replicant.worker_stat` | table | Local per-worker counters (quanta, standby follows, rebuilds). Not replicated. |
| `proc_apply_fence` | trigger | `BEFORE UPDATE ON replicant.proc` (`ENABLE REPLICA`) calling `replicant.apply_fence()`; raises an error if a replicated update moves `epoch` or `quantum` backwards. |

### SQL functions and procedures

Signatures and defaults come directly from [extension/src/lib.rs](extension/src/lib.rs):

| Function / Procedure | Returns | Purpose |
|---|---|---|
| `replicant.load_program(name text, wasm bytea)` | `int` | Validates/compiles a Wasm module and stores it in `replicant.program`; returns `prog_id`. |
| `replicant.spawn(pid int, prog_id int, init_args bigint[] DEFAULT '{}', fuel_per_quantum bigint DEFAULT 1000000, checkpoint_every int DEFAULT 1, checkpoint_ms int DEFAULT 0)` | `int` | Creates a process owned by `pg_replicant.node_name`; returns `pid`. |
| `replicant.step(pid int)` | table (`status`, `steps`, `fuel`, `outputs`, `dirty_pages`, `mem_pages`, `checkpoint`, `rebuilt`, `replayed_steps`) | Runs one quantum in the caller's transaction. |
| `CALL replicant.run(p_pid int, max_quanta bigint DEFAULT 9223372036854775807, max_secs float8 DEFAULT 1e9, INOUT quanta bigint DEFAULT 0)` | procedure (`INOUT quanta`) | Loops `replicant.step()` with one `COMMIT` per quantum until halted, fenced, or limit reached. |
| `replicant.handoff(pid int, target text)` | `int` | Graceful transfer from this owner (with live lease) to `target`; bumps `epoch`, drops local cache, returns new `epoch`. |
| `replicant.acquire(pid int, force bool DEFAULT false)` | `int` (nullable) | Crash/failover takeover; returns new `epoch`, or `NULL` when `force = false` and the lease is still live. |
| `replicant.start_workers(n int)` | `int` | Launches `n` dynamic background workers; worker `i` handles `pid % n = i`. |
| `replicant.follow_once(pid int)` | `bigint` | Brings the calling backend's cached replica of another node's process up to date; returns steps replayed. |
| `replicant.backend_stats()` | table (`quanta`, `rebuilds`, `replayed_steps`, `rebuild_ms`, `follows`, `follow_steps`, `follow_ms`) | Counters for the current backend. |
| `replicant.forget()` | `bigint` | Evicts the current backend's cached hot instances; returns count evicted. |

### Configuration settings (GUCs)

| Setting | Type | Default | Context | Purpose |
|---|---|---|---|---|
| `pg_replicant.node_name` | string | unset (`NULL`) | `SUSET` | Name of this node; required by SQL API functions (workers idle if unset). |
| `pg_replicant.lease_ms` | int (`100`–`3600000`) | `3000` | `SIGHUP` | Lease duration (ms) granted/renewed on each quantum. (`scripts/m1_init.sh` sets `10000`.) |
| `pg_replicant.database` | string | `'os'` | `SIGHUP` | Database that background workers connect to. |
| `pg_replicant.standby` | bool | `off` | `SIGHUP` | Background workers replay other nodes' processes (`pid % n = i`) to keep hot replicas. |
| `pg_replicant.auto_acquire` | bool | `off` | `SIGHUP` | Standby workers automatically call `acquire(pid, false)` once an owner's lease expires (requires `pg_replicant.standby = on`; safe only under synchronous replication). |

> **Code defaults vs. recommended M2 configuration:** `spawn()` still defaults to `checkpoint_every = 1, checkpoint_ms = 0` (state mode) and `pg_replicant.standby` defaults to `off`. Based on M2 measurements, the recommended setup is `checkpoint_every = 0`, `checkpoint_ms` between `250` and `1000`, `lz4` page compression (already the schema default), row-filtered subscriptions (`SUBS = 4`), synchronous replication (`synchronous_commit = on` on both primary and subscriptions), and `pg_replicant.standby = on` on the replica.

## Repository layout

| Path | Contents |
|---|---|
| [docs/architecture.md](docs/architecture.md) | Detailed architecture, table mapping, per-quantum transaction flow, checkpoint and replay, and takeover/fencing sequences. |
| [extension/](extension/) | The `pg_replicant` extension (`pgrx` 0.20.1, PG17; [extension/src/lib.rs](extension/src/lib.rs); `vendor/pgrx` carries the Windows/MSVC fix). |
| [crates/replicant-core/](crates/replicant-core/src/lib.rs) | Wasm executor (`wasmtime` 51): fuel-bounded quanta, 4 KB shadow-copy page diffing, snapshot/restore, blocking `env.input()` syscall log. |
| [crates/replicant-bench/](crates/replicant-bench/src/main.rs) | Standalone native-speed dirty-rate and restore-determinism benchmark, plus `diffcost` mode. |
| [guests/](guests/) | Four Rust-to-`wasm32-unknown-unknown` guest programs: `interp`, `compress`, `churn`, `accum`. |
| [sql/schema.sql](sql/schema.sql) | Stage 0 POC: PL/pgSQL stack-machine VM tables, `vm_exec`, `vm_run`, `vm_spawn`. |
| [baseline/vm.js](baseline/vm.js) | The POC stack-machine VM in plain JavaScript (throughput and output baseline). |
| [scripts/](scripts/) | Build, cluster setup, correctness tests, and benchmarks (`run_all.sh` runs all stages). |
| [results/](results/) | Raw CSV and text outputs behind all three reports. |
| [LICENSE](LICENSE) | Apache License 2.0. |
| [THRESHOLDS.md](THRESHOLDS.md) | Viability criteria fixed before any measurement. |
| [REPORT.md](REPORT.md) | Stage 0 POC report (PL/pgSQL VM). |
| [M1_REPORT.md](M1_REPORT.md) | Milestone 1 report (`pg_replicant` extension and dirty-rate findings). |
| [M2_REPORT.md](M2_REPORT.md) | Milestone 2 report (time-based checkpoints, apply fence, hot standby). |

## License

Licensed under the [Apache License 2.0](LICENSE). The vendored copy of pgrx in [extension/vendor/pgrx](extension/vendor/pgrx) is MIT-licensed by its authors.
