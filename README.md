# pg_replicant

`pg_replicant` is a PostgreSQL 17 extension written in Rust (`pgrx` 0.20.1, `wasmtime` 51) that stores the full state of running WebAssembly processes in Postgres rows. Standard Postgres mechanisms—MVCC transactions, write-ahead logging (WAL), and logical replication—provide live migration, crash failover, process fork, and rollback.

It is a working proof of concept, developed and measured on Windows. It is not production software.

![Overview of how pg_replicant maps a running WebAssembly process's mutable globals, 4 KB linear memory pages, outputs, and blocking inputs into PostgreSQL 17 tables on Node A and replicates them one-way to Node B](docs/images/overview.svg)

*A running WebAssembly process commits one quantum per PostgreSQL transaction; one-way logical replication streams those rows to Node B, which can continue the process.*

## Why this project exists

Durable execution engines (workflow runners, agent runtimes, sandboxed job executors) usually build their own storage, checkpointing, scheduling, and failover layers. `pg_replicant` tests how far stock PostgreSQL 17 can go when process state lives directly in relational tables:

- **Atomic state and output.** One scheduling slice (a *quantum*) runs inside one SQL transaction, committing updated registers, dirty memory pages, outputs, and syscall logs together. A replica therefore always sees a consistent prefix of the process history.
- **Logical replication as transport.** Live migration, crash failover, parallel subscriber apply, and process `fork()` all reuse Postgres publications, subscriptions, and PG15+ row filters.
- **Fencing inside Postgres.** Synchronous logical replication combined with a replica-side `BEFORE UPDATE` trigger prevents a live, partitioned old owner from getting any post-takeover commit acknowledged.

The project was built and evaluated in three stages against pre-committed viability criteria ([THRESHOLDS.md](THRESHOLDS.md)):

1. **POC ([REPORT.md](REPORT.md))** — A stack-machine VM in PL/pgSQL to measure commit granularity, WAL volume, replication lag, `fork()`, and PITR rollback.
2. **M1 ([M1_REPORT.md](M1_REPORT.md))** — The `pg_replicant` pgrx extension running real WebAssembly guests, adding 4 KB page checkpoints, replay mode, leases, background workers, and row-filtered subscriber fan-out.
3. **M2 ([M2_REPORT.md](M2_REPORT.md))** — Time-based checkpoints, lz4 page compression by default, the apply-side epoch fence for immediate safe takeover under synchronous replication, and hot standby replay.

## How it works

A guest WebAssembly module exports `init(...)`, `step() -> i32` (`0` = continue, `1` = halted), linear `memory`, and its mutable globals (such as `__stack_pointer`), and imports `env.out(i64)` plus an optional blocking `env.input() -> i64`. Between `step()` calls, the guest's entire state is its linear memory and exported mutable globals.

![Architecture diagram of pg_replicant across Node A and Node B showing sharded background workers, cached hot wasmtime instances, replicant.* tables, row-filtered publications and subscriptions, parallel apply workers with the proc_apply_fence trigger, and hot standby replay](docs/images/architecture.svg)

*Sharded background workers (`pid % n = i`) keep `wasmtime` instances hot while row-filtered subscriptions fan out apply and `proc_apply_fence` guards against stale owners.*

Key concepts:

- **Quantum and fuel.** One *quantum* is one Postgres transaction that calls `step()` until a `fuel_per_quantum` budget (wasmtime fuel, roughly Wasm instructions) is spent, without interrupting mid-step.
- **Checkpointing (state mode vs. replay mode).** In *state mode* (`checkpoint_every = 1`), every quantum diffs linear memory against a shadow copy in 4 KB pages and upserts the dirty pages into `replicant.page`. In *replay mode* (`checkpoint_every > 1` or time-based `checkpoint_ms > 0`), intermediate quanta log only `proc`, `output`, and non-deterministic `syscall` rows; a node rebuilding the process restores the latest page checkpoint and deterministically replays the logged quanta, verifying that replayed outputs match `replicant.output`.
- **Leases and the apply fence.** Each quantum checks that `owner = pg_replicant.node_name`, `lease_until` has not expired, and `lease_incarnation` matches `pg_postmaster_start_time()` (so a crashed-and-restarted node loses its lease immediately). Ownership changes bump `epoch`. On the replica, a `BEFORE UPDATE` trigger (`proc_apply_fence`, `ENABLE REPLICA`) rejects any replicated update with an older `epoch` or `quantum`. Under synchronous replication, rejecting that update prevents the apply worker from acknowledging the commit, blocking the fenced-out owner.
- **Hot standby.** When `pg_replicant.standby = on`, Node B's background workers continuously replay newly replicated quanta into cached wasmtime instances under `REPEATABLE READ` snapshots. After takeover, B continues from its warm instance without rebuilding from `replicant.page`.

### Inside one quantum

Order of operations inside a single SQL transaction (`quantum()` in [extension/src/lib.rs](extension/src/lib.rs)); updating `replicant.proc` first ensures a replica's `proc_apply_fence` trigger fires before touching shared log or page rows:

```mermaid
flowchart TB
    subgraph Prep["Execute (inside SQL transaction)"]
        direction LR
        S1["1. Lock proc FOR UPDATE<br/>Check owner, live lease,<br/>postmaster incarnation"]
        S2["2. Input and hot cache<br/>Read replicant.input,<br/>sync_hot() on miss"]
        S3["3. Run Wasm step()<br/>Spend fuel_per_quantum,<br/>diff 4 KB pages on ckpt"]
        S1 --> S2 --> S3
    end

    subgraph Write["Write order and commit"]
        direction LR
        S4["4. UPDATE proc first<br/>Advance quantum/lease<br/>(apply fence fires first)"]
        S5["5. INSERT logs<br/>output and syscall<br/>bigint[] rows"]
        S6["6. Upsert page rows<br/>Dirty 4 KB pages<br/>(checkpoint quanta only)"]
        S7["7. Cache and COMMIT<br/>Update HOT entry,<br/>commit atomically"]
        S4 --> S5 --> S6 --> S7
    end

    Prep --> Write
```

### Checkpoint and replay

![Diagram showing a timeline of logged quanta between periodic 4 KB page checkpoints in replay mode, and how cold rebuild restores the latest checkpoint and deterministically replays the logged tail while verifying outputs](docs/images/checkpoint-replay.svg)

*Replay mode avoids writing dirty pages on every quantum; rebuilding restores the latest checkpoint and deterministically replays the logged tail.*

### Crash takeover and live-owner fencing

With synchronous replication and hot standby (`pg_replicant.standby = on`), an external failure detector calling `acquire(pid, force => true)` lets Node B continue from its warm instance in 3–4 ms:

```mermaid
sequenceDiagram
    participant A as Node A (Owner, epoch 1)
    participant Rep as Sync Logical Rep (A to B)
    participant B as Node B (Standby, standby = on)
    participant Mon as External Monitor

    loop Normal execution
        A->>Rep: Commit quantum (proc, output, syscall, periodic page)
        Rep->>B: Apply rows and acknowledge commit
        Note over B: Standby worker replays logged<br/>quanta into hot wasmtime copy
    end

    Note over A: Node A crashes<br/>(pg_ctl stop -m immediate)
    Mon->>B: SELECT replicant.acquire(pid, force => true)
    Note over B: Updates proc: owner = B,<br/>epoch 1 to 2, binds B lease
    B-->>Mon: Returns epoch 2
    Note over B: Worker continues from cached<br/>hot instance (no cold rebuild)
    Note over B: First quantum on B commits<br/>3 to 4 ms after acquire
```

If Node A is still alive when Node B takes over, safety depends on **synchronous replication** plus the replica-side `proc_apply_fence` trigger:

```mermaid
sequenceDiagram
    participant A as Node A<br/>(live old owner, epoch 1)
    participant Apply as Node B<br/>apply worker
    participant B as Node B<br/>(new owner, epoch 2)
    participant Mon as External Monitor

    Note over A,B: Depends on synchronous replication<br/>(synchronous_standby_names on A, synchronous_commit = on)

    Mon->>B: SELECT replicant.acquire(pid, force => true)
    Note over B: Updates proc: owner = B,<br/>epoch 1 to 2
    Note over B: Node B continues running<br/>pid under epoch 2

    Note over A: Node A is still alive and<br/>executes next quantum (epoch 1)
    A->>Apply: Stream WAL commit<br/>(UPDATE proc at epoch 1 first)
    Note over A: Node A blocks in SyncRep<br/>waiting for B to acknowledge
    Apply->>B: Attempt UPDATE proc<br/>(epoch 1 vs current epoch 2)
    B--xApply: proc_apply_fence rejects<br/>(epoch 1 older than epoch 2)
    Note over Apply: Apply worker aborts, retries,<br/>never acknowledges commit
    Note over A: Node A stays blocked in SyncRep<br/>(all commits on A freeze)
    Note over A,B: Without sync rep, A would not wait.<br/>Fenced A must be wiped and re-seeded from B
```

## Headline results

All measurements below are from single runs on one Windows 11 laptop (16 logical CPUs, one NVMe disk, both Postgres clusters local with no network latency). Run-to-run throughput noise is an estimated ±20%.

### Throughput and replication lag (M2, time-based checkpoints, lz4 pages)

One process on Node A for 10 s, 1M fuel per quantum, `synchronous_commit = on`, one subscription on Node B ([results/m2_checkpoint.csv](results/m2_checkpoint.csv), [M2_REPORT.md](M2_REPORT.md)):

| Guest | Workload profile | Checkpoint policy | Throughput (Wasm instr/s) | WAL / quantum | Replication lag p50 / p99 |
|---|---|---|---|---|---|
| `interp` | Small state (1,088 KB), chatty output | every 1000 ms | 1.16 G/s (M1 peak: 1.24 G/s, 38% of native JIT) | 7.5 KB | 0.56 / 1.0 ms |
| `compress` | 1.7 MB state, sequential LZ77 writes | every 250 ms | 3.96 G/s (M1 lz4 K=100: 3.3 G/s, 24% of native JIT) | 1.0 KB | 0.19 / 3.8 ms |
| `churn` | 12 MB heap, scattered BTreeMap churn | every 1000 ms | 1.82 G/s (25% of native JIT, up from 2.7% in M1) | 1.3 KB | 0.22 / 70 ms |

![Dual bar chart of churn throughput in quanta per second and WAL per quantum in KB on a logarithmic scale across four checkpoint policies from results/m2_checkpoint.csv](docs/images/checkpoint-policy-chart.svg)

*Checkpoint policy impact on `churn` (12 MB heap, `lz4` pages, single 10 s runs on one laptop; [results/m2_checkpoint.csv](results/m2_checkpoint.csv)).*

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
