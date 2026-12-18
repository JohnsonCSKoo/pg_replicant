# Milestone 1: the `pg_replicant` extension

> **Correction from M2 ([M2_REPORT.md](M2_REPORT.md)):** One claim in this report was wrong. **The lease alone does not make takeover safe against an owner that is alive but cut off.** Because the owner renews its own lease, a partitioned owner keeps running while B sees the lease expire and takes over. Only synchronous replication (together with M2's apply-side epoch fence) stops split-brain; under asynchronous replication, the lease is only a failure detector.

## Verdict

**M1 passes, with the expected dirty-memory caveat.** The `pg_replicant` pgrx extension runs real WebAssembly programs whose entire state lives in Postgres rows. Every correctness case—live migration, crash takeover under synchronous replication, fencing of a restarted node, and `fork()`—produced output byte-identical to an uninterrupted run across all four guest programs and both checkpoint modes.

Throughput depends directly on how fast a guest dirties memory, matching the POC's prediction:

| Guest | Workload profile | Best throughput through Postgres (share of native JIT) | Replication lag p50 / p99 |
|---|---|---|---|
| `interp` | Small state, chatty output | 1.24 G Wasm instr/s (**38%**) | 0.6 / 1.0 ms |
| `compress` | 1.7 MB state, sequential writes | 3.3 G instr/s (**24%**, lz4 pages) | 0.2 / 15 ms |
| `churn` | 12 MB heap, scattered allocation | 200 M instr/s (**2.7%**) | 96 / 150 ms |

The risk flagged in [REPORT.md](REPORT.md) materialized immediately: at native JIT speed, `churn` dirties **3.6 GB/s** of pages, roughly 36x what a single subscriber can apply. Following the POC's pivot rule, M1 adds **replay mode**—logging each quantum's metadata, outputs, and non-deterministic syscall results while checkpointing dirty pages only every `K` quanta. Replay mode raises `churn` from 8 to 200 quanta/s and cuts WAL per quantum from 3.6 MB to 137 KB.

M1 also uncovered and fixed three bottlenecks that the PL/pgSQL POC could not expose:

- one output row per emitted value saturating subscriber apply rate;
- a single apply worker saturating under multiple primary background workers;
- leases shorter than worst-case Windows checkpoint fsync stalls.

**Recommendation:** Proceed as a durable runtime for interpreter-like and moderate-memory workloads (agents, workflows, sandboxed jobs). Allocation-heavy programs work but remain slow until M2's checkpoint and takeover improvements land. Do not pursue full-speed native OS processes.

## What was built

| Component | Location | Summary |
|---|---|---|
| Guest programs | [guests/](guests/) | Four Rust crates compiled to `wasm32-unknown-unknown` (`interp`, `compress`, `churn`, `accum`). Contract: export `init(...)` and `step() -> i32`; import `env.out(i64)` and optionally `env.input() -> i64`. Between `step()` calls, all state is linear memory plus exported mutable globals (`__stack_pointer`). |
| `replicant-core` | [crates/replicant-core/src/lib.rs](crates/replicant-core/src/lib.rs) | `wasmtime` 51 executor. Fuel-bounded quanta (where *fuel* approximates Wasm instructions) that never interrupt mid-step, 4 KB dirty-page diffing against a shadow copy, snapshot/restore, and blocking `env.input()` with full return-value logging. |
| `replicant-bench` | [crates/replicant-bench/src/main.rs](crates/replicant-bench/src/main.rs) | Standalone native-speed dirty-rate benchmark and checkpoint/restore determinism checker. |
| `pg_replicant` | [extension/src/lib.rs](extension/src/lib.rs) | `pgrx` 0.20.1 extension for PostgreSQL 17. Tables `program`, `proc`, `page`, `output`, `input`, `syscall`; SQL API `load_program()`, `spawn()`, `step()`, `run()`, `handoff()`, `acquire()`, `start_workers()`, `backend_stats()`, `forget()`; dynamic background workers. |

### Key design choices

- **One quantum = one transaction.** Each quantum locks the `proc` row, checks the ownership fence, runs `step()` until `fuel_per_quantum` is exhausted, and atomically writes the updated `proc` row, one array row to `output` and `syscall` (when non-empty), and dirty `page` rows on checkpoint quanta.
- **Hot per-backend instances.** Each backend caches live `wasmtime` instances keyed by `(pid, epoch, quantum, steps)`. On any mismatch (new backend, handoff, or writes from another node), it *rebuilds*: restores linear memory from the latest `page` checkpoint and deterministically replays all logged quanta since then, verifying that replayed outputs match `output` (failing with `"replay diverged"` otherwise).
- **State mode vs. replay mode.** `checkpoint_every = 1` (*state mode*) writes dirty pages every quantum. `checkpoint_every = K` (*replay mode*) writes pages every `K` quanta, checkpointing the union of all pages dirtied since the previous checkpoint.
- **Lease-based fencing (see correction at top).** A quantum runs only if:
  1. `owner = pg_replicant.node_name`,
  2. `lease_until` has not expired, and
  3. `lease_incarnation` matches `pg_postmaster_start_time()` (so a node that crashes and restarts loses its lease).

  `handoff()` transfers ownership to a named target with an unbound lease (`lease_incarnation = NULL`) that the target binds on its first quantum. `acquire()` takes ownership only after `lease_until` passes. Every ownership change bumps `epoch`.
- **Blocking input.** When `env.input()` sees an empty queue, it returns `-1`, ends the quantum, and marks the process `waiting`. Subsequent polls while no new input exists perform only a lease-renewing `UPDATE`—no guest execution and no syscall log row.
- **Background workers.** `start_workers(n)` launches `n` dynamic workers. Worker `i` serves `pid % n = i` so instances stay hot in one backend, and periodically renews leases.

## Correctness

References are uninterrupted state-mode runs on A ([results/m1_correctness.txt](results/m1_correctness.txt)). `interp`'s output `md5` matches the plain-JS VM from the POC.

| Case | What happened | Result |
|---|---|---|
| Live migration, state mode (`K=1`) | `handoff(20, 'B')` during A's `run()` (quantum 19). A's next quantum returned `not-owner`. B rebuilt from pages in 5 ms and finished. Replication stayed on throughout. | Identical, **PASS** |
| Live migration, replay mode (`K=10` / `K=100`) | Handed off at quanta 260 and 484. At `K=100`, B restored the last checkpoint and **replayed 22,074 logged steps** in 16.8 ms. | Identical, **PASS** |
| Crash under sync replication, replay mode (`K=10`) | `pg_ctl stop -m immediate` killed A while `churn` ran and a client streamed inputs to `accum`. B disabled its subscription and `acquire()` succeeded 10.1 s later (the 10 s lease). B replayed 2,355 steps for `churn` and 18 for `accum`; the client re-sent unseen inputs. | Both identical, **PASS** |
| Zero loss | With `synchronous_standby_names` set and subscription `synchronous_commit = on`, A's local state after restart matched B. An earlier run showed A one quantum ahead (committed locally, never acknowledged—the standard sync-replication in-doubt tail). No acknowledged quantum was lost. | **PASS** |
| Restarted A is fenced | After restart, A's local row still says `owner = A`. `step()` returns `lease-expired` and the code rejects any lease from an earlier postmaster incarnation, even before its deadline. In the saved run the deadline had also passed by the time A was back, so this test does not isolate the incarnation check. | **PASS** |
| `fork()` | A row-filtered publication (`WHERE (pid = 40)` on all five process tables, plus `program`) streamed only pid 40 into database `child` (node C) while A kept running. At quantum 30, `child` detached, renumbered itself to pid 140, and parent and child finished concurrently on different nodes. | Both identical, **PASS** |

## Efficiency

The open question from the POC was how dirty-page rates under a native JIT compare to B's apply bandwidth.

### Native JIT dirty rates (no Postgres)

Measured with `replicant-bench` ([results/wasm_dirty.csv](results/wasm_dirty.csv)). Checkpoint-and-restore every quantum matched uninterrupted runs identically for all guests.

| Guest | Raw speed (fuel ≈ Wasm instr/s) | Dirty per 1M-fuel quantum | Dirty bandwidth at full speed |
|---|---|---|---|
| `interp` | 3.27 G/s | 1 page (4 KB) | 11 MB/s |
| `compress` | 13.7 G/s | 25 pages (99 KB) | 509 MB/s |
| `churn` | 7.36 G/s | 1,030 pages (4.1 MB) | **3.6 GB/s** |

Because one Postgres subscriber saturated at ~100 MB/s of row changes in the POC, neither `compress` nor `churn` can ship dirty pages every quantum at native speed.

### Through the extension (uncompressed `EXTERNAL` pages)

1M fuel/quantum, `synchronous_commit = on`, B subscribed, forced `CHECKPOINT` before each 10 s run, takeover measured as B's cold rebuild on its first quantum after `handoff` ([results/m1_bench.csv](results/m1_bench.csv)):

| Guest | `K` | Quanta/s | Instr/s | % native | KB / checkpoint | WAL KB / quantum | Lag p50 / p99 (ms) | B catch-up | B rebuild |
|---|---|---|---|---|---|---|---|---|---|
| `interp` | 1 | 997 | 997 M | 30% | 4 | 12.2 | 0.63 / 2.1 | 0.4 s | 1.8 ms |
| `interp` | 100 | 1,242 | 1.24 G | 38% | 4 | 7.5 | 0.55 / 0.96 | 0.3 s | 18.9 ms (419k steps replayed) |
| `compress` | 1 | 166 | 273 M | 2% | 99 | 118.6 | 1.9 / 60 | 0.4 s | 3.5 ms |
| `compress` | 10 | 501 | 826 M | 6% | 340 | 41.3 | 4.0 / 37 | 0.4 s | 8.9 ms |
| `compress` | 100 | 1,612 | 2.66 G | 19% | 496 | 6.4 | 0.18 / 16 | 0.5 s | 6.9 ms |
| `churn` | 1 | 8 | 8.2 M | 0.1% | 3,028 | 3,624 | 59 / 651 | 0.5 s | 27 ms |
| `churn` | 10 | 26 | 26 M | 0.4% | 9,513 | 1,147 | 128 / 654 | 0.5 s | 27 ms |
| `churn` | 100 | 200 | 200 M | 2.7% | 11,267 | 137 | 96 / 150 | 0.5 s | 30 ms |

### Impact of `lz4` TOAST compression on `page.data`

M1 initially set `page.data` to `STORAGE EXTERNAL` (uncompressed), assuming random memory. Real heaps compress heavily ([results/m1_bench_lz4.csv](results/m1_bench_lz4.csv)):

| Guest | `K` | Quanta/s | WAL KB / quantum | Lag p50 / p99 (ms) |
|---|---|---|---|---|
| `compress` | 1 / 100 | 696 / 2,027 | 33.7 / 3.9 | 1.9 / 23, 0.19 / 15 |
| `churn` | 1 / 100 | 27 / 120 | 562 / 18.2 | 149 / 494, 35 / 285 |

`lz4` shrinks `churn`'s WAL 6.5–7.5x and speeds `compress` at `K=1` by 4x.

### Background workers and subscriber fan-out

`K = 100`, 8 s per run, comparing 1 subscription vs. 4 row-filtered subscriptions ([results/m1_workers_subs1.csv](results/m1_workers_subs1.csv), [results/m1_workers_subs4.csv](results/m1_workers_subs4.csv)):

| Guest | Workers on A | Aggregate quanta/s | Lag p50 / p99 (ms), 1 sub | Lag p50 / p99 (ms), 4 row-filtered subs |
|---|---|---|---|---|
| `interp` | 1 | 785–874 | 0.56 / 8.7 | 0.65 / 1.7 |
| `interp` | 4 | 2,072–2,594 | **748 / 2,431** | 0.88 / 6.1 |
| `interp` | 8 | 2,000–3,294 | **1,337 / 2,670** | 1.13 / 41 |
| `compress` | 8 | 3,147–3,890 | 14 / 48 | 0.55 / 212 |

- **One subscription saturates around ~2,000 commits/s** (~8 KB each), after which lag grows without bound.
- **Row-filtered sharding fixes apply lag.** Splitting publications with `WHERE (pid % N = i)` gives B `N` parallel apply workers—using the same PG15+ row-filter mechanism as `fork()`—cutting p50 lag from over a second to ~1 ms.
- **Primary scaling is sub-linear and noisy.** Aggregate throughput on A rises roughly 3–4x from 1 to 8 workers, bounded by A's commit/WAL path (not investigated further in M1).

## Problems found and fixed during M1

1. **`pgrx` 0.20.1 fails to compile on Windows/MSVC.** Its generated `CHECK_FOR_INTERRUPTS` translation mistypes the `WIN32` `void`/`int` ternary. [extension/vendor/pgrx](extension/vendor/pgrx) vendors 0.20.1 with the two call sites hand-written to the same semantics (worth reporting upstream).
2. **Per-value output rows choked B's apply rate.** With `interp` emitting ~1,170 outputs/quantum, row-per-value logging drove lag to 10–20 s ([results/m1_bench_rowlog.csv](results/m1_bench_rowlog.csv)). Packing one `bigint[]` array row per quantum cut lag to 0.6 ms and raised throughput 2.5x.
3. **Idle input polling flooded the syscall log.** Polling logged one row per poll (286k replayed steps for 400 inputs). Making `env.input()` block eliminates idle syscall rows.
4. **Leases vs. checkpoint `fsync` stalls.** Under gigabytes of page WAL, Windows checkpoint `fsync` stalled commits for 9–12 s. A 5 s lease expired between two quanta of a healthy process, correctly fencing it out. **Rule:** the lease must exceed the worst-case commit stall, which sets a lower bound on lease-based takeover time. M1 tests use a 10 s lease.
5. **Crash redo time scales with page WAL.** In state mode under `churn`, A's post-crash WAL redo took 31.7 s for 5.4 GB. Replay mode and `lz4` compression reduce redo time proportionally.
6. **Stale `synchronous_standby_names` blocked DDL.** An aborted crash test left `synchronous_standby_names` set on A, hanging every subsequent commit. `scripts/m1_init.sh` now resets it first.

## Planned next milestone (M2), by measured payoff

1. **Default to `lz4` page compression and multiple row-filtered subscriptions** (configuration-only wins already measured above).
2. **Time- or byte-based checkpoints instead of fixed `K` quanta.** Because `churn`'s dirty set saturates at its 12 MB heap size, checkpoint bandwidth becomes roughly `heap size ÷ interval` (~2 MB/s compressed at 1 s) independent of speed, while cold replay stays bounded by one interval (native replay ran 419k steps in 19 ms).
3. **Hot standby replay on B.** Continuously replaying the log on B removes the 2–30 ms cold rebuild from takeover latency.
4. **Fencing faster than the lease.** Under synchronous replication, a detached B already blocks A's commits; an explicit epoch fence on the sync standby would permit safe takeover faster than waiting out the lease.
5. **Dirty tracking without a full-memory `memcmp`.** Shadow diffing is `O(memory size)`; write-barrier or page-protection tracking would make it `O(dirty set)` for heaps above ~100 MB.

## Reproduce

User-level prerequisites (Windows, Git Bash): PostgreSQL 17 (copied into `./pgdist` on first build), Visual Studio Build Tools with C++, Rust stable (with `wasm32-unknown-unknown`), Node.js, and 7-Zip. `build_ext.sh` fetches LLVM 18 into `./tools` and installs `cargo-pgrx` 0.20.1. From the repository root:

```bash
bash scripts/build_ext.sh             # guests -> wasm, extension -> ./pgdist (first run: ~15 min)
bash scripts/setup.sh                 # clusters A:5433, B:5434 using ./pgdist
cargo run --release -p replicant-bench -- guests/target/wasm32-unknown-unknown/release 2
                                      # -> results/wasm_dirty.csv (native dirty rates, determinism)
bash scripts/m1_correctness.sh        # -> results/m1_correctness.txt  (~6 min; stops/starts A)
bash scripts/m1_bench.sh              # -> results/m1_bench.csv        (~3 min)
GUESTS="compress churn" PAGE_COMPRESSION=lz4 CSV=results/m1_bench_lz4.csv bash scripts/m1_bench.sh
SUBS=1 bash scripts/m1_workers.sh     # -> results/m1_workers_subs1.csv
SUBS=4 bash scripts/m1_workers.sh     # -> results/m1_workers_subs4.csv
bash scripts/teardown.sh              # stop and delete ./data (tens of GB of WAL)
```
