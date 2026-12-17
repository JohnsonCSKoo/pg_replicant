# Milestone 1: the `pg_replicant` extension

> M2 follow-up: [M2_REPORT.md](M2_REPORT.md). It corrects one claim here: the lease alone does
> not make takeover safe against an owner that is alive but cut off; synchronous replication does.

**Verdict: M1 passes, with the expected caveat.** A pgrx extension now runs real WebAssembly
programs whose entire state lives in Postgres rows. Every correctness case produced
byte-identical output to an uninterrupted run, on all four guest programs, in both checkpoint
modes. The cases were live migration, crash takeover under synchronous replication, fencing of
a restarted node, and fork.

Performance depends on how fast a program dirties memory, exactly as the POC predicted:

| Guest | Character | Best throughput through Postgres (share of native JIT speed) | Replication lag p50 / p99 |
|---|---|---|---|
| interp | small state, chatty output | 1.24 G Wasm instr/s (**38%**) | 0.6 / 1.0 ms |
| compress | 1.7 MB, sequential writes | 3.3 G instr/s (**24%**, lz4 pages) | 0.2 / 15 ms |
| churn | 12 MB heap, scattered allocation | 200 M instr/s (**2.7%**) | 96 / 150 ms |

The risk named in the POC report was real. At native speed, the allocation-heavy guest dirties
3.6 GB/s of pages, about 36x what one subscriber can apply. Per my own rule, that called for
logging inputs and replaying rather than shipping state, and M1 implements that as
**replay mode**: log every quantum, checkpoint pages only every K quanta. That mode moves churn
from 8 to 200 quanta/s and from 3.6 MB to 137 KB of WAL per quantum.

Along the way, M1 found and fixed three more bottlenecks that the toy POC could not show:

- per-value output rows
- a single apply worker on the subscriber
- leases shorter than this disk's fsync stalls

**Recommendation:** continue, as a durable runtime for interpreter-like and moderate-memory
workloads (agents, workflows, sandboxed jobs). Treat allocation-heavy programs as supported but
slow until the M2 items below land. Plans for full-speed native processes should stop here.

## What was built

| Piece | Where | Notes |
|---|---|---|
| Guest programs | [guests/](guests/) | Rust compiled to `wasm32-unknown-unknown`. Contract: export `init(...)` and `step() -> i32`; import `env.out(i64)` and optionally `env.input() -> i64`. Between steps, all state is linear memory plus the exported `__stack_pointer`. |
| `replicant-core` | [crates/replicant-core](crates/replicant-core/src/lib.rs) | wasmtime 51 executor. Fuel-bounded quanta that never interrupt a step. 4 KB dirty-page diff against a shadow copy. Snapshot/restore. A blocking `env.input()` whose every result is logged. |
| `replicant-bench` | [crates/replicant-bench](crates/replicant-bench/src/main.rs) | Standalone native-speed dirty-rate measurement and restore-determinism check. |
| `pg_replicant` | [extension/src/lib.rs](extension/src/lib.rs) | pgrx 0.20.1, PG17. Tables `program`, `proc`, `page`, `output`, `input`, `syscall`; `step()`, `run()`, `spawn()`, `handoff()`, `acquire()`, `start_workers()`, `backend_stats()`, `forget()`; background workers. |

Six design points:

- **One quantum is one transaction.** The quantum locks the `proc` row, checks the fence, runs
  the guest for `fuel_per_quantum`, then writes the new `proc` row, one `output` row and one
  `syscall` row (arrays), and on checkpoint quanta the dirty `page` rows.
- **Hot instances.** Each backend keeps its processes' wasmtime instances in memory, keyed by
  (pid, epoch, quantum, steps). A mismatch, such as a new backend, a handoff, or another node's
  writes, triggers a rebuild: restore pages from the last checkpoint, then replay the logged
  quanta. The replay is verified: replayed outputs must equal the logged outputs, or the process
  fails with "replay diverged".
- **Checkpoint modes.** `checkpoint_every = 1` is state mode (the POC design: pages every
  quantum). `checkpoint_every = K` is replay mode, where the dirty set written every K quanta is
  the union of everything dirtied since the last checkpoint.
- **Fencing.** A quantum runs only if three things hold:
  1. `owner = pg_replicant.node_name`.
  2. `lease_until` has not passed.
  3. The lease was granted by the current postmaster incarnation (`pg_postmaster_start_time()`).

  `handoff()` hands the process to a named node with a lease the target binds on first use.
  `acquire()` takes over only after the lease expires. Every ownership change bumps `epoch`.
- **Blocking input.** When `env.input()` finds the queue empty, it returns -1, ends the quantum,
  and marks the process `waiting`. A waiting process with no new input costs one lease-renewing
  UPDATE, with no guest run and no log row.
- **Background workers.** `start_workers(n)` launches n dynamic workers. Worker i serves
  `pid % n = i`, so instances stay hot, and it renews leases.

## Correctness ([results/m1_correctness.txt](results/m1_correctness.txt))

References are uninterrupted runs on A. The interp guest's output is md5-identical to the plain
JavaScript VM from the POC.

| Case | What happened | Result |
|---|---|---|
| Live migration, state mode | `handoff(20,'B')` while A's `run()` was mid-flight (quantum 19). A's next quantum saw `not-owner`. B rebuilt from pages in 5 ms and finished. Replication stayed on throughout. | identical, PASS |
| Live migration, K=10 / K=100 | Same, handed off at quanta 260 / 484. At K=100, B restored the checkpoint and **replayed 22,074 logged steps** in 16.8 ms. | identical, PASS |
| Crash, sync replication, replay mode | `pg_ctl stop -m immediate` on A while churn (K=10) ran and a client streamed inputs to accum. B disabled its subscription and `acquire()` succeeded 10.1 s later (the 10 s lease). B replayed 2,355 steps for churn and 18 for accum. The client re-sent the inputs B had not seen. | both identical, PASS |
| Zero loss | With `synchronous_standby_names` set and the subscription at `synchronous_commit = on`, A's local state after restart matched what B had seen. One earlier run showed A one quantum ahead: committed locally but never acknowledged, the standard synchronous-replication in-doubt tail. No acknowledged quantum was ever lost. | PASS |
| Restarted A is fenced | After restart, A's row still says `owner = A`. A `step()` returns `lease-expired` because the incarnation changed, even if the lease time had not run out. | PASS |
| Fork | A row-filtered publication (`... where (pid = 40)` on all five tables) streamed only pid 40 into database `child` (node C) while the parent kept running. The child detached at quantum 30, renumbered itself to pid 140, and parent and child ran to completion concurrently on different nodes. | both identical, PASS |

## Efficiency

The open question was dirty bytes per quantum versus what B can apply.

**At native speed** ([results/wasm_dirty.csv](results/wasm_dirty.csv), wasmtime JIT, no Postgres):

| Guest | Raw speed (fuel ≈ Wasm instructions/s) | Dirty per 1M-fuel quantum | Dirty bandwidth at full speed |
|---|---|---|---|
| interp | 3.27 G/s | 1 page (4 KB) | 11 MB/s |
| compress | 13.7 G/s | 25 pages (99 KB) | 509 MB/s |
| churn | 7.36 G/s | 1,030 pages (4.1 MB) | **3.6 GB/s** |

In the POC, one subscriber fell behind at about 100 MB/s of row changes. So compress and churn
cannot ship their state every quantum at native speed. The checkpoint-and-restore cycle
reproduced uninterrupted runs exactly for all guests.

**Through the extension** ([results/m1_bench.csv](results/m1_bench.csv)). Setup: 1M fuel per
quantum, `synchronous_commit = on`, B subscribed, a forced CHECKPOINT before each 10 s run, and
B's takeover measured as a rebuild on its first quantum after `handoff`.

| Guest | K | Quanta/s | Instr/s | % native | KB per checkpoint | WAL KB per quantum | Lag p50 / p99 ms | B catch-up | B rebuild |
|---|---|---|---|---|---|---|---|---|---|
| interp | 1 | 997 | 997 M | 30% | 4 | 12.2 | 0.63 / 2.1 | 0.4 s | 1.8 ms |
| interp | 100 | 1,242 | 1.24 G | 38% | 4 | 7.5 | 0.55 / 0.96 | 0.3 s | 18.9 ms (419k steps replayed) |
| compress | 1 | 166 | 273 M | 2% | 99 | 118.6 | 1.9 / 60 | 0.4 s | 3.5 ms |
| compress | 10 | 501 | 826 M | 6% | 340 | 41.3 | 4.0 / 37 | 0.4 s | 8.9 ms |
| compress | 100 | 1,612 | 2.66 G | 19% | 496 | 6.4 | 0.18 / 16 | 0.5 s | 6.9 ms |
| churn | 1 | 8 | 8.2 M | 0.1% | 3,028 | 3,624 | 59 / 651 | 0.5 s | 27 ms |
| churn | 10 | 26 | 26 M | 0.4% | 9,513 | 1,147 | 128 / 654 | 0.5 s | 27 ms |
| churn | 100 | 200 | 200 M | 2.7% | 11,267 | 137 | 96 / 150 | 0.5 s | 30 ms |

With **lz4 TOAST compression on `page.data`** ([results/m1_bench_lz4.csv](results/m1_bench_lz4.csv)):

| Guest | K | Quanta/s | WAL KB per quantum | Lag p50 / p99 ms |
|---|---|---|---|---|
| compress | 1 / 100 | 696 / 2,027 | 33.7 / 3.9 | 1.9 / 23, 0.19 / 15 |
| churn | 1 / 100 | 27 / 120 | 562 / 18.2 | 149 / 494, 35 / 285 |

The extension started with pages stored `EXTERNAL` (uncompressed), assuming random memory.
Real heaps are not random. lz4 cuts churn's WAL 6.5–7.5x, and compress at K=1 runs 4x faster.

**Background workers and subscriber fan-out** ([results/m1_workers_subs1.csv](results/m1_workers_subs1.csv),
[results/m1_workers_subs4.csv](results/m1_workers_subs4.csv)), K=100, 8 s per run:

| Guest | Workers on A | Aggregate quanta/s | Lag p50 / p99 ms, 1 subscription | Lag p50 / p99 ms, 4 row-filtered subscriptions |
|---|---|---|---|---|
| interp | 1 | 785–874 | 0.56 / 8.7 | 0.65 / 1.7 |
| interp | 4 | 2,072–2,594 | **748 / 2,431** | 0.88 / 6.1 |
| interp | 8 | 2,000–3,294 | **1,337 / 2,670** | 1.13 / 41 |
| compress | 8 | 3,147–3,890 | 14 / 48 | 0.55 / 212 |

- A single subscription has a single apply worker. It saturates at roughly 2,000 commits/s of
  ~8 KB each, and lag then grows without bound.
- Splitting the tables into N publications with row filters `pid % N = i` gives B N parallel
  apply workers. That cuts p50 lag from over a second to about 1 ms. This is the same row-filter
  mechanism that implements fork.
- A's aggregate throughput rises about 3–4x from 1 to 8 workers, but not linearly. It is noisy
  run to run and bounded by A's commit/WAL path. I did not dig further.

## Problems found and fixed during M1

1. **pgrx 0.20.1 does not compile on Windows.** Its generated `CHECK_FOR_INTERRUPTS` mistypes the
   WIN32 macro (a `void`/`int` ternary). [extension/vendor/pgrx](extension/vendor/pgrx) is 0.20.1
   with the two call sites hand-written to the same semantics. This is worth reporting upstream.
2. **One row per output value** made B's apply rate (rows/s) the bottleneck. With the interp
   guest at ~1,170 outputs per quantum, lag reached 10–20 s
   ([m1_bench_rowlog.csv](results/m1_bench_rowlog.csv)). One array row per quantum: lag 0.6 ms,
   throughput 2.5x.
3. **Idle input polling** logged one syscall row per poll, which meant 286k replayed steps for
   400 inputs. `env.input()` now blocks, and waiting processes cost nothing until input arrives.
4. **Leases versus fsync stalls.** Under gigabytes of page WAL, Windows checkpoint fsyncs stalled
   commits for up to 9–12 s. A 5 s lease then expired between two quanta of a healthy process,
   which correctly fenced itself out. The rule: **the lease must exceed the worst-case commit
   stall**, and takeover time is bounded below by it. The tests use 10 s.
5. **Crash recovery time scales with page WAL.** In state mode under churn, A's redo after a
   crash took 31.7 s for 5.4 GB. Replay mode and compression shrink this in proportion.
6. **A stale `synchronous_standby_names`** left by an aborted crash test blocked every commit on
   A, including DDL. The init script now clears it first.

## Next milestone (M2), in order of measured payoff

1. **Default to lz4 page compression and multiple row-filtered subscriptions.** Both are measured
   above and both are configuration only.
2. **Time- or byte-based checkpoints instead of every K quanta.** For churn, the dirty set
   saturates at the heap size, so checkpoint bandwidth is roughly heap size ÷ interval. A 12 MB
   heap checkpointed once a second costs about 2 MB/s compressed, regardless of speed. Replay
   cost on takeover is then bounded by the interval (replay runs at native speed: 419k steps in
   19 ms).
3. **Hot standby replay on B.** Today B rebuilds on takeover (2–30 ms). A replayer on B that
   follows the log would make takeover latency simply the lease wait.
4. **Shorter fencing than the lease.** Under synchronous replication, a detached B already
   blocks A's commits. An explicit epoch handshake through the sync standby would let takeover
   be faster than the lease while staying safe.
5. **Dirty tracking without a full-memory diff.** A memcmp of the whole heap per checkpoint is
   O(memory size). Write-barrier or page-protection tracking would make it proportional to the
   dirty set. This matters for heaps over about 100 MB.

## Reproduce

Prerequisites, all user-level: PostgreSQL 17 installed (copied into `./pgdist` on first build),
Visual Studio Build Tools with C++, Rust stable, Node.js, Git Bash, and 7-Zip. The build script
fetches LLVM 18 into `./tools` and installs `cargo-pgrx` 0.20.1.

```bash
cd /c/projects/pg_replicant
bash scripts/build_ext.sh             # guests -> wasm, extension -> ./pgdist (first run: ~15 min)
bash scripts/setup.sh                 # clusters A:5433, B:5434 on the ./pgdist binaries
cargo run --release -p replicant-bench -- guests/target/wasm32-unknown-unknown/release 2
                                      # -> results/wasm_dirty.csv (native dirty rates, restore determinism)
bash scripts/m1_correctness.sh        # -> results/m1_correctness.txt  (~6 min; stops/starts A)
bash scripts/m1_bench.sh              # -> results/m1_bench.csv        (~3 min)
GUESTS="compress churn" PAGE_COMPRESSION=lz4 CSV=results/m1_bench_lz4.csv bash scripts/m1_bench.sh
SUBS=1 bash scripts/m1_workers.sh     # -> results/m1_workers_subs1.csv
SUBS=4 bash scripts/m1_workers.sh     # -> results/m1_workers_subs4.csv
bash scripts/teardown.sh              # stop and delete ./data (tens of GB of WAL by now)
```
