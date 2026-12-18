# pg_replicant: can a process live in Postgres rows? (POC report)

> **Follow-up:** the recommended first milestone (a `pgrx` extension running real WebAssembly programs) has been built and measured in [M1_REPORT.md](M1_REPORT.md).

## Verdict

**Viable at quantum granularity; not viable at instruction granularity.**

When a process checkpoints once per *quantum* (a batch of roughly 100 to 1,000 VM instructions executed in one transaction), stores memory as 4 KB page rows rather than a single blob, and uses `REPLICA IDENTITY DEFAULT`, PostgreSQL 17 logical replication carries it at **345k VM steps/s with p50/p99 replication lag of 0.26 / 0.55 ms** (and **213k steps/s** under lossless synchronous replication). Resume, graceful cutover, crash failover, `fork()`, and rollback all produced output byte-identical to an uninterrupted run.

The design fails in two specific ways, both with cheap fixes measured below:

- **Per-instruction commits** top out at **5.3k steps/s** (about **500 steps/s** with honest `fsync`).
- **Whole-blob state of 64 KB or more** causes the subscriber to fall behind without bound, with lag climbing into seconds and growing for the duration of the run.

The premise therefore holds for a narrower target than "replicate an OS": an **interpreted or VM process whose executor externalises its state** (registers plus dirty pages) at quantum boundaries. Native OS processes cannot be represented this way because their state does not live in rows.

### Threshold scorecard

Criteria were fixed before measuring in [THRESHOLDS.md](THRESHOLDS.md):

| # | Threshold (viable) | Measured | Result |
|---|---|---|---|
| T1 | >= 10k steps/s, durable, replicating | 344k (batch 100); 50k with real `fsync`; 965k at batch 1000 | **viable** |
| T2 | Lag p50 <= 20 ms, p99 <= 100 ms, bounded | 0.26 / 0.55 ms (batch 100); 1.96 / 2.58 ms with `fsync` | **viable** (small state) |
| T3 | >= 200 durable commits/s | 5,284/s (disk write cache); 498/s with `fsync` | **viable** |
| T4 | 64 KB state, 1 page dirty: <= 16 KB WAL/checkpoint | Blob: 73 KB, lag 4.2 s p50 and growing. Paged: 6.1 KB, lag 0.29 ms | Blob **not viable**, paged **viable** |
| T5 | Identical output, no lost or duplicated step | Identical `md5` in every case | **pass** |

## Setup and measurement caveats

- **Host and clusters:** Single Windows 11 machine, 16 logical CPUs, one NVMe disk. Native PostgreSQL 17.3 binaries run two local `initdb` clusters under `./data`: Node A (port `5433`) and Node B (port `5434`). Docker and WSL were not used. Because both nodes share one host, replication lag has no network component.
- **Replication:** Both clusters run `wal_level = logical`. Node A publishes `vm_program`, `vm_proc`, `vm_page`, and `vm_output`; Node B subscribes (`sub_os`).
- **Disk write-cache caveat:** `pg_test_fsync` measures `open_datasync` (the Windows default) at **28 µs/op**—an acknowledgement from the NVMe drive's volatile write cache—versus **`fsync` at 2.0 ms/op**. Headline numbers use the default, and every granularity test was repeated with `wal_sync_method = fsync` as a pessimistic, honest flush-to-media bound. A server SSD with power-loss protection falls between the two.

## Process model

The entire POC lives in PL/pgSQL ([sql/schema.sql](sql/schema.sql)):

- `vm_proc` stores one row per process: `pc`, `stack bigint[]`, `regs bigint[]`, `steps`, `out_seq`, `status`, `owner`, and an optional whole-blob `mem bytea`. (`bigint[]` holds the same bytes on disk as `bytea` and is simpler to interpret in PL/pgSQL.)
- `vm_page` stores memory as `(pid, pageno, data bytea)` 4 KB page rows for the paged-state experiments.
- `vm_output` logs process output, one row per `OUT` instruction.
- `vm_exec(p_pid, p_n, p_node, p_mode)` executes one *quantum* (analogous to one scheduling slice or syscall). It locks the `vm_proc` row `FOR UPDATE` with `WHERE owner = p_node`, executes up to *n* instructions in local variables, and writes the updated `vm_proc` row, any `vm_page` update, and all `vm_output` rows in the **same transaction**. That commit atomicity is what makes resume exactly-once.
- `vm_run` drives the scheduler loop, issuing one `COMMIT` per quantum.
- The test program computes iterative Fibonacci mod `1e9+7` (17 instructions per emitted value). The identical stack machine in plain JavaScript ([baseline/vm.js](baseline/vm.js)) produces byte-identical output.

## Correctness

Reference run: `fib(20000)` = 340,009 instructions run uninterrupted on A ([results/correctness.txt](results/correctness.txt)).

| Case | What happened | Result |
|---|---|---|
| Graceful fenced cutover | A runs at batch 1. Mid-run, `UPDATE vm_proc SET owner = 'B'` on A waits for the row lock and commits. A's next quantum re-checks `owner` and stops at step 5,502. B catches up, disables its subscription, and finishes. Restarting A's scheduler executes 0 steps. | Identical `md5`, 0 gaps |
| Hard crash | `pg_ctl stop -m immediate` kills A mid-run at batch 1. B had received step 10,415 and takes over. When A restarts, its local state is step 10,416. | Identical `md5`; **1 committed step was lost** (async replication) and re-executed by B |
| No fence | B changes `owner = 'B'` locally while A keeps running with replication active. | Apply worker dies with `duplicate key ... vm_output_pkey`; replication halts |

Takeaways:

- **Commit atomicity makes B a consistent prefix of A.** Resuming a deterministic program from any committed prefix is exact.
- **Logical replication provides no crash fencing.** After a crash, A restarts believing it still owns the process at a later step than B. The `owner` column only fences graceful handovers; crash failover needs an external epoch or lease checked on every quantum. Unfenced split-brain is at least loud: the `vm_output` primary key collides and halts apply.
- **Asynchronous replication loses committed quanta on crash.** Harmless for pure computation, unsafe for external side effects. Synchronous replication closes the gap (cost measured below).

## Efficiency

All benchmark rows are 5 s runs in [results/bench.csv](results/bench.csv).

### Interpretation baselines

| Executor | Steps/s | Overhead vs. JS |
|---|---|---|
| Plain JavaScript (Node 22), in memory | 83.4M | 1x |
| PL/pgSQL, single 2M-step transaction (pure interpretation) | 1.19M to 1.35M | ~65x |

### Checkpoint granularity × durability

No memory column, `REPLICA IDENTITY DEFAULT`, B subscribed:

| Batch (instructions / commit) | `synchronous_commit` | Steps/s | Commits/s | WAL B/step | Lag p50 / p99 (ms) | Overhead vs. JS |
|---|---|---|---|---|---|---|
| 1 | on | 5,284 | 5,284 | 363 | 0.23 / 0.41 | 15,800x |
| 10 | on | 46,975 | 4,697 | 46 | 0.23 / 0.39 | 1,780x |
| 100 | on | 344,473 | 3,445 | 12.2 | 0.26 / 0.55 | 242x |
| 1000 | on | 965,436 | 965 | 9.0 | 0.64 / 1.99 | 86x |
| 1 | on, **fsync** | 498 | 498 | 368 | 2.01 / 2.64 | 167,000x |
| 10 | on, fsync | 5,374 | 537 | 45 | 1.91 / 2.67 | 15,500x |
| 100 | on, fsync | 49,985 | 500 | 12.3 | 1.96 / 2.58 | 1,670x |
| 1000 | on, fsync | 492,039 | 492 | 9.0 | 1.70 / 3.12 | 170x |
| 1 | off | 32,940 | 32,940 | 363 | 79 / 114 | 2,530x |
| 100 | off | 835,963 | 8,360 | 12.2 | 82 / 192 | 100x |
| 1000 | off | 1,203,965 | 1,204 | 9.0 | 77 / 106 | 69x |

- **Cost is per commit, not per instruction.** At batch 1000, durable replicated execution adds 20–30% over pure PL/pgSQL interpretation. Under honest `fsync`, commits flatten at ~500/s regardless of batch size, making throughput simply `batch × 500`.
- **WAL overhead.** Each empty checkpoint costs ~360 B (commit record plus `vm_proc` update). At large batches, WAL is dominated by `vm_output` rows (~9 B/step, one row per 17 steps).
- **`synchronous_commit = off` worsens lag by ~300x** (0.26 -> 82 ms p50). The walsender ships only flushed WAL, and async commits wait for the WAL writer (`wal_writer_delay`, 200 ms default). Lowering `wal_writer_delay = 10ms` cuts lag to 13 / 21 ms ([scripts/bench_extra.sh](scripts/bench_extra.sh)). For low lag, keep `synchronous_commit = on`.
- **Large transactions delay apply.** A 2M-instruction quantum writes ~118k output rows; B does not apply a transaction until commit, producing ~940 ms lag. Enabling `streaming = parallel` on the subscription cuts this to 128–155 ms.

### Synchronous replication (lossless failover)

With `synchronous_standby_names = 'sub_os'` on A ([scripts/bench_extra.sh](scripts/bench_extra.sh)):

| Subscriber `synchronous_commit` | Batch | Steps/s | Commits/s |
|---|---|---|---|
| `off` (default) | 1 / 100 / 1000 | 5 / 414 / 2,356 | **5 / 4 / 2** |
| `on` | 1 / 100 / 1000 | 2,184 / 213,370 / 583,113 | 2,184 / 2,134 / 583 |

With the subscription's default `synchronous_commit = off`, every primary commit stalls waiting for B's WAL writer (~200 ms), collapsing throughput to 2–5 commits/s. Setting `synchronous_commit = on` on the subscription fixes the trap: lossless failover then costs roughly 40% of async throughput.

### State size × memory traffic × replica identity

Batch 100, `synchronous_commit = on`, random incompressible memory:

| Memory | Representation | Replica identity | WAL / commit | Steps/s | Lag p50 / p99 | B catch-up |
|---|---|---|---|---|---|---|
| 64 B | blob, dirty | default | 1.3 KB | 450k | 0.18 / 0.45 ms | 0.2 s |
| 4 KB | blob, clean | default | 1.3 KB | 399k | 0.21 / 0.61 ms | 0.2 s |
| 4 KB | blob, dirty | default | 6.0 KB | 313k | 0.35 / 1.76 ms | 0.2 s |
| 4 KB | blob, clean | **full** | 5.6 KB | 358k | 0.25 / 0.77 ms | 0.2 s |
| 64 KB | blob, clean | default | 1.3 KB | 423k | 0.20 / 0.46 ms | 0.3 s |
| 64 KB | blob, dirty | default | **73 KB** | 148k | **4,223 / 7,292 ms** | 7.5 s |
| 64 KB | blob, clean | **full** | **67 KB** | 254k | 0.58 / 20 ms | 0.3 s |
| 64 KB | blob, dirty | full | 139 KB | 102k | 4,374 / 9,173 ms | 9.4 s |
| 64 KB | **paged**, 1 page dirty | default | **6.1 KB** | 309k | 0.29 / 0.90 ms | 0.2 s |
| 1 MB | blob, clean | default | 1.6 KB | 428k | 0.19 / 0.65 ms | 0.2 s |
| 1 MB | blob, dirty | default | **1.15 MB** | 17k | 2,979 / 5,524 ms | 5.8 s |
| 1 MB | blob, clean | **full** | **1.06 MB** | 26k | 1,382 / 1,772 ms | 1.8 s |
| 1 MB | **paged**, 1 page dirty | default | **6.2 KB** | 278k | 0.32 / 0.71 ms | 0.2 s |

- **TOAST helps only for clean memory.** Unmodified TOASTed blobs reuse their TOAST pointer and send "unchanged" over `pgoutput`. Modifying one byte rewrites and re-logs the entire blob.
- **`REPLICA IDENTITY FULL` is fatal for large state.** It logs the detoasted old tuple on every update even when memory is untouched: 1.06 MB/commit for an unmodified 1 MB blob.
- **The subscriber apply worker is the ceiling.** At 64 KB dirty per commit, A sustains ~1,500 commits/s (~100 MB/s of row changes), faster than B's single apply worker can consume. Lag grows without bound, failing T2.
- **Paging eliminates the bottleneck.** With 4 KB `vm_page` rows, WAL per checkpoint tracks only dirty pages (~4 KB plus ~2 KB row/commit overhead), independent of total memory size. At 1 MB, throughput and lag stay within 10% of the no-memory run.

## Stretch experiments

Full output in [results/stretch.txt](results/stretch.txt):

- **`fork()` (pass, with limits).** A PG15+ row-filtered publication (`vm_proc WHERE (pid = 1)`, and likewise on `vm_output` and `vm_page`) streamed only pid 1 into a separate `child` database while pid 1 and pid 2 kept running on A. Pid 2 never appeared in `child`. At step 7000, `child` dropped its subscription, renumbered itself to `pid = 101` (`ppid = 1`), and both parent and child finished with the reference `md5`. *Limits:* replication cannot rename keys on the fly, so renumbering happens after detaching; `UPDATE` row filters require filtered columns in the replica identity; and fork copies all rows up front rather than copy-on-write.
- **Rollback via PITR (pass, cluster-wide only).** Starting from a `pg_basebackup` of A plus archived WAL, a named restore point (`pg_create_restore_point`) at step 4000 preceded a simulated bad syscall that deleted 294 output rows. Recovering to the restore point as node R restored step 4000 with all output intact, and R resumed to the reference `md5`. *Limits:* physical PITR rolls back the **entire cluster**, not one process. Logical slots cannot rewind past `confirmed_flush_lsn`, so per-process rollback would require append-only state versions or replaying archived WAL through a logical decoder.

## Operational surprises

1. `synchronous_commit = off` increased lag ~300x because walsender ships only flushed WAL.
2. Synchronous replication defaulted to 2–5 commits/s until `synchronous_commit = on` was set on the subscription.
3. `REPLICA IDENTITY FULL` re-logged full TOASTed blobs even when unmodified.
4. B's single apply worker, not A, bounded throughput on large dirty state.
5. Logical replication apply workers run with an empty `search_path`; the lag-probe trigger failed with "relation does not exist" until its table references were schema-qualified, while the table-sync worker retried silently.
6. On Windows, Postgres processes started directly from a shell die when that shell exits, so scripts detach servers via `Start-Process`; `postgresql.conf` also treats backslashes in paths as escapes.
7. The NVMe drive acknowledges `open_datasync` from volatile cache (28 µs/op). Honest `fsync` runs are 10x slower in commits/s but still pass every threshold at batch >= 100.

## Ranked design changes

Ordered by measured impact; changes 1–5 are enough for every threshold to pass, including pessimistic `fsync` runs at batch >= 100:

1. **Checkpoint per quantum (100–1,000+ instructions or a time slice), not per instruction:** 65x–180x throughput gain. Required.
2. **Store memory as 4 KB page rows, writing only dirty pages:** 12x less WAL at 64 KB, 185x less at 1 MB; lag drops from unbounded to sub-ms. Required for real memory sizes.
3. **`REPLICA IDENTITY DEFAULT` with a primary key, never `FULL`:** free.
4. **`synchronous_commit = on` on A** (or low `wal_writer_delay`), plus **`synchronous_commit = on` on the subscription** under synchronous replication: free.
5. **`streaming = parallel` on the subscription** for large quanta: 7x less lag. Free.
6. **Log inputs/syscalls and replay deterministically** (unmeasured here, implied by the data): if real workloads dirty memory faster than one apply worker can absorb, B can re-execute from input/syscall logs plus periodic page checkpoints, keeping WAL near output size (~9 B/step) regardless of memory traffic.
7. **Skip sub-page deltas inside a row:** Postgres rewrites an entire `bytea` on update, so sub-page diffs would need an append-only diff table and compaction. Paging already brings WAL to roughly dirty bytes + 2 KB.

## Recommendation (Milestone 1)

**Build a `pgrx` extension (`pg_replicant`) scoped as a durable VM runtime, not an OS.** The main untested risk is now dirty-memory rate under a native executor: PL/pgSQL's 1.2M steps/s ceiling hid how fast real code mutates memory. Treat the measured ~100 MB/s apply-worker ceiling (~1,500 commits/s × 73 KB in the 64 KB-dirty case) as tens of MB/s per subscription until measured directly.

Proposed M1 scope:

- `proc(pid, epoch, owner, status, regs bytea, ...)` and `page(pid, pageno, data bytea)` tables.
- Background workers claiming runnable processes (`FOR UPDATE SKIP LOCKED`), running fuel-bounded quanta in an embedded Wasm runtime (e.g., `wasmtime`) with 4 KB dirty-page tracking, committing state, pages, and outputs atomically.
- An **epoch fence** checked on every quantum and bumped on cutover so a restarted old primary cannot step a process.

M1 success criteria:

- Correctness suite (cutover, zero-loss crash failover under synchronous replication, fork) passes on a real Wasm guest.
- Measured steps/s and **dirty bytes/quantum vs. B's apply bandwidth** across 2–3 realistic workloads (interpreter loop, compression, allocation-heavy heap churn).

If realistic dirty rates exceed B's apply bandwidth, pivot to design change 6 (input/syscall logging with deterministic replay) before building anything else.

## Reproduce

Requires PostgreSQL 17 binaries (default `C:\Program Files\PostgreSQL\17\bin`; override `PGBIN`), Node.js, and Git Bash. Ports `5433`, `5434`, and `5435` must be free. From the repository root:

```bash
# Step-by-step POC reproduction (~15 min):
bash scripts/setup.sh            # initdb + start A:5433, B:5434 under ./data
node baseline/vm.js 10000000     # plain JS baseline
bash scripts/test_correctness.sh # -> results/correctness.txt (stops and restarts A)
bash scripts/bench.sh            # -> results/bench.csv       (SECS=5 per config)
bash scripts/bench_extra.sh      # -> appends wal_writer_delay, streaming, sync-rep rows
bash scripts/stretch.sh          # -> results/stretch.txt     (fork + PITR rollback on :5435)
bash scripts/teardown.sh         # stop servers, delete ./data (WAL archive reaches ~10 GB)
```

(`scripts/run_all.sh` runs the POC plus Milestones 1 and 2 end-to-end.)

**CSV column definitions (`results/bench.csv`):** `steps_per_s` and `commits_per_s` are measured on A inside `vm_run`. `wal_bytes` is the `pg_current_wal_insert_lsn()` delta on A. `lag_*` comes from an `ENABLE ALWAYS` trigger on B comparing apply time with A's write timestamp (same host clock). `catchup_s` is the time B needed to finish applying after A stopped.
