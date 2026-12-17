# pg_replicant: can a process live in Postgres rows? (POC report)

> **Follow-up:** the recommended first milestone has been built and measured: a pgrx extension
> running real Wasm programs. See [M1_REPORT.md](M1_REPORT.md).

**Verdict: viable at quantum granularity, not viable at instruction granularity.**
If a process checkpoints once per quantum of about 100 to 1000 instructions, keeps memory as
4 KB page rows (not one blob), and uses `REPLICA IDENTITY DEFAULT`, then Postgres 17 logical
replication carries it at **345k VM steps/s with p50/p99 replication lag of 0.26/0.55 ms**.
With lossless synchronous replication it carries **213k steps/s**. Resume, cutover, crash
failover, fork and rollback all produced output identical to an uninterrupted run.

It fails in two specific ways. A commit per instruction tops out at 5.3k steps/s (about 500
with honest fsync). Whole-blob state of 64 KB or more makes the subscriber fall behind without
bound, with lag in seconds and growing. Both failures have cheap fixes, measured below.

The premise holds for a narrower claim than "replicate an OS": an **interpreted or VM process
whose executor externalises its state** (registers plus dirty pages) at quantum boundaries.
Native processes cannot be represented this way, because their state is not in rows.

Thresholds were fixed before measuring, in [THRESHOLDS.md](THRESHOLDS.md).

| # | Threshold (viable) | Measured | Result |
|---|---|---|---|
| T1 | >= 10k steps/s, durable, replicating | 344k (batch 100); 50k with real fsync; 965k at batch 1000 | **viable** |
| T2 | lag p50 <= 20 ms, p99 <= 100 ms, bounded | 0.26 / 0.55 ms (batch 100); 1.96 / 2.58 ms with fsync | **viable** (small state) |
| T3 | >= 200 durable commits/s | 5,284/s (disk write cache); 498/s with fsync | **viable** |
| T4 | 64 KB state, 1 page dirty: <= 16 KB WAL/checkpoint | blob: 73 KB, lag 4.2 s p50 and growing. Paged: 6.1 KB, lag 0.29 ms | blob **not viable**, paged **viable** |
| T5 | identical output, no lost or duplicated step | identical md5 in every case | **pass** |

## Setup

- Windows 11, 16 logical CPUs, one NVMe disk. Native PostgreSQL 17.3 binaries were already
  installed, so A (port 5433) and B (port 5434) are two `initdb` clusters under `./data`.
  Docker was not running and WSL was not needed. Both nodes are on one host, so lag has no
  network component.
- Both use `wal_level=logical`. A publishes `vm_program, vm_proc, vm_page, vm_output`, and B
  subscribes.
- **Disk caveat.** `pg_test_fsync` shows `open_datasync` (the Windows default) at 28 µs/op, an
  acknowledgement from the drive's volatile write cache, but `fsync` at 2.0 ms/op. The headline
  numbers use the default. Every granularity result was repeated with `wal_sync_method=fsync`
  (the "fsync" rows) as a pessimistic, honest flush cost. A server SSD with power-loss
  protection would land between the two.

## The process model

[sql/schema.sql](sql/schema.sql) has the whole model in PL/pgSQL:

- `vm_proc` holds one row per process: `pc`, `stack bigint[]`, `regs bigint[]`, `steps`,
  `out_seq`, `status`, `owner`, and an optional `mem bytea`. The stack is `bigint[]` rather than
  `bytea` because it is the same bytes on disk and much simpler to interpret.
- `vm_page` stores memory as `(pid, pageno, data bytea(4096))` rows.
- `vm_output` is the process's output log, one row per `OUT` instruction.
- `vm_exec(pid, n, node, mode)` is one quantum, i.e. one "syscall". It locks the process row
  `WHERE owner = node`, runs up to *n* instructions in local variables, then writes the new state
  row and its output rows in the **same transaction**. That atomicity gives exactly-once resume.
- `vm_run` is the scheduler loop, with one `COMMIT` per quantum.
- The program is iterative Fibonacci mod 1e9+7, 17 instructions per value. The same VM in plain
  JavaScript ([baseline/vm.js](baseline/vm.js)) produces byte-identical output.

## Correctness ([results/correctness.txt](results/correctness.txt))

The reference is fib(20000) = 340,009 instructions, run uninterrupted on A.

| Case | What happened | Result |
|---|---|---|
| Graceful fenced cutover | A's scheduler runs at batch 1. Mid-run, `UPDATE vm_proc SET owner='B'` on A waits for the row lock and commits. A's next quantum re-checks `owner` and stops at step 5,502. B catches up, disables the subscription and finishes. A's scheduler is then restarted and executes 0 steps. | identical md5, 0 gaps |
| Hard crash | `pg_ctl stop -m immediate` on A mid-run at batch 1. B had step 10,415 and takes over. A restarts showing step 10,416. | identical md5. **One committed step was lost** (async replication) and B re-executed it |
| No fence | B takes ownership locally while A keeps running | apply worker dies: `duplicate key ... vm_output_pkey`. Replication stops |

The takeaways:

- **Commit atomicity makes B's state always a consistent prefix of A's history.** Resume from
  any prefix is exact for a deterministic program.
- **Logical replication has no fencing.** After the crash, A comes back believing it still owns
  the process at a later step than B. The `owner` column fences graceful handovers only. Crash
  failover needs an external epoch or lease that every quantum checks. Case 3 also shows that
  unfenced split brain is at least loud: the output primary key collides and replication halts.
- **Async replication loses committed quanta on crash.** That is harmless for a pure
  computation but not for one with external side effects. Synchronous replication fixes it; the
  cost is measured below.

## Efficiency ([results/bench.csv](results/bench.csv), 5 s per configuration)

Baseline (same VM, same program):

| Executor | Steps/s | Overhead vs JS |
|---|---|---|
| Plain JavaScript (Node 22), in memory | 83.4M | 1x |
| PL/pgSQL, one 2M-step transaction (pure interpretation) | 1.19M to 1.35M | ~65x |

**Granularity × durability.** No memory, `REPLICA IDENTITY DEFAULT`, B subscribed:

| Batch (instructions per commit) | sync commit | Steps/s | Commits/s | WAL B/step | Lag p50 / p99 ms | Overhead vs JS |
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

- Cost is per commit, not per instruction. At about 1000 instructions per commit, durable
  replicated execution costs 20 to 30% over pure PL/pgSQL interpretation. With honest fsync the
  durable commit rate is a flat ~500/s regardless of batch size, so throughput is simply
  quantum size × 500.
- WAL per checkpoint is about 360 B (commit record plus the state-row update). At large batches
  the WAL is dominated by the output rows (one per 17 steps).
- **Surprise: `synchronous_commit=off` makes replication lag 300x worse** (0.26 → 82 ms p50).
  The walsender only ships WAL that has been flushed, and async commits are flushed by the WAL
  writer every `wal_writer_delay` (200 ms). Setting `wal_writer_delay=10ms` brings it to 13/21 ms
  ([bench_extra.sh](scripts/bench_extra.sh)). For low lag, keep synchronous commit on.
- **Large transactions add lag in proportion to their size.** A 2M-instruction quantum writes
  ~118k output rows, and B shows it ~940 ms after A wrote the state row, because the subscriber
  applies a transaction only after it commits. `streaming = parallel` cut this to 128 to 155 ms.

**Synchronous replication (lossless failover)** with `synchronous_standby_names = 'sub_os'`:

| Subscriber `synchronous_commit` | Batch | Steps/s | Commits/s |
|---|---|---|---|
| off (default) | 1 / 100 / 1000 | 5 / 414 / 2,356 | **5 / 4 / 2** |
| on | 1 / 100 / 1000 | 2,184 / 213,370 / 583,113 | 2,184 / 2,134 / 583 |

This is the second big surprise. With the default subscription setting, every synchronous
commit waits for B's WAL writer (~200 ms). That is a trap that would make the design look dead.
With `synchronous_commit=on` on the subscription, zero-loss failover costs about 40% of async
throughput.

**State size × memory traffic × replica identity** (batch 100, sync on, random
incompressible memory):

| Memory | Representation | Identity | WAL/commit | Steps/s | Lag p50 / p99 | B catch-up |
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

- **TOAST helps only until you write.** Unchanged TOASTed memory costs nothing: the new tuple
  keeps the TOAST pointer and pgoutput sends "unchanged". Changing one byte of a blob rewrites
  and re-logs the whole value, so WAL per checkpoint becomes the full state size.
- **`REPLICA IDENTITY FULL` is fatal for large state.** It logs the whole detoasted old tuple on
  every update, even when memory is untouched: 1.06 MB per commit for 1 MB that never changed.
- **The subscriber is the bottleneck.** With 64 KB per commit, A sustains ~1,500 commits/s, but
  B's single apply worker cannot keep up. Lag grows for as long as the run lasts (seconds after
  5 s), which fails T2 outright. A can produce state changes faster than one apply worker can
  consume them.
- **Paging fixes it completely.** WAL per checkpoint tracks dirty pages (4 KB plus ~2 KB of
  row and commit overhead) and is independent of total memory size. Throughput and lag at 1 MB
  are within 10% of the no-memory case.

## Stretch ([results/stretch.txt](results/stretch.txt))

- **fork()** worked. A second publication with PG15+ row filters
  (`vm_proc WHERE (pid = 1)`, likewise for `vm_output`/`vm_page`) streamed only pid 1 into a
  separate `child` database while the parent kept running. Pid 2 never appeared. At the fork
  point (step 7000), the child detached by dropping its subscription, renumbered itself to pid
  101 with `ppid = 1`, and both parent and child finished with the reference output.
  Limitations: replication cannot rename keys, so the pid remap can only happen after detaching.
  A row filter on `UPDATE` needs its columns in the replica identity. And "fork" means "copy
  then diverge", not copy-on-write: the child pays a full copy of its rows up front.
- **Rollback** worked. Starting from a `pg_basebackup` of A plus the WAL archive, a
  `pg_create_restore_point` at step 4000 and a later "bad syscall" that deleted 294 output rows
  were followed by recovery to the restore point as node R. R had step 4000 with all output
  intact and resumed to the reference output. Limitation: physical PITR rolls back the **whole
  cluster**, not one process. Per-process rollback is not available natively, because logical
  slots cannot rewind past `confirmed_flush_lsn`. It would need per-process history (append-only
  state versions) or replay of archived WAL through a logical decoder.

## What broke and what surprised me

1. `synchronous_commit=off` increases replication lag about 300x, because only flushed WAL is
   shipped.
2. Synchronous replication with the default subscription settings runs at 2 to 5 commits/s.
   It needs `synchronous_commit=on` on the subscription.
3. `REPLICA IDENTITY FULL` re-logs all TOASTed state on every update.
4. The single apply worker on B, not A, is the throughput ceiling for large state.
5. Logical replication apply workers run with an empty `search_path`. My lag-probe trigger
   failed with "relation does not exist" until I schema-qualified it, and the table-sync worker
   retried silently.
6. Windows practicalities: a server started from a shell that is later killed dies with it, so
   the scripts start nodes through `Start-Process`. Also, `postgresql.conf` treats backslashes in
   paths as escapes.
7. The disk acknowledges flushes from cache (28 µs). Honest-fsync numbers are 10x lower in
   commits/s but still pass every threshold at batch 100 or more.

## Cheapest design changes, ranked by measured effect

1. **Checkpoint per quantum, not per instruction**, with a quantum of 100 to 1000 or more
   instructions or a time slice: 65x to 180x more throughput. Required.
2. **Memory as page rows, writing only dirty pages**: 12x less WAL at 64 KB and 185x less at
   1 MB. Lag goes from unbounded to sub-ms. Required for any real memory size.
3. **`REPLICA IDENTITY DEFAULT` with a primary key, never FULL.** Free.
4. **`synchronous_commit=on` on A** (or a small `wal_writer_delay`), and
   **`synchronous_commit=on` on the subscription** if using sync replication. Free.
5. **`streaming=parallel`** on the subscription for big quanta: 7x less lag. Free.
6. Not measured, but implied by the data: **log inputs and syscalls, not state.** Here the
   program is deterministic, so B could re-execute from the output and input log plus periodic
   page checkpoints. WAL would then be about the size of the output rows (~9 B/step) and
   independent of memory traffic. This is what makes a real executor with high dirty-page rates
   workable, and it is how deterministic-replay VMs already do it.
7. Sub-page deltas are **not** worth it inside a row. Postgres rewrites an entire `bytea` value
   on update, so finer deltas would need an append-only diff table plus compaction. Paging
   already gets WAL to roughly (dirty bytes + 2 KB).

These fixes do save the idea. With 1 to 5 applied, every threshold passes, including the
pessimistic fsync runs at batch 100 or more.

## Recommendation

**Proceed to a pgrx extension, scoped as a durable VM runtime rather than an OS.** What this
POC did not test is the real risk now. Real workloads may dirty memory faster than one apply
worker can consume it. The PL/pgSQL interpreter (1.2M steps/s) capped how fast state could
change, and a native executor will not.

The dirty-byte budget to aim under is the measured ceiling: in the 64 KB-dirty case B fell
behind at ~1,500 commits/s × 73 KB ≈ 100 MB/s of row changes. Treat tens of MB/s of dirty
pages per subscription as the budget until measured otherwise.

**First milestone (M1):** a pgrx extension `pg_replicant` with:

- `proc(pid, epoch, owner, status, regs bytea, ...)` and
  `page(pid, pageno, data bytea)` tables
- a bgworker that claims runnable procs with `FOR UPDATE SKIP LOCKED`, runs a quantum in a
  native embedded executor (a Wasm runtime such as wasmtime, whose linear memory maps directly
  onto 4 KB page rows with dirty tracking), and commits regs, dirty pages and output in one
  transaction
- an **epoch fence**: the owner node and epoch are checked on every quantum and bumped on
  cutover, so a resurrected old primary cannot step a process

Success criteria for M1:

- the correctness suite above (cutover, crash with synchronous replication = zero loss, fork)
  passes on a real Wasm program
- a report of steps/s and **dirty bytes per quantum versus B's apply bandwidth** for 2 to 3
  realistic programs (an interpreter loop, a compression routine, something allocation-heavy)

If realistic dirty rates exceed the apply bandwidth, pivot to design change 6 (input and
syscall logging with deterministic replay) before building anything else.

## Reproduce

Requires the PostgreSQL 17 binaries (default path `C:\Program Files\PostgreSQL\17\bin`;
override with `PGBIN`), Node.js and Git Bash. Ports 5433, 5434 and 5435 must be free.

```bash
cd /c/projects/pg_replicant
bash scripts/run_all.sh          # everything below, ~15 min
# or step by step:
bash scripts/setup.sh            # initdb + start A:5433, B:5434 under ./data
node baseline/vm.js 10000000     # plain JS baseline
bash scripts/test_correctness.sh # -> results/correctness.txt (stops and restarts A)
bash scripts/bench.sh            # -> results/bench.csv   (SECS=5 per config)
bash scripts/bench_extra.sh      # -> appends wal_writer_delay, streaming, sync-rep rows
bash scripts/stretch.sh          # -> results/stretch.txt (fork + PITR rollback on :5435)
bash scripts/teardown.sh         # stop servers, delete ./data (WAL archive reaches ~10 GB)
```

CSV columns: `steps_per_s` and `commits_per_s` are measured on A inside the scheduler procedure.
`wal_bytes` is the `pg_current_wal_insert_lsn` delta on A. `lag_*` comes from an `ENABLE ALWAYS`
trigger on B comparing apply time with A's write timestamp (same host clock). `catchup_s` is how
long B needed after A stopped.
