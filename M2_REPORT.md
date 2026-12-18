# Milestone 2: cheaper checkpoints, fast and safe takeover

## Verdict

**M2 passes.** Four of the five M2 items proposed in [M1_REPORT.md](M1_REPORT.md) were built and measured. The fifth—write-barrier or page-protection dirty tracking—was benchmarked and deferred as unnecessary below ~1 GB per process.

- **Time-based checkpoints** run `churn` **2.2x faster** than M1's `K=100` replay mode (with `lz4`, re-measured in M2) while writing **12x less WAL per quantum**, and cut its p50 replication lag from ~100 ms to **0.2 ms**. Against M1's uncompressed `K=100` baseline, `churn` is 9x faster, writes 100x less WAL/quantum, and lags 400x less.
- **Immediate safe takeover without waiting for the lease.** A replica-side trigger (the **apply fence**) rejects any replicated update from an owner B has taken over from. Under synchronous replication, B can take over immediately without losing any acknowledged quantum.
- **Hot standby replay.** B's background workers continuously replay A's logged quanta into live in-memory instances. After takeover, B runs its first quantum in **3–4 ms** (3.0–3.9 ms under `force-hot`), versus **65–180 ms** for a cold rebuild. End-to-end time from a crash to B's first quantum dropped from **10.2 s (M1) to 0.21 s**.

On the final code, every run across both suites—including a deliberate split-brain attempt against a live owner and a full 7/7 regression run of M1's correctness suite—ended with output byte-identical to an uninterrupted run. The first split-brain run failed and exposed [a deadlock](#deadlock-bug-found-and-fixed-by-the-zombie-test), since fixed.

### Two M1 errors found by M2

1. **The lease alone never made takeover safe.** Because an owner renews its own lease, an owner that is alive but cut off from B keeps renewing and stepping the process while B sees the lease expire and takes over—producing split-brain. Only synchronous replication stops this: a cut-off owner cannot get commits acknowledged, and with the apply fence it cannot get them acknowledged after a takeover either. **Use synchronous replication for any process whose takeover must be safe.** Under asynchronous replication, the lease is only a failure detector.
2. **A latent hot-cache bug.** An error mid-quantum could leave a backend's cached `wasmtime` instance ahead of its committed rows. In-flight cache entries are now invalidated (`quantum = -1`) until the quantum's writes succeed.

## What changed

| Change | Location |
|---|---|
| `lz4` compression is now the default on `replicant.page(data)` (M1 measured 6.5–7.5x less WAL for `churn`). | `replicant.page` schema |
| **Time-based checkpoints:** `checkpoint_ms` triggers a checkpoint once the previous one is that old; `checkpoint_every = 0` disables count-based checkpoints. New `proc` columns: `ck_time`, `checkpoints`. | `replicant.spawn(..., checkpoint_every, checkpoint_ms)` |
| **`run_epoch`:** tracks the epoch of the latest executed quantum. Cached instances key on `run_epoch` instead of `epoch`, so a standby instance survives an ownership transfer. | `replicant.proc` |
| **Apply fence:** a `BEFORE UPDATE` trigger on `replicant.proc` (`ENABLE REPLICA`, firing only in apply workers) raises an exception on any replicated update moving `epoch` or `quantum` backwards. | `replicant.apply_fence()` / `proc_apply_fence` |
| **Immediate takeover:** `acquire(pid, force => true)` acquires ownership without waiting for `lease_until`. | `replicant.acquire()` |
| **Hot standby:** with `pg_replicant.standby = on`, worker *i* follows processes with `pid % n = i` owned by other nodes, replaying new quanta under one `REPEATABLE READ` snapshot per pass and verifying outputs against `replicant.output`. At each new checkpoint, the replica pauses to reset its dirty-page shadow so the first post-takeover checkpoint diffs accurately against stored pages. | `follow()`, `sync_hot()`, `replicant.follow_once()` |
| **Automatic lease takeover:** `pg_replicant.auto_acquire` lets standby workers take over once an owner's lease expires (requires `pg_replicant.standby = on`). | GUC |
| **Incremental catch-up:** an owner whose cached instance lags its `proc` row catches up by replaying the gap instead of rebuilding from pages. | `sync_hot()` |
| **Lock ordering:** a quantum updates `replicant.proc` **before** `output`, `syscall`, and `page` rows so the apply fence fires before touching shared rows. | `quantum()` |
| **Resilient workers:** background workers catch errors, roll back the transaction, and continue instead of exiting. | `worker_txn()` |
| **Worker telemetry:** local per-worker counters (quanta, rebuilds, standby replay). | `replicant.worker_stat` (not replicated) |

## Takeover latency and safety

Full output in [results/m2_takeover.txt](results/m2_takeover.txt) and [results/m2_takeover.csv](results/m2_takeover.csv).

### Setup

- Four row-filtered subscriptions, all synchronous: `synchronous_standby_names = 'FIRST 4 (sub_rep_0, sub_rep_1, sub_rep_2, sub_rep_3)'` on A, and `synchronous_commit = on` on each subscription on B.
- Four background workers on A run `interp` (102M steps), `compress` (256k steps), and `churn` (3M steps) with `checkpoint_every = 0, checkpoint_ms = 1000`. Four workers run on B.
- After 3 s, A is killed with `pg_ctl stop -m immediate`. "After the crash" is measured from just before `pg_ctl` runs.
- Each process finishes on B and is compared (`md5`) against an uninterrupted reference run.

### Crash takeover scenarios

| Scenario | How B takes over | First B quantum after crash | First B quantum after `acquire` | Result |
|---|---|---|---|---|
| `lease-cold` (M1 path) | Waits out 10 s lease, cold rebuild | 10,198–10,303 ms | 65–180 ms | 3/3 PASS |
| `force-cold` | `acquire(force)` immediately, cold rebuild | 274–357 ms | 73–157 ms | 3/3 PASS |
| **`force-hot`** | `acquire(force)` immediately, hot standby | **212 ms** | **3.0–3.9 ms** | 3/3 PASS |
| `auto-hot` | Standby workers detect expired lease | 10,050–10,054 ms | 6–11 ms | 3/3 PASS |

- **Where `force-hot`'s 212 ms goes:** nearly all of it is `pg_ctl` shutdown and test `psql` round-trips. B itself needs **3–4 ms** from `acquire` to its next quantum.
- **Cold rebuild cost** scales with time since the last checkpoint (up to 1 s of replay here) plus page restore.
- **`auto-hot`** confirms that lease-based detection costs the full lease (10 s here), which cannot be lowered below worst-case commit stalls (M1 problem 4). Sub-second failover therefore requires an external failure detector calling `acquire(pid, force => true)`, made safe by synchronous replication and the apply fence.

### Hot standby CPU cost

B must replay every computation A performs. In `force-hot`, B's standby replay consumed **1.9 s of CPU per 3 s** of A's work across all three processes:

- **`interp`:** replays at about 27M steps/s vs. 15M steps/s for A's quanta (about half a core per primary core).
- **`compress` and `churn`:** about a quarter of a core per primary core.

### Zombie test (live owner split-brain attempt)

A stays running while B calls `acquire(5002, force => true)` on `churn` at quantum 2107:

- **B's apply fence held.** A's next update (`epoch 1, quantum 2108`) arrived on B and was rejected. The apply worker for that subscription failed and retried, never acknowledging A's commit.
- **A froze with zero post-takeover work visible.** All four of A's workers blocked in `SyncRep`. Readers on A still saw pid 5002 at quantum 2107 (`epoch 1`), and A's other processes stopped advancing because uncommitted `SyncRep`-waiting transactions remain invisible to other sessions.
- **B finished correctly.** B ran pid 5002 to completion with output matching the reference `md5` (PASS).
- **Critical caveat — a cancelled wait publishes locally:** in Postgres, cancelling a synchronous-commit wait (by terminating the backend or resetting `synchronous_standby_names`) makes that commit visible on the local node. After cleanup in an earlier run, A showed quantum 2022 at `epoch 1` while B had its own quantum 2022 at `epoch 2`. **A fenced-out node has diverged and must be wiped and re-seeded from B, never resumed or read as current.**
- **Blast radius:** fencing one process freezes **all** commits on A, because its synchronous standby stops acknowledging.

### Deadlock bug found and fixed by the zombie test

The first zombie run failed: B stopped at quantum 2080 with 116 of 732 outputs. B's worker locked `proc` then wrote `page` rows, while the apply worker replaying A's transaction wrote `page` rows then updated `proc`—causing a deadlock. Postgres killed B's worker to break the cycle, and dynamic background workers are not automatically restarted.

- **Fix:** quanta now update `proc` first (so the apply fence rejects stale transactions before touching any other table), and `worker_txn()` catches errors, rolls back, and continues.
- **Rerun:** clean, with no deadlocks and no rolled-back worker transactions on either node.

## Checkpoint policy

Same methodology as M1: one process on A for 10 s, 1M fuel/quantum, `synchronous_commit = on`, one subscription on B, `lz4` pages, followed by `handoff` and a cold rebuild on B ([results/m2_checkpoint.csv](results/m2_checkpoint.csv)):

| Guest | Checkpoint policy | Quanta/s | Instr/s | WAL KB / quantum | Lag p50 / p99 (ms) | B cold rebuild |
|---|---|---|---|---|---|---|
| `interp` | every quantum | 996 | 1.00 G | 8.7 | 0.58 / 1.0 | 1.8 ms |
| `interp` | every 100 | 1,190 | 1.19 G | 7.5 | 0.49 / 0.82 | 69 ms (2.0M steps) |
| `interp` | every 1000 ms | 1,164 | 1.16 G | 7.5 | 0.56 / 1.0 | 15 ms (0.4M steps) |
| `compress` | every quantum | 772 | 1.27 G | 33.8 | 2.3 / 132 | 3.7 ms |
| `compress` | every 100 | 1,967 | 3.24 G | 4.0 | 0.23 / 12 | 16 ms |
| `compress` | every 250 ms | **2,401** | **3.96 G** | 1.0 | 0.19 / 3.8 | 3.5 ms |
| `compress` | every 1000 ms | 1,961 | 3.23 G | 0.6 | 0.20 / 0.54 | 7.5 ms |
| `churn` | every quantum | 31 | 31 M | 585 | 61 / 836 | 37 ms |
| `churn` | every 100 | 829 | 831 M | 16.4 | 117 / 1,521 | 100 ms |
| `churn` | every 250 ms | 1,405 | 1.41 G | 4.9 | 0.29 / 88 | 32 ms |
| `churn` | every 1000 ms | **1,816** | **1.82 G** | **1.3** | **0.22 / 70** | 288 ms (0.44M steps) |

- **`churn` benefits most.** Because its 12 MB heap is fully dirty within a few quanta, checkpoint bandwidth scales as `heap size ÷ interval` regardless of execution speed—only **2.4 MB/s** of WAL at a 1 s interval.
  - Compared to M1's uncompressed `K=100` best (`200` quanta/s, `137 KB`/quantum, `96 ms` p50 lag): **9x faster**, **100x less WAL/quantum**, **400x lower lag**.
  - Compared to `K=100` with `lz4` in this table: **2.2x faster** with **12x less WAL/quantum**.
  - `churn` now runs at **25% of native JIT speed**, up from 2.7% in M1.
- **`compress`** peaks at 250 ms; the lower `quanta/s` at 1000 ms is within single-run variance on this machine.
- **`interp`** has almost no dirty memory, so checkpoint policy barely changes its numbers.
- **Trade-off:** cold takeover replays up to one checkpoint interval (288 ms for `churn` at 1 s). Hot standby eliminates that replay cost on takeover.

**Recommended configuration:** `checkpoint_every = 0`, `checkpoint_ms` between `250` and `1000`, `lz4` pages, row-filtered subscriptions (`SUBS = 4` in M1's worker test), synchronous replication, and `pg_replicant.standby = on` on the replica. (Note: `spawn()` code defaults remain `checkpoint_every = 1, checkpoint_ms = 0`.)

## Dirty-tracking cost

`replicant-bench diffcost` measures full-heap shadow comparison with 1% of pages dirty ([results/diff_cost.csv](results/diff_cost.csv)):

| Heap | Diff time | Throughput |
|---|---|---|
| 16 MB | 1.2 ms | 14.7 GB/s |
| 64 MB | 4.8 ms | 14.0 GB/s |
| 256 MB | 22 ms | 12.3 GB/s |
| 1 GB | 80 ms | 13.4 GB/s |

Diffing runs only at checkpoints. With a 1 s time-based checkpoint, a 1 GB heap spends 8% of a core on diffing. **Write-barrier or page-protection dirty tracking (M1 item 5) is not needed below roughly 1 GB per process** and is deferred.

## Limits and what M2 does not solve

- **Manual re-seed after fencing.** A fenced-out node must be wiped and re-seeded manually; there is no automatic re-seed, role reversal, or B -> A replication.
- **Node-wide freeze on fence.** Because a synchronous standby stops acknowledging once its apply fence trips, fencing one process freezes all commits on the old owner. Per-process failover while keeping the old owner serving other processes would require one sync group per process, which does not scale.
- **External failure detector still needed.** Lease-based `auto_acquire` is bounded below by the worst-case commit stall (10 s on this disk). Achieving ~200 ms failover requires an outside detector calling `acquire(pid, force => true)`.
- **Standby CPU overhead:** up to one replica core per primary core in the worst case.
- **Measurement limits:** single runs on one Windows laptop with both nodes local (no network latency). The ±20% run-to-run noise figure for `quanta/s` is an estimate, not a measured confidence interval.

## Next (M3), in order of value

1. **Re-seeding and role reversal:** automatically reset and resubscribe a fenced-out node to the new owner so the pair heals itself.
2. **External failure detector:** a small sidecar watching replication health and calling `acquire(pid, force => true)` for sub-second automatic failover.
3. **On-demand standby replay for cold processes:** follow only when idle, or retain only checkpoints for low-priority processes to save replica CPU.
4. **Snapshot-based fork of a hot process:** reuse the standby replay path to fork without creating a separate row-filtered publication.

## Reproduce

From the repository root in Git Bash:

```bash
bash scripts/build_ext.sh        # stop running nodes first: Windows locks the loaded DLL
bash scripts/setup.sh            # only if ./data does not exist yet
bash scripts/m1_correctness.sh   # regression: 7/7 PASS on M2 code (writes results/m1_correctness.txt)
bash scripts/m2_takeover.sh      # -> results/m2_takeover.txt, .csv   (~8 min; crashes and restarts A)
bash scripts/m2_checkpoint.sh    # -> results/m2_checkpoint.csv       (~4 min)
cargo run --release -p replicant-bench -- diffcost   # -> results/diff_cost.csv
```
