# Milestone 2: cheaper checkpoints, fast and safe takeover

**Verdict: M2 passes.** The four M2 items that were built all landed and were measured. The
fifth, smarter dirty tracking, turned out not to be needed yet.

- **Time-based checkpoints** run churn 2.2x faster than M1's best mode while writing 12x less WAL
  per quantum, and cut its replication lag from about 100 ms to 0.2 ms.
- **Takeover no longer waits out the lease.** B now rejects every replicated write from an owner
  it has taken over from (the **apply fence**). Under synchronous replication, B can take over
  at once and still lose nothing that was acknowledged.
- **Hot standby.** B's workers keep each of A's processes live by replaying the log as it
  arrives. B then runs its first quantum **3–6 ms** after taking over, against 65–180 ms for a
  cold rebuild. The end-to-end time from a crash to B's first quantum fell from **10.2 s (M1)
  to 0.21 s**.

Every run in both suites, including a deliberate attempt at split brain, ended with output
byte-identical to an uninterrupted run.

Two things M1 got wrong, both found by M2's tests:

1. **The lease alone never made takeover safe.** In M1 the owner renews its own lease. An owner
   that is alive but cut off from B keeps renewing it and keeps running, while B sees the lease
   expire and takes over. Both nodes then run the same process. Only synchronous replication
   stops this. A cut-off owner cannot get a commit acknowledged, and with the apply fence it
   cannot get one acknowledged after a takeover either. **Use synchronous replication for any
   process whose takeover must be safe.** Under asynchronous replication, the lease is only a
   failure detector.
2. **A latent cache bug:** an error in the middle of a quantum could leave a process's in-memory
   copy ahead of its rows. Entries are now marked invalid while a quantum is running.

## What changed

| Change | Where |
|---|---|
| lz4 is the default compression for `page.data` (M1 measured 6.5–7.5x less WAL for churn) | schema |
| `checkpoint_ms`: a checkpoint is also taken when the last one is this old. `checkpoint_every = 0` turns off count-based checkpoints. New columns: `ck_time`, `checkpoints` | `spawn(..., checkpoint_every, checkpoint_ms)` |
| `run_epoch`: the epoch in which the latest quantum ran. Cached instances are keyed on it instead of `epoch`, so a cached instance survives an ownership change | `proc` |
| **Apply fence**: a `BEFORE UPDATE` trigger on `proc` that fires only in the apply worker (`ENABLE REPLICA`). It raises an error on any replicated update that moves the row to an older epoch or an earlier quantum | `replicant.apply_fence()` |
| `acquire(pid, force => true)`: takes over without waiting for the lease | SQL API |
| **Hot standby**: with `pg_replicant.standby = on`, worker *i* also follows the processes with `pid % n = i` that other nodes own. Each pass uses one REPEATABLE READ snapshot and replays the newly logged quanta into the in-memory copy, verified against the logged outputs. A replica stops at each new checkpoint to reset its dirty-page shadow, so the first checkpoint after a takeover writes every page that differs from the stored ones | `follow()`, `sync_hot()` |
| `pg_replicant.auto_acquire`: standby workers take over a process once its owner's lease expires | GUC |
| An owner whose in-memory copy is behind its row catches up by replaying the gap, instead of rebuilding | `sync_hot()` |
| A quantum writes the `proc` row **before** its output, syscall and page rows | `quantum()` |
| Workers catch errors, roll back and continue, instead of exiting | `worker_txn()` |
| `replicant.worker_stat`: per-worker counters (quanta, rebuilds, standby replay) | table, not replicated |

## Takeover ([results/m2_takeover.txt](results/m2_takeover.txt), [csv](results/m2_takeover.csv))

**Setup:**
- Four row-filtered subscriptions, all synchronous: `synchronous_standby_names = 'FIRST 4 (sub_rep_0..3)'`, and each subscription has `synchronous_commit = on`.
- Four workers on A run interp (102M steps), compress (256k steps) and churn (3M steps), with a checkpoint every 1000 ms. Four workers run on B.
- After 3 s, A is stopped with `pg_ctl stop -m immediate`.
- Each process then runs to completion on B and is compared with an uninterrupted run.
- "After the crash" is measured from just before the stop command.

| Scenario | How B takes over | B's first quantum after the crash | After the acquire | Result |
|---|---|---|---|---|
| lease-cold (M1 path) | waits out the 10 s lease, then rebuilds cold | 10,198–10,303 ms | 65–180 ms | 3/3 PASS |
| force-cold | `acquire(force)` at once, cold rebuild | 274–357 ms | 73–157 ms | 3/3 PASS |
| **force-hot** | `acquire(force)` at once, hot standby | **212 ms** | **3.0–3.9 ms** | 3/3 PASS |
| auto-hot | standby workers detect the expired lease | 10,050–10,054 ms | 6–10 ms | 3/3 PASS |

- **Where force-hot's 212 ms goes:** almost all of it is `pg_ctl` and the test's `psql`
  round-trips. B itself needs only 3–4 ms from the takeover to its next quantum.
- **Cold rebuild cost:** it grows with the time since the last checkpoint (up to 1 s of replay
  here), plus page restore.
- **auto-hot:** shows that detection-by-lease costs exactly the lease (10 s here). The lease must
  stay above the worst commit stall (M1 problem 4). Fast takeover therefore needs an outside
  failure detector that calls `acquire(force)`, made safe by the sync standby and the apply
  fence.

**The cost of the hot standby is CPU on B.** B replays everything A computes. In the force-hot
run, B's standby replay took 1.9 s of CPU per 3 s of A's work across the three processes:
- **interp:** replay runs at about 27M steps/s, against 15M steps/s for A's quanta. That is
  about half a core for each core A spends on interp.
- **compress and churn:** about a quarter of a core.

**Zombie test: A stays up and keeps running while B takes over.** B force-acquired churn (pid 5002)
at quantum 2107 while A's worker kept stepping it. Then:

- **B's fence held.** A's next update (epoch 1, quantum 2108) reached B and the fence rejected it.
  The apply worker for that subscription fails and retries, so it never acknowledges A's commit.
- **A froze, and none of its frozen work became visible.**
  - All four of A's workers sat in `SyncRep` waits.
  - Readers on A still saw pid 5002 at quantum 2107 (epoch 1), and A's other processes stopped
    advancing.
  - Everything after the takeover stayed invisible, because a waiting commit is not visible to
    other sessions.
- **B finished the process correctly.** It ran pid 5002 to completion with output identical to
  the reference (PASS).
- **Caveat: a cancelled wait publishes the commit locally.** Postgres makes a commit whose
  synchronous wait is cancelled (by terminating the backend or resetting
  `synchronous_standby_names`) visible on the local node. After cleanup, an earlier run showed A
  at quantum 2022, epoch 1, while B had its own quantum 2022 at epoch 2. A fenced-out node has
  therefore diverged. It must be re-seeded from B, never resumed or read as current.
- **Cost: A stops entirely, not just for the one process.** A synchronous standby that stops
  acknowledging blocks every commit on A.

**The bug this test found:**
- **Deadlock.** The first zombie run failed: B stopped at quantum 2080, with 116 of 732 outputs.
  - B's worker locked `proc` and then wrote pages. The apply worker, replaying A's quantum, wrote
    pages and then updated `proc`, so they deadlocked.
  - Postgres killed B's worker to break the deadlock, and a dynamic background worker is not
    restarted.
- **Fix:** quanta now write `proc` first, so the fence rejects a stale transaction before it
  touches any other row. Workers also survive errors.
- **Rerun:** clean, with no deadlocks and no rolled-back worker transactions on either node.

## Checkpoint policy ([results/m2_checkpoint.csv](results/m2_checkpoint.csv))

M1's method: one process on A for 10 s, 1M fuel per quantum, synchronous commit, B subscribed
with one subscription, lz4 pages. Then a handoff and a cold rebuild on B.

| Guest | Checkpoint | Quanta/s | Instr/s | WAL KB/quantum | Lag p50 / p99 ms | B cold rebuild |
|---|---|---|---|---|---|---|
| interp | every quantum | 996 | 1.00 G | 8.7 | 0.58 / 1.0 | 1.8 ms |
| interp | every 100 | 1,190 | 1.19 G | 7.5 | 0.49 / 0.82 | 69 ms (2.0M steps) |
| interp | every 1000 ms | 1,164 | 1.16 G | 7.5 | 0.56 / 1.0 | 15 ms (0.4M steps) |
| compress | every quantum | 772 | 1.27 G | 33.8 | 2.3 / 132 | 3.7 ms |
| compress | every 100 | 1,967 | 3.24 G | 4.0 | 0.23 / 12 | 16 ms |
| compress | every 250 ms | **2,401** | **3.96 G** | 1.0 | 0.19 / 3.8 | 3.5 ms |
| compress | every 1000 ms | 1,961 | 3.23 G | 0.6 | 0.20 / 0.54 | 7.5 ms |
| churn | every quantum | 31 | 31 M | 585 | 61 / 836 | 37 ms |
| churn | every 100 | 829 | 831 M | 16.4 | 117 / 1,521 | 100 ms |
| churn | every 250 ms | 1,405 | 1.41 G | 4.9 | 0.29 / 88 | 32 ms |
| churn | every 1000 ms | **1,816** | **1.82 G** | **1.3** | **0.22 / 70** | 288 ms (0.44M steps) |

- **Churn gains the most.** Its 12 MB heap is fully dirty within a few quanta, so checkpoint
  cost is about heap size ÷ interval, whatever the speed. At 1 s that is 2.4 MB/s of WAL.
  - Against M1's best churn mode (K=100 without compression: 200 quanta/s, 137 KB per quantum,
    96 ms lag p50), churn is 9x faster, writes 100x less WAL per quantum, and lags 400x less.
  - Against K=100 with lz4 in this table, churn is 2.2x faster with 12x less WAL.
  - It now runs at 25% of native JIT speed, up from 2.7%.
- **compress** peaks at 250 ms. In the 1000 ms run, quanta/s dropped, which is within the noise
  of single 10 s runs on this machine.
- **interp** has almost no state, so the checkpoint policy makes little difference.
- **The trade-off is replay on a cold takeover.** A cold rebuild replays up to one interval of
  work (288 ms for churn at 1 s). The hot standby removes that cost.

**Recommended defaults:** `checkpoint_every = 0`, `checkpoint_ms` between 250 and 1000, lz4
pages, row-filtered subscriptions (`SUBS = 4` in M1's worker test), synchronous replication, and
standby workers on the replica.

## Dirty-tracking cost ([results/diff_cost.csv](results/diff_cost.csv))

`replicant-bench diffcost` compares the whole heap against its shadow copy, with 1% of pages
dirty:

| Heap | Diff time | Throughput |
|---|---|---|
| 16 MB | 1.2 ms | 14.7 GB/s |
| 64 MB | 4.8 ms | 14.0 GB/s |
| 256 MB | 22 ms | 12.3 GB/s |
| 1 GB | 80 ms | 13.4 GB/s |

The diff runs only at checkpoints. With time-based checkpoints, a 1 GB heap checkpointed once a
second spends 8% of a core on diffing. **Write-barrier or page-protection tracking (M1 item 5)
is not needed below roughly 1 GB per process.** It is deferred.

## What M2 does not solve

- **Re-joining a fenced-out node is manual.** The node must be wiped and re-seeded. There is no
  automatic re-seed or role reversal, and no B → A replication.
- **A frozen owner stops everything on that node.** The fence freezes the whole old owner, not
  just the one process, because its synchronous standby stops acknowledging. Per-process
  failover with the owner still serving other processes would need one sync group per process,
  which does not scale.
- **Takeover still needs a failure detector.** The lease is safe but slow: at least the worst
  commit stall, which was 10 s on this disk. Something outside the database has to call
  `acquire(force)` to get the ~200 ms number.
- **Standby CPU is one replica core per primary core** in the worst case.
- **Measurement limits:** single runs on one Windows laptop, with both nodes on the same
  machine. Run-to-run noise is around ±20% for quanta/s.

## Next (M3), in order of value

1. **Re-seeding and role reversal:** a fenced-out node resubscribes to the new owner after a
   reset, so the pair heals itself.
2. **An outside failure detector** (for example, a small sidecar watching replication status)
   that calls `acquire(force)`, giving sub-second automatic failover.
3. **Standby replay only on demand for cold processes:** follow when idle, or keep only
   checkpoints for processes with a low takeover-latency priority, to cut standby CPU.
4. **Snapshot-based fork of a hot process** without a separate publication: reuse the standby
   replay path.

## Reproduce

```bash
cd /c/projects/pg_replicant
bash scripts/build_ext.sh        # stop the nodes first if they are running: the DLL is locked while loaded
bash scripts/setup.sh            # only if ./data does not exist yet
bash scripts/m1_correctness.sh   # regression: 7/7 PASS on the M2 code (writes results/m1_correctness.txt)
bash scripts/m2_takeover.sh      # -> results/m2_takeover.txt, .csv   (~8 min; crashes and restarts A)
bash scripts/m2_checkpoint.sh    # -> results/m2_checkpoint.csv       (~4 min)
cargo run --release -p replicant-bench -- diffcost   # -> results/diff_cost.csv
```
