# Architecture and implementation

This page covers the internal design of `pg_replicant`: how WebAssembly guest state maps onto PostgreSQL 17 tables, how sharded background workers execute quanta, how checkpoint-and-replay reduces write amplification, and how synchronous logical replication plus the apply-side trigger fence a live old owner. For a high-level overview, headline results, setup instructions, and SQL API reference, see [the main README](../README.md).

`pg_replicant` is a PostgreSQL 17 extension written in Rust (`pgrx` 0.20.1, `wasmtime` 51) that stores the full state of running WebAssembly processes in Postgres rows. Standard Postgres mechanisms—MVCC transactions, write-ahead logging (WAL), and logical replication—provide live migration, crash failover, process fork, and rollback:

- **Atomic state and output.** One scheduling slice (a *quantum*) runs inside one SQL transaction, committing updated registers, dirty memory pages, outputs, and syscall logs together. A replica therefore always sees a consistent prefix of the process history.
- **Logical replication as transport.** Live migration, crash failover, parallel subscriber apply, and process `fork()` all reuse Postgres publications, subscriptions, and PG15+ row filters.
- **Fencing inside Postgres.** Synchronous logical replication combined with a replica-side `BEFORE UPDATE` trigger prevents a live, partitioned old owner from getting any post-takeover commit acknowledged.

## Guest ABI and table mapping

A guest WebAssembly module exports `init(...)`, `step() -> i32` (`0` = continue, `1` = halted), linear `memory`, and its mutable globals (such as `__stack_pointer`), and imports `env.out(i64)` plus an optional blocking `env.input() -> i64`. Between `step()` calls, the guest's entire state is its linear memory and exported mutable globals.

![Overview of how pg_replicant maps a running WebAssembly process's mutable globals, 4 KB linear memory pages, outputs, and blocking inputs into PostgreSQL 17 tables on Node A and replicates them one-way to Node B](images/overview.svg)

*A running WebAssembly process commits one quantum per PostgreSQL transaction; one-way logical replication streams those rows to Node B, which can continue the process.*

## System architecture

![Architecture diagram of pg_replicant across Node A and Node B showing sharded background workers, cached hot wasmtime instances, replicant.* tables, row-filtered publications and subscriptions, parallel apply workers with the proc_apply_fence trigger, and hot standby replay](images/architecture.svg)

*Sharded background workers (`pid % n = i`) keep `wasmtime` instances hot while row-filtered subscriptions fan out apply and `proc_apply_fence` guards against stale owners.*

## Key concepts

- **Quantum and fuel.** One *quantum* is one Postgres transaction that calls `step()` until a `fuel_per_quantum` budget (wasmtime fuel, roughly Wasm instructions) is spent, without interrupting mid-step.
- **Checkpointing (state mode vs. replay mode).** In *state mode* (`checkpoint_every = 1`), every quantum diffs linear memory against a shadow copy in 4 KB pages and upserts the dirty pages into `replicant.page`. In *replay mode* (`checkpoint_every > 1` or time-based `checkpoint_ms > 0`), intermediate quanta log only `proc`, `output`, and non-deterministic `syscall` rows; a node rebuilding the process restores the latest page checkpoint and deterministically replays the logged quanta, verifying that replayed outputs match `replicant.output`.
- **Leases and the apply fence.** Each quantum checks that `owner = pg_replicant.node_name`, `lease_until` has not expired, and `lease_incarnation` matches `pg_postmaster_start_time()` (so a crashed-and-restarted node loses its lease immediately). Ownership changes bump `epoch`. On the replica, a `BEFORE UPDATE` trigger (`proc_apply_fence`, `ENABLE REPLICA`) rejects any replicated update with an older `epoch` or `quantum`. Under synchronous replication, rejecting that update prevents the apply worker from acknowledging the commit, blocking the fenced-out owner.
- **Hot standby.** When `pg_replicant.standby = on`, Node B's background workers continuously replay newly replicated quanta into cached wasmtime instances under `REPEATABLE READ` snapshots. After takeover, B continues from its warm instance without rebuilding from `replicant.page`.

## Inside one quantum

Order of operations inside a single SQL transaction (`quantum()` in [extension/src/lib.rs](../extension/src/lib.rs)); updating `replicant.proc` first ensures a replica's `proc_apply_fence` trigger fires before touching shared log or page rows:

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

## Checkpoint and replay

![Diagram showing a timeline of logged quanta between periodic 4 KB page checkpoints in replay mode, and how cold rebuild restores the latest checkpoint and deterministically replays the logged tail while verifying outputs](images/checkpoint-replay.svg)

*Replay mode avoids writing dirty pages on every quantum; rebuilding restores the latest checkpoint and deterministically replays the logged tail.*

For memory-heavy guests such as `churn` (12 MB heap), switching from per-quantum or count-based checkpoints to time-based checkpoints (`checkpoint_ms = 250..1000`) with `lz4`-compressed pages dramatically cuts WAL volume and raises throughput, while bounding cold-rebuild replay to one checkpoint interval (see [M2_REPORT.md](../M2_REPORT.md) for the full dataset):

![Dual bar chart of churn throughput in quanta per second and WAL per quantum in KB on a logarithmic scale across four checkpoint policies from results/m2_checkpoint.csv](images/checkpoint-policy-chart.svg)

*Checkpoint policy impact on `churn` (12 MB heap, `lz4` pages, single 10 s runs on one laptop; [results/m2_checkpoint.csv](../results/m2_checkpoint.csv)).*

## Crash takeover and live-owner fencing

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

## Further reading

- [README.md](../README.md) — High-level overview, headline results, limits, build/run instructions, and SQL API reference.
- [THRESHOLDS.md](../THRESHOLDS.md) — Viability criteria fixed before measurement.
- [REPORT.md](../REPORT.md), [M1_REPORT.md](../M1_REPORT.md), [M2_REPORT.md](../M2_REPORT.md) — Stage-by-stage benchmark and correctness reports.
