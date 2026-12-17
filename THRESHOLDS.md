# Viability thresholds (fixed before any measurement)

Written before running anything, so the verdict cannot be fitted to the numbers.

The question is whether a process whose whole state lives in Postgres rows, checkpointed
by commits and shipped by logical replication, is fast enough to be a useful substrate.
"Useful" here means a control-plane or workflow-grade machine (think durable interpreters,
agent runtimes, sandboxed job executors). It does not mean competing with native code.
A native interpreter does 10^8 to 10^9 simple steps/s, so a raw overhead factor of 1000x or
more is expected and is not, on its own, disqualifying.

| # | Metric | Viable | Marginal | Not viable | Why this number |
|---|--------|--------|----------|------------|-----------------|
| T1 | VM steps/s on A, best batched config, durable (`synchronous_commit=on`), replication running | >= 10,000 | 1,000 to 10,000 | < 1,000 | 10k/s is a slow scripting language. Below 1k/s the state machine is slower than a person typing. |
| T2 | Replication lag A commit to visible on B, at the T1 config, p50 / p99 | <= 20 ms / <= 100 ms | p99 <= 1 s | p99 > 1 s, or lag grows without bound (B cannot keep up) | Migration/failover needs B to be close behind. 100 ms is below human-noticeable cutover latency. Unbounded lag means B can never take over. |
| T3 | Durable checkpoints (commits) per second on A, `synchronous_commit=on` | >= 200 | 50 to 200 | < 50 | Bounds how fine-grained a crash-consistent checkpoint can be. 200/s is a 5 ms checkpoint interval. |
| T4 | WAL bytes per checkpoint for a process with 64 KB of state of which one page changed | <= 16 KB (roughly the dirty data, plus overhead) | 16 KB to 64 KB | >= the full state size every checkpoint | If every checkpoint rewrites the whole state, WAL volume scales with memory size, not with work done, and the design cannot hold real-sized processes. |
| T5 | Correctness | B's final output identical to an uninterrupted run, after both graceful cutover and a crash | n/a | any lost or duplicated step | Non-negotiable. |

Verdict rule: viable at this granularity only if T1, T2, T3 and T5 are in the viable band.
T4 judges whether whole-row state is the right representation; failing it with a paged
representation passing it means "viable with a design change", not a fail.

Hardware: a single Windows 11 laptop/desktop, 16 logical CPUs, both instances on the same
disk. Numbers are for one host; cross-host network latency would add to T2.
