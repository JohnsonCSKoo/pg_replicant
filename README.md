# pg_replicant

Processes whose whole state lives in Postgres rows. Postgres logical replication, MVCC and the
WAL provide migration, failover, fork and rollback.

- **[REPORT.md](REPORT.md)**: the proof of concept. A toy VM in PL/pgSQL, the viability verdict,
  and the numbers.
- **[M1_REPORT.md](M1_REPORT.md)**: milestone 1. The `pg_replicant` pgrx extension running real
  WebAssembly programs, with correctness under migration, crash and fork, and efficiency per
  workload type.
- **[M2_REPORT.md](M2_REPORT.md)**: milestone 2. Time-based checkpoints, the apply-side epoch
  fence, safe immediate takeover under synchronous replication, and hot standby replicas.
- [THRESHOLDS.md](THRESHOLDS.md): viability thresholds, written before measuring.

| Path | What |
|---|---|
| `extension/` | the `pg_replicant` extension (pgrx 0.20.1, PG17; `vendor/pgrx` carries a Windows fix) |
| `crates/replicant-core` | Wasm executor: fuel-bounded quanta, 4 KB dirty pages, snapshot/restore, syscall log |
| `crates/replicant-bench` | native-speed dirty-rate measurement; `diffcost` mode |
| `guests/` | guest programs (interp, compress, churn, accum) compiled to wasm32 |
| `sql/schema.sql` | the POC's PL/pgSQL VM |
| `scripts/` | build, two-node setup, tests and benchmarks (`run_all.sh` runs everything) |
| `baseline/vm.js` | the POC VM in plain JavaScript |
| `results/` | raw outputs behind both reports |

Quick start (Windows, Git Bash): `bash scripts/run_all.sh`
