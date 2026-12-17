#!/usr/bin/env bash
# Reproduce everything from scratch: POC (~15 min), milestone 1 (~20 min), milestone 2 (~15 min).
# Needs PostgreSQL 17, Visual Studio Build Tools (C++), Rust, Node.js, 7-Zip and Git Bash.
set -euo pipefail
cd "$(dirname "$0")/.."
bash scripts/build_ext.sh
bash scripts/setup.sh
# --- POC ---
for i in 1 2 3; do node baseline/vm.js 10000000; done | tee results/baseline.txt
bash scripts/test_correctness.sh
bash scripts/bench.sh
bash scripts/bench_extra.sh
bash scripts/stretch.sh
# --- milestone 1 ---
cargo run --release -p replicant-bench -- guests/target/wasm32-unknown-unknown/release 2
bash scripts/m1_correctness.sh
bash scripts/m1_bench.sh
GUESTS="compress churn" PAGE_COMPRESSION=lz4 CSV=results/m1_bench_lz4.csv bash scripts/m1_bench.sh
SUBS=1 bash scripts/m1_workers.sh
SUBS=4 bash scripts/m1_workers.sh
# --- milestone 2 ---
bash scripts/m2_takeover.sh
bash scripts/m2_checkpoint.sh
cargo run --release -p replicant-bench -- diffcost
