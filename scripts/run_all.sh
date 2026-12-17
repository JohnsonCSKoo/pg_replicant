#!/usr/bin/env bash
# Reproduce everything from scratch. ~15 minutes. Needs PostgreSQL 17 binaries and Node.js.
set -euo pipefail
cd "$(dirname "$0")/.."
bash scripts/setup.sh
for i in 1 2 3; do node baseline/vm.js 10000000; done | tee results/baseline.txt
bash scripts/test_correctness.sh
bash scripts/bench.sh
bash scripts/bench_extra.sh
bash scripts/stretch.sh
