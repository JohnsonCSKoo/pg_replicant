#!/usr/bin/env bash
# Build the guests and install the pg_replicant extension into ./pgdist, a relocatable copy of
# the PostgreSQL 17 install (Program Files is not writable). One-time prerequisites, all
# user-level and kept in ./tools: LLVM 18 (clang + libclang for bindgen) and cargo-pgrx 0.20.1.
# Also needs Visual Studio (Build Tools) with the C++ workload, which Rust's MSVC target needs anyway.
#   bash scripts/build_ext.sh
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PGSRC="${PGSRC:-/c/Program Files/PostgreSQL/17}"

if [ ! -x pgdist/bin/pg_config.exe ]; then
  mkdir -p pgdist
  for d in bin lib include share; do cp -r "$PGSRC/$d" pgdist/; done
fi
if [ ! -x tools/llvm/bin/clang.exe ]; then
  mkdir -p tools
  curl -sL -o tools/LLVM-18.1.8-win64.exe \
    https://github.com/llvm/llvm-project/releases/download/llvmorg-18.1.8/LLVM-18.1.8-win64.exe
  "/c/Program Files/7-Zip/7z.exe" x -y -otools/llvm tools/LLVM-18.1.8-win64.exe >/dev/null
fi
command -v cargo-pgrx >/dev/null || cargo install cargo-pgrx --version 0.20.1 --locked

export LIBCLANG_PATH="$(cygpath -w "$ROOT/tools/llvm/bin")"
export CLANG_PATH="$(cygpath -w "$ROOT/tools/llvm/bin/clang.exe")"

# clang (bindgen) needs the MSVC and Windows SDK headers that a VS developer prompt sets up.
VCVARS="${VCVARS:-$(ls "/c/Program Files (x86)/Microsoft Visual Studio/"*/*/VC/Auxiliary/Build/vcvars64.bat \
                       "/c/Program Files/Microsoft Visual Studio/"*/*/VC/Auxiliary/Build/vcvars64.bat 2>/dev/null | head -1 || true)}"
{
  echo "@call \"$(cygpath -w "$VCVARS")\" >nul"
  echo "@echo INCLUDE=%INCLUDE%"
  echo "@echo LIB=%LIB%"
} > tools/vcenv.bat
while IFS='=' read -r k v; do
  export "$k=$v"
done < <(cmd //c "$(cygpath -w "$ROOT/tools/vcenv.bat")" 2>/dev/null | tr -d '\015' | grep -E '^(INCLUDE|LIB)=')

PGC="$(cygpath -m "$ROOT/pgdist/bin/pg_config.exe")"
mkdir -p ~/.pgrx
[ -f ~/.pgrx/config.toml ] || printf "[configs]\npg17 = '%s'\n" "$PGC" > ~/.pgrx/config.toml

(cd guests && cargo build --release)
(cd extension && cargo pgrx install --release --pg-config "$PGC")
