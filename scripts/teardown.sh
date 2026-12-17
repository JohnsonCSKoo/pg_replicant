#!/usr/bin/env bash
# Stop both clusters and delete all data (including the multi-GB WAL archive).
source "$(dirname "$0")/env.sh"
for n in A B R; do pg_ctl -D "$ROOT/data/$n" stop -m fast 2>/dev/null; done
rm -rf "$ROOT/data"
