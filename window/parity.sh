#!/usr/bin/env bash
# RATTLE_ROOT points at the bootstrapped checkout containing build/rattle and library/.
set -euo pipefail
cd "$(dirname "$0")"
lib="${RATTLE_ROOT:?set RATTLE_ROOT to the Rattle compiler directory}/library"
mkdir -p target
"$RATTLE_ROOT/build/rattle" build --unproved --crate-name parity --output target/parity \
    --library-crates core,os,access,heap,global,alloc,std \
    "core=$lib/core/src/lib.rt" "os=$lib/os/src/lib.rt,core" \
    "access=$lib/access/src/lib.rt,core,os" "heap=$lib/heap/src/lib.rt,core,access,os" \
    "global=$lib/global/src/lib.rt,core" "alloc=$lib/alloc/src/lib.rt,core,global" \
    "std=$lib/std/src/lib.rt,core,access,alloc,global,heap,os" \
    nuthatch_window=src/lib.rt,core parity=examples/parity/main.rt,core,std,nuthatch_window
cargo run --locked --quiet --example parity > target/cargo.txt
target/parity > target/rattle.txt
cmp target/cargo.txt target/rattle.txt
count=$(wc -l < target/cargo.txt)
if (( count != 81 + 3 * 4096 )); then
    echo "Unexpected corpus size: $count" >&2
    exit 1
fi
echo "Matched $count window cases"
