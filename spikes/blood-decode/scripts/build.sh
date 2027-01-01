#!/usr/bin/env bash
# Build all decoders into $OUT. Needs rustc, blood 0.0.22 and a bootstrapped Rattle checkout.
set -euo pipefail
here=$(cd "$(dirname "$0")/.." && pwd)
OUT=${OUT:-$here/out}
export BLOOD=${BLOOD:-$HOME/.blood/bin/blood}
RATTLE_DIR=${RATTLE_DIR:-$HOME/rattle-spike/rattle/rattle}
mkdir -p "$OUT"

# Rust harness variants: name, cargo features, RUSTFLAGS.
rust_build() {
  (cd "$here/rust" && RUSTFLAGS="$3" cargo build --release --locked --features "$2" \
    --target-dir "target-$1" 2>/dev/null && cp "target-$1/release/harness" "$OUT/$1")
}
v3="-C target-cpu=x86-64-v3"
rust_build harness "" ""
rust_build harness-v3 "" "$v3"
rust_build harness-lut-v3 lut "$v3"
rust_build harness-autovec autovec ""
rust_build harness-autovec-v3 autovec "$v3"
rust_build harness-autovec-v3-oc autovec "$v3 -C overflow-checks=yes"
rust_build harness-literal-v3 literal "$v3"
rust_build harness-ffi blood-decode ""
rust_build harness-alloc count-allocs ""

# Blood: the straight port, and the same branch-free nibble as the Rust `autovec` feature.
(cd "$here/blood" && "$BLOOD" build decode.main.main --release -o "$OUT/dec-blood")
rm -rf "$OUT/blood-bf" && cp -r "$here/blood" "$OUT/blood-bf"
python3 -I "$here/scripts/blood_branchfree.py" "$OUT/blood-bf/src/kernel.blood"
(cd "$OUT/blood-bf" && "$BLOOD" build decode.main.main --release -o "$OUT/dec-blood-bf")

# Rattle compiles the very same kernel/flat.rs, with and without `autovec`.
lib=$(cd "$RATTLE_DIR" && bazel info execution_root 2>/dev/null)/bazel-out/k8-fastbuild/bin/library
(cd "$RATTLE_DIR" && bazel build --symlink_prefix=/ --lockfile_mode=off --output_groups=code \
  //library/{core,os,access,heap,global,alloc,std} >/dev/null 2>&1)
deps=()
for c in core os access heap global alloc std; do deps+=("$c=$lib/$c/$c.rti"); done
rattle_build() {
  local out=$1
  shift
  (cd "$here/rattle" && "$RATTLE_DIR/build/rattle" build --unproved -O3 "$@" --crate-name dec --output "$out" \
    --library-crates core,os,access,heap,global,alloc,std "${deps[@]}" dec=main.rs,core,std)
}
rattle_build "$OUT/dec-rattle"
rattle_build "$OUT/dec-rattle-autovec" --feature dec/autovec
rattle_build "$OUT/dec-rattle-literal" --feature dec/literal
