# This reader against the parquet crate and pyarrow (README, "Speed"): the bench files written
# if missing (bench/make.py), competitors/ built as a shared library, compare.cinch built on
# Stage 3 at --opt 2 and linked with it, then bench/compare.py, which writes the run's record to
# PORT_OUT for the driver to bring back into bench/results/ (port.json, step "compare").
set -eo pipefail
. steps/env.sh
files=$(python3 -I bench/make.py "$BENCH_DATA")
cargo build --release --offline --locked --quiet --manifest-path competitors/Cargo.toml --target-dir "$COMPETITORS"
lib="$COMPETITORS/release"
stage3 compare.cinch 2 --link "$lib/libparquet_competitors.so" --link "-Wl,-rpath,$lib" 2>&1 | tail -5
python3 -I bench/compare.py "$PROGRAMS/compare" --files "$files" --record "$PORT_OUT/record.json" \
  --machine "$PORT_MACHINE" --compiler-tree "$CINCH_STAGE3_TREE" --patches "$CINCH_PATCHES" \
  --port-commit "$PORT_COMMIT" --opt 2 --lto thin
