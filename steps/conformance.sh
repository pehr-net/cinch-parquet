# Build pqread.cinch, pqwrite.cinch and bitcheck.cinch with Stage 3 and competitors/' pq2ipc, then run
# conformance/run.py (the reader against pyarrow, or the parquet crate where pyarrow refuses a
# file) and conformance/write.py (what the writer writes, read by pyarrow) over
# parquet-testing's data/, then bitcheck.cinch (the ALP columns against the PLAIN ones beside them,
# bit for bit), conformance/malformed.py (whole files with one crafted field, refused with their
# reason) and tests/malformed.cinch (pages and footers that must be refused). The report directory
# is packed into PORT_OUT for the driver to unpack into scratch/conformance/ (port.json, step
# "conformance"), and the counts go to conformance/result.json (conformance/result.py). Argument: the optimisation level (2).
set -o pipefail
. steps/env.sh
opt=${1:-2}
rm -f "$PROGRAMS/pqread" "$PROGRAMS/pqwrite" "$PROGRAMS/bitcheck"
stage3 pqread.cinch "$opt" 2>&1 | brief
stage3 pqwrite.cinch "$opt" 2>&1 | brief
stage3 bitcheck.cinch "$opt" 2>&1 | brief
[ -x "$PROGRAMS/pqread" ] || { echo "pqread: build failed"; exit 1; }
[ -x "$PROGRAMS/pqwrite" ] || { echo "pqwrite: build failed"; exit 1; }
[ -x "$PROGRAMS/bitcheck" ] || { echo "bitcheck: build failed"; exit 1; }
cargo build --release --offline --locked --quiet --manifest-path competitors/Cargo.toml \
  --target-dir "$COMPETITORS" --bin pq2ipc || exit 1
mkdir -p report
python3 -I conformance/run.py "$PROGRAMS/pqread" "$TESTING_SRC/data" report "$COMPETITORS/release/pq2ipc"
code=$?
python3 -I conformance/write.py "$PROGRAMS/pqwrite" "$TESTING_SRC/data" report "$PORT_CACHE/written" || code=$?
python3 -I conformance/malformed.py "$PROGRAMS/pqread" report "$COMPETITORS/release/pq2ipc" --writer "$PROGRAMS/pqwrite" || code=$?
bash steps/stage3.sh "$opt" | tail -20 | tee report/malformed.txt || code=$?
"$PROGRAMS/bitcheck" "$TESTING_SRC/data/alp_extended.zstd.parquet" 2>&1 | tee report/bitcheck.txt || code=$?
python3 -I conformance/result.py report "$PORT_OUT/result.json" || code=$?
tar -czf "$PORT_OUT/report.tar.gz" -C report .
exit $code
