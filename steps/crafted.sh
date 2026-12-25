# The crafted files alone: build pqread.cinch and pqwrite.cinch with Stage 3 and competitors/' pq2ipc, run
# conformance/malformed.py, then the test suite (steps/stage3.sh). A short job, where the
# conformance step, which runs both too, takes parquet-testing's whole corpus. The report is
# packed into PORT_OUT, as conformance's is (port.json, step "crafted"). Argument: the
# optimisation level (2).
set -o pipefail
. steps/env.sh
opt=${1:-2}
rm -f "$PROGRAMS/pqread" "$PROGRAMS/pqwrite"
stage3 pqread.cinch "$opt" 2>&1 | brief
stage3 pqwrite.cinch "$opt" 2>&1 | brief
[ -x "$PROGRAMS/pqread" ] || { echo "pqread: build failed"; exit 1; }
[ -x "$PROGRAMS/pqwrite" ] || { echo "pqwrite: build failed"; exit 1; }
cargo build --release --offline --locked --quiet --manifest-path competitors/Cargo.toml \
  --target-dir "$COMPETITORS" --bin pq2ipc || exit 1
mkdir -p report
code=0
python3 -I conformance/malformed.py "$PROGRAMS/pqread" report "$COMPETITORS/release/pq2ipc" --writer "$PROGRAMS/pqwrite" || code=$?
bash steps/stage3.sh "$opt" | tail -20 | tee report/malformed.txt || code=$?
tar -czf "$PORT_OUT/report.tar.gz" -C report .
exit $code
