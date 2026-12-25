# This reader against the parquet crate and pyarrow (README, "Speed"): the bench files written
# if missing (bench/make.py), compare.cinch built on Stage 3 at --opt 2 with its routes bridged,
# by a cinch-project built from the run's own project/
# (competitors/ built into the bridge, routes/crates), then bench/compare.py, which writes the
# run's record to PORT_OUT for the driver to bring back into bench/results/ (port.json, step
# "compare"). Arguments go to compare.py: `--launches N` and `--rounds N` make a shorter trial.
set -eo pipefail
. steps/env.sh
need_routes
echo "driver: $(readlink -f "$CINCH_PROJECT")"
files=$(python3 -I bench/make.py "$BENCH_DATA")
stage3 compare.cinch 2 --route imports --crates routes/crates 2>&1 | tail -5
python3 -I bench/compare.py "$PROGRAMS/compare" --files "$files" --record "$PORT_OUT/record.json" \
  --machine "$PORT_MACHINE" ${PORT_HOST:+--host "$PORT_HOST"} --compiler-tree "$CINCH_STAGE3_TREE" --patches "$CINCH_PATCHES" \
  --port-commit "$PORT_COMMIT" $(source_args) --opt 2 --lto thin "$@"
