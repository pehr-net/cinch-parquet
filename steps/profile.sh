# profile.cinch built by Stage 3 at --opt 2, the bench files written if missing (bench/make.py),
# then the reader under a profiler: `callgrind CODEC [K] [LINES] [INCLUSIVE]` prints the top
# LINES of callgrind_annotate (--inclusive=INCLUSIVE, no by default), `perf CODEC [K] [LINES]`
# the top of perf report. CODEC names a bench file (none, snappy, gzip, ...); K reads, 1 by
# default; LINES 40. The profile's output stays in PORT_CACHE, replaced by the next run
# (port.json, step "profile").
set -eo pipefail
. steps/env.sh
tool=$1 codec=$2 k=${3:-1} lines=${4:-40}
python3 -I bench/make.py "$BENCH_DATA" > /dev/null
stage3 profile.cinch 2 2>&1 | tail -1
exe=("$PROGRAMS/profile" "$BENCH_DATA/$codec.parquet" "$k")
case $tool in
  callgrind)
    valgrind --tool=callgrind --callgrind-out-file="$PORT_CACHE/callgrind.out" "${exe[@]}" 2>&1 | tail -3
    callgrind_annotate --inclusive="${5:-no}" "$PORT_CACHE/callgrind.out" 2>/dev/null | head -"$lines" ;;
  perf)
    perf record -g -o "$PORT_CACHE/perf.data" "${exe[@]}" 2>&1 | tail -2
    perf report -i "$PORT_CACHE/perf.data" --no-children --stdio 2>/dev/null | grep -E "^ +[0-9]" | head -"$lines" ;;
  *) echo "profile: the first argument is callgrind or perf" >&2; exit 64 ;;
esac
