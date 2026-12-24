# profile.cinch built by Stage 3 at --opt 2, the bench files written if missing (bench/make.py),
# then the reader under a profiler: `callgrind CODEC [K] [LINES] [INCLUSIVE]` prints the top
# LINES of callgrind_annotate (--inclusive=INCLUSIVE, no by default), `perf CODEC [K] [LINES]`
# the top of perf report. CODEC names a bench file (none, snappy, gzip, ...); K reads, 1 by
# default; LINES 40. The program's own output (its answer) is printed first, then the
# profiler's totals; a refused build prints the build's last 30 lines. The profile's output
# stays in PORT_CACHE, replaced by the next run (port.json, step "profile").
set -eo pipefail
. steps/env.sh
tool=$1 codec=$2 k=${3:-1} lines=${4:-40}
python3 -I bench/make.py "$BENCH_DATA" > /dev/null
if ! stage3 profile.cinch 2 > "$PORT_CACHE/build.log" 2>&1; then
  tail -30 "$PORT_CACHE/build.log" >&2; exit 1
fi
tail -1 "$PORT_CACHE/build.log"
exe=("$PROGRAMS/profile" "$BENCH_DATA/$codec.parquet" "$k")
case $tool in
  callgrind)
    valgrind --tool=callgrind --callgrind-out-file="$PORT_CACHE/callgrind.out" \
      --log-file="$PORT_CACHE/callgrind.log" "${exe[@]}"
    tail -3 "$PORT_CACHE/callgrind.log"
    callgrind_annotate --inclusive="${5:-no}" "$PORT_CACHE/callgrind.out" 2>/dev/null | head -"$lines" ;;
  perf)
    perf record -g -o "$PORT_CACHE/perf.data" "${exe[@]}" 2> "$PORT_CACHE/perf.log"
    tail -2 "$PORT_CACHE/perf.log"
    perf report -i "$PORT_CACHE/perf.data" --no-children --stdio 2>/dev/null | grep -E "^ +[0-9]" | head -"$lines" ;;
  *) echo "profile: the first argument is callgrind or perf" >&2; exit 64 ;;
esac
