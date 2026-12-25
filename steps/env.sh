# Sourced by every step: where parquet-testing and the programs live in the places the runner
# gives (PORT_SRC, PORT_CACHE), and the one build line every step shares.
export LANG=C.UTF-8
# Apache's Parquet test files (apache/parquet-testing), at the commit upstream.json pins (entry
# "parquet-testing", with its licence), read here so the pin is written once. Only data/ is
# read: the files the conformance run reads, each also read by pyarrow.
read -r TESTING_REPO TESTING_COMMIT < <(python3 -I -c '
import json; u = json.load(open("upstream.json"))["upstreams"]["parquet-testing"]; print(u["repo"], u["commit"])')
TESTING_SRC="$PORT_SRC/parquet-testing"
# Stage 3's programs (the suite, the conformance reader and writer, the benches), the
# competitors' cargo target, and the bench files bench/make.py writes with pyarrow: caches.
PROGRAMS="$PORT_CACHE/programs"
COMPETITORS="$PORT_CACHE/competitors"
BENCH_DATA="$PORT_CACHE/bench-data"
# The reference reader is pyarrow, the machine's python3-pyarrow (Arrow C++, Apache-2.0), which
# its runner's owner installs and the routes' embedded CPython imports; the Rust reference is the
# `parquet` crate, built into the routes' bridge through competitors/.

# Build ENTRY with Stage 3 at OPT into PROGRAMS, with any further arguments.
stage3() {
  local entry=$1 opt=$2; shift 2
  CINCH_SHARED_CACHE="$CINCH_STAGE3_CACHE" "$CINCH_PROJECT" --stage "$CINCH_STAGE3" --root . \
    --out "$PROGRAMS" --opt "$opt" "$@" "$entry"
}

# What a build said, short: its first 60 lines, where an error is named, and its last 20.
brief() {
  awk 'NR <= 60 { print; next } { last[NR % 20] = $0 }
       END { if (NR > 80) print "[" NR - 80 " lines left out]"
             for (i = (NR > 80 ? NR - 19 : 61); i <= NR; i++) print last[i % 20] }'
}

# The routes' sources, shipped from cinch-bindings as project/ (port.json, sources).
need_routes() {
  [ -d project/route ] || { echo "no route sources under project/ (port.json, sources)" >&2; exit 1; }
}

# Build cinch-project from the run's own project/ and point CINCH_PROJECT at it: a --route build
# refuses a driver whose route sources differ from the ones the run ships. The sources are copied
# into PORT_CACHE, so their path is the same every run and an unchanged driver is not rebuilt;
# the copy's manifest names the compiler tree's cinch-bootstrap crate, with scalar-imports where
# that crate has it, as the runner's own driver is built. cinch-bindings' LICENSE goes beside it,
# where the driver's sources read it.
own_driver() {
  local src="$PORT_CACHE/driver/project" features=()
  mkdir -p "$PORT_CACHE/driver" && rm -rf "$src" && cp -a project "$src" &&
    cp -a LICENSE "$PORT_CACHE/driver/" || return
  sed -i "s|^cinch-bootstrap = .*|cinch-bootstrap = { path = \"$CINCH_STAGE3_TREE/tools/cinch-bootstrap\" }|" "$src/Cargo.toml"
  grep -qF "$CINCH_STAGE3_TREE" "$src/Cargo.toml" || { echo "project/Cargo.toml names no cinch-bootstrap" >&2; return 1; }
  if grep -qr 'fn import_scalars' "$CINCH_STAGE3_TREE/tools/cinch-bootstrap/src"; then
    features=(--features scalar-imports)
  fi
  cargo build --release --offline --quiet --manifest-path "$src/Cargo.toml" \
    --target-dir "$PORT_CACHE/driver/target" --bin cinch-project "${features[@]}" || return
  CINCH_PROJECT="$PORT_CACHE/driver/target/release/cinch-project"
}

# The other repositories this run read and their commits, as bench/compare.py's --source words.
source_args() {
  python3 -I -c 'import json, os; print(" ".join(f"--source {n}={c}" for n, c in json.loads(os.environ.get("PORT_SOURCES") or "{}").items()))'
}
