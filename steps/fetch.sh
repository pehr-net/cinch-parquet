# parquet-testing at its pinned commit (whole, never a filtered clone), and the crates
# competitors/Cargo.lock names, running none of them (port.json, step "fetch", in the fetch
# sandbox).
set -e
. steps/env.sh
if [ ! -e "$TESTING_SRC/.fetched" ]; then
  rm -rf "$TESTING_SRC"
  git clone --quiet --no-checkout "$TESTING_REPO" "$TESTING_SRC"
  git -c safe.directory='*' -C "$TESTING_SRC" checkout --quiet "$TESTING_COMMIT"
  touch "$TESTING_SRC/.fetched"
fi
git -c safe.directory='*' -C "$TESTING_SRC" log -1 --format='parquet-testing %H %cs'
ls "$TESTING_SRC/data" | wc -l
cargo fetch --locked --quiet --manifest-path competitors/Cargo.toml
