# parquet-testing at its pinned commit (whole, never a filtered clone), the crates
# competitors/Cargo.lock names, and routes/crates' crates, running none of them (port.json, step
# "fetch", in the fetch sandbox). With no routes/crates/Cargo.lock yet, it is resolved from
# competitors/' into PORT_SRC, for the `lock` step to bring back.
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
# A lock that no longer matches competitors/Cargo.toml is brought up to it, versions kept,
# and copied to PORT_SRC for the `lock` step.
if ! cargo fetch --locked --quiet --manifest-path competitors/Cargo.toml 2>/dev/null; then
  cargo fetch --quiet --manifest-path competitors/Cargo.toml
  cp competitors/Cargo.lock "$PORT_SRC/competitors-Cargo.lock"
fi
need_routes
if [ ! -e routes/crates/Cargo.lock ]; then
  # Seeded from competitors/' lock, so the bridge builds the parquet crate competitors/ pins.
  cp competitors/Cargo.lock routes/crates/Cargo.lock
  cargo fetch --quiet --manifest-path routes/crates/Cargo.toml
  cp routes/crates/Cargo.lock "$PORT_SRC/routes-Cargo.lock"
fi
cargo fetch --locked --quiet --manifest-path routes/crates/Cargo.toml
