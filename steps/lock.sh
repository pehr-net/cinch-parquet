# Bring back the lockfiles the fetch step resolved (port.json, step "lock"; reads PORT_SRC,
# writes to PORT_OUT): each as the fetch step left it, or the committed one where it changed nothing.
set -e
. steps/env.sh
if [ -e "$PORT_SRC/routes-Cargo.lock" ]; then
  cp "$PORT_SRC/routes-Cargo.lock" "$PORT_OUT/routes-Cargo.lock"
else
  cp routes/crates/Cargo.lock "$PORT_OUT/routes-Cargo.lock"
fi
if [ -e "$PORT_SRC/competitors-Cargo.lock" ]; then
  cp "$PORT_SRC/competitors-Cargo.lock" "$PORT_OUT/competitors-Cargo.lock"
else
  cp competitors/Cargo.lock "$PORT_OUT/competitors-Cargo.lock"
fi
