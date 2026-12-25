# The test suite, tests/malformed.cinch, built by Stage 3 and run (port.json, step "stage3").
# Argument: the optimisation level (2). It has no counterpart on the seed compiler, which
# refuses cinch-arrow's `buf-slice` (item 119 of Cinch's friction log).
OPT=${1:-2} exec bash steps/entry.sh tests/malformed.cinch 2>&1
