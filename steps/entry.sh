# Build an entry file with Stage 3 and run it, any further arguments passed to the program
# (port.json, step "entry"). Arguments: FILE, then the program's. OPT sets the optimisation
# level (2).
set -o pipefail
. steps/env.sh
entry=$1; shift
stage3 "$entry" "${OPT:-2}" || exit
name=$(basename "$entry" .cinch)
"$PROGRAMS/$name" "$@"
