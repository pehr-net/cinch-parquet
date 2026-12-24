#!/usr/bin/env python3
"""Run compare.cinch's executable, report each library's median per workload, and write the record.

The program times cinch-parquet, the Rust `parquet` crate and pyarrow in its own process, each
around one call per workload and round (compare.cinch). Pattern: cinch-flatbuffers'
bench/compare.py. This runs it, drops its first
round as warm-up, and prints every library's median time per workload and its ratio to
cinch-parquet's. The libraries must give the same answer, or the run fails.

With --record, it also writes the run's record (private-runner's portbench/README.md): the
context and every measured round of every library. bench/record.py is a copy of private-runner's
portbench/record.py; private-runner's portbench/render.py makes the report and the README's speed
section from the record.

Usage: compare.py COMPARE_EXE --files 'NAME PATH ...' [--record PATH --machine NAME --compiler-tree DIR [--patches DIR]
                               [--port-commit C] --opt N --lto KIND]
"""

import argparse
import statistics
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))  # python3 -I leaves the script's own directory off the path
import record  # noqa: E402 - bench/record.py, beside this file
OURS = "cinch-parquet"
WARMUP = 1
# Every library verifies its input: none of the three has a reader that trusts a file, so
# every case of every implementation is "verified" (the `inputs` the record is written with).


def implementations():
    return {
        OURS: {"role": "cinch", "package": OURS, "version": None},
        "parquet-rs": {"role": "rust", "package": "parquet",
                       "version": record.crate_version(HERE.parent / "routes" / "crates" / "Cargo.lock", "parquet"),
                       "via": "cinch-bindings' crates route, competitors/' read and pages"},
        "pyarrow": {"role": "python", "package": "pyarrow", "version": record.dist_version("pyarrow"),
                    "via": "cinch-bindings' pypi route, CPython embedded; ParquetFile.read, use_threads=False"},
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("exe")
    ap.add_argument("--files", required=True, help="compare.cinch's NAME PATH pairs, one string")
    ap.add_argument("--record", type=Path, help="write the run's record here")
    ap.add_argument("--machine", help="the VM's name")
    ap.add_argument("--compiler-tree", help="the Stage 3 tree compare.cinch was built with")
    ap.add_argument("--patches", help="the directory of patches that tree was built with")
    ap.add_argument("--port-commit", help="the port's commit, as the workstation read it")
    ap.add_argument("--opt", type=int, default=2)
    ap.add_argument("--lto", default="thin")
    args = ap.parse_args()
    if args.record:
        ctx = record.context(
            OURS, args.machine, args.exe, record.compiler(args.compiler_tree, args.patches),
            {"opt": args.opt, "lto": args.lto, "driver": "cinch-project"}, implementations(), WARMUP,
            "the Cinch runtime's monotonic clock (cinch_clock_monotonic_ns) around one call",
            port_commit=args.port_commit,
            upstreams=record.upstreams(HERE.parent / "upstream.json"),
            notes="One table of 1,000,000 rows in row groups of 131,072 (bench/make.py: int64, nullable "
                  "int32, double, string, dictionary string, list<int32>), written by pyarrow once per codec. "
                  "read:CODEC reads the file from memory into Arrow, one batch per row group; the answer adds "
                  "each column's length less its nulls. pages:CODEC decompresses every page and decodes "
                  "nothing; the answer is the bytes they make. pyarrow has no page-level API.")
    out = subprocess.run([args.exe, *args.files.split()], capture_output=True, text=True, check=False)
    if out.returncode:
        sys.exit(f"{args.exe} exited {out.returncode}: {out.stderr.strip()[-400:]}")
    times, answers, counts, samples = {}, {}, {}, []
    for line in out.stdout.splitlines():
        workload, name, ns, answer = line.split()
        answers.setdefault(workload, set()).add(int(answer))
        rnd = counts.get((workload, name), 0) - WARMUP
        counts[(workload, name)] = rnd + WARMUP + 1
        if rnd >= 0:  # the first round warms up
            times.setdefault(workload, {}).setdefault(name, []).append(int(ns) / 1e6)
            samples.append((workload, name, rnd, int(ns), int(answer)))
    wrong = {w: a for w, a in answers.items() if len(a) != 1}
    if wrong:
        sys.exit(f"the libraries disagree: {wrong}\n{out.stdout}")
    print(f"{'workload':14} {'library':18} {'median ms':>10} {'x ' + OURS:>20}  answer")
    for workload, libraries in times.items():
        medians = {n: statistics.median(t) for n, t in libraries.items()}
        for name, ms in medians.items():
            ratio = ms / medians[OURS]
            print(f"{workload:14} {name:18} {ms:10.2f} {ratio:20.2f}  {next(iter(answers[workload]))}", flush=True)
    if args.record:
        rounds = max(counts.values()) - WARMUP
        inputs = {w: {n: "verified" for n in libs} for w, libs in times.items()}
        record.write(args.record, ctx, samples, rounds, inputs)
        print(f"record: {args.record}", flush=True)


if __name__ == "__main__":
    main()
