#!/usr/bin/env python3
"""Run compare.cinch's executable, report each library's median per workload, and write the record.

The program times cinch-parquet, the Rust `parquet` crate and pyarrow in its own process, each
around one call per workload and round (compare.cinch). This launches it ten times on each file,
cycling through the files, drops each launch's first round as warm-up, and prints every library's
median time per workload and its ratio to cinch-parquet's. The libraries must give the same
answer, or the run fails.

With --record, it also writes the run's record: the context and every measured round of
every library. bench/record.py is a copy of the maintainers' tooling, which makes the report and
the README's speed section from the record. What each library checks of its input is in
bench/checks.json, which goes into the record.

Usage: compare.py COMPARE_EXE --files 'NAME PATH ...' [--launches N] [--rounds N]
                               [--record PATH --machine NAME [--host NAME] --compiler-tree DIR [--patches DIR]
                               [--port-commit C] [--source REPO=C]... --opt N --lto KIND]
"""

import argparse
import json
import os
import statistics
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))  # python3 -I leaves the script's own directory off the path
import record  # noqa: E402 - bench/record.py, beside this file
OURS = "cinch-parquet"
WARMUP = 1
# Separate launches of the program are the method's independent unit.
LAUNCHES = 10
# None of the three has a reader that trusts a file, so every case of every implementation is
# "verified" (the `inputs` the record is written with); what each checks is in checks.json.


def implementations():
    crates = HERE.parent / "routes" / "crates"
    return {
        OURS: {"role": "cinch", "package": OURS, "version": None, "build": {"opt_level": 2, "lto": "thin"}},
        "parquet-rs": {"role": "rust", "package": "parquet", "version": record.crate_version(crates / "Cargo.lock", "parquet"),
                       "build": record.cargo_profile(crates / "Cargo.toml"),
                       "via": "cinch-bindings' crates route, competitors/' read and pages"},
        "pyarrow": {"role": "python", "package": "pyarrow", "version": record.dist_version("pyarrow"),
                    "via": "cinch-bindings' pypi route, CPython embedded; ParquetFile.read, use_threads=False, and in read/ Table.validate(full=True)"},
    }


def launched(exe, name, path, rounds, launch):
    """The measured samples of one launch of the program on one file, as record.py takes them."""
    env = {**os.environ, **({"PORTBENCH_ROUNDS": str(rounds)} if rounds else {})}
    out = subprocess.run([exe, name, path], capture_output=True, text=True, check=False, env=env)
    if out.returncode:
        sys.exit(f"{exe} exited {out.returncode} on {name}: {out.stderr.strip()[-400:]}")
    counts, samples = {}, []
    for line in out.stdout.splitlines():
        case, library, ns, thread, process, cpu0, cpu1, answer = line.split()
        rnd = counts.get((case, library), 0) - WARMUP
        counts[case, library] = rnd + WARMUP + 1
        if rnd >= 0:  # the first round warms up
            samples.append({"case": case, "implementation": library, "round": rnd, "ns": int(ns), "answer": int(answer),
                            "cpu_time": int(thread), "process_cpu_time": int(process),
                            "cpus": (int(cpu0), int(cpu1)), "launch": launch})
    return samples


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("exe")
    ap.add_argument("--files", required=True, help="compare.cinch's NAME PATH pairs, one string")
    ap.add_argument("--launches", type=int, default=LAUNCHES, help=f"launches of the program on each file (default {LAUNCHES})")
    ap.add_argument("--rounds", type=int, help="rounds per launch, the warm-up included (default: compare.cinch's 11)")
    ap.add_argument("--record", type=Path, help="write the run's record here")
    ap.add_argument("--machine", help="the VM's name")
    ap.add_argument("--host", help="the physical machine the VM runs on, which the VM cannot see")
    ap.add_argument("--compiler-tree", help="the Stage 3 tree compare.cinch was built with")
    ap.add_argument("--patches", help="the directory of patches that tree was built with")
    ap.add_argument("--port-commit", help="the port's commit, as the workstation read it")
    ap.add_argument("--source", action="append", default=[], metavar="REPO=COMMIT",
                    help="another repository the build read and its commit (repeatable)")
    ap.add_argument("--opt", type=int, default=2)
    ap.add_argument("--lto", default="thin")
    args = ap.parse_args()
    words = args.files.split()
    files = list(zip(words[::2], words[1::2], strict=True))
    if args.record:
        bench = json.loads((HERE.parent / "port.json").read_text())["benches"]["compare"]
        ctx = record.context(
            OURS, args.machine, args.exe, record.compiler(args.compiler_tree, args.patches),
            {"opt": args.opt, "lto": args.lto, "driver": "cinch-project"}, implementations(), WARMUP,
            "portbench's clocks (clocks.rs) around one call: CLOCK_MONOTONIC as real_time, the calling "
            "thread's CPU time as cpu_time, the process's as process_cpu_time",
            port_commit=args.port_commit, sources=dict(s.split("=", 1) for s in args.source), host=args.host,
            upstreams=record.upstreams(HERE.parent / "upstream.json"), subject=bench["subject"],
            cases={c: t for c, t in bench["cases"].items() if "/" in c},
            notes="One table of 1,000,000 rows in row groups of 131,072 (bench/make.py: int64, nullable "
                  "int32, double, string, dictionary string, list<int32>), written by pyarrow once per codec; the "
                  "gzip file holds the first 16,384 rows alone. read/CODEC reads the file from memory into Arrow, one "
                  "batch per row group; the answer adds each column's length less its nulls. pyarrow's table is then "
                  "checked with validate(full=True); quick/none leaves that out. pages/CODEC decompresses "
                  "every page and decodes nothing; the answer is the bytes they make. pyarrow has no page-level API.")
        # checks.json also describes the older record's cases (read:CODEC); this run's end their prefix in `/`.
        ctx["checks"] = {case: said for case, said in ctx["checks"].items() if case.endswith("/")}
    # Launches cycle through the files, so a slow spell of the machine spreads over every case.
    samples = [s for launch in range(args.launches) for name, path in files
               for s in launched(args.exe, name, path, args.rounds, launch)]
    times, answers = {}, {}
    for s in samples:
        times.setdefault(s["case"], {}).setdefault(s["implementation"], []).append(s["ns"] / 1e6)
        answers.setdefault(s["case"], set()).add(s["answer"])
    wrong = {c: a for c, a in answers.items() if len(a) != 1 or min(a) < 0}
    if wrong:
        sys.exit(f"the libraries disagree, or one failed: {wrong}")
    print(f"{'workload':14} {'library':18} {'median ms':>10} {'x ' + OURS:>20}  answer")
    for case, libraries in times.items():
        medians = {n: statistics.median(t) for n, t in libraries.items()}
        for name, ms in medians.items():
            print(f"{case:14} {name:18} {ms:10.2f} {ms / medians[OURS]:20.2f}  {next(iter(answers[case]))}", flush=True)
    if args.record:
        rounds = 1 + max(s["round"] for s in samples)
        inputs = {c: dict.fromkeys(libs, "verified") for c, libs in times.items()}
        record.write(args.record, ctx, samples, rounds, inputs)
        print(f"record: {args.record}", flush=True)


if __name__ == "__main__":
    main()
