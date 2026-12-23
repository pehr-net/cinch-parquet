#!/usr/bin/env python3
"""Check the writer: every parquet-testing file pyarrow reads is read with cinch-parquet and
written back with `write-parquet` (`pqwrite`), once per codec the writer offers, and pyarrow's
reading of the written file is compared with its reading of the original. Runs on the VM, in
the build sandbox, from `run.py conformance` (steps/conformance.sh).

    python3 -I conformance/write.py PQWRITE DATA_DIR REPORT_DIR WORK_DIR

For each file and codec, the outcome is one of:
  pass         pyarrow reads the written file as it reads the original: schema and values;
  differs      it reads something else: the first differing line is reported;
  failed       pqwrite failed, or pyarrow cannot read what it wrote;
  not written  the writer refuses a column type it does not write yet (reported).
Files pyarrow does not read, and the two empty_data_pages files (whose original pyarrow reads
wrongly), are left out. Writes REPORT_DIR/write-summary.txt and prints it."""
import pathlib
import subprocess
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))  # -I leaves this directory off
from run import DOCUMENTED, first_difference, reference  # noqa: E402

CODECS = {0: 'none', 1: 'snappy', 2: 'gzip', 7: 'lz4_raw'}


def main():
    pqwrite, data, report, work = (sys.argv[1], pathlib.Path(sys.argv[2]), pathlib.Path(sys.argv[3]),
                                   pathlib.Path(sys.argv[4]))
    report.mkdir(parents=True, exist_ok=True)
    work.mkdir(parents=True, exist_ok=True)
    files = sorted(p for p in data.rglob('*') if p.is_file() and '.parquet' in p.name)
    rows, counts = [], {}
    for path in files:
        name = str(path.relative_to(data))
        if name in DOCUMENTED:
            continue
        try:
            theirs = reference(path)
        except Exception:  # noqa: BLE001 -- a file pyarrow cannot read is left out
            continue
        for codec, cname in CODECS.items():
            out = work / 'written.parquet'
            out.unlink(missing_ok=True)
            run = subprocess.run([pqwrite, str(path), str(out), str(codec)], capture_output=True, timeout=120, check=False)
            said = run.stdout.decode('utf-8', 'replace').strip()
            if run.returncode == 3:
                outcome, detail = 'not written', said[6:140]
            elif run.returncode != 0:
                outcome, detail = 'failed', said[:140] or f'pqwrite exit {run.returncode}'
            else:
                try:
                    again = reference(out)
                    outcome = 'pass' if again == theirs else 'differs'
                    detail = '' if again == theirs else first_difference(again, theirs)
                except Exception as e:  # noqa: BLE001 -- pyarrow refusing our file is the failure reported
                    outcome, detail = 'failed', f'pyarrow: {type(e).__name__}: {str(e)[:120]}'
            counts[outcome] = counts.get(outcome, 0) + 1
            rows.append(f'{outcome:12} {cname:8} {name}' + (f'  {detail}' if detail else ''))
    written = sum(n for o, n in counts.items() if o != 'not written')
    rows.append('')
    rows.append(f'{counts.get("pass", 0)} of {written} files and codecs written read back the same in pyarrow ('
                + ', '.join(f'{o} {n}' for o, n in sorted(counts.items())) + ')')
    text = '\n'.join(rows) + '\n'
    (report / 'write-summary.txt').write_text(text)
    print(text, end='')
    return 0


if __name__ == '__main__':
    sys.exit(main())
