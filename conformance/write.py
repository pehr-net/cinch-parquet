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
  metadata     its footer states something the specification rules out (`footer_faults`);
  not written  the writer refuses a column type it does not write yet (reported).
Files pyarrow does not read, and the two empty_data_pages files (whose original pyarrow reads
wrongly), are left out. Writes REPORT_DIR/write-summary.txt and prints it; exit status 1 unless
WRITTEN files are written and every one passes. Each reading is a process of its own, as in run.py."""
import pathlib
import resource
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))  # -I leaves this directory off
from run import DOCUMENTED, first_difference, head_of, reference_into, same, text_into
from result import counted

WRITTEN = 212   # at the pinned parquet-testing commit: 53 files in four codecs
CODECS = {0: 'none', 1: 'snappy', 2: 'gzip', 7: 'lz4_raw'}


def varint(b, p):
    n = shift = 0
    while True:
        n |= (b[p] & 127) << shift
        p, shift = p + 1, shift + 7
        if b[p - 1] < 128:
            return n, p


def value(b, p, kind):
    """A value of Thrift's compact protocol at `p`, and where it ends: a struct as a dict by field id."""
    if kind in (1, 2):
        return kind == 1, p
    if kind == 3:
        return b[p], p + 1
    if kind in (4, 5, 6):
        n, p = varint(b, p)
        return (n >> 1) ^ -(n & 1), p
    if kind == 8:
        n, p = varint(b, p)
        return b[p:p + n], p + n
    if kind == 9:
        head, p = b[p], p + 1
        n = head >> 4
        if n == 15:
            n, p = varint(b, p)
        items = []
        for _ in range(n):
            item, p = value(b, p, head & 15)
            items.append(item)
        return items, p
    if kind != 12:
        raise ValueError(f'Thrift type {kind}, which the writer does not write')
    fields, last = {}, 0
    while b[p]:
        head, p = b[p], p + 1
        if head >> 4:
            last += head >> 4
        else:
            last, p = value(b, p, 4)
        fields[last], p = value(b, p, head & 15)
    return fields, p + 1


def converted(logical):
    """The number of the ConvertedType that LogicalTypes.md sets beside a LogicalType the writer
    writes, None for none."""
    (kind, args), = logical.items()
    if kind == 10:
        return {8: 15, 16: 16, 32: 17, 64: 18}[args[1]] - (0 if args[2] else 4)
    if kind == 8:
        return {1: 9, 2: 10, 3: None}[next(iter(args[2]))]
    return {1: 0, 6: 6}[kind]


def footer_faults(path):
    """What a written file's footer states against parquet.thrift and LogicalTypes.md. Read from its
    bytes: pyarrow works a converted type out from the logical type and shows that one."""
    b = path.read_bytes()
    meta, _ = value(b, len(b) - 8 - int.from_bytes(b[-8:-4], 'little'), 12)
    faults = [f'{e[4].decode()}: converted type {e.get(6)}, not {converted(e[10])}'
              for e in meta[2] if 10 in e and e.get(6) != converted(e[10])]
    for i, group in enumerate(meta[4]):
        if group[2] != sum(c[3][6] for c in group[1]):
            faults.append(f'row group {i}: total_byte_size is not its columns\' uncompressed size')
        if any(c[2] != 0 for c in group[1]):
            faults.append(f'row group {i}: a file_offset other than 0')
    return faults


def main():
    pqwrite, data, report, work = (sys.argv[1], pathlib.Path(sys.argv[2]), pathlib.Path(sys.argv[3]),
                                   pathlib.Path(sys.argv[4]))
    report.mkdir(parents=True, exist_ok=True)
    work.mkdir(parents=True, exist_ok=True)
    files = sorted(p for p in data.rglob('*') if p.is_file() and '.parquet' in p.name)
    rows, counts = [], {}
    theirs, again, said_into = work / 'theirs', work / 'again', work / 'said'
    for path in files:
        name = str(path.relative_to(data))
        if name in DOCUMENTED:
            continue
        if reference_into(theirs, path):   # a file pyarrow cannot read is left out
            continue
        for codec, cname in CODECS.items():
            out = work / 'written.parquet'
            out.unlink(missing_ok=True)
            code = text_into([pqwrite, str(path), str(out), str(codec)], said_into)
            said = head_of(said_into).strip()
            if code == 3:
                outcome, detail = 'not written', said[6:140]
            elif code != 0:
                outcome, detail = 'failed', said[:140] or f'pqwrite exit {code}'
            else:
                why = reference_into(again, out)
                if why:
                    outcome, detail = 'failed', f'pyarrow: {why}'
                elif not same(again, theirs):
                    outcome, detail = 'differs', first_difference(again.read_text(), theirs.read_text(), 'the original')
                else:
                    faults = footer_faults(out)
                    outcome, detail = ('metadata', faults[0]) if faults else ('pass', '')
            counts[outcome] = counts.get(outcome, 0) + 1
            rows.append(f'{outcome:12} {cname:8} {name}' + (f'  {detail}' if detail else ''))
    written = sum(n for o, n in counts.items() if o != 'not written')
    rows.append('')
    rows.append(f'{counts.get("pass", 0)} of {written} files and codecs written read back the same in pyarrow ('
                + ', '.join(f'{o} {n}' for o, n in sorted(counts.items())) + ')')
    whole = counts.get('pass', 0) == written == WRITTEN
    if not whole:
        rows.append(f'FAILED: {WRITTEN} files are to be written and pass')
    rows.append(f'the most memory one reading or writing held: {resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss / 1024:.0f} MB')
    for left in (theirs, again, said_into):
        left.unlink(missing_ok=True)
    text = '\n'.join(rows) + '\n'
    (report / 'write-summary.txt').write_text(text)
    counted(report, 'written', counts.get('pass', 0), max(written, WRITTEN))
    print(text, end='')
    return 0 if whole else 1


if __name__ == '__main__':
    sys.exit(main())
