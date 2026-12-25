#!/usr/bin/env python3
"""Read every Parquet file under parquet-testing's data/ with cinch-parquet (`pqread`) and with
a reference reader, and compare the two readings as text. Runs on the VM, in the build
sandbox, from `run.py conformance` (steps/conformance.sh).

    python3 -I conformance/run.py PQREAD DATA_DIR REPORT_DIR [PQ2IPC]

The reference is pyarrow. For a file pyarrow refuses, it is the Rust `parquet` crate when
PQ2IPC (competitors/src/bin/pq2ipc.rs) is given: the crate's reading, written as an Arrow IPC
file, which pyarrow reads and prints as it prints its own, so both judges' readings take the
same text form. Such a file's line names the crate.

For each file a reference reads, the outcome is one of:
  pass     the schema and every value agree;
  values   every value agrees, the type text of some field differs (an extension type, say);
  differs  some value differs: the first differing line is reported;
  refused  pqread stopped with an error, which is reported.
A file no reference reads is `not counted`, with whether pqread refused it too. The values
are printed by `value()` below in the form pqread.cinch prints them (its header comment).

Writes REPORT_DIR/summary.txt (one line per file and the counts) and, for each file that
differs, REPORT_DIR/<file>.ours and <file>.theirs; prints the summary. Exit status 1 unless
COUNTED files, every one, pass.

Each file of two columns or more that pyarrow judged and pqread read right is then read again by
both for some of its columns alone (`chosen`): the count goes to the section "chosen-columns".

Each reading is a process of its own (`python3 -I conformance/run.py --read ...` for a reference's),
limited to BYTES of memory (`limits`), and goes to a file; the files are compared on disk. So what one file takes
is given back before the next, and the run needs as much as its largest file."""
import decimal
import filecmp
import json
import os
import pathlib
import resource
import struct
import subprocess
import sys

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))  # -I leaves this directory off
from result import counted as leave


BYTES = 5 << 30   # a reading's memory
COUNTED = 84      # the files a reference reads at the pinned parquet-testing commit
PARTS = 0         # those of them read again for some of their columns
ROWS = 1 << 16    # how many rows of a flat column are made into Python values at a time


def fbits(x):
    if x != x:
        return 'nan'
    return 'f%016x' % struct.unpack('<Q', struct.pack('<d', float(x)))[0]


def values(arr):
    """The slots of a pyarrow array as Python values, printed by json.dumps as pqread prints them."""
    t = arr.type
    if isinstance(arr, pa.ExtensionArray) or hasattr(arr, 'storage'):
        return values(arr.storage)
    if pa.types.is_dictionary(t):
        return values(arr.dictionary_decode())
    valid = arr.is_valid().to_pylist()
    if pa.types.is_null(t):
        return [None] * len(arr)
    if pa.types.is_boolean(t) or pa.types.is_integer(t):
        return arr.to_pylist()
    if pa.types.is_floating(t):
        return [None if v is None else fbits(v) for v in arr.to_pylist()]
    if pa.types.is_decimal(t):
        width, exact = t.bit_width // 8, decimal.Context(prec=t.precision)
        out = []
        for v in arr.to_pylist():
            out.append(None if v is None else 'd' + int(v.scaleb(t.scale, exact)).to_bytes(width, 'little', signed=True).hex())
        return out
    if pa.types.is_date32(t) or pa.types.is_time32(t):
        return [v if ok else None for v, ok in zip(arr.view(pa.int32()).to_pylist(), valid)]
    if pa.types.is_temporal(t):
        return [v if ok else None for v, ok in zip(arr.view(pa.int64()).to_pylist(), valid)]
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        b = arr.view(pa.binary() if pa.types.is_string(t) else pa.large_binary())
        return [None if v is None else 'x' + v.hex() for v in b.to_pylist()]
    if pa.types.is_binary(t) or pa.types.is_large_binary(t) or pa.types.is_fixed_size_binary(t):
        return [None if v is None else 'x' + v.hex() for v in arr.to_pylist()]
    if pa.types.is_map(t):
        offs = arr.offsets.to_pylist()
        keys, items = values(arr.keys), values(arr.items)
        return [[[keys[j], items[j]] for j in range(offs[i], offs[i + 1])] if valid[i] else None for i in range(len(arr))]
    if pa.types.is_list(t) or pa.types.is_large_list(t):
        offs = arr.offsets.to_pylist()
        inner = values(arr.values)
        return [inner[offs[i]:offs[i + 1]] if valid[i] else None for i in range(len(arr))]
    if pa.types.is_fixed_size_list(t):
        inner = values(arr.flatten())
        return [inner[i * t.list_size:(i + 1) * t.list_size] if valid[i] else None for i in range(len(arr))]
    if pa.types.is_struct(t):
        kids = [values(c) for c in arr.flatten()]
        names = [t.field(i).name for i in range(t.num_fields)]
        return [dict(zip(names, (k[i] for k in kids))) if valid[i] else None for i in range(len(arr))]
    return ['?'] * len(arr)


# Files whose values pyarrow does not read as the file's own documentation (data/<name>.md)
# says every reader must: the values given there, in pqread's form.
DOCUMENTED = {
    # empty_data_pages.md: "Readers must skip these pages ... and read 1, 2, 3"; pyarrow 23.0.1
    # (Debian's) reads no rows.
    'empty_data_pages_v1.parquet': 'field int64: int64 not null\nrows 3\ncolumn int64\n1\n2\n3\n',
    'empty_data_pages_v2.parquet': 'field int64: int64 not null\nrows 3\ncolumn int64\n1\n2\n3\n',
}


def type_text(t):
    """A pyarrow type in pqread's text form: pyarrow's own spelling, except that a map shows
    its key and item types and the item's nullability, and an extension type its storage."""
    if hasattr(t, 'storage_type'):
        return type_text(t.storage_type)
    if pa.types.is_map(t):
        item = t.item_field
        return f'map<{type_text(t.key_type)}, {type_text(item.type)}' + ('' if item.nullable else ' not null') + '>'
    if pa.types.is_list(t):
        return f'list<{field_text(t.value_field)}>'
    if pa.types.is_struct(t):
        return 'struct<' + ', '.join(field_text(f) for f in t) + '>'
    return str(t)


def field_text(f):
    return f'{f.name}: {type_text(f.type)}' + ('' if f.nullable else ' not null')


def reference(path):
    """pyarrow's reading of the file, in pqread's text form."""
    return table_text(pq.read_table(path))


def crate_reference(pq2ipc, path, scratch):
    """The parquet crate's reading of the file, in pqread's text form."""
    run = subprocess.run([pq2ipc, str(path), str(scratch)], capture_output=True, timeout=120, check=False)
    if run.returncode != 0:
        raise RuntimeError(run.stderr.decode('utf-8', 'replace').strip()[:100] or f'exit {run.returncode}')
    with pa.memory_map(str(scratch)) as source:
        table = pa.ipc.open_file(source).read_all()
    scratch.unlink()
    return table_text(table)


def some_columns(path):
    """Every other top-level column of a file, from the second, in the file's order; None when it has
    fewer than two, or names pyarrow would not take each as one column."""
    names = pq.read_schema(path).names
    if len(names) < 2 or len(set(names)) < len(names) or any('.' in n or not n for n in names):
        return None
    return names[1::2]


def chosen(pqread, path, ours, theirs):
    """What is wrong with pqread's reading of some of a file's columns, None when nothing is; and
    whether there was one to judge. The names go in backwards: the columns come in the file's order."""
    names = some_columns(path)
    if names is None:
        return None, False
    why = reference_into(theirs, path, only=names)
    if why:
        return f'pyarrow: {why}', True
    code = text_into([pqread, str(path), 'columns', *reversed(names)], ours)
    if code != 0:
        return f'exit {code}: {head_of(ours).strip()[:120]}', True
    if not same(ours, theirs):
        return first_difference(ours.read_text(errors='replace'), theirs.read_text(), 'pyarrow'), True
    code = text_into([pqread, str(path), 'columns', names[0], 'no such column'], ours)
    said = head_of(ours).strip()
    return None if code == 2 and said == 'error no column named no such column' else f'an unknown name: exit {code}, {said[:120]}', True


def table_lines(table):
    yield from (f'field {field_text(f)}' for f in table.schema)
    yield f'rows {table.num_rows}'
    for name, col in zip(table.column_names, table.columns):
        yield f'column {name}'
        for chunk in col.chunks:
            # A slice of a nested array still has all its children, so only flat ones are cut up.
            step = max(len(chunk), 1) if pa.types.is_nested(chunk.type) else ROWS
            for at in range(0, len(chunk), step):
                yield from (json.dumps(v) for v in values(chunk.slice(at, step)))


def table_text(table):
    return '\n'.join(table_lines(table)) + '\n'


def limits(argv, size, more=lambda: None):
    """How Popen is to hold `argv` to `size` bytes of memory; `more` runs in the child as well. A
    Cinch program takes the runtime's own heap limit: a limit on address space, which the references
    get, counts what the runtime reserves and never touches, so it slows the program or stops it."""
    env, reference = dict(os.environ), argv[0] == sys.executable

    def child():
        if reference:
            resource.setrlimit(resource.RLIMIT_AS, (size, size))
        more()

    if not reference:
        env['CINCH_HEAP_LIMIT'] = str(size)
    return {'env': env, 'preexec_fn': child}


def text_into(argv, out):
    """Run `argv` with its standard output into the file `out`: its exit status, None when it ran
    out of time."""
    with open(out, 'wb') as f:
        run = subprocess.Popen(argv, stdout=f, stderr=subprocess.DEVNULL, **limits(argv, BYTES))
        try:
            run.wait(timeout=120)
        except subprocess.TimeoutExpired:
            run.kill()
            run.wait()
            return None
    return run.returncode


def reference_into(out, path, pq2ipc=None, only=None):
    """The reading of `path` by pyarrow (of the columns `only`, when given), or by the crate when
    `pq2ipc` is given, into the file `out`: None, or why there is none."""
    how = ['--columns', str(path), *only] if only else ['--read', str(path), str(out) + '.arrow', *([pq2ipc] if pq2ipc else [])]
    code = text_into([sys.executable, '-I', os.path.abspath(__file__), *how], out)
    if code == 0:
        return None
    if code != 2:
        return 'out of time' if code is None else f'exit {code}'
    return head_of(out).strip()[:120]


def same(a, b):
    filecmp.clear_cache()   # the same two names hold the next file's readings
    return filecmp.cmp(a, b, shallow=False)


def head_of(path, size=400):
    with open(path, 'rb') as f:
        return f.read(size).decode('utf-8', 'replace')


def reading(path, scratch, pq2ipc=None, only=None):
    """`--read` and `--columns`: one reference's reading on standard output; exit status 2 and the reason when it
    refuses the file."""
    try:
        if pq2ipc:
            sys.stdout.write(crate_reference(pq2ipc, path, pathlib.Path(scratch)))
        else:
            for line in table_lines(pq.ParquetFile(path).read(columns=only) if only else pq.read_table(path)):
                sys.stdout.write(line + '\n')
    except Exception as e:
        sys.stdout.seek(0)
        sys.stdout.truncate()
        print(f'{type(e).__name__}: {str(e)[:100]}')
        return 2
    return 0


def first_difference(ours, theirs, judge):
    a, b = ours.splitlines(), theirs.splitlines()
    for i, (x, y) in enumerate(zip(a, b)):
        if x != y:
            return f'line {i + 1}: ours {x[:120]!r}, {judge} {y[:120]!r}'
    return f'ours has {len(a)} lines, {judge} {len(b)}'


def main():
    if sys.argv[1] == '--read':
        return reading(*sys.argv[2:])
    if sys.argv[1] == '--columns':
        return reading(sys.argv[2], None, only=sys.argv[3:])
    pqread, data, report = sys.argv[1], pathlib.Path(sys.argv[2]), pathlib.Path(sys.argv[3])
    pq2ipc = sys.argv[4] if len(sys.argv) > 4 else None
    report.mkdir(parents=True, exist_ok=True)
    files = sorted(p for p in data.rglob('*') if p.is_file() and '.parquet' in p.name)
    rows, counts, judged, wrong, parts = [], {}, {}, [], 0
    ours, theirs = report / 'now.ours', report / 'now.theirs'
    for path in files:
        name = str(path.relative_to(data))
        judge, why = 'pyarrow', None
        if name in DOCUMENTED:
            theirs.write_text(DOCUMENTED[name])
        else:
            why = reference_into(theirs, path)
            if why and pq2ipc:
                again = reference_into(theirs, path, pq2ipc)
                judge, why = ('parquet-rs', None) if again is None else ('pyarrow', f'pyarrow: {why}; parquet-rs: {again}')
        code = text_into([pqread, str(path)], ours)
        said = 'error timed out after 120 s' if code is None else head_of(ours).strip()
        if why:
            outcome = 'not counted'
            detail = f'{why}; ours: ' + ('read it' if code == 0 else 'refused ' + said[6:100])
        elif code != 0:
            outcome, detail = 'refused', said[:160] or f'exit {code}'
        elif same(ours, theirs):
            outcome, detail = 'pass', 'as its documentation gives it; pyarrow differs' if name in DOCUMENTED else ''
            if judge != 'pyarrow':
                detail = f'judged by {judge}'
        else:
            safe = name.replace('/', '__')
            mine, right = ours.rename(report / f'{safe}.ours').read_text(errors='replace'), theirs.rename(report / f'{safe}.theirs').read_text()
            body = lambda s: [ln for ln in s.splitlines() if not ln.startswith('field ')]
            if body(mine) == body(right):
                outcome, detail = 'values', first_difference(mine, right, judge)
            else:
                outcome = 'differs'
                detail = first_difference('\n'.join(body(mine)), '\n'.join(body(right)), judge)
        counts[outcome] = counts.get(outcome, 0) + 1
        if judge != 'pyarrow' and outcome != 'pass':
            detail = f'judged by {judge}: {detail}'
        judged[judge] = judged.get(judge, 0) + (why is None)
        if outcome == 'pass' and judge == 'pyarrow' and name not in DOCUMENTED:
            fault, was = chosen(pqread, path, ours, theirs)
            parts += was
            if fault:
                wrong.append(f'columns      {name}  {fault}')
        rows.append(f'{outcome:12} {name}' + (f'  {detail}' if detail else ''))
    for left in (ours, theirs):
        left.unlink(missing_ok=True)
    counted = sum(n for o, n in counts.items() if o != 'not counted')
    agree = counts.get('pass', 0) + counts.get('values', 0)
    rows.append('')
    rows.append(f'{agree} of {counted} files a reference reads give the same values ('
                + ', '.join(f'{o} {n}' for o, n in sorted(counts.items())) + '; judged by '
                + ', '.join(f'{j} {n}' for j, n in sorted(judged.items())) + ')')
    whole = counts.get('pass', 0) == counted == COUNTED
    if not whole:
        rows.append(f'FAILED: {COUNTED} files are to pass')
    rows += wrong
    rows.append(f'{parts - len(wrong)} of {parts} files give the same values for some of their columns alone')
    if parts != PARTS:
        rows.append(f'FAILED: {PARTS} files are to be read so')
    rows.append(f'the most memory one reading held: {resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss / 1024:.0f} MB')
    text = '\n'.join(rows) + '\n'
    (report / 'summary.txt').write_text(text)
    leave(report, 'read', counts.get('pass', 0), max(counted, COUNTED))
    leave(report, 'chosen-columns', parts - len(wrong), max(parts, PARTS))
    print(text, end='')
    return 0 if whole and not wrong and parts == PARTS else 1


if __name__ == '__main__':
    sys.exit(main())
