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
differs, REPORT_DIR/<file>.ours and <file>.theirs; prints the summary."""
import json
import pathlib
import struct
import subprocess
import sys

import pyarrow as pa
import pyarrow.parquet as pq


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
        width = t.bit_width // 8
        out = []
        for v in arr.to_pylist():
            out.append(None if v is None else 'd' + int(v.scaleb(t.scale)).to_bytes(width, 'little', signed=True).hex())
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


def table_text(table):
    lines = [f'field {field_text(f)}' for f in table.schema]
    lines.append(f'rows {table.num_rows}')
    for name, col in zip(table.column_names, table.columns):
        lines.append(f'column {name}')
        for chunk in col.chunks:
            lines.extend(json.dumps(v) for v in values(chunk))
    return '\n'.join(lines) + '\n'


def first_difference(ours, theirs, judge):
    a, b = ours.splitlines(), theirs.splitlines()
    for i, (x, y) in enumerate(zip(a, b)):
        if x != y:
            return f'line {i + 1}: ours {x[:120]!r}, {judge} {y[:120]!r}'
    return f'ours has {len(a)} lines, {judge} {len(b)}'


def main():
    pqread, data, report = sys.argv[1], pathlib.Path(sys.argv[2]), pathlib.Path(sys.argv[3])
    pq2ipc = sys.argv[4] if len(sys.argv) > 4 else None
    report.mkdir(parents=True, exist_ok=True)
    files = sorted(p for p in data.rglob('*') if p.is_file() and '.parquet' in p.name)
    rows, counts, judged = [], {}, {}
    for path in files:
        name = str(path.relative_to(data))
        judge = 'pyarrow'
        try:
            theirs = DOCUMENTED.get(name) or reference(path)
        except Exception as e:  # noqa: BLE001 -- any refusal by the reference is reported, not raised
            theirs, why = None, f'pyarrow: {type(e).__name__}: {str(e)[:100]}'
            if pq2ipc:
                try:
                    theirs, judge = crate_reference(pq2ipc, path, report / 'crate.arrow'), 'parquet-rs'
                except Exception as e2:  # noqa: BLE001 -- as above
                    why += f'; parquet-rs: {type(e2).__name__}: {str(e2)[:100]}'
        try:
            run = subprocess.run([pqread, str(path)], capture_output=True, timeout=120, check=False)
            ours, code = run.stdout.decode('utf-8', 'replace'), run.returncode
        except subprocess.TimeoutExpired:
            ours, code = 'error timed out after 120 s', 2
        if theirs is None:
            outcome = 'not counted'
            detail = f'{why}; ours: ' + ('refused ' + ours.strip()[6:100] if code else 'read it')
        elif code != 0:
            outcome, detail = 'refused', ours.strip()[:160] or f'exit {code}'
        elif ours == theirs:
            outcome, detail = 'pass', 'as its documentation gives it; pyarrow differs' if name in DOCUMENTED else ''
            if judge != 'pyarrow':
                detail = f'judged by {judge}'

        else:
            head = lambda s: [ln for ln in s.splitlines() if not ln.startswith('field ')]  # noqa: E731
            if head(ours) == head(theirs):
                outcome = 'values'
                detail = first_difference(ours, theirs, judge)
            else:
                outcome = 'differs'
                detail = first_difference('\n'.join(head(ours)), '\n'.join(head(theirs)), judge)
            safe = name.replace('/', '__')
            (report / f'{safe}.ours').write_text(ours)
            (report / f'{safe}.theirs').write_text(theirs)
        counts[outcome] = counts.get(outcome, 0) + 1
        if judge != 'pyarrow' and outcome != 'pass':
            detail = f'judged by {judge}: {detail}'
        judged[judge] = judged.get(judge, 0) + (theirs is not None)
        rows.append(f'{outcome:12} {name}' + (f'  {detail}' if detail else ''))
    counted = sum(n for o, n in counts.items() if o != 'not counted')
    agree = counts.get('pass', 0) + counts.get('values', 0)
    rows.append('')
    rows.append(f'{agree} of {counted} files a reference reads give the same values ('
                + ', '.join(f'{o} {n}' for o, n in sorted(counts.items())) + '; judged by '
                + ', '.join(f'{j} {n}' for j, n in sorted(judged.items())) + ')')
    text = '\n'.join(rows) + '\n'
    (report / 'summary.txt').write_text(text)
    print(text, end='')
    return 0


if __name__ == '__main__':
    sys.exit(main())
