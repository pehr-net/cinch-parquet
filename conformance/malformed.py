#!/usr/bin/env python3
"""Files with one crafted field, a count, a width, an annotation or a level: each must be refused,
with its reason, or read as the specification says to. Runs on the VM, in the build sandbox, from `run.py conformance`
(steps/conformance.sh).

    python3 -I conformance/malformed.py PQREAD REPORT_DIR PQ2IPC [--writer PQWRITE] [--observe]

Each case is two files this script writes byte by byte: a well-formed one, which pqread must
read as pyarrow does, and the same file with one field changed, which pqread must refuse with
the case's reason. The first shows that the refusal is of the changed field. What pyarrow and
the Rust `parquet` crate do with the changed file is reported beside it, and never judged. The
files of PASSED_OVER carry an annotation a reader should pass over, and must read as their
well-formed twins do. Where pyarrow refuses a valid file, STATED has the reading, worked out from
the specification by hand: two of LISTS, and one twin. The files of WIDE have what a loop that
keeps stack for each item would stop at, and with --writer some are written back too. The files of TYPES hold one type each at its ends,
judged by pyarrow and the Rust crate (ENUM by the specification), and what the writer makes of them is read by pyarrow too. With
--observe nothing is judged: the report says what a pqread does with each file.

Every program reads under a limit of time, memory and stack, since a changed count can ask for either,
and two cases run at once.
Writes REPORT_DIR/malformed-files.txt (a line per case) and prints it; exit status 1 when a case
fails."""
import concurrent.futures
import importlib.util
import pathlib
import re
import resource
import signal
import subprocess
import sys

# A program's processor time, its memory and how many run at once; STALLED is by the clock, and long,
# because a busy machine is not the reader's fault.
SECONDS, BYTES, AT_ONCE, STALLED = 8, 3 << 30, 2, 120
# The most live heap pqread may reach on a file, by the runtime's own count (CINCH_ALLOC_STATS),
# which has every buffer in it, touched or not: FLAT, and PER_BYTE for each byte of the file.
FLAT, PER_BYTE = 256 << 10, 128
MANY = 250_000_000   # a claim of values: at eight bytes each, just under the reader's limit
SOME = 25_000_000    # and one of 200 MB, which a machine would grant without a word
M64 = (1 << 64) - 1
STACK = '2M'   # a Rust thread's, on which a call from Rust runs the reader
INT32, INT64, DOUBLE, BYTES_, FIXED = 1, 2, 5, 6, 7
STRING, LIST, ENUM, DECIMAL, DATE, TIME, TIMESTAMP, INTEGER, UNKNOWN = 1, 3, 4, 5, 6, 7, 8, 10, 11   # LogicalType's fields
MILLIS, MICROS, NANOS = 1, 2, 3   # TimeUnit's
SNAPPY = 1
PLAIN, DELTA, DELTA_LENGTH, DICTIONARY, SPLIT = 0, 5, 6, 8, 9
REQUIRED, OPTIONAL, REPEATED = 0, 1, 2
BIT_PACKED, RLE = 4, 3   # the encodings of levels


def varint(n):
    n &= M64
    out = bytearray()
    while n > 127:
        out.append(n & 127 | 128)
        n >>= 7
    return bytes(out) + bytes([n])


def zigzag(n):
    return varint((n << 1) ^ (n >> 63))


# Thrift's compact form: a struct is a dict of field id to value; an int is an i64 unless `I32`.
class I32(int):
    pass


class I8(int):
    pass


def kind(v):
    return (1 if v else 2) if isinstance(v, bool) else 3 if isinstance(v, I8) else 5 if isinstance(v, I32) else \
        6 if isinstance(v, int) else 8 if isinstance(v, (bytes, str)) else 9 if isinstance(v, list) else 12


def thrift(v):
    if isinstance(v, bool):
        return b''
    if isinstance(v, I8):
        return bytes([v])
    if isinstance(v, int):
        return zigzag(v)
    if isinstance(v, (bytes, str)):
        raw = v.encode() if isinstance(v, str) else v
        return varint(len(raw)) + raw
    if isinstance(v, list):
        head = bytes([len(v) << 4 | (kind(v[0]) if v else 12)]) if len(v) < 15 else bytes([0xf0 | kind(v[0])]) + varint(len(v))
        return head + b''.join(thrift(x) for x in v)
    out, last = b'', 0
    for i, x in sorted(v.items()):
        out += bytes([(i - last) << 4 | kind(x)]) + thrift(x)
        last = i
    return out + b'\0'


def page(body, n, enc, **over):
    """A data page v1 of `n` levels; `nvals` states another count."""
    head = {1: I32(0), 2: I32(len(body)), 3: I32(len(body)),
            5: {1: I32(over.get('nvals', n)), 2: I32(enc), 3: I32(over.get('def_enc', RLE)), 4: I32(RLE)}}
    if 'usize' in over:
        head[2] = I32(over['usize'])
    return thrift(head) + body


def page_v2(body, n, enc, rep_len=0, def_len=0):
    head = {1: I32(3), 2: I32(len(body)), 3: I32(len(body)),
            8: {1: I32(n), 2: I32(0), 3: I32(n), 4: I32(enc), 5: I32(def_len), 6: I32(rep_len), 7: False}}
    return thrift(head) + body


def dictionary(body, n):
    return thrift({1: I32(2), 2: I32(len(body)), 3: I32(len(body)), 7: {1: I32(n), 2: I32(PLAIN)}}) + body


def column(name, ptype, pages, n, rep=REQUIRED, dict_page=b'', path=None, **element):
    """A leaf: its schema element, and its chunk of `n` levels."""
    el = {1: I32(ptype), 3: I32(rep), 4: name}
    if 'width' in element:
        el[2] = I32(element['width'])
    if 'logical' in element:
        el[10] = element['logical']
    if 'converted' in element:
        el[6] = I32(element['converted'])
    if 'decimal' in element:   # as writers give it: by both types, and in the element's own two fields
        scale, precision = element['decimal']
        el |= {6: I32(5), 7: I32(scale), 8: I32(precision), 10: {DECIMAL: {1: I32(scale), 2: I32(precision)}}}
    return {'element': el, 'dict': dict_page, 'pages': pages, 'n': n, 'ptype': ptype, 'path': path or [name],
            'codec': element.get('codec', 0), 'chunk': element.get('chunk', {}), 'meta': element.get('meta', {})}


def parquet(columns, rows, group=None, schema=None):
    """The file: `columns` under the root, or under one optional group named `group`, or `schema`."""
    out, chunks = b'PAR1', []
    for c in columns:
        at, size = len(out), len(c['dict']) + len(c['pages'])
        meta = {1: I32(c['ptype']), 2: [I32(0)], 3: c['path'], 4: I32(c['codec']), 5: c['n'], 6: size, 7: size,
                9: at + len(c['dict'])}
        if c['dict']:
            meta[11] = at
        chunks.append({2: at, 3: meta | c['meta'], **c['chunk']})
        out += c['dict'] + c['pages']
    leaves = [c['element'] for c in columns]
    schema = schema or [{4: 'schema', 5: I32(len(leaves))}, *leaves]
    if group:
        schema = [{4: 'schema', 5: I32(1)}, {3: I32(OPTIONAL), 4: group, 5: I32(len(leaves))}, *leaves]
    foot = thrift({1: I32(1), 2: schema, 3: rows, 4: [{1: chunks, 2: len(out) - 4, 3: rows}]})
    return out + foot + len(foot).to_bytes(4, 'little') + b'PAR1'


def le(values, width):
    return b''.join((v & (1 << 8 * width) - 1).to_bytes(width, 'little') for v in values)


def levels(runs):
    return len(runs).to_bytes(4, 'little') + runs


def by_index(indices, dict_values=(100, 200, 300)):
    """INT32 by a dictionary, eight rows; `indices` is the page, its bit width first."""
    return parquet([column('x', INT32, page(indices, 8, DICTIONARY), 8,
                           dict_page=dictionary(le(dict_values, 4), len(dict_values)))], 8)


def delta(body, n):
    return parquet([column('x', INT64, page(body, n, DELTA), n)], n)


def delta_optional(body, n):
    return parquet([column('x', INT64, page(levels(varint(n << 1) + b'\1') + body, n, DELTA), n, rep=OPTIONAL)], n)


def fixed(width, body, n, enc):
    return parquet([column('x', FIXED, page(body, n, enc), n, width=width)], n)


def v2(rep_len, def_len):
    return parquet([column('x', INT64, page_v2(le([7], 8) if not rep_len else le([7], 8)[:6], 1, PLAIN, rep_len, def_len), 1)], 1)


def nested(level_runs, present):
    body = levels(level_runs) + le(range(1, present + 1), 4)
    return parquet([column('x', INT32, page(body, 3, PLAIN), 3, rep=OPTIONAL, path=['g', 'x'])], 3, group='g')


def siblings(second):
    ones = [levels(varint(n << 1) + b'\1') + le(range(n), 4) for n in (3, second)]
    return parquet([column('x', INT32, page(ones[0], 3, PLAIN), 3, path=['g', 'x']),
                    column('y', INT32, page(ones[1], second, PLAIN), second, path=['g', 'y'])], 3, group='g')


def many(groups=0, entries=0):
    """One INT32 column in `groups` row groups of one row, all on the same page, or in none, and `entries`
    key-value pairs."""
    one = page(le([7], 4), 1, PLAIN)
    chunk = {2: 4, 3: {1: I32(INT32), 2: [I32(0)], 3: ['x'], 4: I32(0), 5: 1, 6: len(one), 7: len(one), 9: 4}}
    foot = {1: I32(1), 2: [{4: 'schema', 5: I32(1)}, {1: I32(INT32), 3: I32(REQUIRED), 4: 'x'}], 3: groups,
            4: [{1: [chunk], 2: len(one), 3: 1}] * groups}
    foot = thrift(foot | ({5: [{1: f'k{i}', 2: 'v'} for i in range(entries)]} if entries else {}))
    return b'PAR1' + one + foot + len(foot).to_bytes(4, 'little') + b'PAR1'


def wide(n, struct=False, filled=False):
    """`n` INT32 columns under the root, or under one optional group: a schema with no row groups, or
    with one of one row, each column's value on the same page."""
    names = [f'c{i}' for i in range(n)]
    leaves = [{1: I32(INT32), 3: I32(REQUIRED), 4: c} for c in names]
    top = [{4: 'schema', 5: I32(1)}, {3: I32(OPTIONAL), 4: 'g', 5: I32(n)}] if struct else [{4: 'schema', 5: I32(n)}]
    one = page((levels(varint(1 << 1) + b'\1') if struct else b'') + le([7], 4), 1, PLAIN)
    chunk = {4: I32(0), 5: 1, 6: len(one), 7: len(one), 9: 4}
    chunks = [{2: 4, 3: {1: I32(INT32), 2: [I32(0)], 3: ['g', c] if struct else [c], **chunk}} for c in names]
    groups = [{1: chunks, 2: len(one) * n, 3: 1}] if filled else []
    foot = thrift({1: I32(1), 2: top + leaves, 3: len(groups), 4: groups})
    return b'PAR1' + one + foot + len(foot).to_bytes(4, 'little') + b'PAR1'


def wide_text(n, struct=False, filled=False):
    """What pqread says of it, on one line."""
    fields = [f'c{i}: int32 not null' for i in range(n)]
    head = f'field g: struct<{", ".join(fields)}>' if struct else ' '.join('field ' + f for f in fields)
    if not filled:
        return f'{head} rows 0 ' + ('column g' if struct else ' '.join(f'column c{i}' for i in range(n)))
    body = 'column g {' + ', '.join(f'"c{i}": 7' for i in range(n)) + '}' if struct else ' '.join(f'column c{i} 7' for i in range(n))
    return f'{head} rows 1 {body}'


def list_beside(logical):
    """One row, whose list `g` in the usual three levels holds 7, 8 and 9: the converted type LIST, and
    `logical` beside it."""
    body = levels(varint(1 << 1) + b'\0' + varint(2 << 1) + b'\1') + levels(varint(3 << 1) + b'\1') + le([7, 8, 9], 4)
    c = column('x', INT32, page(body, 3, PLAIN), 3, path=['g', 'list', 'x'])
    return parquet([c], 1, schema=[{4: 'schema', 5: I32(1)}, {3: I32(REQUIRED), 4: 'g', 5: I32(1), 6: I32(3), 10: {logical: {}}},
                                   {3: I32(REPEATED), 4: 'list', 5: I32(1)}, c['element']])


def annotated(ptype, **element):
    """Four values of an INT32 or INT64 column, its element with a logical or converted type."""
    return parquet([column('x', ptype, page(le([1, 2, 3, 4], 4 * ptype), 4, PLAIN), 4, **element)], 4)


def timed(ptype, unit):
    """A TIME column in TimeUnit's variant `unit`."""
    return annotated(ptype, logical={TIME: {1: True, 2: {unit: {}}}})


def digits(ptype, precision, scale, raw, width=0):
    """One DECIMAL value, `raw` its stored bytes."""
    return parquet([column('x', ptype, page(raw, 1, PLAIN), 1, width=width,
                           logical={DECIMAL: {1: I32(scale), 2: I32(precision)}})], 1)


def typed(ptype, held, width=0, **element):
    """An optional column of `held` with a null in the middle: whole numbers for INT32 and INT64, else bytes."""
    k = len(held) // 2
    body = levels(varint(k << 1) + b'\1' + varint(1 << 1) + b'\0' + varint((len(held) - k) << 1) + b'\1')
    body += le(held, 4 * ptype) if ptype in (INT32, INT64) else b''.join((le([len(v)], 4) if ptype == BYTES_ else b'') + v for v in held)
    return parquet([column('x', ptype, page(body, len(held) + 1, PLAIN), len(held) + 1, rep=OPTIONAL, width=width, **element)], len(held) + 1)


def big(v, n):
    """A decimal's bytes, high byte first."""
    return v.to_bytes(n, 'big', signed=True)


def flags(level_runs, held, **over):
    """An optional INT32 of eight levels, `held` values after them."""
    element = {k: over.pop(k) for k in ('logical',) if k in over}
    return parquet([column('x', INT32, page(levels(level_runs) + le(range(held), 4), 8, PLAIN, **over), 8, rep=OPTIONAL, **element)], 8)


def listed(rep_bits, rep=REPEATED):
    """One row: a LIST group `g` of three INT32s, their repetition levels the bits of `rep_bits`."""
    body = levels(b'\3' + bytes([rep_bits])) + levels(varint(3 << 1) + b'\1') + le([7, 8, 9], 4)
    c = column('x', INT32, page(body, 3, PLAIN), 3, rep=rep, path=['g', 'x'])
    return parquet([c], 1, schema=[{4: 'schema', 5: I32(1)}, {3: I32(REQUIRED), 4: 'g', 5: I32(1), 6: I32(3), 10: {LIST: {}}}, c['element']])


def repeated_twice(middle, **annotation):
    """One row, whose list `g` holds one group `middle`, whose own repeated field holds 7, 8 and 9;
    `annotation` is `middle`'s."""
    body = levels(varint(1 << 1) + b'\0' + varint(2 << 1) + b'\2') + levels(varint(3 << 1) + b'\2') + le([7, 8, 9], 4)
    c = column('x', INT32, page(body, 3, PLAIN), 3, rep=REPEATED, path=['g', middle, 'x'])
    return parquet([c], 1, schema=[{4: 'schema', 5: I32(1)}, {3: I32(REQUIRED), 4: 'g', 5: I32(1), 6: I32(3), 10: {LIST: {}}},
                                   {3: I32(REPEATED), 4: middle, 5: I32(1), **({10: annotation['logical']} if annotation else {})}, c['element']])


def one_int(**element):
    """One INT32, with changes to its chunk (`chunk`, `meta`) or its schema element (`drop`, `add`)."""
    drop, add = element.pop('drop', None), element.pop('add', {})
    c = column('x', INT32, page(le([1], 4), 1, PLAIN), 1, **element)
    el = {k: v for k, v in c['element'].items() if k != drop} | add
    return parquet([c], 1, schema=[{4: 'schema', 5: I32(1)}, el])


def empty_group(kids):
    """One INT32 beside a group of `kids` more."""
    c = column('x', INT32, page(le([1], 4), 1, PLAIN), 1)
    more = [column(f'y{i}', INT32, page(le([1], 4), 1, PLAIN), 1, path=['g', f'y{i}']) for i in range(kids)]
    return parquet([c, *more], 1, schema=[{4: 'schema', 5: I32(2)}, c['element'], {3: I32(REQUIRED), 4: 'g', 5: I32(kids)},
                                          *[m['element'] for m in more]])


def lengths(stated):
    """Three strings of one byte by DELTA_LENGTH_BYTE_ARRAY; the lengths' header states `stated`."""
    body = varint(128) + varint(4) + varint(stated) + zigzag(1) + zigzag(0) + bytes(4) + b'abc'
    return parquet([column('x', BYTES_, page(body, 3, DELTA_LENGTH), 3)], 3)


def texts(*held):
    """The byte arrays `held`, by PLAIN, in a column annotated as text both ways."""
    return parquet([column('x', BYTES_, page(b''.join(le([len(v)], 4) + v for v in held), len(held), PLAIN), len(held),
                           logical={STRING: {}}, converted=0)], len(held))


def doubles(n):
    return parquet([column('x', DOUBLE, page(le([0], 8) if n == 1 else b'', n, PLAIN), n)], n)


def strings(copies):
    """`copies` of one dictionary string of a mebibyte: past 4096 their offsets pass 32 bits."""
    entry = (1 << 20).to_bytes(4, 'little') + b'a' * (1 << 20)
    body = b'\1' + varint(copies << 1) + b'\0'
    return parquet([column('x', BYTES_, page(body, copies, DICTIONARY), copies, dict_page=dictionary(entry, 1))], copies)


def claimed_values(n):
    """INT64 by a dictionary: the page states `n` values and holds a run of eight."""
    return parquet([column('x', INT64, page(b'\1' + varint(8 << 1) + b'\0', n, DICTIONARY), n,
                           dict_page=dictionary(le([7], 8), 1))], n)


def claimed_levels(n):
    """An optional INT32, all null: the page states `n` levels and holds a run of eight."""
    return parquet([column('x', INT32, page(levels(varint(8 << 1) + b'\0'), n, PLAIN), n, rep=OPTIONAL)], n)


def claimed_size(usize):
    """Eight bytes by Snappy, the page header stating `usize`."""
    body = b'\x08\x1c' + le([7], 8)
    return parquet([column('x', INT64, page(body, 1, PLAIN, usize=usize), 1, codec=SNAPPY)], 1)


def wide_nulls(width, n):
    return parquet([column('x', FIXED, page(levels(varint(n << 1) + b'\0'), n, PLAIN), n, rep=OPTIONAL, width=width)], n)


def nested_schema(depth):
    """One INT32 under `depth` groups."""
    groups = [{3: I32(REQUIRED), 4: 'g', 5: I32(1)}] * depth
    c = column('x', INT32, page(le([1], 4), 1, PLAIN), 1, path=['g'] * depth + ['x'])
    return parquet([c], 1, schema=[{4: 'schema', 5: I32(1)}, *groups, c['element']])


def long_schema(extra):
    """One INT32, and `extra` elements after the tree is whole."""
    c = column('x', INT32, page(le([1], 4), 1, PLAIN), 1)
    return parquet([c], 1, schema=[{4: 'schema', 5: I32(1)}, c['element'], *[{1: I32(INT32), 4: 'y'}] * extra])


def constant(n, claim=0, shared=False):
    """`n` INT64 values, all 7, by one run of a dictionary, and the bytes their chunk takes. The footer
    states `claim` more than it takes; `shared` adds a column `y` whose chunk is the same bytes."""
    first = dictionary(le([7, 8], 8), 2)
    x = column('x', INT64, page(b'\1' + varint(n << 1) + b'\0', n, DICTIONARY), n, dict_page=first)
    size = len(first) + len(x['pages'])
    x['meta'] = {7: size + claim}
    y = column('y', INT64, b'', n, meta={6: size, 7: size, 9: 4 + len(first), 11: 4})
    return parquet([x, y] if shared else [x], n), size


def sevens(n, columns='x'):
    return ' '.join(f'field {c}: int64 not null' for c in columns) + f' rows {n}' + ''.join(f' column {c}' + ' 7' * n for c in columns)


BLOCK = varint(128) + varint(4)   # 128 deltas a block, in four miniblocks
WIDE = 1 << 62

# (name, the field changed, the reason pqread must give, well-formed file, changed file)
CASES = [
    ('bit-packed-run-size', 'a run of 2^59 groups of 32 bits, 2^64 bytes', 'dictionary indices do not decode',
     by_index(b'\x20' + varint(1 << 1 | 1) + le([1] * 8, 4)), by_index(b'\x20' + varint(1 << 60 | 1))),
    ('repeated-run-negative', 'a run of -1 values before one of 9', 'dictionary indices do not decode',
     by_index(b'\2' + varint(8 << 1) + b'\1'), by_index(b'\2' + varint(-2) + b'\1' + varint(9 << 1) + b'\1')),
    ('delta-varint-cut', 'the page ends inside the count', 'DELTA_BINARY_PACKED values do not decode',
     delta_optional(BLOCK + varint(5) + zigzag(0) + zigzag(1) + bytes(4), 5), delta_optional(BLOCK + b'\x85', 5)),
    ('delta-miniblock-size', 'a miniblock of 2^62 values of 4 bits, 2^64 bits', 'DELTA_BINARY_PACKED values do not decode',
     delta(varint(128) + varint(1) + varint(8) + zigzag(7) + zigzag(0) + b'\4' + bytes(64), 8),
     delta(varint(WIDE) + varint(1) + varint(8) + zigzag(7) + zigzag(0) + b'\4', 8)),
    ('plain-fixed-size', '4 values of 2^62 bytes, 2^64 bytes', 'column chunk passes the limit',
     fixed(2, b'aabbccdd', 4, PLAIN), fixed(WIDE, b'', 4, PLAIN)),
    ('split-fixed-size', '4 values of 2^62 bytes, 2^64 bytes', 'column chunk passes the limit',
     fixed(2, b'abcdabcd', 4, SPLIT), fixed(WIDE, b'', 4, SPLIT)),
    ('plain-count', '2^61 doubles, 2^64 bytes', 'column chunk passes the limit', doubles(1), doubles(1 << 61)),
    ('fixed-width-zero', 'values of 0 bytes', 'FIXED_LEN_BYTE_ARRAY width below 1',
     fixed(4, le([1, 2], 4), 2, PLAIN), fixed(0, le([1], 4) + b'a' + le([1], 4) + b'b', 2, PLAIN)),
    ('v2-level-lengths', 'two level lengths of 2^63 - 1, which add to -2', 'page v2 level lengths exceed the page',
     v2(0, 0), v2((1 << 63) - 1, (1 << 63) - 1)),
    ('level-above-maximum', 'a definition level of 3 where the most is 2', 'levels do not decode',
     nested(varint(3 << 1) + b'\2', 3), nested(varint(2 << 1) + b'\2' + varint(1 << 1) + b'\3', 2)),
    ('row-count', '5 rows over a column of 3', 'another number of rows',
     parquet([column('x', INT32, page(le([1, 2, 3], 4), 3, PLAIN), 3)], 3),
     parquet([column('x', INT32, page(le([1, 2, 3], 4), 3, PLAIN), 3)], 5)),
    ('sibling-count', "a struct's second column of 2 values beside 3", 'another number of values', siblings(3), siblings(2)),
    ('delta-length-count', '40 lengths stated for 3 values', 'DELTA_LENGTH_BYTE_ARRAY lengths do not decode', lengths(3), lengths(40)),
    ('byte-array-offsets', '4097 strings of 2^20 bytes, past 32-bit offsets', 'byte-array data passes the limit',
     strings(1), strings(4097)),
    ('claimed-values', f'{MANY} values stated, eight held', 'dictionary indices do not decode', claimed_values(8), claimed_values(MANY)),
    ('claimed-levels', f'{MANY} levels stated, eight held', 'levels do not decode', claimed_levels(8), claimed_levels(MANY)),
    ('claimed-page-size', 'a page of 10 bytes stated to decompress to 2147483000', 'data page does not decompress',
     claimed_size(8), claimed_size(2147483000)),
    ('claimed-deltas', f'{MANY} values stated by a run of one block', 'DELTA_BINARY_PACKED values do not decode',
     delta(BLOCK + varint(5) + zigzag(0) + zigzag(1) + bytes(4), 5), delta(BLOCK + varint(MANY) + zigzag(0) + zigzag(1) + bytes(4), MANY)),
    ('claimed-values-200mb', f'{SOME} values stated, eight held', 'dictionary indices do not decode', claimed_values(8), claimed_values(SOME)),
    ('claimed-levels-200mb', f'{SOME} levels stated, eight held', 'levels do not decode', claimed_levels(8), claimed_levels(SOME)),
    ('claimed-page-size-200mb', 'a page of 10 bytes stated to decompress to 200000000', 'data page does not decompress',
     claimed_size(8), claimed_size(200_000_000)),
    ('claimed-deltas-200mb', f'{SOME} values stated by a run of one block', 'DELTA_BINARY_PACKED values do not decode',
     delta(BLOCK + varint(5) + zigzag(0) + zigzag(1) + bytes(4), 5), delta(BLOCK + varint(SOME) + zigzag(0) + zigzag(1) + bytes(4), SOME)),
    ('wide-nulls', '4096 nulls of 2^20 bytes each, 4 GiB of Arrow values', 'column chunk passes the limit',
     wide_nulls(4, 4), wide_nulls(1 << 20, 4096)),
    ('schema-depth', 'groups nested 100000 deep', 'schema is not a tree', nested_schema(2), nested_schema(100_000)),
    # What the specification rules out, which a reader could take for something else.
    ('run-value-wide', 'a run of definition level 3, in the one byte of a 1-bit level', 'levels do not decode',
     flags(varint(8 << 1) + b'\1', 8), flags(varint(8 << 1) + b'\3', 8)),
    ('level-encoding', 'definition levels said to be BIT_PACKED', 'level encoding not supported',
     flags(varint(8 << 1) + b'\1', 8), flags(varint(8 << 1) + b'\1', 8, def_enc=BIT_PACKED)),
    ('starts-inside-row', 'a first repetition level of 1', 'column chunk starts inside a row', listed(0b110), listed(0b101)),
    ('list-not-repeated', 'a LIST group whose child is not repeated', 'list group without a repeated child',
     listed(0b110), listed(0b110, rep=REQUIRED)),
    ('delta-miniblocks', '35 miniblocks in a block of 1152', 'DELTA_BINARY_PACKED values do not decode',
     delta(varint(1152) + varint(36) + varint(5) + zigzag(0) + zigzag(1) + bytes(36), 5),
     delta(varint(1152) + varint(35) + varint(5) + zigzag(0) + zigzag(1) + bytes(36), 5)),
    ('decimal-precision', 'ten digits in an INT32', 'decimal precision too large for its physical type',
     digits(INT32, 9, 2, le([-5], 4)), digits(INT32, 10, 2, le([-5], 4))),
    ('decimal-precision-fixed', 'five digits in two bytes', 'decimal precision too large for its physical type',
     digits(FIXED, 4, 2, b'\1\2', 2), digits(FIXED, 5, 2, b'\1\2', 2)),
    ('decimal-precision-zero', 'a precision of 0', 'decimal precision below 1',
     digits(INT32, 1, 0, le([5], 4)), digits(INT32, 0, 0, le([5], 4))),
    ('decimal-scale', 'a scale of 5 in a precision of 4', 'decimal scale outside its precision',
     digits(INT32, 4, 4, le([5], 4)), digits(INT32, 4, 5, le([5], 4))),
    ('decimal-value', 'a 17-byte value past 2^127', "decimal value past its Arrow type's width",
     digits(FIXED, 38, 0, b'\xff' * 16 + b'\xfb', 17), digits(FIXED, 38, 0, b'\1' + bytes(16), 17)),
    ('text-byte', 'a byte that starts no character', 'text is not valid UTF-8', texts(b'gr\xc3\xbcn'), texts(b'gr\xffn')),
    ('text-surrogate', 'half of a surrogate pair', 'text is not valid UTF-8', texts(b'\xed\x9f\xbf'), texts(b'\xed\xa0\x80')),
    ('text-split', 'a character cut between two values', 'text is not valid UTF-8',
     texts(b'gr\xc3\xbc', b'n'), texts(b'gr\xc3', b'\xbcn')),
    ('text-last', 'a last value cut inside its character', 'text is not valid UTF-8', texts(b'n', b'gr\xc3\xbc'), texts(b'n', b'gr\xc3')),
    ('null-column-value', 'eight values in a column annotated UNKNOWN', 'a value in a column annotated as always null',
     flags(varint(8 << 1) + b'\0', 0, logical={UNKNOWN: {}}), flags(varint(8 << 1) + b'\1', 8, logical={UNKNOWN: {}})),
    ('other-file', 'a column chunk whose file_path names another file', 'column chunk stored in another file',
     one_int(), one_int(chunk={1: 'other.parquet'})),
    ('encrypted-column', 'a column chunk with encryption metadata', 'encrypted column', one_int(), one_int(chunk={8: {1: {}}})),
    ('chunk-type', 'a chunk said to be FLOAT under an INT32 column', "column chunk of another physical type than its schema's",
     one_int(), one_int(meta={1: I32(4)})),
    ('physical-type', 'physical type 9', 'physical type not known', one_int(), one_int(meta={1: I32(9)}, add={1: I32(9)})),
    ('no-repetition', 'a field that states no repetition', 'field without a repetition', one_int(), one_int(drop=3)),
    ('empty-group', 'a group of no fields', 'group without fields', empty_group(1), empty_group(0)),
    ('schema-length', '300000 elements after the tree', 'schema is not a tree', long_schema(0), long_schema(300_000)),
]
# An annotation a reader does not know, or knows on another physical type: LogicalTypes.md,
# "Unsupported Logical Types", has it ignore the annotation. (name, what it is, plain file, annotated file)
PASSED_OVER = [
    ('integer-annotation', 'INT32 annotated as 64 bits wide', annotated(INT32), annotated(INT32, logical={INTEGER: {1: I8(64), 2: True}})),
    ('integer-width', 'INT32 annotated as 24 bits wide', annotated(INT32), annotated(INT32, logical={INTEGER: {1: I8(24), 2: True}})),
    ('time-unit', 'TIME in a unit past the three', annotated(INT64), timed(INT64, 9)),
    ('timestamp-unit', 'TIMESTAMP in a unit past the three', annotated(INT64), annotated(INT64, logical={TIMESTAMP: {1: True, 2: {9: {}}}})),
    ('time-millis-wide', 'TIME in milliseconds on INT64', annotated(INT64), timed(INT64, 1)),
    ('time-micros-narrow', 'TIME in microseconds on INT32', annotated(INT32), timed(INT32, 2)),
    ('unknown-logical', 'a logical type this column cannot have, UUID, beside the converted type DATE', annotated(INT32), annotated(INT32, logical={14: {}}, converted=6)),
]
# LogicalTypes.md's third backward-compatibility rule for lists, under the names writers give the group.
LISTS = [
    ('list-of-lists', "the specification's example: the repeated group is a LIST itself", repeated_twice('array', logical={LIST: {}})),
    ('list-of-repeated', 'a LIST whose repeated group `element` holds one repeated field', repeated_twice('element')),
    ('list-of-array', 'the same, the group named `array`', repeated_twice('array')),
    ('list-beside-unknown', 'the converted type LIST beside a logical type that is not known, 9', list_beside(9)),
]
# Valid files of many columns, for a loop that keeps stack for each: a schema's elements, a struct's
# fields, a row group's columns, a file's row groups and key-value entries.
WIDE = [
    ('wide-columns', '100,000 columns and no rows', wide(100_000)),
    ('wide-struct', 'a struct of 100,000 fields and no rows', wide(100_000, struct=True)),
    ('wide-row', '10,000 columns of one row', wide(10_000, filled=True)),
    ('wide-struct-row', 'a struct of 10,000 fields and one row', wide(10_000, struct=True, filled=True)),
    ('wide-groups', '100,000 row groups of one row', many(groups=100_000)),
    ('wide-metadata', '100,000 key-value entries', many(entries=100_000)),
]
WRITTEN = {'wide-columns', 'wide-row', 'wide-groups'}   # and written back: the writer takes flat tables
# A type at its ends, for those no parquet-testing file holds, or none at its ends (uint64): by its logical type, and by the converted
# type older writers give. (name, what it is, file)
DAY = 86_400
ENDS = {w: [0, 1, (1 << w - 1) - 1, -(1 << w - 1), -1] for w in (32, 64)}
UNSIGNED = {w: [0, 1, (1 << w - 1) - 1, 1 << w - 1, (1 << w) - 1] for w in (8, 16, 32, 64)}
UNITS = (('milliseconds', MILLIS, 10**3), ('microseconds', MICROS, 10**6), ('nanoseconds', NANOS, 10**9))
NAMES = [b'', b'RED', 'gr\u00fcn'.encode()]
NINES = [0, 1, -1, 10**76 - 1, 1 - 10**76]
TYPES = [
    ('type-enum', 'ENUM', typed(BYTES_, NAMES, logical={ENUM: {}})),
    ('type-enum-converted', 'ENUM, the converted type', typed(BYTES_, NAMES, converted=4)),
    *((f'type-uint{w}', f'an unsigned integer of {w} bits', typed(INT64 if w == 64 else INT32, held, logical={INTEGER: {1: I8(w), 2: False}})) for w, held in UNSIGNED.items()),
    *((f'type-uint{w}-converted', f'UINT_{w}, the converted type', typed(INT64 if w == 64 else INT32, held, converted=c)) for (w, held), c in zip(UNSIGNED.items(), (11, 12, 13, 14), strict=True)),
    ('type-date', 'DATE', typed(INT32, ENDS[32], logical={DATE: {}})),
    ('type-date-converted', 'DATE, the converted type', typed(INT32, ENDS[32], converted=6)),
    *((f'type-time-{name}', f'TIME in {name}', typed(INT32 if unit == MILLIS else INT64, [0, 1, DAY * second - 1],
                                                    logical={TIME: {1: False, 2: {unit: {}}}})) for name, unit, second in UNITS),
    ('type-time-milliseconds-converted', 'TIME_MILLIS, the converted type', typed(INT32, [0, 1, DAY * 10**3 - 1], converted=7)),
    ('type-time-microseconds-converted', 'TIME_MICROS, the converted type', typed(INT64, [0, 1, DAY * 10**6 - 1], converted=8)),
    *((f'type-timestamp-{name}-{zone}', f'TIMESTAMP in {name}, {zone}', typed(INT64, ENDS[64], logical={TIMESTAMP: {1: zone == 'utc', 2: {unit: {}}}}))
      for name, unit, _ in UNITS for zone in ('utc', 'local')),
    ('type-timestamp-milliseconds-converted', 'TIMESTAMP_MILLIS, the converted type', typed(INT64, ENDS[64], converted=9)),
    ('type-timestamp-microseconds-converted', 'TIMESTAMP_MICROS, the converted type', typed(INT64, ENDS[64], converted=10)),
    ('type-decimal-76-fixed', 'a decimal of 76 digits in 32 bytes', typed(FIXED, [big(v, 32) for v in NINES], 32, decimal=(7, 76))),
    ('type-decimal-76-bytes', 'the same in byte arrays, each as short as its value', typed(
        BYTES_, [big(v, (v.bit_length() + 8) // 8) for v in NINES], decimal=(7, 76))),
    ('type-decimal-39', 'a decimal of 39 digits, the first past 128 bits', typed(
        FIXED, [big(v, 17) for v in (0, 1, -1, 10**39 - 1, 1 - 10**39)], 17, decimal=(0, 39))),
]
# The writer takes these: pyarrow must read what it writes as it reads the file it was read from.
WRITTEN_TYPES = {name for name, _, _ in TYPES if name.startswith(('type-uint', 'type-date', 'type-timestamp'))}
# The Rust crate judges these beside pyarrow: all but ENUM, which both read as bytes (STATED).
TWO_JUDGES = {name for name, _, _ in TYPES if not name.startswith('type-enum')}
# The limit on a buffer: 64 bytes for each byte a chunk stores, or a floor where that is less. The floor
# is read-parquet's 2 GiB, which `least` lowers to 64 here so that a small file is past it; `most` is
# read-parquet-limit's, which no file raises. A value counts for eight bytes, and one is added.
OWN = next(n for n in range(100, 10_000) if (n + 2) * 8 > 64 * constant(n + 1)[1])
CLAIMED = 1 << 30
PAST = 'column chunk passes the limit'
# (name, what it is, pqread's further arguments, the file, what it reads as or why it is refused)
LIMITS = [
    ('limit-own-bytes', f'{OWN} values, 64 bytes for each byte stored', ('least', '64'), constant(OWN)[0], sevens(OWN)),
    ('limit-own-bytes-past', 'one value more', ('least', '64'), constant(OWN + 1)[0], PAST),
    ('limit-given', 'the first file under a limit the caller gives', ('most', '64'), constant(OWN)[0], PAST),
    ('limit-given-enough', 'the same under a limit it fits', ('most', str(8 * OWN + 8)), constant(OWN)[0], sevens(OWN)),
    ('limit-claimed-size', f'a chunk said to store {CLAIMED} bytes in a short file', ('least', '64'),
     constant(OWN, claim=CLAIMED)[0], 'column chunk outside the file'),
    ('limit-claimed-byte', 'a chunk said to store one byte more than the file has for chunks', ('least', '64'),
     constant(OWN, claim=1)[0], PAST),
    ('limit-shared-bytes', 'two chunks of the same bytes', ('least', '64'), constant(OWN, shared=True)[0], PAST),
    ('limit-shared-default', 'the same under the default limit, which is of each chunk', (), constant(OWN, shared=True)[0],
     sevens(OWN, 'xy')),
    ('chosen-of-many', 'the last of 10,000 columns, and an earlier one, by name', ('columns', 'c9999', 'c7'), wide(10_000, filled=True),
     'field c7: int32 not null field c9999: int32 not null rows 1 column c7 7 column c9999 7'),
    ('chosen-past-many', 'a name that 10,000 columns do not have', ('columns', 'c10000'), wide(10_000, filled=True), 'no column named c10000'),
]
# What a file reads as where pyarrow 23 refuses it, by the specification's text. The crate reads the two
# lists as lists of lists, without the group between. -5 in 17 bytes, one more than pyarrow takes, is
# the `fb` and fifteen `ff` of Arrow's 16, low byte first. The third rule makes the repeated group
# itself the element, required, and the repeated field in it a list of its own. An ENUM is text to a
# reader with no type of its own for it; pyarrow and the crate read bytes.
STATED = {
    **{name: 'field x: string rows 4 column x "x" null "x524544" "x6772c3bc6e"' for name in ('type-enum', 'type-enum-converted')},
    'wide-groups': 'field x: int32 not null rows 100000 column x' + ' 7' * 100_000,
    'wide-metadata': 'field x: int32 not null rows 0 column x',
    'wide-columns': wide_text(100_000),
    'wide-struct': wide_text(100_000, struct=True),
    'wide-row': wide_text(10_000, filled=True),
    'wide-struct-row': wide_text(10_000, struct=True, filled=True),
    'list-beside-unknown': 'field g: list<x: int32 not null> not null rows 1 column g [7, 8, 9]',
    'decimal-value': 'field x: decimal128(38, 0) not null rows 1 column x "dfb' + 'ff' * 15 + '"',
    **{name: f'field g: list<{group}: struct<x: list<x: int32 not null> not null> not null> not null '
             'rows 1 column g [{"x": [7, 8, 9]}]' for name, group in (('list-of-repeated', 'element'), ('list-of-array', 'array'))},
}
# Valid files, refused for this reader's own limit: the references are not asked to hold them.
OURS_ONLY = {'byte-array-offsets', 'wide-nulls'}


def processor():
    resource.setrlimit(resource.RLIMIT_CPU, (SECONDS, SECONDS + 1))


def run(argv):
    """(exit status, first 200 characters of what it said, all of its output, the peak of its live
    heap in bytes where it is a Cinch program)."""
    held = RUNNER.limits(argv, BYTES, processor)
    held['env'].update(CINCH_ALLOC_STATS='1', CINCH_STACK_SIZE=STACK)
    try:
        r = subprocess.run(argv, capture_output=True, timeout=STALLED, check=False, **held)
    except subprocess.TimeoutExpired:
        return None, f'still running after {STALLED} s', '', None
    out, err = r.stdout.decode('utf-8', 'replace'), r.stderr.decode('utf-8', 'replace')
    stats = re.search(r'^cinch-alloc: .*\bpeak=(\d+).*\n?', err, re.MULTILINE)
    said = (out or (err.replace(stats[0], '') if stats else err)).strip()
    if r.returncode < 0:
        said = f'stopped by signal {-r.returncode}' + (f': {SECONDS} s of processor time' if -r.returncode == signal.SIGXCPU else '')
    return r.returncode, ' '.join(said.split())[:200], out, int(stats[1]) if stats else None


def heap(ran, file):
    """The peak of a run of pqread over `file`'s bytes, as a line, and whether it is over the bound."""
    most = FLAT + PER_BYTE * len(file)
    over = ran[3] is None or ran[3] > most
    peak = 'not counted' if ran[3] is None else f'{ran[3]:,} bytes'
    return f'peak heap {peak}{" OVER" if over else ""} (at most {most:,}, file {len(file):,})', over


def runner():
    """conformance/run.py as a module: its readings are in pqread's text form."""
    spec = importlib.util.spec_from_file_location('conformance_run', pathlib.Path(__file__).with_name('run.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


RUNNER = runner()


def plain(text):
    """A reading on one line, as STATED has it."""
    return ' '.join(text.split())


def reading(who, path, pq2ipc):
    """`--read`: one reference's reading, in a process of its own."""
    mod = RUNNER
    try:
        text = mod.reference(path) if who == 'pyarrow' else mod.crate_reference(pq2ipc, path, path.with_suffix('.arrow'))
    except Exception as e:
        print(f'{type(e).__name__}: {e}')
        return 2
    print(text, end='')
    return 0


def main():
    if sys.argv[1] == '--read':
        return reading(sys.argv[2], pathlib.Path(sys.argv[3]), sys.argv[4])
    pqread, report, pq2ipc = sys.argv[1], pathlib.Path(sys.argv[2]), sys.argv[3]
    observe = '--observe' in sys.argv
    writer = sys.argv[sys.argv.index('--writer') + 1] if '--writer' in sys.argv else None
    where = report / 'malformed'
    where.mkdir(parents=True, exist_ok=True)
    def one(case):
        """The lines of one case, and whether it failed."""
        name, changed, reason, good, crafted = case
        rows, faults = [], []
        ok_file, bad_file = where / f'{name}.good.parquet', where / f'{name}.parquet'
        ok_file.write_bytes(good)
        bad_file.write_bytes(crafted)
        ref = lambda who, f: run([sys.executable, '-I', __file__, '--read', who, str(f), pq2ipc])
        ran = run([pqread, str(bad_file)])
        code, said, text, _ = ran
        used, over = heap(ran, crafted)
        if observe:
            rows.append(f'{name}: {changed}\n  pqread {"read it: " if code == 0 else ""}{said}\n  {used}')
        else:
            twin = run([pqread, str(ok_file)])
            twin_used, twin_over = heap(twin, good)
            if over or twin_over:
                faults.append('more heap than the file justifies')
            if name in STATED:
                right, wanted = plain(twin[2]) == STATED[name], STATED[name]
            else:
                _, wanted, whole, _ = ref('pyarrow', ok_file)
                right = twin[2] == whole
            if twin[0] != 0 or not right:
                faults.append(f'well-formed file: ours {twin[1]!r}, wanted {wanted!r}')
            if code != 2 or reason not in text:
                faults.append(f'not refused for {reason!r}')
            rows.append(f'{"FAILED" if faults else "refused"} {name}: {changed}\n  ours: {said}\n  {used}\n  well-formed: {twin_used}'
                        + ''.join(f'\n  {f}' for f in faults))
            if name not in OURS_ONLY:
                for who in ('pyarrow', 'parquet-rs'):
                    c, s, _, _ = ref(who, bad_file)
                    rows.append(f'  {who} {"read it: " if c == 0 else "refused: "}{s}')
        for f in (ok_file, bad_file):
            if f.stat().st_size > 1 << 16:
                f.unlink()   # the mebibyte string: this script writes it again
        return rows, bool(faults)

    def same(case):
        """The lines of a file that must read as `good` does, or as STATED or pyarrow has it where `good` is None."""
        name, what, good, crafted = case
        ours, twin = where / f'{name}.parquet', where / f'{name}.good.parquet'
        ours.write_bytes(crafted)
        ran = run([pqread, str(ours)])
        if good is None:
            others = [(who, run([sys.executable, '-I', __file__, '--read', who, str(ours), pq2ipc])) for who in ('pyarrow', 'parquet-rs')
                      if name.split('-')[0] != 'wide']
            wanted = STATED.get(name) or plain(others[0][1][2])
            failed = ran[0] != 0 or plain(ran[2]) != wanted
            if name in TWO_JUDGES:
                failed = failed or any(r[0] != 0 or plain(r[2]) != wanted for _, r in others)
        else:
            twin.write_bytes(good)
            code, wanted, whole, _ = run([pqread, str(twin)])
            failed = ran[0] != 0 or code != 0 or ran[2] != whole
            others = []
        if writer and name in WRITTEN | WRITTEN_TYPES:
            again = where / f'{name}.written.parquet'
            wrote = run([writer, str(ours), str(again), '0'])
            again_by = [sys.executable, '-I', __file__, '--read', 'pyarrow', str(again), pq2ipc] if name in WRITTEN_TYPES else [pqread, str(again)]
            back = run(again_by) if wrote[0] == 0 else wrote
            if wrote[0] != 0 or plain(back[2]) != wanted:
                failed, ran = True, (back[0], f'written back: exit {back[0]}: {back[1]}', '', None)
        return [f'{"FAILED" if failed else "read"} {name}: {what}\n  ours: {ran[1]}'
                + (f'\n  wanted: {wanted[:200]}' if failed else '')
                + ''.join(f'\n  {who} {"read it" if r[0] == 0 else "refused"}: {r[1]}' for who, r in others)], failed

    def limited(case):
        """The lines of a file read under a limit, and whether it failed."""
        name, what, words, file, wanted = case
        ours = where / f'{name}.parquet'
        ours.write_bytes(file)
        ran = run([pqread, str(ours), *words])
        used, over = heap(ran, file)
        reads = wanted.startswith('field ')
        failed = over or (ran[0] != 0 or plain(ran[2]) != wanted if reads else ran[0] != 2 or wanted not in ran[2])
        return [f'{"FAILED" if failed else "read" if reads else "refused"} {name}: {what}\n  ours: {ran[1]}\n  {used}'
                + (f'\n  wanted: {wanted[:200]}' if failed else '')], failed

    alike = [] if observe else PASSED_OVER + [(name, what, None, file) for name, what, file in LISTS + WIDE]
    with concurrent.futures.ThreadPoolExecutor(AT_ONCE) as pool:
        done, read = list(pool.map(one, CASES)), list(pool.map(same, alike))
    rows, bad = [line for lines, _ in done for line in lines], sum(failed for _, failed in done)
    if not observe:
        RUNNER.leave(report, 'crafted-refused', len(CASES) - bad, len(CASES))
        rows.append(f'{len(CASES) - bad} of {len(CASES)} malformed files refused with their reason, their well-formed twins read as pyarrow or the specification has them')
        rows += [line for lines, _ in read for line in lines]
        misread = sum(failed for _, failed in read)
        rows.append(f'{len(alike) - misread} of {len(alike)} files read as the specification says: {len(PASSED_OVER)} annotations passed over, {len(LISTS)} lists, {len(WIDE)} of many columns')
        RUNNER.leave(report, 'crafted-read', len(alike) - misread, len(alike))
        bad += misread
        with concurrent.futures.ThreadPoolExecutor(AT_ONCE) as pool:
            held = list(pool.map(same, [(name, what, None, file) for name, what, file in TYPES]))
        rows += [line for lines, _ in held for line in lines]
        misread = sum(failed for _, failed in held)
        rows.append(f'{len(TYPES) - misread} of {len(TYPES)} files of one type each read as pyarrow and the crate have them (ENUM as the specification has it), {len(WRITTEN_TYPES)} of them written back')
        RUNNER.leave(report, 'crafted-types', len(TYPES) - misread, len(TYPES))
        bad += misread
        held = [limited(case) for case in LIMITS]
        rows += [line for lines, _ in held for line in lines]
        wrong = sum(failed for _, failed in held)
        rows.append(f'{len(LIMITS) - wrong} of {len(LIMITS)} files read or refused by the limit on a buffer, or by the columns chosen')
        RUNNER.leave(report, 'crafted-limits', len(LIMITS) - wrong, len(LIMITS))
        bad += wrong
    text = '\n'.join(rows) + '\n'
    (report / ('malformed-before.txt' if observe else 'malformed-files.txt')).write_text(text)
    print(text, end='')
    return 1 if bad else 0


if __name__ == '__main__':
    sys.exit(main())
