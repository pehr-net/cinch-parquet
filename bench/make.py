#!/usr/bin/env python3
"""Write the bench's Parquet files with pyarrow: one table, once per codec.

The table is 1,000,000 rows in row groups of 131,072, from a seeded generator so every run
writes the same values: an int64 key counting up, a nullable int32 quantity (one in ten null,
dictionary-encoded by pyarrow), a double, a short random string, a string of 50 values
(dictionary-encoded) and a list of 0 to 4 int32. Written with pyarrow's defaults otherwise
(data pages v1), uncompressed and with Snappy, Zstandard, gzip and LZ4 (LZ4_RAW). The gzip file
holds the first 16,384 rows alone, since the standard library's gzip takes seconds for 131,072.

The files are a cache: rebuildable by this script, so the directory carries CACHEDIR.TAG and
a .gitignore of `*`. A file already there is kept.

Usage: make.py DIR    (prints NAME PATH pairs, the arguments compare.cinch takes)
"""

import random
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

ROWS = 1_000_000
ROW_GROUP = 131_072
GZIP_ROWS = 16_384
CODECS = ('none', 'snappy', 'zstd', 'gzip', 'lz4')
TAG = 'Signature: 8a477f597d28d172789f06886806bc55\n# The bench files bench/make.py writes; rebuildable.\n'


def table():
    rnd = random.Random(20261223)
    letters = 'abcdefghijklmnopqrstuvwxyz'
    cities = [''.join(rnd.choice(letters) for _ in range(rnd.randint(4, 12))) for _ in range(50)]
    return pa.table({
        'id': pa.array(range(ROWS), pa.int64()),
        'qty': pa.array([None if rnd.random() < 0.1 else rnd.randint(0, 999) for _ in range(ROWS)], pa.int32()),
        'price': pa.array([rnd.random() * 1000 for _ in range(ROWS)], pa.float64()),
        'name': pa.array([''.join(rnd.choice(letters) for _ in range(rnd.randint(6, 14))) for _ in range(ROWS)], pa.string()),
        'city': pa.array([rnd.choice(cities) for _ in range(ROWS)], pa.string()),
        'tags': pa.array([[rnd.randint(0, 99) for _ in range(rnd.randint(0, 4))] for _ in range(ROWS)], pa.list_(pa.int32())),
    })


def main():
    out = Path(sys.argv[1])
    out.mkdir(parents=True, exist_ok=True)
    (out / 'CACHEDIR.TAG').write_text(TAG)
    (out / '.gitignore').write_text('*\n')
    t = None
    for codec in CODECS:
        path = out / (f'{codec}.parquet' if codec != 'gzip' else f'gzip-{GZIP_ROWS}.parquet')
        if not path.exists():
            t = t if t is not None else table()
            pq.write_table(t.slice(0, GZIP_ROWS) if codec == 'gzip' else t, path.with_suffix('.tmp'), compression=codec, row_group_size=ROW_GROUP)
            path.with_suffix('.tmp').rename(path)
        print(codec, path)


if __name__ == '__main__':
    main()
