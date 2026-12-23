# cinch-parquet

A reader of Apache Parquet files in Cinch, decoding into cinch-arrow's array types. It reads
the footer (Thrift's compact protocol), row groups and column chunks, data pages v1 and v2
and dictionary pages, with every encoding the format defines for values but one (ALP), every
codec Cinch's standard library decodes, and nested data (lists, maps, structs) assembled from
definition and repetition levels. A writer comes once the reader stands. It is one of the
Cinch Ports, the first of our three Cinch projects (cinch-arrow's README, "Three projects").

**An independent implementation, owned by Pehr Anderson.** It is written from the Parquet
format specification (apache/parquet-format) and checked against Apache's own test files; it
is not affiliated with or endorsed by the Apache Software Foundation, the Parquet or Arrow
projects, or the Cinch project. Where this reader and the format disagree, the bug is ours.

## What works

| Part | State | How it is checked |
| --- | --- | --- |
| Footer: Thrift compact protocol, `FileMetaData`, schema, row groups, column chunks, key-value metadata | Written | Every parquet-testing file whose footer is not encrypted |
| Pages: data v1 and v2, dictionary, page index skipped; v2's uncompressed levels and `is_compressed` | Written | conformance |
| Values: PLAIN, PLAIN_DICTIONARY and RLE_DICTIONARY, RLE (booleans), DELTA_BINARY_PACKED, DELTA_LENGTH_BYTE_ARRAY, DELTA_BYTE_ARRAY (byte arrays and fixed-length), BYTE_STREAM_SPLIT | Written | conformance |
| Levels: RLE/bit-packed hybrid, up to the width the format allows | Written | conformance |
| Codecs: Snappy, gzip, Zstandard, LZ4 raw, LZ4 in Hadoop's framing (and the older files that put a raw block or a frame there), through `Text.Snappy`, `Text.Gzip`, `Text.Zstd`, `Text.Lz4` | Written | conformance |
| Arrow types as pyarrow gives them: logical and converted types, INT96 timestamps, decimals of 128 and 256 bits, FLOAT16, UUID and other fixed-length binaries, `null` | Written | conformance (types compared as text) |
| Nested: optional and repeated groups, the LIST and MAP conventions and their backward-compatibility rules, a MAP of keys only | Written | conformance |
| ALP, LZO, Brotli, BIT_PACKED levels, encrypted footers and columns | Refused with an error naming what stopped it | |
| Writer | Next | |
| Benchmarks against the `parquet` crate and pyarrow | Written | "Speed" |

**Conformance: all 78 parquet-testing files pyarrow reads, read here, give the same schema
and the same values** (`python3 infra/run.py --conformance`; 102 files at parquet-testing
`dd09f358`, 2026-12-14). `conformance/run.py` reads each file with `pqread` and with pyarrow
23.0.1 (Debian's `python3-pyarrow`) and compares their text; the per-file outcomes land in
`scratch/conformance/summary.txt`. Two of the 78 count by the file's own documentation, not
pyarrow's reading: `empty_data_pages_v1` and `_v2`, whose `.md` says a reader must skip the
empty pages and read 1, 2, 3, which this reader does and pyarrow 23.0.1 does not (it reads no
rows).

The 24 files not counted: pyarrow refuses them, so there is nothing to compare with. 15 are
encrypted (refused here too), `alp_extended` uses ALP (both refuse), and
`large_string_map.brotli` uses Brotli (refused here; pyarrow refuses nested data in chunked
output). The other 7 this reader reads but nothing checks yet: `file_reference`,
`file_reference_shapes`, `finite_vector_v1`, `finite_vector_v2`, `flba12_timestamp`,
`incorrect_map_schema`, `int32_with_uuid_logical_type`. The Rust crate is their next judge.

What "the same values" means: every value, null and nesting compared one row at a time, a
float by its bits, a decimal by its two's complement; the schema by field names, Arrow types
and nullability as pyarrow prints them (map fields by key and item types). Untested: files
written by other writers beyond those in parquet-testing, very large files (the reader holds
the file and the table in memory), and malformed input beyond what parquet-testing holds
(every read is bounds-checked, and a malformed page is an error, never a crash; this is
checked by construction, not fuzzed).

## Speed

SPEED-PLACEHOLDER

## Working here

- **Cinch runs only on the VM.** chatg, on girdwood, which cinch-arrow's deploy-tool stack builds
  and owns, holds Cinch, its compiler and everything fetched for it. This repository never
  installs, builds or runs any of it on the workstation: `infra/run.py` ships the files
  `infra/conf.py` names (and cinch-arrow's `arrow/array.cinch` and `arrow/buf.cinch` from the
  sibling checkout, into the tree's `arrow/`) to the VM over ssh and runs there in the systemd
  sandbox cinch-arrow defines (no network but for `--fetch`, writes only its build and work
  directories).

  ```
  python3 infra/run.py --fetch          # parquet-testing at its pin and competitors/' crates, once
  python3 infra/run.py --conformance    # every parquet-testing file, read here and by pyarrow
  python3 infra/run.py --compare        # this reader, the parquet crate and pyarrow, timed
  python3 infra/run.py --entry pqread.cinch -- /path/on/the/vm.parquet   # any entry, with arguments
  ```

- **The compiler of record is Stage 3** at upstream with cinch-arrow's patch series
  (`infra/stage3.py build --patched` there), driven by cinch-arrow's `cinch-project`. The
  figures that count are its.
- **cinch-arrow is used, never edited or copied.** Its Cinch modules are shipped by path
  from `../cinch-arrow` as they stand. A change this reader needs there goes to the session
  working in cinch-arrow, as a note.
- **A port is measured against the libraries it competes with, in one process.** As
  cinch-flatbuffers does (its README, "Working here"): `compare.cinch` calls the Rust crate
  and pyarrow through `competitors/`, a C-ABI shared library, times each on one clock, and
  requires the same answer from all three.
- **Friction goes to cinch-arrow's log**, through the hub session that owns it.
- **Licence.** Apache-2.0 ([LICENSE](LICENSE), [NOTICE](NOTICE)). parquet-testing is
  Apache-2.0 (its `LICENSE.txt` at the pin), read on the VM and never copied here.
- **Where it lives.** `origin` is `https://github.com/pehr-net/cinch-parquet`, a
  private copy on our own Forgejo that is the backup. There is no public copy.

## Friction met

Rules learnt by compiling, for cinch-arrow's friction log (sent there, not written there):

- a1. Constructor names are global across imports: cinch-arrow's `TInt` and a Thrift value's
  `TInt` cannot both be imported, and the error names the clash, not a way out (`hiding`
  works for functions; renaming the constructors was the fix).
- a2. `data` and `of` are reserved and cannot be variable names; the error for `of` is a
  layout error several lines on, not a reserved-word message.
- a3. A multi-line `let x = if ... then (case ...) else ...` is refused as an "unmodeled
  expression"; the same code in a helper function compiles.
- a4. `nat-to-i64` on a `Nat` needs evidence that it fits, so a shift amount counted down as a
  `Nat` must also be carried as an `I64`.
- a5. Mutual recursion over a tree (types inside types) is refused as not proved terminating
  until a decreasing `Nat` depth is threaded through every function of the cycle; recursion
  through `map` over the children loses the descent.
- a6. A loop is recursion with a `Nat` fuel argument, so every loop over bytes or pages
  carries a fuel count that the reader's own bounds already guarantee.

## Layout

| Path | What |
| --- | --- |
| `parquet/` | The reader: `thrift` (compact protocol), `meta` (footer and page headers), `schema` (the schema tree and its Arrow types), `rle` (levels, bit-packing, DELTA_BINARY_PACKED), `codec` (decompression), `column` (a column chunk's pages to levels and values), `assemble` (levels to Arrow arrays), `read` (`read-parquet`), `load` (a file into memory), `bytes` (little-endian loads and stores) |
| `pqread.cinch`, `conformance/run.py` | The conformance reader, and the run that compares it with pyarrow |
| `compare.cinch`, `bench/` | The bench: `pages` (decompression alone), `make.py` (the files), `compare.py` (medians and the record), `record.py` (cinch-arrow's portbench copy) |
| `competitors/` | The `parquet` crate and pyarrow behind a C ABI, as a shared library `compare.cinch` links; built on the VM only |
| `infra/` | `run.py`, which runs Cinch on the VM, and `conf.py`, where and against which pins |
| `scratch/` | A run's leavings, ignored by git |
