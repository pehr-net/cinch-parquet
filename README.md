# cinch-parquet

A reader of Apache Parquet files in Cinch, decoding into cinch-arrow's array types. It reads
the footer (Thrift's compact protocol), row groups and column chunks, data pages v1 and v2
and dictionary pages, with every encoding the format defines for values, every
codec Cinch's standard library decodes, and nested data (lists, maps, structs) assembled from
definition and repetition levels. A writer writes flat tables back. It is one of the
Cinch Ports, the first of our three Cinch projects (cinch-arrow's README, "Three projects").

**An independent implementation, owned by Pehr Anderson.** No source of another Parquet
implementation was opened while it was written ([NOTICE](NOTICE) says what it was written from). It
is checked against Apache's own test files; it is not affiliated with or endorsed by the Apache
Software Foundation, the Parquet or Arrow projects, or the Cinch project. Where this reader and the
format disagree, the bug is ours.

**Known faults: do not rely on this version for data that matters.** Reading the code against the
format's specification found cases it can read wrongly without an error: a definition level above the
maximum in a repeated run, `BIT_PACKED` levels, a column chunk that starts inside a row, decimals longer
than Arrow's type, unknown time units, and a column chunk stored in another file. The writer
leaves out some converted types the specification requires. Repairs are written and not yet tested.

## What works

| Part | State | How it is checked |
| --- | --- | --- |
| Footer: Thrift compact protocol, `FileMetaData`, schema, row groups, column chunks, key-value metadata | Written | Every parquet-testing file whose footer is not encrypted |
| Pages: data v1 and v2, dictionary, page index skipped; v2's uncompressed levels and `is_compressed` | Written | conformance |
| Values: PLAIN, PLAIN_DICTIONARY and RLE_DICTIONARY, RLE (booleans), DELTA_BINARY_PACKED, DELTA_LENGTH_BYTE_ARRAY, DELTA_BYTE_ARRAY (byte arrays and fixed-length), BYTE_STREAM_SPLIT, ALP | Written | conformance; one value's arithmetic also by proof ("Proofs") |
| Levels: RLE/bit-packed hybrid, up to the width the format allows | Written | conformance |
| Codecs: Snappy, gzip, Zstandard, LZ4 raw, LZ4 in Hadoop's framing (and the older files that put a raw block or a frame there), through `Text.Snappy`, `Text.Gzip`, `Text.Zstd`, `Text.Lz4` | Written | conformance |
| Arrow types as pyarrow gives them: logical and converted types, INT96 timestamps, decimals of 128 and 256 bits, FLOAT16, UUID and other fixed-length binaries, `null` | Written | conformance (types compared as text) |
| Nested: optional and repeated groups, the LIST and MAP conventions and their backward-compatibility rules, a MAP of keys only | Written | conformance |
| LZO, Brotli, BIT_PACKED levels, encrypted footers and columns | Refused with an error naming what stopped it | No reference here reads a file that needs one |
| Writer: flat columns (booleans, integers of 8 to 64 bits, floats, date32, timestamps, strings, binaries), nullable or not, PLAIN values and RLE definition levels, one page per column chunk and one row group per batch; uncompressed, Snappy, gzip, LZ4 raw | Written | pyarrow reads every written file as it reads the original (below) |
| Writer: nested types, decimals, half floats, dictionary and delta encodings, several pages a chunk, statistics; Zstandard | Next | Zstandard waits for a compressor in Cinch's standard library, which only decodes it |
| Benchmarks against the `parquet` crate and pyarrow | Written | "Speed" |

**Conformance: all 84 parquet-testing files that a reference reads give the same schema and the
same values here** (`run.py conformance`; 102 files at parquet-testing `dd09f358`; Stage 3 at Cinch `078988572`
with the patch series, cinch-arrow `55ed7d4`, chatg, 2026-12-24).
`conformance/run.py` reads each file with `pqread` and with a reference, and compares their
text; the per-file outcomes land in `scratch/conformance/summary.txt`. The reference is pyarrow
23.0.1 (Debian's `python3-pyarrow`), which reads 78 of the files. For a file pyarrow refuses,
it is the Rust `parquet` crate 60.2.0: `competitors/`' `pq2ipc` writes the crate's reading as
an Arrow IPC file, which pyarrow reads and prints as it prints its own, so both judges'
readings take one text form. The crate judges 6: `file_reference`, `file_reference_shapes`,
`finite_vector_v1`, `finite_vector_v2`, `incorrect_map_schema` and `alp_extended`. Two of pyarrow's 78 count by the file's own documentation, not pyarrow's
reading: `empty_data_pages_v1` and `_v2`, whose `.md` says a reader must skip the empty pages
and read 1, 2, 3, which this reader does and pyarrow 23.0.1 does not (it reads no rows).

The 18 files not counted, which neither reference reads: 15 are encrypted (refused here too:
the crate is built without its encryption feature), `large_string_map.brotli` uses Brotli
(refused here; pyarrow refuses nested data in chunked output, the crate reports an index
overflow), and two this reader reads that both references refuse as invalid:
`flba12_timestamp` (a TIMESTAMP annotation on a 12-byte fixed-length binary) and
`int32_with_uuid_logical_type` (a UUID annotation on INT32). Whether a reader should refuse
those or read the physical values is not yet settled here; this one reads the physical values.

**ALP is also compared bit for bit.** `alp_extended` stores each ALP column beside the same
values in PLAIN, and `bitcheck` finds all 40 of its FLOAT and DOUBLE column chunks equal bit for
bit, NaN payloads, infinities, negative zeros and subnormals included.

**The writer: all 212 files written read back the same in pyarrow.** `conformance/write.py`
(part of `--conformance`) reads each of the 76 files above with this reader (the two
`empty_data_pages` files left out), writes it back with `pqwrite` once per codec the writer
offers (none, Snappy, gzip, LZ4 raw), and compares pyarrow's reading of the written file with
its reading of the original: schema, types and every value. 53 files are written, 212 files in
all, and every one agrees. 23 files hold a column type not written yet (lists, maps, structs,
decimals, half floats, fixed-length binaries), which the writer refuses by name.

What "the same values" means: every value, null and nesting compared one row at a time, a
float by its bits (every NaN alike; the ALP columns' NaNs by their bits too, through
`bitcheck`), a decimal by its two's complement; the schema by field names, Arrow types
and nullability as pyarrow prints them (map fields by key and item types). Untested: files
written by other writers beyond those in parquet-testing, very large files (the reader holds
the file and the table in memory), and malformed input beyond the next section's.

## Malformed files and limits

A page's counts and widths are claims, checked before anything is made or moved by them. A file
that fails a check is refused with an error naming the column, never read as other values.

- **26 crafted files are refused, each for its own reason** (`conformance/malformed.py`): a
  count, width or length changed in a well-formed file, which is read beside it. They claim run
  sizes that overflow, up to 2^61 values, levels above their maximum, columns of unequal length,
  a schema nested 100,000 deep, and buffers of 200 MB and 2 GB from about 100 bytes. The reader's
  peak heap, by the runtime's own count, stays within 256 KiB and 128 bytes for each byte of the
  file (Stage 3 at Cinch
  `078988572` with the patch series, chatg, 2026-12-24). The false buffer sizes cost at most
  141 KB, measured on `pqnames/plain-guards` at plain `dd48b4847`. This is a list of cases, not fuzzing.
- **A buffer for a page's values is at most 2,147,483,647 bytes** with `read-parquet`;
  `read-parquet-limit` takes the limit. It holds for each buffer, not for their sum. A column
  chunk is given 8 bytes a value, or its width where that is more, so at the default limit a chunk
  of more than about 268 million values is refused.
- **Groups nest at most 64 deep.**

What pyarrow and the Rust crate do with the same files is in the conformance report and is not
judged.

## Proofs

`run.py prove` has Stage 3 check nine claims, and refuse at least one false version of each
([proofs/result.json](proofs/result.json): Cinch `078988572` with the patch series, chatg, 2026-12-24). The
exact wording, with what is left out, is in `port.json` under `proofs`; what they rest on is under
`environment`.

**Do not read these as proved until this line is gone.** That compiler carried two patches, 0003 and
0009, now held back: each could keep a proof about a buffer's contents after the buffer was written.
None of the claims below is known to be wrong, and by reading none is of that kind: they speak of
lengths and of integers. A later commit, `8280ef8`, not merged here, passed all nine on Cinch
`dd48b4847` with no patches; this one has not been checked that way.

| Claim | State | In short |
| --- | --- | --- |
| `parser/bounds`, `parser/no-fault` | Proved | No footer or page header makes the metadata parser read out of bounds or trap |
| `kernel/bounds` | Proved | No page makes the decoders read or write out of bounds; the Arrow assembly and the standard library's codecs are outside it |
| `kernel/no-overflow` | Partly proved | No count or width overflows on its way to a size or position in the run-length, bit-packed and delta decoders; that each decoder asks first is tested |
| `kernel/bounded-output` | Partly proved | A buffer made by the reader's own allocator is within the limit; that every buffer is made there is not proved |
| `kernel/matches-reference` | Partly proved | One value's arithmetic is the format's in each encoding, ALP's integer step included; the loops around it are tested by conformance |
| `effects/pure-core`, `effects/capability-only`, `effects/foreign-listed` | Checked from the source | The reader and writer do no I/O and reach no C symbol, apart from the prims of cinch-arrow's `arrow/buf` and one import, which the claims name and trust |

## Speed

This reader is timed against the libraries it competes with inside one Cinch process
(`compare.cinch`, built on the patched Stage 3 (cinch-patch-series) at `--opt 2`): the Rust `parquet`
crate's Arrow reader (60.2.0) and pyarrow (Debian's 23.0.1, `ParquetFile.read` with
`use_threads=False`, through CPython embedded in the same process). Both are reached through
cinch-bindings' `crates` and `pypi` routes (`bench/routes.cinch`), as cinch-protobuf does: the
crate through `competitors/`' `read` and `pages`, the plain Rust a program writes around its
reader, and pyarrow call by call, as a Python program calls it. Each file is held once on each
side before the rounds, so no timed call copies it. Each library is timed by the runtime's
monotonic clock around one call, and all must give the same answer:

```
run.py compare
```

The input is one table of 1,000,000 rows in row groups of 131,072 (`bench/make.py`: an int64
key, a nullable int32, a double, a short random string, a string of 50 values and a list of 0
to 4 int32), written by pyarrow once per codec. Every library reads the same bytes from memory.

- **read:CODEC**: the file read into Arrow, one record batch per row group; the answer adds
  each column's length less its nulls. On the uncompressed file this is decoding alone.
- **pages:CODEC**: every page decompressed and nothing decoded; the answer is the bytes the
  pages make. pyarrow has no page-level API, so only this reader and the crate run it.

Every library verifies its input: none of the three has a reader that trusts a file. The
codecs are each library's own: Cinch's standard library here, snap, flate2 over zlib-rs,
lz4_flex and the zstd C library in the crate, Arrow C++'s in pyarrow.

<!-- portbench:begin -->
<!-- DO NOT CHANGE - Autogenerated by portbench render.py. Edit the records in bench/results/ (by a bench run) instead. -->

**Preliminary.** These figures are the wall-clock time of one call on a shared VM (chatg, load 2.6, 2.6, 2.4 at the start of the run; clock: the Cinch runtime's monotonic clock (cinch_clock_monotonic_ns) around one call), and have not been reviewed for integrity.

2026-12-23 on chatg: chatg, 12 cores (Intel(R) Core(TM) Ultra X7 358H, microcode 0x11a), a KVM guest on girdwood, kernel 7.0.0-56-generic, load 2.6, 2.6, 2.4 at the start; Cinch Stage 3 at upstream `e5cec2255` (2026-12-22), with 13 patches of ours (0001 to 0004, 0006 to 0009, 0011 to 0013, 0015, 0036); `--opt 2`, LTO thin. Median of 20 rounds after a warm-up, milliseconds; the chart shows every round and each median's 95% interval. Every implementation gave the same answer. The full report, with every run so far: [bench/report/](bench/report/README.md).

![cinch-parquet against parquet-rs: from 3.0x slower (read:none) to 371x slower (pages:gzip) (time per call, lower is faster): read a Parquet file of 1,000,000 rows and six column types, per compression codec · parquet/compare/2026-12-23T1939-chatg · Preliminary: not reviewed for integrity](bench/report/2026-12-23T1939-chatg.svg)

Each round is a faint dot and each median a large one with its 95% interval; the axis is logarithmic.

**read a Parquet file of 1,000,000 rows and six column types, per compression codec, `parquet/compare/2026-12-23T1939-chatg`: time per call in milliseconds, and Cinch's time over each other's.** Cinch is faster than parquet-rs in 0 of 10 cases and slower in 10; faster than pyarrow in 0 of 5 cases and slower in 5. A time is the median of the rounds; a ratio is the median of the rounds paired, and below 1 Cinch is faster.

| case: what it times | cinch-parquet, ms per call | parquet-rs, ms per call | Cinch / parquet-rs, time ratio, below 1 = Cinch faster | pyarrow, ms per call | Cinch / pyarrow, time ratio, below 1 = Cinch faster |
|---|---|---|---|---|---|
| read the uncompressed file into Arrow (read:none) | 133 | 44.3 | 3.01 | 59.3 | 2.25 |
| decompress every page of the uncompressed file, decoding nothing (pages:none) | 3.05 | 0.209 | 14.7 |  |  |
| read the snappy-compressed file into Arrow (read:snappy) | 236 | 56.4 | 4.26 | 75.1 | 3.15 |
| decompress every page of the snappy-compressed file, decoding nothing (pages:snappy) | 107 | 12.7 | 8.41 |  |  |
| read the zstd-compressed file into Arrow (read:zstd) | 269 | 65.9 | 4.14 | 80.8 | 3.33 |
| decompress every page of the zstd-compressed file, decoding nothing (pages:zstd) | 138 | 22.2 | 6.25 |  |  |
| read the gzip-compressed file into Arrow (read:gzip) | 34224 | 136 | 254 | 179 | 192 |
| decompress every page of the gzip-compressed file, decoding nothing (pages:gzip) | 34008 | 91.9 | 371 |  |  |
| read the lz4-compressed file into Arrow (read:lz4) | 252 | 52.9 | 4.84 | 68.3 | 3.68 |
| decompress every page of the lz4-compressed file, decoding nothing (pages:lz4) | 120 | 10.1 | 12.0 |  |  |

Every difference is significant at p < 0.001 (Wilcoxon's signed-rank test on the paired ratios, and the 95% interval lies beyond 1 by more than 5%, the spread between separate runs).
<!-- portbench:end -->

Where the time goes, by callgrind on `profile.cinch` (one read of the uncompressed file):
12.7G instructions before the hot loops were rewritten, 3.5G after. Most of what is left is
reference counting around per-value calls (friction a9) and bit-unpacking of dictionary
indices wider than 8 bits, one value at a time. pages:none is copying alone, and this reader
copies each page twice (out of the file, then as its "decompressed" form) where the crate
shares the buffer. The codecs are the standard library's (friction a10): on the gzip file,
decompression is nearly all of this reader's time. Reconnaissance on one machine and one
table shape: what it tells is where the time goes, not how other files will fare.

## Working here

- **Cinch never runs on the workstation**, nor anything fetched for it. `port.json` names the
  files that go to the machine set aside for Cinch (with cinch-arrow's `arrow/array.cinch` and
  `arrow/buf.cinch`, from the sibling checkout, into the tree's `arrow/`) and the steps run
  there, each a script of this repository's in `steps/`, run in the shipped tree inside a
  sandbox (build: no network; fetch: no private network, and it runs nothing it downloads). A
  porting driver, `run.py`, ships the tree and runs a step through the runner its user
  configures; each script reads the places it needs from its environment (`steps/env.sh`).

  ```
  run.py fetch              # parquet-testing at its pin, competitors/' and routes/crates' crates, once
  run.py lock               # the lockfiles fetch resolved, brought back to commit
  run.py conformance        # every parquet-testing file, read here and by pyarrow; the report into scratch/conformance/
  run.py prove              # the claims port.json states, and their false versions refused; into proofs/result.json
  run.py compare            # this reader, the parquet crate and pyarrow, timed (a timing step)
  run.py entry -- pqread.cinch /path/on/that/machine.parquet   # any entry, with arguments
  run.py profile -- callgrind snappy 1 40   # the reader under callgrind (or perf) on a bench file
  run.py --target girdwood conformance      # any step on chatg rather than cincha
  ```

- **The compiler of record is Stage 3** at upstream with cinch-patch-series' patches, driven by
  cinch-bindings' `cinch-project`, the `$CINCH_STAGE3` and `$CINCH_PROJECT` the runner gives. The
  figures that count are its.
- **It needs cinch-patch-series' 0013 to build.** The bounds guards compare in `I64`
  (`i <= wrapping-sub-i64 len 4`), which plain Cinch does not take as evidence for a load. The
  branch `pqnames/plain-guards` builds without patches, at 2.1 times the instructions for the
  uncompressed bench file.
- **cinch-arrow is used, never edited or copied.** Its Cinch modules are shipped by path
  from `../cinch-arrow` as they stand. A change this reader needs there goes to the session
  working in cinch-arrow, as a note.
- **A port is measured against the libraries it competes with, in one process.** As
  cinch-protobuf does: `compare.cinch` calls the Rust crate and pyarrow through cinch-bindings'
  routes, with no shim of ours in the timed path, times each on one clock, and requires the
  same answer from all three. A call the routes cannot make goes to cinch-bindings'
  `docs/gaps.md`.
- **Friction goes to `friction.md` in cinch-patch-series**, through the hub session that keeps it.
- **Licence.** Apache-2.0 ([LICENSE](LICENSE), [NOTICE](NOTICE)). parquet-testing is
  Apache-2.0 (its `LICENSE.txt` at the pin), read on the VM and never copied here.
- **Where it lives.** `origin` is `https://github.com/pehr-net/cinch-parquet`, a
  private copy on our own Forgejo that is the backup. There is no public copy.

## Friction met

What made Cinch harder than its materials promised, sent with the smallest program that shows
it to Cinch's friction log, `friction.md` in cinch-patch-series (through the hub session that
keeps it; not written there from here). Each was checked again on the patched Stage 3 of
2026-12-23:

- a7. A name whose segment after a hyphen starts with a digit (`gather-32`) is read as
  `gather - 32`; the messages are "the parser cannot model this declaration" and, at the use,
  "unknown name gather". The log's item 37.
- a8. `wrapping-shr-i64 x 3` takes a literal shift, but a computed shift must be converted
  with `wrapping-i64-to-u32`; the error is "type mismatch: expected U32, found I64" at the
  call, naming no conversion.
- a9. Each call that takes a `Bytes` argument costs a reference-count increment and decrement,
  even where the callee is inlined, so a per-value helper (a word load, a store) costs a pair
  per value: 12.7M `rc.dup.obj` calls in one read before the hot loops were rewritten to load
  and store words directly. This is cinch-flatbuffers' finding about builders, met again in a
  reader (its README, "Speed").
- a10. `Text.Gzip` decodes at about 1 MB/s: 37 s for the 40 MB of pages in the bench's gzip
  file, against 0.10 s in the `parquet` crate (flate2 over zlib-rs), 374 times as long.
  Snappy takes 8.4 times the crate's time, Zstandard 6.5, LZ4 11.6 (the table above). `Text.Zstd` has no
  compressor, so the writer cannot write Zstandard.

Rules learnt by compiling, which the compiler now states plainly where it refuses:

- a1. Constructor names are global across imports: two modules that both export `TInt` cannot
  both be imported whole. The message names both modules and both ways out (`as`, `hiding`).
- a2. `data` and `of` are reserved and cannot name a variable; the message says so.
- a4. `data/nat`'s `to-i64` needs evidence that the `Nat` fits in an `I64`; the message gives three ways
  to supply it.
- a6. A loop is recursion with a `Nat` fuel argument, so every loop over bytes or pages
  carries a fuel count that the reader's own bounds already guarantee.

Two refusals met in the reader did not reproduce in a small program and are not reported:
a multi-line `let x = if ... then ... else (case ...)` (a3), and recursion through a schema
tree's children (a5). Both were rewritten (a helper function; a `Nat` depth through the cycle).

## Layout

| Path | What |
| --- | --- |
| `parquet/` | The reader: `thrift` (compact protocol), `meta` (footer and page headers), `schema` (the schema tree and its Arrow types), `rle` (levels, bit-packing, DELTA_BINARY_PACKED), `alp` (ALP's vectors to floats), `codec` (decompression), `column` (a column chunk's pages to levels and values), `assemble` (levels to Arrow arrays), `read` (`read-parquet`), `load` (a file into memory), `bytes` (little-endian loads and stores) |
| `parquet/write.cinch` | The writer: `write-parquet`, Thrift's compact protocol written, pages and the footer |
| `pqread.cinch`, `conformance/run.py` | The conformance reader, and the run that compares it with pyarrow |
| `pqwrite.cinch`, `conformance/write.py` | The writer's probe (read a file, write it back), and the run that has pyarrow read what it wrote |
| `bitcheck.cinch` | Compares a file's FLOAT and DOUBLE columns with the first of their type, bit for bit (part of the `conformance` step) |
| `proofs/` | `metadata-check`, `pages-check` and `values-check`, the programs whose Stage 3 builds discharge the claims; `false/`, wrong versions that must be refused; `result.json`, the last `prove` run |
| `conformance/malformed.py`, `tests/malformed.cinch` | The crafted files, and crafted pages given to the decoders directly |
| `profile.cinch` | Reads a file `K` times and nothing else, for a profiler (the `profile` step) |
| `compare.cinch`, `bench/` | The bench: `pages` (decompression alone), `routes` (the crate and pyarrow as the routes call them), `make.py` (the files), `compare.py` (medians and the record), `record.py` (private-runner's portbench copy) |
| `competitors/` | The plain Rust around the `parquet` crate that the routes' bridge builds in, and `pq2ipc`, the crate as conformance's second judge; built on the VM only |
| `routes/crates/` | The routes' crates manifest and lockfile: configuration only |
| `port.json`, `steps/` | What ships to the machine set aside for Cinch, and the steps run there |
| `upstream.json` | The third-party pins (parquet-format, parquet-testing), each with its licence and the modules it informs; bench records carry them |
| `scratch/` | A run's leavings, ignored by git |
