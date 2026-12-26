# cinch-parquet

A reader of Apache Parquet files in Cinch, decoding into cinch-arrow's array types. It reads
the footer (Thrift's compact protocol), row groups and column chunks, data pages v1 and v2
and dictionary pages, with every encoding the format defines for values, every
codec Cinch's standard library decodes, and nested data (lists, maps, structs) assembled from
definition and repetition levels. A writer writes flat tables back. It is one of the
Cinch Ports, the first of our three Cinch projects (cinch-arrow's README, "Three projects").

**An independent implementation, owned by Pehr Anderson.** No source of another
Parquet implementation was opened while it was written ([NOTICE](NOTICE) says what it was written
from). It has since been read against the format's specification, rule by rule
([docs/specification.md](docs/specification.md)), and it is tested against Apache's own test
files. It is not affiliated with or endorsed by the Apache Software Foundation, the Parquet or Arrow
projects, or the Cinch project. Where this reader and the format disagree, the bug is ours.

## What works

The conformance and proof results below are of one commit, `3a5e31d`, on Cinch `dd48b4847` with no
patches (2026-12-25). The speed figures are older, and say of what. Not checked: files from
writers beyond those named, fuzzing, and memory for all of a file's buffers together.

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
| Writer: nested types, decimals, half floats, dictionary and delta encodings, several pages a chunk, statistics; Zstandard | Next | Zstandard waits for a sound compressor: other decoders refuse frames from the one in Cinch's standard library (friction 49) |
| Reader: text is valid UTF-8, or the file is refused | Written | Four crafted files, each beside a well-formed twin ("Malformed files and limits") |
| Reader: chosen top-level columns, by name, the others' pages left unread (`read-parquet-columns`) | Written | 46 files read again for every other column, against pyarrow's reading of the same |
| Reader: a limit on a whole read, as an option | Later | Today's limit is of one buffer, so a file of many small chunks can take many times it ("Malformed files and limits") |
| Benchmarks against the `parquet` crate and pyarrow | Written | "Speed" |

**Conformance: all 84 parquet-testing files that a reference reads give the same schema and the
same values here** (`run.py conformance`; 102 files at parquet-testing `dd09f358`; cinch-arrow `bd092bc`),
46 of them read again for some of their columns alone give what pyarrow gives for those,
and all 212 files and codecs written read back the same in pyarrow. The counts, crafted files
included, are in [conformance/result.json](conformance/result.json).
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

- **46 crafted files are refused, each for its own reason, and 17 read as the specification says**
  (`conformance/malformed.py`; [docs/specification.md](docs/specification.md) has the rules). In
  each of the 46 a count, width, length or byte is changed in a well-formed file, which is read
  beside it. They claim run sizes that overflow, up to 2^61 values, levels above their maximum,
  columns of unequal length, text that is not UTF-8, a schema nested 100,000 deep, and buffers of
  200 MB and 2 GB from about 100 bytes. The reader's peak heap, by the runtime's own count, stays
  within 256 KiB and 128 bytes for each byte of the file. This is a list of cases, not fuzzing.
- **Files of many items are read and written on a 2 MiB stack**, a Rust thread's: 100,000 columns,
  struct fields, row groups or key-value entries, among the 17. The writer takes the flat ones.
- **28 crafted files hold one type each, at its largest and smallest values**, for the types no
  parquet-testing file has at its ends: unsigned integers of 8 to 64 bits, DATE, TIME, timestamps in every unit,
  and decimals past 38 digits. pyarrow and the Rust crate both judge them, and 18 are written back.
  ENUM is judged by the specification: here it reads as a string, as the specification advises a
  reader that has no enum type, where pyarrow and the crate give binary.
- **Every buffer has a limit, but for gzip pages (the next point).** With `read-parquet` a column chunk's buffers may each have
  2,147,483,647 bytes, or 64 times the bytes the chunk stores where that is more, so a chunk that
  stores its values is read whatever its size. Refused is one past both, such as 300 million equal
  8-byte values stored as one run. `read-parquet-limit` takes the limit instead, and then nothing in
  the file raises it. A value counts for its own width, for at least 4 bytes, and for at least 8 in a
  byte array. Whatever the limit, a chunk's byte arrays add up to at most 2,147,483,647 bytes and a
  repeated column has at most that many levels, since the offsets made here are 32 bits.
- **Gzip pages are not held to the limit while they unpack.** The gzip decoder used here takes no
  limit, whatever the caller gives, and a page's size is compared only afterwards. A page that states a few bytes can first
  unpack to about 1,032 times what it stores, and is then refused. Do not read files with gzip pages
  from people you do not trust until this is repaired.
- **The limit is of one buffer, not of their sum.** Many small chunks, or chunks that share the same
  bytes, may each take the default 2 GiB. The 64 times counts only while the sizes the footer gives
  its chunks add up to no more than the bytes before the footer, so what it adds stays within 64
  times the file for each kind of buffer. Eight files, not among the 46 and the 17, are read or
  refused at these edges. Past them, once by hand: a file of 75 MB whose chunk stores 600 million
  values is read, through a buffer of 2.4 GB, and 14 KB that claim the same as runs are refused in
  20 KB of heap. To bound a whole read, bound the process.
- **The same stored bytes may be unpacked many times.** Any number of column chunks may name the same
  bytes of a file, and each is unpacked again, so a short file can ask for a great deal of work. No
  limit here counts that. To bound the time of a read, bound the process.
- **Groups nest at most 64 deep.**

What pyarrow and the Rust crate do with the same files is in the conformance report and is not
judged.

## From Rust and Python

The reader is built as a Python wheel and a Rust crate ([docs/package-readme.md](docs/package-readme.md)
is their page). Neither is on PyPI or crates.io yet; `run.py exports` builds both and calls them.

| Export | What it gives |
| --- | --- |
| `to_arrow_ipc(input, max_buffer)` | The whole file as the bytes of an Arrow IPC file, a record batch for each row group |
| `refusal(input, max_buffer)` | Why a file is refused, as text; empty when it is read |

`max_buffer` is `read-parquet-limit`'s limit, which nothing in the file raises; a negative one asks
for `read-parquet`'s default. A refusal is an `Err` in Rust and an exception in Python, with a code:
1 for a footer this reader cannot use, 2 for a column.

What the `parquet` crate and pyarrow offer and this does not:

- reading some columns or some row groups, a batch at a time, or from an open file or a stream. The
  caller holds the whole file in memory, and the table comes back as a copy;
- the metadata, schema or statistics alone, without the values;
- the writer, which only a program in Cinch can call today;
- the arrays in place through Arrow's C data interface, without the copy.

## Proofs

`run.py prove` has Stage 3 check nine claims, and refuse at least one false version of each
([proofs/result.json](proofs/result.json)), on Cinch without patches. The
exact wording, with what is left out, is in `port.json` under `proofs`; what they rest on is under
`environment`.

| Claim | State | In short |
| --- | --- | --- |
| `parser/bounds`, `parser/no-fault` | Proved | No footer or page header makes the metadata parser read out of bounds or trap |
| `kernel/bounds` | Proved | No page makes the decoders read or write out of bounds; the Arrow assembly and the standard library's codecs are outside it |
| `kernel/no-overflow` | Partly proved | No count or width overflows on its way to a size or position in the run-length, bit-packed and delta decoders; that each decoder asks first is tested |
| `kernel/bounded-output` | Partly proved | A buffer made by the reader's own allocator is within the limit; that every buffer is made there is not proved |
| `kernel/matches-reference` | Partly proved | One value's arithmetic is the format's in each encoding, ALP's integer step included; the loops around it are tested by conformance |
| `effects/pure-core`, `effects/capability-only`, `effects/foreign-listed` | Checked from the source | The reader and writer do no I/O and reach no C symbol, apart from the prims of cinch-arrow's `arrow/view` and `arrow/buf` and one import, which the claims name and trust |

## Speed

**There are no figures yet for this reader on Cinch as it is.** The figures below were made with a
Cinch that has patches of ours, which nobody else has. On Cinch as it is the reader may be much
slower.

This reader is timed against the libraries it competes with inside one Cinch process
(`compare.cinch`, built by the driver with `--opt 2`): the Rust `parquet`
crate's Arrow reader (60.2.0) and pyarrow (Debian's 23.0.1, `ParquetFile.read` with
`use_threads=False`, through CPython embedded in the same process). Both are reached through
cinch-bindings' `crates` and `pypi` routes (`bench/routes.cinch`), as cinch-protobuf does: the
crate through `competitors/`' `read` and `pages`, the plain Rust a program writes around its
reader, and pyarrow call by call, as a Python program calls it. Each file is held once on each
side before the rounds, so no timed call copies it. Each library is timed around one call, by the
wall clock and by its CPU time, in ten launches of the program, and all must give the same answer:

```
run.py compare
```

The input is one table of 1,000,000 rows in row groups of 131,072 (`bench/make.py`: an int64
key, a nullable int32, a double, a short random string, a string of 50 values and a list of 0
to 4 int32), written by pyarrow once per codec. The gzip file holds the first 16,384 rows alone,
since the standard library's gzip takes seconds for 131,072. Every library reads the same bytes from
memory.

- **read/CODEC**: the file read into Arrow, one record batch per row group; the answer adds
  each column's length less its nulls. On the uncompressed file this is decoding alone. pyarrow's
  table is then checked in full (`validate(full=True)`), so that all three check text and offsets.
- **quick/none**: the uncompressed file with pyarrow left as `ParquetFile.read` leaves it, which checks no
  text. This reader and the crate have no quicker reading, so theirs is the one above.
- **pages/CODEC**: every page decompressed and nothing decoded; the answer is the bytes the
  pages make. pyarrow has no page-level API, so only this reader and the crate run it.

None of the three has a reader that trusts a file, but they do not check the same things
(`bench/checks.json`, read in each one's source at the version timed), so the `read` figures
below are not yet an equal comparison, and the difference favours this reader:

- **UTF-8**: the crate checks that text columns hold valid UTF-8. pyarrow does so only
  when asked, and nor did this reader at the commit timed (`141838243`); it does now.
- **Levels and rows**: pyarrow checks that no level is above its column's maximum, and both others
  check that a repeated column starts at a row and that the columns are equally long. The commit
  timed checked none of these; the reader has since gained all three.
- **Alike**: all three keep every read inside the file, check level counts and dictionary indices,
  the size a compressed page decompresses to and gzip's checksum. None checks the pages' own
  checksums: the crate's `crc` feature is off here, and pyarrow's check is off by default.

What these checks cost has not been measured. The next record will be of a reader that checks UTF-8
as the crate does, against pyarrow with its full check and the crate built with
`simdutf8`, its default, neither of which the record below has. The `pages` cases check alike, but for the stated size of an uncompressed page,
which only this reader compares. The codecs are each library's own: Cinch's standard library here,
snap, flate2 over zlib-rs, lz4_flex and the zstd C library in the crate, Arrow C++'s in pyarrow.

<!-- portbench:begin -->
<!-- DO NOT CHANGE - Autogenerated by portbench render.py. Edit the records in bench/results/ (by a bench run) instead. -->

**Not timed yet with Cinch as it is.** Every run so far was of Cinch with patches of ours that it does not have.
<!-- portbench:end -->

### With our patches to Cinch

<!-- portbench:begin patched -->
<!-- DO NOT CHANGE - Autogenerated by portbench render.py. Edit the records in bench/results/ (by a bench run) instead. -->

**Preliminary.** These figures are the wall-clock time of one call on a shared VM (chatg, load 2.6, 2.6, 2.4 at the start of the run; clock: the Cinch runtime's monotonic clock (cinch_clock_monotonic_ns) around one call), and have not been reviewed for integrity.

Cinch was built here with patches of ours that Cinch does not have yet, so a program you build with Cinch's own `cinch build` may be slower than these figures. Patch 0011 reaches a program only through our driver, `cinch-project`, whichever compiler has it.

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

Not like for like: in read:gzip, parquet-rs checks row starts and equal column lengths and UTF-8, which Cinch does not; in read:gzip, pyarrow checks level range and row starts and equal column lengths, which Cinch does not; in read:lz4, parquet-rs checks row starts and equal column lengths and UTF-8, which Cinch does not; in read:lz4, pyarrow checks level range and row starts and equal column lengths, which Cinch does not; in read:none, parquet-rs checks row starts and equal column lengths and UTF-8, which Cinch does not; in read:none, pyarrow checks level range and row starts and equal column lengths, which Cinch does not; in read:snappy, parquet-rs checks row starts and equal column lengths and UTF-8, which Cinch does not; in read:snappy, pyarrow checks level range and row starts and equal column lengths, which Cinch does not; in read:zstd, parquet-rs checks row starts and equal column lengths and UTF-8, which Cinch does not; in read:zstd, pyarrow checks level range and row starts and equal column lengths, which Cinch does not.

What each checks of its input:

- every other case, cinch-parquet: lengths, decompressed size, gzip checksum, level counts, dictionary indices (read in the source, parquet/column.cinch and parquet/codec.cinch at 141838243, the commit timed)
- every other case, parquet-rs: lengths, decompressed size, gzip checksum, level counts, dictionary indices, row starts, equal column lengths, UTF-8 (read in the source, parquet 60.2.0 without its crc feature: src/file/serialized_reader.rs, src/column/reader.rs, src/arrow/array_reader, src/arrow/buffer/offset_buffer.rs)
- every other case, pyarrow: lengths, decompressed size, gzip checksum, level counts, level range, dictionary indices, row starts, equal column lengths (read in the source, Arrow C++ 23.0.1: cpp/src/parquet/column_reader.cc, decoder.cc, arrow/reader.cc and arrow/reader_internal.cc; page_checksum_verification is off by default)
- `pages:none`, cinch-parquet: lengths, decompressed size, gzip checksum (read in the source, bench/pages.cinch and parquet/codec.cinch at 141838243, the commit timed)
- `pages:none`, parquet-rs: lengths, decompressed size, gzip checksum (read in the source, parquet 60.2.0 without its crc feature: src/file/serialized_reader.rs, decode_page)
- `pages:snappy`, cinch-parquet: lengths, decompressed size, gzip checksum (read in the source, bench/pages.cinch and parquet/codec.cinch at 141838243, the commit timed)
- `pages:snappy`, parquet-rs: lengths, decompressed size, gzip checksum (read in the source, parquet 60.2.0 without its crc feature: src/file/serialized_reader.rs, decode_page)
- `pages:zstd`, cinch-parquet: lengths, decompressed size, gzip checksum (read in the source, bench/pages.cinch and parquet/codec.cinch at 141838243, the commit timed)
- `pages:zstd`, parquet-rs: lengths, decompressed size, gzip checksum (read in the source, parquet 60.2.0 without its crc feature: src/file/serialized_reader.rs, decode_page)
- `pages:gzip`, cinch-parquet: lengths, decompressed size, gzip checksum (read in the source, bench/pages.cinch and parquet/codec.cinch at 141838243, the commit timed)
- `pages:gzip`, parquet-rs: lengths, decompressed size, gzip checksum (read in the source, parquet 60.2.0 without its crc feature: src/file/serialized_reader.rs, decode_page)
- `pages:lz4`, cinch-parquet: lengths, decompressed size, gzip checksum (read in the source, bench/pages.cinch and parquet/codec.cinch at 141838243, the commit timed)
- `pages:lz4`, parquet-rs: lengths, decompressed size, gzip checksum (read in the source, parquet 60.2.0 without its crc feature: src/file/serialized_reader.rs, decode_page)
- `read/`, cinch-parquet: lengths, decompressed size, gzip checksum, level counts, level range, dictionary indices, row starts, equal column lengths, UTF-8 (read in the source, parquet/column.cinch, parquet/codec.cinch, parquet/assemble.cinch and parquet/read.cinch)
- `read/`, parquet-rs: lengths, decompressed size, gzip checksum, level counts, dictionary indices, row starts, equal column lengths, UTF-8 (read in the source, parquet 60.2.0 without its crc feature: src/file/serialized_reader.rs, src/column/reader.rs, src/arrow/array_reader, src/arrow/buffer/offset_buffer.rs)
- `read/`, pyarrow: lengths, decompressed size, gzip checksum, level counts, level range, dictionary indices, row starts, equal column lengths, UTF-8 (read in the source, Arrow C++ 23.0.1: cpp/src/parquet/column_reader.cc, decoder.cc, arrow/reader.cc and arrow/reader_internal.cc; page_checksum_verification is off by default; validate(full=True): cpp/src/arrow/array/validate.cc)
- `quick/`, cinch-parquet: lengths, decompressed size, gzip checksum, level counts, level range, dictionary indices, row starts, equal column lengths, UTF-8 (read in the source, parquet/column.cinch, parquet/codec.cinch, parquet/assemble.cinch and parquet/read.cinch)
- `quick/`, parquet-rs: lengths, decompressed size, gzip checksum, level counts, dictionary indices, row starts, equal column lengths, UTF-8 (read in the source, parquet 60.2.0 without its crc feature: src/file/serialized_reader.rs, src/column/reader.rs, src/arrow/array_reader, src/arrow/buffer/offset_buffer.rs)
- `quick/`, pyarrow: lengths, decompressed size, gzip checksum, level counts, level range, dictionary indices, row starts, equal column lengths (read in the source, Arrow C++ 23.0.1: cpp/src/parquet/column_reader.cc, decoder.cc, arrow/reader.cc and arrow/reader_internal.cc; page_checksum_verification is off by default)
- `pages/`, cinch-parquet: lengths, decompressed size, gzip checksum (read in the source, bench/pages.cinch and parquet/codec.cinch)
- `pages/`, parquet-rs: lengths, decompressed size, gzip checksum (read in the source, parquet 60.2.0 without its crc feature: src/file/serialized_reader.rs, decode_page)
<!-- portbench:end patched -->

Where the time goes, by callgrind on `profile.cinch` (one read of the uncompressed file):
12.7G instructions before the hot loops were rewritten, 3.5G after. Most of what is left is
reference counting around per-value calls (friction 41 and 43) and bit-unpacking of dictionary
indices wider than 8 bits, one value at a time. pages:none is copying alone, and this reader
copies each page twice (out of the file, then as its "decompressed" form) where the crate
shares the buffer. The codecs are the standard library's (friction 42): on the gzip file,
decompression is nearly all of this reader's time. Reconnaissance on one machine and one
table shape: what it tells is where the time goes, not how other files will fare.

## Working here

- **Cinch never runs on the workstation**, nor anything fetched for it. `port.json` names the
  files that go to the machine set aside for Cinch (with cinch-arrow's array and IPC
  modules, from the sibling checkout, into the tree's `arrow/`) and the steps run
  there, each a script of this repository's in `steps/`, run in the shipped tree inside a
  sandbox (build: no network; fetch: no private network, and it runs nothing it downloads). A
  porting driver, `run.py`, ships the tree and runs a step through the runner its user
  configures; each script reads the places it needs from its environment (`steps/env.sh`).

  ```
  run.py fetch              # parquet-testing at its pin, competitors/' and routes/crates' crates, once
  run.py lock               # the lockfiles fetch resolved, brought back to commit
  run.py stage3             # the test suite: malformed pages and footers
  run.py conformance        # every parquet-testing file, read here and by pyarrow; the report into scratch/conformance/
  run.py prove              # the claims port.json states, and their false versions refused; into proofs/result.json
  run.py compare            # this reader, the parquet crate and pyarrow, timed (a timing step)
  run.py entry -- pqread.cinch /path/on/that/machine.parquet   # any entry, with arguments
  run.py profile -- callgrind snappy 1 40   # the reader under callgrind (or perf) on a bench file
  run.py --target girdwood conformance      # any step on chatg rather than cincha
  ```

- **The compiler of record is Stage 3** at upstream, driven by
  cinch-bindings' `cinch-project`, the `$CINCH_STAGE3` and `$CINCH_PROJECT` the runner gives. The
  figures that count are its.
- **It builds without patches.** The bounds of a page are tested once and carried in the types of
  what reads it. That costs speed: reading the uncompressed bench file takes 4,614 million
  instructions, against 1,926 million for an older form, which compares in `I64` and needs
  cinch-patch-series' 0013, built with that series.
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

## Friction met

What made Cinch harder than its materials promised, by number in Cinch's friction log,
`friction.md` in cinch-patch-series (through the hub session that keeps it; not written there
from here). Each entry there has the smallest program that shows it and what the pinned compiler
does with it today.

- **37.** A name whose segment after a hyphen starts with a digit (`gather-32`) is read as
  `gather - 32`, and the messages do not say so.
- **40.** A computed shift must be converted with `wrapping-i64-to-u32`; the error names no
  conversion.
- **41 and 43.** Reference counting around per-value calls: a checked load nested in a tail call's
  argument, and a store helper given a `Bytes`. There were 12.7M `rc.dup.obj` calls in one read before the
  hot loops were rewritten to load and store words directly.
- **42.** The standard library's decompressors, against the `parquet` crate's: gzip takes 374 times as long
  (37 s for the 40 MB of pages in the bench's file), LZ4 11.6, Snappy 8.4, Zstandard 6.5 (the table above).
- **49.** The standard library's Zstandard compressor writes frames other decoders refuse, so
  the writer does not offer Zstandard.
- **86.** Upstream's codemod for its renames works only inside upstream's own tree.
- **88.** Two imported modules that export one short name are refused at the import line.
- **99.** An import by selection also lends the module's last segment as a qualifier, so
  `parquet/bytes` clashes with `data/bytes` under the alias `bytes`.
- **119.** The seed compiler refuses a range proof in cinch-arrow's `buf-slice` that Stage 3 accepts,
  so this port builds on Stage 3 only.

## Layout

| Path | What |
| --- | --- |
| `parquet/` | The reader: `thrift` (compact protocol), `meta` (footer and page headers), `lists` (a `map` that keeps no stack), `schema` (the schema tree and its Arrow types), `rle` (levels, bit-packing, DELTA_BINARY_PACKED), `alp` (ALP's vectors to floats), `codec` (decompression), `column` (a column chunk's pages to levels and values), `assemble` (levels to Arrow arrays), `read` (`read-parquet`), `load` (a file into memory), `bytes` (little-endian loads and stores) |
| `parquet/write.cinch` | The writer: `write-parquet`, Thrift's compact protocol written, pages and the footer |
| `pqread.cinch`, `conformance/run.py` | The conformance reader, and the run that compares it with pyarrow |
| `pqwrite.cinch`, `conformance/write.py` | The writer's probe (read a file, write it back), and the run that has pyarrow read what it wrote |
| `bitcheck.cinch` | Compares a file's FLOAT and DOUBLE columns with the first of their type, bit for bit (part of the `conformance` step) |
| `proofs/` | `metadata-check`, `pages-check` and `values-check`, the programs whose Stage 3 builds discharge the claims; `false/`, wrong versions that must be refused; `result.json`, the last `prove` run |
| `conformance/malformed.py`, `tests/malformed.cinch` | The crafted files, and crafted pages given to the decoders directly |
| `cinch-parquet.cinch`, `package.toml` | The exports, and what the wheel and the crate say of themselves |
| `pqipc.cinch`, `conformance/route_cases.py`, `conformance/routes/` | One file as Arrow IPC, by which pyarrow judges the exports' answers; the cases' maker, and the cases |
| `profile.cinch` | Reads a file `K` times and nothing else, for a profiler (the `profile` step) |
| `compare.cinch`, `bench/` | The bench: `pages` (decompression alone), `routes` (the crate and pyarrow as the routes call them), `make.py` (the files), `compare.py` (medians and the record), `checks.json` (what each library checks of its input), `record.py` (a copy of the maintainers' tooling) |
| `competitors/` | The plain Rust around the `parquet` crate that the routes' bridge builds in, and `pq2ipc`, the crate as conformance's second judge; built on the VM only |
| `routes/crates/` | The routes' crates manifest and lockfile: configuration only |
| `port.json`, `steps/` | What ships to the machine set aside for Cinch, and the steps run there |
| `upstream.json` | The third-party pins (parquet-format, parquet-testing), each with its licence and the modules it informs; bench records carry them |
| `docs/specification.md` | The format's rules: followed, read loosely, left out, and what was chosen where it is silent |
| `scratch/` | A run's leavings, ignored by git |

## Feature coverage

<!-- coverage:begin -->
Counted by feature, so roughly, against the Rust crate parquet 60.2.0, and pyarrow 25.0.1's parquet module where it has more: 150 public features.

| | of all features |
|---|---|
| Code | 47% (71 of 150) |
| Tests | 46% (69 of 150) |
| Proved in bounds | 12% (18 of 150) |
| Proved never to trap | 0% (0 of 150) |
| Proved to end | 0% (0 of 150) |
| Proved right | 0% (0 of 150) |

Code: we have it, for a program in Cinch; what Rust and Python can call is said elsewhere on this page. Tests: its answers were compared with the reference or an official test set. The three proofs of safety are counted apart: in bounds (every read and write by index stays inside its buffer), never to trap (running out of memory or stack is not counted as one), and always to end. All three hold of 0% (0 of 150), which is the one figure the results page gives. Proved right: that it gives the right answer is proved. A proof is of the port's own code: what that calls in the standard library is outside it, unless the claim says otherwise. A function with no read by index, or nothing that can trap, is ticked only where a claim covers it, and a type or a constant has nothing to prove and is not. Computed from the committed list and results, never typed in.

**Not written yet:** `read encoding: BIT_PACKED, levels of older files`, `read codec: BROTLI`, `read codec: LZO`, `read page: checksums checked`, `read file: the Arrow schema stored with it`, `read file: statistics of a column chunk`, `read file: size statistics`, `read file: column and offset indexes`, `read file: Bloom filters`, `read file: encrypted footers and columns`, `reader option: chosen row groups`, `reader option: chosen rows, offset and limit`, `reader option: batches of a chosen size`, `reader option: a filter on values`, `reader option: from a file in parts, or a stream, without all of it in memory`, `reader option: asynchronous reading`, `reader option: row by row, without Arrow`, `reader option: several threads`, `reader option: a schema given by the caller`, `reader option: string and binary views, large types, dictionaries kept`, `reader option: INT96 in a chosen unit`, `reader option: columns made while reading, such as row numbers`, `reader option: limits on the footer's strings and lists`, `reader option: metadata read once and given back`, `reader option: a dataset of many files`, `write type: FIXED_LEN_BYTE_ARRAY`, `write type: INT96`, `write type: TIME`, `write type: DECIMAL`, `write type: FLOAT16`, `write type: UNKNOWN (null)`, `write type: UUID, JSON, BSON, INTERVAL`, `write type: VARIANT`, `write type: GEOMETRY and GEOGRAPHY`, `write type: large, view and dictionary arrays`, `write type: STRUCT`, `write type: LIST`, `write type: MAP`, `write encoding: RLE_DICTIONARY`, `write encoding: RLE, booleans`, `write encoding: DELTA_BINARY_PACKED`, `write encoding: DELTA_LENGTH_BYTE_ARRAY`, `write encoding: DELTA_BYTE_ARRAY`, `write encoding: BYTE_STREAM_SPLIT`, `write codec: ZSTD`, `write codec: BROTLI`, `write codec: LZ4, as Hadoop frames it`, `write page: data page v2`, `write page: dictionary page`, `write page: checksums`, `writer option: a codec or encoding for each column`, `writer option: the codec's level`, `writer option: batch by batch, into an open file`, `writer option: rows or bytes in a row group`, `writer option: rows or bytes in a page`, `writer option: the size of a dictionary`, `writer option: the format's version`, `writer option: statistics`, `writer option: size statistics`, `writer option: column and offset indexes`, `writer option: Bloom filters`, `writer option: sorting columns`, `writer option: key-value metadata`, `writer option: the Arrow schema stored with it`, `writer option: timestamps in a chosen unit`, `writer option: several threads`, `writer option: encryption`, `writer option: pages cut by content`, `writer option: asynchronous writing`, `writer option: files of a partitioned dataset`, `writer option: a metadata file for many files`, `writer option: the writer's name in created_by`, `writer option: a ratio below which a v2 page stays uncompressed`.

**Partly written, and counted as not written:**

- `read type: UUID`: read as 16 bytes, without Arrow's UUID type
- `read type: INTERVAL`: read as 12 bytes, not as months, days and milliseconds
- `read type: VARIANT`: read as its groups and bytes, not as values
- `read type: GEOMETRY and GEOGRAPHY`: read as bytes, without their coordinate system
- `read file: key-value metadata, given to the caller`: in the footer as decoded, not in the table read-parquet gives
- `reader option: chosen columns`: top-level columns by name; not one field of a struct
<!-- coverage:end -->
