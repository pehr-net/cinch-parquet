# This port against the format's specification

An AI agent read each module of `parquet/` against apache/parquet-format at commit
`04d56f291ff963e98bc37ab8100e2fc133ff583c` (release 2.14.0) on 2026-12-24. Pages read: `README.md`,
`Encodings.md`, `Compression.md`, `LogicalTypes.md`, `AlpEncoding.md`, `PageIndex.md` and
`parquet.thrift`. Not read, because the port does nothing with them: `BloomFilter.md`,
`Geospatial.md`, `VariantEncoding.md`, `VariantShredding.md` and `BinaryProtocolExtensions.md`; of
`Encryption.md` only the part on files whose footer is not encrypted.

A reading finds what a reader notices. What runs is in the README, under "What works"; a rule
below with a test names it. Case names are those of `conformance/malformed.py` unless another file
is named.

## Rules followed

| Subject | Rule | Where |
| --- | --- | --- |
| File | `PAR1` at both ends, the footer's length in four bytes before the last; `PARE` is an encrypted footer | `meta`, `read` |
| Thrift | Compact protocol: field ids by delta or in full, zigzag integers, booleans in the field's type, lists of 15 or more | `thrift`, `write` |
| Schema | Depth first, by child count; levels from the optional and repeated fields on the path; every field but the root has a repetition (`no-repetition`) | `schema` |
| Column chunks | In the schema's order, of the schema's physical type (`chunk-type`); one held in another file or encrypted is refused by name (`other-file`, `encrypted-column`) | `read`, `meta` |
| Pages | v1: repetition levels, definition levels, values, compressed together; v2: levels uncompressed and first, `is_compressed` true when missing; the header its page's type calls for | `column`, `meta` |
| Levels | RLE and bit-packed hybrid, a four-byte length in v1 and none in v2, none stored where the maximum is 0; no level above its maximum (`level-above-maximum`, `run-value-wide`); a chunk starts a row (`starts-inside-row`) | `column`, `rle` |
| Hybrid runs | Bits from the least significant; a repeated value in whole bytes, no wider than its bits | `rle` |
| Dictionary | Its page PLAIN whatever its label; indices after a one-byte width of at most 32 | `column` |
| PLAIN, RLE booleans | Booleans one bit each; RLE booleans with a four-byte length in v1 and v2 | `column` |
| DELTA_BINARY_PACKED | Block a multiple of 128, miniblocks that divide it into multiples of 32 (`delta-miniblocks`); additions wrap; any padding bits; any widths for miniblocks not needed, which have no bytes | `rle` |
| DELTA_LENGTH_BYTE_ARRAY, DELTA_BYTE_ARRAY | Lengths, then bytes; prefixes, suffix lengths, suffixes, for fixed-length arrays too | `column` |
| BYTE_STREAM_SPLIT | One stream for each byte of a value | `column` |
| ALP | Mode and integer encoding 0, vectors of 2^3 to 2^15, offsets, exceptions bit for bit, the two multiplications in the column's precision, powers of ten as written bits | `alp` |
| Compression | Snappy, gzip with any number of members, Zstandard and LZ4_RAW, each without framing; a page comes to exactly its stated size | `codec` |
| Annotations | One not known, or on another physical type than its own, is passed over with the converted type beside it (seven files, `PASSED_OVER`); a column's converted type counts only where there is no logical type, a group's also beside one that is neither LIST nor MAP, which leaves it nothing else to go by (`list-beside-unknown`; parquet-testing's `finite_vector` files) | `schema` |
| Decimals | Precision 1 or more and within the physical type, scale from 0 to the precision, else an error (`decimal-precision` and four more); big-endian in byte arrays | `schema`, `assemble` |
| Lists and maps | The five compatibility rules for lists (`LISTS` has the third, which pyarrow 23 refuses), names not enforced, `MAP_KEY_VALUE` as `MAP` | `schema` |
| UNKNOWN | Always null: a value in such a column is an error (`null-column-value`) | `assemble` |
| Writer | Version 1, metadata in the footer only, converted types beside logical ones, local timestamps included, `file_offset` 0, `total_byte_size` before compression (`footer_faults` in `conformance/write.py`) | `write` |

## Rules broken until this reading, now fixed

Each fix has a test beside it: a crafted file for a1 to a9 (`conformance/malformed.py`), the corpus
written back for a10 (`conformance/write.py`).

- **a1.** A repeated run's value was kept whole, so a definition level of 3 passed where the most is 1
  and the row read as a value of 0 that is not in the file. A run of such a value now does not decode.
- **a2.** The encoding a v1 page states for its levels was not looked at, so BIT_PACKED levels were
  decoded as RLE. They are now refused, as this port's README already said.
- **a3.** A chunk whose first repetition level is not 0 lost its first values without a word.
- **a4.** A decimal longer than Arrow's type lost its high bytes; a precision or scale outside the
  rules was carried into the Arrow type.
- **a5.** A time unit not known read as nanoseconds, and TIME on the wrong physical type gave a type
  Arrow does not have. An INT32 annotated as 64 bits wide was refused; it now reads as INT32.
- **a6.** The third rule for lists was missing: a repeated group whose one field is itself repeated is
  the element.
- **a7.** `file_path` and the encryption fields of a column chunk were not looked at, nor whether the
  chunk's physical type is the schema's. A page's header was chosen by which was present, not by the
  page's type.
- **a8.** A value in a column annotated UNKNOWN was dropped; a list group whose child is not
  repeated read as a null column when the file had no rows; a physical type not known read as bytes.
- **a9.** A number of miniblocks that does not divide the block was accepted.
- **a10.** The writer left the converted type off INT32, INT64 and local timestamps, put the chunk's
  position in `file_offset`, and gave `total_byte_size` after compression.

## Read more loosely than written

These are rules for writers that this reader does not hold a file to.

- **b1.** The file's `version` is not looked at. The specification has readers take 1 and 2 alike and
  reserves the rest.
- **b2.** A required Thrift field that is missing takes a default (0 for a count), except in the cases
  above.
- **b3.** A dictionary page is taken wherever it comes, and a second one replaces the first; the
  specification has one at most, first in its chunk.
- **b4.** A run of no values is skipped; a miniblock of an INT32 may be up to 64 bits wide; INT96 is
  accepted in BYTE_STREAM_SPLIT.
- **b5.** Bytes left over after a page's values, or after a chunk's last page, are not looked at, nor
  is a v2 page's count of nulls and rows, whether a v2 page starts a row, or the file's row count.
- **b6.** `path_in_schema` is not compared with the schema, whose order alone places a chunk.
- **b7.** Bytes annotated as text are not checked to be UTF-8, and a field name that is not UTF-8
  reads as empty.
- **b8.** An integer larger than its annotation keeps its low bits, which the specification leaves open.
- **b9.** An element with both a physical type and children reads as a group. A map's keys are stated
  as never null even where the file calls them optional. Duplicate keys are kept.

## Where the references part

A LIST whose repeated group has one field, itself repeated, and is not a LIST itself: by the text of
the third rule that group is the element, so this reads a list of structs that hold a list. pyarrow 23
refuses the file, and the Rust crate 60.2.0 reads a list of lists, without the struct. The values are
the same three ways. The specification's own example has the inner group a LIST too, and there the
question does not arise.

## Left out

- **c1.** Checksums: a page's `crc` is not checked.
- **c2.** Column and offset indexes, Bloom filters, statistics, size statistics, column orders and
  sorting columns: not read, not written. The specification asks writers for `null_count`, which is in
  the statistics.
- **c3.** Encryption, LZO, Brotli, and BIT_PACKED levels: refused by name.
- **c4.** UUID, INTERVAL, BSON, VARIANT, GEOMETRY, GEOGRAPHY and FILE have no Arrow type here: their
  columns read as the physical types.
- **c5.** The writer: one v1 page a chunk, PLAIN values, flat columns; `created_by` is
  `cinch-parquet` with no version, where the specification suggests one, until there is a release.

## Chosen, the specification being silent

- **d1.** The deprecated LZ4 codec's framing is "undocumented" (`Compression.md`). Hadoop's framing is
  tried first, then a bare block, then an LZ4 frame.
- **d2.** Groups nest at most 64 deep, and Thrift structs at most 32.
- **d3.** A limit on any one buffer: the caller's; or else 2,147,483,647 bytes, or 64 times the bytes
  the chunk stores where that is more (`stored-times` in `parquet/read.cinch`). And one on what a
  codec can make of a stored byte (`expansion` in `parquet/codec.cinch`).
- **d4.** INT96 reads as a timestamp in nanoseconds with no zone. ENUM and JSON read as text.
- **d5.** A decimal of more than 76 digits, which the format allows in byte arrays, is refused: Arrow
  has no type for it.
- **d6.** A map with keys and no values reads as a list of keys, as pyarrow reads it.
- **d7.** A page of a type not known is skipped. A group of no fields is refused (`empty-group`).
- **d8.** One column that cannot be read refuses the whole file.
