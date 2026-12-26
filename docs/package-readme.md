# cinch-parquet

Apache Parquet files read into Arrow tables, from a library written in
[Cinch](https://github.com/iand675/cinch) and called from Python or Rust as an ordinary
package. The package carries the compiled library, so calling it needs no Cinch compiler and
no other Parquet reader. The table comes back as the bytes of an Arrow IPC file, which any
Arrow library reads.

Each function takes the file's bytes and the most bytes any one buffer of the table may have,
negative for the default of 2 GiB less one. Set it for files you do not trust: a few bytes of a
Parquet file can stand for any number of values. It limits each buffer, not their sum.

**Do not open files with gzip pages from people you do not trust, even with a limit.** Gzip pages do
not keep to it yet: one that states a few bytes can first unpack to about 1,000 times what it stores,
10 MB to some 10 GB, before it is refused. Snappy, Zstandard and LZ4 pages keep to the limit. In any
codec, a file may also have the same bytes unpacked many times over, which no limit here counts, so
for such files bound the memory and the time of the process that reads them.

## Python

```python
import cinch_parquet
import pyarrow.ipc

with open("table.parquet", "rb") as f:
    data = f.read()
table = pyarrow.ipc.open_file(cinch_parquet.to_arrow_ipc(data, -1)).read_all()
```

A file it refuses raises `cinch_parquet.CinchError`, whose `code` says why, and
`cinch_parquet.refusal(data, -1)` gives the reason as UTF-8 bytes, empty when the file is read.

## Rust

```rust
let ipc: Vec<u8> = cinch_parquet::to_arrow_ipc(&data, -1)?;
let batches = arrow::ipc::reader::FileReader::try_new(std::io::Cursor::new(ipc), None)?;
```

`to_arrow_ipc` and `refusal` each give `Result<Vec<u8>, Error>` with the same `code`.

## Codes

| code | why the file was refused |
| --- | --- |
| 1 | no footer it can use: not a Parquet file, an encrypted footer, or a schema that is no tree |
| 2 | a column it does not read: corrupt data, a codec or encoding it lacks, or a buffer past the limit |

## Limits

One call reads the whole file and gives the whole table: no choice of columns or row groups, and
no streaming. The library first offers room for four times the input and 256 bytes more; a table
that needs more is read a second time, so such a file takes twice as long. LZO and Brotli pages, BIT_PACKED levels and encrypted files are refused. The
built library is for Linux on x86-64.

Not affiliated with or endorsed by the Apache Software Foundation, the Apache Parquet or Apache
Arrow projects, or the Cinch project. Apache Parquet and Apache Arrow are trademarks of the
Apache Software Foundation.
