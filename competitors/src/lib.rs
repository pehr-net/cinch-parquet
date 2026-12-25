//! The plain Rust a program writes around the `parquet` crate for compare.cinch's two
//! workloads, built into cinch-bindings' route bridge (routes/crates) and called by path through
//! its `crates` route. No C ABI: the route calls these as Rust calls them.
//!
//! - [`read`]: the whole file read into Arrow record batches, one batch per row group (the batch
//!   size is the largest row group's rows). The answer adds, over every batch and top-level
//!   column, the column's length less its nulls.
//! - [`pages`]: every page of every column chunk decompressed and nothing decoded, through the
//!   crate's page reader. The answer is the bytes the pages make.
//!
//! The file is a `bytes::Bytes` the caller made once, so a call clones a reference to it and
//! copies nothing, as a program holding the file in memory reads it. A failure is the crate's
//! error, which the route gives as its failure value.
// The clocks compare.cinch reads around each call: wall, thread CPU, process CPU.
pub mod clocks;

use arrow_array::Array;
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::reader::{FileReader, SerializedFileReader};

/// The read workload: Arrow batches, one per row group, and their present values counted.
pub fn read(file: &Bytes) -> parquet::errors::Result<i64> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(file.clone())?;
    let rows = builder.metadata().row_groups().iter().map(|g| g.num_rows()).max().unwrap_or(1).max(1);
    let reader = builder.with_batch_size(usize::try_from(rows).unwrap_or(1)).build()?;
    let mut acc = 0i64;
    for batch in reader {
        for column in batch?.columns() {
            acc = acc.wrapping_add((column.len() - column.null_count()) as i64);
        }
    }
    Ok(acc)
}

/// The pages workload: every page decompressed, the bytes they make summed.
pub fn pages(file: &Bytes) -> parquet::errors::Result<i64> {
    let reader = SerializedFileReader::new(file.clone())?;
    let mut acc = 0i64;
    for i in 0..reader.num_row_groups() {
        let group = reader.get_row_group(i)?;
        for j in 0..group.num_columns() {
            let mut pages = group.get_column_page_reader(j)?;
            while let Some(page) = pages.get_next_page()? {
                acc = acc.wrapping_add(page.buffer().len() as i64);
            }
        }
    }
    Ok(acc)
}
