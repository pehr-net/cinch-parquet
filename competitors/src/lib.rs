//! The workloads of compare.cinch through the libraries cinch-parquet competes with, as C
//! functions it calls to time them beside its own: the `parquet` crate's Arrow reader, and
//! pyarrow through CPython embedded in the caller's process.
//!
//! Each workload is one C function with one contract, kept by compare.cinch's own side too.
//! The caller passes the file's bytes, so every library reads the same ones from memory:
//!
//! - [`cmp_parquet_rs_read`]: the whole file read into Arrow record batches, one batch per row
//!   group (the batch size is the largest row group's rows). The answer adds, over every batch
//!   and top-level column, the column's length less its nulls.
//! - [`cmp_parquet_rs_pages`]: every page of every column chunk decompressed and nothing
//!   decoded, through the crate's page reader. The answer is the bytes the pages make.
//! - [`cmp_parquet_py_read`]: the read workload through pyarrow's `ParquetFile.read`,
//!   single-threaded. pyarrow has no page-level API, so it has no pages workload.
//!
//! [`cmp_python_start`] starts the interpreter and imports pyarrow, so a caller can leave that
//! out of what it times. Every input is verified: neither library has a reader that trusts
//! its input, and neither has cinch-parquet. The crate is built with `panic = "abort"`, so
//! nothing unwinds into the caller.
use std::sync::OnceLock;

use arrow_array::Array;
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::column::page::PageReader;
use parquet::file::reader::{FileReader, SerializedFileReader};
use pyo3::prelude::*;
use pyo3::types::PyModule;

/// What a workload answers when its library fails: the most negative `i64`.
const FAILED: i64 = i64::MIN;

/// The caller's buffer as `Bytes` that do not own it.
///
/// # Safety
/// `p` points to `n` bytes the caller holds until the call returns, and nothing the call
/// makes from them outlives it.
unsafe fn file_arg(p: *const u8, n: i64) -> Bytes {
    // SAFETY: as the function's contract states; every `Bytes` made from it is dropped before
    // the call that made it returns.
    Bytes::from_static(unsafe { std::slice::from_raw_parts(p, usize::try_from(n).unwrap_or(0)) })
}

fn rs_read(file: Bytes) -> parquet::errors::Result<i64> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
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

fn rs_pages(file: Bytes) -> parquet::errors::Result<i64> {
    let reader = SerializedFileReader::new(file)?;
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

/// The read workload through the `parquet` crate.
#[unsafe(no_mangle)]
pub extern "C" fn cmp_parquet_rs_read(p: *const u8, n: i64) -> i64 {
    // SAFETY: the caller holds the file for the call.
    rs_read(unsafe { file_arg(p, n) }).unwrap_or(FAILED)
}

/// The pages workload through the `parquet` crate.
#[unsafe(no_mangle)]
pub extern "C" fn cmp_parquet_rs_pages(p: *const u8, n: i64) -> i64 {
    // SAFETY: the caller holds the file for the call.
    rs_pages(unsafe { file_arg(p, n) }).unwrap_or(FAILED)
}

/// The Python side: pyarrow reads the caller's buffer in place (`foreign_buffer`).
const PYTHON: &std::ffi::CStr = cr#"
import pyarrow as pa
import pyarrow.parquet as pq

def read(address, size):
    table = pq.ParquetFile(pa.BufferReader(pa.foreign_buffer(address, size))).read(use_threads=False)
    return sum(c.length() - c.null_count for c in table.columns)
"#;

static PYTHON_MODULE: OnceLock<Option<Py<PyModule>>> = OnceLock::new();

fn python_module(py: Python<'_>) -> Option<&'static Py<PyModule>> {
    PYTHON_MODULE
        .get_or_init(|| {
            PyModule::from_code(py, PYTHON, c"cinch_parquet_python.py", c"cinch_parquet_python").ok().map(Bound::unbind)
        })
        .as_ref()
}

/// Start CPython and import pyarrow. 0, or [`FAILED`] when it cannot be imported.
#[unsafe(no_mangle)]
pub extern "C" fn cmp_python_start() -> i64 {
    Python::attach(|py| if python_module(py).is_some() { 0 } else { FAILED })
}

/// The read workload through pyarrow.
#[unsafe(no_mangle)]
pub extern "C" fn cmp_parquet_py_read(p: *const u8, n: i64) -> i64 {
    Python::attach(|py| {
        let f = python_module(py)?.bind(py).getattr("read").ok()?;
        f.call1((p as usize, n)).ok()?.extract::<i64>().ok()
    })
    .unwrap_or(FAILED)
}
