//! The `parquet` crate's reading of a Parquet file, written as an Arrow IPC file:
//!
//!     pq2ipc IN OUT
//!
//! conformance/run.py uses it as the second judge, for the files pyarrow refuses: pyarrow reads
//! OUT, which holds only Arrow, and prints it as it prints its own readings. Exit status 0 when
//! OUT is written; 2, with the crate's error on stderr, when the crate refuses IN; 64 for a bad
//! command line.
use std::fs::File;
use std::process::ExitCode;

use arrow_array::RecordBatchReader;
use arrow_ipc::writer::FileWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

fn convert(input: &str, output: &str) -> Result<(), Box<dyn std::error::Error>> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(input)?)?.build()?;
    let mut writer = FileWriter::try_new(File::create(output)?, &reader.schema())?;
    for batch in reader {
        writer.write(&batch?)?;
    }
    writer.finish()?;
    Ok(())
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().collect();
    let [_, input, output] = args.as_slice() else {
        eprintln!("usage: pq2ipc IN OUT");
        return ExitCode::from(64);
    };
    match convert(input, output) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e}");
            ExitCode::from(2)
        }
    }
}
