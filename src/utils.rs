use polars::prelude::*;
use std::fs::File;

pub fn scan_csv(path: &str) -> Result<LazyFrame, PolarsError> {
    LazyCsvReader::new(path.into()).finish()
}

pub fn write_csv(file: &mut File, df: &mut DataFrame) -> Result<(), PolarsError> {
    CsvWriter::new(file).finish(df)?;
    Ok(())
}
