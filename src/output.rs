use std::fs::{self, File};
use std::path::Path;

use anyhow::{Context, Result};
use polars::prelude::{CsvWriter, DataFrame, SerWriter};

pub fn write_csv(path: &Path, df: &mut DataFrame) -> Result<()> {
    // Auto-create parent directories so users can specify nested output
    // paths without manual setup
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create directory {}", parent.display()))?;
    }
    CsvWriter::new(
        File::create(path)
            .with_context(|| format!("failed to create output {}", path.display()))?,
    )
    .include_header(true)
    .finish(df)
    .with_context(|| format!("failed to write output {}", path.display()))?;
    Ok(())
}
