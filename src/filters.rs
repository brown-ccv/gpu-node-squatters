use polars::lazy::dsl::col;
use polars::prelude::*;

// Slurm QoS and partition names are case-sensitive identifiers,
// so matching must also be case-sensitive
pub fn apply_optional_string_filter(
    lf: LazyFrame,
    column_name: &str,
    values: &[String],
) -> LazyFrame {
    if values.is_empty() {
        return lf;
    }

    let vals: Vec<&str> = values.iter().map(|v| v.as_str()).collect();
    let series = Series::new("filter_vals".into(), &vals);
    lf.filter(col(column_name).is_in(lit(series)))
}

#[cfg(test)]
mod tests {
    use anyhow::Result;
    use polars::df;
    use polars::prelude::*;

    use super::*;

    #[test]
    fn string_filter_is_case_sensitive() -> Result<()> {
        let df = df!(
            "qos_name" => ["pri-gpu+", "Pri-gpu+", "other"],
            "value" => [1, 2, 3]
        )?;
        let out = apply_optional_string_filter(df.lazy(), "qos_name", &["pri-gpu+".to_string()])
            .collect()?;
        assert_eq!(out.height(), 1);
        let val = out.column("value")?.i32()?.get(0).expect("value at row 0");
        assert_eq!(val, 1);
        Ok(())
    }
}
