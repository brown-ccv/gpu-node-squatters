use anyhow::{Context, Result};
use polars::lazy::dsl::{col, len, lit};
use polars::prelude::*;
use rayon::prelude::*;

use crate::config::{RunConfig, SquatMode};
use crate::decode::{decode_admin_comment, DecodeOutcome};
use crate::filters::apply_optional_string_filter;
use crate::models::{CandidateRow, DecodeFailedRow, DecodedRow, RunSummary};
use crate::output::write_csv;

enum DecodeResult {
    Decoded(DecodedRow),
    DecodeFailed(DecodeFailedRow),
}

pub fn run(config: RunConfig) -> Result<RunSummary> {
    let candidate_df = candidate_lazyframe(&config)?
        .collect()
        .context("failed to collect candidate rows")?;
    let rows = dataframe_to_candidate_rows(&candidate_df)?;
    let total_candidates = rows.len();

    // Decoding is CPU-bound (base64 + gzip + JSON parse), so parallel
    // iteration via Rayon gives near-linear speedup on multi-core machines
    let decode_results: Vec<DecodeResult> = rows
        .into_par_iter()
        .map(|row| {
            let outcome = decode_admin_comment(&row.admin_comment);
            let status = outcome.status_str();
            match outcome {
                DecodeOutcome::Decoded(metrics) => DecodeResult::Decoded(DecodedRow {
                    user: row.user,
                    job_name: row.job_name,
                    qos_name: row.qos_name,
                    partition: row.partition,
                    gpus_req: row.gpus_req,
                    runtime_sec: row.runtime_sec,
                    mean_gpu_util: metrics.mean_gpu_util,
                    max_gpu_util: metrics.max_gpu_util,
                    gpu_mem_used_ratio: metrics.gpu_mem_used_ratio,
                    decode_status: status,
                }),
                _ => DecodeResult::DecodeFailed(DecodeFailedRow {
                    user: row.user,
                    job_name: row.job_name,
                    qos_name: row.qos_name,
                    partition: row.partition,
                    gpus_req: row.gpus_req,
                    runtime_sec: row.runtime_sec,
                    decode_status: status,
                }),
            }
        })
        .collect();

    let mut decoded_rows = Vec::new();
    let mut decode_failed_rows = Vec::new();
    for result in decode_results {
        match result {
            DecodeResult::Decoded(row) => decoded_rows.push(row),
            DecodeResult::DecodeFailed(row) => decode_failed_rows.push(row),
        }
    }

    let mut flagged_df = build_flagged_jobs_df(&decoded_rows, &config)?;
    let flagged_jobs = flagged_df.height();

    write_csv(&config.output_jobs, &mut flagged_df)?;

    let mut users_df = build_users_df(flagged_df)?;
    let flagged_users = users_df.height();

    write_csv(&config.output_users, &mut users_df)?;

    if let Some(path) = &config.output_decode_failed {
        let mut decode_failed_df = decode_failed_rows_to_df(&decode_failed_rows)?;
        write_csv(path, &mut decode_failed_df)?;
    }

    Ok(RunSummary {
        total_candidates,
        decoded_successfully: decoded_rows.len(),
        decode_failed: decode_failed_rows.len(),
        flagged_jobs,
        flagged_users,
    })
}

// Lazy evaluation pushes filters down to the CSV scan phase, avoiding
// materializing the full file in memory before filtering
fn candidate_lazyframe(config: &RunConfig) -> Result<LazyFrame> {
    let mut lf = LazyCsvReader::new(config.input.clone())
        .with_has_header(true)
        .finish()
        .context("failed to initialize lazy CSV scan")?
        .select([
            col("user"),
            col("job_name"),
            col("qos_name"),
            col("partition"),
            col("gpus_req").cast(DataType::Int64),
            // CSV column is "sec_runtime"; renamed to "runtime_sec" in output for clarity
            col("sec_runtime").cast(DataType::Int64),
            col("admin_comment"),
        ])
        .filter(col("gpus_req").gt(lit(0)))
        .filter(col("sec_runtime").gt_eq(lit(config.min_runtime_sec)))
        .filter(col("admin_comment").is_not_null())
        .filter(col("admin_comment").neq(lit("")));

    lf = apply_optional_string_filter(lf, "qos_name", &config.qos);
    lf = apply_optional_string_filter(lf, "partition", &config.partition);
    Ok(lf)
}

fn build_flagged_jobs_df(rows: &[DecodedRow], config: &RunConfig) -> Result<DataFrame> {
    let decoded_df = decoded_rows_to_df(rows)?;

    let is_squatting_expr = match config.squat_mode {
        SquatMode::UtilOnly => col("mean_gpu_util").lt(lit(config.util_threshold)),
        SquatMode::UtilAndMem => col("mean_gpu_util")
            .lt(lit(config.util_threshold))
            // Convert user-facing percentage (e.g. 10.0%) to the 0–1 ratio
            // stored in decoded metrics
            .and(col("gpu_mem_used_ratio").lt(lit(config.mem_threshold / 100.0))),
    };

    let squat_reason = match config.squat_mode {
        SquatMode::UtilOnly => "low_mean_gpu_util",
        SquatMode::UtilAndMem => "low_mean_gpu_util_and_low_mem_ratio",
    };

    decoded_df
        .lazy()
        .filter(is_squatting_expr)
        .with_columns([lit(squat_reason).alias("squat_reason")])
        .select([
            col("user"),
            col("job_name"),
            col("qos_name"),
            col("partition"),
            col("gpus_req"),
            col("runtime_sec"),
            col("mean_gpu_util"),
            col("max_gpu_util"),
            col("gpu_mem_used_ratio"),
            col("decode_status"),
            col("squat_reason"),
        ])
        .collect()
        .context("failed to build flagged jobs output")
}

fn build_users_df(flagged_df: DataFrame) -> Result<DataFrame> {
    // gpu_hours = (runtime_sec / 3600) * gpus_req — captures both duration and
    // GPU count, making it the most meaningful measure of wasted resources
    flagged_df
        .lazy()
        .with_columns([(col("runtime_sec").cast(DataType::Float64) / lit(3600.0)
            * col("gpus_req").cast(DataType::Float64))
        .alias("gpu_hours")])
        .group_by([col("user")])
        .agg([
            len().alias("flagged_jobs"),
            col("gpu_hours").sum().alias("total_gpu_hours_flagged"),
            col("mean_gpu_util").mean().alias("avg_mean_gpu_util"),
            col("gpu_mem_used_ratio")
                .mean()
                .alias("avg_gpu_mem_used_ratio"),
        ])
        .sort(
            ["total_gpu_hours_flagged"],
            SortMultipleOptions::new().with_order_descending(true),
        )
        .collect()
        .context("failed to build flagged users output")
}

fn dataframe_to_candidate_rows(df: &DataFrame) -> Result<Vec<CandidateRow>> {
    let users = df
        .column("user")
        .context("missing user column")?
        .str()
        .context("user column is not string")?;
    let job_names = df
        .column("job_name")
        .context("missing job_name column")?
        .str()
        .context("job_name column is not string")?;
    let qos_names = df
        .column("qos_name")
        .context("missing qos_name column")?
        .str()
        .context("qos_name column is not string")?;
    let partitions = df
        .column("partition")
        .context("missing partition column")?
        .str()
        .context("partition column is not string")?;
    let gpus_req = df
        .column("gpus_req")
        .context("missing gpus_req column")?
        .i64()
        .context("gpus_req column is not i64")?;
    let sec_runtime = df
        .column("sec_runtime")
        .context("missing sec_runtime column")?
        .i64()
        .context("sec_runtime column is not i64")?;
    let admin_comment = df
        .column("admin_comment")
        .context("missing admin_comment column")?
        .str()
        .context("admin_comment column is not string")?;

    // Polars filters don't guarantee non-null in all edge cases (e.g.
    // type coercion failures), so we defensively skip rows with null values
    let mut rows = Vec::with_capacity(df.height());
    let mut skipped = 0_usize;
    for idx in 0..df.height() {
        let Some(user) = users.get(idx) else {
            skipped += 1;
            continue;
        };
        let Some(job_name) = job_names.get(idx) else {
            skipped += 1;
            continue;
        };
        let Some(qos_name) = qos_names.get(idx) else {
            skipped += 1;
            continue;
        };
        let Some(partition) = partitions.get(idx) else {
            skipped += 1;
            continue;
        };
        let Some(gpus_req) = gpus_req.get(idx) else {
            skipped += 1;
            continue;
        };
        let Some(sec_runtime) = sec_runtime.get(idx) else {
            skipped += 1;
            continue;
        };
        let Some(admin_comment) = admin_comment.get(idx) else {
            skipped += 1;
            continue;
        };

        rows.push(CandidateRow {
            user: user.to_string(),
            job_name: job_name.to_string(),
            qos_name: qos_name.to_string(),
            partition: partition.to_string(),
            gpus_req,
            runtime_sec: sec_runtime,
            admin_comment: admin_comment.to_string(),
        });
    }
    if skipped > 0 {
        eprintln!("warning: skipped {skipped} candidate rows with null values");
    }
    Ok(rows)
}

fn decoded_rows_to_df(rows: &[DecodedRow]) -> Result<DataFrame> {
    let users: Vec<&str> = rows.iter().map(|r| r.user.as_str()).collect();
    let jobs: Vec<&str> = rows.iter().map(|r| r.job_name.as_str()).collect();
    let qos_names: Vec<&str> = rows.iter().map(|r| r.qos_name.as_str()).collect();
    let partitions: Vec<&str> = rows.iter().map(|r| r.partition.as_str()).collect();
    let gpus_req: Vec<i64> = rows.iter().map(|r| r.gpus_req).collect();
    let runtime_sec: Vec<i64> = rows.iter().map(|r| r.runtime_sec).collect();
    let mean_gpu_util: Vec<f64> = rows.iter().map(|r| r.mean_gpu_util).collect();
    let max_gpu_util: Vec<f64> = rows.iter().map(|r| r.max_gpu_util).collect();
    let gpu_mem_used_ratio: Vec<f64> = rows.iter().map(|r| r.gpu_mem_used_ratio).collect();
    let decode_status: Vec<&str> = rows.iter().map(|r| r.decode_status).collect();

    DataFrame::new(vec![
        Series::new("user".into(), users).into(),
        Series::new("job_name".into(), jobs).into(),
        Series::new("qos_name".into(), qos_names).into(),
        Series::new("partition".into(), partitions).into(),
        Series::new("gpus_req".into(), gpus_req).into(),
        Series::new("runtime_sec".into(), runtime_sec).into(),
        Series::new("mean_gpu_util".into(), mean_gpu_util).into(),
        Series::new("max_gpu_util".into(), max_gpu_util).into(),
        Series::new("gpu_mem_used_ratio".into(), gpu_mem_used_ratio).into(),
        Series::new("decode_status".into(), decode_status).into(),
    ])
    .context("failed to create decoded dataframe")
}

fn decode_failed_rows_to_df(rows: &[DecodeFailedRow]) -> Result<DataFrame> {
    let users: Vec<&str> = rows.iter().map(|r| r.user.as_str()).collect();
    let jobs: Vec<&str> = rows.iter().map(|r| r.job_name.as_str()).collect();
    let qos_names: Vec<&str> = rows.iter().map(|r| r.qos_name.as_str()).collect();
    let partitions: Vec<&str> = rows.iter().map(|r| r.partition.as_str()).collect();
    let gpus_req: Vec<i64> = rows.iter().map(|r| r.gpus_req).collect();
    let runtime_sec: Vec<i64> = rows.iter().map(|r| r.runtime_sec).collect();
    let decode_status: Vec<&str> = rows.iter().map(|r| r.decode_status).collect();

    DataFrame::new(vec![
        Series::new("user".into(), users).into(),
        Series::new("job_name".into(), jobs).into(),
        Series::new("qos_name".into(), qos_names).into(),
        Series::new("partition".into(), partitions).into(),
        Series::new("gpus_req".into(), gpus_req).into(),
        Series::new("runtime_sec".into(), runtime_sec).into(),
        Series::new("decode_status".into(), decode_status).into(),
    ])
    .context("failed to create decode failed dataframe")
}

#[cfg(test)]
mod tests {
    #[test]
    fn util_only_classification_logic() {
        let util_threshold = 5.0;
        let mean_gpu_util = 4.99;
        let is_squatting = mean_gpu_util < util_threshold;
        assert!(is_squatting);
    }

    #[test]
    fn util_and_mem_classification_logic() {
        let util_threshold = 5.0;
        let mem_threshold = 10.0;
        let mean_gpu_util = 1.0;
        let gpu_mem_used_ratio = 0.09;
        let is_squatting =
            mean_gpu_util < util_threshold && gpu_mem_used_ratio < (mem_threshold / 100.0);
        assert!(is_squatting);
    }
}
