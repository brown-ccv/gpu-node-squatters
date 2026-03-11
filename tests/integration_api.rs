use std::fs;
use std::path::Path;

use anyhow::Result;
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use flate2::{write::GzEncoder, Compression};
use gpu_node_squatters::{run, RunConfig, SquatMode};
use tempfile::tempdir;

fn encode_js1(json: &str) -> String {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    std::io::Write::write_all(&mut encoder, json.as_bytes()).expect("write json");
    let gz = encoder.finish().expect("finish gzip");
    format!("JS1:{}", STANDARD.encode(gz))
}

fn write_fixture_csv(path: &Path) {
    let squat_json = r#"{"nodes":{"gpu01":{"gpu_utilization":{"0":1.0},"gpu_total_memory":{"0":100.0},"gpu_used_memory":{"0":5.0}}}}"#;
    let non_squat_json = r#"{"nodes":{"gpu02":{"gpu_utilization":{"0":40.0},"gpu_total_memory":{"0":100.0},"gpu_used_memory":{"0":80.0}}}}"#;
    let low_util_high_mem_json = r#"{"nodes":{"gpu03":{"gpu_utilization":{"0":1.0},"gpu_total_memory":{"0":100.0},"gpu_used_memory":{"0":50.0}}}}"#;

    let content = format!(
        "user,job_name,qos_name,partition,gpus_req,sec_runtime,admin_comment\n\
alice,squat-a,pri-gpu+,gpu,1,600,{}\n\
bob,active-b,pri-gpu+,gpu,1,600,{}\n\
carol,decode-fail,pri-gpu+,gpu,1,600,JS1:Short\n\
dana,squat-c,scavenger,gpu,1,600,{}\n",
        encode_js1(squat_json),
        encode_js1(non_squat_json),
        encode_js1(low_util_high_mem_json)
    );

    fs::write(path, content).expect("write fixture csv");
}

#[test]
fn run_api_generates_expected_counts_and_files() -> Result<()> {
    let dir = tempdir()?;
    let input = dir.path().join("jobs.csv");
    let output_jobs = dir.path().join("jobs_out.csv");
    let output_users = dir.path().join("users_out.csv");
    let output_failed = dir.path().join("failed_out.csv");
    write_fixture_csv(&input);

    let summary = run(RunConfig {
        input,
        output_jobs: output_jobs.clone(),
        output_users: output_users.clone(),
        output_decode_failed: Some(output_failed.clone()),
        min_runtime_sec: 300,
        util_threshold: 5.0,
        mem_threshold: 10.0,
        squat_mode: SquatMode::UtilAndMem,
        qos: vec![],
        partition: vec![],
    })?;

    assert_eq!(summary.total_candidates, 4);
    assert_eq!(summary.decoded_successfully, 3);
    assert_eq!(summary.decode_failed, 1);
    assert_eq!(summary.flagged_jobs, 1);
    assert_eq!(summary.flagged_users, 1);

    let jobs_content = fs::read_to_string(output_jobs)?;
    assert!(jobs_content.contains("alice"));
    assert!(!jobs_content.contains("bob"));
    assert!(!jobs_content.contains("dana"));

    let failed_content = fs::read_to_string(output_failed)?;
    assert!(failed_content.contains("carol"));

    Ok(())
}

#[test]
fn run_api_respects_filters_and_mode() -> Result<()> {
    let dir = tempdir()?;
    let input = dir.path().join("jobs.csv");
    let output_jobs = dir.path().join("jobs_out.csv");
    let output_users = dir.path().join("users_out.csv");
    write_fixture_csv(&input);

    let summary = run(RunConfig {
        input,
        output_jobs: output_jobs.clone(),
        output_users: output_users.clone(),
        output_decode_failed: None,
        min_runtime_sec: 300,
        util_threshold: 5.0,
        mem_threshold: 10.0,
        squat_mode: SquatMode::UtilOnly,
        qos: vec!["scavenger".to_string()],
        partition: vec!["gpu".to_string()],
    })?;

    assert_eq!(summary.total_candidates, 1);
    assert_eq!(summary.decoded_successfully, 1);
    assert_eq!(summary.flagged_jobs, 1);

    let jobs_content = fs::read_to_string(output_jobs)?;
    assert!(jobs_content.contains("dana"));
    assert!(!jobs_content.contains("alice"));
    Ok(())
}
