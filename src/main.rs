use std::path::PathBuf;

use anyhow::{bail, Result};
use clap::{Parser, ValueEnum};
use gpu_node_squatters::{run, RunConfig, SquatMode};

#[derive(Debug, Parser)]
#[command(name = "gpu-node-squatters")]
#[command(about = "Detect users squatting on GPUs in Slurm accounting exports")]
struct Cli {
    #[arg(long, default_value = "input/oscar_all_jobs.csv")]
    input: PathBuf,

    #[arg(long, default_value = "output/gpu_squat_jobs.csv")]
    output_jobs: PathBuf,

    #[arg(long, default_value = "output/gpu_squat_users.csv")]
    output_users: PathBuf,

    #[arg(long)]
    output_decode_failed: Option<PathBuf>,

    #[arg(long, default_value_t = 300)]
    min_runtime_sec: i64,

    #[arg(long, default_value_t = 5.0)]
    util_threshold: f64,

    #[arg(long, default_value_t = 10.0)]
    mem_threshold: f64,

    #[arg(long, value_enum, default_value_t = CliSquatMode::UtilAndMem)]
    squat_mode: CliSquatMode,

    #[arg(long)]
    qos: Vec<String>,

    #[arg(long)]
    partition: Vec<String>,
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, ValueEnum)]
enum CliSquatMode {
    UtilOnly,
    UtilAndMem,
}

impl From<CliSquatMode> for SquatMode {
    fn from(value: CliSquatMode) -> Self {
        match value {
            CliSquatMode::UtilOnly => SquatMode::UtilOnly,
            CliSquatMode::UtilAndMem => SquatMode::UtilAndMem,
        }
    }
}

fn main() -> Result<()> {
    let cli = Cli::parse();

    // Validate before constructing RunConfig to fail fast with a clear error
    // rather than producing silently wrong results downstream
    if !(0.0..=100.0).contains(&cli.util_threshold) {
        bail!("--util-threshold must be between 0 and 100");
    }
    if !(0.0..=100.0).contains(&cli.mem_threshold) {
        bail!("--mem-threshold must be between 0 and 100");
    }

    let config = RunConfig {
        input: cli.input,
        output_jobs: cli.output_jobs,
        output_users: cli.output_users,
        output_decode_failed: cli.output_decode_failed,
        min_runtime_sec: cli.min_runtime_sec,
        util_threshold: cli.util_threshold,
        mem_threshold: cli.mem_threshold,
        squat_mode: cli.squat_mode.into(),
        qos: cli.qos,
        partition: cli.partition,
    };

    let summary = run(config)?;

    println!("Candidates: {}", summary.total_candidates);
    println!("Decoded successfully: {}", summary.decoded_successfully);
    println!("Decode failed/excluded: {}", summary.decode_failed);
    println!("Flagged jobs: {}", summary.flagged_jobs);
    println!("Flagged users: {}", summary.flagged_users);

    Ok(())
}
