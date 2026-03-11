use std::path::PathBuf;

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum SquatMode {
    UtilOnly,
    UtilAndMem,
}

#[derive(Debug, Clone)]
pub struct RunConfig {
    pub input: PathBuf,
    pub output_jobs: PathBuf,
    pub output_users: PathBuf,
    pub output_decode_failed: Option<PathBuf>,
    pub min_runtime_sec: i64,
    pub util_threshold: f64,
    pub mem_threshold: f64,
    pub squat_mode: SquatMode,
    pub qos: Vec<String>,
    pub partition: Vec<String>,
}
