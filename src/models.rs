#[derive(Debug, Clone)]
pub struct CandidateRow {
    pub user: String,
    pub job_name: String,
    pub qos_name: String,
    pub partition: String,
    pub gpus_req: i64,
    pub runtime_sec: i64,
    pub admin_comment: String,
}

#[derive(Debug, Clone)]
pub struct DecodedRow {
    pub user: String,
    pub job_name: String,
    pub qos_name: String,
    pub partition: String,
    pub gpus_req: i64,
    pub runtime_sec: i64,
    pub mean_gpu_util: f64,
    pub max_gpu_util: f64,
    pub gpu_mem_used_ratio: f64,
    // &'static str avoids per-row String allocation; status strings are
    // compile-time constants from DecodeOutcome::status_str()
    pub decode_status: &'static str,
}

#[derive(Debug, Clone)]
pub struct DecodeFailedRow {
    pub user: String,
    pub job_name: String,
    pub qos_name: String,
    pub partition: String,
    pub gpus_req: i64,
    pub runtime_sec: i64,
    pub decode_status: &'static str,
}

#[derive(Debug, Clone)]
pub struct ExtractedMetrics {
    pub mean_gpu_util: f64,
    pub max_gpu_util: f64,
    pub gpu_mem_used_ratio: f64,
}

#[derive(Debug, Clone)]
pub struct RunSummary {
    pub total_candidates: usize,
    pub decoded_successfully: usize,
    pub decode_failed: usize,
    pub flagged_jobs: usize,
    pub flagged_users: usize,
}
