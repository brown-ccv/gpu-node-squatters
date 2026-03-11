use std::io::Read;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use flate2::read::GzDecoder;
use serde_json::Value;

use crate::models::ExtractedMetrics;

#[derive(Debug, Clone)]
pub enum DecodeOutcome {
    Decoded(ExtractedMetrics),
    MissingPrefix,
    EmptyPayload,
    ShortValue,
    NoneValue,
    Base64Error,
    GzipError,
    JsonError,
    MissingNodes,
    MissingGpuUtil,
}

impl DecodeOutcome {
    pub fn status_str(&self) -> &'static str {
        match self {
            DecodeOutcome::Decoded(_) => "decoded",
            DecodeOutcome::MissingPrefix => "missing_prefix",
            DecodeOutcome::EmptyPayload => "empty_payload",
            DecodeOutcome::ShortValue => "short_value",
            DecodeOutcome::NoneValue => "none_value",
            DecodeOutcome::Base64Error => "base64_error",
            DecodeOutcome::GzipError => "gzip_error",
            DecodeOutcome::JsonError => "json_error",
            DecodeOutcome::MissingNodes => "missing_nodes",
            DecodeOutcome::MissingGpuUtil => "missing_gpu_util",
        }
    }
}

pub fn decode_admin_comment(admin_comment: &str) -> DecodeOutcome {
    // The Slurm jobstats plugin encodes stats as "JS1:<base64(gzip(json))>"
    let Some(payload) = admin_comment.strip_prefix("JS1:") else {
        return DecodeOutcome::MissingPrefix;
    };

    if payload.is_empty() {
        return DecodeOutcome::EmptyPayload;
    }
    // Slurm sentinel values: "Short" means the job ran too briefly to collect
    // stats, "None" means the jobstats plugin had no data for this job
    if payload == "Short" {
        return DecodeOutcome::ShortValue;
    }
    if payload == "None" {
        return DecodeOutcome::NoneValue;
    }

    let Ok(bytes) = STANDARD.decode(payload) else {
        return DecodeOutcome::Base64Error;
    };
    let mut decoder = GzDecoder::new(bytes.as_slice());
    let mut decoded = String::new();
    if decoder.read_to_string(&mut decoded).is_err() {
        return DecodeOutcome::GzipError;
    }

    let Ok(json) = serde_json::from_str::<Value>(&decoded) else {
        return DecodeOutcome::JsonError;
    };

    extract_metrics_from_json(&json)
}

pub fn extract_metrics_from_json(json: &Value) -> DecodeOutcome {
    let Some(nodes) = json.get("nodes").and_then(Value::as_object) else {
        return DecodeOutcome::MissingNodes;
    };

    let mut util_values = Vec::new();
    let mut total_gpu_mem_used = 0.0_f64;
    let mut total_gpu_mem_total = 0.0_f64;

    // Multi-node GPU jobs store per-node metrics; aggregate across all nodes
    for node_data in nodes.values() {
        let Some(node_obj) = node_data.as_object() else {
            continue;
        };

        if let Some(gpu_utilization) = node_obj.get("gpu_utilization").and_then(Value::as_object) {
            for util in gpu_utilization.values() {
                if let Some(value) = util.as_f64() {
                    util_values.push(value);
                }
            }
        }

        let used_map = node_obj.get("gpu_used_memory").and_then(Value::as_object);
        let total_map = node_obj.get("gpu_total_memory").and_then(Value::as_object);

        if let (Some(used_map), Some(total_map)) = (used_map, total_map) {
            for (gpu_id, used_value) in used_map {
                if let Some(used) = used_value.as_f64() {
                    if let Some(total) = total_map.get(gpu_id).and_then(Value::as_f64) {
                        total_gpu_mem_used += used;
                        total_gpu_mem_total += total;
                    }
                }
            }
        }
    }

    if util_values.is_empty() {
        return DecodeOutcome::MissingGpuUtil;
    }

    let util_sum: f64 = util_values.iter().sum();
    let mean_gpu_util = util_sum / util_values.len() as f64;
    // NEG_INFINITY seed ensures correctness for any non-empty input;
    // .max(0.0) clamps against bad data that shouldn't be negative
    let max_gpu_util = util_values
        .into_iter()
        .fold(f64::NEG_INFINITY, f64::max)
        .max(0.0);
    let gpu_mem_used_ratio = if total_gpu_mem_total > 0.0 {
        total_gpu_mem_used / total_gpu_mem_total
    } else {
        // Zero is a safe fallback: if total memory is unreported, assume no
        // memory was used so the job can still be evaluated on utilization alone
        0.0
    };

    DecodeOutcome::Decoded(ExtractedMetrics {
        mean_gpu_util,
        max_gpu_util,
        gpu_mem_used_ratio,
    })
}

#[cfg(test)]
mod tests {
    use flate2::{write::GzEncoder, Compression};

    use super::*;

    fn make_payload(json: &str) -> String {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        std::io::Write::write_all(&mut encoder, json.as_bytes()).expect("write json into gzip");
        let gz = encoder.finish().expect("finish gzip");
        format!("JS1:{}", STANDARD.encode(gz))
    }

    #[test]
    fn decode_valid_payload_returns_metrics() {
        let payload = make_payload(
            r#"{"nodes":{"gpu01":{"gpu_utilization":{"0":10.0,"1":20.0},"gpu_total_memory":{"0":100.0,"1":100.0},"gpu_used_memory":{"0":25.0,"1":50.0}}}}"#,
        );
        let outcome = decode_admin_comment(&payload);
        match outcome {
            DecodeOutcome::Decoded(metrics) => {
                assert!((metrics.mean_gpu_util - 15.0).abs() < 1e-9);
                assert!((metrics.max_gpu_util - 20.0).abs() < 1e-9);
                assert!((metrics.gpu_mem_used_ratio - 0.375).abs() < 1e-9);
            }
            other => panic!("unexpected outcome: {other:?}"),
        }
    }

    #[test]
    fn decode_handles_short_and_none_values() {
        assert!(matches!(
            decode_admin_comment("JS1:Short"),
            DecodeOutcome::ShortValue
        ));
        assert!(matches!(
            decode_admin_comment("JS1:None"),
            DecodeOutcome::NoneValue
        ));
    }

    #[test]
    fn decode_reports_missing_prefix() {
        assert!(matches!(
            decode_admin_comment("abc"),
            DecodeOutcome::MissingPrefix
        ));
    }

    #[test]
    fn decode_reports_missing_gpu_util() {
        let payload = make_payload(r#"{"nodes":{"gpu01":{"gpu_total_memory":{"0":10.0}}}}"#);
        assert!(matches!(
            decode_admin_comment(&payload),
            DecodeOutcome::MissingGpuUtil
        ));
    }

    #[test]
    fn status_str_matches_variant() {
        assert_eq!(decode_admin_comment("abc").status_str(), "missing_prefix");
        assert_eq!(decode_admin_comment("JS1:Short").status_str(), "short_value");
        assert_eq!(decode_admin_comment("JS1:None").status_str(), "none_value");
    }
}
