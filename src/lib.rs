pub mod config;
pub mod decode;
pub mod filters;
pub mod models;
pub mod output;
pub mod pipeline;

pub use config::{RunConfig, SquatMode};
pub use decode::DecodeOutcome;
pub use models::RunSummary;
pub use pipeline::run;
