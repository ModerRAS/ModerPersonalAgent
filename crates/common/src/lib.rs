//! 跨模块共享的标识、时间、错误和状态机。
//! 这里不放数据库或 HTTP 细节。

mod clock;
mod error;
mod graph;
mod hash;
mod secret;
mod status;
mod time;

pub use clock::{Clock, SystemClock};
pub use error::AppError;
pub use graph::has_cycle;
pub use hash::{hex_signatures_match, hmac_sha256_hex, sha256_hex};
pub use secret::is_env_var_name;
pub use status::{can_transition_agent, can_transition_run, AgentStatus, RunStatus, WaitReason};
pub use time::{now_ms, utc_day_start_ms, utc_month_start_ms};
pub use uuid::Uuid;

pub fn new_id() -> Uuid {
    Uuid::now_v7()
}

pub fn parse_id(value: &str) -> Result<Uuid, AppError> {
    Uuid::parse_str(value).map_err(|_| AppError::Validation {
        message: format!("无效的 ID：{value}"),
    })
}

/// 零或负数表示该限制未启用。正数表示上限，投影用量超过上限则拒绝。
pub fn limit_enabled(limit: i64) -> bool {
    limit > 0
}

pub fn exceeds_limit(projected: i64, limit: i64) -> bool {
    limit > 0 && projected > limit
}
