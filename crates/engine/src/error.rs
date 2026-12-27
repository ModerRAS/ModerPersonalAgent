use std::path::PathBuf;

/// Error type for the V2 control plane and its two durable stores.
#[derive(Debug, thiserror::Error)]
pub enum EngineError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    #[error("migration error: {0}")]
    Migration(#[from] sqlx::migrate::MigrateError),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("integrity error: {0}")]
    Integrity(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("invalid state transition: {0}")]
    InvalidTransition(String),
}

impl EngineError {
    pub fn integrity(path: impl Into<PathBuf>, detail: impl AsRef<str>) -> Self {
        Self::Integrity(format!("{}: {}", path.into().display(), detail.as_ref()))
    }
}
