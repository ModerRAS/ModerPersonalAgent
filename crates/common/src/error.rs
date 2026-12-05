use thiserror::Error;

/// 跨模块错误。HTTP 层按 `code()` 映射状态码，不靠解析错误字符串。
#[derive(Debug, Error)]
pub enum AppError {
    #[error("{message}")]
    Validation { message: String },

    #[error("{resource}不存在：{id}")]
    NotFound { resource: &'static str, id: String },

    #[error("{message}")]
    Conflict { message: String },

    #[error("{message}")]
    Unauthenticated { message: String },

    #[error("{message}")]
    Permission { message: String },

    #[error("{message}")]
    Budget { message: String },

    #[error("{message}")]
    Overloaded { message: String },

    #[error("{message}")]
    Provider {
        message: String,
        unknown_side_effect: bool,
    },

    #[error("{message}")]
    Storage { message: String },

    #[error("{message}")]
    Internal { message: String },
}

impl AppError {
    pub fn code(&self) -> &'static str {
        match self {
            AppError::Validation { .. } => "VALIDATION_ERROR",
            AppError::NotFound { .. } => "NOT_FOUND",
            AppError::Conflict { .. } => "CONFLICT",
            AppError::Unauthenticated { .. } => "UNAUTHENTICATED",
            AppError::Permission { .. } => "PERMISSION_ERROR",
            AppError::Budget { .. } => "BUDGET_EXCEEDED",
            AppError::Overloaded { .. } => "OVERLOADED",
            AppError::Provider {
                unknown_side_effect: true,
                ..
            } => "UNKNOWN_SIDE_EFFECT",
            AppError::Provider { .. } => "PROVIDER_ERROR",
            AppError::Storage { .. } => "STORAGE_ERROR",
            AppError::Internal { .. } => "INTERNAL_ERROR",
        }
    }
}
