use thiserror::Error;

use personal_agent_common::AppError;

#[derive(Debug, Error)]
pub enum DbError {
    #[error("数据库写入器已关闭")]
    WriterClosed,
    #[error("记录不存在")]
    NotFound,
    #[error("{0}")]
    Conflict(String),
    #[error("{0}")]
    Invalid(String),
    #[error("数据库错误：{0}")]
    Sqlx(sqlx::Error),
    #[error("数据库迁移失败：{0}")]
    Migrate(String),
    #[error("数据库文件错误：{0}")]
    Io(String),
}

impl From<sqlx::Error> for DbError {
    fn from(err: sqlx::Error) -> Self {
        if let sqlx::Error::Database(db) = &err {
            let message = db.message().to_string();
            let lower = message.to_ascii_lowercase();
            if lower.contains("unique")
                || lower.contains("foreign key")
                || lower.contains("check constraint")
                || lower.contains("immutable")
                || lower.contains("append-only")
            {
                return DbError::Conflict(message);
            }
        }
        DbError::Sqlx(err)
    }
}

impl From<DbError> for AppError {
    fn from(err: DbError) -> Self {
        match err {
            DbError::NotFound => AppError::NotFound {
                resource: "记录",
                id: String::new(),
            },
            DbError::Conflict(message) => AppError::Conflict { message },
            DbError::Invalid(message) => AppError::Validation { message },
            other => AppError::Storage {
                message: other.to_string(),
            },
        }
    }
}
