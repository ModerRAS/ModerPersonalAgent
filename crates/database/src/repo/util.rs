use personal_agent_common::{AppError, Uuid};
use serde_json::Value;
use sqlx::sqlite::SqliteRow;
use sqlx::Row;

use crate::DbError;

pub(crate) fn parse_uuid(value: &str) -> Result<Uuid, DbError> {
    Uuid::parse_str(value).map_err(|err| DbError::Invalid(format!("无效的 UUID：{err}")))
}

pub(crate) fn opt_uuid(value: Option<String>) -> Result<Option<Uuid>, DbError> {
    match value {
        Some(value) => Ok(Some(parse_uuid(&value)?)),
        None => Ok(None),
    }
}

pub(crate) fn require_json(value: &str, field: &str) -> Result<(), AppError> {
    serde_json::from_str::<Value>(value)
        .map(|_| ())
        .map_err(|_| AppError::Validation {
            message: format!("{field} 不是有效的 JSON"),
        })
}

pub(crate) fn row_uuid(row: &SqliteRow, column: &str) -> Result<Uuid, DbError> {
    let value: String = row.try_get(column)?;
    parse_uuid(&value)
}

pub(crate) fn row_opt_uuid(row: &SqliteRow, column: &str) -> Result<Option<Uuid>, DbError> {
    let value: Option<String> = row.try_get(column)?;
    opt_uuid(value)
}

pub(crate) fn not_found(resource: &'static str, id: impl ToString) -> AppError {
    AppError::NotFound {
        resource,
        id: id.to_string(),
    }
}
