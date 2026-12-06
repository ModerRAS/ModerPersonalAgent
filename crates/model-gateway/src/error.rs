use thiserror::Error;

#[derive(Debug, Error)]
pub enum ModelError {
    /// 请求可能已经到达供应商，但没有拿到可确认的响应。不能当成普通失败重试。
    #[error("{message}")]
    ResponseLost { message: String },
    #[error("{message}")]
    Unavailable { retryable: bool, message: String },
    #[error("{message}")]
    BadRequest { message: String },
    #[error("{message}")]
    Internal { message: String },
}

impl ModelError {
    pub fn unknown_side_effect(&self) -> bool {
        matches!(self, ModelError::ResponseLost { .. })
    }
}

pub(crate) fn classify_status(status: reqwest::StatusCode, body: String) -> ModelError {
    let message = format!("模型供应商返回 HTTP {status}");
    let _ = body;
    if status.as_u16() == 429 || status.as_u16() == 503 {
        ModelError::Unavailable {
            retryable: true,
            message,
        }
    } else if status.is_client_error() {
        ModelError::BadRequest { message }
    } else {
        ModelError::Unavailable {
            retryable: false,
            message,
        }
    }
}

pub(crate) fn classify_transport(err: &reqwest::Error) -> ModelError {
    if err.is_timeout() {
        ModelError::ResponseLost {
            message: "模型请求超时，无法确认供应商是否已经处理".into(),
        }
    } else if err.is_connect() {
        ModelError::Unavailable {
            retryable: true,
            message: "无法连接模型服务".into(),
        }
    } else {
        ModelError::Unavailable {
            retryable: false,
            message: "模型请求失败".into(),
        }
    }
}
