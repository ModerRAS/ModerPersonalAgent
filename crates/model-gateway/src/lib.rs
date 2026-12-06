//! 模型调用的唯一出口。运行时不直接依赖具体供应商 SDK。

mod error;
mod mock;
mod openai;
mod parse;
mod types;

pub use error::ModelError;
pub use mock::MockProvider;
pub use openai::OpenAiCompatibleProvider;
pub use parse::push_sse;
pub use types::{
    ChatTurn, ModelOutput, ModelRequest, ModelResponse, ModelStream, StreamItem, TokenUsage,
    ToolCallRequest,
};

use async_trait::async_trait;

#[async_trait]
pub trait ModelProvider: Send + Sync {
    async fn complete(&self, request: ModelRequest) -> Result<ModelResponse, ModelError>;
    async fn stream(&self, request: ModelRequest) -> Result<ModelStream, ModelError>;
}
