//! 把当前 Agent 或当前对话用户的记忆写下来。不读取其他 Agent 的私有记忆。

use personal_agent_common::AppError;
use personal_agent_database::repo::{
    get_run, get_thread, save_memory_for_viewer, MemoryViewer, NewMemory,
};
use serde_json::{json, Value};

use crate::tools::{ToolFailure, ToolRequest};
use crate::AgentRuntime;

impl AgentRuntime {
    pub(crate) async fn remember_from_tool(
        &self,
        request: ToolRequest,
        arguments: Value,
    ) -> Result<Value, ToolFailure> {
        let title = arguments
            .get("title")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let content = arguments
            .get("content")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let category = arguments
            .get("category")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .unwrap_or("note")
            .to_string();
        let scope = arguments
            .get("scope")
            .and_then(Value::as_str)
            .unwrap_or("agent");
        let run = get_run(&self.db, request.run_id)
            .await
            .map_err(tool_error)?;
        let thread = get_thread(&self.db, run.thread_id)
            .await
            .map_err(tool_error)?;
        let (owner_type, owner_id) = match scope {
            "agent" => ("agent".to_string(), request.agent_id.to_string()),
            "user" => {
                let Some(user_id) = thread.user_id.clone() else {
                    return Err(ToolFailure {
                        message: "当前对话没有用户，不能写入用户记忆".into(),
                        unknown: false,
                    });
                };
                ("user".to_string(), user_id)
            }
            _ => {
                return Err(ToolFailure {
                    message: "记忆范围只能是 agent 或 user".into(),
                    unknown: false,
                });
            }
        };
        let write = save_memory_for_viewer(
            &self.db,
            &MemoryViewer {
                agent_id: Some(request.agent_id),
                user_id: thread.user_id,
            },
            NewMemory {
                owner_type,
                owner_id,
                category,
                title,
                content,
                importance: 0,
                source_type: "tool".into(),
                source_ref: Some(request.run_id.to_string()),
                now_ms: self.clock.now_ms(),
            },
        )
        .await
        .map_err(tool_error)?;
        Ok(json!({
            "memory_id": write.memory.id.to_string(),
            "version": write.memory.version,
            "content_hash": write.memory.content_hash,
            "created": write.created,
        }))
    }
}

fn tool_error(err: AppError) -> ToolFailure {
    ToolFailure {
        message: err.to_string(),
        unknown: matches!(
            err,
            AppError::Provider {
                unknown_side_effect: true,
                ..
            }
        ),
    }
}
