//! 把一条指令交给另一个 Agent。目标只看到这条指令，调用方只拿回复文本。

use std::future::Future;
use std::pin::Pin;

use personal_agent_common::{AppError, RunStatus, Uuid};
use personal_agent_database::repo::{
    find_agent_message_by_idempotency, find_delegation_reply, get_agent, get_run,
    insert_agent_message, insert_thread, list_active_agents_by_name, update_agent_message,
    AgentMessageRecord, NewAgentMessage, NewThread, RunRecord,
};
use personal_agent_database::Database;
use serde::Serialize;
use serde_json::{json, Value};

use crate::tools::ToolFailure;
use crate::{AgentRuntime, HandleMessage};

#[derive(Debug, Clone)]
pub struct DelegationSpec {
    pub sender_agent_id: Uuid,
    pub sender_run_id: Option<Uuid>,
    pub agent_name: String,
    pub instruction: String,
    pub idempotency_key: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DelegationView {
    pub request: AgentMessageRecord,
    pub reply: Option<AgentMessageRecord>,
    pub receiver_run: Option<RunRecord>,
    pub target_name: String,
    pub replayed: bool,
}

impl AgentRuntime {
    pub async fn delegate(&self, spec: DelegationSpec) -> Result<DelegationView, AppError> {
        let instruction = spec.instruction.trim().to_string();
        if instruction.is_empty() {
            return Err(AppError::Validation {
                message: "委派指令不能为空".into(),
            });
        }
        if instruction.chars().count() > self.config.max_message_chars {
            return Err(AppError::Validation {
                message: "委派指令超过长度上限".into(),
            });
        }
        let idempotency_key = normalize_key(spec.idempotency_key)?;
        let sender = get_agent(&self.db, spec.sender_agent_id).await?;
        if sender.status.as_str() != "active" {
            return Err(AppError::Conflict {
                message: "发起方 Agent 未启用，不能委派".into(),
            });
        }
        if sender.agent_type == "temporary" || sender.is_temporary {
            return Err(AppError::Conflict {
                message: "临时 Agent 不能委派".into(),
            });
        }
        if !matches!(sender.agent_type.as_str(), "router" | "specialist") {
            return Err(AppError::Conflict {
                message: "当前 Agent 不能委派".into(),
            });
        }
        if let Some(run_id) = spec.sender_run_id {
            let run = get_run(&self.db, run_id).await?;
            if run.agent_id != sender.id {
                return Err(AppError::Conflict {
                    message: "委派执行不属于发起方 Agent".into(),
                });
            }
            if run.fork_type == "delegation" {
                return Err(AppError::Conflict {
                    message: "委派中的执行不能再委派".into(),
                });
            }
        }
        let agent_name = spec.agent_name.trim();
        if agent_name.is_empty() {
            return Err(AppError::Validation {
                message: "目标 Agent 名称不能为空".into(),
            });
        }
        if let Some(existing) = existing_delegation(&self.db, &idempotency_key, sender.id).await? {
            return self.delegation_view(existing, true).await;
        }
        let target = resolve_target(&self.db, agent_name, sender.id).await?;
        let now = self.clock.now_ms();
        let request = match insert_agent_message(
            &self.db,
            NewAgentMessage {
                sender_agent_id: sender.id,
                receiver_agent_id: target.id,
                sender_run_id: spec.sender_run_id,
                receiver_run_id: None,
                message_type: "delegation".into(),
                subject: "委派".into(),
                content: instruction.clone(),
                payload_json: json!({ "agent_name": target.name }).to_string(),
                correlation_id: None,
                reply_to_message_id: None,
                idempotency_key: idempotency_key.clone(),
                status: "pending".into(),
                now_ms: now,
            },
        )
        .await
        {
            Ok(message) => message,
            Err(AppError::Conflict { .. }) => {
                if let Some(existing) =
                    existing_delegation(&self.db, &idempotency_key, sender.id).await?
                {
                    return self.delegation_view(existing, true).await;
                }
                return Err(AppError::Conflict {
                    message: "相同的委派请求已经存在".into(),
                });
            }
            Err(err) => return Err(err),
        };
        let thread = insert_thread(
            &self.db,
            NewThread {
                owner_agent_id: target.id,
                user_id: None,
                title: format!("委派：{}", agent_name.chars().take(40).collect::<String>()),
                visibility: "private".into(),
                metadata_json: json!({
                    "purpose": "delegation",
                    "sender_agent_id": sender.id.to_string(),
                    "sender_run_id": spec.sender_run_id.map(|id| id.to_string()),
                })
                .to_string(),
                now_ms: now,
            },
        )
        .await?;
        let outcome = match self
            .handle_user_message(HandleMessage {
                thread_id: thread.id,
                content: instruction,
                on_delta: None,
                task_id: None,
                task_step_id: None,
            })
            .await
        {
            Ok(outcome) => outcome,
            Err(err) => {
                let _ = update_agent_message(&self.db, request.id, "failed", None, None).await;
                return Err(err);
            }
        };
        let status = if outcome.run.status == RunStatus::Succeeded {
            "delivered"
        } else if matches!(outcome.run.status, RunStatus::Failed | RunStatus::Cancelled) {
            "failed"
        } else {
            "pending"
        };
        let delivered_at = if status == "delivered" {
            Some(self.clock.now_ms())
        } else {
            None
        };
        let request = update_agent_message(
            &self.db,
            request.id,
            status,
            Some(outcome.run.id),
            delivered_at,
        )
        .await?;
        if outcome.run.status == RunStatus::Succeeded {
            if let Some(assistant) = outcome.assistant_message {
                insert_agent_message(
                    &self.db,
                    NewAgentMessage {
                        sender_agent_id: target.id,
                        receiver_agent_id: sender.id,
                        sender_run_id: Some(outcome.run.id),
                        receiver_run_id: spec.sender_run_id,
                        message_type: "reply".into(),
                        subject: "回复".into(),
                        content: assistant.content,
                        payload_json: "{}".into(),
                        correlation_id: Some(request.id),
                        reply_to_message_id: Some(request.id),
                        idempotency_key: None,
                        status: "delivered".into(),
                        now_ms: self.clock.now_ms(),
                    },
                )
                .await?;
            }
        }
        self.delegation_view(request, false).await
    }

    /// 返回装箱后的未来，避免工具回调和 Run 循环形成无法跨线程发送的递归类型。
    pub(crate) fn perform_tool_delegation(
        &self,
        request: crate::tools::ToolRequest,
        arguments: Value,
    ) -> Pin<Box<dyn Future<Output = Result<Value, ToolFailure>> + Send>> {
        let runtime = self.clone();
        Box::pin(async move { runtime.delegate_from_tool(request, arguments).await })
    }

    async fn delegate_from_tool(
        &self,
        request: crate::tools::ToolRequest,
        arguments: Value,
    ) -> Result<Value, ToolFailure> {
        let agent_name = arguments
            .get("agent_name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let instruction = arguments
            .get("instruction")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let idempotency_key = arguments
            .get("idempotency_key")
            .and_then(Value::as_str)
            .map(str::to_string);
        let view = match self
            .delegate(DelegationSpec {
                sender_agent_id: request.agent_id,
                sender_run_id: Some(request.run_id),
                agent_name,
                instruction,
                idempotency_key,
            })
            .await
        {
            Ok(view) => view,
            Err(err) => {
                return Err(ToolFailure {
                    message: err.to_string(),
                    unknown: matches!(
                        err,
                        AppError::Provider {
                            unknown_side_effect: true,
                            ..
                        }
                    ),
                });
            }
        };
        let status = view
            .receiver_run
            .as_ref()
            .map(|run| run.status)
            .unwrap_or(RunStatus::Unknown);
        if matches!(
            status,
            RunStatus::Unknown | RunStatus::Pending | RunStatus::Running
        ) {
            return Err(ToolFailure {
                message: "目标 Agent 的执行结果未知，不会自动重试".into(),
                unknown: true,
            });
        }
        if matches!(status, RunStatus::Failed | RunStatus::Cancelled) {
            return Err(ToolFailure {
                message: format!("目标 Agent 的执行没有完成：{}", status.as_str()),
                unknown: false,
            });
        }
        Ok(json!({
            "agent_name": view.target_name,
            "status": status.as_str(),
            "reply": view.reply.as_ref().map(|message| message.content.clone()).unwrap_or_default(),
            "receiver_run_id": view
                .receiver_run
                .as_ref()
                .map(|run| run.id.to_string())
                .unwrap_or_default(),
        }))
    }

    async fn delegation_view(
        &self,
        request: AgentMessageRecord,
        replayed: bool,
    ) -> Result<DelegationView, AppError> {
        let reply = find_delegation_reply(&self.db, request.id).await?;
        let receiver_run = match request.receiver_run_id {
            Some(id) => Some(get_run(&self.db, id).await?),
            None => None,
        };
        let target_name = serde_json::from_str::<Value>(&request.payload_json)
            .ok()
            .and_then(|value| {
                value
                    .get("agent_name")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .unwrap_or_default();
        Ok(DelegationView {
            request,
            reply,
            receiver_run,
            target_name,
            replayed,
        })
    }
}

async fn existing_delegation(
    db: &Database,
    key: &Option<String>,
    sender_id: Uuid,
) -> Result<Option<AgentMessageRecord>, AppError> {
    let Some(key) = key else {
        return Ok(None);
    };
    let Some(existing) = find_agent_message_by_idempotency(db, key).await? else {
        return Ok(None);
    };
    if existing.sender_agent_id != sender_id {
        return Err(AppError::Conflict {
            message: "这个幂等键已经属于其他 Agent".into(),
        });
    }
    Ok(Some(existing))
}

async fn resolve_target(
    db: &Database,
    name: &str,
    sender_id: Uuid,
) -> Result<personal_agent_database::repo::AgentRecord, AppError> {
    let mut matches = list_active_agents_by_name(db, name).await?;
    let target = match matches.len() {
        0 => {
            return Err(AppError::NotFound {
                resource: "目标 Agent",
                id: name.to_string(),
            });
        }
        1 => matches.remove(0),
        _ => {
            return Err(AppError::Conflict {
                message: format!("有多个名为 {name} 的启用 Agent，不能委派"),
            });
        }
    };
    if target.id == sender_id {
        return Err(AppError::Conflict {
            message: "不能委派给自己".into(),
        });
    }
    if target.agent_type == "router" {
        return Err(AppError::Conflict {
            message: "不能把任务委派给 Router".into(),
        });
    }
    if !matches!(target.agent_type.as_str(), "specialist" | "temporary") {
        return Err(AppError::Conflict {
            message: "目标 Agent 不能接受委派".into(),
        });
    }
    Ok(target)
}

fn normalize_key(key: Option<String>) -> Result<Option<String>, AppError> {
    let Some(key) = key else {
        return Ok(None);
    };
    let key = key.trim().to_string();
    if key.is_empty() {
        return Ok(None);
    }
    if key.chars().count() > 200 {
        return Err(AppError::Validation {
            message: "委派幂等键不能超过 200 个字符".into(),
        });
    }
    Ok(Some(key))
}

pub(crate) fn delegation_parent(metadata_json: &str) -> Option<Option<Uuid>> {
    let value: Value = serde_json::from_str(metadata_json).ok()?;
    if value.get("purpose").and_then(Value::as_str) != Some("delegation") {
        return None;
    }
    let parent = match value.get("sender_run_id") {
        Some(Value::String(text)) => Uuid::parse_str(text).ok(),
        _ => None,
    };
    Some(parent)
}
