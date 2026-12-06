//! Tool Gateway。模型给出的工具调用只在这里校验、授权和执行。
//! 云端内置工具是只读的。没有执行器、需要审批或策略拒绝时，不会调用处理函数。

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use personal_agent_common::{sha256_hex, AppError, Clock, RunStatus, Uuid};
use personal_agent_database::repo::{
    find_tool, find_tool_call_by_idempotency, get_run, idempotency_key, insert_approval,
    insert_tool_call, insert_worker_job, update_tool_call, validate_json_schema, NewToolCall,
    ToolCallRecord, ToolCallUpdate, ToolVersionRecord,
};
use personal_agent_database::Database;
use serde_json::{json, Value};

type HandlerFuture = Pin<Box<dyn Future<Output = Result<Value, ToolFailure>> + Send>>;
type Handler = Arc<dyn Fn(Value) -> HandlerFuture + Send + Sync>;
pub(crate) type ToolDelegator = Arc<dyn Fn(ToolRequest, Value) -> HandlerFuture + Send + Sync>;

#[derive(Default)]
pub(crate) struct ToolCallbacks {
    pub delegator: Option<ToolDelegator>,
    pub remember: Option<ToolDelegator>,
}

pub(crate) fn tool_delegator<F, Fut>(handler: F) -> ToolDelegator
where
    F: Fn(ToolRequest, Value) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Value, ToolFailure>> + Send + 'static,
{
    Arc::new(move |request, arguments| Box::pin(handler(request, arguments)))
}

#[derive(Debug)]
pub struct ToolFailure {
    pub message: String,
    pub unknown: bool,
}

#[derive(Debug, Clone)]
pub struct ToolRequest {
    pub agent_id: Uuid,
    pub run_id: Uuid,
    pub model_request_id: Uuid,
    pub call_index: i64,
    pub provider_call_id: String,
    pub name: String,
    pub arguments_json: String,
    pub now_ms: i64,
}

#[derive(Debug)]
pub struct ToolExecution {
    pub call: ToolCallRecord,
    pub halt: Option<ToolHalt>,
}

#[derive(Debug)]
pub struct ToolHalt {
    pub status: RunStatus,
    pub code: String,
    pub message: String,
}

#[derive(Clone)]
pub struct ToolGateway {
    db: Database,
    clock: Arc<dyn Clock>,
    handlers: Arc<Mutex<HashMap<String, Handler>>>,
    job_notify: Arc<tokio::sync::Notify>,
}

impl ToolGateway {
    pub fn new(db: Database, clock: Arc<dyn Clock>, job_notify: Arc<tokio::sync::Notify>) -> Self {
        let gateway = Self {
            db,
            clock,
            handlers: Arc::new(Mutex::new(HashMap::new())),
            job_notify,
        };
        gateway.register_handler("echo", |arguments| async move {
            let text = arguments
                .get("text")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            Ok(json!({ "text": text }))
        });
        let clock = gateway.clock.clone();
        gateway.register_handler("clock", move |_arguments| {
            let clock = clock.clone();
            async move { Ok(json!({ "unix_ms": clock.now_ms() })) }
        });
        gateway
    }

    pub fn register_handler<F, Fut>(&self, name: impl Into<String>, handler: F)
    where
        F: Fn(Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, ToolFailure>> + Send + 'static,
    {
        let handler: Handler = Arc::new(move |arguments| Box::pin(handler(arguments)));
        self.handlers
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .insert(name.into(), handler);
    }

    pub async fn execute(
        &self,
        request: ToolRequest,
        callbacks: ToolCallbacks,
    ) -> Result<ToolExecution, AppError> {
        let arguments = match serde_json::from_str::<Value>(&request.arguments_json) {
            Ok(value) => value,
            Err(_) => {
                let stored = json!({ "unparsed": request.arguments_json }).to_string();
                return self
                    .reject(
                        &request,
                        stored,
                        "cloud",
                        None,
                        "failed",
                        "VALIDATION_ERROR",
                        "工具参数不是有效的 JSON",
                        RunStatus::Failed,
                    )
                    .await;
            }
        };
        let Some(tool) = find_tool(&self.db, &request.name).await? else {
            return self
                .reject(
                    &request,
                    arguments.to_string(),
                    "cloud",
                    None,
                    "failed",
                    "TOOL_ERROR",
                    &format!("工具 {} 未注册，没有执行", request.name),
                    RunStatus::Failed,
                )
                .await;
        };
        if tool.execution_location == "worker" {
            return self.queue_for_worker(&request, &tool, arguments).await;
        }
        if tool.execution_location != "cloud" {
            return self
                .reject(
                    &request,
                    arguments.to_string(),
                    &tool.execution_location,
                    Some(tool.version),
                    "failed",
                    "TOOL_ERROR",
                    &format!(
                        "工具 {} 的执行位置是 {}，云端不会代为执行",
                        tool.name, tool.execution_location
                    ),
                    RunStatus::Failed,
                )
                .await;
        }
        let schema: Value =
            serde_json::from_str(&tool.input_schema_json).map_err(|_| AppError::Internal {
                message: "工具输入 schema 无法解析".into(),
            })?;
        if let Err(err) = validate_json_schema(&schema, &arguments) {
            return self
                .reject(
                    &request,
                    arguments.to_string(),
                    &tool.execution_location,
                    Some(tool.version),
                    "failed",
                    "VALIDATION_ERROR",
                    &format!("工具参数不符合 schema：{err}"),
                    RunStatus::Failed,
                )
                .await;
        }
        match tool.permission_policy.as_str() {
            "deny" => {
                self.reject(
                    &request,
                    arguments.to_string(),
                    &tool.execution_location,
                    Some(tool.version),
                    "failed",
                    "PERMISSION_ERROR",
                    &format!("工具 {} 的策略是拒绝，没有执行", tool.name),
                    RunStatus::Failed,
                )
                .await
            }
            "approval" => self.begin_approval(&request, &tool, &arguments).await,
            "auto" => {
                self.execute_auto(&request, &tool, arguments, callbacks)
                    .await
            }
            _ => {
                self.reject(
                    &request,
                    arguments.to_string(),
                    &tool.execution_location,
                    Some(tool.version),
                    "failed",
                    "TOOL_ERROR",
                    "工具权限策略无效，没有执行",
                    RunStatus::Failed,
                )
                .await
            }
        }
    }

    async fn queue_for_worker(
        &self,
        request: &ToolRequest,
        tool: &ToolVersionRecord,
        arguments: Value,
    ) -> Result<ToolExecution, AppError> {
        let schema: Value =
            serde_json::from_str(&tool.input_schema_json).map_err(|_| AppError::Internal {
                message: "工具输入 schema 无法解析".into(),
            })?;
        if let Err(err) = validate_json_schema(&schema, &arguments) {
            return self
                .reject(
                    request,
                    arguments.to_string(),
                    "worker",
                    Some(tool.version),
                    "failed",
                    "VALIDATION_ERROR",
                    &format!("工具参数不符合 schema：{err}"),
                    RunStatus::Failed,
                )
                .await;
        }
        if tool.permission_policy == "deny" {
            return self
                .reject(
                    request,
                    arguments.to_string(),
                    "worker",
                    Some(tool.version),
                    "failed",
                    "PERMISSION_ERROR",
                    &format!("工具 {} 的策略是拒绝，没有派发", tool.name),
                    RunStatus::Failed,
                )
                .await;
        }
        if tool.permission_policy == "approval" {
            return self.begin_approval(request, tool, &arguments).await;
        }
        if tool.permission_policy != "auto" {
            return self
                .reject(
                    request,
                    arguments.to_string(),
                    "worker",
                    Some(tool.version),
                    "failed",
                    "TOOL_ERROR",
                    "Worker 工具的权限策略无效，没有派发",
                    RunStatus::Failed,
                )
                .await;
        }
        let key = idempotency_key(
            &tool.idempotency,
            &tool.name,
            tool.version,
            &arguments,
            request.run_id,
            &request.provider_call_id,
            request.call_index,
        );
        let mut claim_key = Some(key.clone());
        if let Some(existing) = find_tool_call_by_idempotency(&self.db, &key).await? {
            match replay_decision(&tool.idempotency, &existing.status) {
                ReplayDecision::Replay => {
                    return self
                        .insert(
                            request,
                            &arguments.to_string(),
                            "worker",
                            Some(tool.version),
                            "succeeded",
                            existing.result_json.clone(),
                            None,
                            None,
                            Some(request.now_ms),
                        )
                        .await
                        .map(|call| ToolExecution { call, halt: None });
                }
                ReplayDecision::BlockUnknown => {
                    return self
                        .reject(
                            request,
                            arguments.to_string(),
                            "worker",
                            Some(tool.version),
                            "unknown",
                            "UNKNOWN_SIDE_EFFECT",
                            "相同幂等键的工具调用尚未确认，不会再次派发",
                            RunStatus::Unknown,
                        )
                        .await;
                }
                ReplayDecision::BlockFailed => {
                    return self
                        .reject(
                            request,
                            arguments.to_string(),
                            "worker",
                            Some(tool.version),
                            "failed",
                            "TOOL_ERROR",
                            "相同幂等键的工具调用已经失败，不会自动派发",
                            RunStatus::Failed,
                        )
                        .await;
                }
                ReplayDecision::ExecuteFresh => claim_key = None,
            }
        }
        let call = self
            .insert(
                request,
                &arguments.to_string(),
                "worker",
                Some(tool.version),
                "pending",
                None,
                None,
                claim_key.clone(),
                None,
            )
            .await?;
        let request_json = crate::workers::enqueue_worker_job_request(
            &tool.name,
            &arguments,
            claim_key.clone(),
            tool.timeout_ms,
            &tool.output_schema_json,
        )
        .to_string();
        insert_worker_job(&self.db, call.id, &request_json, claim_key, request.now_ms).await?;
        self.job_notify.notify_one();
        Ok(ToolExecution {
            call,
            halt: Some(ToolHalt {
                status: RunStatus::Waiting,
                code: "WORKER_REQUIRED".into(),
                message: format!("工具 {} 已排队，等待本地 Worker", tool.name),
            }),
        })
    }

    async fn begin_approval(
        &self,
        request: &ToolRequest,
        tool: &ToolVersionRecord,
        arguments: &Value,
    ) -> Result<ToolExecution, AppError> {
        let arguments_json = arguments.to_string();
        let call = self
            .insert(
                request,
                &arguments_json,
                &tool.execution_location,
                Some(tool.version),
                "awaiting_approval",
                None,
                None,
                None,
                None,
            )
            .await?;
        let request_json = json!({
            "tool_call_id": call.id,
            "tool_name": tool.name,
            "arguments": arguments,
        })
        .to_string();
        insert_approval(
            &self.db,
            request.agent_id,
            request.run_id,
            format!("执行工具 {}", tool.name),
            request_json,
            sha256_hex(arguments_json.as_bytes()),
            request.now_ms,
        )
        .await?;
        Ok(ToolExecution {
            call,
            halt: Some(ToolHalt {
                status: RunStatus::Waiting,
                code: "APPROVAL_REQUIRED".into(),
                message: format!("工具 {} 等待审批，尚未执行", tool.name),
            }),
        })
    }

    async fn execute_auto(
        &self,
        request: &ToolRequest,
        tool: &ToolVersionRecord,
        arguments: Value,
        callbacks: ToolCallbacks,
    ) -> Result<ToolExecution, AppError> {
        let key = idempotency_key(
            &tool.idempotency,
            &tool.name,
            tool.version,
            &arguments,
            request.run_id,
            &request.provider_call_id,
            request.call_index,
        );
        let mut claim_key = Some(key.clone());
        if let Some(existing) = find_tool_call_by_idempotency(&self.db, &key).await? {
            match replay_decision(&tool.idempotency, &existing.status) {
                ReplayDecision::Replay => {
                    return self
                        .insert(
                            request,
                            &arguments.to_string(),
                            &tool.execution_location,
                            Some(tool.version),
                            "succeeded",
                            existing.result_json.clone(),
                            None,
                            None,
                            Some(request.now_ms),
                        )
                        .await
                        .map(|call| ToolExecution { call, halt: None });
                }
                ReplayDecision::BlockUnknown => {
                    return self
                        .reject(
                            request,
                            arguments.to_string(),
                            &tool.execution_location,
                            Some(tool.version),
                            "unknown",
                            "UNKNOWN_SIDE_EFFECT",
                            "相同幂等键的工具调用尚未确认，不会再次执行",
                            RunStatus::Unknown,
                        )
                        .await;
                }
                ReplayDecision::BlockFailed => {
                    return self
                        .reject(
                            request,
                            arguments.to_string(),
                            &tool.execution_location,
                            Some(tool.version),
                            "failed",
                            "TOOL_ERROR",
                            "相同幂等键的工具调用已经失败，不会自动重试",
                            RunStatus::Failed,
                        )
                        .await;
                }
                ReplayDecision::ExecuteFresh => claim_key = None,
            }
        }
        if self.run_cancelled(request.run_id).await? {
            return self
                .reject(
                    request,
                    arguments.to_string(),
                    &tool.execution_location,
                    Some(tool.version),
                    "cancelled",
                    "CANCELLED",
                    "Run 已取消，工具没有执行",
                    RunStatus::Cancelled,
                )
                .await;
        }
        let running = match self
            .insert(
                request,
                &arguments.to_string(),
                &tool.execution_location,
                Some(tool.version),
                "running",
                None,
                None,
                claim_key,
                None,
            )
            .await
        {
            Ok(call) => call,
            Err(AppError::Conflict { message })
                if message.to_ascii_lowercase().contains("unique") =>
            {
                return self
                    .reject(
                        request,
                        arguments.to_string(),
                        &tool.execution_location,
                        Some(tool.version),
                        "unknown",
                        "UNKNOWN_SIDE_EFFECT",
                        "相同幂等键正在执行或已经占用，不会再次执行",
                        RunStatus::Unknown,
                    )
                    .await;
            }
            Err(err) => return Err(err),
        };
        self.await_handler(running.id, request, tool, arguments, callbacks)
            .await
    }

    pub(crate) async fn execute_approved(
        &self,
        call: ToolCallRecord,
    ) -> Result<ToolExecution, AppError> {
        let arguments: Value =
            serde_json::from_str(&call.arguments_json).map_err(|_| AppError::Validation {
                message: "待审批的工具参数不是有效的 JSON".into(),
            })?;
        let Some(tool) = find_tool(&self.db, &call.tool_name).await? else {
            return self
                .fail_running(
                    &call,
                    "TOOL_ERROR",
                    "工具已不存在，没有执行",
                    RunStatus::Failed,
                )
                .await;
        };
        if call.tool_version != Some(tool.version) {
            return self
                .fail_running(
                    &call,
                    "CONFLICT",
                    "工具定义已经变化，没有执行已批准的参数",
                    RunStatus::Failed,
                )
                .await;
        }
        if tool.execution_location == "worker" {
            let request_json = crate::workers::enqueue_worker_job_request(
                &tool.name,
                &arguments,
                None,
                tool.timeout_ms,
                &tool.output_schema_json,
            )
            .to_string();
            insert_worker_job(&self.db, call.id, &request_json, None, self.clock.now_ms()).await?;
            self.job_notify.notify_one();
            return Ok(ToolExecution {
                call,
                halt: Some(ToolHalt {
                    status: RunStatus::Waiting,
                    code: "WORKER_REQUIRED".into(),
                    message: format!("工具 {} 已批准，等待本地 Worker", tool.name),
                }),
            });
        }
        if tool.execution_location != "cloud" {
            return self
                .fail_running(
                    &call,
                    "CONFLICT",
                    "工具定义已经变化，没有执行已批准的参数",
                    RunStatus::Failed,
                )
                .await;
        }
        let schema: Value =
            serde_json::from_str(&tool.input_schema_json).map_err(|_| AppError::Internal {
                message: "工具输入 schema 无法解析".into(),
            })?;
        if let Err(err) = validate_json_schema(&schema, &arguments) {
            return self
                .fail_running(
                    &call,
                    "VALIDATION_ERROR",
                    &format!("工具参数不符合 schema：{err}"),
                    RunStatus::Failed,
                )
                .await;
        }
        let run = get_run(&self.db, call.agent_run_id).await?;
        let request = ToolRequest {
            agent_id: run.agent_id,
            run_id: run.id,
            model_request_id: call.model_request_id,
            call_index: call.call_index,
            provider_call_id: call.provider_call_id.clone().unwrap_or_default(),
            name: call.tool_name.clone(),
            arguments_json: call.arguments_json.clone(),
            now_ms: self.clock.now_ms(),
        };
        self.await_handler(
            call.id,
            &request,
            &tool,
            arguments,
            ToolCallbacks::default(),
        )
        .await
    }

    async fn await_handler(
        &self,
        running_id: Uuid,
        request: &ToolRequest,
        tool: &ToolVersionRecord,
        arguments: Value,
        callbacks: ToolCallbacks,
    ) -> Result<ToolExecution, AppError> {
        let run_id = request.run_id;
        let invocation = if tool.name == "delegate" {
            let Some(delegator) = callbacks.delegator else {
                let call = update_tool_call(
                    &self.db,
                    ToolCallUpdate {
                        id: running_id,
                        expected_status: "running".into(),
                        status: "failed".into(),
                        result_json: None,
                        error_json: Some(error_json(
                            "TOOL_ERROR",
                            "委派没有绑定到运行时，没有执行",
                        )),
                        finished_at: self.clock.now_ms(),
                    },
                )
                .await?;
                return Ok(ToolExecution {
                    call,
                    halt: Some(ToolHalt {
                        status: RunStatus::Failed,
                        code: "TOOL_ERROR".into(),
                        message: "委派没有绑定到运行时，没有执行".into(),
                    }),
                });
            };
            delegator(request.clone(), arguments.clone())
        } else if tool.name == "remember" {
            let Some(remember) = callbacks.remember else {
                let call = update_tool_call(
                    &self.db,
                    ToolCallUpdate {
                        id: running_id,
                        expected_status: "running".into(),
                        status: "failed".into(),
                        result_json: None,
                        error_json: Some(error_json(
                            "TOOL_ERROR",
                            "记忆没有绑定到运行时，没有执行",
                        )),
                        finished_at: self.clock.now_ms(),
                    },
                )
                .await?;
                return Ok(ToolExecution {
                    call,
                    halt: Some(ToolHalt {
                        status: RunStatus::Failed,
                        code: "TOOL_ERROR".into(),
                        message: "记忆没有绑定到运行时，没有执行".into(),
                    }),
                });
            };
            remember(request.clone(), arguments.clone())
        } else {
            let handler = self
                .handlers
                .lock()
                .unwrap_or_else(|err| err.into_inner())
                .get(&tool.name)
                .cloned();
            let Some(handler) = handler else {
                let call = update_tool_call(
                    &self.db,
                    ToolCallUpdate {
                        id: running_id,
                        expected_status: "running".into(),
                        status: "failed".into(),
                        result_json: None,
                        error_json: Some(error_json(
                            "TOOL_ERROR",
                            &format!("工具 {} 没有云端执行器，没有执行", tool.name),
                        )),
                        finished_at: self.clock.now_ms(),
                    },
                )
                .await?;
                return Ok(ToolExecution {
                    call,
                    halt: Some(ToolHalt {
                        status: RunStatus::Failed,
                        code: "TOOL_ERROR".into(),
                        message: format!("工具 {} 没有云端执行器，没有执行", tool.name),
                    }),
                });
            };
            handler(arguments.clone())
        };
        let timeout = Duration::from_millis(tool.timeout_ms.max(1) as u64);
        let finished = tokio::select! {
            result = invocation => HandlerFinish::Done(result),
            _ = tokio::time::sleep(timeout) => HandlerFinish::Timeout,
            _ = self.wait_cancelled(run_id) => HandlerFinish::Cancelled,
        };
        let now = self.clock.now_ms();
        match finished {
            HandlerFinish::Done(Ok(result)) => {
                self.finish_success(running_id, tool, result, now).await
            }
            HandlerFinish::Done(Err(failure)) => {
                let status = if failure.unknown { "unknown" } else { "failed" };
                let code = if failure.unknown {
                    "UNKNOWN_SIDE_EFFECT"
                } else {
                    "TOOL_ERROR"
                };
                let run_status = if failure.unknown {
                    RunStatus::Unknown
                } else {
                    RunStatus::Failed
                };
                let call = update_tool_call(
                    &self.db,
                    ToolCallUpdate {
                        id: running_id,
                        expected_status: "running".into(),
                        status: status.into(),
                        result_json: None,
                        error_json: Some(error_json(code, &failure.message)),
                        finished_at: now,
                    },
                )
                .await?;
                Ok(ToolExecution {
                    call,
                    halt: Some(ToolHalt {
                        status: run_status,
                        code: code.into(),
                        message: failure.message,
                    }),
                })
            }
            HandlerFinish::Timeout => {
                let message = format!("工具 {} 超时，不能确认是否已经完成", tool.name);
                let call = update_tool_call(
                    &self.db,
                    ToolCallUpdate {
                        id: running_id,
                        expected_status: "running".into(),
                        status: "unknown".into(),
                        result_json: None,
                        error_json: Some(error_json("UNKNOWN_SIDE_EFFECT", &message)),
                        finished_at: now,
                    },
                )
                .await?;
                Ok(ToolExecution {
                    call,
                    halt: Some(ToolHalt {
                        status: RunStatus::Unknown,
                        code: "UNKNOWN_SIDE_EFFECT".into(),
                        message,
                    }),
                })
            }
            HandlerFinish::Cancelled => {
                let uncertain = tool.idempotency != "idempotent";
                let (status, code, run_status, message) = if uncertain {
                    (
                        "unknown",
                        "UNKNOWN_SIDE_EFFECT",
                        RunStatus::Unknown,
                        format!("取消时工具 {} 已经开始，不能确认副作用", tool.name),
                    )
                } else {
                    (
                        "cancelled",
                        "CANCELLED",
                        RunStatus::Cancelled,
                        format!("工具 {} 在完成前被取消", tool.name),
                    )
                };
                let call = update_tool_call(
                    &self.db,
                    ToolCallUpdate {
                        id: running_id,
                        expected_status: "running".into(),
                        status: status.into(),
                        result_json: None,
                        error_json: Some(error_json(code, &message)),
                        finished_at: now,
                    },
                )
                .await?;
                Ok(ToolExecution {
                    call,
                    halt: Some(ToolHalt {
                        status: run_status,
                        code: code.into(),
                        message,
                    }),
                })
            }
        }
    }

    async fn finish_success(
        &self,
        call_id: Uuid,
        tool: &ToolVersionRecord,
        result: Value,
        now_ms: i64,
    ) -> Result<ToolExecution, AppError> {
        let schema: Value =
            serde_json::from_str(&tool.output_schema_json).map_err(|_| AppError::Internal {
                message: "工具输出 schema 无法解析".into(),
            })?;
        if let Err(err) = validate_json_schema(&schema, &result) {
            let uncertain = tool.idempotency != "idempotent";
            let message = format!("工具输出不符合 schema：{err}");
            let (status, code, run_status) = if uncertain {
                ("unknown", "UNKNOWN_SIDE_EFFECT", RunStatus::Unknown)
            } else {
                ("failed", "TOOL_ERROR", RunStatus::Failed)
            };
            let call = update_tool_call(
                &self.db,
                ToolCallUpdate {
                    id: call_id,
                    expected_status: "running".into(),
                    status: status.into(),
                    result_json: Some(result.to_string()),
                    error_json: Some(error_json(code, &message)),
                    finished_at: now_ms,
                },
            )
            .await?;
            return Ok(ToolExecution {
                call,
                halt: Some(ToolHalt {
                    status: run_status,
                    code: code.into(),
                    message,
                }),
            });
        }
        let call = update_tool_call(
            &self.db,
            ToolCallUpdate {
                id: call_id,
                expected_status: "running".into(),
                status: "succeeded".into(),
                result_json: Some(result.to_string()),
                error_json: None,
                finished_at: now_ms,
            },
        )
        .await?;
        Ok(ToolExecution { call, halt: None })
    }

    #[allow(clippy::too_many_arguments)]
    async fn reject(
        &self,
        request: &ToolRequest,
        arguments_json: String,
        location: &str,
        version: Option<i64>,
        status: &str,
        code: &str,
        message: &str,
        run_status: RunStatus,
    ) -> Result<ToolExecution, AppError> {
        let finished = status != "awaiting_approval";
        let call = self
            .insert(
                request,
                &arguments_json,
                location,
                version,
                status,
                None,
                Some(error_json(code, message)),
                None,
                finished.then_some(request.now_ms),
            )
            .await?;
        Ok(ToolExecution {
            call,
            halt: Some(ToolHalt {
                status: run_status,
                code: code.to_string(),
                message: message.to_string(),
            }),
        })
    }

    async fn fail_running(
        &self,
        call: &ToolCallRecord,
        code: &str,
        message: &str,
        status: RunStatus,
    ) -> Result<ToolExecution, AppError> {
        let call_status = match status {
            RunStatus::Unknown => "unknown",
            RunStatus::Cancelled => "cancelled",
            _ => "failed",
        };
        let updated = update_tool_call(
            &self.db,
            ToolCallUpdate {
                id: call.id,
                expected_status: "running".into(),
                status: call_status.into(),
                result_json: None,
                error_json: Some(error_json(code, message)),
                finished_at: self.clock.now_ms(),
            },
        )
        .await?;
        Ok(ToolExecution {
            call: updated,
            halt: Some(ToolHalt {
                status,
                code: code.to_string(),
                message: message.to_string(),
            }),
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn insert(
        &self,
        request: &ToolRequest,
        arguments_json: &str,
        location: &str,
        version: Option<i64>,
        status: &str,
        result_json: Option<String>,
        error_json: Option<String>,
        idempotency_key: Option<String>,
        finished_at: Option<i64>,
    ) -> Result<ToolCallRecord, AppError> {
        let started_at = (status == "running").then_some(request.now_ms);
        insert_tool_call(
            &self.db,
            NewToolCall {
                model_request_id: request.model_request_id,
                agent_run_id: request.run_id,
                call_index: request.call_index,
                provider_call_id: Some(request.provider_call_id.clone()),
                tool_name: request.name.clone(),
                tool_version: version,
                execution_location: location.to_string(),
                status: status.to_string(),
                arguments_json: arguments_json.to_string(),
                result_json,
                idempotency_key,
                created_at: request.now_ms,
                started_at,
                finished_at,
                error_json,
            },
        )
        .await
    }

    async fn run_cancelled(&self, run_id: Uuid) -> Result<bool, AppError> {
        Ok(get_run(&self.db, run_id).await?.status == RunStatus::Cancelled)
    }

    async fn wait_cancelled(&self, run_id: Uuid) {
        loop {
            tokio::time::sleep(Duration::from_millis(20)).await;
            if get_run(&self.db, run_id)
                .await
                .map(|run| run.status == RunStatus::Cancelled)
                .unwrap_or(false)
            {
                return;
            }
        }
    }
}

enum ReplayDecision {
    Replay,
    BlockUnknown,
    BlockFailed,
    ExecuteFresh,
}

fn replay_decision(idempotency: &str, status: &str) -> ReplayDecision {
    match status {
        "succeeded" if idempotency == "idempotent" => ReplayDecision::Replay,
        "running" | "pending" | "unknown" | "awaiting_approval" => ReplayDecision::BlockUnknown,
        "failed" | "cancelled" if idempotency == "idempotent" => ReplayDecision::ExecuteFresh,
        "succeeded" | "failed" | "cancelled" => ReplayDecision::BlockFailed,
        _ => ReplayDecision::BlockUnknown,
    }
}

enum HandlerFinish {
    Done(Result<Value, ToolFailure>),
    Timeout,
    Cancelled,
}

fn error_json(code: &str, message: &str) -> String {
    json!({ "code": code, "message": message }).to_string()
}
