//! Agent Runtime 执行一次 Run：构建上下文、调用模型、经 Tool Gateway 执行工具，并保存原始历史。
//! 反思和 Worker 不在这一轮实现。未注册或被拒绝的工具不会执行。

mod context;
mod gate;
mod tasks;
mod tools;

#[cfg(test)]
mod tests;

use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::StreamExt;
use personal_agent_common::{
    exceeds_limit, new_id, utc_day_start_ms, utc_month_start_ms, AppError, Clock, RunStatus, Uuid,
    WaitReason,
};
use personal_agent_database::repo::{
    finish_run, get_agent, get_model_profile, get_run, get_thread, insert_message,
    insert_model_request, insert_run, insert_snapshot, recent_messages, settle_model_request,
    sum_cost_since, sum_run_cost, sum_run_tokens, transition_run, MessageRecord, ModelSettlement,
    NewMessage, NewModelRequest, NewRun, NewSnapshot, RunFinish, RunRecord, ToolCallRecord,
    Transition,
};
use personal_agent_database::Database;
use personal_agent_model::{
    ModelError, ModelProvider, ModelRequest, StreamItem, TokenUsage, ToolCallRequest,
};
use serde::Serialize;
use serde_json::{json, Value};
use tokio::sync::mpsc;

pub use context::{build_context, HistoryItem, BUILDER_VERSION};
pub use tasks::{TaskSpec, TaskStepSpec, TaskView};

use gate::Gate;
use tools::{ToolGateway, ToolHalt, ToolRequest};

#[derive(Debug, Clone)]
pub struct RuntimeConfig {
    pub soft_limit: usize,
    pub hard_limit: usize,
    pub per_agent_limit: usize,
    pub max_run_tokens: i64,
    pub max_run_cost_microunits: i64,
    pub max_run_duration_ms: i64,
    pub global_daily_cost_limit: i64,
    pub global_monthly_cost_limit: i64,
    pub history_limit: i64,
    pub max_message_chars: usize,
    pub output_reserve_tokens: i64,
    pub max_iterations: u32,
    pub max_tool_calls: u32,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            soft_limit: 16,
            hard_limit: 32,
            per_agent_limit: 4,
            max_run_tokens: 100_000,
            max_run_cost_microunits: 0,
            max_run_duration_ms: 1_800_000,
            global_daily_cost_limit: 0,
            global_monthly_cost_limit: 0,
            history_limit: 50,
            max_message_chars: 100_000,
            output_reserve_tokens: 1_024,
            max_iterations: 32,
            max_tool_calls: 64,
        }
    }
}

pub struct HandleMessage {
    pub thread_id: Uuid,
    pub content: String,
    pub on_delta: Option<mpsc::Sender<String>>,
    pub task_id: Option<Uuid>,
    pub task_step_id: Option<Uuid>,
}

#[derive(Debug, Clone, Serialize)]
pub struct RunOutcome {
    pub user_message: MessageRecord,
    pub run: RunRecord,
    pub assistant_message: Option<MessageRecord>,
}

struct ResolvedBudget {
    max_run_tokens: i64,
    max_run_cost_microunits: i64,
    max_run_duration_ms: i64,
}

#[derive(Clone)]
pub struct AgentRuntime {
    db: Database,
    provider: Arc<dyn ModelProvider>,
    clock: Arc<dyn Clock>,
    config: RuntimeConfig,
    gate: Arc<Gate>,
    tools: ToolGateway,
}

impl AgentRuntime {
    pub fn new(
        db: Database,
        provider: Arc<dyn ModelProvider>,
        clock: Arc<dyn Clock>,
        config: RuntimeConfig,
    ) -> Self {
        let gate = Arc::new(Gate::new(
            config.hard_limit,
            config.soft_limit,
            config.per_agent_limit,
        ));
        let tools = ToolGateway::new(db.clone(), clock.clone());
        Self {
            db,
            provider,
            clock,
            config,
            gate,
            tools,
        }
    }

    pub(crate) fn db(&self) -> &Database {
        &self.db
    }

    pub(crate) fn now_ms(&self) -> i64 {
        self.clock.now_ms()
    }

    #[cfg(test)]
    pub(crate) fn register_tool_handler<F, Fut>(&self, name: impl Into<String>, handler: F)
    where
        F: Fn(serde_json::Value) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<serde_json::Value, tools::ToolFailure>>
            + Send
            + 'static,
    {
        self.tools.register_handler(name, handler);
    }

    pub async fn handle_user_message(&self, input: HandleMessage) -> Result<RunOutcome, AppError> {
        let content = input.content.trim().to_string();
        if content.is_empty() {
            return Err(AppError::Validation {
                message: "消息不能为空".into(),
            });
        }
        if content.chars().count() > self.config.max_message_chars {
            return Err(AppError::Validation {
                message: "消息超过长度上限".into(),
            });
        }
        let thread = get_thread(&self.db, input.thread_id).await?;
        if thread.status != "active" {
            return Err(AppError::Conflict {
                message: "对话已归档，不能继续发送消息".into(),
            });
        }
        let agent = get_agent(&self.db, thread.owner_agent_id).await?;
        if agent.status.as_str() != "active" {
            return Err(AppError::Conflict {
                message: "Agent 未启用，不能开始新的执行".into(),
            });
        }
        let _permit = self.gate.try_acquire(agent.id)?;
        let now = self.clock.now_ms();
        self.enforce_global_budget(now).await?;

        let user_message = insert_message(
            &self.db,
            NewMessage {
                thread_id: thread.id,
                agent_id: agent.id,
                agent_run_id: None,
                role: "user".into(),
                message_type: "user".into(),
                content: content.clone(),
                content_json: None,
                source_type: "user".into(),
                source_id: None,
                status: "complete".into(),
                created_at: now,
                completed_at: Some(now),
                title_if_empty: Some(content.chars().take(80).collect()),
            },
        )
        .await?;
        let run = insert_run(
            &self.db,
            NewRun {
                agent_id: agent.id,
                agent_version_id: agent.active_version_id,
                thread_id: thread.id,
                task_id: input.task_id,
                task_step_id: input.task_step_id,
                parent_run_id: None,
                fork_type: "normal".into(),
                trigger_type: if input.task_id.is_some() {
                    "system"
                } else {
                    "user"
                }
                .into(),
                input_json: Some(json!({ "content": content }).to_string()),
                created_at: now,
            },
        )
        .await?;
        let run = transition_run(
            &self.db,
            run.id,
            Transition {
                to: RunStatus::Running,
                reason: "开始处理用户消息".into(),
                now_ms: now,
                wait_reason: None,
                error_json: None,
                result_json: None,
            },
        )
        .await?;
        tracing::info!(
            agent_id = %agent.id,
            agent_run_id = %run.id,
            thread_id = %thread.id,
            "Agent Run 开始"
        );

        let budget = resolve_budget(&self.config, &agent.budget_config_json)?;
        let mut tool_calls_used = 0u32;
        let rounds = self.config.max_iterations.max(1);
        for _round in 0..rounds {
            let checked_at = self.clock.now_ms();
            if budget.max_run_duration_ms > 0
                && checked_at.saturating_sub(now) > budget.max_run_duration_ms
            {
                return self
                    .fail_before_model(
                        &user_message,
                        run.id,
                        checked_at,
                        "BUDGET_EXCEEDED",
                        "执行时间超过本次 Run 的预算",
                    )
                    .await;
            }
            let spent_tokens = sum_run_tokens(&self.db, run.id).await?;
            let spent_cost = sum_run_cost(&self.db, run.id).await?;
            if exceeds_limit(spent_cost, budget.max_run_cost_microunits) {
                return self
                    .fail_before_model(
                        &user_message,
                        run.id,
                        checked_at,
                        "BUDGET_EXCEEDED",
                        "本次 Run 的费用已超过预算",
                    )
                    .await;
            }

            let history = recent_messages(&self.db, thread.id, self.config.history_limit).await?;
            let items = history
                .iter()
                .map(|message| HistoryItem {
                    id: message.id,
                    role: message.role.clone(),
                    content: message.content.clone(),
                })
                .collect::<Vec<_>>();
            let profile = match agent.default_model_profile_id {
                Some(profile_id) => get_model_profile(&self.db, profile_id).await?,
                None => {
                    return self
                        .fail_before_model(
                            &user_message,
                            run.id,
                            checked_at,
                            "VALIDATION_ERROR",
                            "Agent 没有绑定模型配置",
                        )
                        .await;
                }
            };
            if profile.status != "active" {
                return self
                    .fail_before_model(
                        &user_message,
                        run.id,
                        checked_at,
                        "CONFLICT",
                        "模型配置已停用",
                    )
                    .await;
            }
            let built = match build_context(
                &agent.system_prompt,
                &items,
                profile.max_context_tokens,
                self.config.output_reserve_tokens,
            ) {
                Ok(built) => built,
                Err(err) => {
                    return self
                        .fail_before_model(
                            &user_message,
                            run.id,
                            checked_at,
                            err.code(),
                            &err.to_string(),
                        )
                        .await;
                }
            };
            if exceeds_limit(
                spent_tokens + built.token_count + self.config.output_reserve_tokens,
                budget.max_run_tokens,
            ) {
                return self
                    .fail_before_model(
                        &user_message,
                        run.id,
                        checked_at,
                        "BUDGET_EXCEEDED",
                        "本次 Run 的 Token 预算不足以完成本次模型调用",
                    )
                    .await;
            }

            let current = get_run(&self.db, run.id).await?;
            if current.status == RunStatus::Cancelled {
                return Ok(RunOutcome {
                    user_message,
                    run: current,
                    assistant_message: None,
                });
            }
            let snapshot = insert_snapshot(
                &self.db,
                NewSnapshot {
                    agent_run_id: run.id,
                    revision: current.execution_revision + 1,
                    builder_version: BUILDER_VERSION.into(),
                    prompt_hash: built.prompt_hash.clone(),
                    context_manifest_json: built.manifest_json.clone(),
                    model_parameters_json: profile.parameters_json.clone(),
                    token_count: built.token_count,
                    content_hash: built.content_hash.clone(),
                    created_at: checked_at,
                },
            )
            .await?;
            let logical_call_id = new_id();
            let model_request_id = insert_model_request(
                &self.db,
                NewModelRequest {
                    agent_run_id: run.id,
                    context_snapshot_id: snapshot.id,
                    logical_call_id,
                    provider: profile.provider.clone(),
                    model: profile.model.clone(),
                    request_manifest_json: json!({
                        "snapshot_id": snapshot.id,
                        "prompt_hash": built.prompt_hash,
                        "content_hash": built.content_hash,
                    })
                    .to_string(),
                    created_at: checked_at,
                },
            )
            .await?;

            let started = Instant::now();
            let parameters: Value =
                serde_json::from_str(&profile.parameters_json).unwrap_or_else(|_| json!({}));
            let model_result = self
                .provider
                .stream(ModelRequest {
                    model: profile.model.clone(),
                    endpoint: profile.endpoint.clone(),
                    messages: built.turns,
                    temperature: parameters.get("temperature").and_then(Value::as_f64),
                    max_output_tokens: parameters
                        .get("max_output_tokens")
                        .and_then(Value::as_u64)
                        .map(|value| value as u32)
                        .or(Some(1_024)),
                    timeout: Duration::from_millis(profile.timeout_ms.max(1) as u64),
                })
                .await;
            let mut stream = match model_result {
                Ok(stream) => stream,
                Err(err) => {
                    return self
                        .finish_model_error(
                            &user_message,
                            run.id,
                            model_request_id,
                            checked_at,
                            started.elapsed().as_millis() as i64,
                            String::new(),
                            err,
                        )
                        .await;
                }
            };

            let mut text = String::new();
            let mut usage = TokenUsage::default();
            let mut tool_calls = Vec::new();
            while let Some(item) = stream.inner.next().await {
                match item {
                    Ok(StreamItem::Delta(delta)) => {
                        text.push_str(&delta);
                        if let Some(sender) = &input.on_delta {
                            if sender.send(delta).await.is_err() {
                                // 客户端已经断开，执行和持久化继续。
                            }
                        }
                    }
                    Ok(StreamItem::ToolCalls(calls)) => tool_calls = calls,
                    Ok(StreamItem::Done(done)) => usage = done,
                    Err(err) => {
                        return self
                            .finish_model_error(
                                &user_message,
                                run.id,
                                model_request_id,
                                checked_at,
                                started.elapsed().as_millis() as i64,
                                text,
                                err,
                            )
                            .await;
                    }
                }
            }
            let latency_ms = started.elapsed().as_millis() as i64;
            if !tool_calls.is_empty() {
                let names: Vec<String> = tool_calls.iter().map(|call| call.name.clone()).collect();
                settle_model_request(
                    &self.db,
                    ModelSettlement {
                        run_id: run.id,
                        model_request_id,
                        now_ms: checked_at,
                        status: "succeeded".into(),
                        provider_request_id: None,
                        response_metadata_json: Some(json!({ "tool_calls": names }).to_string()),
                        latency_ms,
                        input_tokens: usage.input_tokens,
                        output_tokens: usage.output_tokens,
                        cached_tokens: usage.cached_tokens,
                        reasoning_tokens: usage.reasoning_tokens,
                        cost_microunits: 0,
                        currency: "USD".into(),
                        error_json: None,
                    },
                )
                .await?;
                if let Some(outcome) = self
                    .dispatch_tools(
                        &user_message,
                        run.id,
                        agent.id,
                        model_request_id,
                        tool_calls,
                        checked_at,
                        &mut tool_calls_used,
                    )
                    .await?
                {
                    return Ok(outcome);
                }
                continue;
            }
            return self
                .finish(
                    &user_message,
                    RunFinish {
                        run_id: run.id,
                        now_ms: checked_at,
                        desired_status: RunStatus::Succeeded,
                        reason: "模型返回文本".into(),
                        result_json: Some(json!({ "kind": "text" }).to_string()),
                        error_json: None,
                        assistant: Some(NewMessage {
                            thread_id: thread.id,
                            agent_id: agent.id,
                            agent_run_id: Some(run.id),
                            role: "assistant".into(),
                            message_type: "assistant".into(),
                            content: text,
                            content_json: None,
                            source_type: "model".into(),
                            source_id: Some(model_request_id.to_string()),
                            status: "complete".into(),
                            created_at: checked_at,
                            completed_at: Some(checked_at),
                            title_if_empty: None,
                        }),
                        model_request_id,
                        model_status: "succeeded".into(),
                        provider_request_id: None,
                        response_metadata_json: Some(json!({}).to_string()),
                        latency_ms,
                        input_tokens: usage.input_tokens,
                        output_tokens: usage.output_tokens,
                        cached_tokens: usage.cached_tokens,
                        reasoning_tokens: usage.reasoning_tokens,
                        cost_microunits: 0,
                        currency: "USD".into(),
                        model_error_json: None,
                    },
                )
                .await;
        }
        self.stop_run(
            &user_message,
            run.id,
            self.clock.now_ms(),
            RunStatus::Failed,
            "ITERATION_LIMIT",
            "已达到本次 Run 的模型轮次上限",
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn dispatch_tools(
        &self,
        user_message: &MessageRecord,
        run_id: Uuid,
        agent_id: Uuid,
        model_request_id: Uuid,
        calls: Vec<ToolCallRequest>,
        now_ms: i64,
        tool_calls_used: &mut u32,
    ) -> Result<Option<RunOutcome>, AppError> {
        if tool_calls_used.saturating_add(calls.len() as u32) > self.config.max_tool_calls {
            return self
                .stop_run(
                    user_message,
                    run_id,
                    now_ms,
                    RunStatus::Failed,
                    "TOOL_ERROR",
                    "已达到本次 Run 的工具调用上限",
                )
                .await
                .map(Some);
        }
        for (index, call) in calls.into_iter().enumerate() {
            let current = get_run(&self.db, run_id).await?;
            if current.status == RunStatus::Cancelled {
                return Ok(Some(RunOutcome {
                    user_message: user_message.clone(),
                    run: current,
                    assistant_message: None,
                }));
            }
            let execution = self
                .tools
                .execute(ToolRequest {
                    agent_id,
                    run_id,
                    model_request_id,
                    call_index: i64::from(index as u32),
                    provider_call_id: call.id,
                    name: call.name,
                    arguments_json: call.arguments_json,
                    now_ms,
                })
                .await?;
            self.record_tool_messages(&current, &execution.call, now_ms)
                .await?;
            *tool_calls_used = tool_calls_used.saturating_add(1);
            if let Some(halt) = execution.halt {
                return self
                    .apply_halt(user_message, run_id, now_ms, halt)
                    .await
                    .map(Some);
            }
        }
        Ok(None)
    }

    async fn apply_halt(
        &self,
        user_message: &MessageRecord,
        run_id: Uuid,
        now_ms: i64,
        halt: ToolHalt,
    ) -> Result<RunOutcome, AppError> {
        let current = get_run(&self.db, run_id).await?;
        if current.status == RunStatus::Cancelled {
            return Ok(RunOutcome {
                user_message: user_message.clone(),
                run: current,
                assistant_message: None,
            });
        }
        let run = transition_run(
            &self.db,
            run_id,
            Transition {
                to: halt.status,
                reason: halt.message.clone(),
                now_ms,
                wait_reason: (halt.status == RunStatus::Waiting).then_some(WaitReason::Approval),
                error_json: Some(json!({ "code": halt.code, "message": halt.message }).to_string()),
                result_json: None,
            },
        )
        .await?;
        Ok(RunOutcome {
            user_message: user_message.clone(),
            run,
            assistant_message: None,
        })
    }

    async fn record_tool_messages(
        &self,
        run: &RunRecord,
        call: &ToolCallRecord,
        now_ms: i64,
    ) -> Result<(), AppError> {
        insert_message(
            &self.db,
            NewMessage {
                thread_id: run.thread_id,
                agent_id: run.agent_id,
                agent_run_id: Some(run.id),
                role: "assistant".into(),
                message_type: "tool_call".into(),
                content: format!("{}\n{}", call.tool_name, call.arguments_json),
                content_json: Some(call.arguments_json.clone()),
                source_type: "tool".into(),
                source_id: Some(call.id.to_string()),
                status: "complete".into(),
                created_at: now_ms,
                completed_at: Some(now_ms),
                title_if_empty: None,
            },
        )
        .await?;
        let result_body = call
            .result_json
            .clone()
            .or_else(|| call.error_json.clone())
            .unwrap_or_else(|| "{}".to_string());
        insert_message(
            &self.db,
            NewMessage {
                thread_id: run.thread_id,
                agent_id: run.agent_id,
                agent_run_id: Some(run.id),
                role: "tool".into(),
                message_type: "tool_result".into(),
                content: result_body.clone(),
                content_json: Some(result_body),
                source_type: "tool".into(),
                source_id: Some(call.id.to_string()),
                status: "complete".into(),
                created_at: now_ms,
                completed_at: Some(now_ms),
                title_if_empty: None,
            },
        )
        .await?;
        Ok(())
    }

    async fn stop_run(
        &self,
        user_message: &MessageRecord,
        run_id: Uuid,
        now_ms: i64,
        status: RunStatus,
        code: &str,
        message: &str,
    ) -> Result<RunOutcome, AppError> {
        self.apply_halt(
            user_message,
            run_id,
            now_ms,
            ToolHalt {
                status,
                code: code.to_string(),
                message: message.to_string(),
            },
        )
        .await
    }

    async fn enforce_global_budget(&self, now: i64) -> Result<(), AppError> {
        if self.config.global_daily_cost_limit > 0 {
            let spent = sum_cost_since(&self.db, utc_day_start_ms(now)).await?;
            if exceeds_limit(spent, self.config.global_daily_cost_limit) {
                return Err(AppError::Budget {
                    message: "已达到全局每日费用预算".into(),
                });
            }
        }
        if self.config.global_monthly_cost_limit > 0 {
            let spent = sum_cost_since(&self.db, utc_month_start_ms(now)).await?;
            if exceeds_limit(spent, self.config.global_monthly_cost_limit) {
                return Err(AppError::Budget {
                    message: "已达到全局每月费用预算".into(),
                });
            }
        }
        Ok(())
    }

    async fn fail_before_model(
        &self,
        user_message: &MessageRecord,
        run_id: Uuid,
        now_ms: i64,
        code: &str,
        message: &str,
    ) -> Result<RunOutcome, AppError> {
        let run = transition_run(
            &self.db,
            run_id,
            Transition {
                to: RunStatus::Failed,
                reason: message.to_string(),
                now_ms,
                wait_reason: None,
                error_json: Some(json!({ "code": code, "message": message }).to_string()),
                result_json: None,
            },
        )
        .await?;
        Ok(RunOutcome {
            user_message: user_message.clone(),
            run,
            assistant_message: None,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn finish_model_error(
        &self,
        user_message: &MessageRecord,
        run_id: Uuid,
        model_request_id: Uuid,
        now_ms: i64,
        latency_ms: i64,
        partial: String,
        err: ModelError,
    ) -> Result<RunOutcome, AppError> {
        let unknown = err.unknown_side_effect();
        let code = if unknown {
            "UNKNOWN_SIDE_EFFECT"
        } else {
            "PROVIDER_ERROR"
        };
        self.finish(
            user_message,
            RunFinish {
                run_id,
                now_ms,
                desired_status: if unknown {
                    RunStatus::Unknown
                } else {
                    RunStatus::Failed
                },
                reason: err.to_string(),
                result_json: None,
                error_json: Some(
                    json!({ "code": code, "message": err.to_string(), "partial": partial })
                        .to_string(),
                ),
                assistant: None,
                model_request_id,
                model_status: if unknown { "unknown" } else { "failed" }.into(),
                provider_request_id: None,
                response_metadata_json: Some(json!({}).to_string()),
                latency_ms,
                input_tokens: 0,
                output_tokens: 0,
                cached_tokens: 0,
                reasoning_tokens: 0,
                cost_microunits: 0,
                currency: "USD".into(),
                model_error_json: Some(
                    json!({ "code": code, "message": err.to_string(), "partial": partial })
                        .to_string(),
                ),
            },
        )
        .await
    }

    async fn finish(
        &self,
        user_message: &MessageRecord,
        finish: RunFinish,
    ) -> Result<RunOutcome, AppError> {
        let finished = finish_run(&self.db, finish).await?;
        tracing::info!(
            agent_run_id = %finished.run.id,
            status = finished.run.status.as_str(),
            "Agent Run 结束"
        );
        Ok(RunOutcome {
            user_message: user_message.clone(),
            run: finished.run,
            assistant_message: finished.assistant_message,
        })
    }
}

fn resolve_budget(config: &RuntimeConfig, raw: &str) -> Result<ResolvedBudget, AppError> {
    let value: Value = serde_json::from_str(raw).map_err(|_| AppError::Validation {
        message: "budget_config_json 不是有效的 JSON".into(),
    })?;
    Ok(ResolvedBudget {
        max_run_tokens: value
            .get("max_run_tokens")
            .and_then(Value::as_i64)
            .unwrap_or(config.max_run_tokens),
        max_run_cost_microunits: value
            .get("max_run_cost_microunits")
            .and_then(Value::as_i64)
            .unwrap_or(config.max_run_cost_microunits),
        max_run_duration_ms: value
            .get("max_run_duration_seconds")
            .and_then(Value::as_i64)
            .map(|seconds| seconds.saturating_mul(1_000))
            .unwrap_or(config.max_run_duration_ms),
    })
}
