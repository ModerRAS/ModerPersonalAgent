//! 反思是平行 Run。它读取主 Run 当时的修订，不改主 Run 的状态、结果和原有消息。

use personal_agent_common::{AppError, RunStatus, Uuid};
use personal_agent_database::repo::{
    decide_reflection as apply_decision, get_agent, get_reflection, get_run, insert_message,
    insert_run, insert_thread, latest_snapshot, list_messages, list_open_reflections,
    list_tool_calls, reflection_quota, reserve_reflection, settle_reflection, transition_run,
    MessageRecord, NewMessage, NewReflection, NewRun, NewThread, ReflectionRecord,
    ReflectionSettlement, RunRecord, Transition,
};
use serde::Serialize;
use serde_json::{json, Value};

use crate::AgentRuntime;

#[derive(Debug, Clone, Serialize)]
pub struct ReflectionView {
    pub reflection: ReflectionRecord,
    pub run: RunRecord,
    pub parent_run: RunRecord,
}

impl AgentRuntime {
    pub async fn reflect(
        &self,
        parent_run_id: Uuid,
        reflection_type: &str,
    ) -> Result<ReflectionView, AppError> {
        self.reconcile_reflections().await?;
        if !self.config.reflection_enabled {
            return Err(AppError::Conflict {
                message: "反思已关闭".into(),
            });
        }
        let reflection_type = reflection_type.trim();
        if !matches!(
            reflection_type,
            "planning" | "continuous" | "final" | "memory"
        ) {
            return Err(AppError::Validation {
                message: "reflection_type 只能是 planning、continuous、final 或 memory".into(),
            });
        }
        let parent = get_run(&self.db, parent_run_id).await?;
        if parent.fork_type == "reflection" {
            return Err(AppError::Validation {
                message: "不能对一次反思再发起反思".into(),
            });
        }
        let agent = get_agent(&self.db, parent.agent_id).await?;
        if agent.status.as_str() != "active" {
            return Err(AppError::Conflict {
                message: "Agent 未启用，不能反思".into(),
            });
        }
        let snapshot =
            latest_snapshot(&self.db, parent.id)
                .await?
                .ok_or_else(|| AppError::Validation {
                    message: "主 Run 还没有上下文快照，不能反思".into(),
                })?;
        let (total, in_flight) = reflection_quota(&self.db, parent.id).await?;
        if total >= i64::from(self.config.max_reflection_runs) {
            return Err(AppError::Budget {
                message: "反思次数已达上限".into(),
            });
        }
        if in_flight >= i64::from(self.config.max_parallel_reflections) {
            return Err(AppError::Overloaded {
                message: "平行反思已达上限".into(),
            });
        }

        let now = self.now_ms();
        let thread = insert_thread(
            &self.db,
            NewThread {
                owner_agent_id: agent.id,
                user_id: None,
                title: format!("反思 {}", &parent.id.to_string()[..8]),
                visibility: "private".into(),
                metadata_json: json!({
                    "purpose": "reflection",
                    "parent_run_id": parent.id,
                    "base_revision": snapshot.revision,
                })
                .to_string(),
                now_ms: now,
            },
        )
        .await?;
        let run = insert_run(
            &self.db,
            NewRun {
                agent_id: agent.id,
                agent_version_id: agent.active_version_id,
                thread_id: thread.id,
                task_id: None,
                task_step_id: None,
                parent_run_id: Some(parent.id),
                fork_type: "reflection".into(),
                trigger_type: "reflection".into(),
                input_json: Some(
                    json!({
                        "reflection_type": reflection_type,
                        "parent_run_id": parent.id,
                        "base_revision": snapshot.revision,
                    })
                    .to_string(),
                ),
                created_at: now,
            },
        )
        .await?;
        let reflection = match reserve_reflection(
            &self.db,
            NewReflection {
                run_id: run.id,
                parent_run_id: parent.id,
                base_revision: snapshot.revision,
                base_context_snapshot_id: snapshot.id,
                reflection_type: reflection_type.to_string(),
                status: "pending".into(),
                created_at: now,
            },
            i64::from(self.config.max_reflection_runs),
            i64::from(self.config.max_parallel_reflections),
        )
        .await
        {
            Ok(reflection) => reflection,
            Err(err) => {
                self.cancel_reflection_run(run.id, now).await?;
                return Err(err);
            }
        };

        if self.base_is_stale(parent.id, snapshot.revision).await? {
            self.cancel_reflection_run(run.id, self.now_ms()).await?;
            let reflection = settle_reflection(
                &self.db,
                reflection.id,
                ReflectionSettlement {
                    status: "stale".into(),
                    findings_json: "[]".into(),
                    suggested_actions_json: "[]".into(),
                },
            )
            .await?;
            return self.reflection_view(reflection).await;
        }

        let permit = match self.gate.try_acquire(agent.id) {
            Ok(permit) => permit,
            Err(err) => {
                self.cancel_reflection_run(run.id, self.now_ms()).await?;
                let _ = settle_reflection(
                    &self.db,
                    reflection.id,
                    ReflectionSettlement {
                        status: "cancelled".into(),
                        findings_json: "[]".into(),
                        suggested_actions_json: "[]".into(),
                    },
                )
                .await;
                return Err(err);
            }
        };
        let started = self.now_ms();
        let run = transition_run(
            &self.db,
            run.id,
            Transition {
                to: RunStatus::Running,
                reason: "开始只读反思".into(),
                now_ms: started,
                wait_reason: None,
                error_json: None,
                result_json: None,
            },
        )
        .await?;
        settle_reflection(
            &self.db,
            reflection.id,
            ReflectionSettlement {
                status: "running".into(),
                findings_json: "[]".into(),
                suggested_actions_json: "[]".into(),
            },
        )
        .await?;
        let transcript = self.parent_transcript(parent.thread_id).await?;
        let briefing = format!(
            "请只读反思下面这次已经发生的执行。不要调用工具，也不要改写主 Run。\n反思类型：{reflection_type}\n主 Run：{}\n基础修订：{}\n\n{transcript}",
            parent.id, snapshot.revision
        );
        let user_message = insert_message(
            &self.db,
            NewMessage {
                thread_id: thread.id,
                agent_id: agent.id,
                agent_run_id: None,
                role: "user".into(),
                message_type: "reflection".into(),
                content: briefing,
                content_json: None,
                source_type: "reflection".into(),
                source_id: Some(reflection.id.to_string()),
                status: "complete".into(),
                created_at: started,
                completed_at: Some(started),
                title_if_empty: None,
            },
        )
        .await?;
        let outcome = match self
            .drive_run(user_message, run, agent, started, 0, None)
            .await
        {
            Ok(outcome) => outcome,
            Err(err) => {
                drop(permit);
                let _ = settle_reflection(
                    &self.db,
                    reflection.id,
                    ReflectionSettlement {
                        status: "failed".into(),
                        findings_json: "[]".into(),
                        suggested_actions_json: "[]".into(),
                    },
                )
                .await;
                return Err(err);
            }
        };
        drop(permit);
        let (status, findings, actions) = self
            .reflection_result(
                parent.id,
                snapshot.revision,
                &outcome.run,
                &outcome.assistant_message,
            )
            .await?;
        let reflection = settle_reflection(
            &self.db,
            reflection.id,
            ReflectionSettlement {
                status,
                findings_json: findings,
                suggested_actions_json: actions,
            },
        )
        .await?;
        self.reflection_view(reflection).await
    }

    pub async fn review_reflection(
        &self,
        reflection_id: Uuid,
        decision: &str,
    ) -> Result<ReflectionView, AppError> {
        let current = get_reflection(&self.db, reflection_id).await?;
        let parent = get_run(&self.db, current.parent_run_id).await?;
        let now = self.now_ms();
        let injection = if decision == "accept" {
            Some(NewMessage {
                thread_id: parent.thread_id,
                agent_id: parent.agent_id,
                agent_run_id: None,
                role: "system".into(),
                message_type: "context_injection".into(),
                content: injection_text(&current.findings_json),
                content_json: Some(current.findings_json.clone()),
                source_type: "reflection".into(),
                source_id: Some(current.id.to_string()),
                status: "complete".into(),
                created_at: now,
                completed_at: Some(now),
                title_if_empty: None,
            })
        } else {
            None
        };
        let reflection = apply_decision(
            &self.db,
            reflection_id,
            decision,
            now,
            injection,
            current.base_revision,
        )
        .await?;
        self.reflection_view(reflection).await
    }

    pub async fn maybe_auto_reflect(&self, run: &RunRecord) {
        if !self.config.reflection_enabled || self.config.reflection_policy == "manual" {
            return;
        }
        if run.status != RunStatus::Succeeded
            || run.fork_type != "normal"
            || run.trigger_type != "user"
        {
            return;
        }
        if self.config.reflection_policy == "risk_based" {
            match list_tool_calls(&self.db, run.id).await {
                Ok(calls) if !calls.is_empty() => {}
                _ => return,
            }
        } else if self.config.reflection_policy != "always" {
            return;
        }
        if let Err(err) = self.reflect(run.id, "final").await {
            tracing::warn!(
                error = %err,
                parent_run_id = %run.id,
                "自动反思没有完成，主 Run 保持原结果"
            );
        }
    }

    pub async fn reconcile_reflections(&self) -> Result<usize, AppError> {
        let open = list_open_reflections(&self.db).await?;
        let mut settled = 0;
        for reflection in open {
            let run = get_run(&self.db, reflection.run_id).await?;
            let now = self.now_ms();
            let settlement = match run.status {
                RunStatus::Pending => {
                    self.cancel_reflection_run(run.id, now).await?;
                    Some(ReflectionSettlement {
                        status: "cancelled".into(),
                        findings_json: "[]".into(),
                        suggested_actions_json: "[]".into(),
                    })
                }
                RunStatus::Succeeded => {
                    let text = self.assistant_text(run.thread_id, run.id).await?;
                    let (status, findings, actions) = self
                        .classify_success(reflection.parent_run_id, reflection.base_revision, &text)
                        .await?;
                    Some(ReflectionSettlement {
                        status,
                        findings_json: findings,
                        suggested_actions_json: actions,
                    })
                }
                RunStatus::Failed | RunStatus::Unknown => Some(ReflectionSettlement {
                    status: "failed".into(),
                    findings_json: "[]".into(),
                    suggested_actions_json: "[]".into(),
                }),
                RunStatus::Cancelled => Some(ReflectionSettlement {
                    status: "cancelled".into(),
                    findings_json: "[]".into(),
                    suggested_actions_json: "[]".into(),
                }),
                RunStatus::Running | RunStatus::Waiting => None,
            };
            if let Some(settlement) = settlement {
                settle_reflection(&self.db, reflection.id, settlement).await?;
                settled += 1;
            }
        }
        Ok(settled)
    }

    async fn reflection_result(
        &self,
        parent_run_id: Uuid,
        base_revision: i64,
        run: &RunRecord,
        assistant: &Option<MessageRecord>,
    ) -> Result<(String, String, String), AppError> {
        let text = assistant
            .as_ref()
            .map(|message| message.content.clone())
            .unwrap_or_default();
        let result = match run.status {
            RunStatus::Succeeded => {
                self.classify_success(parent_run_id, base_revision, &text)
                    .await?
            }
            RunStatus::Cancelled => ("cancelled".into(), "[]".into(), "[]".into()),
            _ => ("failed".into(), "[]".into(), "[]".into()),
        };
        Ok(result)
    }

    async fn classify_success(
        &self,
        parent_run_id: Uuid,
        base_revision: i64,
        text: &str,
    ) -> Result<(String, String, String), AppError> {
        let (findings, actions) = parse_reflection_output(text);
        let status = if self.base_is_stale(parent_run_id, base_revision).await? {
            "stale"
        } else {
            "succeeded"
        };
        Ok((status.into(), findings, actions))
    }

    async fn base_is_stale(
        &self,
        parent_run_id: Uuid,
        base_revision: i64,
    ) -> Result<bool, AppError> {
        let parent = get_run(&self.db, parent_run_id).await?;
        let latest = latest_snapshot(&self.db, parent_run_id)
            .await?
            .map(|snapshot| snapshot.revision)
            .unwrap_or(0);
        Ok(parent.execution_revision > base_revision || latest > base_revision)
    }

    async fn parent_transcript(&self, thread_id: Uuid) -> Result<String, AppError> {
        let messages = list_messages(&self.db, thread_id, self.config.history_limit, 0).await?;
        let mut text = String::from("[transcript]\n");
        for message in messages {
            text.push_str(&format!("{}: {}\n", message.role, message.content));
        }
        Ok(text)
    }

    async fn assistant_text(&self, thread_id: Uuid, run_id: Uuid) -> Result<String, AppError> {
        let messages = list_messages(&self.db, thread_id, 200, 0).await?;
        Ok(messages
            .into_iter()
            .rev()
            .find(|message| message.agent_run_id == Some(run_id) && message.role == "assistant")
            .map(|message| message.content)
            .unwrap_or_default())
    }

    async fn cancel_reflection_run(&self, run_id: Uuid, now_ms: i64) -> Result<(), AppError> {
        let run = get_run(&self.db, run_id).await?;
        if run.status != RunStatus::Pending && run.status != RunStatus::Running {
            return Ok(());
        }
        transition_run(
            &self.db,
            run_id,
            Transition {
                to: RunStatus::Cancelled,
                reason: "反思没有执行".into(),
                now_ms,
                wait_reason: None,
                error_json: None,
                result_json: None,
            },
        )
        .await?;
        Ok(())
    }

    async fn reflection_view(
        &self,
        reflection: ReflectionRecord,
    ) -> Result<ReflectionView, AppError> {
        let run = get_run(&self.db, reflection.run_id).await?;
        let parent_run = get_run(&self.db, reflection.parent_run_id).await?;
        Ok(ReflectionView {
            reflection,
            run,
            parent_run,
        })
    }
}

fn parse_reflection_output(text: &str) -> (String, String) {
    let trimmed = text.trim();
    let parsed = serde_json::from_str::<Value>(trimmed).ok().or_else(|| {
        let start = trimmed.find('{')?;
        let end = trimmed.rfind('}')?;
        (end >= start).then(|| serde_json::from_str::<Value>(&trimmed[start..=end]).ok())?
    });
    if let Some(findings) = parsed.as_ref().and_then(|value| value.get("findings")) {
        if findings.is_array() {
            let actions = parsed
                .as_ref()
                .and_then(|value| value.get("suggested_actions"))
                .filter(|value| value.is_array())
                .cloned()
                .unwrap_or_else(|| json!([]));
            return (findings.to_string(), actions.to_string());
        }
    }
    (json!([{ "summary": trimmed }]).to_string(), "[]".into())
}

fn injection_text(findings_json: &str) -> String {
    let summaries = serde_json::from_str::<Value>(findings_json)
        .ok()
        .and_then(|value| value.as_array().cloned())
        .unwrap_or_default()
        .into_iter()
        .filter_map(|item| {
            item.get("summary")
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .collect::<Vec<_>>();
    if summaries.is_empty() {
        format!("反思发现：{findings_json}")
    } else {
        format!("反思发现：{}", summaries.join("；"))
    }
}
