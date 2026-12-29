//! 本地 Worker。配对码和长期凭据只存哈希。已经开始的任务在断线后进入 unknown，不自动再执行。

use std::sync::Arc;

use personal_agent_common::{sha256_hex, AppError, RunStatus, Uuid, WaitReason};
use personal_agent_database::repo::{
    append_audit, attach_pairing_worker,
    cancel_worker_jobs_for_run as db_cancel_worker_jobs_for_run, claim_worker_jobs_limited,
    confirm_worker_job_cancel, consume_pairing_code, credential_matches, finish_worker_job,
    get_agent, get_run, get_tool_call, get_worker, get_worker_job, insert_pairing_code,
    insert_worker, insert_worker_credential, link_artifact,
    list_cancelled_worker_jobs as db_list_cancelled_worker_jobs, list_stale_online_workers,
    list_tool_calls, mark_job_progress, mark_worker_offline, mark_worker_online,
    replace_worker_credential, requeue_unstarted_jobs, store_artifact, touch_worker,
    transition_run, unknown_started_jobs, validate_json_schema, worker_jobs_for_run,
    ArtifactRecord, NewAudit, PairingRecord, RunRecord, Transition, WorkerJobRecord, WorkerRecord,
};
use serde::Serialize;
use serde_json::{json, Value};

use crate::{AgentRuntime, RunOutcome};

/// ADR-042 default: a pairing code expires one hour after creation.
const PAIRING_TTL_MS: i64 = 3_600_000;

#[derive(Debug, Clone)]
pub struct WorkerHello {
    pub pairing_code: String,
    pub worker_id: String,
    pub credential: String,
    pub name: String,
    pub platform: String,
    pub version: String,
    pub capabilities: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct WorkerSession {
    pub worker_id: Uuid,
    /// 只在首次配对时返回一次。重连时为空。
    pub credential: String,
    /// 服务端用来确认这条连接仍持有当前凭据。不返回给客户端。
    #[serde(skip)]
    pub credential_hash: String,
    pub name: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct WorkerJobView {
    pub id: Uuid,
    pub tool_name: String,
    pub arguments_json: String,
    pub timeout_ms: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct PairingView {
    pub pairing: PairingRecord,
    /// 明文只出现在这次响应里，数据库保存哈希。
    pub code: String,
}

impl AgentRuntime {
    pub fn job_notify(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.job_notify)
    }

    /// API 取消 Run 的统一入口。除了标记 Run，还要取消尚未结束的 Worker 任务，
    /// 让连接循环尽快向 Worker 下发 JobCancel。
    /// 用户取消 Run。若仍有在途 Worker 任务，Run 保持 waiting，
    /// 直到 Worker 回传“进程树已退出”的 JobCancelled（或断线收口为 unknown / 失败）；
    /// 尚未派发或没有 Worker 任务的 Run 立即进入 cancelled。
    pub async fn cancel_run(&self, run_id: Uuid) -> Result<RunRecord, AppError> {
        let pending = self.cancel_worker_jobs_for_run(run_id).await?;
        if !pending.is_empty() {
            // 取消请求已持久化并会通过 job_notify 下发；此处只汇报当前（尚未终态）的 Run。
            return get_run(&self.db, run_id).await;
        }
        transition_run(
            &self.db,
            run_id,
            Transition {
                to: RunStatus::Cancelled,
                reason: "用户取消".into(),
                now_ms: self.now_ms(),
                wait_reason: None,
                error_json: None,
                result_json: None,
            },
        )
        .await
    }

    pub async fn cancel_worker_jobs_for_run(
        &self,
        run_id: Uuid,
    ) -> Result<Vec<WorkerJobRecord>, AppError> {
        let jobs = db_cancel_worker_jobs_for_run(&self.db, run_id, self.now_ms()).await?;
        if jobs.iter().any(|job| job.worker_id.is_some()) {
            self.job_notify.notify_waiters();
        }
        Ok(jobs)
    }

    /// gRPC 连接循环轮询：该 Worker 名下已经进入 cancelled 的任务。
    pub async fn cancelled_worker_jobs(
        &self,
        worker_id: Uuid,
    ) -> Result<Vec<WorkerJobRecord>, AppError> {
        db_list_cancelled_worker_jobs(&self.db, worker_id).await
    }

    /// 收到 Worker 对 JobCancel 的确认。被服务端取消的任务保持 cancelled；
    /// Worker 主动拒绝执行的其他任务仍按失败处理。
    pub async fn acknowledge_worker_cancel(
        &self,
        worker_id: Uuid,
        job_id: Uuid,
    ) -> Result<(), AppError> {
        let job = get_worker_job(&self.db, job_id).await?;
        if job.worker_id != Some(worker_id) {
            return Err(AppError::Permission {
                message: "任务不属于这个 Worker".into(),
            });
        }
        // 只有已登记取消请求且在途的任务才能被 JobCancelled 回执置为 cancelled。
        let updated = confirm_worker_job_cancel(&self.db, job_id, worker_id, self.now_ms()).await?;
        self.finalize_cancelled_worker_run(&updated, self.now_ms())
            .await?;
        Ok(())
    }

    /// 在途任务的取消被确认（或断线时确认从未开始）后，若同一 Run 的 Worker 任务都已收口，
    /// 才把仍等待 Worker 的 Run 推进到 cancelled。出现 unknown 时保持 unknown 语义。
    async fn finalize_cancelled_worker_run(
        &self,
        job: &WorkerJobRecord,
        now_ms: i64,
    ) -> Result<(), AppError> {
        let Some(call_id) = job.tool_call_id else {
            return Ok(());
        };
        let call = get_tool_call(&self.db, call_id).await?;
        let run = get_run(&self.db, call.agent_run_id).await?;
        if run.status != RunStatus::Waiting || run.wait_reason != Some(WaitReason::Worker) {
            return Ok(());
        }
        let jobs = worker_jobs_for_run(&self.db, run.id).await?;
        if jobs.iter().any(|item| {
            matches!(
                item.status.as_str(),
                "dispatched" | "acknowledged" | "running"
            )
        }) {
            return Ok(());
        }
        if let Some(unknown) = jobs.iter().find(|item| item.status == "unknown") {
            self.mark_run_unknown_after_worker(unknown, now_ms).await?;
            return Ok(());
        }
        transition_run(
            &self.db,
            run.id,
            Transition {
                to: RunStatus::Cancelled,
                reason: "用户取消，Worker 已确认任务退出".into(),
                now_ms,
                wait_reason: None,
                error_json: None,
                result_json: None,
            },
        )
        .await?;
        Ok(())
    }

    /// 取消与结果帧可能竞态；上传产物的分支据此丢弃已取消任务的延迟上传。
    pub async fn worker_job_status(
        &self,
        worker_id: Uuid,
        job_id: Uuid,
    ) -> Result<String, AppError> {
        let job = get_worker_job(&self.db, job_id).await?;
        if job.worker_id != Some(worker_id) {
            return Err(AppError::Permission {
                message: "任务不属于这个 Worker".into(),
            });
        }
        Ok(job.status)
    }

    pub async fn create_worker_pairing(&self, name: &str) -> Result<PairingView, AppError> {
        let code = random_secret();
        let now = self.now_ms();
        let pairing = insert_pairing_code(
            &self.db,
            name,
            &sha256_hex(code.as_bytes()),
            now.saturating_add(PAIRING_TTL_MS),
            now,
        )
        .await?;
        Ok(PairingView { pairing, code })
    }

    pub async fn accept_worker_hello(&self, hello: WorkerHello) -> Result<WorkerSession, AppError> {
        let _lifecycle = self.worker_lifecycle.lock().await;
        if hello.name.trim().is_empty()
            || hello.platform.trim().is_empty()
            || hello.version.trim().is_empty()
        {
            return Err(AppError::Validation {
                message: "Worker 的名称、平台和版本不能为空".into(),
            });
        }
        if hello.capabilities.is_empty()
            || hello.capabilities.iter().any(|item| item.trim().is_empty())
        {
            return Err(AppError::Validation {
                message: "Worker 必须声明至少一种能力".into(),
            });
        }
        let capabilities_json = json!(hello.capabilities).to_string();
        let now = self.now_ms();
        if !hello.pairing_code.trim().is_empty() {
            let pairing = consume_pairing_code(
                &self.db,
                &sha256_hex(hello.pairing_code.trim().as_bytes()),
                now,
            )
            .await
            .map_err(|_| AppError::Permission {
                message: "配对码无效或已经使用".into(),
            })?;
            let worker = insert_worker(
                &self.db,
                &pairing.name,
                hello.platform.trim(),
                hello.version.trim(),
                &capabilities_json,
                now,
            )
            .await?;
            attach_pairing_worker(&self.db, pairing.id, worker.id).await?;
            let credential = random_secret();
            let credential_hash = sha256_hex(credential.as_bytes());
            insert_worker_credential(&self.db, worker.id, &credential_hash, now).await?;
            self.job_notify.notify_one();
            return Ok(WorkerSession {
                worker_id: worker.id,
                credential,
                credential_hash,
                name: worker.name,
            });
        }
        let worker_id =
            Uuid::parse_str(hello.worker_id.trim()).map_err(|_| AppError::Permission {
                message: "Worker 身份无效".into(),
            })?;
        let credential_hash = sha256_hex(hello.credential.trim().as_bytes());
        if hello.credential.trim().is_empty()
            || !credential_matches(&self.db, worker_id, &credential_hash).await?
        {
            return Err(AppError::Permission {
                message: "Worker 凭据无效".into(),
            });
        }
        let worker = mark_worker_online(
            &self.db,
            worker_id,
            &capabilities_json,
            hello.platform.trim(),
            hello.version.trim(),
            now,
        )
        .await
        .map_err(|err| match err {
            AppError::Conflict { .. } => AppError::Permission {
                message: "Worker 已停用".into(),
            },
            other => other,
        })?;
        self.job_notify.notify_one();
        Ok(WorkerSession {
            worker_id: worker.id,
            credential: String::new(),
            credential_hash,
            name: worker.name,
        })
    }

    pub async fn credential_still_active(
        &self,
        worker_id: Uuid,
        token_hash: &str,
    ) -> Result<bool, AppError> {
        credential_matches(&self.db, worker_id, token_hash).await
    }

    /// 吊销当前凭据并颁发新的。明文只在返回值里出现一次，数据库和审计只保存哈希或环境无关的说明。
    /// 已经开始的任务不会在这里重试；连接方下一次心跳或任务通知时应断开。
    pub async fn rotate_worker_credential(
        &self,
        worker_id: Uuid,
        actor: &str,
    ) -> Result<String, AppError> {
        let worker = get_worker(&self.db, worker_id).await?;
        if matches!(worker.status.as_str(), "revoked" | "disabled") {
            return Err(AppError::Conflict {
                message: "Worker 已停用，不能轮换凭据".into(),
            });
        }
        let credential = random_secret();
        let hash = sha256_hex(credential.as_bytes());
        let now = self.now_ms();
        replace_worker_credential(&self.db, worker_id, &hash, now).await?;
        append_audit(
            &self.db,
            NewAudit {
                actor_type: "operator".into(),
                actor_id: actor.to_string(),
                action: "worker.credential_rotated".into(),
                resource_type: "worker".into(),
                resource_id: worker_id.to_string(),
                details_json: r#"{"effect":"previous credential revoked"}"#.into(),
                created_at: now,
            },
        )
        .await?;
        self.job_notify.notify_waiters();
        Ok(credential)
    }

    pub async fn worker_heartbeat(&self, worker_id: Uuid) -> Result<(), AppError> {
        let _lifecycle = self.worker_lifecycle.lock().await;
        let worker = get_worker(&self.db, worker_id).await?;
        if worker.status != "online" {
            return Err(AppError::Permission {
                message: "Worker 不在线".into(),
            });
        }
        if touch_worker(&self.db, worker_id, self.now_ms()).await? {
            Ok(())
        } else {
            Err(AppError::Permission {
                message: "Worker 不在线".into(),
            })
        }
    }

    pub async fn claim_worker_jobs(&self, worker_id: Uuid) -> Result<Vec<WorkerJobView>, AppError> {
        let _lifecycle = self.worker_lifecycle.lock().await;
        let worker = get_worker(&self.db, worker_id).await?;
        if worker.status != "online" {
            return Ok(Vec::new());
        }
        let capabilities = capability_set(&worker.capabilities_json);
        let now = self.now_ms();
        let lease_until = now.saturating_add(self.config.worker_job_lease_ms);
        let jobs = claim_worker_jobs_limited(
            &self.db,
            worker_id,
            capabilities,
            self.config.worker_jobs_limit.max(1),
            now,
            lease_until,
        )
        .await?;
        Ok(jobs.iter().filter_map(job_view).collect())
    }

    pub async fn note_worker_job(
        &self,
        worker_id: Uuid,
        job_id: Uuid,
        started: bool,
    ) -> Result<WorkerJobRecord, AppError> {
        let current = get_worker_job(&self.db, job_id).await?;
        if current.status == "cancelled" {
            return Ok(current);
        }
        mark_job_progress(
            &self.db,
            job_id,
            worker_id,
            if started { "running" } else { "acknowledged" },
            self.now_ms(),
        )
        .await
    }

    pub async fn accept_worker_artifact(
        &self,
        worker_id: Uuid,
        job_id: Uuid,
        filename: &str,
        mime_type: &str,
        bytes: &[u8],
    ) -> Result<ArtifactRecord, AppError> {
        let job = get_worker_job(&self.db, job_id).await?;
        if job.worker_id != Some(worker_id) {
            return Err(AppError::Permission {
                message: "任务不属于这个 Worker".into(),
            });
        }
        if !matches!(
            job.status.as_str(),
            "dispatched" | "acknowledged" | "running"
        ) {
            return Err(AppError::Conflict {
                message: "任务已经结束，不能再上传产物".into(),
            });
        }
        let record = store_artifact(
            &self.db,
            &self.config.artifact_root,
            self.config.artifact_max_bytes,
            filename,
            mime_type,
            bytes,
            "worker_job",
            job_id,
            self.now_ms(),
        )
        .await?;
        if let Some(call_id) = job.tool_call_id {
            let call = get_tool_call(&self.db, call_id).await?;
            let run = get_run(&self.db, call.agent_run_id).await?;
            link_artifact(
                &self.db,
                record.id,
                "agent",
                run.agent_id,
                "produced",
                self.now_ms(),
            )
            .await?;
        }
        Ok(record)
    }

    pub async fn complete_worker_job(
        &self,
        worker_id: Uuid,
        job_id: Uuid,
        result_json: &str,
    ) -> Result<RunOutcome, AppError> {
        serde_json::from_str::<Value>(result_json).map_err(|_| AppError::Validation {
            message: "Worker 结果必须是 JSON".into(),
        })?;
        if let Some(outcome) = self.cancelled_worker_outcome(job_id).await? {
            return Ok(outcome);
        }
        let job = get_worker_job(&self.db, job_id).await?;
        let request: Value = serde_json::from_str(&job.request_json).unwrap_or(Value::Null);
        if let Some(schema) = request.get("output_schema_json").and_then(Value::as_str) {
            let schema: Value = serde_json::from_str(schema).unwrap_or(Value::Null);
            let result: Value = serde_json::from_str(result_json).unwrap_or(Value::Null);
            if let Err(err) = validate_json_schema(&schema, &result) {
                return Err(AppError::Validation {
                    message: format!("Worker 结果不符合输出 schema：{err}"),
                });
            }
        }
        let now = self.now_ms();
        finish_worker_job(
            &self.db,
            job_id,
            worker_id,
            "succeeded",
            Some(result_json.to_string()),
            None,
            "succeeded",
            now,
        )
        .await?;
        self.resume_after_worker(job_id, true, None).await
    }

    pub async fn fail_worker_job(
        &self,
        worker_id: Uuid,
        job_id: Uuid,
        message: &str,
    ) -> Result<RunOutcome, AppError> {
        if let Some(outcome) = self.cancelled_worker_outcome(job_id).await? {
            return Ok(outcome);
        }
        let now = self.now_ms();
        let error_json = json!({ "code": "TOOL_ERROR", "message": message }).to_string();
        finish_worker_job(
            &self.db,
            job_id,
            worker_id,
            "failed",
            None,
            Some(error_json),
            "failed",
            now,
        )
        .await?;
        self.resume_after_worker(job_id, false, Some(message)).await
    }

    /// 已经被用户取消的任务可能仍有在途结果或失败帧到达；不能让 SQL 状态
    /// 更新冲突把整条 Worker 连接打断，也不能把已取消的 Run 再改回 failed。
    async fn cancelled_worker_outcome(&self, job_id: Uuid) -> Result<Option<RunOutcome>, AppError> {
        let job = get_worker_job(&self.db, job_id).await?;
        if job.status != "cancelled" {
            return Ok(None);
        }
        let Some(call_id) = job.tool_call_id else {
            return Ok(None);
        };
        let call = get_tool_call(&self.db, call_id).await?;
        let run = get_run(&self.db, call.agent_run_id).await?;
        let user_message = self.latest_user_message(run.thread_id).await?;
        Ok(Some(RunOutcome {
            user_message,
            run,
            assistant_message: None,
        }))
    }

    pub async fn worker_disconnected(&self, worker_id: Uuid) -> Result<(), AppError> {
        let _lifecycle = self.worker_lifecycle.lock().await;
        let now = self.now_ms();
        self.worker_disconnected_locked(worker_id, now).await
    }

    /// Apply one offline/requeue decision while the caller holds
    /// worker_lifecycle. Heartbeat, disconnect and stale reconciliation share
    /// this mutex, so a late heartbeat can never overwrite an offline decision
    /// made from an older last_seen_at observation.
    async fn worker_disconnected_locked(&self, worker_id: Uuid, now: i64) -> Result<(), AppError> {
        let unknown = unknown_started_jobs(&self.db, worker_id, now).await?;
        // 已登记取消但断线前尚未收到 JobStarted 的任务同样无法确认进程是否已启动；
        // unknown_started_jobs 会将其收口为 unknown 并清除取消请求，不会退回队列重派。
        requeue_unstarted_jobs(&self.db, worker_id, now).await?;
        mark_worker_offline(&self.db, worker_id, now).await?;
        for job in &unknown {
            self.mark_run_unknown_after_worker(job, now).await?;
        }
        self.job_notify.notify_one();
        Ok(())
    }

    pub async fn reconcile_workers(&self) -> Result<usize, AppError> {
        let now = self.now_ms();
        let deadline = now.saturating_sub(self.config.worker_offline_timeout_ms);
        let stale = list_stale_online_workers(&self.db, deadline).await?;
        let mut count = 0;
        for worker in stale {
            let _lifecycle = self.worker_lifecycle.lock().await;
            let current = get_worker(&self.db, worker.id).await?;
            let now = self.now_ms();
            let deadline = now.saturating_sub(self.config.worker_offline_timeout_ms);
            if current.status != "online"
                || current.last_seen_at.is_some_and(|seen| seen >= deadline)
            {
                continue;
            }
            self.worker_disconnected_locked(worker.id, now).await?;
            count += 1;
        }
        // 连接循环如果丢掉了一次通知，下一秒还能把仍在队列里的任务派出去。
        self.job_notify.notify_waiters();
        Ok(count)
    }

    pub async fn revoke_worker(&self, worker_id: Uuid) -> Result<WorkerRecord, AppError> {
        let worker =
            personal_agent_database::repo::revoke_worker(&self.db, worker_id, self.now_ms())
                .await?;
        let _ = self.worker_disconnected(worker_id).await;
        Ok(worker)
    }

    pub async fn list_worker_records(&self) -> Result<Vec<WorkerRecord>, AppError> {
        personal_agent_database::repo::list_workers(&self.db).await
    }

    async fn resume_after_worker(
        &self,
        job_id: Uuid,
        succeeded: bool,
        failure: Option<&str>,
    ) -> Result<RunOutcome, AppError> {
        let job = get_worker_job(&self.db, job_id).await?;
        let call_id = job.tool_call_id.ok_or_else(|| AppError::Conflict {
            message: "Worker 任务没有关联工具调用".into(),
        })?;
        let call = get_tool_call(&self.db, call_id).await?;
        let existing = get_run(&self.db, call.agent_run_id).await?;
        let agent = get_agent(&self.db, existing.agent_id).await?;
        let user_message = self.latest_user_message(existing.thread_id).await?;
        let now = self.now_ms();
        self.record_tool_result(&existing, &call, now).await?;
        if !succeeded {
            let message = failure.unwrap_or("Worker 确认工具失败");
            let run = transition_run(
                &self.db,
                existing.id,
                Transition {
                    to: RunStatus::Running,
                    reason: "Worker 返回了失败结果".into(),
                    now_ms: now,
                    wait_reason: None,
                    error_json: None,
                    result_json: None,
                },
            )
            .await?;
            let outcome = self
                .stop_run(
                    &user_message,
                    run.id,
                    now,
                    RunStatus::Failed,
                    "TOOL_ERROR",
                    message,
                )
                .await?;
            self.settle_task_after_run(&outcome.run).await?;
            self.maybe_auto_reflect(&outcome.run).await;
            return Ok(outcome);
        }
        let _permit = self.gate.try_acquire(agent.id)?;
        let running = transition_run(
            &self.db,
            existing.id,
            Transition {
                to: RunStatus::Running,
                reason: "Worker 已返回工具结果".into(),
                now_ms: now,
                wait_reason: None,
                error_json: None,
                result_json: None,
            },
        )
        .await?;
        let used = list_tool_calls(&self.db, running.id).await?.len() as u32;
        let started_at = running.started_at.unwrap_or(now);
        let outcome = self
            .drive_run(user_message, running, agent, started_at, used, None)
            .await?;
        self.settle_task_after_run(&outcome.run).await?;
        let run = get_run(&self.db, outcome.run.id).await?;
        let outcome = RunOutcome { run, ..outcome };
        self.maybe_auto_reflect(&outcome.run).await;
        Ok(outcome)
    }

    async fn mark_run_unknown_after_worker(
        &self,
        job: &WorkerJobRecord,
        now_ms: i64,
    ) -> Result<(), AppError> {
        let Some(call_id) = job.tool_call_id else {
            return Ok(());
        };
        let call = get_tool_call(&self.db, call_id).await?;
        let run = get_run(&self.db, call.agent_run_id).await?;
        if run.status != RunStatus::Waiting || run.wait_reason != Some(WaitReason::Worker) {
            return Ok(());
        }
        let running = transition_run(
            &self.db,
            run.id,
            Transition {
                to: RunStatus::Running,
                reason: "Worker 在任务开始后断开".into(),
                now_ms,
                wait_reason: None,
                error_json: None,
                result_json: None,
            },
        )
        .await?;
        transition_run(
            &self.db,
            running.id,
            Transition {
                to: RunStatus::Unknown,
                reason: "Worker 在任务开始后断开，不能确认结果".into(),
                now_ms,
                wait_reason: None,
                error_json: Some(
                    json!({
                        "code": "UNKNOWN_SIDE_EFFECT",
                        "message": "Worker 在任务开始后断开，不能确认结果",
                    })
                    .to_string(),
                ),
                result_json: None,
            },
        )
        .await?;
        Ok(())
    }
}

pub(crate) fn enqueue_worker_job_request(
    tool_name: &str,
    arguments: &Value,
    idempotency_key: Option<String>,
    timeout_ms: i64,
    output_schema_json: &str,
) -> Value {
    json!({
        "capability": tool_name,
        "tool_name": tool_name,
        "arguments": arguments,
        "timeout_ms": timeout_ms,
        "idempotency_key": idempotency_key,
        "output_schema_json": output_schema_json,
    })
}

fn job_view(job: &WorkerJobRecord) -> Option<WorkerJobView> {
    let request: Value = serde_json::from_str(&job.request_json).ok()?;
    Some(WorkerJobView {
        id: job.id,
        tool_name: request.get("tool_name")?.as_str()?.to_string(),
        arguments_json: request
            .get("arguments")
            .cloned()
            .unwrap_or(Value::Null)
            .to_string(),
        timeout_ms: request
            .get("timeout_ms")
            .and_then(Value::as_i64)
            .unwrap_or(30_000),
    })
}

fn capability_set(raw: &str) -> Vec<String> {
    serde_json::from_str::<Vec<String>>(raw).unwrap_or_default()
}

fn random_secret() -> String {
    let mut bytes = [0u8; 32];
    getrandom::getrandom(&mut bytes).expect("系统随机数不可用");
    hex::encode(bytes)
}
