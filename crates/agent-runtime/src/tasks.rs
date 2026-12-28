//! 任务引擎按依赖顺序执行步骤。每个步骤是一次 Agent Run。
//! 未知副作用不会自动重试，也不会继续启动新的步骤。

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use personal_agent_common::{AppError, RunStatus, Uuid};
use personal_agent_database::repo::{
    can_transition_step, create_task, find_task_by_idempotency, get_agent, get_task, insert_thread,
    latest_run_for_step, list_dependencies, list_running_tasks, list_runs_for_task, list_steps,
    step_content, task_thread_id, transition_run, transition_step, transition_task, CreatedTask,
    NewTask, NewTaskStep, NewThread, StepDependency, StepRecord, TaskRecord, Transition,
};
use serde::Serialize;
use serde_json::json;

use crate::{AgentRuntime, HandleMessage};

#[derive(Debug, Clone)]
pub struct TaskSpec {
    pub title: String,
    pub description: String,
    pub assigned_agent_id: Uuid,
    pub failure_policy: String,
    pub idempotency_key: Option<String>,
    pub steps: Vec<TaskStepSpec>,
}

#[derive(Debug, Clone)]
pub struct TaskStepSpec {
    pub name: String,
    pub content: String,
    pub max_retries: i64,
    pub depends_on: Vec<usize>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TaskView {
    pub task: TaskRecord,
    pub steps: Vec<StepRecord>,
    pub replayed: bool,
}

/// In-process coordination for tasks whose cancellation is being committed.
///
/// Cancellation writes runs and steps before the task itself becomes
/// Cancelled. A drive loop can observe one of those earlier writes and fail
/// with a transition Conflict before the task row is updated. Registering the
/// cancellation before any write lets such a drive wait for cleanup to finish
/// and then report the committed cancelled view. This is process-local, like
/// the V1 runtime that owns these rows.
#[derive(Clone, Default)]
pub(crate) struct TaskCancellationRegistry {
    inner: Arc<Mutex<HashMap<Uuid, Arc<TaskCancellation>>>>,
}

pub(crate) struct TaskCancellation {
    finished: AtomicBool,
    notify: tokio::sync::Notify,
}

impl TaskCancellation {
    fn new() -> Self {
        Self {
            finished: AtomicBool::new(false),
            notify: tokio::sync::Notify::new(),
        }
    }

    async fn wait(&self) {
        let notified = self.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.finished.load(Ordering::Acquire) {
            return;
        }
        notified.await;
    }
}

pub(crate) struct TaskCancellationGuard {
    registry: TaskCancellationRegistry,
    task_id: Uuid,
    signal: Arc<TaskCancellation>,
}

impl Drop for TaskCancellationGuard {
    fn drop(&mut self) {
        self.signal.finished.store(true, Ordering::Release);
        self.registry
            .inner
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&self.task_id);
        self.signal.notify.notify_waiters();
    }
}

impl TaskCancellationRegistry {
    pub(crate) fn begin(
        &self,
        task_id: Uuid,
    ) -> Result<TaskCancellationGuard, Arc<TaskCancellation>> {
        let mut inner = self.inner.lock().unwrap_or_else(|error| error.into_inner());
        if let Some(existing) = inner.get(&task_id) {
            return Err(Arc::clone(existing));
        }
        let signal = Arc::new(TaskCancellation::new());
        inner.insert(task_id, Arc::clone(&signal));
        Ok(TaskCancellationGuard {
            registry: self.clone(),
            task_id,
            signal,
        })
    }

    fn active(&self, task_id: Uuid) -> Option<Arc<TaskCancellation>> {
        self.inner
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(&task_id)
            .cloned()
    }
}

impl AgentRuntime {
    pub async fn run_task(&self, spec: TaskSpec) -> Result<TaskView, AppError> {
        if let Some(key) = spec.idempotency_key.as_deref() {
            if let Some(existing) = find_task_by_idempotency(self.db(), key).await? {
                return self.view(existing.id, true).await;
            }
        }
        let agent = get_agent(self.db(), spec.assigned_agent_id).await?;
        if agent.status.as_str() != "active" {
            return Err(AppError::Conflict {
                message: "Agent 未启用，不能执行任务".into(),
            });
        }
        let now = self.now_ms();
        let thread = insert_thread(
            self.db(),
            NewThread {
                owner_agent_id: agent.id,
                user_id: None,
                title: spec.title.clone(),
                visibility: "private".into(),
                metadata_json: "{}".into(),
                now_ms: now,
            },
        )
        .await?;
        let created = create_task(
            self.db(),
            NewTask {
                title: spec.title,
                description: spec.description,
                failure_policy: spec.failure_policy,
                assigned_agent_id: agent.id,
                idempotency_key: spec.idempotency_key,
                thread_id: thread.id,
                now_ms: now,
                steps: spec
                    .steps
                    .into_iter()
                    .map(|step| NewTaskStep {
                        name: step.name,
                        content: step.content,
                        max_retries: step.max_retries,
                        depends_on: step.depends_on,
                    })
                    .collect(),
            },
        )
        .await?;
        if !created.created {
            return Ok(view_of(created, true));
        }
        self.drive(created.task.id, false).await
    }

    pub async fn cancel_task(&self, task_id: Uuid) -> Result<TaskView, AppError> {
        let task = get_task(self.db(), task_id).await?;
        if task.status == RunStatus::Cancelled {
            return self.view(task_id, false).await;
        }
        if !personal_agent_common::can_transition_run(task.status, RunStatus::Cancelled) {
            return Err(AppError::Conflict {
                message: format!("任务状态为 {}，不能取消", task.status.as_str()),
            });
        }
        let _cancellation = match self.task_cancellations.begin(task_id) {
            Ok(guard) => guard,
            Err(existing) => {
                existing.wait().await;
                return self.view(task_id, false).await;
            }
        };
        // Re-read after registering: a concurrent drive or an earlier
        // cancellation may have changed the task since the first check.
        let task = get_task(self.db(), task_id).await?;
        if task.status == RunStatus::Cancelled {
            return self.view(task_id, false).await;
        }
        if !personal_agent_common::can_transition_run(task.status, RunStatus::Cancelled) {
            return Err(AppError::Conflict {
                message: format!("任务状态为 {}，不能取消", task.status.as_str()),
            });
        }
        let now = self.now_ms();
        for run in list_runs_for_task(self.db(), task_id).await? {
            if matches!(
                run.status,
                RunStatus::Pending | RunStatus::Running | RunStatus::Waiting
            ) && transition_run(
                self.db(),
                run.id,
                Transition {
                    to: RunStatus::Cancelled,
                    reason: "任务被取消".into(),
                    now_ms: now,
                    wait_reason: None,
                    error_json: None,
                    result_json: None,
                },
            )
            .await
            .is_ok()
            {
                let _ = self.cancel_worker_jobs_for_run(run.id).await;
            }
        }
        for step in list_steps(self.db(), task_id).await? {
            if matches!(step.status.as_str(), "pending" | "ready" | "waiting") {
                let _ = transition_step(
                    self.db(),
                    step.id,
                    &step.status,
                    "cancelled",
                    now,
                    None,
                    None,
                    false,
                )
                .await;
            }
        }
        if get_task(self.db(), task_id).await?.status == task.status {
            transition_task(
                self.db(),
                task_id,
                task.status,
                RunStatus::Cancelled,
                now,
                Some(json!({ "code": "CANCELLED", "message": "任务已取消" }).to_string()),
                None,
            )
            .await?;
        }
        self.view(task_id, false).await
    }

    pub async fn resume_task(&self, task_id: Uuid) -> Result<TaskView, AppError> {
        let task = get_task(self.db(), task_id).await?;
        if task.status != RunStatus::Waiting {
            return Err(AppError::Conflict {
                message: "只有等待中的任务可以恢复".into(),
            });
        }
        if task.failure_policy != "manual_recovery" {
            return Err(AppError::Conflict {
                message: "当前等待不是人工恢复，不能用这个接口继续".into(),
            });
        }
        let steps = list_steps(self.db(), task_id).await?;
        if steps.iter().any(|step| step.status == "waiting") {
            return Err(AppError::Conflict {
                message: "有步骤仍在等待审批，不能恢复任务".into(),
            });
        }
        transition_task(
            self.db(),
            task_id,
            RunStatus::Waiting,
            RunStatus::Running,
            self.now_ms(),
            None,
            None,
        )
        .await?;
        self.drive(task_id, true).await
    }

    pub async fn recover_tasks(&self) -> Result<Vec<Uuid>, AppError> {
        let mut recovered = Vec::new();
        for task in list_running_tasks(self.db()).await? {
            self.reconcile_running_steps(&task).await?;
            let steps = list_steps(self.db(), task.id).await?;
            if steps.iter().any(|step| step.status == "unknown") {
                self.mark_task(
                    &task,
                    RunStatus::Unknown,
                    "UNKNOWN_SIDE_EFFECT",
                    "任务步骤的执行结果不确定，没有自动继续",
                )
                .await?;
            } else if steps.iter().any(|step| step.status == "waiting") {
                self.mark_task(&task, RunStatus::Waiting, "WAITING", "任务有步骤仍在等待")
                    .await?;
            } else {
                self.drive(task.id, false).await?;
            }
            recovered.push(task.id);
        }
        Ok(recovered)
    }

    async fn drive(&self, task_id: Uuid, resumed: bool) -> Result<TaskView, AppError> {
        let result = self.drive_inner(task_id, resumed).await;
        self.finish_drive_result(task_id, result).await
    }

    /// Cancellation may commit between a drive loop's durable read and its
    /// next conditional task/step transition (including before the first step
    /// starts). The resulting conflict is expected: once Cancelled is durable,
    /// callers get the committed cancelled view instead of a spurious 409.
    /// Any error while the task is not Cancelled is returned unchanged.
    pub(crate) async fn finish_drive_result(
        &self,
        task_id: Uuid,
        result: Result<TaskView, AppError>,
    ) -> Result<TaskView, AppError> {
        match result {
            Ok(view) => Ok(view),
            Err(error) => loop {
                if let Some(cancellation) = self.task_cancellations.active(task_id) {
                    cancellation.wait().await;
                    continue;
                }
                if get_task(self.db(), task_id).await?.status == RunStatus::Cancelled {
                    return self.view(task_id, false).await;
                }
                if self.task_cancellations.active(task_id).is_some() {
                    continue;
                }
                return Err(error);
            },
        }
    }

    async fn drive_inner(&self, task_id: Uuid, resumed: bool) -> Result<TaskView, AppError> {
        let initial = list_steps(self.db(), task_id).await?;
        let bound = initial.len().saturating_mul(8).saturating_add(4).max(4);
        for _ in 0..bound {
            let task = get_task(self.db(), task_id).await?;
            if matches!(
                task.status,
                RunStatus::Succeeded
                    | RunStatus::Failed
                    | RunStatus::Cancelled
                    | RunStatus::Unknown
                    | RunStatus::Waiting
            ) {
                break;
            }
            if task.status == RunStatus::Pending {
                transition_task(
                    self.db(),
                    task_id,
                    RunStatus::Pending,
                    RunStatus::Running,
                    self.now_ms(),
                    None,
                    None,
                )
                .await?;
            }
            self.skip_blocked(task_id).await?;
            self.promote_ready(task_id).await?;
            let task = get_task(self.db(), task_id).await?;
            let steps = list_steps(self.db(), task_id).await?;
            if steps.iter().any(|step| step.status == "unknown") {
                self.mark_task(
                    &task,
                    RunStatus::Unknown,
                    "UNKNOWN_SIDE_EFFECT",
                    "任务步骤的执行结果不确定，没有自动继续",
                )
                .await?;
                break;
            }
            if steps.iter().any(|step| step.status == "waiting") {
                self.mark_task(&task, RunStatus::Waiting, "WAITING", "任务有步骤仍在等待")
                    .await?;
                break;
            }
            if self.stop_for_failure_policy(&task, &steps, resumed).await? {
                break;
            }
            let ready = steps.iter().find(|step| step.status == "ready").cloned();
            let Some(step) = ready else {
                self.finalize(&task, &steps).await?;
                break;
            };
            if let Err(err) = self.run_step(&task, &step).await {
                // 任务可能在这个 await 期间被用户取消：此时步骤状态冲突是预期竞态，
                // 不应让最初创建任务的 HTTP 请求得到 409。
                if get_task(self.db(), task_id).await?.status == RunStatus::Cancelled {
                    break;
                }
                return Err(err);
            }
        }
        let task = get_task(self.db(), task_id).await?;
        if task.status == RunStatus::Running || task.status == RunStatus::Pending {
            let steps = list_steps(self.db(), task_id).await?;
            self.finalize(&task, &steps).await?;
        }
        self.view(task_id, false).await
    }

    async fn run_step(&self, task: &TaskRecord, step: &StepRecord) -> Result<(), AppError> {
        let now = self.now_ms();
        transition_step(
            self.db(),
            step.id,
            "ready",
            "running",
            now,
            None,
            None,
            false,
        )
        .await?;
        let content = step_content(step)?;
        let thread_id = task_thread_id(task)?;
        let outcome = self
            .handle_user_message(HandleMessage {
                thread_id,
                content,
                on_delta: None,
                task_id: Some(task.id),
                task_step_id: Some(step.id),
            })
            .await?;
        let current_task = get_task(self.db(), task.id).await?;
        let run_status = outcome.run.status;
        if current_task.status == RunStatus::Cancelled || run_status == RunStatus::Cancelled {
            let _ = transition_step(
                self.db(),
                step.id,
                "running",
                "cancelled",
                self.now_ms(),
                Some(outcome.run.id),
                None,
                false,
            )
            .await;
            if current_task.status == RunStatus::Running {
                self.mark_task(
                    &current_task,
                    RunStatus::Cancelled,
                    "CANCELLED",
                    "任务步骤已取消",
                )
                .await?;
            }
            return Ok(());
        }
        match run_status {
            RunStatus::Succeeded => {
                let result = outcome
                    .assistant_message
                    .as_ref()
                    .map(|message| json!({ "content": message.content }).to_string());
                transition_step(
                    self.db(),
                    step.id,
                    "running",
                    "succeeded",
                    self.now_ms(),
                    Some(outcome.run.id),
                    result,
                    false,
                )
                .await?;
            }
            RunStatus::Unknown => {
                transition_step(
                    self.db(),
                    step.id,
                    "running",
                    "unknown",
                    self.now_ms(),
                    Some(outcome.run.id),
                    None,
                    false,
                )
                .await?;
                self.mark_task(
                    &current_task,
                    RunStatus::Unknown,
                    "UNKNOWN_SIDE_EFFECT",
                    "步骤执行结果不确定，没有自动重试",
                )
                .await?;
            }
            RunStatus::Waiting => {
                transition_step(
                    self.db(),
                    step.id,
                    "running",
                    "waiting",
                    self.now_ms(),
                    Some(outcome.run.id),
                    None,
                    false,
                )
                .await?;
                self.mark_task(&current_task, RunStatus::Waiting, "WAITING", "步骤正在等待")
                    .await?;
            }
            RunStatus::Cancelled => {}
            RunStatus::Failed | RunStatus::Pending | RunStatus::Running => {
                self.fail_step(&current_task, step, outcome.run.id, outcome.run.error_json)
                    .await?;
            }
        }
        Ok(())
    }

    async fn fail_step(
        &self,
        task: &TaskRecord,
        step: &StepRecord,
        run_id: Uuid,
        error_json: Option<String>,
    ) -> Result<(), AppError> {
        let retries_left =
            task.failure_policy == "retry_then_fail" && step.retry_count < step.max_retries;
        if retries_left {
            transition_step(
                self.db(),
                step.id,
                "running",
                "ready",
                self.now_ms(),
                Some(run_id),
                None,
                true,
            )
            .await?;
            return Ok(());
        }
        transition_step(
            self.db(),
            step.id,
            "running",
            "failed",
            self.now_ms(),
            Some(run_id),
            None,
            false,
        )
        .await?;
        match task.failure_policy.as_str() {
            "continue_on_error" => Ok(()),
            "manual_recovery" => self
                .mark_task(
                    task,
                    RunStatus::Waiting,
                    "MANUAL_RECOVERY",
                    "步骤失败，等待人工恢复",
                )
                .await
                .map(|_| ()),
            _ => {
                self.cancel_unstarted(task.id).await?;
                self.mark_task(
                    task,
                    RunStatus::Failed,
                    "TASK_FAILED",
                    error_json.as_deref().unwrap_or("步骤失败，任务停止"),
                )
                .await
                .map(|_| ())
            }
        }
    }

    async fn stop_for_failure_policy(
        &self,
        task: &TaskRecord,
        steps: &[StepRecord],
        resumed: bool,
    ) -> Result<bool, AppError> {
        let any_failed = steps.iter().any(|step| step.status == "failed");
        if !any_failed {
            return Ok(false);
        }
        match task.failure_policy.as_str() {
            "continue_on_error" => Ok(false),
            "retry_then_fail" => {
                let can_retry = steps
                    .iter()
                    .any(|step| step.status == "failed" && step.retry_count < step.max_retries);
                if can_retry {
                    for step in steps.iter().filter(|step| {
                        step.status == "failed" && step.retry_count < step.max_retries
                    }) {
                        transition_step(
                            self.db(),
                            step.id,
                            "failed",
                            "ready",
                            self.now_ms(),
                            None,
                            None,
                            true,
                        )
                        .await?;
                    }
                    Ok(false)
                } else {
                    self.cancel_unstarted(task.id).await?;
                    self.mark_task(task, RunStatus::Failed, "TASK_FAILED", "步骤重试后仍然失败")
                        .await?;
                    Ok(true)
                }
            }
            "manual_recovery" if !resumed => {
                if task.status == RunStatus::Running {
                    self.mark_task(
                        task,
                        RunStatus::Waiting,
                        "MANUAL_RECOVERY",
                        "步骤失败，等待人工恢复",
                    )
                    .await?;
                }
                Ok(true)
            }
            "manual_recovery" => Ok(false),
            _ => {
                self.cancel_unstarted(task.id).await?;
                if task.status == RunStatus::Running {
                    self.mark_task(task, RunStatus::Failed, "TASK_FAILED", "步骤失败，任务停止")
                        .await?;
                }
                Ok(true)
            }
        }
    }

    async fn finalize(&self, task: &TaskRecord, steps: &[StepRecord]) -> Result<(), AppError> {
        if task.status != RunStatus::Running && task.status != RunStatus::Pending {
            return Ok(());
        }
        if steps.iter().any(|step| step.status == "unknown") {
            return self
                .mark_task(
                    task,
                    RunStatus::Unknown,
                    "UNKNOWN_SIDE_EFFECT",
                    "任务步骤的执行结果不确定",
                )
                .await
                .map(|_| ());
        }
        if steps.iter().any(|step| step.status == "waiting") {
            return self
                .mark_task(task, RunStatus::Waiting, "WAITING", "任务有步骤仍在等待")
                .await
                .map(|_| ());
        }
        if steps
            .iter()
            .any(|step| matches!(step.status.as_str(), "ready" | "running" | "pending"))
        {
            return Ok(());
        }
        if steps.iter().any(|step| step.status == "failed") {
            return self
                .mark_task(task, RunStatus::Failed, "TASK_FAILED", "有步骤失败")
                .await
                .map(|_| ());
        }
        if steps.iter().any(|step| step.status == "cancelled") {
            return self
                .mark_task(task, RunStatus::Cancelled, "CANCELLED", "有步骤被取消")
                .await
                .map(|_| ());
        }
        if steps.iter().any(|step| step.status == "succeeded") {
            return self
                .mark_task(task, RunStatus::Succeeded, "OK", "任务步骤已完成")
                .await
                .map(|_| ());
        }
        self.mark_task(task, RunStatus::Failed, "TASK_FAILED", "没有成功的步骤")
            .await
            .map(|_| ())
    }

    async fn mark_task(
        &self,
        task: &TaskRecord,
        to: RunStatus,
        code: &str,
        message: &str,
    ) -> Result<(), AppError> {
        let current = get_task(self.db(), task.id).await?;
        if current.status == to {
            return Ok(());
        }
        if !personal_agent_common::can_transition_run(current.status, to) {
            return Ok(());
        }
        let error_json = (to != RunStatus::Succeeded)
            .then(|| json!({ "code": code, "message": message }).to_string());
        let result_json = (to == RunStatus::Succeeded).then(|| json!({ "ok": true }).to_string());
        transition_task(
            self.db(),
            task.id,
            current.status,
            to,
            self.now_ms(),
            error_json,
            result_json,
        )
        .await?;
        Ok(())
    }

    async fn promote_ready(&self, task_id: Uuid) -> Result<(), AppError> {
        let steps = list_steps(self.db(), task_id).await?;
        let deps = dependency_map(&list_dependencies(self.db(), task_id).await?);
        let by_id: HashMap<Uuid, &StepRecord> = steps.iter().map(|step| (step.id, step)).collect();
        for step in &steps {
            if step.status != "pending" {
                continue;
            }
            let ready = deps
                .get(&step.id)
                .map(|ids| {
                    ids.iter().all(|id| {
                        by_id
                            .get(id)
                            .map(|dep| dep.status == "succeeded")
                            .unwrap_or(false)
                    })
                })
                .unwrap_or(true);
            if ready {
                transition_step(
                    self.db(),
                    step.id,
                    "pending",
                    "ready",
                    self.now_ms(),
                    None,
                    None,
                    false,
                )
                .await?;
            }
        }
        Ok(())
    }

    async fn skip_blocked(&self, task_id: Uuid) -> Result<(), AppError> {
        loop {
            let steps = list_steps(self.db(), task_id).await?;
            let deps = dependency_map(&list_dependencies(self.db(), task_id).await?);
            let by_id: HashMap<Uuid, StepRecord> =
                steps.iter().cloned().map(|step| (step.id, step)).collect();
            let mut changed = false;
            for step in &steps {
                if !matches!(step.status.as_str(), "pending" | "ready") {
                    continue;
                }
                let Some(ids) = deps.get(&step.id) else {
                    continue;
                };
                if ids.is_empty() {
                    continue;
                }
                let statuses: Vec<&str> = ids
                    .iter()
                    .filter_map(|id| by_id.get(id).map(|dep| dep.status.as_str()))
                    .collect();
                if statuses.iter().any(|status| {
                    matches!(
                        *status,
                        "pending" | "ready" | "running" | "waiting" | "unknown"
                    )
                }) {
                    continue;
                }
                if statuses.iter().all(|status| *status == "succeeded") {
                    continue;
                }
                transition_step(
                    self.db(),
                    step.id,
                    &step.status,
                    "skipped",
                    self.now_ms(),
                    None,
                    None,
                    false,
                )
                .await?;
                changed = true;
            }
            if !changed {
                break;
            }
        }
        Ok(())
    }

    async fn cancel_unstarted(&self, task_id: Uuid) -> Result<(), AppError> {
        for step in list_steps(self.db(), task_id).await? {
            if matches!(step.status.as_str(), "pending" | "ready") {
                transition_step(
                    self.db(),
                    step.id,
                    &step.status,
                    "cancelled",
                    self.now_ms(),
                    None,
                    None,
                    false,
                )
                .await?;
            }
        }
        Ok(())
    }

    async fn reconcile_running_steps(&self, task: &TaskRecord) -> Result<(), AppError> {
        for step in list_steps(self.db(), task.id).await? {
            if step.status != "running" {
                continue;
            }
            let run = latest_run_for_step(self.db(), step.id).await?;
            let (to, run_id) = match run {
                None => ("failed", None),
                Some(run) => {
                    let status = match run.status {
                        RunStatus::Succeeded => "succeeded",
                        RunStatus::Failed => "failed",
                        RunStatus::Cancelled => "cancelled",
                        RunStatus::Waiting => "waiting",
                        RunStatus::Unknown | RunStatus::Running | RunStatus::Pending => "unknown",
                    };
                    (status, Some(run.id))
                }
            };
            if can_transition_step(&step.status, to) {
                transition_step(
                    self.db(),
                    step.id,
                    &step.status,
                    to,
                    self.now_ms(),
                    run_id,
                    None,
                    false,
                )
                .await?;
            }
        }
        Ok(())
    }

    pub(crate) async fn settle_task_after_run(
        &self,
        run: &personal_agent_database::repo::RunRecord,
    ) -> Result<(), AppError> {
        let (Some(task_id), Some(step_id)) = (run.task_id, run.task_step_id) else {
            return Ok(());
        };
        let steps = list_steps(self.db(), task_id).await?;
        let Some(step) = steps.into_iter().find(|step| step.id == step_id) else {
            return Ok(());
        };
        if step.status != "waiting" {
            return Ok(());
        }
        let task = get_task(self.db(), task_id).await?;
        let now = self.now_ms();
        match run.status {
            RunStatus::Succeeded => {
                transition_step(
                    self.db(),
                    step.id,
                    "waiting",
                    "succeeded",
                    now,
                    Some(run.id),
                    None,
                    false,
                )
                .await?;
                if task.status == RunStatus::Waiting {
                    transition_task(
                        self.db(),
                        task_id,
                        RunStatus::Waiting,
                        RunStatus::Running,
                        now,
                        None,
                        None,
                    )
                    .await?;
                    self.drive(task_id, false).await?;
                }
            }
            RunStatus::Unknown => {
                transition_step(
                    self.db(),
                    step.id,
                    "waiting",
                    "unknown",
                    now,
                    Some(run.id),
                    None,
                    false,
                )
                .await?;
                if task.status == RunStatus::Waiting {
                    transition_task(
                        self.db(),
                        task_id,
                        RunStatus::Waiting,
                        RunStatus::Running,
                        now,
                        None,
                        None,
                    )
                    .await?;
                }
                let task = get_task(self.db(), task_id).await?;
                self.mark_task(
                    &task,
                    RunStatus::Unknown,
                    "UNKNOWN_SIDE_EFFECT",
                    "步骤执行结果不确定，没有自动继续",
                )
                .await?;
            }
            RunStatus::Cancelled => {
                transition_step(
                    self.db(),
                    step.id,
                    "waiting",
                    "cancelled",
                    now,
                    Some(run.id),
                    None,
                    false,
                )
                .await?;
                if matches!(task.status, RunStatus::Waiting | RunStatus::Running) {
                    self.mark_task(&task, RunStatus::Cancelled, "CANCELLED", "任务步骤已取消")
                        .await?;
                }
            }
            RunStatus::Failed => {
                transition_step(
                    self.db(),
                    step.id,
                    "waiting",
                    "running",
                    now,
                    Some(run.id),
                    None,
                    false,
                )
                .await?;
                self.fail_step(&task, &step, run.id, run.error_json.clone())
                    .await?;
                let current = get_task(self.db(), task_id).await?;
                if current.status == RunStatus::Waiting
                    && current.failure_policy != "manual_recovery"
                {
                    transition_task(
                        self.db(),
                        task_id,
                        RunStatus::Waiting,
                        RunStatus::Running,
                        self.now_ms(),
                        None,
                        None,
                    )
                    .await?;
                    self.drive(task_id, false).await?;
                }
            }
            RunStatus::Pending | RunStatus::Running | RunStatus::Waiting => {}
        }
        Ok(())
    }

    async fn view(&self, task_id: Uuid, replayed: bool) -> Result<TaskView, AppError> {
        Ok(TaskView {
            task: get_task(self.db(), task_id).await?,
            steps: list_steps(self.db(), task_id).await?,
            replayed,
        })
    }
}

fn view_of(created: CreatedTask, replayed: bool) -> TaskView {
    TaskView {
        task: created.task,
        steps: created.steps,
        replayed,
    }
}

fn dependency_map(dependencies: &[StepDependency]) -> HashMap<Uuid, Vec<Uuid>> {
    let mut map: HashMap<Uuid, Vec<Uuid>> = HashMap::new();
    for dependency in dependencies {
        map.entry(dependency.task_step_id)
            .or_default()
            .push(dependency.depends_on_step_id);
    }
    map
}
