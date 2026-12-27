//! Per-thread mailbox serialization over the durable engine.
//!
//! One actor task is lazily created for each thread. Commands enter through an
//! unbounded in-memory channel and are processed one at a time; the actor never
//! awaits model or Worker work itself: durable state lives in the engine, while
//! an optional `RunDriver` performs model/tool work in a separate task and sends
//! only a completion envelope back to the actor. A decision on a pending approval
//! wakes the driver to resume that waiting Run. Idle-actor unloading is not yet
//! implemented.

use std::collections::{HashMap, VecDeque};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use futures::FutureExt;

use tokio::sync::{mpsc, oneshot, Mutex};

use crate::engine::Engine;
use crate::error::EngineError;
use crate::model::{Approval, MessageDraft, Run, SubmittedMessage};
use crate::runtime::{DriveOutcome, RunDriver};
use crate::thread::MessageEntry;

type Reply<T> = oneshot::Sender<Result<T, EngineError>>;

enum ActorCommand {
    SubmitUser {
        text: String,
        reply: Reply<SubmittedMessage>,
    },
    AppendMessage {
        draft: Box<MessageDraft>,
        reply: Reply<MessageEntry>,
    },
    ReadMessages {
        reply: Reply<Vec<MessageEntry>>,
    },
    RequestCancel {
        run_id: String,
        reply: Reply<Run>,
    },
    RequestApproval {
        run_id: String,
        tool_call_id: String,
        tool_name: String,
        worker_id: Option<String>,
        working_dir: Option<String>,
        payload_hash: String,
        policy_version: String,
        expires_at: Option<i64>,
        reply: Reply<Approval>,
    },
    DecideApproval {
        approval_id: String,
        approve: bool,
        decided_by: String,
        reply: Reply<Approval>,
    },
    ExpireApprovals {
        now: i64,
        reply: Reply<Vec<Approval>>,
    },
    /// Explicitly ask the optional driver to drain pending Runs.
    Wake {
        reply: Reply<()>,
    },
    /// Resolves once no driver task is running and no follow-up wake is queued.
    WaitIdle {
        reply: Reply<()>,
    },
    /// Internal completion envelope from a detached driver task.
    DriverFinished {
        result: Result<Vec<DriveOutcome>, EngineError>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum DriveRequest {
    Next,
    Resume(String),
}

/// Cloneable handle for one lazily started thread actor.
#[derive(Clone, Debug)]
pub struct ThreadActor {
    thread_id: String,
    tx: mpsc::UnboundedSender<ActorCommand>,
}

impl ThreadActor {
    pub fn thread_id(&self) -> &str {
        &self.thread_id
    }

    async fn call<T>(&self, make: impl FnOnce(Reply<T>) -> ActorCommand) -> Result<T, EngineError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx.send(make(reply_tx)).map_err(|_| {
            EngineError::Conflict(format!("thread actor {} has stopped", self.thread_id))
        })?;
        reply_rx.await.map_err(|_| {
            EngineError::Conflict(format!("thread actor {} dropped the reply", self.thread_id))
        })?
    }

    pub async fn submit_user_message(
        &self,
        text: impl Into<String>,
    ) -> Result<SubmittedMessage, EngineError> {
        let text = text.into();
        self.call(|reply| ActorCommand::SubmitUser { text, reply })
            .await
    }

    pub async fn append_message(&self, draft: MessageDraft) -> Result<MessageEntry, EngineError> {
        self.call(|reply| ActorCommand::AppendMessage {
            draft: Box::new(draft),
            reply,
        })
        .await
    }

    pub async fn read_messages(&self) -> Result<Vec<MessageEntry>, EngineError> {
        self.call(|reply| ActorCommand::ReadMessages { reply })
            .await
    }

    pub async fn request_cancel(&self, run_id: impl Into<String>) -> Result<Run, EngineError> {
        let run_id = run_id.into();
        self.call(|reply| ActorCommand::RequestCancel { run_id, reply })
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn request_approval(
        &self,
        run_id: impl Into<String>,
        tool_call_id: impl Into<String>,
        tool_name: impl Into<String>,
        worker_id: Option<String>,
        working_dir: Option<String>,
        payload_hash: impl Into<String>,
        policy_version: impl Into<String>,
        expires_at: Option<i64>,
    ) -> Result<Approval, EngineError> {
        let run_id = run_id.into();
        let tool_call_id = tool_call_id.into();
        let tool_name = tool_name.into();
        let payload_hash = payload_hash.into();
        let policy_version = policy_version.into();
        self.call(|reply| ActorCommand::RequestApproval {
            run_id,
            tool_call_id,
            tool_name,
            worker_id,
            working_dir,
            payload_hash,
            policy_version,
            expires_at,
            reply,
        })
        .await
    }

    pub async fn decide_approval(
        &self,
        approval_id: impl Into<String>,
        approve: bool,
        decided_by: impl Into<String>,
    ) -> Result<Approval, EngineError> {
        let approval_id = approval_id.into();
        let decided_by = decided_by.into();
        self.call(|reply| ActorCommand::DecideApproval {
            approval_id,
            approve,
            decided_by,
            reply,
        })
        .await
    }

    pub async fn expire_approvals(&self, now: i64) -> Result<Vec<Approval>, EngineError> {
        self.call(|reply| ActorCommand::ExpireApprovals { now, reply })
            .await
    }

    /// Ask the actor's driver to claim pending Runs for this thread. A no-op when
    /// the manager was built without a driver.
    pub async fn wake(&self) -> Result<(), EngineError> {
        self.call(|reply| ActorCommand::Wake { reply }).await
    }

    /// Wait until the actor has no in-flight driver task and no queued wake-up.
    /// This observes scheduler quiescence, not Run completion: an outcome that is
    /// `Waiting` on an approval or worker reply is idle by design.
    pub async fn wait_for_idle(&self) -> Result<(), EngineError> {
        self.call(|reply| ActorCommand::WaitIdle { reply }).await
    }
}

/// Owns the process-local registry of thread actors. The engine's per-thread locks
/// remain the final guard if callers bypass this manager.
#[derive(Clone)]
pub struct ActorManager {
    engine: Engine,
    driver: Option<RunDriver>,
    actors: Arc<Mutex<HashMap<String, ThreadActor>>>,
}

impl ActorManager {
    /// Control-plane-only manager. Callers drive Runs explicitly with a RunDriver.
    pub fn new(engine: Engine) -> Self {
        Self {
            engine,
            driver: None,
            actors: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Manager whose actors automatically wake the given driver after durable
    /// user submissions, approval decisions/expiry and cancellations. A driver
    /// never runs inside the actor task: only its result envelope enters the
    /// mailbox, so reads/cancels/new inputs remain responsive during model work.
    pub fn with_driver(engine: Engine, driver: RunDriver) -> Self {
        Self {
            engine,
            driver: Some(driver),
            actors: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Whether this manager was built with an automatic driver.
    pub fn has_driver(&self) -> bool {
        self.driver.is_some()
    }

    /// The driver attached to this manager, if any.
    pub fn driver(&self) -> Option<&RunDriver> {
        self.driver.as_ref()
    }

    pub fn engine(&self) -> &Engine {
        &self.engine
    }

    /// Lazily create or reuse the single actor for `thread_id`.
    pub async fn actor(&self, thread_id: &str) -> Result<ThreadActor, EngineError> {
        let mut actors = self.actors.lock().await;
        if let Some(existing) = actors.get(thread_id) {
            if !existing.tx.is_closed() {
                return Ok(existing.clone());
            }
        }
        // Ensure the durable thread exists before starting a task for it.
        self.engine.get_thread(thread_id).await?;
        let (tx, rx) = mpsc::unbounded_channel();
        let actor = ThreadActor {
            thread_id: thread_id.to_string(),
            tx: tx.clone(),
        };
        actors.insert(thread_id.to_string(), actor.clone());
        let engine = self.engine.clone();
        let driver = self.driver.clone();
        let initial = driver
            .as_ref()
            .map(|_| DriveRequest::Next)
            .into_iter()
            .collect();
        tokio::spawn(run_actor(
            engine,
            driver,
            thread_id.to_string(),
            initial,
            tx,
            rx,
        ));
        Ok(actor)
    }

    pub async fn loaded_actor_count(&self) -> usize {
        self.actors.lock().await.len()
    }

    pub async fn submit_user_message(
        &self,
        thread_id: &str,
        text: impl Into<String>,
    ) -> Result<SubmittedMessage, EngineError> {
        self.actor(thread_id).await?.submit_user_message(text).await
    }

    pub async fn read_messages(&self, thread_id: &str) -> Result<Vec<MessageEntry>, EngineError> {
        self.actor(thread_id).await?.read_messages().await
    }

    /// Explicitly wake the thread actor's driver (for example after a startup
    /// recovery scan discovers a pending Run).
    pub async fn wake(&self, thread_id: &str) -> Result<(), EngineError> {
        self.actor(thread_id).await?.wake().await
    }

    /// Wait until this thread's actor has no in-flight or queued driver work.
    pub async fn wait_for_idle(&self, thread_id: &str) -> Result<(), EngineError> {
        self.actor(thread_id).await?.wait_for_idle().await
    }
}

fn enqueue_drive(pending: &mut VecDeque<DriveRequest>, request: DriveRequest) {
    if !pending.contains(&request) {
        pending.push_back(request);
    }
}

/// Drive one detached cycle. `Next` drains every claimable pending Run until the
/// thread blocks waiting; `Resume(run_id)` processes one approval wake, then
/// drains queued pending Runs only when that Run reached a terminal state.
async fn drive_cycle(
    driver: &RunDriver,
    thread_id: &str,
    request: DriveRequest,
) -> Result<Vec<DriveOutcome>, EngineError> {
    let mut outcomes = Vec::new();
    match request {
        DriveRequest::Next => loop {
            match driver.drive_next(thread_id).await? {
                Some(outcome) => {
                    let terminal = outcome.run.status.is_terminal();
                    outcomes.push(outcome);
                    if !terminal {
                        break;
                    }
                }
                None => {
                    // Startup/recovery may have restored a previously claimed
                    // approval wait whose decision already exists. Drain every
                    // actionable waiting Run before declaring the actor idle.
                    let resumed = driver.resume_ready_approvals(thread_id).await?;
                    if resumed.is_empty() {
                        break;
                    }
                    let mut blocked = false;
                    for outcome in resumed {
                        if !outcome.run.status.is_terminal() {
                            blocked = true;
                        }
                        outcomes.push(outcome);
                    }
                    if blocked {
                        break;
                    }
                }
            }
        },
        DriveRequest::Resume(run_id) => {
            let Some(outcome) = driver.resume_waiting(&run_id).await? else {
                return Ok(outcomes);
            };
            let terminal = outcome.run.status.is_terminal();
            outcomes.push(outcome);
            if terminal {
                while let Some(outcome) = driver.drive_next(thread_id).await? {
                    let terminal = outcome.run.status.is_terminal();
                    outcomes.push(outcome);
                    if !terminal {
                        break;
                    }
                }
            }
        }
    }
    Ok(outcomes)
}

async fn run_actor(
    engine: Engine,
    driver: Option<RunDriver>,
    thread_id: String,
    mut pending: VecDeque<DriveRequest>,
    tx: mpsc::UnboundedSender<ActorCommand>,
    mut rx: mpsc::UnboundedReceiver<ActorCommand>,
) {
    let mut driving = false;
    let mut idle_waiters: Vec<Reply<()>> = Vec::new();
    loop {
        if !driving {
            if let Some(request) = pending.pop_front() {
                if let Some(active) = driver.as_ref() {
                    driving = true;
                    let driver = active.clone();
                    let thread = thread_id.clone();
                    let finish = tx.clone();
                    tokio::spawn(async move {
                        let result = AssertUnwindSafe(drive_cycle(&driver, &thread, request))
                            .catch_unwind()
                            .await
                            .unwrap_or_else(|_| {
                                Err(EngineError::Conflict(
                                    "detached driver task panicked".into(),
                                ))
                            });
                        let _ = finish.send(ActorCommand::DriverFinished { result });
                    });
                    continue;
                }
            } else {
                for waiter in idle_waiters.drain(..) {
                    let _ = waiter.send(Ok(()));
                }
            }
        }
        let Some(command) = rx.recv().await else {
            break;
        };
        match command {
            ActorCommand::DriverFinished { result } => {
                driving = false;
                if let Err(error) = result {
                    tracing::warn!(target: "engine.actor", %thread_id, %error, "detached driver cycle failed");
                }
            }
            ActorCommand::WaitIdle { reply } => {
                if !driving && pending.is_empty() {
                    let _ = reply.send(Ok(()));
                } else {
                    idle_waiters.push(reply);
                }
            }
            ActorCommand::Wake { reply } => {
                if driver.is_some() {
                    enqueue_drive(&mut pending, DriveRequest::Next);
                }
                let _ = reply.send(Ok(()));
            }
            ActorCommand::SubmitUser { text, reply } => {
                let result = engine.submit_user_message(&thread_id, text).await;
                if result.is_ok() && driver.is_some() {
                    enqueue_drive(&mut pending, DriveRequest::Next);
                }
                let _ = reply.send(result);
            }
            ActorCommand::AppendMessage { draft, reply } => {
                let _ = reply.send(engine.append_message(&thread_id, *draft).await);
            }
            ActorCommand::ReadMessages { reply } => {
                let _ = reply.send(engine.read_thread_messages(&thread_id).await);
            }
            ActorCommand::RequestCancel { run_id, reply } => {
                let result = match engine.get_run(&run_id).await {
                    Ok(run) if run.thread_id == thread_id => match driver.as_ref() {
                        Some(active) => active.cancel(&run_id).await,
                        None => engine.request_cancel(&run_id).await,
                    },
                    Ok(_) => Err(EngineError::Conflict(format!(
                        "run {run_id} does not belong to thread {thread_id}"
                    ))),
                    Err(error) => Err(error),
                };
                // A waiting Run cancelled here is already terminal; queued FIFO
                // successors may now be claimable.
                if result.is_ok() && driver.is_some() {
                    enqueue_drive(&mut pending, DriveRequest::Next);
                }
                let _ = reply.send(result);
            }
            ActorCommand::RequestApproval {
                run_id,
                tool_call_id,
                tool_name,
                worker_id,
                working_dir,
                payload_hash,
                policy_version,
                expires_at,
                reply,
            } => {
                let result = match engine.get_run(&run_id).await {
                    Ok(run) if run.thread_id == thread_id => {
                        engine
                            .request_approval(
                                &run_id,
                                &tool_call_id,
                                &tool_name,
                                worker_id.as_deref(),
                                working_dir.as_deref(),
                                &payload_hash,
                                &policy_version,
                                expires_at,
                            )
                            .await
                    }
                    Ok(_) => Err(EngineError::Conflict(format!(
                        "run {run_id} does not belong to thread {thread_id}"
                    ))),
                    Err(error) => Err(error),
                };
                let _ = reply.send(result);
            }
            ActorCommand::DecideApproval {
                approval_id,
                approve,
                decided_by,
                reply,
            } => {
                let mut resume_run = None;
                let result = match engine.get_approval(&approval_id).await {
                    Ok(approval) => match engine.get_run(&approval.run_id).await {
                        Ok(run) if run.thread_id == thread_id => {
                            resume_run = Some(approval.run_id.clone());
                            engine
                                .decide_approval(&approval_id, approve, &decided_by)
                                .await
                        }
                        Ok(_) => Err(EngineError::Conflict(format!(
                            "approval {approval_id} does not belong to thread {thread_id}"
                        ))),
                        Err(error) => Err(error),
                    },
                    Err(error) => Err(error),
                };
                // Even a conflicting/expired decision wakes the driver so it can
                // settle the waiting Run with a real error tool result.
                if let Some(run_id) = resume_run {
                    if driver.is_some() {
                        enqueue_drive(&mut pending, DriveRequest::Resume(run_id));
                    }
                }
                let _ = reply.send(result);
            }
            ActorCommand::ExpireApprovals { now, reply } => {
                let result = engine.expire_due_approvals(now).await;
                if let Ok(expired) = &result {
                    for approval in expired {
                        if driver.is_some()
                            && engine
                                .get_run(&approval.run_id)
                                .await
                                .is_ok_and(|run| run.thread_id == thread_id)
                        {
                            enqueue_drive(
                                &mut pending,
                                DriveRequest::Resume(approval.run_id.clone()),
                            );
                        }
                    }
                }
                let _ = reply.send(result);
            }
        }
    }
}
