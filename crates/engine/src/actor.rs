//! Per-thread mailbox serialization over the durable engine.
//!
//! One actor task is lazily created for each thread. Commands enter through an
//! unbounded in-memory channel and are processed one at a time; the actor never
//! awaits model or Worker work itself: durable state lives in the engine, while
//! an optional `RunDriver` performs model/tool work in a separate task and sends
//! only a completion envelope back to the actor. A decision on a pending approval
//! wakes the driver to resume that waiting Run.
//!
//! # Idle unloading
//!
//! An actor is a lazy working set, not a permanent task. Once it has no detached
//! driver cycle in flight or queued and its mailbox has no pending command, it
//! arms an idle timer (default [`ActorManager::DEFAULT_IDLE_TIMEOUT`], disabled
//! with [`Duration::ZERO`]). Any command received before the timer fires resets
//! the wait, so a busy actor never unloads. On expiry the actor removes only its
//! own registry entry (matched by generation) and exits; the durable Thread log
//! and SQLite control state remain the source of truth. The next
//! [`ActorManager::actor`] call lazily rebuilds it and its driver drains any
//! pending or resumable Run.
//!
//! A Run waiting on approval, worker output or any other durable wait does not
//! keep the actor loaded: scheduler idle means no detached driver task and no
//! queued drive request. Approving later through a rebuilt actor enqueues
//! `Resume(run_id)` and completes the Run exactly as before.
//!
//! Unloading races with callers safely: a command sent to an actor that has just
//! unloaded fails with a retryable [`EngineError::Conflict`] rather than hanging,
//! and the [`ActorManager`] convenience methods transparently fetch the fresh
//! actor and retry. A [`ThreadActor`] handle obtained before an unload is stale
//! and fails promptly; callers holding raw handles should obtain a new one from
//! the manager on that error.

use std::collections::{HashMap, VecDeque};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt;

use tokio::sync::{mpsc, oneshot, Mutex};

use crate::engine::Engine;
use crate::error::EngineError;
use crate::model::{Approval, MessageDraft, Run, SubmittedMessage};
use crate::runtime::{DriveOutcome, RunDriver};
use crate::thread::MessageEntry;

type Reply<T> = oneshot::Sender<Result<T, EngineError>>;

/// Marker embedded in stale-actor conflicts so the manager can tell them apart
/// from ordinary durable-state conflicts.
const STALE_ACTOR_MARKER: &str = "is no longer loaded";
/// Upper bound on transparent stale-actor retries in manager convenience calls.
const MAX_STALE_ACTOR_ATTEMPTS: usize = 64;

fn stale_actor_error(thread_id: &str, detail: &str) -> EngineError {
    EngineError::Conflict(format!(
        "thread actor {thread_id} {STALE_ACTOR_MARKER} ({detail}); retry via ActorManager"
    ))
}

fn is_stale_actor_error(error: &EngineError) -> bool {
    matches!(error, EngineError::Conflict(message) if message.contains(STALE_ACTOR_MARKER))
}

fn duration_to_nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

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

/// Cloneable handle for one lazily loaded thread actor generation.
///
/// Once an idle actor unloads, this handle becomes stale: later commands fail
/// promptly with a retryable [`EngineError::Conflict`] instead of hanging.
/// Obtain a fresh handle from [`ActorManager::actor`], or use the manager's
/// convenience methods, which recreate the actor and retry transparently.
#[derive(Clone, Debug)]
pub struct ThreadActor {
    thread_id: String,
    tx: mpsc::UnboundedSender<ActorCommand>,
    /// Registry identity of the actor this handle was created for. A rebuilt
    /// actor for the same thread always gets a new generation.
    generation: u64,
}

impl ThreadActor {
    pub fn thread_id(&self) -> &str {
        &self.thread_id
    }

    async fn call<T>(&self, make: impl FnOnce(Reply<T>) -> ActorCommand) -> Result<T, EngineError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(make(reply_tx))
            .map_err(|_| stale_actor_error(&self.thread_id, "mailbox closed"))?;
        reply_rx
            .await
            .map_err(|_| stale_actor_error(&self.thread_id, "dropped the reply"))?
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

struct ActorRegistry {
    actors: HashMap<String, ThreadActor>,
    next_generation: u64,
}

/// Owns the process-local registry of thread actors. The engine's per-thread locks
/// remain the final guard if callers bypass this manager.
///
/// Actors unload themselves after [`ActorManager::idle_timeout`] without
/// driver work or mailbox activity (default [`ActorManager::DEFAULT_IDLE_TIMEOUT`],
/// [`Duration::ZERO`] disables unloading). The manager's convenience methods
/// transparently retry on a freshly created actor when a stale actor had just
/// unloaded; raw [`ThreadActor`] handles obtained before an unload fail with a
/// retryable [`EngineError::Conflict`].
#[derive(Clone)]
pub struct ActorManager {
    engine: Engine,
    driver: Option<RunDriver>,
    registry: Arc<Mutex<ActorRegistry>>,
    idle_timeout_nanos: Arc<AtomicU64>,
}

impl ActorManager {
    /// Idle time after which an actor with no in-flight/queued driver work and
    /// no mailbox activity unloads itself.
    pub const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(300);

    fn build(engine: Engine, driver: Option<RunDriver>, idle_timeout: Duration) -> Self {
        Self {
            engine,
            driver,
            registry: Arc::new(Mutex::new(ActorRegistry {
                actors: HashMap::new(),
                next_generation: 1,
            })),
            idle_timeout_nanos: Arc::new(AtomicU64::new(duration_to_nanos(idle_timeout))),
        }
    }

    /// Control-plane-only manager. Callers drive Runs explicitly with a RunDriver.
    pub fn new(engine: Engine) -> Self {
        Self::build(engine, None, Self::DEFAULT_IDLE_TIMEOUT)
    }

    /// Manager whose actors automatically wake the given driver after durable
    /// user submissions, approval decisions/expiry and cancellations. A driver
    /// never runs inside the actor task: only its result envelope enters the
    /// mailbox, so reads/cancels/new inputs remain responsive during model work.
    pub fn with_driver(engine: Engine, driver: RunDriver) -> Self {
        Self::build(engine, Some(driver), Self::DEFAULT_IDLE_TIMEOUT)
    }

    /// Manager with both an automatic driver and an idle timeout.
    pub fn with_driver_and_idle_timeout(
        engine: Engine,
        driver: RunDriver,
        idle_timeout: Duration,
    ) -> Self {
        Self::build(engine, Some(driver), idle_timeout)
    }

    /// Configure how long an idle actor waits before unloading. `Duration::ZERO`
    /// disables idle unloading. The setting is shared by this manager and its
    /// clones and is observed when an actor next enters its idle wait.
    pub fn with_idle_timeout(self, idle_timeout: Duration) -> Self {
        self.set_idle_timeout(idle_timeout);
        self
    }

    /// Update the idle timeout for actors entering their idle wait from now on.
    pub fn set_idle_timeout(&self, idle_timeout: Duration) {
        self.idle_timeout_nanos
            .store(duration_to_nanos(idle_timeout), Ordering::Relaxed);
    }

    /// Current idle timeout; `Duration::ZERO` means unloading is disabled.
    pub fn idle_timeout(&self) -> Duration {
        Duration::from_nanos(self.idle_timeout_nanos.load(Ordering::Relaxed))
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
        let mut registry = self.registry.lock().await;
        if let Some(existing) = registry.actors.get(thread_id) {
            if !existing.tx.is_closed() {
                return Ok(existing.clone());
            }
        }
        // Ensure the durable thread exists before starting a task for it.
        self.engine.get_thread(thread_id).await?;
        let (tx, rx) = mpsc::unbounded_channel();
        let generation = registry.next_generation;
        registry.next_generation = generation.wrapping_add(1);
        let actor = ThreadActor {
            thread_id: thread_id.to_string(),
            tx: tx.clone(),
            generation,
        };
        registry.actors.insert(thread_id.to_string(), actor.clone());
        let engine = self.engine.clone();
        let driver = self.driver.clone();
        let initial = driver
            .as_ref()
            .map(|_| DriveRequest::Next)
            .into_iter()
            .collect();
        tokio::spawn(run_actor(
            ActorContext {
                engine,
                driver,
                thread_id: thread_id.to_string(),
                generation,
                registry: self.registry.clone(),
                idle_timeout_nanos: self.idle_timeout_nanos.clone(),
            },
            initial,
            tx,
            rx,
        ));
        Ok(actor)
    }

    pub async fn loaded_actor_count(&self) -> usize {
        self.registry.lock().await.actors.len()
    }

    pub async fn submit_user_message(
        &self,
        thread_id: &str,
        text: impl Into<String>,
    ) -> Result<SubmittedMessage, EngineError> {
        let text = text.into();
        let mut attempts = 0;
        loop {
            attempts += 1;
            let result = self
                .actor(thread_id)
                .await?
                .submit_user_message(text.clone())
                .await;
            match result {
                Err(error)
                    if is_stale_actor_error(&error) && attempts < MAX_STALE_ACTOR_ATTEMPTS => {}
                other => return other,
            }
        }
    }

    pub async fn read_messages(&self, thread_id: &str) -> Result<Vec<MessageEntry>, EngineError> {
        let mut attempts = 0;
        loop {
            attempts += 1;
            let result = self.actor(thread_id).await?.read_messages().await;
            match result {
                Err(error)
                    if is_stale_actor_error(&error) && attempts < MAX_STALE_ACTOR_ATTEMPTS => {}
                other => return other,
            }
        }
    }

    /// Explicitly wake the thread actor's driver (for example after a startup
    /// recovery scan discovers a pending Run).
    pub async fn wake(&self, thread_id: &str) -> Result<(), EngineError> {
        let mut attempts = 0;
        loop {
            attempts += 1;
            let result = self.actor(thread_id).await?.wake().await;
            match result {
                Err(error)
                    if is_stale_actor_error(&error) && attempts < MAX_STALE_ACTOR_ATTEMPTS => {}
                other => return other,
            }
        }
    }

    /// Wait until this thread's actor has no in-flight or queued driver work.
    pub async fn wait_for_idle(&self, thread_id: &str) -> Result<(), EngineError> {
        let mut attempts = 0;
        loop {
            attempts += 1;
            let result = self.actor(thread_id).await?.wait_for_idle().await;
            match result {
                Err(error)
                    if is_stale_actor_error(&error) && attempts < MAX_STALE_ACTOR_ATTEMPTS => {}
                other => return other,
            }
        }
    }
}

fn enqueue_drive(pending: &mut VecDeque<DriveRequest>, request: DriveRequest) {
    if !pending.contains(&request) {
        pending.push_back(request);
    }
}

/// Remove the registry entry only if it still belongs to this actor generation,
/// so a late unload can never evict a freshly recreated actor for the thread.
async fn unload_actor_if_current(
    registry: &Mutex<ActorRegistry>,
    thread_id: &str,
    generation: u64,
) -> bool {
    let mut registry = registry.lock().await;
    let current = registry
        .actors
        .get(thread_id)
        .is_some_and(|actor| actor.generation == generation);
    if current {
        registry.actors.remove(thread_id);
    }
    current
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

struct ActorContext {
    engine: Engine,
    driver: Option<RunDriver>,
    thread_id: String,
    generation: u64,
    registry: Arc<Mutex<ActorRegistry>>,
    idle_timeout_nanos: Arc<AtomicU64>,
}

async fn run_actor(
    context: ActorContext,
    mut pending: VecDeque<DriveRequest>,
    tx: mpsc::UnboundedSender<ActorCommand>,
    mut rx: mpsc::UnboundedReceiver<ActorCommand>,
) {
    let ActorContext {
        engine,
        driver,
        thread_id,
        generation,
        registry,
        idle_timeout_nanos,
    } = context;
    let mut driving = false;
    let mut idle_waiters: Vec<Reply<()>> = Vec::new();
    'actor: loop {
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
        let command = if driving || !pending.is_empty() {
            // Scheduler-busy: a detached driver task is running or queued, so
            // the idle timer must not run.
            match rx.recv().await {
                Some(command) => command,
                None => break,
            }
        } else {
            // Scheduler-idle: no driver task, no queued drive request, and all
            // idle waiters were just resolved. Arm the idle timer; each received
            // command drops this timer and restarts a fresh wait on the next loop.
            let timeout = Duration::from_nanos(idle_timeout_nanos.load(Ordering::Relaxed));
            if timeout.is_zero() {
                match rx.recv().await {
                    Some(command) => command,
                    None => break,
                }
            } else {
                tokio::select! {
                    biased;
                    maybe = rx.recv() => match maybe {
                        Some(command) => command,
                        None => break,
                    },
                    _ = tokio::time::sleep(timeout) => {
                        // `recv` is polled first, so only unload when the mailbox
                        // is still drained and the scheduler is still idle.
                        if !driving
                            && pending.is_empty()
                            && rx.is_empty()
                            && idle_waiters.is_empty()
                        {
                            unload_actor_if_current(&registry, &thread_id, generation).await;
                            break 'actor;
                        }
                        continue 'actor;
                    }
                }
            }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn unload_removes_only_its_own_generation() {
        let (new_tx, _new_rx) = mpsc::unbounded_channel();
        let new_actor = ThreadActor {
            thread_id: "thread-1".into(),
            tx: new_tx,
            generation: 2,
        };
        let registry = Mutex::new(ActorRegistry {
            actors: HashMap::from([("thread-1".to_string(), new_actor.clone())]),
            next_generation: 3,
        });

        // A late unload carrying the previous generation must not evict the
        // freshly recreated actor for the same thread.
        assert!(!unload_actor_if_current(&registry, "thread-1", 1).await);
        {
            let guard = registry.lock().await;
            assert_eq!(
                guard.actors.get("thread-1").map(|actor| actor.generation),
                Some(new_actor.generation)
            );
        }

        // The current generation may unload itself.
        assert!(unload_actor_if_current(&registry, "thread-1", 2).await);
        assert!(registry.lock().await.actors.is_empty());
    }
}
