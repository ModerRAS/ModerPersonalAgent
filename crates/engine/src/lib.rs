//! Personal Agent V2 durable control plane.
//!
//! This crate owns the clean SQLite control schema and the transactional
//! boundary around append-only thread logs, content-addressed objects, durable
//! log intents and exactly-once effect attempts. It has no dependency on the
//! frozen V1 database or agent runtime.
//!
//! ## Bounded pagination
//!
//! Read-only pagination is additive; the unpaged APIs keep their behaviour:
//!
//! - [`Engine::read_thread_messages_page`] streams the thread JSONL log with a
//!   buffered reader and returns at most `limit` (1..=200) committed messages
//!   after an optional `after_seq` as a [`MessagePage`] (`messages`,
//!   `next_after_seq`, `has_more`). Only newline-terminated records count and
//!   validation matches [`Engine::read_thread_messages`].
//! - [`Engine::list_threads_page`], [`Engine::list_runs_page`] and
//!   [`Engine::approvals_for_run_page`] return bounded keyset pages as a
//!   [`ListPage`] (`items`, `has_more`) ordered by `(created_at, id)` or
//!   `(requested_at, id)`; pass the last item as a [`ListCursor`] (`at`, `id`).
//!
//! Page reads are independent views (not a cross-call snapshot). `limit` values
//! outside `1..=MAX_LIST_PAGE_LIMIT` / `1..=MAX_MESSAGE_PAGE_LIMIT` are
//! rejected with [`EngineError::Conflict`].
//!
//! ## Maintenance write gate
//!
//! [`Engine::begin_maintenance`] returns an owned [`MaintenanceWriteGuard`].
//! Supported public Engine write methods (agents, threads, messages, run
//! lifecycle, effects, approvals, budgets and the actor/driver paths that call
//! them, plus the operator-session schema/create/revoke methods)
//! take a shared operation admission before their first storage access.
//! Beginning maintenance claims the gate, rejects a second maintenance request
//! immediately with [`EngineError::Conflict`], blocks new writes, and waits for
//! admitted writes to return or be cancelled. Dropping the guard reopens the
//! gate and wakes waiting writes. Cold read methods are exempt and never take
//! the gate. The gate is in-process for one `Engine` instance (and its clones):
//! it does not cover another `Engine::open`, another process, or raw
//! [`Engine::db`], [`Engine::objects`] and [`Engine::thread_path`] access.
//! Use [`MaintenanceLease`] for cross-process exclusion and hold the guard while
//! running the offline backup, restore or GC routines against a live Engine.

pub mod actor;
pub mod engine;
pub mod error;
mod gate;
pub mod maintenance;
pub mod maintenance_lease;
pub mod model;
pub mod objects;
pub mod operator_session;
pub mod runtime;
mod search;
pub mod thread;
pub mod tools;

pub use tools::{ApprovalRequirement, ToolBackend, ToolExecutionContext, ToolExecutionResult};

pub use actor::{ActorManager, ThreadActor};
pub use engine::{payload_hash, sha256_json, Engine, EngineOptions};
pub use error::EngineError;
pub use gate::MaintenanceWriteGuard;
pub use maintenance::{
    backup_engine, collect_garbage, restore_backup, verify_backup, BackupFile, BackupManifest,
    BackupReport, GcObject, GcOptions, GcReport, RestoreReport, BACKUP_FORMAT_VERSION,
    BACKUP_MANIFEST_NAME, OBJECT_GRAPH_SCHEMA,
};
pub use maintenance_lease::{LeaseMode, MaintenanceLease};
pub use model::*;
pub use objects::{ObjectRef, ObjectStore};
pub use operator_session::OperatorSessionRecord;
pub use runtime::{
    DeltaKind, DriveOutcome, NoTools, ProviderModelClient, RunDriver, RunStreamEvent,
    RUN_STREAM_CAPACITY,
};
pub use thread::{
    AssistantMetadata, ContentPart, EntryStatus, MessageEntry, MessageRole, RecoveryReport,
    ThreadHeader, ThreadLog, ThreadRecord, THREAD_FORMAT_VERSION,
};
