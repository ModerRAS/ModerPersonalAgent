# personal-agent-worker-v2

First independently testable slice of the **V2 Worker protocol** (ADR-042/043/044/054, design §3).
This is a **new crate**; it does not modify or reuse the legacy V1 worker implementation.

 > **Status: protocol core + real OS process supervision + loopback-tested gRPC runtime**
 > (still not a production Worker or Brain). Routing, worker session, heartbeat and artifact-upload
 > state machines remain pure, deterministic, in-memory and clock-injected. `process_supervisor`
 > spawns and supervises **real** OS processes behind the `ProcessSupervisor` trait: one Windows Job
 > Object per attempt; on Linux a cgroup v2 subtree per attempt when a delegated root is usable,
 > otherwise the explicitly reported Unix process-group fallback (not cgroup isolation).
 > `IsolationMode` / `OsProcessSupervisor::isolation_mode()` report what is really used. `grpc` now implements the
> generated `WorkerV2` service (bidi `Attach` + three unary RPCs) and a real Worker runner using
> the generated client stub: pairing/credential Hello, heartbeat/config ACK, two-phase job
> handshake, real command execution, result/failure, confirmed cancellation and artifact frames.
> Transport is plaintext loopback by default and also supports **optional TLS and mutual TLS**
> (in-memory PEM identities, rustls certificate + hostname/IP SAN verification, explicit CA roots;
> see "Optional TLS and mutual TLS" below). The default Brain is in memory; passing
> `BrainGrpcConfig::with_state_path(...)` to `BrainGrpcServer::open` opts into a **durable SQLite
> database** (WAL, hashed credentials, persisted artifacts, conservative crash recovery; see
> "Durable SQLite runtime" below). Opt-in Worker auto-reconnect with deterministic capped
> exponential backoff and saved-credential reuse lives in `WorkerGrpcRunner::run_reconnecting`
> (see "Worker automatic reconnect" below). Still absent: CSPRNG credentials, reconnect jitter,
> DNS refresh/address discovery or Brain failover, job timeout enforcement, worker-side artifact
> upload, cgroup resource controllers/limits, restricted job account, full crash-proof orphan
> recovery (only best-effort startup cleanup of stale cgroup scopes is implemented), certificate
> rotation/revocation, secret storage, production TLS policy, runnable binaries or
> production Brain. See "gRPC runtime" below.

## Layout

| Path | Contents |
| --- | --- |
| `proto/worker_v2.proto` | Complete V2 wire schema (package `personal_agent.worker.v2`): registration, heartbeat/config ACK, two-phase job handshake, result/failure, cancel, chunked artifacts, error, stream envelopes and the `WorkerV2` service contract. Contains no legacy browser-tool fields. |
| `build.rs` | `tonic_build` 0.12 generation of Rust messages and **both** client and server stubs into `pb` (`tonic::include_proto!("personal_agent.worker.v2")`). Both stubs are used by `grpc`. |
| `src/routing.rs` | Brain-side routing and two-phase start state machine (`BrainState`), plus serializable snapshot export/validation and conservative `recover_after_restart` used by the durable runtime. |
| `src/job_result_resolution.rs` | Read-only consumer resolution of retained results: returns inline provenance unchanged, or verifies the finalized artifact reference, owning Worker, byte length and SHA-256 before exposing bytes. Reports the artifact's original upload provenance separately from the consuming result. |
| `src/worker_session.rs` | Worker-side session state machine (`WorkerSession`), `ProcessSupervisor` trait and `InMemorySupervisor` fake. |
| `src/process_supervisor/mod.rs` | Real `OsProcessSupervisor` (implements `ProcessSupervisor`), `ProcessCommand` + `arguments_json` command decoding, natural-exit observation (`try_wait` / `wait_for_exit`), job accounting (`scope_process_count`), release/drop cleanup policy. |
| `src/process_supervisor/isolation.rs` | Public `IsolationMode` (`windows-job-object` / `linux-cgroup-v2` / `unix-process-group-fallback`) plus pure scope-name sanitization, cgroup parser and mountinfo helpers with 8 cross-platform unit tests. |
| `src/process_supervisor/windows.rs` | Windows backend: Job Object per attempt (`KILL_ON_JOB_CLOSE`, no breakaway flags), `CreateProcessW` suspended → `AssignProcessToJobObject` → `ResumeThread`, `TerminateJobObject` + job-handle wait + accounting confirmation, NUL standard handles with a one-handle inheritance list. |
| `src/process_supervisor/linux_cgroup.rs` | **Linux only** (`cfg(target_os = "linux")`): delegated cgroup v2 root probe (`PA_WORKER_CGROUP_ROOT` or the `cgroup2` mount from `/proc/self/mountinfo`), per-attempt `pa-w-...` scope creation, async-signal-safe `pre_exec` self-migration into `cgroup.procs`, `cgroup.kill` + `cgroup.events populated 0` + empty `cgroup.procs` confirmation, bounded empty-directory removal and best-effort startup cleanup of stale dead-owner scopes. |
| `src/process_supervisor/linux.rs` | **Linux only**: `PlatformProcess` in cgroup v2 mode or the explicitly reported process-group fallback; spawn placement verification, terminate/natural-exit/drop confirmation, `scope_process_count` from `cgroup.procs` in cgroup mode. |
| `src/process_supervisor/unix.rs` | Non-Linux Unix backend, unchanged (**process-group fallback, not cgroup v2**): `process_group(0)`, `kill(-pgid, SIGKILL)`, `kill(-pgid, 0) == ESRCH` confirmation and root reaping. On Linux this fallback lives in `linux.rs` so it can be reported explicitly. |
| `src/heartbeat.rs` | Heartbeat configuration negotiation (`HeartbeatMonitor` on the Brain, `HeartbeatAgent` on the Worker) and ACK-gated offline thresholds. |
| `src/artifact_upload.rs` | In-memory ordered, bounded, SHA-256-verified chunked artifact upload receiver (`ArtifactUploadStore`). |
| `src/grpc.rs` | Shared gRPC runtime module (`pub mod grpc`): error type, protocol constants, re-exports of the Brain service, `BrainTlsConfig` and Worker runner; private `tls` helper module. |
| `src/grpc_brain.rs` | `BrainGrpcServer` / `BrainGrpcHandle` / `BrainGrpcConfig` / `BrainTlsConfig`: real tonic `WorkerV2` service backed by shared `BrainState` + `ArtifactUploadStore`; `new` is in-memory, `open` / `open_durable` add the optional SQLite store (`with_state_path`); plaintext by default, optional TLS and mutual TLS via `with_tls` / `with_mtls` / `with_tls_config`. |
| `src/persistence.rs` | Private durable-store implementation behind `BrainGrpcServer::open`: SQLite WAL schema v1, snapshot per committed transition, SHA-256 credential/pairing verifiers, consumed pairing rows, finalized artifact metadata + BLOB content, append-only attempt lifecycle audit, integrity checks on open. |
| `src/grpc_worker.rs` | `WorkerGrpcRunner` / `WorkerGrpcRunnerConfig` / `JobResultHandler` plus `WorkerReconnectPolicy` / `WorkerReconnectReport` / `WorkerReconnectCycle` / `WorkerReconnectError`: generated tonic client + existing `WorkerSession` + real `OsProcessSupervisor`; optional TLS via `with_tls_ca_pem`, `with_tls_domain`, `with_tls_client_identity`; opt-in bounded-backoff reconnect loop in `run_reconnecting` (with 5 in-module unit tests). |
| `src/grpc_tls.rs` | Private TLS helper module: eager PEM/domain validation (`rustls-pemfile`) and tonic `ServerTlsConfig` / `ClientTlsConfig` construction; 2 in-module unit tests. |
| `tests/handshake_flow.rs` | Brain routing ↔ Worker session flow with the in-memory fake supervisor. |
| `tests/grpc_e2e.rs` | 9 real plaintext TCP-loopback gRPC end-to-end tests (register, dispatch + real process result, cancel a real process, heartbeat config ACK, artifact frames, malformed/unauthenticated frames, unary RPCs). |
| `tests/grpc_reconnect.rs` | 9 real loopback restart/cancel end-to-end tests for the opt-in reconnect loop: same-address durable Brain restart with saved-credential reuse and no pairing replay, initial retries while no Brain serves, Running-attempt restart recovering Unknown without re-dispatch, prompt local shutdown in backoff / connect / attached states, accept-then-drop backoff and max_attempts bound, permanent UNAUTHENTICATED stop, attempt exhaustion, pre-provisioned credential reuse. |
| `tests/grpc_persistence.rs` | 7 real restart/crash-recovery end-to-end tests over temp SQLite files + loopback gRPC + real marker processes: artifact/result survival, durably queued jobs executing once after reconnect, Running and Start-sent process-kill recovery to Unknown without replay, persisted credential/fence/pairing single-use/auto-id, artifact-backed result after restart, corrupt/foreign schema rejection. Contains one ignored child-process crash fixture driven by the two process-kill tests. |
| `tests/grpc_tls.rs` | 11 real TLS/mTLS loopback tests with an in-memory `rcgen` PKI: TLS register + echo job, IP SAN without domain override, wrong CA, wrong domain, malformed/missing TLS config (Worker + Brain), mTLS success, mTLS without client certificate, mTLS with untrusted client CA, Debug redaction. |
| `tests/os_process_supervisor.rs` | Windows real-process integration tests (natural exit, terminate + confirm, job tree kill, env/cwd forwarding, invalid spawn, drop cleanup, session cancel confirmed by a real Job Object). |
| `tests/os_process_supervisor_linux.rs` | 6 Linux-gated real-process tests that explicitly force `.with_process_group_fallback()` and keep exercising PGID behavior even when CI delegates cgroup v2. Not compiled/executed on the Windows host. |
| `tests/os_process_supervisor_cgroup_linux.rs` | 8 Linux-gated real cgroup v2 tests (auto-detection, cancel with `setsid` + double-forked descendants, natural exit with lingering `setsid` descendant, short-lived natural exit, failed-spawn cleanup, invalid-root honest fallback, stale-scope startup cleanup, supervisor drop). Require `PA_WORKER_CGROUP_ROOT`; print a clear `SKIP` diagnostic with the reported mode when genuinely unavailable; authored on Windows, real execution is delegated to Ubuntu CI. |

`#![deny(unsafe_op_in_unsafe_fn)]`; edition 2021, workspace `rust-version = "1.85"`. `unsafe` is confined
to the OS FFI in `src/process_supervisor/{mod,windows,unix,linux,linux_cgroup}.rs` (every `unsafe` block
carries a `SAFETY:` comment) plus one `unsafe impl Send` for the private `SendSupervisor` newtype in `src/grpc_worker.rs`
(see the gRPC section); the protocol state machines remain safe code. Dependencies reuse workspace crates (`prost`,
`tonic` with its `tls` feature, `tokio` (direct, for the async runtime/net/sync/time), `tokio-stream` (with `sync` + `net` features enabled in this crate), `sha2`, `hex`, `thiserror`, `serde`, `serde_json`, `sqlx` 0.8 with `runtime-tokio` + `sqlite` + `migrate` + `macros`) plus direct dependency `rustls-pemfile = "2"` for eager PEM validation, build-dependency `tonic-build = 0.12`, and dev-dependencies `rcgen = "0.13"` for in-memory test certificates and `tempfile` for durable-store tests; target-specific `windows-sys 0.61.2` (Win32 Foundation/Security/FileSystem/JobObjects/Threading features) and `libc 0.2`.
No root `Cargo.toml` was edited for this crate. Cargo added `serde`, `sqlx` and dev-dependency `tempfile` to the `personal-agent-worker-v2` dependency list in `Cargo.lock`; all were already workspace dependencies and no new package version was introduced.

## Public API at a glance

### `pb` (generated)

`Hello` (oneof `pairing_code` / `credential`), `RegisterAck` (optional one-time `credential`,
heartbeat interval/offline timeout/config version, `fence_epoch`), `Heartbeat` / `HeartbeatAck`,
`HeartbeatConfigAck`, `JobDispatch`, `JobAccepted`, `JobStart`, `JobStarted`, `JobResult`
(`terminal_id` + oneof bounded `inline_json` / `ArtifactRef`), `JobFailed`, `JobCancel`,
`JobCancelled` (attempt + fence + `exit_confirmed`), `ArtifactUploadBegin` / `Chunk` / `End`,
`ArtifactUploadAck` / `Complete` / `Error` / `Abort` / `Aborted`, `Error`, and the
`WorkerMessage` / `BrainMessage` envelopes used by `WorkerV2::Attach`.

### `routing`

* `JobSpec::new(job_id, target_worker_id, tool_name, arguments_json, timeout_ms)` — target is
  mandatory; empty/whitespace target, empty job/tool or zero timeout is rejected by `enqueue`.
* `BrainState::new(fence_epoch)` / `with_max_inline_result_bytes`.
* `enqueue(&mut self, spec) -> Result<AttemptRecord, RoutingError>` — per-Worker FIFO, starts `Queued`.
* `dispatch_next(&mut self, worker_id, now_unix_ms) -> Result<Option<pb::JobDispatch>, _>` — only
  when that Worker has nothing in flight; sets `deadline_unix_ms = now + timeout_ms` (saturating).
* `accept_dispatch(&mut self, &pb::JobAccepted)` — only the target Worker and only the currently
  `Dispatched` attempt; `Dispatched -> Accepted`.
* `commit_start(&mut self, worker_id, job_id, attempt_id, fence_epoch) -> Result<CommittedStart, _>`
  — phase 1: `Accepted -> StartCommitted`, reserves the next strictly monotonic `start_token`.
  It only changes in-memory state; **the caller must durably persist the intent before sending**.
* `take_job_start(&mut self, &CommittedStart) -> Result<pb::JobStart, _>` — phase 2: verifies the
  token and returns the frame exactly once, setting `start_sent`. Before commit (or on a second
  call) this fails and no frame is produced.
* `on_job_started(&pb::JobStarted)` -> `Running`; `on_job_result(&pb::JobResult)` validates identity,
  token, `terminal_id`, inline byte cap / artifact ref, and only then archives `Completed` and
  retains the validated payload in `AttemptRecord.result = Some(JobResultRecord { job_id, attempt_id,
  attempt_no, fence_epoch, target_worker_id, start_token, terminal_id, payload })` with
  `JobResultPayload::InlineJson { inline_json }` or `JobResultPayload::Artifact { artifact_id,
  size_bytes, sha256_hex }`. Invalid frames save nothing; duplicate/late results and other late
  frames for an already-terminal attempt are rejected and never overwrite the first result;
  `on_job_failed(&pb::JobFailed)` is valid while `Running` or after a sent-but-not-yet-started
  `StartCommitted` (e.g. spawn failure).
* `request_cancel(worker_id, job_id, attempt_id, fence_epoch, reason) -> Result<pb::JobCancel, _>` —
  only a `Running` attempt, once; it only marks `cancel_requested` and does not terminate anything.
* `on_job_cancelled(&pb::JobCancelled)` -> terminal `Cancelled` only for a requested cancel of a
  Running attempt with matching token/identity and `exit_confirmed == true`.
* `on_worker_disconnect(worker_id) -> Result<DisconnectReport, _>` — before JobStart was handed out
  (`Dispatched`, `Accepted`, committed-but-not-taken) the job returns to the front of the same
  Worker's FIFO as a new `attempt_no` / `attempt_id`, with a fresh token later. After
  `take_job_start` (start sent) or while `Running` the job becomes terminal `Unknown` and is never
  redispatched automatically. Other Workers are untouched.
* `advance_fence_epoch() -> Result<u64, _>` — simulates a Brain restart: increments the epoch, makes
  every non-terminal attempt terminal `Unknown(BrainEpochSuperseded)` and clears volatile queues.
* `AttemptRecord.result: Option<JobResultRecord>` is `Some` only for a natural `Completed` attempt
  whose `JobResult` was accepted by this build; `Failed`, `Cancelled`, `Unknown` and legacy restored
  attempts carry `None` (`#[serde(default, skip_serializing_if = "Option::is_none")]`).
  `export_snapshot` writes format 2; `from_snapshot` still accepts legacy format 1 snapshots (which
  have no results) and validates every restored result against its owning attempt (`job_id`,
  `attempt_id`, `attempt_no`, `fence_epoch`, `target_worker_id`, `start_token`), the `Completed`
  `terminal_id`, and the same inline-size / artifact-ref bounds as `on_job_result`. A format-1

  `BrainGrpcHandle::resolved_job_result(job_id)` is a separate read-time gate for consumers.
  `InlineJson` returns the retained record unchanged; its bounded UTF-8 JSON text is not parsed or
  schema-validated. `Artifact` requires a matching finalized entry in the current live or restored
  artifact store, exact retained artifact id/size/lower-case SHA-256 against that stored reference,
  and `stored.worker_id == record.target_worker_id`. The stored bytes' length and SHA-256 are then
  recomputed before returning `ResolvedJobResult::Artifact { record, content_type, bytes, upload }`.
  `upload: ArtifactUploadProvenance { upload_id, job_id, attempt_id, attempt_no, fence_epoch }`
  describes where the object was originally uploaded. It may legitimately differ from the consuming
  result: for example, a Worker uploads while an old attempt is running, the Brain restarts making
  that attempt `Unknown`, and the same Worker later reuses the already verified object in a new
  epoch's result. Such reuse succeeds and preserves both provenances; a storage failure or missing
  object is never reinterpreted as inline success. Worker-declared `content_type` is returned as
  advisory metadata, not a content-safety guarantee.

  Resolution errors are `UnknownJob`, `ResultNotRetained` (known attempt with no retained Completed
  result, including failed/cancelled/unknown/legacy attempts), `ArtifactUnavailable`,
  `ArtifactBindingMismatch { field }` for Worker/artifact-id/size/digest disagreement, and
  `ArtifactIntegrity { reason }` for stale/tampered stored bytes. They omit inline text and artifact
  bytes. Resolution is read-only and logs no payload, but it does not fetch orphaned objects over
  the network, repair the store, or dispatch tool work.

States: `Queued / Dispatched / Accepted / StartCommitted / Running / Terminal` with
`TerminalOutcome::{Completed, Failed, Cancelled, Unknown}`. Terminal attempts release the Worker's
single in-flight slot so the next FIFO job can dispatch. `JobCancel` is only issued for a Running
attempt (pre-start cancellation is not modelled on the Brain side).

Fence isolation: every attempt and frame carries `fence_epoch`; old-epoch frames are rejected as
`StaleEpoch`, mismatched ids/targets/tokens are rejected without mutation, and a fresh
`BrainState::new(higher_epoch)` or `advance_fence_epoch` refuses frames from an older Brain.
A late `JobResult` cannot overwrite an already-terminal cancellation and a late confirmed
`JobCancelled` cannot overwrite a natural completion: both return `AlreadyTerminal { outcome }`.

Crash-recovery caveat: `start_sent` is volatile. After a Brain crash, an attempt recovered as
`StartCommitted` must conservatively be treated as "JobStart may have been sent" (Unknown, never
requeued) by the durable caller; this crate implements the in-process boundary only.

### `worker_session`

* `WorkerSessionConfig::new(worker_id, instance_id)` plus `with_max_inline_result_bytes`,
  `with_cancel_confirm_timeout_ms`, `with_cleanup_timeout_ms`, `with_max_terminal_history`.
* `WorkerSession::new(config)`; `begin_connection() -> Result<ConnectionGeneration, _>` increments a
  connection generation (must be disconnected first). Every handler takes the generation of the
  frame and rejects `NotConnected` / `WrongConnection`; all handlers also check target worker id,
  identity and epoch. Highest accepted `fence_epoch` is remembered; strictly lower epochs are stale.
* `accept_dispatch(conn, &pb::JobDispatch) -> Result<pb::JobAccepted, _>` — one active attempt;
  rejects stale epoch, wrong target, busy Worker, unconfirmed cleanup, archived attempt replay and
  malformed fields. Raises the highest epoch only when accepted.
* `handle_job_start(conn, &pb::JobStart, now_unix_ms, &mut supervisor) -> Result<StartOutcome, _>` —
  only the accepted attempt, only on the current connection, with matching target/epoch/identity,
  and a `start_token` strictly greater than the last accepted token (token 0 is rejected). The
  token is consumed before spawning, so a replay cannot spawn twice even if spawn fails.
  `StartOutcome::Started { frame: JobStarted, handle }` or `Failed { frame: JobFailed (code
  SPAWN_FAILED), error }`; `ProcessSpec` is built only from the validated dispatch.
* `complete_job(conn, &pb::JobResult, &mut supervisor) -> Result<(), _>` / `fail_job(conn,
  &pb::JobFailed, &mut supervisor)` — only the Running attempt's exact identity/token; validates
  `terminal_id`, capped inline JSON or well-formed artifact ref; releases the supervisor handle,
  archives the real terminal and frees the slot. A real natural result arriving while a cancel is
  still unconfirmed wins: it archives Completed/Failed, releases the handle and clears the pending
  cancellation. Later frames for the attempt return `AlreadyTerminal`.
* `handle_cancel(conn, &pb::JobCancel, &mut supervisor) -> Result<CancelOutcome, _>`:
  * late cancel for a remembered terminal attempt -> `CancelOutcome::AlreadyTerminal { terminal }`
    (no frame, no state change, supervisor never asked to terminate);
  * Accepted attempt (no process, no start token) -> archived `Cancelled`, no supervisor call and
    no wire frame (`Confirmed { frame: None, evidence: None, .. }`);
  * Running attempt -> calls `terminate_and_confirm(handle, cancel_confirm_timeout_ms)`. Only
    `Ok(ExitEvidence { confirmed: true, .. })` yields `Confirmed { frame: Some(JobCancelled {
    exit_confirmed: true, .. }), evidence: Some(..), terminal: Cancelled }` and frees the slot;
    `Err` yields `Unconfirmed { error }` with **no terminal frame**, archives nothing and keeps
    the attempt in `Cleanup(CancelRequested)` until confirmed or until a real natural terminal.
* `retry_cleanup(&mut supervisor) -> Result<CleanupOutcome, _>` — retries confirmation for the
  pending cleanup. `Confirmed` archives the attempt and frees the slot; a `JobCancelled` frame is
  produced only when the cleanup came from a cancel, the originating connection is still the
  current live connection, and exit is confirmed now. Otherwise the terminal is archived
  `Unknown` with no frame. `Unconfirmed { error }` leaves cleanup pending. Nothing pending ->
  `Err(NoCleanupPending)`.
* `handle_disconnect(&mut supervisor) -> SessionDisconnectReport` — marks disconnected; `Idle`,
  `AbandonedAccepted` (archived Unknown, no process), `CleanupConfirmed { evidence, terminal:
  Unknown }` (never Cancelled) or `CleanupPending { error }`. Unconfirmed cleanup stays active as
  `Cleanup(Disconnected / CancelRequested)` and blocks dispatch even after reconnecting until
  cleanup is confirmed. Old connection generations are rejected; reconnect is `begin_connection`.
* Read-only helpers: `active_attempt()`, `pending_cleanup()`, `terminal(job_id, attempt_id)`,
  `terminal_history_len()`, `highest_fence_epoch()`, `last_start_token()`.
* `ProcessSupervisor` trait: `spawn(ProcessSpec) -> Result<ProcessHandle, SupervisorError>`,
  `terminate_and_confirm(&ProcessHandle, timeout_ms) -> Result<ExitEvidence, SupervisorError>`,
  and default no-op `release(&ProcessHandle)`. `InMemorySupervisor` is a deterministic fake: no OS
  process; queues spawn failures (`fail_next_spawn`), has `FakeTermination::{Confirm, Fail,
  Timeout}` via `set_termination`, records spec/termination/release calls and reports whether a
  fake process is still running. It faithfully leaves a process "running" on `Fail`/`Timeout`.

Local terminal history is bounded (default 256). An evicted late frame is treated as a stray frame
(`NoActiveAttempt`), never as a cancellation.

### `process_supervisor`

`OsProcessSupervisor::new()` (alias `Default`) is a drop-in real `ProcessSupervisor` for `WorkerSession`.
It owns one OS scope per spawned attempt and tracks handles until `release`.

* **Command contract.** `ProcessSpec` carries only `tool_name` + `arguments_json`; it has no typed
  program/args/cwd/env fields. The real supervisor executes the command described by `arguments_json`:
  `{"argv":["program","arg",...], "cwd":"optional dir", "env":{"KEY":"value"}, "clear_env":false}`,
  or `{"program":"program","args":[...]}` instead of `argv`. `env` is overlaid on the inherited
  environment unless `clear_env` is true (then only `env` is passed). A bare JSON array of strings is
  shorthand for `tool_name` = program, array = arguments. Unknown keys, wrong types, empty program,
  embedded NUL, empty/`=`-containing env names and non-existent/relative-unknown working directories
  are rejected as `SupervisorError::SpawnFailed` before any process is created. `ProcessCommand` (with
  `new/arg/args/working_dir/env/env_clear`) exposes the same data for direct construction and
  `ProcessCommand::from_arguments_json(json, fallback_program)` is the decoder. Tool allow-lists and
  approval policy are **not** enforced here — the caller/tool layer must reject disallowed tools first.
* **Windows guarantees.** Each attempt gets an anonymous Job Object with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`
  and `JOB_OBJECT_LIMIT_DIE_ON_UNHANDLED_EXCEPTION`; neither `BREAKAWAY_OK` nor `SILENT_BREAKAWAY_OK` is
  set, so descendants stay in the job and breakaway requests are denied. The root is created with
  `CREATE_SUSPENDED` (stdin/stdout/stderr = `NUL`, inheritance restricted to that one handle), assigned
  with `AssignProcessToJobObject`, then resumed with `ResumeThread`. `terminate_and_confirm` calls
  `TerminateJobObject(..., 137)` and returns `Ok` only after the job handle is signaled and
  `QueryInformationJobObject(JobObjectBasicAccountingInformation)` reports `ActiveProcesses == 0`;
  `GetExitCodeProcess` supplies `exit_code` (`137` when killed, the real code for a natural root exit).
  A timeout returns `ConfirmationTimeout`, any API failure `ConfirmationFailed`; neither is exit evidence.
  Child descendants are not leaked: closing the last job handle (including in `Drop`) triggers
  `KILL_ON_JOB_CLOSE`. Nested jobs require Windows 8 / Server 2012 or later.
* **Linux cgroup v2 guarantees (only when `isolation_mode() == IsolationMode::CgroupV2`).** A dedicated
  delegated cgroup v2 directory (Linux 5.14+ for `cgroup.kill`) is probed once per supervisor: it must be
  an absolute existing cgroup v2 directory (`cgroup.controllers` present), a throw-away child cgroup must
  be creatable and expose `cgroup.procs`, `cgroup.events` and `cgroup.kill`, and cgroup v2 delegation
  containment must allow this process to migrate children into it (write access to the destination
  `cgroup.procs` and to the `cgroup.procs` of the common ancestor with the caller's current cgroup). The
  probe directory is always removed with bounded retries on `EBUSY`/`ENOTEMPTY`. Each attempt creates a
  fresh unique directory `pa-w-<owner_pid>-<seq>-<rand>-<sanitized job>-<sanitized attempt>` under the
  root before spawn. In `pre_exec` the child writes its own pid to the scope's `cgroup.procs` using only
  async-signal-safe raw syscalls (`getpid`/`open`/`write`/`close`) with the path and pid text prepared
  before `fork`; a failed write fails `spawn`. After spawn the parent verifies the root pid is listed in
  `cgroup.procs` (a root that already exited as a zombie is acceptable because the `pre_exec` write had
  to succeed for `spawn` to return); an unlisted running root is killed and cleaned up before returning
  `SpawnFailed`. Descendants inherit the cgroup across `setsid` and double-fork. `terminate_and_confirm`
  writes `1` to `cgroup.kill` and returns `Ok(evidence)` only after the root was reaped and BOTH
  `cgroup.events` reports `populated 0` AND `cgroup.procs` is empty; natural root exit with lingering
  descendants kills them the same way and returns the real root exit code only after that confirmation.
  Timeouts return `ConfirmationTimeout` and operation errors `ConfirmationFailed`; neither is success or
  evidence. Empty scope directories are removed with a bounded retry on `EBUSY`/`ENOTEMPTY`; removal
  failure leaves the real exit code intact and is reported as `scope directory removal pending` in
  `evidence.detail`. `scope_process_count` returns the number of pids in `cgroup.procs` (at least 1 while
  `populated` is set). Startup probes best-effort reclaim stale `pa-w-...` scopes whose recorded owner
  supervisor pid no longer exists under the delegated root (kills via `cgroup.kill`, waits briefly for
  `populated 0`, removes only when empty); live owners' scopes are never touched.
* **Linux process-group fallback (not cgroup v2).** Used when `PA_WORKER_CGROUP_ROOT` / the auto-detected
  `cgroup2` mount is missing, not writable, not cgroup v2, lacks `cgroup.kill`, or fails the delegation
  permission check, and also when `.with_process_group_fallback()` is called explicitly. The supervisor
  reports `IsolationMode::ProcessGroupFallback` (`unix-process-group-fallback`) and emits a one-time
  stderr warning for automatic/unusable-root fallback (none for the explicit request). In this mode no
  cgroup directory is created or claimed and `cgroup_root()` is `None`.
* **Unix guarantees (process-group fallback, not cgroup v2).** The root starts via `std::process::Command` in a new process group
  (`process_group(0)`, `pgid == root pid`), stdio on `/dev/null`. `terminate_and_confirm` sends
  `SIGKILL` to `-pgid`, reaps the root (`try_wait`/`waitpid`) and returns `Ok` only once `kill(-pgid, 0)`
  reports `ESRCH`. `exit_code` is the real code on natural exit and `None` when the root was signaled.
  In fallback mode `scope_process_count` only reports `1`/`0` (group non-empty/empty). **This is not
  cgroup isolation:** a descendant that calls `setsid` or double-forks out of the group escapes the
  scope. On Linux this path lives in `linux.rs`; non-Linux Unix keeps `unix.rs` unchanged.
* **Natural exit.** `try_wait(&handle) -> Result<Option<ExitEvidence>, SupervisorError>` (non-blocking) and
  `wait_for_exit(&handle, timeout_ms) -> Result<Option<ExitEvidence>, SupervisorError>` (`Ok(None)` on
  timeout, never evidence) report natural exit only when the whole scope is empty. If the root exits
  while descendants remain, those leftovers are terminated first (cgroup v2: `cgroup.kill` +
  `populated 0` + root reaped confirmation). `scope_process_count(&handle)` returns kernel job
  accounting (`ActiveProcesses`) on Windows, pids listed in `cgroup.procs` in Linux cgroup v2 mode,
  and `0`/`1` in process-group fallback. `tracked_process_count()` / `is_tracked(&handle)` expose
  bookkeeping.
* **Idempotence / retry / release.** Once exit is confirmed, repeated `terminate_and_confirm`, `try_wait`
  and `wait_for_exit` return the stored evidence until `release(&handle)`. A `ConfirmationTimeout` or
  `ConfirmationFailed` keeps the handle tracked so the call can be retried. `release` forgets an
  already-empty scope; if processes are still alive it terminates them and waits up to
  `release_wait_ms` (`with_release_wait_ms`, default 5 s), keeping the entry tracked if unconfirmed.
  Dropping the supervisor calls `TerminateJobObject` / `cgroup.kill` / sends `SIGKILL` for every
  remaining scope, waits up to 2 s per scope, then closes handles / makes a final bounded attempt to
  remove empty cgroup scopes. Unknown handles yield `SupervisorError::UnknownProcess`.

### Linux cgroup v2 mode: API, environment, limits

* **Mode reporting (all targets).** `OsProcessSupervisor::isolation_mode() -> IsolationMode` returns
  `IsolationMode::WindowsJobObject` on Windows, `IsolationMode::CgroupV2` on Linux only when a delegated
  cgroup v2 root was probed usable, and `IsolationMode::ProcessGroupFallback` otherwise (including all
  non-Linux Unix targets). `IsolationMode::as_str()` yields `windows-job-object`, `linux-cgroup-v2` or
  `unix-process-group-fallback`; `is_cgroup_v2()` / `is_process_group_fallback()` are convenience checks.
* **Root selection (Linux).** `PA_WORKER_CGROUP_ROOT` (`CGROUP_ROOT_ENV_VAR`; read by
  `OsProcessSupervisor::new()`) points at a pre-created delegated cgroup v2 directory. When it is unset or
  empty, the first `cgroup2` mount in `/proc/self/mountinfo` is probed (usually `/sys/fs/cgroup`).
  `OsProcessSupervisor::with_cgroup_root(path)` overrides the environment for one supervisor;
  `with_process_group_fallback()` forces the documented fallback; `cgroup_root() -> Option<&Path>`
  returns the canonical root in cgroup mode and `None` in fallback. The supervisor does not mount
  cgroup2, chown directories, enable controllers or elevate privileges.
* **Delegation requirement.** Because the worker process is normally not root, cgroup v2 delegation
  containment requires write access to the destination `cgroup.procs` and to the `cgroup.procs` of the
  common ancestor between the worker's current cgroup and the delegated root. The Linux CI preparation
  step creates a child of `/sys/fs/cgroup`, chowns it to the runner user and makes
  `/sys/fs/cgroup/cgroup.procs` writable by the runner user for the ephemeral hosted VM; without that,
  the probe honestly reports fallback (and cgroup tests print `SKIP` with the mode).
* **Not claimed.** No cgroup resource controllers or limits (`cpu.max`, `memory.max`, ...), no cgroup
  namespace/mount setup, no dedicated low-privilege job account or Worker credential separation. Stale
  scope recovery is best-effort startup cleanup under a dedicated root only; there is no daemon or
  cross-process recovery protocol, and pid reuse simply makes cleanup skip a stale scope. If PID 1 in a
  container never reaps reparented zombies, `cgroup.events populated` can remain `1` after `cgroup.kill`;
  the supervisor then reports `ConfirmationTimeout` rather than false success.
* **Verification honesty.** Real Linux cgroup v2 tests (`tests/os_process_supervisor_cgroup_linux.rs`, 8
  tests) were authored on a Windows host and cannot be executed there. Local verification covers
  Windows behavior, cross-platform pure parser/name unit tests and Linux-target `cargo clippy
  --all-targets -D warnings` using a scratch crate with stubbed `worker_session` types. Real execution is
  performed by the Ubuntu GitHub Actions job.

### `heartbeat`

* `HeartbeatConfig::new(version, interval_ms, offline_timeout_ms)` validates `interval_ms > 0` and
  `offline_timeout_ms >= 3 * interval_ms` (checked); `HeartbeatConfig::legacy()` is version 0,
  15 s interval, 45 s offline. Constants: `LEGACY_HEARTBEAT_INTERVAL_MS = 15_000`,
  `LEGACY_OFFLINE_TIMEOUT_MS = 45_000`, `MIN_OFFLINE_MULTIPLIER = 3`.
* Brain: `HeartbeatMonitor::new(initial_confirmed, fence_epoch, now_ms)`, `announce_config(cfg)`
  (strictly newer version required), `on_heartbeat(now_ms) -> pb::HeartbeatAck` (updates last-seen,
  repeats the pending advertisement), `on_config_ack(version) -> Result<HeartbeatConfig, _>`
  (only the exact pending version; stale/unknown rejected without rolling back),
  `effective_offline_timeout_ms()` and `check_liveness(now_ms) -> Liveness` (offline when elapsed
  >= threshold).
* Until the ACK, the offline threshold is `max(confirmed.offline_timeout_ms,
  pending.offline_timeout_ms)`: a pending config can never tighten liveness early, so a lost ACK
  cannot make a Worker that still heartbeats on the old interval look offline. After the ACK the
  newly confirmed threshold applies. Yielding a lower threshold for a pending looser config is
  also covered.
* Worker: `HeartbeatAgent::new(worker_id, instance_id, initial)`, `current_config()`,
  `on_register_ack(&RegisterAck)` / `on_heartbeat_ack(&HeartbeatAck) -> Result<Option<
  HeartbeatConfigAck>, _>` — adopt only a strictly newer valid version and emit the ACK; when the
  Brain repeats the identical already-applied version (its pending ACK was lost), re-emit the ACK
  without changing the config; older versions are ignored; invalid thresholds or a reused version
  with different thresholds (`ConflictingConfigVersion`) are rejected without changing config,
  `heartbeat(sent_at_ms)` and `next_heartbeat_at_ms(last_sent_ms)` using the applied interval.

### `artifact_upload`

`ArtifactLimits { max_artifact_bytes, max_chunk_bytes, max_inflight_uploads }` (defaults 64 MiB,
1 MiB, 8). `ArtifactUploadStore::new(limits)` / `with_default_limits()`. Methods mirror the wire
frames: `begin(&pb::ArtifactUploadBegin) -> Result<pb::ArtifactUploadAck, ArtifactError>`,
`receive_chunk(&pb::ArtifactUploadChunk) -> Result<pb::ArtifactUploadAck, _>`,
`finish(&pb::ArtifactUploadEnd) -> Result<pb::ArtifactRef, _>`, `abort(&str) ->
Result<pb::ArtifactUploadAborted, _>`. Inspection: `stored_artifact(artifact_id)` (includes the
exact published bytes and job/attempt/worker binding), `active_upload_count()`,
`pending_temp_bytes()`, `finalized_count()`, `is_active(upload_id)`.

* `begin` validates non-empty upload/artifact/job/attempt/worker ids, a 64-hex SHA-256 (upper or
  lower case; normalized to lower case), declared size within the configured total limit, no
  active duplicate upload id, no already-published artifact id and the in-flight upload limit.
* Chunks must have non-empty data within the per-chunk limit and `offset == next_offset` exactly.
  Gaps/out-of-order start (`ChunkGap`), duplicates/overlaps (`DuplicateChunk`), empty chunks,
  chunks over the per-chunk limit and any chunk extending past the declared total are rejected
  **without mutating** the active upload, so the sender can retry the correct chunk.
* `finish` is terminal: on success the accumulated SHA-256 must equal the digest declared at
  `begin`; only then is an `ArtifactRef { artifact_id, size_bytes, sha256_hex }` returned and the
  bytes published into the in-memory store. An incomplete upload or digest mismatch removes the
  upload and discards its temporary bytes, returns an error and produces no ref. `abort` discards
  only that in-flight upload's temporary bytes; already-published artifacts stay.
* Memory only: no network I/O, no disk, no persistence, no expiry beyond explicit abort/failure.

## gRPC runtime (`grpc`, optional TLS/mTLS)

`pub mod grpc` (re-exporting `src/grpc_brain.rs` + `src/grpc_worker.rs`, backed by the private
`src/grpc_tls.rs` helper) is real tonic 0.12 over TCP HTTP/2. It is a loopback-tested vertical slice
with all state in memory. Transport is plaintext `http://` by default (all existing loopback tests);
TLS is opt-in with `https://` and explicit in-memory PEM material as described in "Optional TLS and
mutual TLS" below.

### Brain

```rust
let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
let server = BrainGrpcServer::new(
    BrainState::new(fence_epoch),
    BrainGrpcConfig::new()
        .with_heartbeat_config(HeartbeatConfig::new(1, 100, 500)?)
        .with_pairing_code("pair-code", "worker-1")   // single-use; "" assigns worker-<n>
        .with_worker_credential("worker-2", "long-lived-credential"),
)?;
let brain: BrainGrpcHandle = server.handle();          // cloneable
let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
tokio::spawn(server.serve_listener(listener, async move { let _ = shutdown_rx.await; })); // or server.serve(addr, fut)

brain.enqueue_job(JobSpec::new("job-1", "worker-1", "echo", args_json, 10_000)).await?;
let terminal = brain.wait_for_terminal("job-1", Duration::from_secs(20)).await?;
```

* `BrainGrpcServer::new(BrainState, BrainGrpcConfig) -> Result<Self, WorkerGrpcError>` validates the
  config (protocol version 2; heartbeat v0 = legacy defaults; artifact limits; TLS PEM material when
  present) and creates the in-memory `ArtifactUploadStore`. `serve_listener(listener, shutdown)` /
  `serve(addr, shutdown)` serve TLS when the config carries `with_tls` / `with_mtls` (tonic
  `ServerTlsConfig` with rustls) and plaintext otherwise; both drain on
  shutdown: connected workers receive `Error { code: "SERVER_SHUTTING_DOWN", retryable: true }` and
  their streams end. `handle()`, `state()`, `artifacts()` expose the shared state.
* `BrainGrpcHandle`: `enqueue_job(JobSpec)` (enqueue; dispatch immediately if the target is live and
  idle, otherwise on its next registration), `cancel_job(job_id, reason) -> Result<bool, _>`
  (`request_cancel` + `JobCancel`; only `Running`; stays non-terminal until `JobCancelled` with
  `exit_confirmed: true`), `attempt(job_id)`, `job_result(job_id) -> Option<JobResultRecord>`
  (cloned, read-only retained result of an accepted `Completed`; payload is never logged),
  `resolved_job_result(job_id) -> Result<ResolvedJobResult, JobResultResolutionError>` (consumer-safe
  read: inline text unchanged; artifact bytes only after ownership/reference/byte verification, with
  separate original upload provenance; unknown, no-retained-result, unavailable and mismatched
  artifacts are distinct errors), `worker_snapshot(worker_id)`, `stored_artifact(id)`,
  `online_workers()`, `worker_presence(worker_id)` (instance, connection generation, confirmed/pending
  heartbeat config, last_seen, heartbeat/config-ACK counters), `wait_until_online(worker, timeout)`,
  `wait_for_state(job, AttemptState, timeout)`, `wait_for_terminal(job, timeout)`, `fence_epoch()`.
* The generated `WorkerV2` trait is fully implemented: bidi `Attach` plus unary `Register`,
  `SendHeartbeat`, `ReportHeartbeatConfigAck` (the unary RPCs share Hello/auth/config validation and
  return tonic `Status` errors: `UNAUTHENTICATED`, `INVALID_ARGUMENT`, `FAILED_PRECONDITION`, ...).
* `Attach` accepts only `Hello` first (protocol version 2, non-empty `instance_id`, exactly one of
  pairing code / credential) -> `RegisterAck` (worker id, credential only when pairing consumed the
  code, heartbeat config, fence epoch). Pairing codes are single-use and replace any older credential
  of that worker; credentials are matched credential -> worker and must name the same `worker_id`.
  Then: `Heartbeat` -> `HeartbeatAck`; `HeartbeatConfigAck` -> `HeartbeatConfigAckResponse`;
  `JobAccepted` -> `accept_dispatch` + `commit_start` + `take_job_start` -> `JobStart`;
  `JobStarted`/`JobResult`/`JobFailed`/`JobCancelled` -> the matching `BrainState` handler, after which
  the next queued job of that worker is dispatched. A `JobResult` carrying an `ArtifactRef` is accepted
  only if the store holds that artifact for the same worker with identical size and SHA-256; the
  accepted result is retained for `handle.job_result(job_id)`.
* Artifact frames: `Begin` -> `ArtifactUploadAck(0)`; `Chunk` -> ACK; `End` ->
  `ArtifactUploadComplete`; `Abort` -> `ArtifactUploadAborted`; errors -> `ArtifactUploadError` with
  codes (`CHUNK_GAP`, `INCOMPLETE`, `DIGEST_MISMATCH`, ...). Chunk errors leave the upload active
  (retryable); finish errors/abort discard it. `Begin` must name an existing attempt of that worker with
  matching attempt id/no/fence epoch; upload ids are owned by the worker that began them.
* Rejections are deterministic `Error` frames, never panics: `INCOMPATIBLE_PROTOCOL`, `UNAUTHENTICATED`,
  `INVALID_HELLO`, `ALREADY_CONNECTED`, `NOT_REGISTERED`, `EMPTY_FRAME`, `ALREADY_REGISTERED`,
  `WORKER_MISMATCH`, `ROUTING_REJECTED`, `HEARTBEAT_CONFIG_REJECTED`, `ARTIFACT_REF_REJECTED`,
  `ARTIFACT_ERROR`-family codes. Registration failures close the stream after the Error; routing and
  artifact rejections leave it open. Stream end/error calls `BrainState::on_worker_disconnect`
  (pre-start attempt requeued as a new attempt; after `JobStart` handed out -> terminal `Unknown`).
* Heartbeat: `HeartbeatMonitor` starts from legacy, announces the configured positive version as
  pending and confirms it only on the Worker's ACK; a re-emitted ACK for the already-confirmed version
  is accepted idempotently (legacy v0 is re-ACKed on every registration). No offline timer is driven.

### Durable SQLite runtime (opt-in)

The default `BrainGrpcServer::new(BrainState, BrainGrpcConfig)` remains purely in memory and the
existing tests are unchanged. Passing a path opts the same tonic service into a SQLite-backed store:

```rust
let config = BrainGrpcConfig::new()
    .with_pairing_code("pair-code", "worker-1")
    .with_artifact_limits(ArtifactLimits::default())
    .with_state_path("data/worker-v2/brain.sqlite3");
let server = BrainGrpcServer::open(config).await?;   // or open_durable(path, config).await?
let brain = server.handle();
// ... serve_listener(...), enqueue_job(...), workers connect as usual ...
```

* `BrainGrpcConfig::with_state_path(path)` (plus a `state_path()` getter) selects durable mode; parent
  directories are created on open. `BrainGrpcServer::open(config).await` requires the path;
  `BrainGrpcServer::open_durable(path, config).await` supplies it explicitly. `BrainGrpcServer::new`
  rejects a path-carrying config with `WorkerGrpcError::InvalidConfig` instead of dropping durability.
  `WorkerGrpcError::Persistence(String)` reports every storage/schema/corruption error.
* `enqueue_job` returns `Result<AttemptRecord, WorkerGrpcError>` (`Routing` or `Persistence`); all
  other handle queries and commands (`attempt`, `job_result`, `worker_snapshot`, `stored_artifact`, `online_workers`,
  `worker_presence`, `wait_until_online`, `wait_for_state`, `wait_for_terminal`, `fence_epoch`,
  `cancel_job`) work unchanged and operate on persisted records after a reopen. Workers are offline
  until they really reconnect.
* **Schema** (SQLite WAL, `synchronous = FULL`, one pooled connection, `PRAGMA user_version = 1`;
  implemented in the private `src/persistence.rs`):
  * `meta` - `fence_epoch`, `next_auto_worker_id`;
  * `brain_state(id = 1)` - one JSON snapshot per committed mutation: fence epoch, every
    `AttemptRecord` (job spec, lifecycle state, start token/sent flag, cancel flag, deadline,
    terminal outcome and, for accepted `Completed` attempts, the retained `JobResultRecord`
    payload/provenance), worker FIFO queues and in-flight slots;
  * `credentials` - domain-separated SHA-256 verifier -> owning worker id, never the plaintext
    credential; authentication hashes the presented credential and compares every verifier in
    constant time;
  * `pairings` - domain-separated SHA-256 verifier of the single-use pairing code plus binding and
    consumed flag/worker/time; a consumed code stays consumed across restarts even if the embedder
    configures it again;
  * `artifacts` - finalized artifact id, reference fields, worker/upload/job/attempt ids, fence epoch,
    content type and exact bytes (BLOB), reloaded on open and re-checked against size + SHA-256;
  * `attempt_events` - append-only audit trail of persisted attempt lifecycle transitions.
* **Durable-first ordering.** In durable mode each mutation runs on a detached copy of `BrainState`,
  is committed in one SQLite transaction, and only then adopted as live state before the matching
  frame is handed to the transport. That covers enqueue, `Queued -> Dispatched`, accept +
  `commit_start` + `take_job_start` (before `JobStart` is sent), `JobStarted`, result, failure,
  confirmed cancellation, `cancel_requested`, disconnect handling (requeue / Unknown) and artifact
  finalization (before `ArtifactUploadComplete`). A failed transaction leaves memory untouched and
  sends `Error { code: "PERSISTENCE_FAILED" }` (or returns `WorkerGrpcError::Persistence`) instead
  of a frame that would claim success.
* **Recovery cutoff.** Every `open` reads, bumps and commits the persisted fence epoch together with
  the recovered snapshot (first open of a fresh file: epoch 0 -> 1). Only attempts persisted as
  `Queued` stay dispatchable: they are re-keyed to the new epoch (`fence_epoch`, `attempt_id`), keep
  `attempt_no` and their FIFO position, and are dispatched after the same explicit worker reconnects
  with its persisted credential. Every attempt persisted as `Dispatched`, `Accepted`,
  `StartCommitted` or `Running` is restored as terminal `Unknown { reason: BrainEpochSuperseded }`:
  the crash may have happened after `JobStart` was committed/handed to the transport, so the side
  effect is uncertain and the job is **never auto-dispatched again**. Terminal attempts, their
  recorded outcome and retained results, and artifacts persist across reopens. Old-epoch frames
  cannot mutate the new state (`STALE_EPOCH` /
  attempt / routing rejection).
* **Credentials across restart.** Persisted credential verifiers authenticate the original worker
  after reopen even when the new config omits that pairing code or credential; a config credential
  already bound in the database keeps its persisted owner (seeding is insert-if-absent). Pairing a
  new code for a worker revokes that worker's previous verifiers in the same transaction. The
  auto-worker id counter is persisted so a later pairing cannot reuse `worker-1`.
* **Not covered:** in-progress artifact uploads are volatile (the worker retries and gets
  `UNKNOWN_UPLOAD`), TLS material/pairing expiry/revocation/rate limiting remain as before, there is
  no cross-process lease or HA (one live Brain per database file is assumed). `WorkerGrpcRunner`
  keeps its single-connection `connect` + `run` API; the opt-in `run_reconnecting` loop (see
  "Worker automatic reconnect" below) reconnects with the saved credential and never replays the
  consumed pairing code. Opening a corrupt file, a foreign/newer `user_version`, a version-1
  database missing required tables, a corrupt snapshot or an artifact failing its integrity check
  returns `WorkerGrpcError::Persistence` without migrating or guessing.

### Worker

```rust
let runner = WorkerGrpcRunner::connect(
    WorkerGrpcRunnerConfig::new(brain_url, instance_id)
        .with_pairing_code(code)   // or .with_worker_id(id).with_credential(credential)
        // .with_identity(name, platform, version), .with_capabilities([...]),
        // .with_max_inline_result_bytes(n), .with_cancel_confirm_timeout_ms(ms), ...
).await?;
let assigned_id = runner.worker_id().to_owned();
let issued = runner.credential_was_issued().then(|| runner.credential().unwrap().to_owned());
let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
let task = tokio::spawn(runner.run(ExitStatusHandler, async move { let _ = shutdown_rx.await; }));
```

* `connect` validates the config, builds the `Endpoint` (applying an explicit `ClientTlsConfig` when
  `with_tls_ca_pem` is set), opens `Attach` with the generated `WorkerV2Client`, sends `Hello` and waits
  (bounded) for `RegisterAck`; validates it; creates `HeartbeatAgent` from legacy, applies the RegisterAck config via
  `on_register_ack` and sends the resulting `HeartbeatConfigAck`; creates `WorkerSession` and calls
  `begin_connection`. Getters: `worker_id()`, `instance_id()`, `credential()`, `credential_was_issued()`,
  `heartbeat_config()`.
* `run(handler, shutdown) -> Result<WorkerRunReport, WorkerGrpcError>`, `handler: JobResultHandler`
  (default `ExitStatusHandler`): sends periodic `Heartbeat`s on a 10 ms ticker; `HeartbeatAck` ->
  `HeartbeatAgent::on_heartbeat_ack` -> applies a newer config and emits `HeartbeatConfigAck`;
  `JobDispatch` -> `accept_dispatch` -> `JobAccepted`; `JobStart` -> `handle_job_start` -> **real**
  `OsProcessSupervisor` spawn of `arguments_json` (argv / program+args / cwd / env / clear_env) ->
  `JobStarted` or `JobFailed { code: "SPAWN_FAILED" }`. Rejections send a Worker `Error` frame
  (`DISPATCH_REJECTED`, `START_REJECTED`, `CANCEL_REJECTED`) and continue.
* Natural exit is observed with `OsProcessSupervisor::try_wait` (non-blocking, whole scope gone);
  `ExitEvidence` -> `ProcessExitInfo` -> `handler.on_process_exit` -> `JobOutcome::Completed { inline_json }`
  or `Failed { code, message, retryable }` -> `WorkerSession::complete_job` + `JobResult`, or `fail_job` +
  `JobFailed`. Default handler: exit code 0 -> inline JSON `{"exit_code":0,"success":true}`; other ->
  `PROCESS_EXIT_NONZERO`; no code -> `PROCESS_TERMINATED`. Results carry terminal id
  `<job_id>-t<attempt_no>`; stdout/stderr are not captured.
* `JobCancel` -> `WorkerSession::handle_cancel` -> real `terminate_and_confirm`. Only a confirmed exit
  produces `JobCancelled { exit_confirmed: true }`; `Unconfirmed` emits nothing and the ticker retries
  `retry_cleanup`; `AlreadyTerminal` is ignored (a late cancel never overwrites a natural result); a
  cancel before `JobStart` is archived without a frame.
* `Error` frames from the Brain are remembered; if the stream then closes `run` returns
  `Err(BrainRejected { code, message })` (else `Err(StreamClosed)` / `Err(Status)`). Only caller shutdown
  returns `Ok(WorkerRunReport)` after `handle_disconnect` terminates and confirms any real process tree
  (archives `Unknown`, never `Cancelled`), drops the outbound sender (half-close) and waits up to
  `WORKER_GRPC_SHUTDOWN_DRAIN_TIMEOUT_MS` (5000 ms; raised from 1000 ms for loaded local and
  GitHub-hosted Windows headroom) for the Brain to end its half. Already in-flight frames
  (notably a trailing `HeartbeatAck`) are consumed until EOF; `drained_cleanly` is true only for
  a clean EOF before expiry, false for a stream error or timeout. Report fields: `worker_id`,
  `credential`, `credential_issued`, `exit`, `jobs_started`, `jobs_completed`, `jobs_failed`,
  `cancellations_confirmed`, `heartbeats_sent`, `config_acks_sent`, `cleanup_unconfirmed`,
  `drained_cleanly`.
* `WorkerGrpcRunner` is `Send + 'static` (not `Sync`), so the returned future can be `tokio::spawn`ed.
  `OsProcessSupervisor` owns Win32 `HANDLE`s and is not auto-`Send`; `grpc_worker.rs` wraps it in a
  private `SendSupervisor` newtype with one documented `unsafe impl Send` and a delegating
  `ProcessSupervisor` impl. All runner async helpers take `&mut self`; no supervisor reference is shared
  across threads. `run` blocks its own task inside the supervisor's bounded `terminate_and_confirm`
  during cancel/shutdown confirmation; natural-exit polling is non-blocking.

#### Worker automatic reconnect (`run_reconnecting`)

The default single-connection API (`connect(config).await?` then `run(handler, shutdown)`) is
unchanged and ignores the reconnect policy. Reconnection is **opt-in** on the config and uses an
associated function because the very first connect may fail before a runner exists:

```rust
let policy = WorkerReconnectPolicy::default() // 250 ms -> x2 -> 10 s cap, unlimited, reset_after 30 s
    .with_initial_backoff(Duration::from_millis(50))
    .with_max_backoff(Duration::from_secs(2))
    .with_multiplier(2.0)
    .with_max_attempts(5)                 // optional; .unlimited() removes the bound
    .with_reset_after(Duration::from_secs(30)); // attached time that makes a cycle stable
let config = WorkerGrpcRunnerConfig::new(brain_url, instance_id)
    .with_pairing_code(code)              // or .with_worker_id(id).with_credential(credential)
    .with_reconnect(policy);
let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
let loop_task = tokio::spawn(WorkerGrpcRunner::run_reconnecting(
    config,
    ExitStatusHandler,
    async move { let _ = shutdown_rx.await; },
));
// ... later: send shutdown; the task returns Result<WorkerReconnectReport, WorkerReconnectError>.
```

* **Policy** (`WorkerReconnectPolicy: Debug + Clone + PartialEq`): `initial_backoff` (default
  250 ms), `max_backoff` (10 s), `multiplier` (2.0), `max_attempts` (`None` = unlimited) and
  `reset_after` (30 s), with `with_initial_backoff`, `with_max_backoff`, `with_multiplier`,
  `with_max_attempts`, `unlimited`, `with_reset_after` and the matching getters.
  `reconnect_policy()` reads back the policy attached with `with_reconnect`. Validation (before
  any network I/O): initial backoff non-zero, `max_backoff >= initial_backoff`, multiplier finite
  and >= 1.0, `max_attempts != Some(0)`; `with_initial_backoff` raises `max_backoff` when needed.
  Backoff is deterministic (whole milliseconds, at least 1 ms, capped) with **no jitter**.
* **Attempts and backoff.** One attempt = one `WorkerGrpcRunner::connect` (dial + `Attach` +
  `Hello`/`RegisterAck`). Both a failed attempt and an attached cycle that ends with a retryable
  error count as one consecutive failure: after failure `k` the loop sleeps the current delay
  (`initial_backoff` for the first failure, then `min(max_backoff, previous * multiplier)`), with
  the sleep interrupted by local shutdown. A cycle that stayed attached for at least `reset_after`
  before ending is stable: when it ends, the failure streak and delay reset (so its own error, if
  retryable, starts a new streak at 1 and sleeps `initial_backoff`). A Brain that repeatedly
  accepts the Worker and drops it before `reset_after` therefore grows the delay and is counted;
  there is no tight retry loop even for accept-then-drop. `max_attempts = Some(n)` returns
  `Err(WorkerReconnectError::Stopped { report, error, exhausted: true })` after the n-th
  consecutive failure, without another sleep or attempt. `None` retries retryable failures
  forever; permanent errors always stop immediately.
* **Retryable vs permanent.** Retryable: `WorkerGrpcError::Transport`, `StreamClosed`,
  `HandshakeTimeout`, gRPC statuses `Unavailable`, `Cancelled`, `DeadlineExceeded`, `Aborted`,
  `Unknown`, `ResourceExhausted`, `Internal`, and Brain rejections `SERVER_SHUTTING_DOWN` /
  `ALREADY_CONNECTED`. Permanent (stop immediately with `Stopped { exhausted: false, .. }`):
  `BrainRejected` `UNAUTHENTICATED` / `INVALID_HELLO` / `INCOMPATIBLE_PROTOCOL` /
  `HEARTBEAT_CONFIG_REJECTED` / ..., gRPC `Unauthenticated` / `PermissionDenied` /
  `InvalidArgument` / `Unimplemented` / `FailedPrecondition` / `NotFound`, `Protocol`,
  `InvalidConfig`, worker-session / heartbeat / supervisor errors.
* **Credentials.** The first attempt uses the configured pairing code or credential as-is. After
  the first successful `Hello`/`RegisterAck` with a pairing code, the issued credential and the
  assigned worker id are retained and **every** later attempt uses them; the single-use pairing
  code is never sent again on any retry path (retry path configs are rebuilt from the retained
  credential only). A pre-provisioned credential is reused the same way. No credential or pairing
  code is logged or included in reports.
* **Disconnect and cycles.** When an attached cycle ends with a retryable error (graceful Brain
  shutdown, transport drop), the runner executes its normal cleanup (running processes terminated
  and confirmed; never reported as completed), aggregates that cycle's counters, backs off and
  dials again, creating a fresh `WorkerSession` per cycle. Each cycle is recorded as a
  `WorkerReconnectCycle { cycle, worker_id, credential_reused, end: Shutdown | Error,
  jobs_started, jobs_completed, jobs_failed, cancellations_confirmed, cleanup_unconfirmed,
  drained_cleanly }`.
* **Local shutdown.** The caller's `shutdown` future is observed while connecting, while sleeping
  in backoff and while attached. It drops a pending connect, wakes a backoff sleep immediately and
  lets an attached cycle run the same cleanup / half-close / bounded drain as `run`. Then
  `run_reconnecting` returns `Ok(WorkerReconnectReport)` with `shutdown_requested == true` and
  starts no further attempt. (Because a cancelled connect may already have sent `Hello`, see the
  pairing limitation below.)
* **Report** (`WorkerReconnectReport`): `worker_id: Option<String>`, `credential_issued`,
  `connection_attempts` (attempts started), `failed_connect_attempts`, `connected_cycles`
  (`== cycles.len()`), `reconnect_attempts` (attempts after the very first attempt, including
  successful reconnects), `credential_reuses` (successful cycles after the first that used the
  retained credential; cycle 1 is never counted), `last_credential_reused`, `shutdown_requested`,
  aggregated `jobs_started` / `jobs_completed` / `jobs_failed` / `cancellations_confirmed` /
  `heartbeats_sent` / `config_acks_sent` (`u64`, summed over every cycle including error-ended
  ones), `cleanup_unconfirmed` (OR over cycles) and `cycles`. `connection_attempts` equals
  `connected_cycles + failed_connect_attempts` unless the last attempt was cancelled in flight by
  shutdown (then it is `failed + 1` with no connected cycle for it).
* **Errors.** `run_reconnecting` returns `Result<WorkerReconnectReport, WorkerReconnectError>`
  where `WorkerReconnectError::Config(WorkerGrpcError)` means validation failed before any
  attempt (including a missing `with_reconnect(...)` policy), and
  `WorkerReconnectError::Stopped { report, error, exhausted }` carries the partial report plus
  the permanent error or the exhausted failure bound. Helpers: `error()`, `report()`,
  `exhausted()`, `into_report_and_error()`.
* **Trait reuse.** `JobResultHandler: Send` is unchanged; a blanket
  `impl<H: JobResultHandler + ?Sized> JobResultHandler for &mut H` lets `run_reconnecting` reuse
  one handler value across cycles without cloning or changing existing implementors.
* **Limitations.** No jitter; no DNS refresh/address discovery; no multi-Brain failover or HA —
  every attempt dials the same `brain_url`. Pairing codes are single-use: if a pairing
  `Hello`/`RegisterAck` exchange consumes the code but the response is lost (`RegisterAck`
  timeout, transport drop, or a local shutdown right after `Hello`), no credential was learned;
  the next attempt with that code is rejected as `UNAUTHENTICATED` and the loop stops. Re-pair
  out of band. Recovery is conservative: an attempt the Brain already considered started/running
  is recovered as `Unknown`, never re-dispatched. Reconnect uses the same single live connection
  per worker id (`ALREADY_CONNECTED` is retried with backoff). Each cycle gets a fresh in-memory
  session; only Brain durable state decides what may dispatch after a reconnect. Job
  timeout/deadline non-enforcement is unchanged.
### Optional TLS and mutual TLS

TLS is opt-in and uses tonic's rustls transport (`tonic` `tls` feature); certificate and hostname/IP
SAN verification uses rustls' standard webpki verifier and is never disabled. Material is passed as
in-memory PEM bytes by the embedder; the runtime reads no certificate files.

```rust
// Brain: identity = server leaf certificate (first) + intermediates; key = matching private key.
let brain_config = BrainGrpcConfig::new()
    .with_pairing_code("pair-code", "worker-1")
    .with_tls(server_cert_pem, server_key_pem); // TLS only
    // .with_mtls(server_cert_pem, server_key_pem, client_ca_pem) // also require client certs
let server = BrainGrpcServer::new(BrainState::new(fence_epoch), brain_config)?;
// server.serve_listener(listener, shutdown) now speaks TLS (ALPN h2) on the bound listener.

// Worker: https:// URL, explicit trust root, optional SAN name override and client identity.
let runner = WorkerGrpcRunner::connect(
    WorkerGrpcRunnerConfig::new("https://127.0.0.1:50051", instance_id)
        .with_pairing_code("pair-code")
        .with_tls_ca_pem(ca_pem)       // trust exactly this CA bundle for the Brain certificate
        .with_tls_domain("localhost")  // override the name checked; omit to verify the URL host
        // .with_tls_client_identity(client_cert_pem, client_key_pem) // for a with_mtls Brain
).await?;
```

Public API:

* `BrainGrpcConfig::with_tls(identity_cert_pem, identity_key_pem)` — enable TLS. The server identity is
  handed to tonic `ServerTlsConfig::new().identity(Identity::from_pem(...))`.
* `BrainGrpcConfig::with_mtls(identity_cert_pem, identity_key_pem, client_ca_pem)` — enable TLS and
  require every Worker to present a certificate chain signed by `client_ca_pem` (tonic
  `ServerTlsConfig::client_ca_root`; client auth is mandatory, `client_auth_optional` stays `false`).
* `BrainGrpcConfig::with_tls_config(BrainTlsConfig)` and
  `BrainTlsConfig::new(cert_pem, key_pem).with_client_ca_pem(ca_pem)` — compose the same material
  explicitly. `BrainTlsConfig`'s `Debug` redacts the private key (`<redacted>`).
* `WorkerGrpcRunnerConfig::with_tls_ca_pem(ca_pem)` — trust exactly the supplied CA bundle and require
  an `https://` `brain_url`. The Worker builds an explicit `tonic::transport::Endpoint` and applies
  `ClientTlsConfig::new().ca_certificate(Certificate::from_pem(...))` plus optional `.domain_name(...)`
  / `.identity(...)` before opening the channel and constructing the generated `WorkerV2Client` from it
  (the generated `connect` helper cannot take a custom CA).
* `WorkerGrpcRunnerConfig::with_tls_domain(name)` — override the hostname or IP literal verified against
  the server certificate SAN. When omitted with TLS enabled, the host part of `brain_url` is verified.
* `WorkerGrpcRunnerConfig::with_tls_client_identity(cert_pem, key_pem)` — present a client certificate
  chain and key to an mTLS Brain. `WorkerGrpcRunnerConfig`'s `Debug` redacts the key (`<redacted>`).
* A `https://` URL without `with_tls_ca_pem` is rejected (`InvalidConfig`) rather than using system
  roots; `with_tls_ca_pem` (or a TLS domain/client identity) with an `http://` URL is rejected too, so
  there is no silent plaintext downgrade. Empty input, malformed/unparsable PEM, PEM with no
  certificate/supported private key and empty or whitespace-containing domain names are rejected as
  `WorkerGrpcError::InvalidConfig` by `BrainGrpcServer::new` / `WorkerGrpcRunner::connect` before a
  listener serves or a socket is opened.

Guarantee: over real TLS TCP loopback, a Worker that trusts the issuing CA and checks a name in the
server certificate SAN (DNS `localhost` or IP `127.0.0.1`) completes registration and a real echo job;
a Worker trusting another CA, or checking a hostname absent from the SAN, fails the TLS handshake and
never registers. With `with_mtls`, a Worker without a client certificate or with one from an untrusted
CA is rejected during the TLS handshake. Tests use `rcgen 0.13` to generate a throw-away CA, server
certificate (SAN `localhost`, `127.0.0.1`) and client certificates in memory; keys are test-only and
never written to disk.

Limits (no production TLS claim): in-memory PEM supplied by the embedder only — no file loading or
watching, no rotation/reload, no revocation (CRL/OCSP), no secret storage or KMS/HSM, no native/system
root store, no configurable cipher suites/versions or TLS policy, no client-certificate-to-worker
authorization beyond the handshake, and no audit. Plaintext `http://` remains the default for existing
loopback tests; TLS protects only the transport and does not change the demo-only in-memory credential
derivation, persistence gaps or any other limitation below.

### Explicitly omitted / not production-ready

* Plaintext `http://` remains the default. TLS/mTLS is available in-memory as described above; there is
  no certificate rotation/revocation, secret store or production TLS policy. No runnable Worker/Brain
  binary in this crate.
* Persistence is an opt-in, single-process SQLite store (see "Durable SQLite runtime" above); there is
  no HA/cross-process lease, in-progress upload checkpointing or TLS material persistence. No
  pairing-code expiry, revocation API, rate limiting, admin API or liveness offline marking. Heartbeat
  deadlines are tracked but not enforced.
* Pairing mints a deterministic domain-separated SHA-256 credential from pairing code, worker id, fence
  epoch and nonce: **not a CSPRNG**. Production needs OS randomness and hashed-at-rest credentials.
* No job timeout/deadline enforcement (`timeout_ms`/`deadline_unix_ms` are carried but unused).
  Worker auto-reconnect is opt-in and deliberately small: no jitter, no DNS refresh/address
  discovery and no Brain failover/HA (all attempts dial the same `brain_url`). No worker takeover
  (a second live stream is rejected), no worker pool or auto-routing, no tool allow-list
  (`arguments_json` is executed as given by the supervisor).
* Worker-side artifact upload is not implemented; artifact frames are Brain-side only (tested with a
  raw generated client). No stdout/stderr capture or artifact-backed results from the default handler.
* Linux real-process tests were not executed on the Windows development host. Linux cgroup v2 mode is
  implemented and gated by an honest capability probe; without a usable delegated root it reports
  `IsolationMode::ProcessGroupFallback` (not cgroup isolation). Real cgroup v2 behavior is verified only
  by the Ubuntu CI job (see the Linux cgroup v2 section above).

### Loopback test evidence (`tests/grpc_e2e.rs`, 9 tests, Windows)

Every test binds `127.0.0.1:0`, serves the real tonic `WorkerV2` service and uses bounded timeouts;
worker tests spawn real harmless processes. (1) Pairing -> real `cmd.exe /D /C echo` -> `Completed`,
report shows 1 started/completed, config ACK, clean drain. (2) Credential reconnect -> real exit code 3
-> `Failed { code: "PROCESS_EXIT_NONZERO", message contains 3 }` -> follow-up job completes. (3) 60 s
real process cancelled while `Running`; `Cancelled` only after confirmed exit, the marker the command
writes after 60 s never appears, second cancel rejected by routing, report has 1 confirmed cancellation.
(4) Auto-generated worker id, first heartbeat, clean shutdown/drain, reused pairing code ->
`UNAUTHENTICATED`, issued credential reconnect, two queued jobs drain to an empty queue. (5) Bad
credential, heartbeat before Hello, empty envelope, incompatible protocol, unknown-worker and
unknown-job `JobAccepted` all yield deterministic Error codes and the server still completes a real job.
(6) Advertised v5 heartbeat config applied by `HeartbeatAgent`, ACKed (pending -> None), periodic
heartbeats keep arriving. (7) Raw job flow + artifact Begin/gap rejected and retried/chunks/End ->
`Complete`; stored bytes verified; `JobResult` with that `ArtifactRef` -> Completed; unknown artifact ref
-> `ARTIFACT_REF_REJECTED` and a later inline result still completes. (8) Missing program ->
`Failed { code: "SPAWN_FAILED" }`, next job completes. (9) Unary Register/SendHeartbeat/ConfigAck
(single-use code, bad credential, wrong instance, stale ACK), then Attach with the issued credential;
a concurrent duplicate Attach -> `ALREADY_CONNECTED`.

### TLS test evidence (`tests/grpc_tls.rs`, 11 tests, Windows; 2 in-module TLS helper unit tests)

All certificate material comes from an in-memory `rcgen` PKI (no files). (1) Correct CA + domain
override `localhost` -> pairing registration -> real `cmd.exe /D /C echo` job -> `Completed`, worker
report 1 started/completed, clean drain over TLS. (2) Correct CA without domain override ->
`https://127.0.0.1:<port>` verifies the IP SAN and registers. (3) Wrong CA -> TLS handshake error
(`WorkerGrpcError::Transport`), worker never online. (4) Correct CA + wrong domain -> handshake error,
worker never online. (5) `with_tls_ca_pem` with `http://` -> `InvalidConfig` before connecting. (6)
Missing/malformed Worker TLS config (https without CA, empty/bad CA, key used as CA, empty/whitespace
domains, TLS options without CA, malformed client identity) -> `InvalidConfig`. (7) `BrainGrpcServer::new`
rejects empty/malformed server cert/key, wrong PEM kinds, invalid base64 PEM and empty/garbage client CA
as `InvalidConfig`. (8) mTLS with a client certificate signed by the configured client CA -> registers and
completes a real echo job. (9) mTLS Worker without a client certificate -> handshake rejected, never
online. (10) mTLS Worker with a client certificate from an untrusted CA -> handshake rejected, never
online. (11) `Debug` output of Brain/Worker TLS configs contains `<redacted>` and never private-key PEM.
The binary finished in ~0.3 s on this host. The 2 unit tests in `src/grpc_tls.rs` cover empty/garbage/
wrong-kind PEM and empty/whitespace domain rejection.


### Durable restart test evidence (`tests/grpc_persistence.rs`, 7 tests + 1 ignored fixture, Windows)

Run against temporary SQLite files under the exclusive test temp dir with real loopback tonic
servers, real `WorkerGrpcRunner` processes and harmless marker commands
(`cmd.exe /D /C echo ...>> marker.txt` with an explicit cwd):

1. `completed_job_and_artifact_survive_server_drop_and_reopen` (a) - a raw worker completes an
   artifact-backed job; the server stops and the same path is reopened with a config containing no
   pairing code or credential: epoch 1 -> 2, the terminal `Completed` outcome/attempt id and the
   stored artifact bytes/reference survive, online workers are empty, and the old credential
   reconnects (no new credential issued) without receiving any duplicate frame.
2. `queued_jobs_survive_restart_and_execute_exactly_once_after_reconnect` (b) - a pairing credential
   is saved and the worker stopped; two marker jobs are enqueued offline (Queued, FIFO on disk);
   the path is reopened with no old pairing config; both attempts are re-keyed to epoch 2 and stay
   Queued; the real worker reconnects with the saved credential and executes both once in FIFO
   order (marker lines `one`, `two`; report `jobs_started == 2`, `jobs_completed == 2`, no extra
   dispatch).
3. `running_attempt_recovers_unknown_after_process_kill_and_never_replays` (c) - a raw start reaches
   Running, then the fixture **child process is killed** (no detach handler runs); reopen finds
   terminal `Unknown { BrainEpochSuperseded }` with an empty slot/queue; a reconnecting real worker
   with the persisted credential runs no command (marker still absent after 700 ms); a fresh job
   then runs exactly once (report `jobs_started == 1`); a stale old-epoch `JobAccepted` receives
   `ROUTING_REJECTED` and leaves the attempt Unknown.
4. `start_sent_attempt_recovers_unknown_after_process_kill_and_never_replays` (c) - the same, killed
   after `JobStart` was handed out but before `JobStarted` (StartCommitted/start_sent persisted).
5. `credentials_fence_pairing_and_auto_ids_survive_restart` (d) - auto pairing to `worker-1` and a
   pre-provisioned credential; reopen with the consumed pairing re-supplied plus a new one and no
   credentials in config: epoch advances; replaying the consumed pairing is rejected
   UNAUTHENTICATED; the new pairing gets `worker-2` (not a reused id); the old credential and the
   pre-provisioned one reconnect without reissue; the same credential for a different worker id and
   a random credential are rejected; scanning all database/WAL files finds no plaintext credential
   or pairing code.
6. `artifact_uploaded_before_restart_backs_job_result_after_restart` (e) - an artifact is finalized
   and persisted before the restart; the old Running attempt becomes Unknown; a new-epoch attempt on
   the persisted worker completes with a `JobResult` referencing the pre-restart artifact; one more
   reopen keeps both that Completed outcome and the artifact.
7. `incompatible_corrupt_and_foreign_schema_are_rejected_cleanly` (f) - `new` rejects a state path,
   `open` without a path is InvalidConfig; a fresh DB opens at epoch 1 then 2 with Queued survival;
   a garbage file, `user_version = 99`, a version-1 DB without tables and corrupt snapshot JSON are
   all rejected as `Persistence` with reasons.

The fixture `crash_fixture_child` is `#[ignore]`d in normal runs and is spawned by the two
process-kill tests (`--exact crash_fixture_child --ignored`), running the crash setup in a child
process so `Child::kill` terminates it abruptly at OS level. In-progress artifact uploads are
intentionally not persisted. The binary finished in ~2 s on this host.


### Reconnect test evidence (`tests/grpc_reconnect.rs`, 9 tests, Windows)

Run with an exclusive target/temp under `...\pa-worker-reconnect-r6-target` / `...-temp` on a real
durable SQLite file, fixed loopback `SocketAddr`, real tonic Brain restarts on the same address and
real harmless marker commands (`cmd.exe /D /C echo ...`, plus a long `ping` marker for the Running
fixture). Brain restarts rebind the same address with `SO_REUSEADDR`; each test holds a permit from
a 3-way concurrency gate to keep handshake/drain timing stable on small CI machines.

1. `reconnects_with_saved_credential_after_brain_restart_on_same_address` - pairing, job 1
   `Completed`, graceful Brain stop (worker loop stays up, 250 ms with no Brain, no job runs),
   restart on the same address/path with the pairing code still configured (the durable store keeps
   it consumed), worker reconnects using only the retained credential, job 2 `Completed` exactly
   once (`before`, `after`), online shutdown. Report: `connected_cycles == 2`,
   `credential_reuses == 1`, `last_credential_reused`, `shutdown_requested`, jobs 2/2, cycles[0]
   `Error` with `credential_reused == false`, cycles[1] `Shutdown` with `credential_reused == true`.
   (On this Windows host a connect to a closed loopback port stays pending for seconds; the
   reconnect dial made while the Brain is down can therefore complete once the restarted Brain
   accepts it, so `failed_connect_attempts` may be 0 here while `reconnect_attempts >= 1` and two
   cycles prove the reconnect.)
2. `retries_initial_connect_while_brain_is_down_without_busy_loop` - before any Brain exists, a
   `RejectingListener` (tiny real TCP endpoint: accepts then closes, never speaks HTTP/2) makes
   connect failures fast and externally countable. The loop dials repeatedly for ~350 ms with a
   25 -> 50 -> 100 ms policy (3..=16 dials, repeated-dial span >= 55 ms: no busy loop), then the
   real durable Brain starts on that address, the loop connects, a marker job completes exactly
   once and shutdown returns a report with `failed_connect_attempts >= 2`, `connected_cycles == 1`,
   `reconnect_attempts == failed_connect_attempts`.
3. `restart_during_running_attempt_recovers_unknown_without_redispatch` - a real long-running
   marker command is observed `Running` (marker has one `slow-start`), the Brain is stopped and
   reopened on the same address/path (epoch + 1) while the worker loop stays alive. The attempt is
   durable terminal `Unknown` (same attempt id, attempt_no, no queued entry); after auto-reconnect
   the marker still has exactly one `slow-start` after 450 ms (never re-dispatched); a fresh job
   then completes exactly once (`slow-start`, `fresh`). Report: 2 cycles, `credential_reuses == 1`,
   `jobs_started == 2`, `jobs_completed == 1`, cycle 1 `Error` with `cleanup_unconfirmed == false`.
4. `local_shutdown_during_backoff_is_prompt_and_stops_retrying` - policy backoff 10 s; the Brain
   stops while attached, then local shutdown 450 ms later. Returns in < 2 s (much less than the
   10 s sleep), `shutdown_requested`, `connection_attempts == 1`, `reconnect_attempts == 0`, cycle
   1 ends `Error`. A restarted Brain then sees no worker come online and a queued marker job stays
   `Queued`, marker file absent.
5. `local_shutdown_while_connecting_is_prompt_and_does_not_retry` - a raw TCP listener accepts and
   holds connections without speaking HTTP/2 so the connect handshake stays pending; local shutdown
   returns in < 2 s, `connected_cycles == 0`, no cycles, `connection_attempts == failed + 1` (the
   cancelled in-flight attempt), `reconnect_attempts == connection_attempts - 1`.
6. `accept_then_drop_brain_is_backed_off_and_bounded_by_max_attempts` - a Brain is started on the
   same durable file, the loop attaches, the Brain is stopped 100 ms later and restarted while the
   loop remains; policy `initial = max = 750 ms`, multiplier 1.0, `max_attempts = 3`,
   `reset_after = 30 s`. Attached-cycle failures are counted and backed off: the loop ends
   `Stopped { exhausted: true }` with `failed_connect_attempts + error-ended cycles == 3`, at least
   one `Error` cycle, total elapsed >= 1.4 s (two 750 ms sleeps) and < 10 s. No hot
   accept-then-drop loop.
7. `invalid_credential_stops_with_permanent_error_without_retry` - Brain has only the pairing code;
   worker uses a wrong pre-provisioned credential with `unlimited()` retries. Stops immediately
   (elapsed < 5 s) with `Stopped { exhausted: false }`, cause `BrainRejected UNAUTHENTICATED`,
   `connection_attempts == 1`, `reconnect_attempts == 0`, zero cycles, Brain sees no online worker.
8. `max_attempts_exhausts_unreachable_brain_with_bounded_backoff` - `RejectingListener` with
   policy initial 30 ms, max 80 ms, multiplier 2.0, `max_attempts = 3`. Exactly 3 report-level
   attempts (`failed_connect_attempts == 3`, `reconnect_attempts == 2`, zero cycles), elapsed
   >= 70 ms (30 + 60 ms sleeps) and < 5 s, cause is a transport/status error, `exhausted == true`;
   TCP dials stay in 3..=8 (hyper may redial once inside one attempt).
9. `pre_provisioned_credential_is_reused_across_restart_and_online_shutdown_drains` - durable Brain
   with `with_worker_credential` only; worker connects with that credential, Brain restarts on the
   same address/path, the same credential reconnects without reissue and runs the second marker
   job (`pre-before`, `pre-after`); online shutdown returns `credential_issued == false`,
   `credential_reuses == 1`, `last_credential_reused`, 2 cycles, jobs 2/2.

The same file covers the five new in-module unit tests in `grpc_worker.rs`: policy defaults and
deterministic backoff sequence, builder/validation errors, retry-classification table, report
aggregation, and the missing-`with_reconnect` config error.
## Tests and verification

### After adding Linux cgroup v2 isolation (this round)

Local Windows host verification used exclusive target/temp directories
`C:\Users\ModerRAS\AppData\Local\Temp\pa-cgroup-r7-target` and
`C:\Users\ModerRAS\AppData\Local\Temp\pa-cgroup-r7-temp`:

```powershell
$env:CARGO_TARGET_DIR='C:\Users\ModerRAS\AppData\Local\Temp\pa-cgroup-r7-target'
$env:TEMP='C:\Users\ModerRAS\AppData\Local\Temp\pa-cgroup-r7-temp'; $env:TMP=$env:TEMP
cargo fmt -p personal-agent-worker-v2 -- --check
cargo clippy --offline -p personal-agent-worker-v2 --all-targets -- -D warnings
cargo test --offline -p personal-agent-worker-v2 --no-fail-fast -- --test-threads=1
```

Results: `cargo fmt --check` clean; `cargo clippy ... -D warnings` clean; **156 passed, 0 failed,
1 ignored** = **105 lib unit tests** (98 retained-result/isolation/state coverage from prior
rounds + 7 new `job_result_resolution` tests for inline preservation, exact artifact bytes and
upload provenance, legal reuse across attempts, missing objects, ownership/reference mismatches and
stored-byte length/digest corruption) + 49 Windows integration tests across `grpc_e2e`,
`grpc_persistence` (1 ignored child-process crash fixture), `grpc_reconnect`, `grpc_tls`,
`handshake_flow` and `os_process_supervisor` + 2 doc-tests. The real `grpc_e2e` artifact test now
also resolves verified bytes and inline text (and distinguishes unknown/running attempts); the
SQLite persistence tests resolve artifact-backed results both before and after reopen, including a
legally reused object whose upload provenance belongs to an earlier superseded attempt. The public
API additions are `ResolvedJobResult`, `ArtifactUploadProvenance`, `JobResultResolutionError` and
`BrainGrpcHandle::resolved_job_result`; the protocol and write paths are unchanged.

The Linux-gated files (6 fallback tests explicitly using `.with_process_group_fallback()` in
`tests/os_process_supervisor_linux.rs` + 8 new real cgroup v2 tests in
`tests/os_process_supervisor_cgroup_linux.rs`) are not compiled on Windows. Because the full crate's C
dependencies need `x86_64-linux-gnu-gcc` (absent here), a temporary scratch crate with only
`worker_session` types stubbed was used to compile the real `process_supervisor/{mod,isolation,linux,linux_cgroup}.rs`
and both Linux test files for `x86_64-unknown-linux-gnu`; `cargo clippy --offline --target
x86_64-unknown-linux-gnu --all-targets -- -D warnings` passed. That is a compile/lint check only:
**real Linux cgroup v2 execution has not been observed on this host** and depends on the Ubuntu CI job
(push by Lead), whose Linux test step is preceded by a cgroup v2 preparation step that exports
`PA_WORKER_CGROUP_ROOT` only when a delegated root could actually be prepared. If the variable is
absent, cgroup tests print explicit `SKIP` diagnostics (including the reported `IsolationMode`); if it
is set, the auto-detection test requires `IsolationMode::CgroupV2` and fails loudly instead of
silently passing in fallback. The explicit process-group fallback suite always runs.

```powershell
$env:CARGO_TARGET_DIR='C:\Users\ModerRAS\AppData\Local\Temp\pa-grpc-tls-target'
$env:TEMP='C:\Users\ModerRAS\AppData\Local\Temp\pa-grpc-tls-temp'; $env:TMP=$env:TEMP
cargo fmt -p personal-agent-worker-v2 -- --check
cargo test --offline -p personal-agent-worker-v2
cargo clippy --offline -p personal-agent-worker-v2 --all-targets -- -D warnings
```

After adding the optional SQLite durable runtime: **123 test results passed on Windows** (121
unit/integration tests + 2 doc-tests), with 1 ignored child-process crash fixture. Breakdown: 82 unit
tests (including 3 new `persistence::tests` for the conservative recovery cutoff, snapshot roundtrip
and verifier hashing) + 9 `tests/grpc_e2e.rs` + **7 `tests/grpc_persistence.rs`** (+ 1 ignored
fixture) + 11 `tests/grpc_tls.rs` + 2 `tests/handshake_flow.rs` + 10 `tests/os_process_supervisor.rs`
(0 Linux-gated tests on this host) + 2 doc-tests. Run offline with
`CARGO_TARGET_DIR=C:\Users\ModerRAS\AppData\Local\Temp\pa-grpc-persist-target` and
`TEMP/TMP=C:\Users\ModerRAS\AppData\Local\Temp\pa-grpc-persist-temp`; `cargo fmt -p
personal-agent-worker-v2 -- --check`, `cargo test --offline -p personal-agent-worker-v2` and
`cargo clippy --offline -p personal-agent-worker-v2 --all-targets -- -D warnings` are clean. All 111
pre-existing unit/integration tests and 2 doc-tests still pass.

After adding optional TLS/mTLS: **111 unit/integration tests plus 2 doc-tests passed on Windows**
(113 test results in total) — 79 unit tests (the 77 below + 2 TLS validation helpers in
`src/grpc_tls.rs`) + 9 plaintext real TCP-loopback gRPC tests in `tests/grpc_e2e.rs` + 11 real
TLS/mTLS tests in `tests/grpc_tls.rs` + 2 `tests/handshake_flow.rs` cross-module flow tests + 10
real-process tests in `tests/os_process_supervisor.rs` (0 Linux-gated tests on this host) + 2 doc-tests
for the new `no_run` TLS examples. The 98 pre-existing tests all still pass. Run offline with
`CARGO_TARGET_DIR=C:\Users\ModerRAS\AppData\Local\Temp\pa-grpc-tls-target` and
`TEMP/TMP=C:\Users\ModerRAS\AppData\Local\Temp\pa-grpc-tls-temp`; `cargo fmt -p
personal-agent-worker-v2 -- --check` and `cargo clippy --offline -p personal-agent-worker-v2
--all-targets -- -D warnings` are clean. The TLS E2E binary alone finished in ~0.3 s on this host.
The TLS round changed `crates/worker-v2/**` only (plus cargo updating the `personal-agent-worker-v2`
dependency names in `Cargo.lock`); the root `Cargo.toml` was not touched.

After adding the gRPC runtime (before TLS): **98 tests passed on Windows** — 77 unit tests + 9 real TCP-loopback
gRPC tests in `tests/grpc_e2e.rs` + 2 `tests/handshake_flow.rs` cross-module flow tests + 10 real-process
tests in `tests/os_process_supervisor.rs` (0 Linux-gated tests on this host). At that stage it was run offline with
`CARGO_TARGET_DIR=C:\Users\ModerRAS\AppData\Local\Temp\pa-worker-grpc-target` and
`TEMP/TMP=C:\Users\ModerRAS\AppData\Local\Temp\pa-worker-grpc-temp`; `cargo fmt -p
personal-agent-worker-v2 -- --check` and `cargo clippy --offline -p personal-agent-worker-v2
--all-targets -- -D warnings` were clean. The gRPC E2E binary alone finished in ~1 s (serial) on this host.

Before the gRPC runtime, after adding real process supervision: **89 tests passed on Windows** — 77 unit tests (the original 67
including the 2 protobuf round-trip tests, plus 7 `process_supervisor` command-decoding/validation
tests and 3 Windows command-line quoting / environment-block helper tests) + 2 cross-module flow
tests in `tests/handshake_flow.rs` + 10 real-process Windows tests in
`tests/os_process_supervisor.rs`. All 69 pre-existing tests still pass. `cargo fmt -p
personal-agent-worker-v2 -- --check` and `cargo clippy --offline -p personal-agent-worker-v2
--all-targets -- -D warnings` are clean, built offline with rustc 1.99.1 / cargo against the local
cache and workspace `rust-version = 1.85`.

**Historical note (process-group fallback round):** at that stage Linux was unverified-run here;
only `x86_64-pc-windows-msvc` was exercised and `unix.rs` / `tests/os_process_supervisor_linux.rs` (6
tests) were source-reviewed. The current round adds the cgroup v2 backend above; local Windows
compilation of the Linux modules and tests was checked with the Linux target through the scratch
crate described in the current-round subsection, but **no real Linux run or cgroup v2 execution has
been observed on the Windows host**. Do not claim a verified Linux cgroup run until the Ubuntu CI
job reports its results.
At that stage, the Windows-only edits were confined to `crates/worker-v2/**`, the root `Cargo.toml` (two workspace
dependency lines: `libc = "0.2"`, `windows-sys = "0.61.2"`) and `Cargo.lock` (three dependency names
added to the existing `personal-agent-worker-v2` package entry; no new package/version). No commit or push.

Coverage highlights (in-module `#[cfg(test)]` tests plus the integration tests noted below):

| Area | Key tests |
| --- | --- |
| Routing | missing target rejected; per-Worker FIFO with one in-flight slot; only target Worker may accept; stale epoch/id/token/target frames leave state untouched; Start cannot be obtained before commit or twice; JobStarted before taking JobStart rejected; disconnect before start handed out requeues with new attempt and fresh token; disconnect after start handed out / while running -> Unknown, never redispatched; late result/failure/cancel after terminal rejected; unconfirmed exit never Cancelled; natural completion wins late cancel; natural completion during unconfirmed cancel wins; old Brain epoch frames cannot mutate new state. |
| Worker session | config/connection generations; wrong target/stale epoch/malformed dispatch; single active attempt/busy; JobStart identity/token monotonic; spawn failure consumes token and yields JobFailed; result payload bounds and artifact ref validation; natural completion wins late cancel; cancel failure/timeout keeps pending cleanup and emits nothing; confirmed cancel emits JobCancelled once; late frames cannot repeat/replace it; accepted-attempt cancel spawns/terminates nothing and emits no frame; disconnect confirmed -> Unknown not Cancelled; disconnect unconfirmed -> pending cleanup blocks dispatch across reconnect until confirmed; disconnect during pending cancel after reconnect produces no JobCancelled; highest epoch memory; bounded terminal history; fake supervisor behaviour. |
| Heartbeat | validation; pending tightening not applied before ACK; lost ACK retried by later HeartbeatAck with Worker staying online under old lenient threshold; switch after ACK; pending looser config never tightens; version strictly increases; superseded/stale/unknown ACK rejected; Worker adopts only newer valid config and emits ACK; repeated identical advertisement re-emits ACK without changing config; conflicting reused version rejected; Worker heartbeat cadence switches after ACK; full round trip through generated proto messages. |
| Artifact upload | ordered multi-chunk SHA-256 correctness and exact offsets; empty artifact; gap/out-of-order/duplicate/overlap/empty/oversize chunk rejected without mutation; exceeding declared total rejected; begin over total/bad digest/bad ids/duplicates/in-flight limit; chunk limit; digest mismatch and early finish clean temporary data and publish nothing; abort cleans only its upload; published artifacts and other uploads preserved; invalid limits; unknown uploads. |
| Protobuf | encode/decode round-trips for JobResult payloads and stream envelopes. |
| Cross-module flow | Brain routing + Worker session + fake supervisor driven with generated frames: dispatch -> accept -> commit -> take start -> spawn -> started -> natural result; cancel request -> confirmed JobCancelled -> Brain Cancelled with late result rejected; disconnect before start handed out requeues attempt 2/token 2 across reconnect; disconnect after start handed out -> Unknown on both sides, next FIFO job dispatched under a fresh connection. |
| Process command decoding (unit) | `argv` form with `cwd`/`env`/`clear_env`; `program`+`args` form; bare-array shorthand using `tool_name`; invalid JSON/ambiguous mixing/empty argv/missing program; unknown keys and wrong types; empty program, embedded NUL, empty or `=`-containing env names; builder. |
| Real process supervisor (Windows integration) | `cmd.exe /D /C exit 7` natural exit evidenced with code 7 and `active_processes=0`, stable repeated observation, idempotent terminate, `UnknownProcess` after release; running PowerShell `Start-Sleep 30` terminated with code 137 within 5 s, no leak, idempotent repeat, `wait_for_exit` timeout is `Ok(None)`; invalid program (CreateProcessW error), invalid arguments and missing cwd fail spawn with nothing tracked; env overlay + inherited env + working directory observed from the child; PowerShell root spawning a real PowerShell child via .NET with `UseShellExecute=false` — job accounting sees >= 2 and `TerminateJobObject` kills both root and child; root exits naturally leaving a 30 s descendant — natural exit is evidenced with the root's code only after the descendant is killed; `release` on a root-exited scope with a live descendant kills it; `WorkerSession::handle_cancel` with `OsProcessSupervisor` emits `JobCancelled { exit_confirmed: true }` only after the real job is empty, releases the handle, late cancel is `AlreadyTerminal`; dropping the supervisor kills two running scopes; zero-timeout termination returns either confirmed evidence or a retryable `ConfirmationTimeout`, never unconfirmed success. |
| Real process supervisor (Linux fallback integration, not run on the Windows host) | Gated `target_os = "linux"`: 6 tests explicitly forcing `.with_process_group_fallback()` — natural exit; SIGKILL of `sh` + background `sleep` process group; natural root exit with lingering descendant; env/cwd forwarding; invalid spawn; drop cleanup. |
| Real process supervisor (Linux cgroup v2 integration, not run on the Windows host) | Gated `target_os = "linux"`: 8 tests requiring `PA_WORKER_CGROUP_ROOT` — auto-detection reporting `linux-cgroup-v2`; `setsid` + double-forked descendants share the root's cgroup scope, are listed in `cgroup.procs`, and `cgroup.kill` confirms `populated 0` + removal; natural root exit with lingering `setsid` descendant reclaims it and returns the real exit code (7); short-lived natural exit evidence includes removal; failed spawn/bad cwd leave no scope; invalid/relative/missing roots report `ProcessGroupFallback` honestly while still supervising; startup cleanup reclaims a stale dead-owner scope and leaves a live-owner scope; dropping the supervisor kills the scope and removes its directory. |

## Explicitly not implemented (remaining gaps)

* Production auth: pairing-code expiry, revocation API, rate limiting and OS-random (CSPRNG)
  credentials. Pairing-code/credential persistence as SHA-256 verifiers and hashed-at-rest storage are
  implemented for the opt-in durable Brain (see "Durable SQLite runtime" above).
* Cgroup v2 resource controllers/limits (`cpu.max`, `memory.max`, ...), cgroup namespace/mount setup,
  and full persistent/system-level cleanup of scopes after a supervisor crash beyond best-effort
  startup cleanup of stale dead-owner `pa-w-...` scopes under a dedicated delegated root. Per-job
  cgroup v2 scopes with `cgroup.kill` + `cgroup.events populated=0` confirmation ARE implemented when a
  delegated root is usable (see the Linux cgroup v2 sections above); without one the supervisor
  reports `ProcessGroupFallback` and that fallback remains escapable by `setsid`/double-fork. Container
  PID-namespace/systemd unit deployment wiring is also absent.
* Dedicated low-privilege OS account/restricted token for jobs (design §3.6 separation of the Worker
  supervisor from job execution privileges),
  tool/command allow-lists, filesystem/workspace policy, and approval enforcement — the real supervisor
  executes the command described by `arguments_json`; the caller must apply policy before dispatching.
* Orphan cleanup after the supervisor process itself dies (startup instance lock + persisted scope
  recovery), job timeout/deadline enforcement (the supervisor only enforces the caller-supplied
  termination wait), and OS file locks (`SecureFile`).
* Durable storage beyond the single-process SQLite slice described above: no cross-process lease
  or HA, no in-progress artifact-upload checkpointing, no TLS material persistence, and no
  Brain-side automatic re-dispatch of `Unknown` or other terminal attempts. Worker reconnect is
  opt-in and dials the same `brain_url` (no jitter, DNS refresh/address discovery or Brain
  failover).
* Real artifact transport/disk storage, resumable uploads after reconnect, expiry/GC, and quota
  accounting beyond the in-memory receiver.
* Job deadline enforcement/timers and worker-side artifact upload.
* Production TLS operations: certificate rotation/reload, revocation (CRL/OCSP), secret storage/KMS,
  system root stores, configurable TLS policy and client-certificate authorization beyond mTLS.
* Any legacy V1 worker features (e.g. in-worker browser tool fields) — intentionally absent.
