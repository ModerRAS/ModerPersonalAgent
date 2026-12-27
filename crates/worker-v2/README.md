# personal-agent-worker-v2

First independently testable slice of the **V2 Worker protocol** (ADR-042/043/044/054, design §3).
This is a **new crate**; it does not modify or reuse the legacy V1 worker implementation.

 > **Status: protocol core + real OS process supervision (still not a usable Worker or Brain).**
 > Routing, worker session, heartbeat and artifact-upload state machines remain pure, deterministic,
 > in-memory and clock-injected; generated protobuf/gRPC stubs are still only a contract (no transport).
 > `process_supervisor` now spawns and supervises **real** OS processes behind the same
 > `ProcessSupervisor` trait: one Windows Job Object per attempt, or a Unix process-group fallback
 > (not cgroup v2). No network transport, database, cgroup v2 isolation, restricted job account,
 > orphan recovery after a supervisor crash, or runnable worker binary yet.

## Layout

| Path | Contents |
| --- | --- |
| `proto/worker_v2.proto` | Complete V2 wire schema (package `personal_agent.worker.v2`): registration, heartbeat/config ACK, two-phase job handshake, result/failure, cancel, chunked artifacts, error, stream envelopes and the `WorkerV2` service contract. Contains no legacy browser-tool fields. |
| `build.rs` | `tonic_build` 0.12 generation of Rust messages and **both** client and server stubs into `pb` (`tonic::include_proto!("personal_agent.worker.v2")`). The stubs are a contract for the next round; nothing connects with them yet. |
| `src/routing.rs` | Brain-side, database-free routing and two-phase start state machine (`BrainState`). |
| `src/worker_session.rs` | Worker-side session state machine (`WorkerSession`), `ProcessSupervisor` trait and `InMemorySupervisor` fake. |
| `src/process_supervisor/mod.rs` | Real `OsProcessSupervisor` (implements `ProcessSupervisor`), `ProcessCommand` + `arguments_json` command decoding, natural-exit observation (`try_wait` / `wait_for_exit`), job accounting (`scope_process_count`), release/drop cleanup policy. |
| `src/process_supervisor/windows.rs` | Windows backend: Job Object per attempt (`KILL_ON_JOB_CLOSE`, no breakaway flags), `CreateProcessW` suspended → `AssignProcessToJobObject` → `ResumeThread`, `TerminateJobObject` + job-handle wait + accounting confirmation, NUL standard handles with a one-handle inheritance list. |
| `src/process_supervisor/unix.rs` | Unix backend (**process-group fallback, not cgroup v2**): `process_group(0)`, `kill(-pgid, SIGKILL)`, `kill(-pgid, 0) == ESRCH` confirmation and root reaping. |
| `src/heartbeat.rs` | Heartbeat configuration negotiation (`HeartbeatMonitor` on the Brain, `HeartbeatAgent` on the Worker) and ACK-gated offline thresholds. |
| `src/artifact_upload.rs` | In-memory ordered, bounded, SHA-256-verified chunked artifact upload receiver (`ArtifactUploadStore`). |
| `tests/handshake_flow.rs` | Brain routing ↔ Worker session flow with the in-memory fake supervisor. |
| `tests/os_process_supervisor.rs` | Windows real-process integration tests (natural exit, terminate + confirm, job tree kill, env/cwd forwarding, invalid spawn, drop cleanup, session cancel confirmed by a real Job Object). |
| `tests/os_process_supervisor_linux.rs` | Linux-gated real-process tests for the process-group fallback. Authored but **not executed** on the Windows-only development host. |

`#![deny(unsafe_op_in_unsafe_fn)]`; edition 2021, workspace `rust-version = "1.85"`. `unsafe` is confined
to the OS FFI in `src/process_supervisor/{mod,windows,unix}.rs` (every `unsafe` block carries a `SAFETY:`
comment); the protocol state machines remain safe code. Dependencies reuse workspace crates (`prost`,
`tonic`, `tokio-stream`, `sha2`, `hex`, `thiserror`, `serde_json`) plus build-dependency
`tonic-build = 0.12`; target-specific `windows-sys 0.61.2` (Win32 Foundation/Security/FileSystem/JobObjects/Threading
features, already present in `Cargo.lock`) and `libc 0.2` (already present in `Cargo.lock`).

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
  token, `terminal_id`, inline byte cap / artifact ref, then archives `Completed`;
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
* **Unix guarantees (fallback only).** The root starts via `std::process::Command` in a new process group
  (`process_group(0)`, `pgid == root pid`), stdio on `/dev/null`. `terminate_and_confirm` sends
  `SIGKILL` to `-pgid`, reaps the root (`try_wait`/`waitpid`) and returns `Ok` only once `kill(-pgid, 0)`
  reports `ESRCH`. `exit_code` is the real code on natural exit and `None` when the root was signaled.
  `scope_process_count` only reports `1`/`0` (group non-empty/empty) on Unix. **This is not cgroup v2:**
  a descendant that calls `setsid` or double-forks out of the group escapes the scope.
* **Natural exit.** `try_wait(&handle) -> Result<Option<ExitEvidence>, SupervisorError>` (non-blocking) and
  `wait_for_exit(&handle, timeout_ms) -> Result<Option<ExitEvidence>, SupervisorError>` (`Ok(None)` on
  timeout, never evidence) report natural exit only when the whole scope is empty. If the root exits
  while descendants remain, those leftovers are terminated first. `scope_process_count(&handle)`
  returns kernel job accounting (`ActiveProcesses`) on Windows. `tracked_process_count()` /
  `is_tracked(&handle)` expose bookkeeping.
* **Idempotence / retry / release.** Once exit is confirmed, repeated `terminate_and_confirm`, `try_wait`
  and `wait_for_exit` return the stored evidence until `release(&handle)`. A `ConfirmationTimeout` or
  `ConfirmationFailed` keeps the handle tracked so the call can be retried. `release` forgets an
  already-empty scope; if processes are still alive it terminates them and waits up to
  `release_wait_ms` (`with_release_wait_ms`, default 5 s), keeping the entry tracked if unconfirmed.
  Dropping the supervisor calls `TerminateJobObject` / sends `SIGKILL` for every remaining scope, waits
  up to 2 s per scope, then closes handles. Unknown handles yield `SupervisorError::UnknownProcess`.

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

## Tests and verification

```powershell
$env:CARGO_TARGET_DIR='C:\Users\ModerRAS\AppData\Local\Temp\pa-process-target'
cargo fmt -p personal-agent-worker-v2
cargo test --offline -p personal-agent-worker-v2
cargo clippy --offline -p personal-agent-worker-v2 --all-targets -- -D warnings
```

After adding real process supervision: **89 tests passed on Windows** — 77 unit tests (the original 67
including the 2 protobuf round-trip tests, plus 7 `process_supervisor` command-decoding/validation
tests and 3 Windows command-line quoting / environment-block helper tests) + 2 cross-module flow
tests in `tests/handshake_flow.rs` + 10 real-process Windows tests in
`tests/os_process_supervisor.rs`. All 69 pre-existing tests still pass. `cargo fmt -p
personal-agent-worker-v2 -- --check` and `cargo clippy --offline -p personal-agent-worker-v2
--all-targets -- -D warnings` are clean, built offline with rustc 1.99.1 / cargo against the local
cache and workspace `rust-version = 1.85`.

**Linux is unverified-run here.** Only the `x86_64-pc-windows-msvc` Rust target is installed and WSL is
absent, so `src/process_supervisor/unix.rs` and `tests/os_process_supervisor_linux.rs` (6 tests) were
source-reviewed but could not be compiled or executed. Do not claim cgroup v2 or a verified Linux run.
The Windows-only edits are confined to `crates/worker-v2/**`, the root `Cargo.toml` (two workspace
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
| Real process supervisor (Linux integration, not run here) | Gated `target_os = "linux"`: natural exit; SIGKILL of `sh` + background `sleep` process group; natural root exit with lingering descendant; env/cwd forwarding; invalid spawn; drop cleanup. |

## Explicitly not implemented (next round)

* Real gRPC server/client wiring, TLS, pairing code / credential persistence and authentication.
  The generated `WorkerV2` service stubs are only a contract; this crate never starts a listener or
  establishes a connection.
* Linux cgroup v2 isolation (`cgroup.kill`, `cgroup.events` `populated=0`), per-job cgroup scopes and
  persistent/system-level cleanup of scopes after a supervisor crash; the Unix path here is only a
  process-group fallback that `setsid`/double-fork can escape. Container PID-namespace/systemd
  control-group deployment wiring is also absent.
* Dedicated low-privilege OS account/restricted token for jobs (design §3.6 separation of the Worker
  supervisor from job execution privileges),
  tool/command allow-lists, filesystem/workspace policy, and approval enforcement — the real supervisor
  executes the command described by `arguments_json`; the caller must apply policy before dispatching.
* Orphan cleanup after the supervisor process itself dies (startup instance lock + persisted scope
  recovery), job timeout/deadline enforcement (the supervisor only enforces the caller-supplied
  termination wait), and OS file locks (`SecureFile`).
* Durable storage: no SQLite/DB schema, no atomic `commit_start` persistence, no recovery of
  in-flight attempts after a crash, no durable queues or terminal history. The Brain caller owns
  durably persisting start intent before `take_job_start` and treating crashed `StartCommitted` as
  Unknown.
* Real artifact transport/disk storage, resumable uploads after reconnect, expiry/GC, and quota
  accounting beyond the in-memory receiver.
* Job deadline enforcement/timers, reconnect backoff, heartbeat scheduling loop, retry logic, and
  hello/config negotiation over the wire.
* Any legacy V1 worker features (e.g. in-worker browser tool fields) — intentionally absent.
