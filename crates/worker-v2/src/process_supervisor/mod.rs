//! Real OS process supervision for the V2 Worker session state machine.
//!
//! [`OsProcessSupervisor`] implements [`ProcessSupervisor`] with real child
//! processes, one kernel-enforced scope per job attempt:
//!
//! * **Windows** — a Job Object per attempt with `KILL_ON_JOB_CLOSE` (and no
//!   breakaway flags). The root is created suspended with `CreateProcessW`,
//!   assigned to the job, then resumed; termination uses `TerminateJobObject`
//!   and returns `Ok` only after the job handle is signaled and job accounting
//!   reports zero active processes. Dropping the supervisor closes every job
//!   handle, which kills the whole job.
//! * **Linux cgroup v2** — one delegated subtree per attempt under the
//!   configured root (`PA_WORKER_CGROUP_ROOT`, default: the unified `cgroup2`
//!   mount from `/proc/self/mountinfo`). A fresh, sanitized, unique scope
//!   directory is created before spawn; the child writes its own pid to the
//!   scope's `cgroup.procs` from `pre_exec` using only async-signal-safe raw
//!   syscalls (`getpid`/`open`/`write`/`close`), so it is inside the scope
//!   before any child-visible code runs and descendants inherit it even across
//!   `setsid`/double-fork. Termination writes `1` to `cgroup.kill` and exit is
//!   confirmed only after the root was reaped and `cgroup.events` reports
//!   `populated 0` with an empty `cgroup.procs`; natural root exit reclaims
//!   lingering descendants the same way before real exit-code evidence is
//!   returned. Empty scope directories are removed (bounded retry on
//!   `EBUSY`/`ENOTEMPTY`); startup cleanup best-effort reclaims stale scopes
//!   whose owning supervisor pid is gone. The supervisor needs an already
//!   delegated, writable cgroup v2 root (Linux 5.14+ for `cgroup.kill`); it does
//!   not mount cgroup2, configure controllers or create a job account.
//!   Inspect [`OsProcessSupervisor::isolation_mode`] to see what is really used.
//! * **Unix process-group fallback** — used on non-Linux Unix targets and on
//!   Linux when cgroup v2 is unavailable, unusable or explicitly disabled with
//!   [`OsProcessSupervisor::with_process_group_fallback`]. The root starts in a
//!   new process group (`process_group(0)`); termination sends `SIGKILL` to the
//!   whole group and confirms it with `kill(-pgid, 0) == ESRCH` after reaping
//!   the root. **This is not cgroup isolation**: descendants that call
//!   `setsid`/double-fork can escape a process group. On Linux it is reported
//!   as [`IsolationMode::ProcessGroupFallback`] (with a one-time warning when
//!   chosen automatically) and must never be described as cgroup isolation.
//!
//! # Command contract
//!
//! [`ProcessSpec`] carries only `tool_name` plus `arguments_json`; it has no
//! typed program/args/cwd/env fields. The supervisor therefore executes the
//! command described by `arguments_json` (the `tool_name` / allow-list policy
//! layer remains the caller's job):
//!
//! ```json
//! {
//!   "argv": ["program", "arg1", "arg2"],
//!   "cwd": "optional working directory (relative paths resolve against the supervisor's cwd)",
//!   "env": { "NAME": "value" },
//!   "clear_env": false
//! }
//! ```
//!
//! * `argv` (non-empty array of strings) or `program` (string) + optional
//!   `args` (array of strings) must be present, never both.
//! * `env` is overlaid on the supervisor's inherited environment unless
//!   `clear_env` is `true`, in which case only `env` entries are passed.
//! * A bare JSON array of strings is shorthand for “`tool_name` is the program,
//!   the array is its arguments”.
//! * Any other key, wrong type or embedded NUL is rejected as
//!   [`SupervisorError::SpawnFailed`] before any process is created.
//!
//! # Natural exit and termination
//!
//! The trait only models spawn / terminate-and-confirm / release, so natural
//! exit is exposed as inherent methods on the real supervisor:
//! [`OsProcessSupervisor::try_wait`], [`OsProcessSupervisor::wait_for_exit`] and
//! [`OsProcessSupervisor::scope_process_count`]. Natural exit evidence is only
//! produced once the *whole scope* is empty; if the root exits while descendants
//! remain, those leftovers are terminated first. A timeout from `wait_for_exit`
//! is `Ok(None)` (still running), never exit evidence. A failed or timed-out
//! `terminate_and_confirm` is an `Err` and leaves the handle tracked so the call
//! can be retried. After exit was confirmed, `terminate_and_confirm` and
//! `try_wait` are idempotent and return the stored evidence until `release`
//! forgets the handle; afterwards the handle is `UnknownProcess`.
//!
//! `release` normally just forgets a scope that is already confirmed empty. If
//! it is called while processes are still alive (for example the root exited
//! naturally and the caller never polled natural exit), it terminates the scope
//! and waits up to `release_wait_ms`; if that cannot be confirmed the entry stays
//! tracked so the supervisor's `Drop` can still kill it.
//!
//! # Limits
//!
//! Linux cgroup v2 mode is scope membership + `cgroup.kill` + `cgroup.events`
//! confirmation only: it does not set resource controllers/limits, does not
//! mount cgroup2 or elevate privileges, and relies on the caller providing a
//! pre-created delegated root (for example a systemd `Delegate=yes` subtree or
//! a CI-owned directory under `/sys/fs/cgroup`). The delegated root must allow
//! the worker process to migrate children into it (cgroup v2 delegation
//! containment: write access to the destination `cgroup.procs` and to the
//! `cgroup.procs` of the common ancestor with the worker's current cgroup).
//! If any of that is missing the supervisor reports
//! [`IsolationMode::ProcessGroupFallback`] and that fallback is not cgroup
//! isolation. Startup stale-scope cleanup only applies to dedicated roots
//! whose `pa-w-*` directories were created by this crate. There is no dedicated
//! low-privilege job account/token and no gRPC/worker binary wiring here.
//! Windows Job Objects require Windows 8 / Server 2012 or later for nested jobs.

#![allow(unsafe_code)]

use std::collections::HashMap;
#[cfg(target_os = "linux")]
use std::path::Path;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::worker_session::{
    ExitEvidence, ProcessHandle, ProcessSpec, ProcessSupervisor, SupervisorError,
};

mod isolation;
#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
mod linux_cgroup;
#[cfg(all(unix, not(target_os = "linux")))]
mod unix;
#[cfg(windows)]
mod windows;

pub use isolation::IsolationMode;

#[cfg(target_os = "linux")]
use linux::PlatformProcess;
#[cfg(all(unix, not(target_os = "linux")))]
use unix::PlatformProcess;
#[cfg(windows)]
use windows::PlatformProcess;

#[cfg(not(any(windows, unix)))]
compile_error!("OsProcessSupervisor supports only Windows and Unix targets");

/// Environment variable naming the pre-created delegated cgroup v2 directory
/// used by Linux supervisors (`OsProcessSupervisor::new`). When unset or empty
/// the first `cgroup2` mount in `/proc/self/mountinfo` is probed instead. An
/// unusable/unwritable root is reported honestly as
/// [`IsolationMode::ProcessGroupFallback`] with a one-time warning; it never
/// claims cgroup isolation.
pub const CGROUP_ROOT_ENV_VAR: &str = "PA_WORKER_CGROUP_ROOT";
/// Exit code passed to `TerminateJobObject` on Windows for processes killed by
/// [`OsProcessSupervisor::terminate_and_confirm`].
pub const TERMINATED_EXIT_CODE: u32 = 137;
/// Default wait used by [`ProcessSupervisor::release`] when it has to clean up
/// a scope that was not confirmed empty yet.
pub const DEFAULT_RELEASE_WAIT_MS: u64 = 5_000;
/// Bounded wait performed by `Drop` for each remaining scope after requesting
/// termination. Closing the last job/process handles still triggers the kill on
/// Windows even if this wait expires.
pub const DEFAULT_DROP_WAIT_MS: u64 = 2_000;

/// A concrete command executed by [`OsProcessSupervisor`].
///
/// Built either directly (with the builder methods) or decoded from a
/// [`ProcessSpec`]'s `arguments_json` (see the module docs). On Unix
/// `program` is resolved through `PATH`; on Windows the quoted `program` is the
/// first token of the command line, so `CreateProcessW` resolves it through the
/// standard executable search order (application directory, parent cwd, System32,
/// Windows directory, `PATH`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessCommand {
    /// Executable name or path. Must be non-empty and contain no NUL.
    pub program: String,
    /// Arguments passed verbatim (no shell interpretation).
    pub args: Vec<String>,
    /// Working directory; `None` inherits the supervisor's current directory.
    pub working_dir: Option<PathBuf>,
    /// Environment overrides applied in order on top of the inherited
    /// environment (or the only entries when `clear_env` is set).
    pub env: Vec<(String, String)>,
    /// Start from an empty environment instead of inheriting the parent's.
    pub clear_env: bool,
}

impl ProcessCommand {
    /// Start describing a command for `program` with no arguments.
    pub fn new(program: impl Into<String>) -> Self {
        Self {
            program: program.into(),
            args: Vec::new(),
            working_dir: None,
            env: Vec::new(),
            clear_env: false,
        }
    }

    /// Append one argument.
    pub fn arg(mut self, arg: impl Into<String>) -> Self {
        self.args.push(arg.into());
        self
    }

    /// Append several arguments.
    pub fn args<I, S>(mut self, args: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.args.extend(args.into_iter().map(Into::into));
        self
    }

    /// Set the working directory (relative paths resolve against the
    /// supervisor's current directory at spawn time).
    pub fn working_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.working_dir = Some(dir.into());
        self
    }

    /// Add an environment variable override.
    pub fn env(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.env.push((key.into(), value.into()));
        self
    }

    /// Do not inherit the supervisor's environment; pass only `env` entries.
    pub fn env_clear(mut self) -> Self {
        self.clear_env = true;
        self
    }

    /// Decode the command contract from a `ProcessSpec`'s `arguments_json`.
    ///
    /// `array_shorthand_program` is used as the program only when
    /// `arguments_json` is a bare JSON array of argument strings (normally the
    /// spec's `tool_name`).
    pub fn from_arguments_json(
        arguments_json: &str,
        array_shorthand_program: &str,
    ) -> Result<Self, SupervisorError> {
        let value: Value = serde_json::from_str(arguments_json).map_err(|error| {
            SupervisorError::SpawnFailed(format!("arguments_json is not valid JSON: {error}"))
        })?;
        let command = match value {
            Value::Object(map) => {
                for key in map.keys() {
                    if !matches!(
                        key.as_str(),
                        "argv" | "program" | "args" | "cwd" | "env" | "clear_env"
                    ) {
                        return Err(SupervisorError::SpawnFailed(format!(
                            "unsupported command argument key {key:?}; expected argv, program, args, cwd, env or clear_env"
                        )));
                    }
                }
                let mut command = match (map.get("argv"), map.get("program")) {
                    (Some(_), Some(_)) => {
                        return Err(SupervisorError::SpawnFailed(
                            "arguments_json must use either argv or program+args, not both".into(),
                        ));
                    }
                    (Some(argv), None) => {
                        if map.contains_key("args") {
                            return Err(SupervisorError::SpawnFailed(
                                "args cannot be combined with argv; put argv[0] and every argument into argv".into(),
                            ));
                        }
                        let argv = string_array(argv, "argv")?;
                        let Some((program, rest)) = argv.split_first() else {
                            return Err(SupervisorError::SpawnFailed(
                                "argv must contain at least the program as argv[0]".into(),
                            ));
                        };
                        let mut command = ProcessCommand::new(program.clone());
                        command.args = rest.to_vec();
                        command
                    }
                    (None, Some(program)) => {
                        let program = program.as_str().ok_or_else(|| {
                            SupervisorError::SpawnFailed("program must be a string".into())
                        })?;
                        let mut command = ProcessCommand::new(program);
                        if let Some(args) = map.get("args") {
                            command.args = string_array(args, "args")?;
                        }
                        command
                    }
                    (None, None) => {
                        return Err(SupervisorError::SpawnFailed(
                            "arguments_json object must contain argv or program".into(),
                        ));
                    }
                };
                if let Some(cwd) = map.get("cwd") {
                    let cwd = cwd.as_str().ok_or_else(|| {
                        SupervisorError::SpawnFailed("cwd must be a string".into())
                    })?;
                    command.working_dir = Some(PathBuf::from(cwd));
                }
                if let Some(env) = map.get("env") {
                    let env = env.as_object().ok_or_else(|| {
                        SupervisorError::SpawnFailed(
                            "env must be an object mapping names to string values".into(),
                        )
                    })?;
                    for (key, value) in env {
                        let value = value.as_str().ok_or_else(|| {
                            SupervisorError::SpawnFailed(format!(
                                "env value for {key:?} must be a string"
                            ))
                        })?;
                        command.env.push((key.clone(), value.to_string()));
                    }
                }
                if let Some(clear) = map.get("clear_env") {
                    command.clear_env = clear.as_bool().ok_or_else(|| {
                        SupervisorError::SpawnFailed("clear_env must be a boolean".into())
                    })?;
                }
                command
            }
            Value::Array(_) => {
                let mut command = ProcessCommand::new(array_shorthand_program);
                command.args = string_array(&value, "arguments_json array")?;
                command
            }
            _ => {
                return Err(SupervisorError::SpawnFailed(
                    "arguments_json must be a JSON object or an array of string arguments".into(),
                ));
            }
        };
        command.validate()?;
        Ok(command)
    }

    /// Validate values that cannot be represented safely in the OS command
    /// line / environment block. Called by `spawn` before creating anything.
    pub fn validate(&self) -> Result<(), SupervisorError> {
        if self.program.is_empty() {
            return Err(SupervisorError::SpawnFailed(
                "program must not be empty".into(),
            ));
        }
        if self.program.contains('\0') || self.args.iter().any(|arg| arg.contains('\0')) {
            return Err(SupervisorError::SpawnFailed(
                "program and arguments must not contain NUL".into(),
            ));
        }
        if let Some(dir) = &self.working_dir {
            if dir.as_os_str().is_empty() {
                return Err(SupervisorError::SpawnFailed("cwd must not be empty".into()));
            }
            if dir.as_os_str().to_string_lossy().contains('\0') {
                return Err(SupervisorError::SpawnFailed(
                    "cwd must not contain NUL".into(),
                ));
            }
        }
        for (key, value) in &self.env {
            if key.is_empty() || key.contains('=') {
                return Err(SupervisorError::SpawnFailed(format!(
                    "invalid environment variable name {key:?}: must be non-empty and contain no '='"
                )));
            }
            if key.contains('\0') || value.contains('\0') {
                return Err(SupervisorError::SpawnFailed(format!(
                    "environment entry {key:?} must not contain NUL"
                )));
            }
        }
        Ok(())
    }
}

fn string_array(value: &Value, what: &str) -> Result<Vec<String>, SupervisorError> {
    let items = value.as_array().ok_or_else(|| {
        SupervisorError::SpawnFailed(format!("{what} must be an array of strings"))
    })?;
    items
        .iter()
        .map(|item| {
            item.as_str().map(str::to_owned).ok_or_else(|| {
                SupervisorError::SpawnFailed(format!("{what} must contain only strings"))
            })
        })
        .collect()
}

fn unknown_process(handle: &ProcessHandle) -> SupervisorError {
    SupervisorError::UnknownProcess {
        job_id: handle.job_id.clone(),
        attempt_id: handle.attempt_id.clone(),
    }
}

/// Real OS process supervisor. See the module documentation for the command
/// contract, platform guarantees, natural-exit methods and limits.
#[derive(Debug)]
pub struct OsProcessSupervisor {
    processes: HashMap<ProcessHandle, PlatformProcess>,
    release_wait_ms: u64,
    #[cfg(target_os = "linux")]
    linux: linux_cgroup::LinuxIsolation,
}

impl Default for OsProcessSupervisor {
    fn default() -> Self {
        Self::new()
    }
}

impl OsProcessSupervisor {
    /// Create an empty supervisor that owns no processes yet.
    ///
    /// On Linux the isolation mode is resolved immediately:
    /// [`CGROUP_ROOT_ENV_VAR`] (`PA_WORKER_CGROUP_ROOT`) names a pre-created
    /// delegated cgroup v2 directory; when it is unset/empty the unified
    /// `cgroup2` mount from `/proc/self/mountinfo` is probed. A usable root
    /// selects [`IsolationMode::CgroupV2`] and performs a best-effort startup
    /// cleanup of stale worker scopes owned by dead supervisor pids. Otherwise
    /// the supervisor uses [`IsolationMode::ProcessGroupFallback`] and emits a
    /// one-time warning to stderr; use [`Self::isolation_mode`] to inspect the
    /// real mode. Windows always uses a Job Object; other Unix targets always
    /// use the process-group fallback.
    pub fn new() -> Self {
        Self {
            processes: HashMap::new(),
            release_wait_ms: DEFAULT_RELEASE_WAIT_MS,
            #[cfg(target_os = "linux")]
            linux: linux_cgroup::LinuxIsolation::detect(),
        }
    }

    /// Override how long `release` waits when it has to terminate a scope
    /// that was not confirmed empty yet (default [`DEFAULT_RELEASE_WAIT_MS`]).
    pub fn with_release_wait_ms(mut self, release_wait_ms: u64) -> Self {
        self.release_wait_ms = release_wait_ms;
        self
    }

    /// The OS isolation mechanism this supervisor actually uses: a Windows Job
    /// Object, a Linux cgroup v2 per-attempt subtree (with `setsid`/double-fork
    /// containment), or the documented Unix process-group fallback (not cgroup
    /// isolation). Check this before claiming cgroup isolation in status or logs.
    pub fn isolation_mode(&self) -> IsolationMode {
        #[cfg(target_os = "linux")]
        {
            self.linux.mode()
        }
        #[cfg(windows)]
        {
            IsolationMode::WindowsJobObject
        }
        #[cfg(all(unix, not(target_os = "linux")))]
        {
            IsolationMode::ProcessGroupFallback
        }
    }

    /// Linux only: use `root` as the delegated cgroup v2 directory for this
    /// supervisor, overriding [`CGROUP_ROOT_ENV_VAR`] and auto-detection.
    ///
    /// `root` must already exist and be writable/delegated to this process; the
    /// supervisor never creates cgroup2 mounts or elevates privileges. Usability
    /// is probed immediately (cgroup v2 marker, creatable child cgroup with
    /// `cgroup.procs`/`cgroup.events`/`cgroup.kill`, and delegation permission
    /// for this process to migrate children into it). If the probe fails the
    /// supervisor degrades to [`IsolationMode::ProcessGroupFallback`] with a
    /// one-time warning, never to fake cgroup isolation.
    #[cfg(target_os = "linux")]
    pub fn with_cgroup_root(mut self, root: impl Into<PathBuf>) -> Self {
        self.linux = linux_cgroup::LinuxIsolation::from_root(
            root.into(),
            "OsProcessSupervisor::with_cgroup_root",
        );
        self
    }

    /// Linux only: explicitly disable cgroup v2 for this supervisor and use
    /// the documented process-group fallback. No warning is emitted because the
    /// fallback was requested; [`Self::isolation_mode`] still reports
    /// [`IsolationMode::ProcessGroupFallback`] honestly.
    #[cfg(target_os = "linux")]
    pub fn with_process_group_fallback(mut self) -> Self {
        self.linux = linux_cgroup::LinuxIsolation::forced_fallback();
        self
    }

    /// Linux only: canonical delegated cgroup v2 root in use, or `None` when
    /// this supervisor runs in process-group fallback mode.
    #[cfg(target_os = "linux")]
    pub fn cgroup_root(&self) -> Option<&Path> {
        self.linux.root()
    }

    /// Number of handles currently tracked (spawned and not yet released).
    pub fn tracked_process_count(&self) -> usize {
        self.processes.len()
    }

    /// Whether `handle` is still tracked (spawned, not yet released),
    /// regardless of whether its scope has already exited.
    pub fn is_tracked(&self, handle: &ProcessHandle) -> bool {
        self.processes.contains_key(handle)
    }

    /// Kernel accounting for the scope behind `handle`: the number of live
    /// processes in the Windows Job Object; on Linux cgroup v2 the number of
    /// pids listed in the scope's `cgroup.procs` (at least `1` while
    /// `cgroup.events` reports populated); or on the process-group fallback
    /// `0`/`1` from the group probe (Unix cannot count group members without
    /// cgroups). Returns [`SupervisorError::UnknownProcess`] for an untracked
    /// handle and an error when the backing scope state is unreadable.
    pub fn scope_process_count(&self, handle: &ProcessHandle) -> Result<u32, SupervisorError> {
        let process = self
            .processes
            .get(handle)
            .ok_or_else(|| unknown_process(handle))?;
        process.active_process_count()
    }

    /// Non-blocking natural-exit observation.
    ///
    /// Returns `Ok(Some(evidence))` only when the root process and every
    /// process in its scope are gone; `Ok(None)` means the scope is still alive
    /// (or the root exited and lingering descendants are being terminated).
    /// `Err` means the state could not be determined; it is never exit evidence.
    pub fn try_wait(
        &mut self,
        handle: &ProcessHandle,
    ) -> Result<Option<ExitEvidence>, SupervisorError> {
        let process = self
            .processes
            .get_mut(handle)
            .ok_or_else(|| unknown_process(handle))?;
        process.try_wait()
    }

    /// Wait up to `timeout_ms` for natural exit of the whole scope.
    ///
    /// `Ok(None)` means the timeout elapsed while the scope was still alive; it
    /// is not exit evidence. Otherwise behaves like [`Self::try_wait`].
    pub fn wait_for_exit(
        &mut self,
        handle: &ProcessHandle,
        timeout_ms: u64,
    ) -> Result<Option<ExitEvidence>, SupervisorError> {
        let start = Instant::now();
        let limit = Duration::from_millis(timeout_ms);
        loop {
            if let Some(evidence) = self.try_wait(handle)? {
                return Ok(Some(evidence));
            }
            let elapsed = start.elapsed();
            if elapsed >= limit {
                return Ok(None);
            }
            let remaining = limit - elapsed;
            std::thread::sleep(remaining.min(Duration::from_millis(10)));
        }
    }
}

impl ProcessSupervisor for OsProcessSupervisor {
    fn spawn(&mut self, spec: ProcessSpec) -> Result<ProcessHandle, SupervisorError> {
        let command = ProcessCommand::from_arguments_json(&spec.arguments_json, &spec.tool_name)?;
        #[cfg(target_os = "linux")]
        let process =
            PlatformProcess::spawn(&command, &self.linux, &spec.job_id, &spec.attempt_id)?;
        #[cfg(not(target_os = "linux"))]
        let process = PlatformProcess::spawn(&command)?;
        let handle = ProcessHandle {
            pid: process.pid(),
            start_token: spec.start_token,
            job_id: spec.job_id,
            attempt_id: spec.attempt_id,
        };
        if self.processes.contains_key(&handle) {
            // Dropping the fresh scope kills it (and confirms with a bounded wait).
            drop(process);
            return Err(SupervisorError::SpawnFailed(format!(
                "a live scope with the same job/attempt/start token is already tracked (job {:?}, attempt {:?}, token {})",
                handle.job_id, handle.attempt_id, handle.start_token
            )));
        }
        self.processes.insert(handle.clone(), process);
        Ok(handle)
    }

    fn terminate_and_confirm(
        &mut self,
        handle: &ProcessHandle,
        timeout_ms: u64,
    ) -> Result<ExitEvidence, SupervisorError> {
        let process = self
            .processes
            .get_mut(handle)
            .ok_or_else(|| unknown_process(handle))?;
        process.terminate_and_confirm(timeout_ms)
    }

    fn release(&mut self, handle: &ProcessHandle) {
        let Some(mut process) = self.processes.remove(handle) else {
            return;
        };
        if process.is_confirmed_empty() {
            return;
        }
        // The scope was not confirmed empty (e.g. the root exited naturally but
        // its descendants are still running, or the caller gave up). Never leak
        // it: request termination and only forget the handle once confirmed;
        // otherwise keep it tracked so Drop can still close the job.
        if process.terminate_and_confirm(self.release_wait_ms).is_err() {
            self.processes.insert(handle.clone(), process);
        }
    }
}

impl Drop for OsProcessSupervisor {
    fn drop(&mut self) {
        // Request termination for every scope first so they die concurrently,
        // then let each PlatformProcess::drop do its bounded wait and close its
        // handles (closing the last Windows job handle also triggers the kill).
        for process in self.processes.values_mut() {
            process.request_terminate();
        }
    }
}

#[cfg(test)]
mod tests;
