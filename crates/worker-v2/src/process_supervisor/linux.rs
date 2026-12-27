//! Linux implementation of the platform process behind
//! [`super::OsProcessSupervisor`].
//!
//! Two modes are supported and reported honestly via
//! [`super::OsProcessSupervisor::isolation_mode`]:
//!
//! * **cgroup v2** ([`Scope::Cgroup`]): the per-attempt subtree is created
//!   before spawn; the child self-migrates into its `cgroup.procs` in
//!   `pre_exec` before any child-visible code runs. Termination and natural
//!   exit with lingering descendants use `cgroup.kill` and are confirmed only
//!   when the root was reaped and `cgroup.events` reports `populated 0` with an
//!   empty `cgroup.procs`. Descendants cannot escape by `setsid` or double-fork.
//! * **process-group fallback** ([`Scope::ProcessGroup`]): the documented
//!   fallback, used only when cgroup v2 is unavailable/disabled. The root runs
//!   in a new process group (`process_group(0)`, `pgid == root pid`),
//!   termination sends `SIGKILL` to the group and confirms with
//!   `kill(-pgid, 0) == ESRCH` after reaping the root. **Not cgroup isolation:**
//!   a descendant that calls `setsid` or double-forks escapes.
//!
//! stdin/stdout/stderr are `/dev/null` (`Stdio::null()`), so children never hold
//! pipes of the test harness or supervisor open.

#![allow(unsafe_code)]

use std::io;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use super::linux_cgroup::{CgroupScope, CgroupState, LinuxIsolation};
use super::{ProcessCommand, DEFAULT_DROP_WAIT_MS};
use crate::worker_session::{ExitEvidence, SupervisorError};

/// Bounded retry budget for removing an empty scope directory on
/// `EBUSY`/`ENOTEMPTY`. A failure only marks cleanup as pending in the
/// evidence detail; it never hides a real root exit code.
const SCOPE_REMOVE_RETRY_MS: u64 = 1_000;

#[derive(Debug)]
enum Scope {
    ProcessGroup,
    Cgroup(CgroupScope),
}

#[derive(Debug)]
pub(crate) struct PlatformProcess {
    pid: u32,
    /// Process group id; equals `pid` because the child calls `setpgid(0, 0)`
    /// (via `process_group(0)`) before `exec`. Also set in cgroup mode.
    pgid: i32,
    child: Child,
    root_status: Option<ExitStatus>,
    confirmed_exit: Option<ExitEvidence>,
    scope: Scope,
}

fn resolve_working_dir(dir: Option<&Path>) -> Result<Option<PathBuf>, SupervisorError> {
    let Some(dir) = dir else {
        return Ok(None);
    };
    let absolute: PathBuf = if dir.is_absolute() {
        dir.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|error| {
                SupervisorError::SpawnFailed(format!(
                    "cannot resolve relative cwd {dir:?} against the current directory: {error}"
                ))
            })?
            .join(dir)
    };
    if !absolute.is_dir() {
        return Err(SupervisorError::SpawnFailed(format!(
            "working directory {absolute:?} does not exist or is not a directory"
        )));
    }
    Ok(Some(absolute))
}

/// Confirm the root pid is really in its new scope. The `pre_exec` write
/// happened before `exec` (otherwise `Command::spawn` would already have
/// failed), so a missing running root is treated as a containment failure and
/// the caller kills and cleans up the whole scope. A root that already exited
/// (zombie, absent from `cgroup.procs` by kernel design) is verified as
/// placed by construction and its reaped status is returned.
///
/// During exit the kernel removes a task from `cgroup.procs` before it becomes
/// a waitable zombie, so a single `contains_pid == false` followed by
/// `try_wait == None` is not proof that the root escaped. A very short-lived
/// command can hit that window (observed on Ubuntu CI). Recheck for a short,
/// bounded grace period: either the root appears in its scope, or `waitpid`
/// returns its real status. Only a root that stays absent and still
/// non-waitable for the whole grace period is reported as a containment
/// failure.
fn verify_root_placement(
    cgroup: &CgroupScope,
    child: &mut Child,
    pid: u32,
) -> Result<Option<ExitStatus>, String> {
    let deadline = Instant::now() + Duration::from_millis(250);
    loop {
        match cgroup.contains_pid(pid) {
            Ok(true) => return Ok(None),
            Ok(false) => match child.try_wait() {
                Ok(Some(status)) => return Ok(Some(status)),
                Ok(None) if Instant::now() < deadline => {}
                Ok(None) => {
                    return Err(format!(
                        "Linux cgroup v2 scope {} does not list running root pid {pid} after spawn or make it waitable within the exit grace period",
                        cgroup.dir().display()
                    ))
                }
                Err(error) => {
                    return Err(format!(
                        "Linux cgroup v2 scope {} does not list root pid {pid} and waitpid failed: {error}",
                        cgroup.dir().display()
                    ))
                }
            },
            Err(error) => {
                return Err(format!(
                    "could not verify root pid {pid} in Linux cgroup v2 scope {}: {error}",
                    cgroup.dir().display()
                ))
            }
        }
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn abort_scope(scope: &mut Scope) {
    if let Scope::Cgroup(cgroup) = scope {
        cgroup.abort_cleanup();
    }
}

impl PlatformProcess {
    pub(crate) fn spawn(
        command: &ProcessCommand,
        isolation: &LinuxIsolation,
        job_id: &str,
        attempt_id: &str,
    ) -> Result<Self, SupervisorError> {
        let program = &command.program;
        if program.contains('\0') || command.args.iter().any(|arg| arg.contains('\0')) {
            return Err(SupervisorError::SpawnFailed(
                "program and arguments must not contain NUL".into(),
            ));
        }
        let cwd = resolve_working_dir(command.working_dir.as_deref())?;
        // Scope creation is the last fallible preparation before spawn: every
        // earlier validation error leaves no cgroup directory behind.
        let mut scope = match isolation.create_scope(job_id, attempt_id)? {
            Some(scope) => Scope::Cgroup(scope),
            None => Scope::ProcessGroup,
        };
        let mut cmd = Command::new(program);
        cmd.args(&command.args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            // setpgid(0, 0) before exec. In cgroup mode the kernel scope is
            // authoritative; the process group is kept for diagnostics and the
            // direct-child kill used if placement verification fails.
            .process_group(0);
        if let Scope::Cgroup(cgroup) = &scope {
            if let Err(error) = cgroup.configure_self_migration(&mut cmd) {
                abort_scope(&mut scope);
                return Err(error);
            }
        }
        if let Some(dir) = &cwd {
            cmd.current_dir(dir);
        }
        if command.clear_env {
            cmd.env_clear();
        }
        for (key, value) in &command.env {
            cmd.env(key, value);
        }
        let mut child = match cmd.spawn() {
            Ok(child) => child,
            Err(error) => {
                // A `pre_exec` failure (including a failed cgroup.procs write)
                // makes `spawn` return Err after the child exited without exec.
                // Kill + bounded confirm + guarded rmdir leave no escaped child
                // and no scope directory behind.
                abort_scope(&mut scope);
                return Err(SupervisorError::SpawnFailed(format!(
                    "spawn {program:?} failed: {error}"
                )));
            }
        };
        let pid = child.id();
        let Ok(pgid) = i32::try_from(pid) else {
            // Never leak a child whose pid cannot be represented as a pgid.
            let _ = child.kill();
            let _ = child.wait();
            abort_scope(&mut scope);
            return Err(SupervisorError::SpawnFailed(format!(
                "child pid {pid} does not fit into a process-group id"
            )));
        };
        let mut root_status = None;
        if let Scope::Cgroup(cgroup) = &scope {
            match verify_root_placement(cgroup, &mut child, pid) {
                Ok(status) => root_status = status,
                Err(reason) => {
                    // Fail closed: kill everything in the scope and the direct
                    // root, reap, then remove the scope only once empty.
                    let _ = cgroup.kill_all();
                    let _ = child.kill();
                    let _ = child.wait();
                    abort_scope(&mut scope);
                    return Err(SupervisorError::SpawnFailed(reason));
                }
            }
        }
        Ok(Self {
            pid,
            pgid,
            child,
            root_status,
            confirmed_exit: None,
            scope,
        })
    }

    pub(crate) fn pid(&self) -> u32 {
        self.pid
    }

    pub(crate) fn is_confirmed_empty(&self) -> bool {
        self.confirmed_exit
            .as_ref()
            .is_some_and(|evidence| evidence.confirmed)
    }

    fn cgroup(&self) -> Option<&CgroupScope> {
        match &self.scope {
            Scope::ProcessGroup => None,
            Scope::Cgroup(cgroup) => Some(cgroup),
        }
    }

    fn cgroup_state(&self) -> Result<CgroupState, SupervisorError> {
        let cgroup = self.cgroup().ok_or_else(|| {
            SupervisorError::ConfirmationFailed(
                "internal error: cgroup state requested in process-group mode".into(),
            )
        })?;
        cgroup.state()
    }

    fn cgroup_kill(&self) -> Result<(), SupervisorError> {
        match self.cgroup() {
            Some(cgroup) => cgroup.kill_all(),
            None => Ok(()),
        }
    }

    /// Reap the root if it has exited. `Child::try_wait` uses `waitpid(WNOHANG)`
    /// and stores the exit status; repeated calls return the stored status.
    fn refresh_root(&mut self) -> Result<Option<ExitStatus>, SupervisorError> {
        if let Some(status) = self.root_status {
            return Ok(Some(status));
        }
        match self.child.try_wait() {
            Ok(Some(status)) => {
                self.root_status = Some(status);
                Ok(Some(status))
            }
            Ok(None) => Ok(None),
            Err(error) => Err(SupervisorError::ConfirmationFailed(format!(
                "waitpid for root pid {} failed: {error}",
                self.pid
            ))),
        }
    }

    /// `kill(-pgid, 0)` checks whether any process remains in our group without
    /// delivering a signal. Used only by the process-group fallback.
    fn group_exists(&self) -> Result<bool, SupervisorError> {
        // SAFETY: `kill` with signal 0 only performs existence and permission
        // checks; no signal is delivered and no memory is touched. The target is
        // the negative process-group id of the group created for our own child
        // (`process_group(0)`), never an unrelated pid.
        let rc = unsafe { libc::kill(-self.pgid, 0) };
        if rc == 0 {
            return Ok(true);
        }
        let error = io::Error::last_os_error();
        match error.raw_os_error() {
            Some(libc::ESRCH) => Ok(false),
            Some(libc::EPERM) => Ok(true),
            _ => Err(SupervisorError::ConfirmationFailed(format!(
                "probe of process group {} (root pid {}) failed: {error}",
                self.pgid, self.pid
            ))),
        }
    }

    /// Send `SIGKILL` to every process in our own child's process group.
    fn signal_group_kill(&self) -> Result<(), SupervisorError> {
        // SAFETY: as in `group_exists`: the target is the negative pgid of the
        // process group created for this scope's direct child, so only owned
        // descendants that stayed in the group receive SIGKILL. No memory is
        // accessed. An ESRCH result means the group is already gone.
        let rc = unsafe { libc::kill(-self.pgid, libc::SIGKILL) };
        if rc == 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::ESRCH) {
            Ok(())
        } else {
            Err(SupervisorError::ConfirmationFailed(format!(
                "kill(-{}, SIGKILL) for root pid {} failed: {error}",
                self.pgid, self.pid
            )))
        }
    }

    /// Build [`ExitEvidence`] from the reaped root status plus a final scope
    /// observation. Only called once the scope is known to be empty. In cgroup
    /// mode removal of the now-empty directory is retried here (bounded); a
    /// pending removal is reported in `detail` and does not change the real
    /// root exit code.
    fn exit_evidence(&mut self, prefix: &str) -> Result<ExitEvidence, SupervisorError> {
        let Some(status) = self.root_status else {
            return Err(SupervisorError::ConfirmationFailed(format!(
                "root pid {} has not been reaped yet; exit is NOT confirmed",
                self.pid
            )));
        };
        let signal_note = match status.signal() {
            Some(signal) => format!("; root terminated by signal {signal}"),
            None => String::new(),
        };
        let scope_note = match &mut self.scope {
            Scope::ProcessGroup => format!(
                "; Unix process group {} (pgid == root pid {}) confirmed empty via kill(-pgid, 0) == ESRCH{signal_note}",
                self.pgid, self.pid
            ),
            Scope::Cgroup(cgroup) => {
                let removed = cgroup.remove_when_empty(Duration::from_millis(SCOPE_REMOVE_RETRY_MS));
                let cleanup = if removed {
                    "scope directory removed"
                } else {
                    "scope directory removal pending"
                };
                format!(
                    "; Linux cgroup v2 scope {} confirmed empty via cgroup.events populated 0 and empty cgroup.procs ({cleanup}){signal_note}",
                    cgroup.dir().display()
                )
            }
        };
        Ok(ExitEvidence {
            confirmed: true,
            pid: self.pid,
            exit_code: status.code(),
            detail: format!("{prefix}{scope_note}"),
        })
    }

    /// Kernel accounting for the tracked scope: `0`/`1` group existence for the
    /// process-group fallback; for cgroup v2 the number of pids currently in
    /// `cgroup.procs` (floored to `1` while `cgroup.events` says populated and
    /// the list is empty only because the kernel excludes zombies).
    pub(crate) fn active_process_count(&self) -> Result<u32, SupervisorError> {
        if self.is_confirmed_empty() {
            return Ok(0);
        }
        match &self.scope {
            Scope::ProcessGroup => Ok(u32::from(self.group_exists()?)),
            Scope::Cgroup(_) => {
                let state = self.cgroup_state()?;
                let processes = u32::try_from(state.processes).unwrap_or(u32::MAX);
                Ok(if state.populated {
                    processes.max(1)
                } else {
                    processes
                })
            }
        }
    }

    pub(crate) fn try_wait(&mut self) -> Result<Option<ExitEvidence>, SupervisorError> {
        if let Some(evidence) = &self.confirmed_exit {
            return Ok(Some(evidence.clone()));
        }
        if self.refresh_root()?.is_none() {
            return Ok(None);
        }
        match self.scope {
            Scope::ProcessGroup => self.try_wait_process_group(),
            Scope::Cgroup(_) => self.try_wait_cgroup(),
        }
    }

    fn try_wait_process_group(&mut self) -> Result<Option<ExitEvidence>, SupervisorError> {
        // The root has exited. Remaining members of its process group are still
        // part of the scope, so terminate them and report natural exit only once
        // the whole group is gone.
        if self.group_exists()? {
            self.signal_group_kill()?;
            if self.group_exists()? {
                return Ok(None);
            }
        }
        let evidence =
            self.exit_evidence("natural exit observed: root reaped and process group empty")?;
        self.confirmed_exit = Some(evidence.clone());
        Ok(Some(evidence))
    }

    fn try_wait_cgroup(&mut self) -> Result<Option<ExitEvidence>, SupervisorError> {
        // The root has exited. If descendants remain in the cgroup scope they
        // are killed with cgroup.kill; natural exit evidence is returned only
        // after populated 0 + empty cgroup.procs is observed.
        if !self.cgroup_state()?.is_empty() {
            self.cgroup_kill()?;
            if !self.cgroup_state()?.is_empty() {
                return Ok(None);
            }
        }
        let evidence =
            self.exit_evidence("natural exit observed: root reaped and cgroup scope empty")?;
        self.confirmed_exit = Some(evidence.clone());
        Ok(Some(evidence))
    }

    pub(crate) fn terminate_and_confirm(
        &mut self,
        timeout_ms: u64,
    ) -> Result<ExitEvidence, SupervisorError> {
        if let Some(evidence) = &self.confirmed_exit {
            return Ok(evidence.clone());
        }
        match self.scope {
            Scope::ProcessGroup => self.terminate_and_confirm_process_group(timeout_ms),
            Scope::Cgroup(_) => self.terminate_and_confirm_cgroup(timeout_ms),
        }
    }

    fn terminate_and_confirm_process_group(
        &mut self,
        timeout_ms: u64,
    ) -> Result<ExitEvidence, SupervisorError> {
        let start = Instant::now();
        let limit = Duration::from_millis(timeout_ms);
        loop {
            let root = self.refresh_root()?;
            let group_alive = self.group_exists()?;
            if !group_alive && root.is_some() {
                let evidence = self
                    .exit_evidence("termination confirmed: root reaped and process group empty")?;
                self.confirmed_exit = Some(evidence.clone());
                return Ok(evidence);
            }
            if group_alive {
                self.signal_group_kill()?;
            }
            let elapsed = start.elapsed();
            if elapsed >= limit {
                return Err(SupervisorError::ConfirmationTimeout {
                    timeout_ms,
                    detail: format!(
                        "Unix process group {} (root pid {}) is not confirmed empty (group_alive={group_alive}, root_reaped={}); exit is NOT confirmed",
                        self.pgid, self.pid, root.is_some()
                    ),
                });
            }
            let remaining = limit - elapsed;
            std::thread::sleep(remaining.min(Duration::from_millis(5)));
        }
    }

    fn terminate_and_confirm_cgroup(
        &mut self,
        timeout_ms: u64,
    ) -> Result<ExitEvidence, SupervisorError> {
        let start = Instant::now();
        let limit = Duration::from_millis(timeout_ms);
        loop {
            let root = self.refresh_root()?;
            let before = self.cgroup_state()?;
            if before.is_empty() && root.is_some() {
                let evidence = self
                    .exit_evidence("termination confirmed: root reaped and cgroup scope empty")?;
                self.confirmed_exit = Some(evidence.clone());
                return Ok(evidence);
            }
            // Any error writing cgroup.kill is an honest unconfirmed failure: it
            // is never converted into `Ok(ExitEvidence)`.
            self.cgroup_kill()?;
            let after = self.cgroup_state()?;
            let root_after = self.refresh_root()?;
            if after.is_empty() && root_after.is_some() {
                let evidence = self
                    .exit_evidence("termination confirmed: root reaped and cgroup scope empty")?;
                self.confirmed_exit = Some(evidence.clone());
                return Ok(evidence);
            }
            let elapsed = start.elapsed();
            if elapsed >= limit {
                let scope_dir = self
                    .cgroup()
                    .map(|cgroup| cgroup.dir().display().to_string())
                    .unwrap_or_else(|| "<unknown>".to_string());
                let root_note = if root_after.is_some() {
                    "root reaped"
                } else {
                    "root not reaped yet"
                };
                return Err(SupervisorError::ConfirmationTimeout {
                    timeout_ms,
                    detail: format!(
                        "Linux cgroup v2 scope {scope_dir} is not confirmed empty (cgroup.events populated={}, cgroup.procs has {} process(es), {root_note}); exit is NOT confirmed",
                        after.populated, after.processes
                    ),
                });
            }
            let remaining = limit - elapsed;
            std::thread::sleep(remaining.min(Duration::from_millis(5)));
        }
    }

    /// Best-effort termination request used when the supervisor is dropped or
    /// `release` wants the scope gone before its bounded confirmation.
    pub(crate) fn request_terminate(&mut self) {
        if self.confirmed_exit.is_some() {
            return;
        }
        match &self.scope {
            Scope::ProcessGroup => {
                // Only signal when the group is known to exist right now; when it
                // is already gone (ESRCH) there is nothing to kill, and we must not
                // target a pgid that could be recycled.
                if matches!(self.group_exists(), Ok(true)) {
                    let _ = self.signal_group_kill();
                }
            }
            Scope::Cgroup(cgroup) => {
                let _ = cgroup.kill_all();
            }
        }
    }
}

impl Drop for PlatformProcess {
    fn drop(&mut self) {
        if self.confirmed_exit.is_none() {
            // Kill the scope, reap the root and confirm with a bounded wait. If
            // the wait expires, cgroup.kill has still been delivered and the
            // CgroupScope drop below makes a final bounded cleanup attempt; the
            // directory is never removed while populated.
            let _ = self.terminate_and_confirm(DEFAULT_DROP_WAIT_MS);
        }
        if let Scope::Cgroup(cgroup) = &mut self.scope {
            if !cgroup.is_removed() {
                let _ = cgroup.remove_when_empty(Duration::from_millis(SCOPE_REMOVE_RETRY_MS));
            }
        }
    }
}
