//! Unix process-group fallback for [`super::OsProcessSupervisor`].
//!
//! **This is not cgroup v2 isolation.** Each root is started in a new process
//! group (`process_group(0)`, so `pgid == root pid`); termination sends `SIGKILL`
//! to the whole group and exit is confirmed only after the root was reaped and
//! `kill(-pgid, 0)` reports `ESRCH`. A descendant that calls `setsid` or
//! double-forks into a new group escapes this scope; Linux cgroup v2
//! (`cgroup.kill`, `cgroup.events` `populated=0`) is still unimplemented.
//!
//! stdin/stdout/stderr are `/dev/null` (`Stdio::null()`), so children never hold
//! pipes of the test harness or supervisor open.

#![allow(unsafe_code)]

use std::io;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use super::{ProcessCommand, DEFAULT_DROP_WAIT_MS};
use crate::worker_session::{ExitEvidence, SupervisorError};

#[derive(Debug)]
pub(crate) struct PlatformProcess {
    pid: u32,
    /// Process group id; equals `pid` because the child calls `setpgid(0, 0)`
    /// (via `process_group(0)`) before `exec`.
    pgid: i32,
    child: Child,
    root_status: Option<ExitStatus>,
    confirmed_exit: Option<ExitEvidence>,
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

impl PlatformProcess {
    pub(crate) fn spawn(command: &ProcessCommand) -> Result<Self, SupervisorError> {
        let program = &command.program;
        if program.contains('\0') || command.args.iter().any(|arg| arg.contains('\0')) {
            return Err(SupervisorError::SpawnFailed(
                "program and arguments must not contain NUL".into(),
            ));
        }
        let cwd = resolve_working_dir(command.working_dir.as_deref())?;
        let mut cmd = Command::new(program);
        cmd.args(&command.args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            // Safe standard-library wrapper for setpgid(0, 0) in the child: the
            // child becomes its own process-group leader (pgid == child pid).
            .process_group(0);
        if let Some(dir) = &cwd {
            cmd.current_dir(dir);
        }
        if command.clear_env {
            cmd.env_clear();
        }
        for (key, value) in &command.env {
            cmd.env(key, value);
        }
        let child = cmd.spawn().map_err(|error| {
            SupervisorError::SpawnFailed(format!("spawn {program:?} failed: {error}"))
        })?;
        let pid = child.id();
        let Ok(pgid) = i32::try_from(pid) else {
            // Never leak a child whose pid cannot be represented as a pgid.
            let mut child = child;
            let _ = child.kill();
            let _ = child.wait();
            return Err(SupervisorError::SpawnFailed(format!(
                "child pid {pid} does not fit into a process-group id"
            )));
        };
        Ok(Self {
            pid,
            pgid,
            child,
            root_status: None,
            confirmed_exit: None,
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
    /// delivering a signal. `ESRCH` is the positive evidence that the group is
    /// empty; `EPERM` means members exist but are not signalable.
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

    fn exit_evidence(&self, prefix: &str) -> Result<ExitEvidence, SupervisorError> {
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
        Ok(ExitEvidence {
            confirmed: true,
            pid: self.pid,
            exit_code: status.code(),
            detail: format!(
                "{prefix}; Unix process group {} (pgid == root pid {}) confirmed empty via kill(-pgid, 0) == ESRCH{signal_note}",
                self.pgid, self.pid
            ),
        })
    }

    pub(crate) fn active_process_count(&self) -> Result<u32, SupervisorError> {
        if self.is_confirmed_empty() {
            return Ok(0);
        }
        // Unix cannot count group members portably with just kill(2); report 1
        // while any member exists. (Linux /proc could count, but pgids are not
        // a namespace in /proc.)
        Ok(u32::from(self.group_exists()?))
    }

    pub(crate) fn try_wait(&mut self) -> Result<Option<ExitEvidence>, SupervisorError> {
        if let Some(evidence) = &self.confirmed_exit {
            return Ok(Some(evidence.clone()));
        }
        if self.refresh_root()?.is_none() {
            return Ok(None);
        }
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

    pub(crate) fn terminate_and_confirm(
        &mut self,
        timeout_ms: u64,
    ) -> Result<ExitEvidence, SupervisorError> {
        if let Some(evidence) = &self.confirmed_exit {
            return Ok(evidence.clone());
        }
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

    /// Best-effort termination request used when the supervisor is dropped.
    pub(crate) fn request_terminate(&mut self) {
        if self.confirmed_exit.is_some() {
            return;
        }
        // Only signal when the group is known to exist right now; when it is
        // already gone (ESRCH) there is nothing to kill, and we must not target
        // a pgid that could have been recycled.
        if matches!(self.group_exists(), Ok(true)) {
            let _ = self.signal_group_kill();
        }
    }
}

impl Drop for PlatformProcess {
    fn drop(&mut self) {
        if self.confirmed_exit.is_some() {
            return;
        }
        // Kill the group, reap the root and confirm with a bounded wait. If the
        // wait expires, SIGKILL has still been delivered; the root's Child is not
        // killed by std on drop, but the group received SIGKILL above.
        let _ = self.terminate_and_confirm(DEFAULT_DROP_WAIT_MS);
    }
}
