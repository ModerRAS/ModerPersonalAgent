//! Linux cgroup v2 backend: capability probing, per-attempt scope lifecycle
//! and the async-signal-safe child self-migration hook.
//!
//! This module is compiled only on Linux (`#[cfg(target_os = "linux")]` in
//! [`super`]). It contains all cgroup v2 filesystem and raw-syscall access;
//! pure name/parser helpers live in [`super::isolation`] so their unit tests
//! also compile and run on non-Linux hosts.
//!
//! # Guarantees
//!
//! * A delegated root is used only after a real probe: the directory must be an
//!   absolute, existing cgroup v2 directory, a throw-away child cgroup must be
//!   creatable there and expose `cgroup.procs`, `cgroup.events` and
//!   `cgroup.kill` (Linux 5.14+), and the current process must be allowed by
//!   cgroup v2 delegation containment to migrate a process into it (write
//!   access to the destination `cgroup.procs` and to the `cgroup.procs` of the
//!   common ancestor with the caller's current cgroup). The probe directory is
//!   removed on every path, with bounded retries on `EBUSY`/`ENOTEMPTY`.
//! * Every attempt gets a fresh, sanitized, unique scope directory
//!   `pa-w-<owner_pid>-<seq>-<rand>-<job>-<attempt>` under the root. The child
//!   writes its own pid to that scope's `cgroup.procs` in `pre_exec` using only
//!   `getpid`/`open`/`write`/`close` on stack/preallocated buffers, so a
//!   descendant forked immediately after exec already belongs to the scope.
//! * Termination writes `1` to `cgroup.kill` and returns confirmed evidence
//!   only once the root was reaped and `cgroup.events` says `populated 0` and
//!   `cgroup.procs` is empty. Failures and timeouts are reported as errors,
//!   never as success.
//! * Scope directories are removed only when empty, with a bounded retry on
//!   `EBUSY`/`ENOTEMPTY`. A removal failure does not hide a confirmed exit: the
//!   evidence records `scope directory removal pending` and `Drop` retries.
//!
//! # Limits
//!
//! * Delegation/credentials are the caller's responsibility: the supervisor
//!   does not create a low-privilege account, mount cgroup2, or configure
//!   controllers/resources. It uses membership, `cgroup.kill` and `cgroup.events`
//!   only, and never claims resource limits or full Worker credential
//!   separation.
//! * At startup, leftover `pa-w-*` scopes under the delegated root whose owning
//!   supervisor pid no longer exists are killed (`cgroup.kill`) and removed once
//!   empty. Living owners' scopes are never touched. This is best-effort orphan
//!   recovery for a dedicated worker root; pid reuse only makes cleanup skip a
//!   stale scope, and a non-dedicated shared root must not be used.
//! * In containers whose PID 1 never reaps reparented zombies, `populated` can
//!   stay `1` after `cgroup.kill`; the supervisor then times out with
//!   `ConfirmationTimeout` instead of pretending the scope is empty.

#![allow(unsafe_code)]

use std::ffi::CString;
use std::fs;
use std::io::{self, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use super::isolation::{
    common_ancestor_cgroup_path, is_worker_scope_name, parse_cgroup2_mountinfo,
    parse_cgroup_events_populated, parse_cgroup_procs, parse_scope_owner_pid, parse_self_cgroup_v2,
    scope_dir_name, WORKER_SCOPE_PREFIX,
};
use super::{IsolationMode, CGROUP_ROOT_ENV_VAR};
use crate::worker_session::SupervisorError;

const PROC_SELF_MOUNTINFO: &str = "/proc/self/mountinfo";
const PROC_SELF_CGROUP: &str = "/proc/self/cgroup";
const CGROUP_CONTROLLERS: &str = "cgroup.controllers";
const CGROUP_PROCS: &str = "cgroup.procs";
const CGROUP_EVENTS: &str = "cgroup.events";
const CGROUP_KILL: &str = "cgroup.kill";
/// Bounded retry budget when removing a probe directory.
const PROBE_REMOVE_BUDGET: Duration = Duration::from_millis(1_000);
/// Bounded wait for a killed stale scope to report `populated 0` at startup.
const STALE_CONFIRM_BUDGET: Duration = Duration::from_millis(1_000);
/// Bounded retry budget when removing a stale or aborted empty scope.
const STALE_REMOVE_BUDGET: Duration = Duration::from_millis(500);
/// Bounded wait for an aborted (failed spawn) scope to become empty.
const ABORT_CONFIRM_BUDGET: Duration = Duration::from_millis(500);
/// Poll interval while waiting for kernel state transitions.
const POLL_INTERVAL: Duration = Duration::from_millis(5);

static FALLBACK_WARNING_EMITTED: AtomicBool = AtomicBool::new(false);
static NEXT_SCOPE_SEQUENCE: AtomicU64 = AtomicU64::new(0);
static FALLBACK_RANDOM_STATE: AtomicU64 = AtomicU64::new(0x9e37_79b9_7f4a_7c15);

/// Snapshot of a scope's kernel state: `populated` from `cgroup.events` plus
/// the number of pids currently listed in `cgroup.procs`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CgroupState {
    pub(crate) populated: bool,
    pub(crate) processes: usize,
}

impl CgroupState {
    /// Only `populated 0` with an empty `cgroup.procs` counts as empty.
    pub(crate) fn is_empty(self) -> bool {
        !self.populated && self.processes == 0
    }
}

/// Resolved Linux isolation configuration of one [`super::OsProcessSupervisor`].
///
/// `root` is `Some(canonical delegated root)` exactly when `mode` is
/// [`IsolationMode::CgroupV2`]; in fallback mode it is `None` and no cgroup
/// directory is ever created, touched or claimed.
#[derive(Debug)]
pub(crate) struct LinuxIsolation {
    mode: IsolationMode,
    root: Option<PathBuf>,
}

impl LinuxIsolation {
    /// Auto-detect: an explicit `PA_WORKER_CGROUP_ROOT` wins; otherwise the
    /// first `cgroup2` mount in `/proc/self/mountinfo` is probed. Any failure
    /// degrades to the documented process-group fallback with a one-time
    /// warning (never a silent claim of cgroup isolation).
    pub(crate) fn detect() -> Self {
        match std::env::var_os(CGROUP_ROOT_ENV_VAR) {
            Some(value) if !value.is_empty() => {
                Self::from_root(PathBuf::from(value), CGROUP_ROOT_ENV_VAR)
            }
            _ => match detect_unified_mount() {
                Ok(mount) => Self::from_root(mount, "auto-detected cgroup2 mount"),
                Err(reason) => {
                    warn_fallback_once(&reason);
                    Self::fallback()
                }
            },
        }
    }

    /// Use `root` as the delegated cgroup v2 root. If it is unusable the
    /// supervisor falls back to process-group isolation and reports that.
    pub(crate) fn from_root(root: PathBuf, source: &str) -> Self {
        match prepare_root(&root) {
            Ok(canonical) => Self {
                mode: IsolationMode::CgroupV2,
                root: Some(canonical),
            },
            Err(reason) => {
                warn_fallback_once(&format!(
                    "{source} {} is unusable: {reason}",
                    root.display()
                ));
                Self::fallback()
            }
        }
    }

    /// Explicitly disable cgroup v2 for this supervisor (tests, restricted
    /// deployments). No warning is printed because the fallback is intentional.
    pub(crate) fn forced_fallback() -> Self {
        Self::fallback()
    }

    fn fallback() -> Self {
        Self {
            mode: IsolationMode::ProcessGroupFallback,
            root: None,
        }
    }

    pub(crate) fn mode(&self) -> IsolationMode {
        self.mode
    }

    pub(crate) fn root(&self) -> Option<&Path> {
        self.root.as_deref()
    }

    /// Create the unique per-attempt scope directory before the root process
    /// exists. Returns `Ok(None)` in process-group fallback mode.
    pub(crate) fn create_scope(
        &self,
        job_id: &str,
        attempt_id: &str,
    ) -> Result<Option<CgroupScope>, SupervisorError> {
        let Some(root) = &self.root else {
            return Ok(None);
        };
        let owner_pid = std::process::id();
        let mut last_collision: Option<io::Error> = None;
        for _ in 0..8 {
            let sequence = NEXT_SCOPE_SEQUENCE.fetch_add(1, Ordering::Relaxed);
            let random = random_u64();
            let name = scope_dir_name(job_id, attempt_id, owner_pid, sequence, random);
            if !is_worker_scope_name(&name) {
                return Err(SupervisorError::SpawnFailed(format!(
                    "refusing to create Linux cgroup v2 scope with unsafe directory name {name:?}"
                )));
            }
            let dir = root.join(&name);
            match fs::create_dir(&dir) {
                Ok(()) => {
                    let scope = CgroupScope::new(dir.clone());
                    for required in [CGROUP_PROCS, CGROUP_EVENTS, CGROUP_KILL] {
                        if !dir.join(required).is_file() {
                            let mut scope = scope;
                            scope.abort_cleanup();
                            return Err(SupervisorError::SpawnFailed(format!(
                                "new Linux cgroup v2 scope {} is missing {required} (cgroup.kill requires Linux 5.14+)",
                                dir.display()
                            )));
                        }
                    }
                    return Ok(Some(scope));
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    last_collision = Some(error);
                }
                Err(error) => {
                    return Err(SupervisorError::SpawnFailed(format!(
                        "cannot create Linux cgroup v2 scope {}: {error}",
                        dir.display()
                    )));
                }
            }
        }
        Err(SupervisorError::SpawnFailed(format!(
            "could not create a unique Linux cgroup v2 scope under {} after retries: {last_collision:?}",
            root.display()
        )))
    }
}

/// One per-attempt Linux cgroup v2 subtree. Removing the directory is only
/// attempted after the scope is proven empty; a failed removal is tracked in
/// `removed` so callers can report cleanup status honestly.
#[derive(Debug)]
pub(crate) struct CgroupScope {
    dir: PathBuf,
    removed: bool,
}

impl CgroupScope {
    fn new(dir: PathBuf) -> Self {
        Self {
            dir,
            removed: false,
        }
    }

    pub(crate) fn dir(&self) -> &Path {
        &self.dir
    }

    pub(crate) fn is_removed(&self) -> bool {
        self.removed
    }

    pub(crate) fn procs_path(&self) -> PathBuf {
        self.dir.join(CGROUP_PROCS)
    }

    pub(crate) fn events_path(&self) -> PathBuf {
        self.dir.join(CGROUP_EVENTS)
    }

    pub(crate) fn kill_path(&self) -> PathBuf {
        self.dir.join(CGROUP_KILL)
    }

    fn confirmation_error(&self, action: &str, error: &io::Error) -> SupervisorError {
        SupervisorError::ConfirmationFailed(format!(
            "Linux cgroup v2 scope {}: {action} failed: {error}",
            self.dir.display()
        ))
    }

    /// Read `cgroup.events` and require an explicit valid `populated` flag.
    pub(crate) fn populated(&self) -> Result<bool, SupervisorError> {
        let path = self.events_path();
        let text = fs::read_to_string(&path).map_err(|error| {
            self.confirmation_error(&format!("read {}", path.display()), &error)
        })?;
        parse_cgroup_events_populated(&text).ok_or_else(|| {
            SupervisorError::ConfirmationFailed(format!(
                "Linux cgroup v2 scope {}: {} has no valid populated field: {text:?}",
                self.dir.display(),
                path.display()
            ))
        })
    }

    /// Read the pids currently listed in `cgroup.procs` (zombies are not
    /// listed by the kernel; `populated` is checked separately).
    pub(crate) fn procs(&self) -> Result<Vec<u32>, SupervisorError> {
        let path = self.procs_path();
        let text = fs::read_to_string(&path).map_err(|error| {
            self.confirmation_error(&format!("read {}", path.display()), &error)
        })?;
        parse_cgroup_procs(&text).map_err(|message| {
            SupervisorError::ConfirmationFailed(format!(
                "Linux cgroup v2 scope {}: {message}",
                self.dir.display()
            ))
        })
    }

    /// Whether `pid` is listed in this scope's `cgroup.procs`.
    pub(crate) fn contains_pid(&self, pid: u32) -> Result<bool, SupervisorError> {
        Ok(self.procs()?.contains(&pid))
    }

    /// Snapshot `cgroup.events` + `cgroup.procs` in one call.
    pub(crate) fn state(&self) -> Result<CgroupState, SupervisorError> {
        let populated = self.populated()?;
        let processes = self.procs()?.len();
        Ok(CgroupState {
            populated,
            processes,
        })
    }

    /// Empty means the kernel reports `populated 0` and `cgroup.procs` is empty.
    pub(crate) fn is_empty_strict(&self) -> Result<bool, SupervisorError> {
        Ok(self.state()?.is_empty())
    }

    /// Ask the kernel to kill every process in this scope and all descendant
    /// cgroups (`cgroup.kill` write of `1`). Idempotent on an empty scope.
    pub(crate) fn kill_all(&self) -> Result<(), SupervisorError> {
        let path = self.kill_path();
        let mut file = fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .map_err(|error| {
                self.confirmation_error(&format!("open {} for cgroup.kill", path.display()), &error)
            })?;
        file.write_all(b"1").map_err(|error| {
            self.confirmation_error(&format!("write 1 to {}", path.display()), &error)
        })
    }

    /// Poll until the scope is strictly empty or `timeout` elapses.
    pub(crate) fn wait_until_empty(&self, timeout: Duration) -> Result<bool, SupervisorError> {
        let start = Instant::now();
        loop {
            if self.is_empty_strict()? {
                return Ok(true);
            }
            let elapsed = start.elapsed();
            if elapsed >= timeout {
                return Ok(false);
            }
            std::thread::sleep((timeout - elapsed).min(POLL_INTERVAL));
        }
    }

    /// Remove the scope directory only when empty, retrying `EBUSY`/`ENOTEMPTY`
    /// within `retry_budget`. Returns `true` when removed (or already gone).
    pub(crate) fn remove_when_empty(&mut self, retry_budget: Duration) -> bool {
        if self.removed {
            return true;
        }
        if !matches!(self.is_empty_strict(), Ok(true)) {
            return false;
        }
        let removed = remove_dir_with_retry(&self.dir, retry_budget);
        if removed {
            self.removed = true;
        }
        removed
    }

    /// Best-effort cleanup after a failed spawn or an unconfirmed drop: request
    /// `cgroup.kill`, wait briefly for `populated 0`, then remove when empty.
    /// Errors are deliberately swallowed here; callers that need proof use
    /// `kill_all`/`state`/`remove_when_empty` and report errors instead.
    pub(crate) fn abort_cleanup(&mut self) {
        if self.removed {
            return;
        }
        if self.dir.exists() {
            let _ = self.kill_all();
            let _ = self.wait_until_empty(ABORT_CONFIRM_BUDGET);
        }
        let _ = self.remove_when_empty(STALE_REMOVE_BUDGET);
    }

    /// Install the async-signal-safe self-migration hook on `cmd`.
    ///
    /// `cgroup.procs` is converted to a `CString` here, before `fork`; the
    /// `pre_exec` closure only calls raw `getpid`, `open`, `write` and `close`
    /// on that preallocated buffer and a stack buffer. No allocation, locks or
    /// Rust I/O are used between `fork` and `exec`. A write failure makes
    /// `Command::spawn` fail instead of letting the child run outside its scope.
    pub(crate) fn configure_self_migration(
        &self,
        cmd: &mut Command,
    ) -> Result<(), SupervisorError> {
        let procs = self.procs_path();
        let procs_c = CString::new(procs.as_os_str().as_bytes()).map_err(|_| {
            SupervisorError::SpawnFailed(format!(
                "cgroup.procs path {procs:?} contains an interior NUL"
            ))
        })?;
        // SAFETY: `pre_exec` requires the closure to be async-signal-safe; it
        // only performs raw syscalls (see `migrate_current_process_into_cgroup`).
        unsafe {
            cmd.pre_exec(move || migrate_current_process_into_cgroup(&procs_c));
        }
        Ok(())
    }
}

impl Drop for CgroupScope {
    fn drop(&mut self) {
        // Safety net for early returns and for scopes whose confirmation timed
        // out: never leave processes alive or an empty directory behind if a
        // bounded best effort can avoid it.
        self.abort_cleanup();
    }
}

/// Async-signal-safe self-migration executed in the forked child before
/// `exec`: write this process's own pid to the pre-opened scope's
/// `cgroup.procs`.
///
/// Only `getpid`, `open`, `write`, `close` and plain stack/buffer arithmetic
/// are used. The path `CString` and the pid text buffer are fully prepared on
/// the stack; nothing allocates, locks, panics or calls back into Rust I/O
/// while the child is between `fork` and `exec`.
fn migrate_current_process_into_cgroup(procs_path: &CString) -> io::Result<()> {
    // SAFETY: `getpid` is async-signal-safe and takes no arguments.
    let pid = unsafe { libc::getpid() };
    if pid <= 0 {
        return Err(io::Error::from_raw_os_error(libc::ESRCH));
    }
    // Format "<pid>\n" into a stack buffer without formatting machinery.
    let mut buffer = [0u8; 24];
    let mut cursor = buffer.len();
    cursor -= 1;
    buffer[cursor] = b'\n';
    let mut value = pid as u32;
    loop {
        cursor -= 1;
        buffer[cursor] = b'0' + (value % 10) as u8;
        value /= 10;
        if value == 0 {
            break;
        }
    }
    // SAFETY: `open` is async-signal-safe; `procs_path` is a valid
    // NUL-terminated C string prepared before fork. O_CLOEXEC avoids leaking
    // the descriptor into the executed program.
    let fd = unsafe { libc::open(procs_path.as_ptr(), libc::O_WRONLY | libc::O_CLOEXEC) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    let mut offset = cursor;
    let mut result = Ok(());
    while offset < buffer.len() {
        let remaining = buffer.len() - offset;
        // SAFETY: `write` reads exactly `remaining` initialized bytes from the
        // stack buffer into the cgroup file descriptor. It is async-signal-safe.
        let written = unsafe {
            libc::write(
                fd,
                buffer[offset..].as_ptr().cast::<libc::c_void>(),
                remaining,
            )
        };
        if written < 0 {
            let error = io::Error::last_os_error();
            if error.raw_os_error() == Some(libc::EINTR) {
                continue;
            }
            result = Err(error);
            break;
        }
        if written == 0 {
            result = Err(io::Error::from_raw_os_error(libc::EIO));
            break;
        }
        offset += written as usize;
    }
    // SAFETY: `fd` was returned by `open` above and is not used afterwards.
    unsafe {
        libc::close(fd);
    }
    result
}

fn warn_fallback_once(reason: &str) {
    if !FALLBACK_WARNING_EMITTED.swap(true, Ordering::SeqCst) {
        eprintln!(
            "personal-agent-worker-v2: Linux cgroup v2 isolation unavailable: {reason}. Falling back to process-group isolation (isolation_mode={}); this is NOT cgroup isolation: setsid or double-fork descendants can escape.",
            IsolationMode::ProcessGroupFallback.as_str()
        );
    }
}

fn detect_unified_mount() -> Result<PathBuf, String> {
    let text = fs::read_to_string(PROC_SELF_MOUNTINFO)
        .map_err(|error| format!("cannot read {PROC_SELF_MOUNTINFO}: {error}"))?;
    parse_cgroup2_mountinfo(&text).ok_or_else(|| {
        format!("no cgroup2 mount found in {PROC_SELF_MOUNTINFO} (unified cgroup v2 hierarchy not mounted)")
    })
}

/// Validate and probe a candidate delegated root. Returns its canonical path
/// only after the probe child cgroup was created, checked and removed.
fn prepare_root(root: &Path) -> Result<PathBuf, String> {
    let raw = root.as_os_str().as_bytes();
    if raw.is_empty() {
        return Err("path is empty".to_string());
    }
    if raw.contains(&0) {
        return Err("path contains NUL".to_string());
    }
    if !root.is_absolute() {
        return Err("path is not absolute".to_string());
    }
    let metadata =
        fs::metadata(root).map_err(|error| format!("cannot stat delegated root: {error}"))?;
    if !metadata.is_dir() {
        return Err("path is not a directory".to_string());
    }
    let canonical = fs::canonicalize(root)
        .map_err(|error| format!("cannot canonicalize delegated root: {error}"))?;
    if !canonical.join(CGROUP_CONTROLLERS).is_file() {
        return Err(format!(
            "missing {CGROUP_CONTROLLERS} (not a cgroup v2 directory)"
        ));
    }
    let mount = detect_unified_mount()?;
    let mount_canonical = fs::canonicalize(&mount).unwrap_or(mount);
    if !canonical.starts_with(&mount_canonical) {
        return Err(format!(
            "delegated root is not under the cgroup2 mount {}",
            mount_canonical.display()
        ));
    }

    // Probe child creation: it proves the directory is writable, exposes the
    // files we rely on, and that delegation containment allows our processes to
    // migrate into it. `ProbeDir`'s Drop removes the directory on every path.
    let mut probe: Option<ProbeDir> = None;
    let mut last_collision = String::new();
    for _ in 0..4 {
        let name = format!(
            "{WORKER_SCOPE_PREFIX}probe-{}-{:016x}",
            std::process::id(),
            random_u64()
        );
        let candidate = ProbeDir {
            path: canonical.join(name),
            armed: false,
        };
        match fs::create_dir(&candidate.path) {
            Ok(()) => {
                let mut candidate = candidate;
                candidate.armed = true;
                probe = Some(candidate);
                break;
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                last_collision = error.to_string();
            }
            Err(error) => {
                return Err(format!(
                    "cannot create probe cgroup under {}: {error}",
                    canonical.display()
                ));
            }
        }
    }
    let Some(probe) = probe else {
        return Err(format!(
            "cannot create a unique probe cgroup under {}: {last_collision}",
            canonical.display()
        ));
    };
    for required in [CGROUP_PROCS, CGROUP_EVENTS, CGROUP_KILL] {
        if !probe.path.join(required).is_file() {
            return Err(format!(
                "probe cgroup {} is missing {required} (cgroup.kill requires Linux 5.14+)",
                probe.path.display()
            ));
        }
    }
    check_migration_permission(&mount_canonical, &canonical)?;
    probe.remove()?;

    let cleaned = cleanup_stale_scopes(&canonical);
    if cleaned > 0 {
        eprintln!(
            "personal-agent-worker-v2: removed {cleaned} stale Linux cgroup v2 scope(s) under {}",
            canonical.display()
        );
    }
    Ok(canonical)
}

struct ProbeDir {
    path: PathBuf,
    armed: bool,
}

impl ProbeDir {
    fn remove(mut self) -> Result<(), String> {
        // `self` is still dropped after this call; on success `armed` is
        // cleared so Drop does not attempt a second removal.
        if remove_dir_with_retry(&self.path, PROBE_REMOVE_BUDGET) {
            self.armed = false;
            Ok(())
        } else {
            Err(format!(
                "probe cgroup {} could not be removed (busy); refusing cgroup mode",
                self.path.display()
            ))
        }
    }
}

impl Drop for ProbeDir {
    fn drop(&mut self) {
        if self.armed {
            let _ = remove_dir_with_retry(&self.path, PROBE_REMOVE_BUDGET);
        }
    }
}

/// Remove a cgroup directory, retrying transient `EBUSY`/`ENOTEMPTY` within
/// `budget`. `NotFound` counts as success.
fn remove_dir_with_retry(path: &Path, budget: Duration) -> bool {
    let start = Instant::now();
    loop {
        match fs::remove_dir(path) {
            Ok(()) => return true,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return true,
            Err(error)
                if matches!(
                    error.raw_os_error(),
                    Some(libc::EBUSY) | Some(libc::ENOTEMPTY)
                ) =>
            {
                let elapsed = start.elapsed();
                if elapsed >= budget {
                    return false;
                }
                std::thread::sleep((budget - elapsed).min(Duration::from_millis(10)));
            }
            Err(_) => return false,
        }
    }
}

/// cgroup v2 delegation containment: a non-root writer may migrate a process
/// only with write access to the destination's `cgroup.procs` and to the
/// `cgroup.procs` of the common ancestor of source and destination cgroups.
/// Check that for this process before promising cgroup isolation; otherwise a
/// spawn would fail with `EACCES` in `pre_exec`.
fn check_migration_permission(mount_point: &Path, destination_root: &Path) -> Result<(), String> {
    let self_text = fs::read_to_string(PROC_SELF_CGROUP)
        .map_err(|error| format!("cannot read {PROC_SELF_CGROUP}: {error}"))?;
    let self_cgroup = parse_self_cgroup_v2(&self_text)
        .ok_or_else(|| format!("no unified 0:: entry in {PROC_SELF_CGROUP}"))?;
    let relative = destination_root.strip_prefix(mount_point).map_err(|_| {
        format!(
            "delegated root {} is not under cgroup2 mount {}",
            destination_root.display(),
            mount_point.display()
        )
    })?;
    let relative_text = relative.to_string_lossy();
    let destination_cgroup = if relative_text.is_empty() {
        "/".to_string()
    } else {
        format!("/{relative_text}")
    };
    let ancestor = common_ancestor_cgroup_path(&self_cgroup, &destination_cgroup);
    let ancestor_dir = if ancestor == "/" {
        mount_point.to_path_buf()
    } else {
        mount_point.join(ancestor.trim_start_matches('/'))
    };
    let procs = ancestor_dir.join(CGROUP_PROCS);
    let procs_c = CString::new(procs.as_os_str().as_bytes())
        .map_err(|_| "common-ancestor cgroup.procs path contains NUL".to_string())?;
    // SAFETY: `faccessat` only checks W_OK permission for the given path; no
    // file is opened and no memory is retained. AT_EACCESS checks effective ids.
    let rc = unsafe {
        libc::faccessat(
            libc::AT_FDCWD,
            procs_c.as_ptr(),
            libc::W_OK,
            libc::AT_EACCESS,
        )
    };
    if rc == 0 {
        return Ok(());
    }
    Err(format!(
        "current process (cgroup {self_cgroup}) may not migrate into {}: write access to common-ancestor {} is required (cgroup v2 delegation containment; chown/grant that cgroup.procs or run inside the delegated subtree)",
        destination_root.display(),
        procs.display()
    ))
}

/// Best-effort startup cleanup of stale per-attempt scopes under our dedicated
/// delegated root. Only directories matching the exact `pa-w-...` layout whose
/// recorded owner supervisor pid no longer exists are touched; scopes owned by
/// a live supervisor (including this process) are left alone. Stale scopes are
/// killed via `cgroup.kill`, confirmed `populated 0` briefly, and removed only
/// when empty. Returns the number of removed scope directories.
fn cleanup_stale_scopes(root: &Path) -> usize {
    let Ok(entries) = fs::read_dir(root) else {
        return 0;
    };
    let self_pid = std::process::id();
    let mut removed = 0usize;
    for entry in entries.flatten() {
        let name_os = entry.file_name();
        let Some(name) = name_os.to_str() else {
            continue;
        };
        if !is_worker_scope_name(name) {
            continue;
        }
        let Some(owner_pid) = parse_scope_owner_pid(name) else {
            continue;
        };
        if owner_pid == self_pid || Path::new(&format!("/proc/{owner_pid}")).exists() {
            continue;
        }
        // Never follow a symlink or touch a non-directory entry.
        match entry.file_type() {
            Ok(file_type) if file_type.is_dir() => {}
            _ => continue,
        }
        let dir = entry.path();
        if !dir.join(CGROUP_EVENTS).is_file() || !dir.join(CGROUP_KILL).is_file() {
            continue;
        }
        let mut scope = CgroupScope::new(dir);
        if scope.kill_all().is_err() {
            continue;
        }
        match scope.wait_until_empty(STALE_CONFIRM_BUDGET) {
            Ok(true) if scope.remove_when_empty(STALE_REMOVE_BUDGET) => removed += 1,
            _ => {}
        }
    }
    removed
}

/// Fresh 64-bit random value for scope names (`/dev/urandom`, with a
/// time/counter/pid fallback; uniqueness also relies on the monotonic
/// sequence and `mkdir` collision handling).
fn random_u64() -> u64 {
    let mut bytes = [0u8; 8];
    if let Ok(mut file) = fs::File::open("/dev/urandom") {
        if file.read_exact(&mut bytes).is_ok() {
            return u64::from_ne_bytes(bytes);
        }
    }
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos() as u64)
        .unwrap_or(0);
    let counter = FALLBACK_RANDOM_STATE.fetch_add(0x9e37_79b9_7f4a_7c15, Ordering::Relaxed);
    let mut mixed = nanos ^ counter.rotate_left(29) ^ (u64::from(std::process::id()) << 32);
    mixed ^= mixed >> 30;
    mixed = mixed.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    mixed ^= mixed >> 27;
    mixed = mixed.wrapping_mul(0x94d0_49bb_1331_11eb);
    mixed ^ (mixed >> 31)
}
