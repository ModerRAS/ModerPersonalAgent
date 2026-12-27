//! OS-backed data-directory leases for the offline maintenance boundary.
//!
//! The main `personal-agent` binary in `PA_RUNTIME=v2` mode holds an exclusive
//! lease for as long as the HTTP service runs. Offline maintenance commands
//! (`v2-backup`, `v2-restore`, `v2-gc`) acquire the same exclusive lease before
//! opening or publishing a data directory. A second runtime or a maintenance
//! command therefore fails fast instead of racing a live writer; the lock is
//! released by the OS when the process exits or crashes, and a stale lock file
//! left on disk never blocks a later holder.
//!
//! The lock file is a sibling of the data directory, named
//! `.<directory-name>.maintenance.lock` (for example `.data.maintenance.lock`
//! next to `data`), so taking a lease never makes a restore destination
//! non-empty. Existing directory symlinks are resolved before deriving the
//! sibling path. The lock is byte-range advisory locking (`LockFileEx` on
//! Windows, `flock` on Unix) on one byte; processes that do not opt in are not
//! stopped. In particular this round wires the main binary and its offline
//! commands; direct `Engine` / `V2Service` library users and the standalone
//! `personal-agent-v2` binary do not automatically acquire a lease yet. The
//! engine's in-process actor pause/operation gate and object reservation are
//! also still pending. This is a real cross-process lease for the main runtime
//! and its operator commands, not a claim that every library write path is
//! gated.

use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Component, Path, PathBuf};

use crate::error::EngineError;

/// Access mode held by a `MaintenanceLease`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseMode {
    /// Non-exclusive lease for read-only observers. Multiple shared leases may
    /// coexist, but no exclusive runtime/maintenance lease can be acquired.
    Shared,
    /// Exclusive lease held by the main V2 runtime and offline maintenance
    /// commands. No other shared or exclusive lease can be acquired.
    Exclusive,
}

/// A held, OS-enforced lease on a V2 data directory. Dropping it releases the
/// lock; process termination/crash releases it as well.
#[derive(Debug)]
pub struct MaintenanceLease {
    file: File,
    path: PathBuf,
    mode: LeaseMode,
    data_dir: PathBuf,
}

impl MaintenanceLease {
    /// Try to acquire a non-exclusive lease, failing immediately with
    /// `EngineError::Conflict` if an exclusive runtime/maintenance lease is held.
    pub fn try_shared(data_dir: impl AsRef<Path>) -> Result<Self, EngineError> {
        Self::try_acquire(data_dir.as_ref(), LeaseMode::Shared)
    }

    /// Try to acquire the exclusive runtime/maintenance lease, failing
    /// immediately with `EngineError::Conflict` if any lease is held by another
    /// cooperating process (or another independent open in this process).
    pub fn try_exclusive(data_dir: impl AsRef<Path>) -> Result<Self, EngineError> {
        Self::try_acquire(data_dir.as_ref(), LeaseMode::Exclusive)
    }

    /// Canonical sibling lock path used for `data_dir`. Exposed for operator
    /// diagnostics and tests; acquiring the lease is the only locking API.
    pub fn lock_path(data_dir: impl AsRef<Path>) -> Result<PathBuf, EngineError> {
        lock_path_for(data_dir.as_ref()).map_err(EngineError::Io)
    }

    /// Path of the lock file held by this lease.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Access mode held by this lease.
    pub fn mode(&self) -> LeaseMode {
        self.mode
    }

    /// Normalized data-directory path this lease protects.
    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    fn try_acquire(data_dir: &Path, mode: LeaseMode) -> Result<Self, EngineError> {
        let lock_path = lock_path_for(data_dir)?;
        if let Some(parent) = lock_path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true);
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            // Allow other cooperating processes to open the same file and ask
            // for a conflicting byte-range lock; LockFileEx decides exclusion.
            options.share_mode(
                windows_sys::Win32::Storage::FileSystem::FILE_SHARE_READ
                    | windows_sys::Win32::Storage::FileSystem::FILE_SHARE_WRITE
                    | windows_sys::Win32::Storage::FileSystem::FILE_SHARE_DELETE,
            );
        }
        let file = options.open(&lock_path).map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("open V2 maintenance lock {}: {error}", lock_path.display()),
            )
        })?;
        let acquired = platform_try_lock(&file, mode == LeaseMode::Exclusive)?;
        if !acquired {
            let held = match mode {
                LeaseMode::Shared => "an exclusive V2 runtime/maintenance lease",
                LeaseMode::Exclusive => "another V2 runtime or maintenance lease",
            };
            return Err(EngineError::Conflict(format!(
                "V2 data directory {} is in use by {held} (lock file {}); stop the running V2 service or maintenance command first",
                data_dir.display(),
                lock_path.display()
            )));
        }
        Ok(Self {
            file,
            path: lock_path,
            mode,
            data_dir: normalize_data_dir(data_dir)?,
        })
    }
}

// Keep the lock handle alive for exactly the lifetime of the lease. Closing the
// file releases the OS lock (including on abnormal process termination).
impl MaintenanceLease {
    #[allow(dead_code)]
    fn handle_is_open(&self) -> bool {
        // Accessing the handle via metadata is enough to keep the field read on
        // every platform without relying on unstable file-lock APIs.
        self.file.metadata().is_ok()
    }
}

fn lock_path_for(data_dir: &Path) -> io::Result<PathBuf> {
    let resolved = normalize_data_dir(data_dir)?;
    let name = resolved.file_name().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "V2 data directory {} has no file name for a sibling lock",
                data_dir.display()
            ),
        )
    })?;
    let mut lock_name = std::ffi::OsString::from(".");
    lock_name.push(name);
    lock_name.push(".maintenance.lock");
    Ok(resolved.with_file_name(lock_name))
}

/// Resolve existing symlinks while retaining a destination that does not exist
/// yet. This keeps the lock next to the eventual data directory for both a
/// fresh `PA_RUNTIME=v2` start and `v2-restore --dest <new-dir>`.
fn normalize_data_dir(data_dir: &Path) -> io::Result<PathBuf> {
    if data_dir.as_os_str().is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "V2 data directory must not be empty",
        ));
    }
    let absolute = if data_dir.is_absolute() {
        data_dir.to_path_buf()
    } else {
        std::env::current_dir()?.join(data_dir)
    };
    let mut probe = absolute.as_path();
    let mut missing: Vec<std::ffi::OsString> = Vec::new();
    loop {
        match fs::canonicalize(probe) {
            Ok(base) => {
                let mut resolved = base;
                for name in missing.iter().rev() {
                    resolved.push(name);
                }
                return Ok(normalize_lexically(&resolved));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let Some(name) = probe.file_name() else {
                    return Err(error);
                };
                missing.push(name.to_os_string());
                match probe.parent() {
                    Some(parent) if !parent.as_os_str().is_empty() => probe = parent,
                    _ => return Err(error),
                }
            }
            Err(error) => return Err(error),
        }
    }
}

fn normalize_lexically(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            other => normalized.push(other.as_os_str()),
        }
    }
    normalized
}

#[cfg(windows)]
fn platform_try_lock(file: &File, exclusive: bool) -> io::Result<bool> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{
        LockFileEx, LOCKFILE_EXCLUSIVE_LOCK, LOCKFILE_FAIL_IMMEDIATELY,
    };
    use windows_sys::Win32::System::IO::OVERLAPPED;

    let mut overlapped: OVERLAPPED = unsafe { std::mem::zeroed() };
    let flags = LOCKFILE_FAIL_IMMEDIATELY
        | if exclusive {
            LOCKFILE_EXCLUSIVE_LOCK
        } else {
            0
        };
    // SAFETY: `file` owns a valid open handle for the duration of the call,
    // `overlapped` is a live zero-initialized structure, and the API only
    // borrows it for this synchronous call. We request a one-byte lock at
    // offset zero with fail-immediately semantics, so the call does not block.
    let result = unsafe { LockFileEx(file.as_raw_handle(), flags, 0, 1, 0, &mut overlapped) };
    if result != 0 {
        return Ok(true);
    }
    let error = io::Error::last_os_error();
    // ERROR_LOCK_VIOLATION (33) is the documented fail-immediately contention
    // result. ERROR_IO_PENDING is treated as contention defensively.
    if matches!(error.raw_os_error(), Some(33) | Some(997)) {
        Ok(false)
    } else {
        Err(error)
    }
}

#[cfg(unix)]
fn platform_try_lock(file: &File, exclusive: bool) -> io::Result<bool> {
    use std::os::unix::io::AsRawFd;

    let mode = if exclusive {
        libc::LOCK_EX
    } else {
        libc::LOCK_SH
    } | libc::LOCK_NB;
    loop {
        // SAFETY: `file` owns a valid open file descriptor for the duration of
        // the call; flock(2) takes only the descriptor and an integer op.
        let result = unsafe { libc::flock(file.as_raw_fd(), mode) };
        if result == 0 {
            return Ok(true);
        }
        let error = io::Error::last_os_error();
        if error.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        // EWOULDBLOCK and EAGAIN are the same constant on Linux; compare in
        // a guard instead of duplicate match alternatives (which would be an
        // unreachable-pattern warning on that platform).
        if error.kind() == io::ErrorKind::WouldBlock
            || matches!(
                error.raw_os_error(),
                Some(code) if code == libc::EWOULDBLOCK || code == libc::EAGAIN || code == libc::EACCES
            )
        {
            return Ok(false);
        }
        return Err(error);
    }
}

#[cfg(not(any(windows, unix)))]
fn platform_try_lock(_file: &File, _exclusive: bool) -> io::Result<bool> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "V2 maintenance leases require Windows LockFileEx or Unix flock",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lock_path_resolves_existing_directory_and_supports_missing_destination() {
        let root = tempfile::tempdir().unwrap();
        let existing = root.path().join("data");
        fs::create_dir_all(&existing).unwrap();
        let lock = lock_path_for(&existing).unwrap();
        assert_eq!(
            lock.parent(),
            Some(fs::canonicalize(root.path()).unwrap().as_path())
        );
        assert_eq!(
            lock.file_name(),
            Some(std::ffi::OsStr::new(".data.maintenance.lock"))
        );
        let missing = root.path().join("restored-new");
        let missing_lock = lock_path_for(&missing).unwrap();
        assert_eq!(missing_lock.parent(), lock.parent());
        assert_eq!(
            missing_lock.file_name(),
            Some(std::ffi::OsStr::new(".restored-new.maintenance.lock"))
        );
    }

    #[test]
    fn shared_and_exclusive_modes_are_exposed() {
        let root = tempfile::tempdir().unwrap();
        let data = root.path().join("data");
        let shared = MaintenanceLease::try_shared(&data).unwrap();
        assert_eq!(shared.mode(), LeaseMode::Shared);
        assert_eq!(shared.data_dir(), normalize_data_dir(&data).unwrap());
        assert!(shared.handle_is_open());
        let shared2 = MaintenanceLease::try_shared(&data).unwrap();
        assert_eq!(shared2.mode(), LeaseMode::Shared);
        drop((shared, shared2));
        let exclusive = MaintenanceLease::try_exclusive(&data).unwrap();
        assert_eq!(exclusive.mode(), LeaseMode::Exclusive);
        assert!(exclusive.path().ends_with(".data.maintenance.lock"));
    }
}
