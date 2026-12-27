//! Windows Job Object backend for [`super::OsProcessSupervisor`].
//!
//! Each scope owns one unnamed Job Object configured with
//! `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` and
//! `JOB_OBJECT_LIMIT_DIE_ON_UNHANDLED_EXCEPTION`. Neither `BREAKAWAY_OK` nor
//! `SILENT_BREAKAWAY_OK` is set, so descendants created without an explicit
//! breakaway request stay in the job and a breakaway request is denied.
//!
//! The root process is created with `CREATE_SUSPENDED` and only resumed after
//! `AssignProcessToJobObject` succeeded, so no descendant can be created
//! outside the job. Standard handles point at `NUL` and inheritance is
//! restricted to that one handle through `PROC_THREAD_ATTRIBUTE_HANDLE_LIST`,
//! so child output cannot hold test-harness pipes open.

use std::collections::BTreeMap;
use std::ffi::{c_void, OsStr};
use std::io;
use std::mem::size_of;
use std::os::windows::ffi::OsStrExt;
use std::path::{Path, PathBuf};

use windows_sys::Win32::Foundation::{
    CloseHandle, GENERIC_READ, GENERIC_WRITE, HANDLE, INVALID_HANDLE_VALUE, WAIT_FAILED,
    WAIT_OBJECT_0, WAIT_TIMEOUT,
};
use windows_sys::Win32::Security::SECURITY_ATTRIBUTES;
use windows_sys::Win32::Storage::FileSystem::{
    CreateFileW, FILE_ATTRIBUTE_NORMAL, FILE_SHARE_READ, FILE_SHARE_WRITE, OPEN_EXISTING,
};
use windows_sys::Win32::System::JobObjects::{
    AssignProcessToJobObject, CreateJobObjectW, JobObjectBasicAccountingInformation,
    JobObjectExtendedLimitInformation, QueryInformationJobObject, SetInformationJobObject,
    TerminateJobObject, JOBOBJECT_BASIC_ACCOUNTING_INFORMATION,
    JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JOB_OBJECT_LIMIT_DIE_ON_UNHANDLED_EXCEPTION,
    JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
};
use windows_sys::Win32::System::Threading::{
    CreateProcessW, DeleteProcThreadAttributeList, GetExitCodeProcess,
    InitializeProcThreadAttributeList, ResumeThread, TerminateProcess, UpdateProcThreadAttribute,
    WaitForSingleObject, CREATE_NO_WINDOW, CREATE_SUSPENDED, CREATE_UNICODE_ENVIRONMENT,
    EXTENDED_STARTUPINFO_PRESENT, LPPROC_THREAD_ATTRIBUTE_LIST, PROCESS_INFORMATION,
    PROC_THREAD_ATTRIBUTE_HANDLE_LIST, STARTF_USESTDHANDLES, STARTUPINFOEXW, STARTUPINFOW,
};

use super::{ProcessCommand, DEFAULT_DROP_WAIT_MS, TERMINATED_EXIT_CODE};
use crate::worker_session::{ExitEvidence, SupervisorError};

fn spawn_failed(what: &str, error: io::Error) -> SupervisorError {
    SupervisorError::SpawnFailed(format!("{what} failed: {error}"))
}

/// Owned Win32 handle. Closing is the only operation `Drop` performs.
#[derive(Debug)]
struct OwnedHandle(HANDLE);

impl OwnedHandle {
    fn from_owned(raw: HANDLE) -> Option<Self> {
        if raw.is_null() || raw == INVALID_HANDLE_VALUE {
            None
        } else {
            Some(Self(raw))
        }
    }

    fn raw(&self) -> HANDLE {
        self.0
    }
}

impl Drop for OwnedHandle {
    fn drop(&mut self) {
        // SAFETY: `self.0` is a non-null, non-INVALID handle that this guard owns
        // exclusively (never duplicated), and it is closed exactly once here.
        unsafe {
            CloseHandle(self.0);
        }
    }
}

/// Owned `PROC_THREAD_ATTRIBUTE_LIST` buffer (pointer-aligned `usize` words).
struct AttributeList {
    buffer: Vec<usize>,
    initialized: bool,
}

impl AttributeList {
    fn new(attribute_count: u32) -> io::Result<Self> {
        let mut size = 0usize;
        // SAFETY: documented sizing call: a null list pointer with size 0 asks
        // for the required byte count in `size`; no memory is read or written.
        let ok = unsafe {
            InitializeProcThreadAttributeList(std::ptr::null_mut(), attribute_count, 0, &mut size)
        };
        if ok == 0 && size == 0 {
            return Err(io::Error::last_os_error());
        }
        if size == 0 {
            return Err(io::Error::other(
                "InitializeProcThreadAttributeList returned a zero size",
            ));
        }
        // Round up to whole `usize` words so the buffer is pointer-aligned.
        let mut buffer = vec![0usize; size.div_ceil(size_of::<usize>())];
        // SAFETY: `buffer` has at least `size` bytes and pointer alignment; the
        // attribute count matches the sizing call above.
        let ok = unsafe {
            InitializeProcThreadAttributeList(
                buffer.as_mut_ptr().cast(),
                attribute_count,
                0,
                &mut size,
            )
        };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            buffer,
            initialized: true,
        })
    }

    fn raw(&mut self) -> LPPROC_THREAD_ATTRIBUTE_LIST {
        self.buffer.as_mut_ptr().cast()
    }
}

impl Drop for AttributeList {
    fn drop(&mut self) {
        if self.initialized {
            // SAFETY: the list was successfully initialized above and has not
            // been deleted yet; the buffer stays alive until after this call.
            unsafe {
                DeleteProcThreadAttributeList(self.buffer.as_mut_ptr().cast());
            }
        }
    }
}

fn wide_null(text: &str) -> Vec<u16> {
    text.encode_utf16().chain(std::iter::once(0)).collect()
}

fn wide_os_null(text: &OsStr) -> Vec<u16> {
    text.encode_wide().chain(std::iter::once(0)).collect()
}

/// Append one argument quoted with the standard Windows C runtime /
/// `CommandLineToArgvW` rules (backslashes before a quote and trailing
/// backslashes are doubled).
fn quote_windows_arg(out: &mut Vec<u16>, arg: &str) {
    let quote = b'"' as u16;
    if arg.is_empty() {
        out.push(quote);
        out.push(quote);
        return;
    }
    let needs_quotes = arg.chars().any(|ch| matches!(ch, ' ' | '\t' | '"'));
    if !needs_quotes {
        out.extend(arg.encode_utf16());
        return;
    }
    out.push(quote);
    let mut backslashes = 0usize;
    for ch in arg.chars() {
        match ch {
            '\\' => {
                backslashes += 1;
                out.push(b'\\' as u16);
            }
            '"' => {
                // 2 * backslashes + 1 backslashes before the escaped quote.
                for _ in 0..=backslashes {
                    out.push(b'\\' as u16);
                }
                out.push(quote);
                backslashes = 0;
            }
            other => {
                backslashes = 0;
                let mut units = [0u16; 2];
                for unit in other.encode_utf16(&mut units).iter() {
                    out.push(*unit);
                }
            }
        }
    }
    for _ in 0..backslashes {
        out.push(b'\\' as u16);
    }
    out.push(quote);
}

/// Build the mutable, NUL-terminated UTF-16 command line. The program is the
/// first token, so `CreateProcessW` resolves it through the standard
/// executable search order when `lpApplicationName` is null.
fn build_command_line(program: &str, args: &[String]) -> Result<Vec<u16>, SupervisorError> {
    let mut line: Vec<u16> = Vec::new();
    quote_windows_arg(&mut line, program);
    for arg in args {
        line.push(b' ' as u16);
        quote_windows_arg(&mut line, arg);
    }
    if line.len() + 1 > 32_767 {
        return Err(SupervisorError::SpawnFailed(format!(
            "command line is {} UTF-16 code units; the Windows limit is 32767 including the terminator",
            line.len() + 1
        )));
    }
    line.push(0);
    Ok(line)
}

/// Resolve and validate the working directory. `CreateProcessW` needs a full
/// path; relative specifications resolve against the supervisor's cwd.
fn resolve_working_dir(dir: Option<&Path>) -> Result<Option<Vec<u16>>, SupervisorError> {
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
    Ok(Some(wide_os_null(absolute.as_os_str())))
}

/// Build the UTF-16 environment block (sorted case-insensitively by name,
/// double-NUL-terminated). Returns `None` when the child can inherit the
/// supervisor's environment unchanged.
fn build_environment_block(command: &ProcessCommand) -> Option<Vec<u16>> {
    if command.env.is_empty() && !command.clear_env {
        return None;
    }
    // key = upper-cased name (sort key), value = (UTF-16 name, UTF-16 value).
    let mut entries: BTreeMap<String, (Vec<u16>, Vec<u16>)> = BTreeMap::new();
    if !command.clear_env {
        for (name, value) in std::env::vars_os() {
            let key = name.to_string_lossy().to_uppercase();
            // Skip empty / hidden per-drive entries; Windows rejects names with '='.
            if key.is_empty() || key.contains('=') {
                continue;
            }
            entries.insert(
                key,
                (name.encode_wide().collect(), value.encode_wide().collect()),
            );
        }
    }
    for (name, value) in &command.env {
        entries.insert(
            name.to_uppercase(),
            (
                name.encode_utf16().collect(),
                value.encode_utf16().collect(),
            ),
        );
    }
    let mut block: Vec<u16> = Vec::new();
    for (_, (name, value)) in entries {
        block.extend(name);
        block.push(b'=' as u16);
        block.extend(value);
        block.push(0);
    }
    if block.is_empty() {
        // An empty environment block is one extra terminator (two NULs total).
        block.push(0);
    }
    block.push(0);
    Some(block)
}

/// Open the `NUL` device as an inheritable read/write handle for
/// stdin/stdout/stderr. It is the only handle the child inherits.
fn create_nul_handle() -> Result<OwnedHandle, SupervisorError> {
    let name = wide_null("NUL");
    let attributes = SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: std::ptr::null_mut(),
        bInheritHandle: 1,
    };
    // SAFETY: `name` is a valid NUL-terminated UTF-16 literal, `attributes` is a
    // valid SECURITY_ATTRIBUTES for the duration of the call, and the returned
    // handle is checked and immediately owned by `OwnedHandle`.
    let raw = unsafe {
        CreateFileW(
            name.as_ptr(),
            GENERIC_READ | GENERIC_WRITE,
            FILE_SHARE_READ | FILE_SHARE_WRITE,
            &attributes,
            OPEN_EXISTING,
            FILE_ATTRIBUTE_NORMAL,
            std::ptr::null_mut(),
        )
    };
    OwnedHandle::from_owned(raw).ok_or_else(|| {
        SupervisorError::SpawnFailed(format!(
            "CreateFileW(NUL) failed: {}",
            io::Error::last_os_error()
        ))
    })
}

fn wait_handle(handle: HANDLE, timeout_ms: u32) -> u32 {
    // SAFETY: callers pass only handles owned by this module (job or root
    // process handles) that stay valid for the duration of the call.
    unsafe { WaitForSingleObject(handle, timeout_ms) }
}

/// Clamp a caller timeout so `INFINITE` (u32::MAX) is never requested by
/// accident; u32::MAX - 1 ms is roughly 49 days.
fn clamp_wait_ms(timeout_ms: u64) -> u32 {
    timeout_ms.min(u32::MAX as u64 - 1) as u32
}

/// One spawned job scope: the job handle, the root process handle and the
/// positive exit evidence once confirmed.
#[derive(Debug)]
pub(crate) struct PlatformProcess {
    pid: u32,
    job: OwnedHandle,
    process: OwnedHandle,
    confirmed_exit: Option<ExitEvidence>,
}

impl PlatformProcess {
    pub(crate) fn spawn(command: &ProcessCommand) -> Result<Self, SupervisorError> {
        let cwd_wide = resolve_working_dir(command.working_dir.as_deref())?;
        let env_block = build_environment_block(command);
        let mut cmdline = build_command_line(&command.program, &command.args)?;

        // 1. Unnamed job object owned by this scope.
        // SAFETY: a null SECURITY_ATTRIBUTES pointer requests default security;
        // a null name creates an anonymous job. The returned handle is owned
        // immediately or reported as an error.
        let job_raw = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
        let job = OwnedHandle::from_owned(job_raw)
            .ok_or_else(|| spawn_failed("CreateJobObjectW", io::Error::last_os_error()))?;

        // 2. KILL_ON_JOB_CLOSE: closing the last job handle kills every process
        //    still in the job. BREAKAWAY_OK / SILENT_BREAKAWAY_OK are
        //    deliberately NOT set, so child processes cannot break away.
        let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
        limits.BasicLimitInformation.LimitFlags =
            JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE | JOB_OBJECT_LIMIT_DIE_ON_UNHANDLED_EXCEPTION;
        // SAFETY: `job` is a valid job handle and `limits` is a fully initialized
        // JOBOBJECT_EXTENDED_LIMIT_INFORMATION whose size/class match.
        let ok = unsafe {
            SetInformationJobObject(
                job.raw(),
                JobObjectExtendedLimitInformation,
                std::ptr::from_ref(&limits).cast(),
                size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
            )
        };
        if ok == 0 {
            return Err(spawn_failed(
                "SetInformationJobObject(JobObjectExtendedLimitInformation)",
                io::Error::last_os_error(),
            ));
        }

        // 3. NUL standard handles + an inheritance list containing only that
        //    handle, so nothing else inheritable leaks to the child.
        let nul = create_nul_handle()?;
        let mut inherited: [HANDLE; 1] = [nul.raw()];
        let mut attributes = AttributeList::new(1)
            .map_err(|error| spawn_failed("InitializeProcThreadAttributeList", error))?;
        // SAFETY: `attributes` is an initialized list with room for one
        // attribute; `inherited` is a one-element HANDLE array that outlives
        // CreateProcessW; `PROC_THREAD_ATTRIBUTE_HANDLE_LIST` expects a pointer to
        // an array of handles and a byte size of 1 * sizeof(HANDLE).
        let ok = unsafe {
            UpdateProcThreadAttribute(
                attributes.raw(),
                0,
                PROC_THREAD_ATTRIBUTE_HANDLE_LIST as usize,
                inherited.as_mut_ptr().cast(),
                size_of::<HANDLE>(),
                std::ptr::null_mut(),
                std::ptr::null(),
            )
        };
        if ok == 0 {
            return Err(spawn_failed(
                "UpdateProcThreadAttribute(PROC_THREAD_ATTRIBUTE_HANDLE_LIST)",
                io::Error::last_os_error(),
            ));
        }

        let mut startup = STARTUPINFOEXW::default();
        startup.StartupInfo.cb = size_of::<STARTUPINFOEXW>() as u32;
        startup.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
        startup.StartupInfo.hStdInput = nul.raw();
        startup.StartupInfo.hStdOutput = nul.raw();
        startup.StartupInfo.hStdError = nul.raw();
        startup.lpAttributeList = attributes.raw();

        // 4. CREATE_SUSPENDED keeps the child from running (and from creating
        //    descendants) until it has been assigned to the job.
        let mut flags = CREATE_SUSPENDED | CREATE_NO_WINDOW | EXTENDED_STARTUPINFO_PRESENT;
        let env_ptr: *const c_void = match &env_block {
            Some(block) => {
                flags |= CREATE_UNICODE_ENVIRONMENT;
                block.as_ptr().cast()
            }
            None => std::ptr::null(),
        };
        let cwd_ptr: *const u16 = cwd_wide
            .as_ref()
            .map_or(std::ptr::null(), |wide| wide.as_ptr());

        let mut info = PROCESS_INFORMATION::default();
        // SAFETY: every pointer is valid for the duration of the call:
        // * `cmdline` is a mutable, NUL-terminated UTF-16 buffer,
        // * `env_ptr` (if set) is a sorted, double-NUL-terminated UTF-16 block,
        // * `cwd_ptr` (if set) is a NUL-terminated UTF-16 full path,
        // * `startup` is a valid STARTUPINFOEXW whose attribute list limits
        //   inheritance to the NUL handle owned by `nul` (alive through the call),
        // * `info` is a valid out parameter. Both returned handles are wrapped in
        //   OwnedHandle immediately below, before any other fallible step.
        let ok = unsafe {
            CreateProcessW(
                std::ptr::null(),
                cmdline.as_mut_ptr(),
                std::ptr::null(),
                std::ptr::null(),
                1,
                flags,
                env_ptr,
                cwd_ptr,
                std::ptr::from_ref(&startup).cast::<STARTUPINFOW>(),
                &mut info,
            )
        };
        if ok == 0 {
            return Err(spawn_failed(
                &format!("CreateProcessW({:?})", command.program),
                io::Error::last_os_error(),
            ));
        }
        // CreateProcessW succeeded: both handles are valid and owned from here on.
        let process = OwnedHandle(info.hProcess);
        let thread = OwnedHandle(info.hThread);

        // 5. Assign the still-suspended process to the job. On failure, kill it
        //    explicitly: it is not in the job yet, so closing the job would not
        //    reach it.
        // SAFETY: `job` is a valid job handle and `process` is the live child
        // handle returned by CreateProcessW; the child is suspended.
        let ok = unsafe { AssignProcessToJobObject(job.raw(), process.raw()) };
        if ok == 0 {
            let error = io::Error::last_os_error();
            // SAFETY: `process` is a live, owned, still-suspended process handle.
            unsafe {
                TerminateProcess(process.raw(), TERMINATED_EXIT_CODE);
                WaitForSingleObject(process.raw(), 2_000);
            }
            return Err(spawn_failed("AssignProcessToJobObject", error));
        }

        // 6. Only now let the root run. ResumeThread returns the previous
        //    suspend count, or u32::MAX on failure.
        // SAFETY: `thread` is the valid primary-thread handle of the suspended child.
        let previous_suspend_count = unsafe { ResumeThread(thread.raw()) };
        if previous_suspend_count == u32::MAX {
            let error = io::Error::last_os_error();
            // The child is still suspended and now in the job; terminate it and
            // wait briefly before the owned handles/job are closed.
            // SAFETY: `process` is a valid process handle owned by this scope.
            unsafe {
                TerminateProcess(process.raw(), TERMINATED_EXIT_CODE);
                WaitForSingleObject(process.raw(), 2_000);
            }
            return Err(spawn_failed("ResumeThread", error));
        }
        // The primary-thread handle is no longer needed; the NUL handle stays in
        // `startup` only as a copy of the child's inherited handle. Closing the
        // parent's copies now is safe.
        drop(thread);
        drop(nul);

        Ok(Self {
            pid: info.dwProcessId,
            job,
            process,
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

    /// Kernel job accounting: number of processes currently assigned to the job.
    pub(crate) fn active_process_count(&self) -> Result<u32, SupervisorError> {
        if self.is_confirmed_empty() {
            return Ok(0);
        }
        let mut accounting = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
        // SAFETY: `job` is a valid job handle; `accounting` is a correctly sized,
        // writable out buffer matching JobObjectBasicAccountingInformation, and a
        // null return-length pointer is permitted.
        let ok = unsafe {
            QueryInformationJobObject(
                self.job.raw(),
                JobObjectBasicAccountingInformation,
                std::ptr::from_mut(&mut accounting).cast(),
                size_of::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>() as u32,
                std::ptr::null_mut(),
            )
        };
        if ok == 0 {
            return Err(SupervisorError::ConfirmationFailed(format!(
                "QueryInformationJobObject(JobObjectBasicAccountingInformation, pid {}) failed: {}",
                self.pid,
                io::Error::last_os_error()
            )));
        }
        Ok(accounting.ActiveProcesses)
    }

    /// Build positive evidence only after job accounting reports zero active
    /// processes and the root's exit code can be read.
    fn exit_evidence(&self, prefix: &str) -> Result<ExitEvidence, SupervisorError> {
        let active = self.active_process_count()?;
        if active != 0 {
            return Err(SupervisorError::ConfirmationFailed(format!(
                "job scope for root pid {} still reports {active} active process(es); exit is NOT confirmed",
                self.pid
            )));
        }
        let mut exit_code: u32 = 0;
        // SAFETY: `process` is a valid process handle owned by this scope and
        // `exit_code` is a valid writable u32 out parameter.
        let ok = unsafe { GetExitCodeProcess(self.process.raw(), &mut exit_code) };
        if ok == 0 {
            return Err(SupervisorError::ConfirmationFailed(format!(
                "GetExitCodeProcess(pid {}) failed: {}",
                self.pid,
                io::Error::last_os_error()
            )));
        }
        Ok(ExitEvidence {
            confirmed: true,
            pid: self.pid,
            exit_code: Some(exit_code as i32),
            detail: format!(
                "{prefix}; Windows Job Object reports active_processes=0, root pid {} exited with code {exit_code}",
                self.pid
            ),
        })
    }

    pub(crate) fn try_wait(&mut self) -> Result<Option<ExitEvidence>, SupervisorError> {
        if let Some(evidence) = &self.confirmed_exit {
            return Ok(Some(evidence.clone()));
        }
        match wait_handle(self.job.raw(), 0) {
            WAIT_OBJECT_0 => {
                let evidence =
                    self.exit_evidence("natural exit observed: whole job scope is empty")?;
                self.confirmed_exit = Some(evidence.clone());
                Ok(Some(evidence))
            }
            WAIT_TIMEOUT => {
                // Root gone but descendants still alive: a job's background
                // children are part of the scope, so terminate them and report
                // exit only once the job signals empty.
                if wait_handle(self.process.raw(), 0) == WAIT_OBJECT_0 {
                    // SAFETY: `job` is a valid job handle; TerminateJobObject only
                    // affects processes assigned to this job.
                    let ok = unsafe { TerminateJobObject(self.job.raw(), TERMINATED_EXIT_CODE) };
                    if ok == 0 {
                        let error = io::Error::last_os_error();
                        if wait_handle(self.job.raw(), 0) != WAIT_OBJECT_0 {
                            return Err(SupervisorError::ConfirmationFailed(format!(
                                "root pid {} exited but TerminateJobObject for lingering descendants failed: {error}",
                                self.pid
                            )));
                        }
                    }
                    if wait_handle(self.job.raw(), 0) == WAIT_OBJECT_0 {
                        let evidence = self.exit_evidence(
                            "root exited naturally; lingering descendants were terminated",
                        )?;
                        self.confirmed_exit = Some(evidence.clone());
                        return Ok(Some(evidence));
                    }
                }
                Ok(None)
            }
            WAIT_FAILED => Err(SupervisorError::ConfirmationFailed(format!(
                "WaitForSingleObject(job object, root pid {}) failed: {}",
                self.pid,
                io::Error::last_os_error()
            ))),
            other => Err(SupervisorError::ConfirmationFailed(format!(
                "unexpected wait result {other} while observing job object for root pid {}",
                self.pid
            ))),
        }
    }

    pub(crate) fn terminate_and_confirm(
        &mut self,
        timeout_ms: u64,
    ) -> Result<ExitEvidence, SupervisorError> {
        if let Some(evidence) = &self.confirmed_exit {
            return Ok(evidence.clone());
        }
        // SAFETY: `job` is a valid job handle; TerminateJobObject terminates every
        // process assigned to this job (root and all descendants) with the given
        // exit code and sets the job's active process count on the way to zero.
        let ok = unsafe { TerminateJobObject(self.job.raw(), TERMINATED_EXIT_CODE) };
        if ok == 0 {
            let error = io::Error::last_os_error();
            // A failed call is only acceptable if the job is positively empty.
            if wait_handle(self.job.raw(), 0) != WAIT_OBJECT_0 {
                return Err(SupervisorError::ConfirmationFailed(format!(
                    "TerminateJobObject(root pid {}) failed: {error}; exit is NOT confirmed",
                    self.pid
                )));
            }
        }
        match wait_handle(self.job.raw(), clamp_wait_ms(timeout_ms)) {
            WAIT_OBJECT_0 => {
                let evidence = self.exit_evidence("termination confirmed by job accounting")?;
                self.confirmed_exit = Some(evidence.clone());
                Ok(evidence)
            }
            WAIT_TIMEOUT => Err(SupervisorError::ConfirmationTimeout {
                timeout_ms,
                detail: format!(
                    "Windows Job Object for root pid {} still has active processes after TerminateJobObject; exit is NOT confirmed",
                    self.pid
                ),
            }),
            WAIT_FAILED => Err(SupervisorError::ConfirmationFailed(format!(
                "WaitForSingleObject(job object, root pid {}) failed: {}",
                self.pid,
                io::Error::last_os_error()
            ))),
            other => Err(SupervisorError::ConfirmationFailed(format!(
                "unexpected wait result {other} while confirming termination of root pid {}",
                self.pid
            ))),
        }
    }

    /// Best-effort termination request used when the supervisor is dropped.
    pub(crate) fn request_terminate(&mut self) {
        if self.confirmed_exit.is_none() {
            // SAFETY: `job` is a valid job handle and only this job's processes
            // are affected; the result is intentionally ignored during cleanup.
            unsafe {
                TerminateJobObject(self.job.raw(), TERMINATED_EXIT_CODE);
            }
        }
    }
}

impl Drop for PlatformProcess {
    fn drop(&mut self) {
        if self.confirmed_exit.is_none() {
            // Request termination, then wait a bounded time for the job to become
            // empty. Even if the wait expires, closing the last job handle below
            // triggers KILL_ON_JOB_CLOSE, so descendants are not leaked running.
            // SAFETY: `job` is a valid job handle; both calls only act on this job.
            unsafe {
                TerminateJobObject(self.job.raw(), TERMINATED_EXIT_CODE);
                WaitForSingleObject(self.job.raw(), clamp_wait_ms(DEFAULT_DROP_WAIT_MS));
            }
        }
        // `process` and `job` are closed next by OwnedHandle::drop.
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn quoted(arg: &str) -> String {
        let mut out = Vec::new();
        quote_windows_arg(&mut out, arg);
        String::from_utf16(&out).expect("quoting produces valid UTF-16")
    }

    fn utf16_string(units: &[u16]) -> String {
        String::from_utf16(units).expect("valid UTF-16")
    }

    #[test]
    fn quotes_arguments_like_the_windows_c_runtime() {
        // No whitespace or quotes: passed through unchanged.
        assert_eq!(quoted("plain"), "plain");
        assert_eq!(quoted(r"C:\dir\file.txt"), r"C:\dir\file.txt");
        // Whitespace or quotes: wrapped, embedded quotes escaped with backslashes.
        assert_eq!(quoted("two words"), r#""two words""#);
        assert_eq!(quoted(""), r#""""#);
        assert_eq!(quoted("a\"b"), r#""a\"b""#);
        // Backslashes are doubled before an escaped quote and before the closing quote.
        assert_eq!(quoted("a\\\"b"), r#""a\\\"b""#);
        assert_eq!(quoted("trailing space\\"), r#""trailing space\\""#);
        assert_eq!(quoted("trailing\\"), r"trailing\");
    }

    #[test]
    fn builds_a_nul_terminated_command_line_and_rejects_overlong_ones() {
        let args = vec!["/D".to_string(), "/C".to_string(), "exit 7".to_string()];
        let line = build_command_line("cmd.exe", &args).unwrap();
        assert_eq!(line.last(), Some(&0));
        assert_eq!(
            utf16_string(&line[..line.len() - 1]),
            r#"cmd.exe /D /C "exit 7""#
        );
        let too_long = vec!["x".repeat(40_000)];
        match build_command_line("prog", &too_long) {
            Err(SupervisorError::SpawnFailed(message)) => {
                assert!(message.contains("32767"), "{message}");
            }
            other => panic!("expected SpawnFailed for an overlong command line, got {other:?}"),
        }
    }

    #[test]
    fn clear_env_block_contains_only_the_overlay_sorted_and_double_nul_terminated() {
        let command = ProcessCommand::new("prog")
            .env_clear()
            .env("B_KEY", "two")
            .env("A_KEY", "one");
        let block = build_environment_block(&command).expect("clear_env always builds a block");
        let entries: Vec<String> = block
            .split(|unit| *unit == 0)
            .filter(|entry| !entry.is_empty())
            .map(utf16_string)
            .collect();
        assert_eq!(
            entries,
            vec!["A_KEY=one".to_string(), "B_KEY=two".to_string()]
        );
        assert!(
            block.ends_with(&[0, 0]),
            "environment block must end with two NULs"
        );

        // An overlay without clear_env keeps inherited variables and overrides the named one.
        let overlay = ProcessCommand::new("prog").env("PA_PROCESS_SUPERVISOR_UNIT_TEST", "set");
        let block = build_environment_block(&overlay).expect("overlay builds a block");
        let entries: Vec<String> = block
            .split(|unit| *unit == 0)
            .filter(|entry| !entry.is_empty())
            .map(utf16_string)
            .collect();
        assert!(entries
            .iter()
            .any(|entry| entry == "PA_PROCESS_SUPERVISOR_UNIT_TEST=set"));
        assert!(
            entries.len() > 1 || std::env::vars_os().next().is_none(),
            "inherited environment entries should remain in the overlay block"
        );
        // No overlay and no clear_env: inherit the parent's environment unchanged.
        assert!(build_environment_block(&ProcessCommand::new("prog")).is_none());
    }
}
