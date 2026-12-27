//! Isolation mode reporting and platform-neutral parsing helpers for
//! [`super::OsProcessSupervisor`].
//!
//! Only [`IsolationMode`] is public API. The remaining helpers are pure
//! functions (string/path parsing and scope-name sanitization) shared by the
//! Linux cgroup v2 backend and its cross-platform unit tests; they perform no
//! I/O and are compiled on every target so their tests also run on Windows.
#![cfg_attr(not(target_os = "linux"), allow(dead_code))]

use std::path::PathBuf;

/// The OS isolation mechanism a supervisor actually uses.
///
/// This is an honest capability report, not a request. On Linux the supervisor
/// probes cgroup v2 usability when it is constructed; if the delegated root is
/// missing, not a unified cgroup v2 hierarchy, not writable, or lacks
/// `cgroup.kill`, the supervisor reports [`IsolationMode::ProcessGroupFallback`]
/// and never claims cgroup isolation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IsolationMode {
    /// Windows Job Object per attempt (`KILL_ON_JOB_CLOSE`, no breakaway).
    WindowsJobObject,
    /// Linux cgroup v2 per-attempt subtree: the child moves itself into its
    /// scope before `exec`, cancellation writes `cgroup.kill`, and exit is
    /// confirmed only after `cgroup.events` reports `populated 0` and the root
    /// was reaped. Descendants cannot escape by `setsid` or double-fork.
    CgroupV2,
    /// Unix process-group fallback: `process_group(0)`, `kill(-pgid, SIGKILL)`,
    /// `kill(-pgid, 0) == ESRCH` confirmation. **Not cgroup isolation**: a
    /// descendant that calls `setsid`/double-forks escapes the scope. Used on
    /// non-Linux Unix targets and on Linux whenever cgroup v2 is unavailable
    /// or explicitly disabled via [`super::OsProcessSupervisor::with_process_group_fallback`].
    ProcessGroupFallback,
}

impl IsolationMode {
    /// Stable lowercase name suitable for logs, status payloads and tests.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WindowsJobObject => "windows-job-object",
            Self::CgroupV2 => "linux-cgroup-v2",
            Self::ProcessGroupFallback => "unix-process-group-fallback",
        }
    }

    /// `true` only for [`IsolationMode::CgroupV2`].
    pub const fn is_cgroup_v2(self) -> bool {
        matches!(self, Self::CgroupV2)
    }

    /// `true` only for [`IsolationMode::ProcessGroupFallback`].
    pub const fn is_process_group_fallback(self) -> bool {
        matches!(self, Self::ProcessGroupFallback)
    }
}

/// Directory-name prefix of every per-attempt Linux cgroup scope created by
/// this crate. Treated as owned only under the configured delegated root.
pub(crate) const WORKER_SCOPE_PREFIX: &str = "pa-w-";
/// Maximum bytes kept from one sanitized job/attempt identifier.
pub(crate) const MAX_SCOPE_ID_BYTES: usize = 32;

/// Map an arbitrary job/attempt identifier to one safe path component.
///
/// Only ASCII `[A-Za-z0-9_-]` is kept; every other byte (including `/`, `\\`,
/// `..`, NUL and non-ASCII bytes) becomes `_`. The empty result becomes `_`
/// and the result is at most `max_len` bytes. Callers must still keep the
/// final scope name short enough for a single path component.
pub(crate) fn sanitize_scope_component(raw: &str, max_len: usize) -> String {
    let mut out = String::new();
    for byte in raw.bytes() {
        if out.len() >= max_len {
            break;
        }
        let safe = byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_';
        out.push(if safe { byte as char } else { '_' });
    }
    if out.is_empty() {
        out.push('_');
    }
    out
}

/// Build the unique directory name of one per-attempt Linux cgroup scope.
///
/// Layout: `pa-w-<owner_pid>-<sequence>-<random_hex>-<job>-<attempt>`. The
/// owner pid and sequence let startup cleanup decide whether a leftover scope
/// can belong to a live supervisor, while the sanitized identifiers make the
/// directory human-readable. `sequence` and `random` are formatted in hex.
pub(crate) fn scope_dir_name(
    job_id: &str,
    attempt_id: &str,
    owner_pid: u32,
    sequence: u64,
    random: u64,
) -> String {
    let job = sanitize_scope_component(job_id, MAX_SCOPE_ID_BYTES);
    let attempt = sanitize_scope_component(attempt_id, MAX_SCOPE_ID_BYTES);
    format!("{WORKER_SCOPE_PREFIX}{owner_pid}-{sequence:x}-{random:016x}-{job}-{attempt}")
}

/// Parse the owning supervisor pid out of a scope directory name, returning
/// `None` unless the name has the exact worker layout with a numeric pid.
pub(crate) fn parse_scope_owner_pid(name: &str) -> Option<u32> {
    if name.len() > 255 {
        return None;
    }
    let rest = name.strip_prefix(WORKER_SCOPE_PREFIX)?;
    // Sanitized job/attempt identifiers may themselves contain '-', so only
    // the fixed leading fields are delimited by position; the tail must still
    // contain the separator between the two non-empty identifier fields.
    let (pid, rest) = rest.split_once('-')?;
    let (sequence, rest) = rest.split_once('-')?;
    let (random, tail) = rest.split_once('-')?;
    let (job, attempt) = tail.split_once('-')?;
    if pid.is_empty()
        || pid.len() > 10
        || !pid.bytes().all(|b| b.is_ascii_digit())
        || sequence.is_empty()
        || sequence.len() > 16
        || !sequence.bytes().all(|b| b.is_ascii_hexdigit())
        || random.len() != 16
        || !random.bytes().all(|b| b.is_ascii_hexdigit())
        || job.is_empty()
        || attempt.is_empty()
    {
        return None;
    }
    if !tail
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    {
        return None;
    }
    pid.parse::<u32>().ok().filter(|pid| *pid != 0)
}

/// Whether `name` is a single safe worker scope component: `pa-w-` layout with
/// sanitized ASCII job/attempt fields and no path separators or `.`/`..`.
pub(crate) fn is_worker_scope_name(name: &str) -> bool {
    parse_scope_owner_pid(name).is_some()
}

/// Parse `cgroup.events` and return the `populated` flag.
///
/// Returns `None` for malformed or truncated content so callers never treat
/// unreadable kernel state as `populated 0`.
pub(crate) fn parse_cgroup_events_populated(text: &str) -> Option<bool> {
    let mut populated = None;
    for line in text.lines() {
        let mut fields = line.split_whitespace();
        let Some(key) = fields.next() else {
            continue;
        };
        if key != "populated" {
            continue;
        }
        let value = fields.next()?;
        if fields.next().is_some() || populated.is_some() {
            return None;
        }
        populated = Some(match value {
            "0" => false,
            "1" => true,
            _ => return None,
        });
    }
    populated
}

/// Parse the pid list in `cgroup.procs`: one positive decimal pid per non-empty
/// line. Blank lines are ignored; any other shape is an error.
pub(crate) fn parse_cgroup_procs(text: &str) -> Result<Vec<u32>, String> {
    let mut pids = Vec::new();
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let pid = trimmed
            .parse::<u32>()
            .map_err(|_| format!("invalid pid entry {trimmed:?} in cgroup.procs"))?;
        if pid == 0 {
            return Err("pid 0 in cgroup.procs".to_string());
        }
        pids.push(pid);
    }
    Ok(pids)
}

/// Decode the octal escapes (`\\040`, `\\011`, `\\012`, `\\134`, ...) used by
/// `/proc/self/mountinfo` for path fields.
pub(crate) fn decode_mountinfo_path(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'\\' && index + 3 < bytes.len() {
            let digits = &bytes[index + 1..index + 4];
            if digits.iter().all(|digit| (b'0'..=b'7').contains(digit)) {
                let value =
                    ((digits[0] - b'0') << 6) | ((digits[1] - b'0') << 3) | (digits[2] - b'0');
                out.push(value);
                index += 4;
                continue;
            }
        }
        out.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Find the first `cgroup2` mount in `/proc/self/mountinfo` content and return
/// its (unescaped) mount point. A `cgroup` (v1) or `cgroup2` only as a source
/// path is ignored; the filesystem type field after the ` - ` separator decides.
pub(crate) fn parse_cgroup2_mountinfo(text: &str) -> Option<PathBuf> {
    for line in text.lines() {
        let mut fields = line.split(' ');
        let _mount_id = fields.next()?;
        let _parent_id = fields.next()?;
        let _major_minor = fields.next()?;
        let _root = fields.next()?;
        let mount_point = fields.next()?;
        // Optional fields are terminated by a single `-` field.
        let mut separator = fields.next()?;
        while separator != "-" {
            separator = fields.next()?;
        }
        let fs_type = fields.next()?;
        if fs_type == "cgroup2" {
            return Some(PathBuf::from(decode_mountinfo_path(mount_point)));
        }
    }
    None
}

/// Parse the cgroup v2 path of the current process from `/proc/self/cgroup`.
///
/// The unified hierarchy line is `0::<path>`; returns `<path>` (always absolute,
/// `/` for the root cgroup) or `None` when no unified entry exists.
pub(crate) fn parse_self_cgroup_v2(text: &str) -> Option<String> {
    for line in text.lines() {
        let mut fields = line.splitn(3, ':');
        let hierarchy = fields.next()?;
        let controllers = fields.next()?;
        let path = fields.next()?;
        if hierarchy == "0" && controllers.is_empty() && path.starts_with('/') {
            return Some(path.to_string());
        }
    }
    None
}

/// Lowest common ancestor of two absolute cgroup paths, normalized as `/a/b`.
pub(crate) fn common_ancestor_cgroup_path(first: &str, second: &str) -> String {
    let first_parts: Vec<&str> = first.split('/').filter(|part| !part.is_empty()).collect();
    let second_parts: Vec<&str> = second.split('/').filter(|part| !part.is_empty()).collect();
    let common: Vec<&str> = first_parts
        .iter()
        .zip(second_parts.iter())
        .take_while(|(left, right)| left == right)
        .map(|(part, _)| *part)
        .collect();
    if common.is_empty() {
        "/".to_string()
    } else {
        format!("/{}", common.join("/"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn isolation_mode_names_are_stable_and_honest() {
        assert_eq!(
            IsolationMode::WindowsJobObject.as_str(),
            "windows-job-object"
        );
        assert_eq!(IsolationMode::CgroupV2.as_str(), "linux-cgroup-v2");
        assert_eq!(
            IsolationMode::ProcessGroupFallback.as_str(),
            "unix-process-group-fallback"
        );
        assert!(IsolationMode::CgroupV2.is_cgroup_v2());
        assert!(!IsolationMode::CgroupV2.is_process_group_fallback());
        assert!(!IsolationMode::ProcessGroupFallback.is_cgroup_v2());
        assert!(IsolationMode::ProcessGroupFallback.is_process_group_fallback());
        assert!(!IsolationMode::WindowsJobObject.is_cgroup_v2());
        assert!(!IsolationMode::WindowsJobObject.is_process_group_fallback());
    }

    #[test]
    fn scope_components_strip_traversal_separators_and_non_ascii() {
        for raw in [
            "../evil",
            "..",
            ".",
            "a/b/c",
            "a\\\\b",
            "a\0b",
            "任务/../尝试",
            "",
        ] {
            let sanitized = sanitize_scope_component(raw, MAX_SCOPE_ID_BYTES);
            assert!(!sanitized.is_empty());
            assert!(sanitized.len() <= MAX_SCOPE_ID_BYTES);
            assert!(
                sanitized
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
                "unsafe sanitized component {sanitized:?} from {raw:?}"
            );
            assert!(!sanitized.contains("/") && !sanitized.contains('\0'));
        }
        assert_eq!(sanitize_scope_component("../evil", 32), "___evil");
        assert_eq!(sanitize_scope_component("..", 32), "__");
        assert_eq!(sanitize_scope_component("", 32), "_");
        assert_eq!(sanitize_scope_component("job-1_a", 32), "job-1_a");
        let long = "x".repeat(100);
        assert_eq!(sanitize_scope_component(&long, 8), "xxxxxxxx");
    }

    #[test]
    fn scope_names_round_trip_and_reject_foreign_layouts() {
        let hyphenated = scope_dir_name("job-with-many-parts", "attempt-with-parts", 77, 2, 1);
        assert_eq!(parse_scope_owner_pid(&hyphenated), Some(77), "{hyphenated}");
        assert!(is_worker_scope_name(&hyphenated), "{hyphenated}");
        let name = scope_dir_name("job/../1", "attempt:1", 4321, 0x1a, 0xdead_beef_0bad_f00d);
        assert!(name.starts_with("pa-w-4321-1a-"));
        assert!(is_worker_scope_name(&name), "{name}");
        assert_eq!(parse_scope_owner_pid(&name), Some(4321));
        assert!(!name.contains('/') && !name.contains(".."));
        assert!(name.len() <= WORKER_SCOPE_PREFIX.len() + 10 + 1 + 16 + 1 + 16 + 1 + 32 + 1 + 32);

        for foreign in [
            "",
            "pa-w-",
            "other-4321-1a-0000000000000000-job-attempt",
            "pa-w-0-1a-0000000000000000-job-attempt",
            "pa-w-4321-1a-0000000000000000-job",
            "pa-w-4321-xyz-0000000000000000-job-attempt",
            "pa-w-4321-1a-0000000000000000-job-attempt/../../x",
            "pa-w-4321-1a-0000000000000000-job-attempt\0",
            "pa-w-4321-1a-0000000000000000-job-..",
            "../pa-w-4321-1a-0000000000000000-job-attempt",
        ] {
            assert!(
                !is_worker_scope_name(foreign),
                "accepted foreign name {foreign:?}"
            );
            assert_eq!(parse_scope_owner_pid(foreign), None, "{foreign:?}");
        }
    }

    #[test]
    fn cgroup_events_parser_only_accepts_explicit_populated_flag() {
        assert_eq!(
            parse_cgroup_events_populated("populated 0\nfrozen 0\n"),
            Some(false)
        );
        assert_eq!(
            parse_cgroup_events_populated("frozen 1\npopulated 1\n"),
            Some(true)
        );
        assert_eq!(parse_cgroup_events_populated(""), None);
        assert_eq!(parse_cgroup_events_populated("frozen 0\n"), None);
        assert_eq!(parse_cgroup_events_populated("populated 2\n"), None);
        assert_eq!(parse_cgroup_events_populated("populated 0 extra\n"), None);
        assert_eq!(
            parse_cgroup_events_populated("populated 0\npopulated 1\n"),
            None
        );
    }

    #[test]
    fn cgroup_procs_parser_handles_pid_lists_and_rejects_garbage() {
        assert_eq!(parse_cgroup_procs(""), Ok(vec![]));
        assert_eq!(parse_cgroup_procs("1\n"), Ok(vec![1]));
        assert_eq!(parse_cgroup_procs(" 42 \n\n1337\n"), Ok(vec![42, 1337]));
        assert!(parse_cgroup_procs("42\nnot-a-pid\n").is_err());
        assert!(parse_cgroup_procs("0\n").is_err());
        assert!(parse_cgroup_procs("-5\n").is_err());
    }

    #[test]
    fn mountinfo_parser_finds_cgroup2_mount_and_unescapes_paths() {
        let sample = concat!(
            "22 1 0:21 / /proc rw,nosuid,nodev,noexec,relatime shared:5 - proc proc rw\n",
            "23 1 0:22 / /sys rw,nosuid,nodev,noexec,relatime shared:6 - sysfs sysfs rw\n",
            "26 23 0:25 / /sys/fs/cgroup rw,nosuid,nodev,noexec,relatime shared:9 - cgroup2 cgroup2 rw,nsdelegate,memory_recursiveprot\n",
        );
        assert_eq!(
            parse_cgroup2_mountinfo(sample),
            Some(PathBuf::from("/sys/fs/cgroup"))
        );
        let escaped = "30 23 0:27 / /mnt/cgroup\\040v2\\011x rw - cgroup2 none rw\n";
        assert_eq!(
            parse_cgroup2_mountinfo(escaped),
            Some(PathBuf::from("/mnt/cgroup v2\tx"))
        );
        let cgroup1_only = "27 23 0:26 / /sys/fs/cgroup/cpu rw - cgroup cgroup rw,cpu\n";
        assert_eq!(parse_cgroup2_mountinfo(cgroup1_only), None);
        // The fs type is the field after ` - `, never a source path containing cgroup2.
        let misleading = "31 23 0:28 / /x rw - tmpfs /sys/fs/cgroup2 rw\n";
        assert_eq!(parse_cgroup2_mountinfo(misleading), None);
        assert_eq!(parse_cgroup2_mountinfo(""), None);
        assert_eq!(decode_mountinfo_path("a\\134b"), "a\\b");
    }

    #[test]
    fn self_cgroup_parser_reads_only_the_unified_hierarchy() {
        assert_eq!(parse_self_cgroup_v2("0::/\n"), Some("/".to_string()));
        assert_eq!(
            parse_self_cgroup_v2("12:memory:/legacy\n0::/system.slice/runner.service\n"),
            Some("/system.slice/runner.service".to_string())
        );
        assert_eq!(parse_self_cgroup_v2("1:name=systemd:/x\n"), None);
        assert_eq!(parse_self_cgroup_v2("0:memory:/x\n"), None);
        assert_eq!(parse_self_cgroup_v2("0::relative\n"), None);
    }

    #[test]
    fn common_ancestor_of_cgroup_paths() {
        assert_eq!(common_ancestor_cgroup_path("/", "/"), "/");
        assert_eq!(common_ancestor_cgroup_path("/", "/a/b"), "/");
        assert_eq!(
            common_ancestor_cgroup_path(
                "/system.slice/runner.service",
                "/personal-agent-ci/pa-w-test"
            ),
            "/"
        );
        assert_eq!(
            common_ancestor_cgroup_path(
                "/personal-agent-ci",
                "/personal-agent-ci/pa-w-test/pa-w-1"
            ),
            "/personal-agent-ci"
        );
        assert_eq!(common_ancestor_cgroup_path("/a/b/c", "/a/b/d"), "/a/b");
        assert_eq!(common_ancestor_cgroup_path("/a/b", "/a/bc"), "/a");
        assert_eq!(common_ancestor_cgroup_path("relative", "other"), "/");
    }
}
