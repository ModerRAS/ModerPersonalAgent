//! Cross-process tests for the data-directory maintenance lease. A child
//! fixture of this same test binary holds a real OS lock while the parent
//! probes conflicting modes, so these tests do not pass merely because of
//! same-process bookkeeping.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use personal_agent_engine::{EngineError, LeaseMode, MaintenanceLease};

const CHILD_ENV_MODE: &str = "PA_LEASE_TEST_CHILD_MODE";
const CHILD_ENV_DATA: &str = "PA_LEASE_TEST_CHILD_DATA";
const CHILD_ENV_READY: &str = "PA_LEASE_TEST_CHILD_READY";
const CHILD_ENV_RELEASE: &str = "PA_LEASE_TEST_CHILD_RELEASE";

#[test]
#[ignore = "child fixture launched explicitly by maintenance lease integration tests"]
fn maintenance_lease_child() {
    let mode = std::env::var(CHILD_ENV_MODE).expect("child mode");
    let data = PathBuf::from(std::env::var(CHILD_ENV_DATA).expect("child data dir"));
    let ready = PathBuf::from(std::env::var(CHILD_ENV_READY).expect("child ready marker"));
    let release = PathBuf::from(std::env::var(CHILD_ENV_RELEASE).expect("child release marker"));
    let lease = match mode.as_str() {
        "shared" => MaintenanceLease::try_shared(&data),
        "exclusive" => MaintenanceLease::try_exclusive(&data),
        other => panic!("unknown lease child mode {other:?}"),
    }
    .expect("child acquires lease");
    fs::write(&ready, format!("{:?}", lease.mode())).expect("child ready marker");
    while !release.exists() {
        thread::sleep(Duration::from_millis(10));
    }
    drop(lease);
}

struct LeaseHolder {
    child: Child,
    ready: PathBuf,
    release: PathBuf,
    finished: bool,
}

impl LeaseHolder {
    fn spawn(root: &Path, data: &Path, mode: &str) -> Self {
        let nonce = format!("{}-{}", std::process::id(), mode);
        let ready = root.join(format!("ready-{nonce}.txt"));
        let release = root.join(format!("release-{nonce}.txt"));
        let child = Command::new(std::env::current_exe().expect("current test executable"))
            .args([
                "--ignored",
                "--exact",
                "maintenance_lease_child",
                "--nocapture",
            ])
            .env(CHILD_ENV_MODE, mode)
            .env(CHILD_ENV_DATA, data)
            .env(CHILD_ENV_READY, &ready)
            .env(CHILD_ENV_RELEASE, &release)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn lease holder child");
        Self {
            child,
            ready,
            release,
            finished: false,
        }
    }

    fn wait_ready(&mut self, expected: &str) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if self.ready.exists() {
                let text = fs::read_to_string(&self.ready).expect("read child ready marker");
                assert_eq!(text, expected, "child must hold the requested mode");
                return;
            }
            if let Some(status) = self.child.try_wait().expect("poll lease child") {
                panic!("lease child exited before becoming ready: {status}");
            }
            if Instant::now() >= deadline {
                let _ = self.child.kill();
                panic!("lease child did not become ready within 10s");
            }
            thread::sleep(Duration::from_millis(20));
        }
    }

    fn finish(mut self) {
        fs::write(&self.release, b"release").expect("write child release marker");
        let status = self.child.wait().expect("wait lease child");
        self.finished = true;
        assert!(status.success(), "lease child failed: {status}");
    }
}

impl Drop for LeaseHolder {
    fn drop(&mut self) {
        if !self.finished {
            let _ = fs::write(&self.release, b"release");
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn assert_contention(result: Result<MaintenanceLease, EngineError>, mode: &str) {
    match result {
        Err(EngineError::Conflict(message)) => {
            assert!(
                message.contains("maintenance lease"),
                "unexpected conflict: {message}"
            );
            assert!(
                message.contains("lock file"),
                "conflict should name lock file: {message}"
            );
        }
        Err(other) => panic!("expected conflict for {mode}, got {other:?}"),
        Ok(_) => panic!("{mode} was unexpectedly granted while a conflicting lease was held"),
    }
}

#[test]
fn exclusive_holder_in_another_process_blocks_both_modes_and_exit_releases_lock() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    fs::create_dir_all(&data).unwrap();

    let mut holder = LeaseHolder::spawn(root.path(), &data, "exclusive");
    holder.wait_ready("Exclusive");

    assert_contention(MaintenanceLease::try_shared(&data), "shared lease");
    assert_contention(MaintenanceLease::try_exclusive(&data), "exclusive lease");
    let lock_path = MaintenanceLease::lock_path(&data).unwrap();
    assert!(
        lock_path.is_file(),
        "cooperating lock file is visible at {}",
        lock_path.display()
    );
    assert_eq!(lock_path.file_name().unwrap(), ".data.maintenance.lock");

    holder.finish();
    assert!(
        lock_path.is_file(),
        "stale lock file remains after normal exit"
    );

    // A stale file with no live OS lock does not block a new holder.
    let lease = MaintenanceLease::try_exclusive(&data).unwrap();
    assert_eq!(lease.mode(), LeaseMode::Exclusive);
    assert_eq!(lease.path(), lock_path.as_path());
    let normalized_data_dir = lease.data_dir().to_path_buf();
    assert_contention(
        MaintenanceLease::try_shared(&data),
        "second shared lease in same process",
    );
    drop(lease);

    let shared = MaintenanceLease::try_shared(&data).unwrap();
    assert_eq!(shared.mode(), LeaseMode::Shared);
    let shared2 = MaintenanceLease::try_shared(&data).unwrap();
    drop((shared, shared2));
    let exclusive_again = MaintenanceLease::try_exclusive(&data).unwrap();
    assert_eq!(exclusive_again.data_dir(), normalized_data_dir);
}

#[test]
fn shared_holder_in_another_process_allows_shared_but_blocks_offline_exclusive() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    fs::create_dir_all(&data).unwrap();

    let mut holder = LeaseHolder::spawn(root.path(), &data, "shared");
    holder.wait_ready("Shared");

    let local_shared = MaintenanceLease::try_shared(&data).unwrap();
    assert_eq!(local_shared.mode(), LeaseMode::Shared);
    assert_contention(
        MaintenanceLease::try_exclusive(&data),
        "offline exclusive lease",
    );
    drop(local_shared);

    holder.finish();
    let exclusive = MaintenanceLease::try_exclusive(&data).unwrap();
    assert_eq!(exclusive.mode(), LeaseMode::Exclusive);
}

#[test]
fn missing_destination_gets_sibling_lock_without_creating_or_filling_destination() {
    let root = tempfile::tempdir().unwrap();
    let dest = root.path().join("future-restored-data");
    assert!(!dest.exists());
    let lease = MaintenanceLease::try_exclusive(&dest).unwrap();
    assert_eq!(lease.mode(), LeaseMode::Exclusive);
    assert!(
        !dest.exists(),
        "taking a restore destination lease must not create the directory"
    );
    let lock = lease.path().to_path_buf();
    assert_eq!(
        lock.file_name().unwrap(),
        ".future-restored-data.maintenance.lock"
    );
    assert!(lock.is_file());
    assert_eq!(
        lock.parent().unwrap(),
        fs::canonicalize(root.path()).unwrap()
    );
}
