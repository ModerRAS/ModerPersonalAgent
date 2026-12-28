//! Real TLS and mutual-TLS end-to-end tests for the standalone V2 node binaries.
//!
//! * A throw-away PKI (server CA, optional client CA, server and client leaf
//!   certificates) is generated in memory with rcgen and written only to a
//!   temporary directory cleaned by TempDir drop.
//! * Real Brain/Worker binaries get the paths through PA_V2_*_TLS_* variables.
//! * The standalone Brain deliberately has no enqueue/admin endpoint, so after
//!   proving real-binary TLS pairing/online and rejection behavior, the tests
//!   restart the same durable Brain database/address in-process with the same
//!   PKI to enqueue a real OS command job for the already-running Worker.
//! * Every spawned child has bounded waits and is killed/reaped by Drop.

mod common;

use std::io::{BufRead, BufReader, Read};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use personal_agent_worker_v2::grpc::{BrainGrpcConfig, BrainGrpcHandle, BrainGrpcServer};
use personal_agent_worker_v2::routing::{AttemptState, JobSpec, TerminalOutcome};
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, DistinguishedName, DnType,
    ExtendedKeyUsagePurpose, IsCa, KeyPair, KeyUsagePurpose,
};
use tokio::sync::oneshot;

const BRAIN_BIN: &str = env!("CARGO_BIN_EXE_personal-agent-v2-brain");
const WORKER_BIN: &str = env!("CARGO_BIN_EXE_personal-agent-v2-worker");
const PAIRING_CODE: &str = "tls-e2e-pairing-code-0123456789-abcdef";
const WORKER_ID: &str = "worker-tls-e2e-1";
const INSTANCE_ID: &str = "instance-tls-e2e-1";
const START_TIMEOUT: Duration = Duration::from_secs(10);
const ONLINE_TIMEOUT: Duration = Duration::from_secs(20);
const EXIT_TIMEOUT: Duration = Duration::from_secs(20);
const STOP_TIMEOUT: Duration = Duration::from_secs(10);

// ---------------------------------------------------------------------------
// Child process harness
// ---------------------------------------------------------------------------

struct NodeChild {
    label: &'static str,
    child: Option<Child>,
    stdout: Arc<Mutex<Vec<String>>>,
    stderr: Arc<Mutex<Vec<String>>>,
    readers: Vec<JoinHandle<()>>,
}

impl NodeChild {
    fn spawn(label: &'static str, exe: &str, args: &[&str], envs: &[(&str, &str)]) -> Self {
        let mut command = Command::new(exe);
        command.args(args);
        // Remove every variable the node binaries read so the host environment
        // cannot affect the test.
        for name in personal_agent_v2_node::NODE_ENV_VARS {
            command.env_remove(name);
        }
        for (name, value) in envs {
            command.env(name, value);
        }
        command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = command
            .spawn()
            .unwrap_or_else(|error| panic!("failed to spawn {label}: {error}"));
        let (stdout, stdout_reader) = collect_lines(child.stdout.take().expect("stdout pipe"));
        let (stderr, stderr_reader) = collect_lines(child.stderr.take().expect("stderr pipe"));
        Self {
            label,
            child: Some(child),
            stdout,
            stderr,
            readers: vec![stdout_reader, stderr_reader],
        }
    }

    fn stdout_lines(&self) -> Vec<String> {
        self.stdout
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn stderr_lines(&self) -> Vec<String> {
        self.stderr
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn stderr_text(&self) -> String {
        self.stderr_lines().join("\n")
    }

    fn join_readers(&mut self) {
        for reader in self.readers.drain(..) {
            let _ = reader.join();
        }
    }

    fn try_wait_status(&mut self) -> Option<ExitStatus> {
        let status = {
            let child = self.child.as_mut()?;
            child.try_wait().expect("try_wait failed")
        };
        if status.is_some() {
            self.child = None;
            self.join_readers();
        }
        status
    }

    fn wait_exit(&mut self, timeout: Duration) -> Option<ExitStatus> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = self.try_wait_status() {
                return Some(status);
            }
            if Instant::now() >= deadline {
                return None;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn kill_and_wait(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        self.join_readers();
    }
}

impl Drop for NodeChild {
    fn drop(&mut self) {
        self.kill_and_wait();
    }
}

fn collect_lines<R: Read + Send + 'static>(reader: R) -> (Arc<Mutex<Vec<String>>>, JoinHandle<()>) {
    let lines = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&lines);
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(reader).lines() {
            match line {
                Ok(line) => sink
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(line),
                Err(_) => break,
            }
        }
    });
    (lines, reader)
}

async fn wait_for_line(child: &NodeChild, needle: &str, timeout: Duration) -> Option<String> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Some(line) = child
            .stdout_lines()
            .into_iter()
            .find(|line| line.contains(needle))
        {
            return Some(line);
        }
        if tokio::time::Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn wait_exit_async(child: &mut NodeChild, timeout: Duration) -> Option<ExitStatus> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Some(status) = child.try_wait_status() {
            return Some(status);
        }
        if tokio::time::Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn contains_hex_run(line: &str, min_len: usize) -> bool {
    let mut run = 0usize;
    for byte in line.bytes() {
        if byte.is_ascii_hexdigit() {
            run += 1;
            if run >= min_len {
                return true;
            }
        } else {
            run = 0;
        }
    }
    false
}

fn assert_output_clean(child: &NodeChild, secrets: &[&str]) {
    for (stream, lines) in [
        ("stdout", child.stdout_lines()),
        ("stderr", child.stderr_lines()),
    ] {
        for line in lines {
            for secret in secrets {
                assert!(!secret.is_empty(), "test secret must not be empty");
                assert!(
                    !line.contains(secret),
                    "{} leaked secret or private-key material on {stream}",
                    child.label
                );
                // PEM values span lines; also reject any substantial key-body
                // line on its own so a line-wise logger cannot hide a leak.
                for fragment in secret
                    .lines()
                    .map(str::trim)
                    .filter(|fragment| fragment.len() >= 16 && !fragment.starts_with("-----"))
                {
                    assert!(
                        !line.contains(fragment),
                        "{} leaked a private-key or secret fragment on {stream}",
                        child.label
                    );
                }
            }
            assert!(
                !line.contains("-----BEGIN"),
                "{} leaked PEM material on {stream}",
                child.label
            );
            assert!(
                !contains_hex_run(&line, 64),
                "{} leaked a credential-like 64-hex token on {stream}",
                child.label
            );
        }
    }
}

fn online_event(worker_id: &str) -> String {
    format!("event=worker_online worker_id={worker_id:?}")
}

fn free_loopback_port() -> u16 {
    // Do not hand out an OS ephemeral port only to drop the listener: when
    // tests run in parallel the kernel can reissue that port before the child
    // Brain binds it. Use a private block disjoint from the host's actual
    // ephemeral range instead of assuming 20000..32000 is always safe.
    static NEXT_PORT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let (base, end) = common::test_loopback_port_range();
    let span = u32::from(end - base) + 1;
    for _ in 0..12_000 {
        let slot = NEXT_PORT.fetch_add(1, std::sync::atomic::Ordering::Relaxed) % span;
        let port = base + slot as u16;
        if let Ok(listener) = std::net::TcpListener::bind(("127.0.0.1", port)) {
            drop(listener);
            return port;
        }
    }
    panic!("no free loopback port in the private {base}..={end} test range");
}

fn path_text(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

// ---------------------------------------------------------------------------
// In-memory rcgen test PKI, written only to the test temp directory
// ---------------------------------------------------------------------------

struct TestCa {
    cert: Certificate,
    key: KeyPair,
    pem: String,
}

impl TestCa {
    fn new(common_name: &str) -> Self {
        let mut params =
            CertificateParams::new(Vec::<String>::new()).expect("empty CA SAN list is valid");
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.distinguished_name = DistinguishedName::new();
        params
            .distinguished_name
            .push(DnType::CommonName, common_name);
        params.key_usages.push(KeyUsagePurpose::KeyCertSign);
        params.key_usages.push(KeyUsagePurpose::CrlSign);
        let key = KeyPair::generate().expect("generate test CA key");
        let cert = params.self_signed(&key).expect("self-sign test CA");
        Self {
            pem: cert.pem(),
            cert,
            key,
        }
    }

    fn issue(
        &self,
        common_name: &str,
        subject_alt_names: &[&str],
        usage: ExtendedKeyUsagePurpose,
    ) -> (String, String) {
        let mut params = CertificateParams::new(
            subject_alt_names
                .iter()
                .map(|name| (*name).to_owned())
                .collect::<Vec<_>>(),
        )
        .expect("valid subject alternative names");
        params.distinguished_name = DistinguishedName::new();
        params
            .distinguished_name
            .push(DnType::CommonName, common_name);
        params.use_authority_key_identifier_extension = true;
        params.key_usages.push(KeyUsagePurpose::DigitalSignature);
        params.extended_key_usages.push(usage);
        let key = KeyPair::generate().expect("generate leaf key");
        let cert = params
            .signed_by(&key, &self.cert, &self.key)
            .expect("sign leaf certificate");
        (cert.pem(), key.serialize_pem())
    }
}

struct TestPki {
    server_cert_pem: String,
    server_key_pem: String,
    client_ca_pem: String,
    valid_client_key_pem: String,
    rogue_client_key_pem: String,
    server_cert_path: PathBuf,
    server_key_path: PathBuf,
    server_ca_path: PathBuf,
    client_ca_path: PathBuf,
    valid_client_cert_path: PathBuf,
    valid_client_key_path: PathBuf,
    rogue_server_ca_path: PathBuf,
    rogue_client_cert_path: PathBuf,
    rogue_client_key_path: PathBuf,
}

fn write_pem(dir: &Path, file_name: &str, contents: &str) -> PathBuf {
    let path = dir.join(file_name);
    std::fs::write(&path, contents)
        .unwrap_or_else(|error| panic!("write {}: {error}", path.display()));
    path
}

impl TestPki {
    fn generate(dir: &Path) -> Self {
        let server_ca = TestCa::new("pa-v2-node-e2e-server-ca");
        let client_ca = TestCa::new("pa-v2-node-e2e-client-ca");
        let rogue_server_ca = TestCa::new("pa-v2-node-e2e-rogue-server-ca");
        let rogue_client_ca = TestCa::new("pa-v2-node-e2e-rogue-client-ca");
        let (server_cert_pem, server_key_pem) = server_ca.issue(
            "localhost",
            &["localhost", "127.0.0.1"],
            ExtendedKeyUsagePurpose::ServerAuth,
        );
        let (valid_client_cert_pem, valid_client_key_pem) = client_ca.issue(
            "pa-v2-node-e2e-worker",
            &[],
            ExtendedKeyUsagePurpose::ClientAuth,
        );
        let (rogue_client_cert_pem, rogue_client_key_pem) = rogue_client_ca.issue(
            "pa-v2-node-e2e-rogue-worker",
            &[],
            ExtendedKeyUsagePurpose::ClientAuth,
        );
        let server_cert_path = write_pem(dir, "server-cert.pem", &server_cert_pem);
        let server_key_path = write_pem(dir, "server-key.pem", &server_key_pem);
        let server_ca_path = write_pem(dir, "server-ca.pem", &server_ca.pem);
        let client_ca_path = write_pem(dir, "client-ca.pem", &client_ca.pem);
        let valid_client_cert_path = write_pem(dir, "client-cert.pem", &valid_client_cert_pem);
        let valid_client_key_path = write_pem(dir, "client-key.pem", &valid_client_key_pem);
        let rogue_server_ca_path = write_pem(dir, "rogue-server-ca.pem", &rogue_server_ca.pem);
        let rogue_client_cert_path =
            write_pem(dir, "rogue-client-cert.pem", &rogue_client_cert_pem);
        let rogue_client_key_path = write_pem(dir, "rogue-client-key.pem", &rogue_client_key_pem);
        Self {
            server_cert_pem,
            server_key_pem,
            client_ca_pem: client_ca.pem,
            valid_client_key_pem,
            rogue_client_key_pem,
            server_cert_path,
            server_key_path,
            server_ca_path,
            client_ca_path,
            valid_client_cert_path,
            valid_client_key_path,
            rogue_server_ca_path,
            rogue_client_cert_path,
            rogue_client_key_path,
        }
    }

    fn secrets(&self) -> Vec<&str> {
        vec![
            PAIRING_CODE,
            &self.server_key_pem,
            &self.valid_client_key_pem,
            &self.rogue_client_key_pem,
        ]
    }
}

// ---------------------------------------------------------------------------
// In-process durable Brain harness (for enqueue + terminal result)
// ---------------------------------------------------------------------------

struct InProcessBrain {
    handle: BrainGrpcHandle,
    stop: Option<oneshot::Sender<()>>,
    join: Option<tokio::task::JoinHandle<()>>,
}

impl InProcessBrain {
    async fn start(db: &Path, addr: SocketAddr, config: BrainGrpcConfig) -> Self {
        let server = BrainGrpcServer::open_durable(db, config)
            .await
            .expect("open durable in-process brain");
        let handle = server.handle();
        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .expect("bind in-process brain");
        let (stop, stop_rx) = oneshot::channel::<()>();
        let join = tokio::spawn(async move {
            let _ = server
                .serve_listener(listener, async move {
                    let _ = stop_rx.await;
                })
                .await;
        });
        Self {
            handle,
            stop: Some(stop),
            join: Some(join),
        }
    }

    async fn stop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(join) = self.join.take() {
            match tokio::time::timeout(STOP_TIMEOUT, join).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => panic!("in-process brain task failed: {error}"),
                Err(_) => panic!("in-process brain did not stop within timeout"),
            }
        }
    }
}

impl Drop for InProcessBrain {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(join) = self.join.take() {
            join.abort();
        }
    }
}

// ---------------------------------------------------------------------------
// Worker launch and real job helpers
// ---------------------------------------------------------------------------

fn worker_tls_envs<'a>(
    url: &'a str,
    instance_id: &'a str,
    ca_file: &'a str,
    domain: Option<&'a str>,
    client_identity: Option<(&'a str, &'a str)>,
    max_attempts: &'a str,
) -> Vec<(&'a str, &'a str)> {
    let mut envs = vec![
        ("PA_V2_WORKER_BRAIN_URL", url),
        ("PA_V2_WORKER_PAIRING_CODE", PAIRING_CODE),
        ("PA_V2_WORKER_ID", WORKER_ID),
        ("PA_V2_WORKER_INSTANCE_ID", instance_id),
        ("PA_V2_WORKER_TLS_CA_FILE", ca_file),
        ("PA_V2_WORKER_RECONNECT_INITIAL_MS", "25"),
        ("PA_V2_WORKER_RECONNECT_MAX_MS", "100"),
        ("PA_V2_WORKER_RECONNECT_MAX_ATTEMPTS", max_attempts),
    ];
    if let Some(domain) = domain {
        envs.push(("PA_V2_WORKER_TLS_DOMAIN", domain));
    }
    if let Some((cert_file, key_file)) = client_identity {
        envs.push(("PA_V2_WORKER_TLS_CLIENT_CERT_FILE", cert_file));
        envs.push(("PA_V2_WORKER_TLS_CLIENT_KEY_FILE", key_file));
    }
    envs
}

async fn wait_for_online_event(brain: &NodeChild, worker: &NodeChild) {
    let event = online_event(WORKER_ID);
    let online = wait_for_line(brain, &event, ONLINE_TIMEOUT).await;
    assert!(
        online.is_some(),
        "worker did not come online over TLS: brain stdout={:?} brain stderr={:?} worker stdout={:?} worker stderr={:?}",
        brain.stdout_lines(),
        brain.stderr_text(),
        worker.stdout_lines(),
        worker.stderr_text()
    );
}

async fn wait_for_worker_starting(worker: &NodeChild) -> String {
    let starting = wait_for_line(worker, "personal-agent-v2-worker: starting", START_TIMEOUT)
        .await
        .unwrap_or_else(|| {
            panic!(
                "worker did not print its starting line: stdout={:?} stderr={:?}",
                worker.stdout_lines(),
                worker.stderr_text()
            )
        });
    assert!(
        starting.contains("brain_scheme=https") && starting.contains("tls=true"),
        "worker did not report HTTPS/TLS mode: {starting}"
    );
    starting
}

async fn expect_rejected_worker(
    brain: &mut NodeChild,
    worker: &mut NodeChild,
    context: &str,
    secrets: &[&str],
) {
    let Some(status) = wait_exit_async(worker, EXIT_TIMEOUT).await else {
        panic!(
            "{context}: worker did not exit within {EXIT_TIMEOUT:?}: stdout={:?} stderr={:?}",
            worker.stdout_lines(),
            worker.stderr_text()
        );
    };
    assert!(
        !status.success(),
        "{context}: rejected worker must exit non-zero"
    );
    let stderr = worker.stderr_text();
    assert!(
        stderr.contains("connection_attempts=1"),
        "{context}: worker should stop after one failed connection attempt: {stderr}"
    );
    assert!(
        stderr.contains("connected_cycles=0"),
        "{context}: worker must never establish a session: {stderr}"
    );
    assert!(
        stderr.contains("jobs_started=0") && stderr.contains("jobs_completed=0"),
        "{context}: rejected worker must not start or complete jobs: {stderr}"
    );
    // Give the Brain's online-event monitor (100 ms tick) time to notice any
    // accidental registration before asserting it never happened.
    tokio::time::sleep(Duration::from_millis(250)).await;
    let event = online_event(WORKER_ID);
    assert!(
        !brain
            .stdout_lines()
            .iter()
            .any(|line| line.contains(&event)),
        "{context}: rejected worker unexpectedly produced an online event: {:?}",
        brain.stdout_lines()
    );
    assert!(
        brain.try_wait_status().is_none(),
        "{context}: Brain exited after rejecting the worker: stdout={:?} stderr={:?}",
        brain.stdout_lines(),
        brain.stderr_text()
    );
    assert_output_clean(worker, secrets);
}

fn marker_command(marker: &str, marker_file: &str, working_dir: &Path) -> String {
    let cwd = working_dir.to_string_lossy().into_owned();
    #[cfg(windows)]
    {
        let command = format!("echo {marker}> {marker_file}");
        serde_json::json!({ "argv": ["cmd.exe", "/D", "/C", command], "cwd": cwd }).to_string()
    }
    #[cfg(not(windows))]
    {
        let command = format!("printf '%s' '{}' > '{}'", marker, marker_file);
        serde_json::json!({ "argv": ["/bin/sh", "-c", command], "cwd": cwd }).to_string()
    }
}

/// Enqueue a real OS command job and require a Completed terminal outcome plus
/// the marker file the command wrote.
async fn run_marker_job(
    handle: &BrainGrpcHandle,
    job_id: &str,
    marker: &str,
    working_dir: &Path,
    marker_file: &str,
) {
    let args = marker_command(marker, marker_file, working_dir);
    let marker_path = working_dir.join(marker_file);
    handle
        .enqueue_job(JobSpec::new(job_id, WORKER_ID, "echo", args, 20_000))
        .await
        .unwrap_or_else(|error| panic!("enqueue {job_id}: {error}"));
    let terminal = handle
        .wait_for_terminal(job_id, Duration::from_secs(20))
        .await
        .unwrap_or_else(|error| panic!("job {job_id} did not finish: {error:?}"));
    assert_eq!(
        terminal.state,
        AttemptState::Terminal,
        "job {job_id} must be terminal"
    );
    assert!(
        matches!(terminal.terminal, Some(TerminalOutcome::Completed { .. })),
        "job {job_id} must complete successfully: {:?}",
        terminal.terminal
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(content) = std::fs::read_to_string(&marker_path) {
            if content.trim() == marker {
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "job {job_id} finished but marker file {} does not contain the expected output",
            marker_path.display()
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tls_real_worker_pairs_over_https_runs_real_job_and_output_stays_clean() {
    let dir = tempfile::tempdir().expect("tempdir");
    let pki = TestPki::generate(dir.path());
    let secrets = pki.secrets();
    let db = dir.path().join("brain-tls.sqlite3");
    let port = free_loopback_port();
    let bind = format!("127.0.0.1:{port}");
    let bind_addr: SocketAddr = bind.parse().expect("bind address");
    let db_text = path_text(&db);
    let server_cert = path_text(&pki.server_cert_path);
    let server_key = path_text(&pki.server_key_path);
    let server_ca = path_text(&pki.server_ca_path);
    let brain_envs = [
        ("PA_V2_BRAIN_BIND", bind.as_str()),
        ("PA_V2_BRAIN_DB", db_text.as_str()),
        ("PA_V2_BRAIN_PAIRING_CODE", PAIRING_CODE),
        ("PA_V2_BRAIN_PAIRING_WORKER", WORKER_ID),
        ("PA_V2_BRAIN_TLS_CERT_FILE", server_cert.as_str()),
        ("PA_V2_BRAIN_TLS_KEY_FILE", server_key.as_str()),
    ];

    // Real Brain binary: durable SQLite, one-use pairing, TLS (not mTLS).
    let mut brain = NodeChild::spawn("brain-tls", BRAIN_BIN, &[], &brain_envs);
    let ready = wait_for_line(&brain, "personal-agent-v2-brain: ready", START_TIMEOUT)
        .await
        .unwrap_or_else(|| {
            panic!(
                "TLS Brain did not become ready: stdout={:?} stderr={:?}",
                brain.stdout_lines(),
                brain.stderr_text()
            )
        });
    assert!(
        ready.contains(&format!("addr={bind}")),
        "ready line: {ready}"
    );
    assert!(ready.contains("mode=durable"), "ready line: {ready}");
    assert!(ready.contains("tls=tls"), "ready line: {ready}");
    assert!(!ready.contains("tls=mtls"), "non-mTLS ready line: {ready}");
    assert!(ready.contains("pairing=true"), "ready line: {ready}");
    assert_output_clean(&brain, &secrets);

    // Real Worker binary with CA trust + domain override pairs over HTTPS.
    let url = format!("https://{bind}");
    let worker_envs = worker_tls_envs(&url, INSTANCE_ID, &server_ca, Some("localhost"), None, "20");
    let mut worker = NodeChild::spawn("worker-tls", WORKER_BIN, &[], &worker_envs);
    wait_for_online_event(&brain, &worker).await;
    wait_for_worker_starting(&worker).await;
    assert!(
        worker.try_wait_status().is_none(),
        "paired TLS worker exited unexpectedly: stdout={:?} stderr={:?}",
        worker.stdout_lines(),
        worker.stderr_text()
    );
    assert!(
        db.exists(),
        "durable Brain did not create its SQLite database"
    );
    assert_output_clean(&brain, &secrets);
    assert_output_clean(&worker, &secrets);

    // Standalone Brain has no enqueue/admin endpoint. Kill it and re-open its
    // durable database/address in-process with the same TLS PKI; the real
    // Worker reconnects with its retained credential and runs a real job.
    brain.kill_and_wait();
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert!(
        worker.try_wait_status().is_none(),
        "TLS worker exited while Brain was restarting: stdout={:?} stderr={:?}",
        worker.stdout_lines(),
        worker.stderr_text()
    );
    let config = BrainGrpcConfig::new().with_tls(
        pki.server_cert_pem.as_bytes(),
        pki.server_key_pem.as_bytes(),
    );
    let mut embedded = InProcessBrain::start(&db, bind_addr, config).await;
    assert!(
        embedded
            .handle
            .wait_until_online(WORKER_ID, ONLINE_TIMEOUT)
            .await,
        "TLS worker did not reconnect to the restarted Brain: stdout={:?} stderr={:?}",
        worker.stdout_lines(),
        worker.stderr_text()
    );
    let marker = format!("pa-v2-node-tls-job-{}", std::process::id());
    run_marker_job(
        &embedded.handle,
        "job-tls-real-echo",
        &marker,
        dir.path(),
        "tls-job-marker.txt",
    )
    .await;
    assert_output_clean(&worker, &secrets);
    embedded.stop().await;
    worker.kill_and_wait();
    assert_output_clean(&brain, &secrets);
    assert_output_clean(&worker, &secrets);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mtls_real_binaries_reject_missing_and_untrusted_client_certs_then_valid_worker_runs_job() {
    let dir = tempfile::tempdir().expect("tempdir");
    let pki = TestPki::generate(dir.path());
    let secrets = pki.secrets();
    let db = dir.path().join("brain-mtls.sqlite3");
    let port = free_loopback_port();
    let bind = format!("127.0.0.1:{port}");
    let bind_addr: SocketAddr = bind.parse().expect("bind address");
    let db_text = path_text(&db);
    let server_cert = path_text(&pki.server_cert_path);
    let server_key = path_text(&pki.server_key_path);
    let server_ca = path_text(&pki.server_ca_path);
    let client_ca = path_text(&pki.client_ca_path);
    let valid_client_cert = path_text(&pki.valid_client_cert_path);
    let valid_client_key = path_text(&pki.valid_client_key_path);
    let rogue_client_cert = path_text(&pki.rogue_client_cert_path);
    let rogue_client_key = path_text(&pki.rogue_client_key_path);
    let brain_envs = [
        ("PA_V2_BRAIN_BIND", bind.as_str()),
        ("PA_V2_BRAIN_DB", db_text.as_str()),
        ("PA_V2_BRAIN_PAIRING_CODE", PAIRING_CODE),
        ("PA_V2_BRAIN_PAIRING_WORKER", WORKER_ID),
        ("PA_V2_BRAIN_TLS_CERT_FILE", server_cert.as_str()),
        ("PA_V2_BRAIN_TLS_KEY_FILE", server_key.as_str()),
        ("PA_V2_BRAIN_TLS_CLIENT_CA_FILE", client_ca.as_str()),
    ];

    // Real mTLS Brain binary: it requires a client certificate signed by the
    // configured client CA.
    let mut brain = NodeChild::spawn("brain-mtls", BRAIN_BIN, &[], &brain_envs);
    let ready = wait_for_line(&brain, "personal-agent-v2-brain: ready", START_TIMEOUT)
        .await
        .unwrap_or_else(|| {
            panic!(
                "mTLS Brain did not become ready: stdout={:?} stderr={:?}",
                brain.stdout_lines(),
                brain.stderr_text()
            )
        });
    assert!(
        ready.contains(&format!("addr={bind}")),
        "ready line: {ready}"
    );
    assert!(ready.contains("mode=durable"), "ready line: {ready}");
    assert!(ready.contains("tls=mtls"), "ready line: {ready}");
    assert!(ready.contains("pairing=true"), "ready line: {ready}");
    assert_output_clean(&brain, &secrets);

    let url = format!("https://{bind}");

    // Negative 1: trusts the server CA but presents no client certificate.
    let no_client_envs = worker_tls_envs(
        &url,
        "instance-mtls-no-client-cert",
        &server_ca,
        Some("localhost"),
        None,
        "1",
    );
    let mut no_client = NodeChild::spawn(
        "worker-mtls-no-client-cert",
        WORKER_BIN,
        &[],
        &no_client_envs,
    );
    expect_rejected_worker(
        &mut brain,
        &mut no_client,
        "mTLS worker without a client certificate",
        &secrets,
    )
    .await;
    assert_output_clean(&brain, &secrets);

    // Negative 2: presents a client certificate, but it is signed by an
    // untrusted CA (the Brain trusts only client_ca).
    let rogue_client_envs = worker_tls_envs(
        &url,
        "instance-mtls-untrusted-client-cert",
        &server_ca,
        Some("localhost"),
        Some((&rogue_client_cert, &rogue_client_key)),
        "1",
    );
    let mut rogue_client = NodeChild::spawn(
        "worker-mtls-untrusted-client-cert",
        WORKER_BIN,
        &[],
        &rogue_client_envs,
    );
    expect_rejected_worker(
        &mut brain,
        &mut rogue_client,
        "mTLS worker with a client certificate from an untrusted CA",
        &secrets,
    )
    .await;
    assert_output_clean(&brain, &secrets);

    // The same pairing code was never consumed by the rejected handshakes;
    // the legitimate client (server CA + domain + client cert/key) succeeds.
    let valid_envs = worker_tls_envs(
        &url,
        INSTANCE_ID,
        &server_ca,
        Some("localhost"),
        Some((&valid_client_cert, &valid_client_key)),
        "20",
    );
    let mut worker = NodeChild::spawn("worker-mtls-valid", WORKER_BIN, &[], &valid_envs);
    wait_for_online_event(&brain, &worker).await;
    wait_for_worker_starting(&worker).await;
    assert!(
        brain.try_wait_status().is_none(),
        "mTLS Brain exited after rejecting invalid clients: stdout={:?} stderr={:?}",
        brain.stdout_lines(),
        brain.stderr_text()
    );
    assert!(
        worker.try_wait_status().is_none(),
        "valid mTLS worker exited unexpectedly: stdout={:?} stderr={:?}",
        worker.stdout_lines(),
        worker.stderr_text()
    );
    assert_output_clean(&brain, &secrets);
    assert_output_clean(&worker, &secrets);

    // Restart the durable Brain in-process with the same mTLS PKI so a real
    // job can be enqueued for the already-running valid Worker (whose retained
    // credential must reconnect over mTLS).
    brain.kill_and_wait();
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert!(
        worker.try_wait_status().is_none(),
        "mTLS worker exited while Brain was restarting: stdout={:?} stderr={:?}",
        worker.stdout_lines(),
        worker.stderr_text()
    );
    let config = BrainGrpcConfig::new().with_mtls(
        pki.server_cert_pem.as_bytes(),
        pki.server_key_pem.as_bytes(),
        pki.client_ca_pem.as_bytes(),
    );
    let mut embedded = InProcessBrain::start(&db, bind_addr, config).await;
    assert!(
        embedded
            .handle
            .wait_until_online(WORKER_ID, ONLINE_TIMEOUT)
            .await,
        "valid mTLS worker did not reconnect to the restarted Brain: stdout={:?} stderr={:?}",
        worker.stdout_lines(),
        worker.stderr_text()
    );
    let marker = format!("pa-v2-node-mtls-job-{}", std::process::id());
    run_marker_job(
        &embedded.handle,
        "job-mtls-real-echo",
        &marker,
        dir.path(),
        "mtls-job-marker.txt",
    )
    .await;
    assert_output_clean(&brain, &secrets);
    assert_output_clean(&worker, &secrets);
    embedded.stop().await;
    worker.kill_and_wait();
    assert_output_clean(&brain, &secrets);
    assert_output_clean(&worker, &secrets);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tls_rejects_wrong_domain_and_untrusted_server_ca_then_accepts_valid_worker() {
    let dir = tempfile::tempdir().expect("tempdir");
    let pki = TestPki::generate(dir.path());
    let secrets = pki.secrets();
    let db = dir.path().join("brain-tls-reject.sqlite3");
    let port = free_loopback_port();
    let bind = format!("127.0.0.1:{port}");
    let db_text = path_text(&db);
    let server_cert = path_text(&pki.server_cert_path);
    let server_key = path_text(&pki.server_key_path);
    let server_ca = path_text(&pki.server_ca_path);
    let rogue_server_ca = path_text(&pki.rogue_server_ca_path);
    let brain_envs = [
        ("PA_V2_BRAIN_BIND", bind.as_str()),
        ("PA_V2_BRAIN_DB", db_text.as_str()),
        ("PA_V2_BRAIN_PAIRING_CODE", PAIRING_CODE),
        ("PA_V2_BRAIN_PAIRING_WORKER", WORKER_ID),
        ("PA_V2_BRAIN_TLS_CERT_FILE", server_cert.as_str()),
        ("PA_V2_BRAIN_TLS_KEY_FILE", server_key.as_str()),
    ];
    let mut brain = NodeChild::spawn("brain-tls-reject", BRAIN_BIN, &[], &brain_envs);
    let ready = wait_for_line(&brain, "personal-agent-v2-brain: ready", START_TIMEOUT)
        .await
        .unwrap_or_else(|| {
            panic!(
                "TLS Brain did not become ready: stdout={:?} stderr={:?}",
                brain.stdout_lines(),
                brain.stderr_text()
            )
        });
    assert!(ready.contains("tls=tls"), "ready line: {ready}");
    assert_output_clean(&brain, &secrets);

    let url = format!("https://{bind}");

    // Server certificate SAN is localhost / 127.0.0.1 only; forcing a wrong
    // expected hostname must be rejected by rustls.
    let wrong_domain_envs = worker_tls_envs(
        &url,
        "instance-tls-wrong-domain",
        &server_ca,
        Some("wrong.example"),
        None,
        "1",
    );
    let mut wrong_domain = NodeChild::spawn(
        "worker-tls-wrong-domain",
        WORKER_BIN,
        &[],
        &wrong_domain_envs,
    );
    expect_rejected_worker(
        &mut brain,
        &mut wrong_domain,
        "TLS worker with mismatched server domain",
        &secrets,
    )
    .await;

    // The Worker trusts only the rogue CA (not the CA that signed the Brain
    // certificate), so chain verification must fail.
    let untrusted_ca_envs = worker_tls_envs(
        &url,
        "instance-tls-untrusted-server-ca",
        &rogue_server_ca,
        Some("localhost"),
        None,
        "1",
    );
    let mut untrusted_ca = NodeChild::spawn(
        "worker-tls-untrusted-server-ca",
        WORKER_BIN,
        &[],
        &untrusted_ca_envs,
    );
    expect_rejected_worker(
        &mut brain,
        &mut untrusted_ca,
        "TLS worker trusting an unrelated server CA",
        &secrets,
    )
    .await;

    // No domain override: the https://127.0.0.1 URL must validate the server's
    // IP SAN with the trusted CA, and the unconsumed pairing code still works.
    let valid_envs = worker_tls_envs(
        &url,
        "instance-tls-valid-ip-san",
        &server_ca,
        None,
        None,
        "20",
    );
    let mut worker = NodeChild::spawn("worker-tls-valid-ip-san", WORKER_BIN, &[], &valid_envs);
    wait_for_online_event(&brain, &worker).await;
    wait_for_worker_starting(&worker).await;
    assert!(
        brain.try_wait_status().is_none(),
        "TLS Brain exited after rejected workers: stdout={:?} stderr={:?}",
        brain.stdout_lines(),
        brain.stderr_text()
    );
    assert!(
        worker.try_wait_status().is_none(),
        "valid TLS worker exited unexpectedly: stdout={:?} stderr={:?}",
        worker.stdout_lines(),
        worker.stderr_text()
    );
    assert_output_clean(&brain, &secrets);
    assert_output_clean(&worker, &secrets);
    worker.kill_and_wait();
    brain.kill_and_wait();
    assert_output_clean(&brain, &secrets);
    assert_output_clean(&worker, &secrets);
}

#[test]
fn tls_configuration_errors_are_nonzero_and_never_echo_secret_material() {
    let dir = tempfile::tempdir().expect("tempdir");
    let pki = TestPki::generate(dir.path());
    const CONFIG_PAIR_SECRET: &str = "tls-config-pairing-secret-0123456789";
    const CONFIG_CRED_SECRET: &str = "tls-config-credential-secret-9876543210";
    let server_cert = path_text(&pki.server_cert_path);
    let server_key = path_text(&pki.server_key_path);
    let server_ca = path_text(&pki.server_ca_path);
    let valid_client_cert = path_text(&pki.valid_client_cert_path);

    // Brain: missing server key file (path deliberately contains secret text).
    let missing_key = path_text(&dir.path().join(CONFIG_PAIR_SECRET));
    let brain_missing_key_envs = [
        ("PA_V2_BRAIN_BIND", "127.0.0.1:0"),
        ("PA_V2_BRAIN_PAIRING_CODE", CONFIG_PAIR_SECRET),
        ("PA_V2_BRAIN_TLS_CERT_FILE", server_cert.as_str()),
        ("PA_V2_BRAIN_TLS_KEY_FILE", missing_key.as_str()),
    ];
    let mut brain_missing_key = NodeChild::spawn(
        "brain-missing-tls-key",
        BRAIN_BIN,
        &[],
        &brain_missing_key_envs,
    );
    let status = brain_missing_key
        .wait_exit(EXIT_TIMEOUT)
        .expect("Brain with missing TLS key should exit promptly");
    assert!(!status.success());
    let stderr = brain_missing_key.stderr_text();
    assert!(
        stderr.contains("PA_V2_BRAIN_TLS_KEY_FILE"),
        "missing Brain key error should name the variable: {stderr}"
    );
    assert_output_clean(
        &brain_missing_key,
        &[CONFIG_PAIR_SECRET, &pki.server_key_pem, &missing_key],
    );

    // Brain: malformed certificate PEM whose bytes include a secret marker;
    // neither the marker nor the real key contents may appear in output.
    let malformed_cert_path = write_pem(
        dir.path(),
        "malformed-server-cert.pem",
        &format!("not a certificate\n{CONFIG_PAIR_SECRET}\n"),
    );
    let malformed_cert = path_text(&malformed_cert_path);
    let brain_malformed_envs = [
        ("PA_V2_BRAIN_BIND", "127.0.0.1:0"),
        ("PA_V2_BRAIN_PAIRING_CODE", CONFIG_PAIR_SECRET),
        ("PA_V2_BRAIN_TLS_CERT_FILE", malformed_cert.as_str()),
        ("PA_V2_BRAIN_TLS_KEY_FILE", server_key.as_str()),
    ];
    let mut brain_malformed = NodeChild::spawn(
        "brain-malformed-tls-cert",
        BRAIN_BIN,
        &[],
        &brain_malformed_envs,
    );
    let status = brain_malformed
        .wait_exit(EXIT_TIMEOUT)
        .expect("Brain with malformed TLS PEM should exit promptly");
    assert!(!status.success());
    let stderr = brain_malformed.stderr_text();
    assert!(
        stderr.contains("invalid configuration"),
        "malformed TLS PEM should be a sanitized configuration error: {stderr}"
    );
    assert_output_clean(&brain_malformed, &[CONFIG_PAIR_SECRET, &pki.server_key_pem]);

    // Brain mTLS: missing client-CA file (path contains a credential-looking
    // secret name) must name the variable without echoing the value/path.
    let missing_client_ca = path_text(&dir.path().join(format!("{CONFIG_CRED_SECRET}.pem")));
    let brain_missing_client_ca_envs = [
        ("PA_V2_BRAIN_BIND", "127.0.0.1:0"),
        ("PA_V2_BRAIN_PAIRING_CODE", CONFIG_PAIR_SECRET),
        ("PA_V2_BRAIN_TLS_CERT_FILE", server_cert.as_str()),
        ("PA_V2_BRAIN_TLS_KEY_FILE", server_key.as_str()),
        ("PA_V2_BRAIN_TLS_CLIENT_CA_FILE", missing_client_ca.as_str()),
    ];
    let mut brain_missing_client_ca = NodeChild::spawn(
        "brain-missing-client-ca",
        BRAIN_BIN,
        &[],
        &brain_missing_client_ca_envs,
    );
    let status = brain_missing_client_ca
        .wait_exit(EXIT_TIMEOUT)
        .expect("Brain with missing client CA should exit promptly");
    assert!(!status.success());
    let stderr = brain_missing_client_ca.stderr_text();
    assert!(
        stderr.contains("PA_V2_BRAIN_TLS_CLIENT_CA_FILE"),
        "missing client CA error should name the variable: {stderr}"
    );
    assert_output_clean(
        &brain_missing_client_ca,
        &[CONFIG_PAIR_SECRET, CONFIG_CRED_SECRET, &pki.server_key_pem],
    );

    // Worker: client certificate set but matching key path missing: fail
    // before any network I/O, name the variable, never echo the pairing code.
    let worker_missing_key_envs = [
        ("PA_V2_WORKER_BRAIN_URL", "https://127.0.0.1:1"),
        ("PA_V2_WORKER_PAIRING_CODE", CONFIG_PAIR_SECRET),
        ("PA_V2_WORKER_TLS_CA_FILE", server_ca.as_str()),
        ("PA_V2_WORKER_TLS_DOMAIN", "localhost"),
        (
            "PA_V2_WORKER_TLS_CLIENT_CERT_FILE",
            valid_client_cert.as_str(),
        ),
    ];
    let mut worker_missing_key = NodeChild::spawn(
        "worker-missing-client-key",
        WORKER_BIN,
        &[],
        &worker_missing_key_envs,
    );
    let status = worker_missing_key
        .wait_exit(EXIT_TIMEOUT)
        .expect("Worker with missing client key should exit promptly");
    assert!(!status.success());
    let stderr = worker_missing_key.stderr_text();
    assert!(
        stderr.contains("PA_V2_WORKER_TLS_CLIENT_KEY_FILE"),
        "missing client key error should name the variable: {stderr}"
    );
    assert_output_clean(
        &worker_missing_key,
        &[CONFIG_PAIR_SECRET, &pki.valid_client_key_pem],
    );

    // Worker: malformed client-key PEM containing a secret marker; rejected
    // with sanitized output and a bounded reconnect cap in case validation
    // ever allowed it through to a failed connection attempt.
    let malformed_key_path = write_pem(
        dir.path(),
        "malformed-client-key.pem",
        &format!("not a private key\n{CONFIG_CRED_SECRET}\n"),
    );
    let malformed_key = path_text(&malformed_key_path);
    let worker_malformed_envs = [
        ("PA_V2_WORKER_BRAIN_URL", "https://127.0.0.1:1"),
        ("PA_V2_WORKER_PAIRING_CODE", CONFIG_PAIR_SECRET),
        ("PA_V2_WORKER_TLS_CA_FILE", server_ca.as_str()),
        ("PA_V2_WORKER_TLS_DOMAIN", "localhost"),
        (
            "PA_V2_WORKER_TLS_CLIENT_CERT_FILE",
            valid_client_cert.as_str(),
        ),
        ("PA_V2_WORKER_TLS_CLIENT_KEY_FILE", malformed_key.as_str()),
        ("PA_V2_WORKER_RECONNECT_MAX_ATTEMPTS", "1"),
        ("PA_V2_WORKER_RECONNECT_INITIAL_MS", "10"),
        ("PA_V2_WORKER_RECONNECT_MAX_MS", "20"),
    ];
    let mut worker_malformed = NodeChild::spawn(
        "worker-malformed-client-key",
        WORKER_BIN,
        &[],
        &worker_malformed_envs,
    );
    let status = worker_malformed
        .wait_exit(EXIT_TIMEOUT)
        .expect("Worker with malformed client key PEM should exit promptly");
    assert!(!status.success());
    let stderr = worker_malformed.stderr_text();
    assert!(
        stderr.contains("worker configuration rejected: invalid configuration"),
        "malformed client key PEM should be a sanitized configuration error: {stderr}"
    );
    assert_output_clean(
        &worker_malformed,
        &[
            CONFIG_PAIR_SECRET,
            CONFIG_CRED_SECRET,
            &pki.valid_client_key_pem,
            &pki.server_key_pem,
        ],
    );
}
