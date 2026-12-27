//! Real TLS and mutual-TLS end-to-end tests for the Worker V2 gRPC runtime.
//!
//! A throw-away test PKI (CA, server certificate, client certificate) is
//! generated in memory with `rcgen`; private keys never touch disk. Every test
//! binds `127.0.0.1:0`, serves the real tonic `WorkerV2` service, and talks to
//! it through the real generated client with rustls' standard verifier enabled.
//! Waits are bounded and `Drop` guards clean up spawned workers and servers.

use std::net::SocketAddr;
use std::time::Duration;

use personal_agent_worker_v2::grpc::{
    BrainGrpcConfig, BrainGrpcHandle, BrainGrpcServer, BrainTlsConfig, ExitStatusHandler,
    WorkerGrpcError, WorkerGrpcRunner, WorkerGrpcRunnerConfig, WorkerRunExit, WorkerRunReport,
};
use personal_agent_worker_v2::heartbeat::HeartbeatConfig;
use personal_agent_worker_v2::routing::{AttemptState, BrainState, JobSpec, TerminalOutcome};
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, DistinguishedName, DnType,
    ExtendedKeyUsagePurpose, IsCa, KeyPair, KeyUsagePurpose,
};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(20);
const STOP: Duration = Duration::from_secs(10);

fn fast_heartbeat(version: u64) -> HeartbeatConfig {
    HeartbeatConfig::new(version, 40, 400).expect("valid test heartbeat config")
}

fn echo_ok_args() -> &'static str {
    if cfg!(windows) {
        r#"{"argv":["cmd.exe","/D","/C","echo hello-grpc-tls"]}"#
    } else {
        r#"{"argv":["/bin/sh","-c","echo hello-grpc-tls"]}"#
    }
}

fn assert_invalid<T>(result: Result<T, WorkerGrpcError>, needle: &str) {
    match result {
        Err(WorkerGrpcError::InvalidConfig(message)) => assert!(
            message.contains(needle),
            "expected InvalidConfig containing {needle:?}, got {message:?}"
        ),
        Err(other) => panic!("expected InvalidConfig containing {needle:?}, got {other:?}"),
        Ok(_) => panic!("expected InvalidConfig containing {needle:?}, got Ok"),
    }
}

// ---------------------------------------------------------------------------
// In-memory test PKI (rcgen 0.13). Keys/certs exist only in process memory.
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

    fn issue_server(&self) -> (String, String) {
        self.issue(
            "localhost",
            &["localhost", "127.0.0.1"],
            ExtendedKeyUsagePurpose::ServerAuth,
        )
    }

    fn issue_client(&self, common_name: &str) -> (String, String) {
        self.issue(common_name, &[], ExtendedKeyUsagePurpose::ClientAuth)
    }
}

// ---------------------------------------------------------------------------
// Test harness (same shape as grpc_e2e.rs, HTTPS URLs instead of http://).
// ---------------------------------------------------------------------------

struct TestBrain {
    addr: SocketAddr,
    handle: BrainGrpcHandle,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: Option<tokio::task::JoinHandle<Result<(), WorkerGrpcError>>>,
}

impl TestBrain {
    fn https_ip_url(&self) -> String {
        format!("https://{}", self.addr)
    }

    async fn stop(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let join = self.join.take().expect("brain join handle");
        match timeout(STOP, join).await {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(error))) => panic!("brain server failed: {error:?}"),
            Ok(Err(join_error)) => panic!("brain task panicked: {join_error:?}"),
            Err(_) => panic!("brain server did not shut down within {STOP:?}"),
        }
    }
}

impl Drop for TestBrain {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }
}

async fn start_brain(config: BrainGrpcConfig, fence_epoch: u64) -> TestBrain {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback listener");
    let addr = listener.local_addr().expect("listener local_addr");
    let server =
        BrainGrpcServer::new(BrainState::new(fence_epoch), config).expect("valid BrainGrpcConfig");
    let handle = server.handle();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let join = tokio::spawn(async move {
        server
            .serve_listener(listener, async move {
                let _ = shutdown_rx.await;
            })
            .await
    });
    TestBrain {
        addr,
        handle,
        shutdown_tx: Some(shutdown_tx),
        join: Some(join),
    }
}

struct TestWorker {
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: Option<tokio::task::JoinHandle<Result<WorkerRunReport, WorkerGrpcError>>>,
}

impl TestWorker {
    fn spawn(runner: WorkerGrpcRunner) -> Self {
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let join = tokio::spawn(async move {
            runner
                .run(ExitStatusHandler, async move {
                    let _ = shutdown_rx.await;
                })
                .await
        });
        Self {
            shutdown_tx: Some(shutdown_tx),
            join: Some(join),
        }
    }

    async fn stop(mut self) -> WorkerRunReport {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let join = self.join.take().expect("worker join handle");
        match timeout(STOP, join).await {
            Ok(Ok(Ok(report))) => report,
            Ok(Ok(Err(error))) => panic!("worker run failed: {error:?}"),
            Ok(Err(join_error)) => panic!("worker task panicked: {join_error:?}"),
            Err(_) => panic!("worker did not stop within {STOP:?}"),
        }
    }
}

impl Drop for TestWorker {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
    }
}

async fn connect_worker(config: WorkerGrpcRunnerConfig) -> WorkerGrpcRunner {
    timeout(WAIT, WorkerGrpcRunner::connect(config))
        .await
        .expect("WorkerGrpcRunner::connect timed out")
        .expect("WorkerGrpcRunner::connect failed")
}

// ---------------------------------------------------------------------------
// 1. TLS success: CA + explicit domain override, pairing, real echo job.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tls_worker_registers_runs_echo_job_and_completes() {
    let ca = TestCa::new("pa-grpc-tls-test-ca");
    let (server_cert, server_key) = ca.issue_server();
    let brain = start_brain(
        BrainGrpcConfig::new()
            .with_tls(&server_cert, &server_key)
            .with_pairing_code("tls-pair-1", "worker-tls-1")
            .with_heartbeat_config(fast_heartbeat(1)),
        7,
    )
    .await;
    assert!(brain.https_ip_url().starts_with("https://127.0.0.1:"));
    let config = WorkerGrpcRunnerConfig::new(brain.https_ip_url(), "instance-tls-1")
        .with_pairing_code("tls-pair-1")
        .with_identity("tls-alpha", std::env::consts::OS, "0.1-test")
        .with_capabilities(["echo"])
        .with_tls_ca_pem(&ca.pem)
        .with_tls_domain("localhost");
    let runner = connect_worker(config).await;
    assert_eq!(runner.worker_id(), "worker-tls-1");
    assert!(runner.credential_was_issued());
    let credential = runner
        .credential()
        .expect("TLS pairing issues a credential")
        .to_owned();
    assert_eq!(credential.len(), 64, "hex SHA-256 credential");
    let worker = TestWorker::spawn(runner);
    assert!(
        brain.handle.wait_until_online("worker-tls-1", WAIT).await,
        "worker must register over TLS"
    );
    let record = brain
        .handle
        .enqueue_job(JobSpec::new(
            "job-tls-echo-1",
            "worker-tls-1",
            "echo",
            echo_ok_args(),
            10_000,
        ))
        .await
        .expect("enqueue over TLS");
    assert_eq!(record.target_worker_id, "worker-tls-1");
    let terminal = brain
        .handle
        .wait_for_terminal("job-tls-echo-1", WAIT)
        .await
        .expect("terminal result over TLS");
    assert_eq!(terminal.state, AttemptState::Terminal);
    assert_eq!(terminal.target_worker_id, "worker-tls-1");
    match terminal.terminal {
        Some(TerminalOutcome::Completed { terminal_id }) => assert!(!terminal_id.is_empty()),
        other => panic!("expected Completed, got {other:?}"),
    }
    let report = worker.stop().await;
    assert_eq!(report.exit, WorkerRunExit::Shutdown);
    assert_eq!(report.worker_id, "worker-tls-1");
    assert!(report.credential_issued);
    assert_eq!(report.credential.as_deref(), Some(credential.as_str()));
    assert_eq!(report.jobs_started, 1);
    assert_eq!(report.jobs_completed, 1);
    assert_eq!(report.jobs_failed, 0);
    assert_eq!(
        brain.handle.attempt("job-tls-echo-1").await.unwrap().state,
        AttemptState::Terminal
    );
    brain.stop().await;
}

// ---------------------------------------------------------------------------
// 2. TLS success without a domain override: the URL host's IP SAN is verified.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tls_worker_without_domain_override_verifies_ip_san_from_brain_url_host() {
    let ca = TestCa::new("pa-grpc-tls-ip-ca");
    let (server_cert, server_key) = ca.issue_server();
    let brain = start_brain(
        BrainGrpcConfig::new()
            .with_tls(&server_cert, &server_key)
            .with_pairing_code("tls-pair-ip", "worker-tls-ip-1"),
        3,
    )
    .await;
    let config = WorkerGrpcRunnerConfig::new(brain.https_ip_url(), "instance-tls-ip-1")
        .with_pairing_code("tls-pair-ip")
        .with_tls_ca_pem(&ca.pem);
    let runner = connect_worker(config).await;
    assert_eq!(runner.worker_id(), "worker-tls-ip-1");
    let worker = TestWorker::spawn(runner);
    assert!(
        brain
            .handle
            .wait_until_online("worker-tls-ip-1", WAIT)
            .await,
        "worker must register with IP SAN verification"
    );
    let report = worker.stop().await;
    assert_eq!(report.exit, WorkerRunExit::Shutdown);
    assert_eq!(report.jobs_started, 0);
    brain.stop().await;
}

// ---------------------------------------------------------------------------
// 3. TLS negative: the worker trusts another CA, not the server's issuer.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tls_worker_with_wrong_ca_fails_handshake() {
    let server_ca = TestCa::new("pa-grpc-tls-server-ca");
    let other_ca = TestCa::new("pa-grpc-tls-other-ca");
    let (server_cert, server_key) = server_ca.issue_server();
    let brain = start_brain(
        BrainGrpcConfig::new()
            .with_tls(&server_cert, &server_key)
            .with_pairing_code("tls-pair-wrong-ca", "worker-wrong-ca"),
        1,
    )
    .await;
    let config = WorkerGrpcRunnerConfig::new(brain.https_ip_url(), "instance-wrong-ca")
        .with_pairing_code("tls-pair-wrong-ca")
        .with_tls_ca_pem(&other_ca.pem)
        .with_tls_domain("localhost");
    let error = timeout(WAIT, WorkerGrpcRunner::connect(config))
        .await
        .expect("connect attempt bounded")
        .expect_err("a CA that did not issue the server certificate must fail the handshake");
    assert!(
        matches!(error, WorkerGrpcError::Transport(_)),
        "expected a TLS transport failure, got {error:?}"
    );
    assert!(
        !brain
            .handle
            .wait_until_online("worker-wrong-ca", Duration::from_millis(300))
            .await,
        "no worker may register through a failed TLS handshake"
    );
    brain.stop().await;
}

// ---------------------------------------------------------------------------
// 4. TLS negative: trusted CA but the name does not match the certificate SAN.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tls_worker_with_wrong_domain_fails_handshake() {
    let ca = TestCa::new("pa-grpc-tls-domain-ca");
    let (server_cert, server_key) = ca.issue_server();
    let brain = start_brain(
        BrainGrpcConfig::new()
            .with_tls(&server_cert, &server_key)
            .with_pairing_code("tls-pair-wrong-domain", "worker-wrong-domain"),
        2,
    )
    .await;
    let config = WorkerGrpcRunnerConfig::new(brain.https_ip_url(), "instance-wrong-domain")
        .with_pairing_code("tls-pair-wrong-domain")
        .with_tls_ca_pem(&ca.pem)
        .with_tls_domain("not-the-server-name.example");
    let error = timeout(WAIT, WorkerGrpcRunner::connect(config))
        .await
        .expect("connect attempt bounded")
        .expect_err("a hostname absent from the server certificate SAN must fail the handshake");
    assert!(
        matches!(error, WorkerGrpcError::Transport(_)),
        "expected a TLS transport failure, got {error:?}"
    );
    assert!(
        !brain
            .handle
            .wait_until_online("worker-wrong-domain", Duration::from_millis(300))
            .await,
        "no worker may register through a failed hostname check"
    );
    brain.stop().await;
}

// ---------------------------------------------------------------------------
// 5. Configuration errors are rejected before any network I/O.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn tls_worker_rejects_tls_ca_with_http_brain_url_before_connecting() {
    let ca = TestCa::new("pa-grpc-tls-http-ca");
    let error = WorkerGrpcRunner::connect(
        WorkerGrpcRunnerConfig::new("http://127.0.0.1:1", "instance-tls-http")
            .with_pairing_code("pair")
            .with_tls_ca_pem(&ca.pem),
    )
    .await
    .expect_err("TLS configuration with a plaintext http:// URL must be rejected");
    assert!(
        matches!(&error, WorkerGrpcError::InvalidConfig(message) if message.contains("https://")),
        "expected InvalidConfig mentioning https://, got {error:?}"
    );
}

#[tokio::test]
async fn tls_worker_rejects_missing_or_malformed_tls_configuration() {
    let ca = TestCa::new("pa-grpc-tls-config-ca");
    let (server_cert, server_key) = ca.issue_server();
    let https = || {
        WorkerGrpcRunnerConfig::new("https://127.0.0.1:1", "instance-tls-config")
            .with_pairing_code("pair")
    };

    // https:// without an explicit CA is rejected; never system roots or plaintext.
    assert_invalid(
        WorkerGrpcRunner::connect(https()).await,
        "requires with_tls_ca_pem",
    );
    // Empty, malformed and non-certificate CA material.
    assert_invalid(
        WorkerGrpcRunner::connect(https().with_tls_ca_pem("")).await,
        "must not be empty",
    );
    assert_invalid(
        WorkerGrpcRunner::connect(https().with_tls_ca_pem(
            "-----BEGIN CERTIFICATE-----\nnot base64!\n-----END CERTIFICATE-----\n",
        ))
        .await,
        "not valid PEM",
    );
    assert_invalid(
        WorkerGrpcRunner::connect(https().with_tls_ca_pem("just some text")).await,
        "certificate",
    );
    assert_invalid(
        WorkerGrpcRunner::connect(https().with_tls_ca_pem(&server_key)).await,
        "certificate",
    );
    // Empty, whitespace-only and whitespace-containing domain overrides.
    for domain in ["", "   ", " localhost", "localhost ", "local host"] {
        assert_invalid(
            WorkerGrpcRunner::connect(https().with_tls_ca_pem(&ca.pem).with_tls_domain(domain))
                .await,
            "domain name",
        );
    }
    // Domain override / client identity without a CA.
    assert_invalid(
        WorkerGrpcRunner::connect(
            WorkerGrpcRunnerConfig::new("http://127.0.0.1:1", "instance-tls-domain")
                .with_pairing_code("pair")
                .with_tls_domain("localhost"),
        )
        .await,
        "require with_tls_ca_pem",
    );
    assert_invalid(
        WorkerGrpcRunner::connect(https().with_tls_client_identity(&server_cert, &server_key))
            .await,
        "requires with_tls_ca_pem",
    );
    // Malformed client identity material.
    assert_invalid(
        WorkerGrpcRunner::connect(
            https()
                .with_tls_ca_pem(&ca.pem)
                .with_tls_client_identity("", &server_key),
        )
        .await,
        "must not be empty",
    );
    assert_invalid(
        WorkerGrpcRunner::connect(
            https()
                .with_tls_ca_pem(&ca.pem)
                .with_tls_client_identity(&server_cert, "garbage"),
        )
        .await,
        "private key",
    );
    assert_invalid(
        WorkerGrpcRunner::connect(
            https()
                .with_tls_ca_pem(&ca.pem)
                .with_tls_client_identity(&server_key, &server_key),
        )
        .await,
        "certificate",
    );
}

#[test]
fn tls_brain_new_rejects_empty_and_malformed_tls_configuration() {
    let ca = TestCa::new("pa-grpc-tls-bad-server-ca");
    let (server_cert, server_key) = ca.issue_server();
    let new = |config: BrainGrpcConfig| BrainGrpcServer::new(BrainState::new(1), config);

    assert_invalid(
        new(BrainGrpcConfig::new().with_tls("", &server_key)),
        "must not be empty",
    );
    assert_invalid(
        new(BrainGrpcConfig::new().with_tls(&server_cert, "")),
        "must not be empty",
    );
    assert_invalid(
        new(BrainGrpcConfig::new().with_tls("not a pem", &server_key)),
        "server TLS certificate chain contains no PEM CERTIFICATE section",
    );
    assert_invalid(
        new(BrainGrpcConfig::new().with_tls(&server_cert, "not a pem")),
        "server TLS private key contains no supported PEM private key",
    );
    // Malformed base64 inside a recognized PEM section is a parse error.
    assert_invalid(
        new(BrainGrpcConfig::new().with_tls(
            "-----BEGIN CERTIFICATE-----\nnot base64!\n-----END CERTIFICATE-----\n",
            &server_key,
        )),
        "not valid PEM",
    );
    assert_invalid(
        new(BrainGrpcConfig::new().with_tls(
            &server_cert,
            "-----BEGIN PRIVATE KEY-----\nnot base64!\n-----END PRIVATE KEY-----\n",
        )),
        "not valid PEM",
    );
    // A private key is not a certificate chain and a certificate is not a key.
    assert_invalid(
        new(BrainGrpcConfig::new().with_tls(&server_key, &server_key)),
        "certificate",
    );
    assert_invalid(
        new(BrainGrpcConfig::new().with_tls(&server_cert, &server_cert)),
        "private key",
    );
    // mTLS client CA validation.
    assert_invalid(
        new(BrainGrpcConfig::new().with_mtls(&server_cert, &server_key, "")),
        "client CA certificate must not be empty",
    );
    assert_invalid(
        new(BrainGrpcConfig::new().with_mtls(&server_cert, &server_key, "garbage")),
        "client CA certificate contains no PEM CERTIFICATE section",
    );
    assert_invalid(
        new(BrainGrpcConfig::new().with_mtls(&server_cert, &server_key, &server_key)),
        "client CA certificate contains no PEM CERTIFICATE section",
    );
    assert_invalid(
        new(BrainGrpcConfig::new().with_tls_config(
            BrainTlsConfig::new(&server_cert, &server_key).with_client_ca_pem(""),
        )),
        "client CA certificate must not be empty",
    );
    // The same material succeeds when it is well formed.
    assert!(new(BrainGrpcConfig::new().with_tls(&server_cert, &server_key)).is_ok());
    assert!(new(BrainGrpcConfig::new().with_mtls(&server_cert, &server_key, &ca.pem)).is_ok());
    assert!(new(BrainGrpcConfig::new().with_tls_config(
        BrainTlsConfig::new(&server_cert, &server_key).with_client_ca_pem(&ca.pem),
    ))
    .is_ok());
}

// ---------------------------------------------------------------------------
// 6. Mutual TLS success: server verifies a client certificate from its client CA.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mtls_worker_with_trusted_client_identity_registers_and_runs_echo_job() {
    let server_ca = TestCa::new("pa-grpc-mtls-server-ca");
    let client_ca = TestCa::new("pa-grpc-mtls-client-ca");
    let (server_cert, server_key) = server_ca.issue_server();
    let (client_cert, client_key) = client_ca.issue_client("worker-tls-mtls-1");
    let brain = start_brain(
        BrainGrpcConfig::new()
            .with_mtls(&server_cert, &server_key, &client_ca.pem)
            .with_pairing_code("mtls-pair-1", "worker-tls-mtls-1")
            .with_heartbeat_config(fast_heartbeat(1)),
        11,
    )
    .await;
    let config = WorkerGrpcRunnerConfig::new(brain.https_ip_url(), "instance-mtls-1")
        .with_pairing_code("mtls-pair-1")
        .with_identity("mtls-alpha", std::env::consts::OS, "0.1-test")
        .with_capabilities(["echo"])
        .with_tls_ca_pem(&server_ca.pem)
        .with_tls_domain("localhost")
        .with_tls_client_identity(&client_cert, &client_key);
    let runner = connect_worker(config).await;
    assert_eq!(runner.worker_id(), "worker-tls-mtls-1");
    let worker = TestWorker::spawn(runner);
    assert!(
        brain
            .handle
            .wait_until_online("worker-tls-mtls-1", WAIT)
            .await,
        "mTLS worker must register"
    );
    let record = brain
        .handle
        .enqueue_job(JobSpec::new(
            "job-mtls-echo-1",
            "worker-tls-mtls-1",
            "echo",
            echo_ok_args(),
            10_000,
        ))
        .await
        .expect("enqueue over mTLS");
    assert_eq!(record.target_worker_id, "worker-tls-mtls-1");
    let terminal = brain
        .handle
        .wait_for_terminal("job-mtls-echo-1", WAIT)
        .await
        .expect("terminal result over mTLS");
    assert_eq!(terminal.state, AttemptState::Terminal);
    match terminal.terminal {
        Some(TerminalOutcome::Completed { terminal_id }) => assert!(!terminal_id.is_empty()),
        other => panic!("expected Completed, got {other:?}"),
    }
    let report = worker.stop().await;
    assert_eq!(report.exit, WorkerRunExit::Shutdown);
    assert_eq!(report.jobs_started, 1);
    assert_eq!(report.jobs_completed, 1);
    assert_eq!(report.jobs_failed, 0);
    brain.stop().await;
}

// ---------------------------------------------------------------------------
// 7. mTLS negative: a client without a certificate is rejected by the server.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mtls_worker_without_client_identity_fails_handshake() {
    let ca = TestCa::new("pa-grpc-mtls-required-ca");
    let (server_cert, server_key) = ca.issue_server();
    let brain = start_brain(
        BrainGrpcConfig::new()
            .with_mtls(&server_cert, &server_key, &ca.pem)
            .with_pairing_code("mtls-pair-missing", "worker-mtls-missing"),
        12,
    )
    .await;
    let config = WorkerGrpcRunnerConfig::new(brain.https_ip_url(), "instance-mtls-missing")
        .with_pairing_code("mtls-pair-missing")
        .with_tls_ca_pem(&ca.pem)
        .with_tls_domain("localhost");
    let error = timeout(WAIT, WorkerGrpcRunner::connect(config))
        .await
        .expect("connect attempt bounded")
        .expect_err("an mTLS server must reject a client that presents no certificate");
    assert!(
        matches!(
            error,
            WorkerGrpcError::Transport(_)
                | WorkerGrpcError::HandshakeTimeout(_)
                | WorkerGrpcError::Status(_)
        ),
        "expected a handshake/transport rejection, got {error:?}"
    );
    assert!(
        !brain
            .handle
            .wait_until_online("worker-mtls-missing", Duration::from_millis(300))
            .await,
        "no worker may register without the required client certificate"
    );
    brain.stop().await;
}

// ---------------------------------------------------------------------------
// 8. mTLS negative: a client certificate from an untrusted CA is rejected.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mtls_worker_with_client_certificate_from_untrusted_ca_fails_handshake() {
    let server_ca = TestCa::new("pa-grpc-mtls-untrusted-server-ca");
    let trusted_client_ca = TestCa::new("pa-grpc-mtls-trusted-client-ca");
    let untrusted_client_ca = TestCa::new("pa-grpc-mtls-untrusted-client-ca");
    let (server_cert, server_key) = server_ca.issue_server();
    let (client_cert, client_key) = untrusted_client_ca.issue_client("intruder");
    let brain = start_brain(
        BrainGrpcConfig::new()
            .with_mtls(&server_cert, &server_key, &trusted_client_ca.pem)
            .with_pairing_code("mtls-pair-untrusted", "worker-mtls-untrusted"),
        13,
    )
    .await;
    let config = WorkerGrpcRunnerConfig::new(brain.https_ip_url(), "instance-mtls-untrusted")
        .with_pairing_code("mtls-pair-untrusted")
        .with_tls_ca_pem(&server_ca.pem)
        .with_tls_domain("localhost")
        .with_tls_client_identity(&client_cert, &client_key);
    let error = timeout(WAIT, WorkerGrpcRunner::connect(config))
        .await
        .expect("connect attempt bounded")
        .expect_err("a client certificate issued by another CA must be rejected");
    assert!(
        matches!(
            error,
            WorkerGrpcError::Transport(_)
                | WorkerGrpcError::HandshakeTimeout(_)
                | WorkerGrpcError::Status(_)
        ),
        "expected a handshake/transport rejection, got {error:?}"
    );
    assert!(
        !brain
            .handle
            .wait_until_online("worker-mtls-untrusted", Duration::from_millis(300))
            .await,
        "no worker may register with an untrusted client certificate"
    );
    brain.stop().await;
}

// ---------------------------------------------------------------------------
// 9. Debug output must never expose private keys.
// ---------------------------------------------------------------------------

#[test]
fn tls_config_debug_output_redacts_private_keys() {
    let ca = TestCa::new("pa-grpc-tls-debug-ca");
    let (server_cert, server_key) = ca.issue_server();
    let (client_cert, client_key) = ca.issue_client("debug-client");

    let server_debug = format!(
        "{:?}",
        BrainGrpcConfig::new()
            .with_tls(&server_cert, &server_key)
            .with_heartbeat_config(fast_heartbeat(1))
    );
    assert!(server_debug.contains("BrainTlsConfig"));
    assert!(server_debug.contains("<redacted>"));
    assert!(!server_debug.contains("PRIVATE KEY"));
    assert!(!server_debug.contains(&server_key));

    let worker_debug = format!(
        "{:?}",
        WorkerGrpcRunnerConfig::new("https://127.0.0.1:1", "debug")
            .with_pairing_code("pair")
            .with_tls_ca_pem(&ca.pem)
            .with_tls_client_identity(&client_cert, &client_key)
    );
    assert!(worker_debug.contains("WorkerTlsIdentity"));
    assert!(worker_debug.contains("<redacted>"));
    assert!(!worker_debug.contains("PRIVATE KEY"));
    assert!(!worker_debug.contains(&client_key));

    let tls_debug = format!("{:?}", BrainTlsConfig::new(&server_cert, &server_key));
    assert!(tls_debug.contains("<redacted>"));
    assert!(!tls_debug.contains("PRIVATE KEY"));
}
