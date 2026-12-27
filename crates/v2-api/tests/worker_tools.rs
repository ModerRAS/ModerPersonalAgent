//! Real Brain/Worker process integration for the injected Worker ToolBackend.

use std::sync::Arc;
use std::time::{Duration, Instant};

use personal_agent_agent_loop::{CancelToken, ToolInvocation};
use personal_agent_engine::{ToolBackend, ToolExecutionResult};
use personal_agent_pi_ai::{ContentBlock, ToolDefinition};
use personal_agent_v2_api::{WorkerTool, WorkerToolBackend};
use personal_agent_worker_v2::grpc::{
    BrainGrpcConfig, BrainGrpcServer, ExitStatusHandler, WorkerGrpcError, WorkerGrpcRunner,
    WorkerGrpcRunnerConfig, WorkerRunReport,
};
use personal_agent_worker_v2::routing::{AttemptState, BrainState, TerminalOutcome};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(10);

struct Brain {
    handle: personal_agent_worker_v2::grpc::BrainGrpcHandle,
    url: String,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: Option<tokio::task::JoinHandle<Result<(), WorkerGrpcError>>>,
}

impl Brain {
    async fn start(pairing_code: &str, worker_id: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind Brain listener");
        let address = listener.local_addr().expect("Brain local address");
        let server = BrainGrpcServer::new(
            BrainState::new(23),
            BrainGrpcConfig::new().with_pairing_code(pairing_code, worker_id),
        )
        .expect("valid Brain config");
        let handle = server.handle();
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let join = tokio::spawn(async move {
            server
                .serve_listener(listener, async move {
                    let _ = shutdown_rx.await;
                })
                .await
        });
        Self {
            handle,
            url: format!("http://{address}"),
            shutdown_tx: Some(shutdown_tx),
            join: Some(join),
        }
    }

    async fn stop(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let join = self.join.take().expect("Brain join handle");
        match timeout(WAIT, join).await {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(error))) => panic!("Brain stopped with error: {error:?}"),
            Ok(Err(error)) => panic!("Brain task failed: {error:?}"),
            Err(_) => panic!("Brain did not stop within {WAIT:?}"),
        }
    }
}

impl Drop for Brain {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(join) = self.join.take() {
            join.abort();
        }
    }
}

struct Worker {
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: Option<tokio::task::JoinHandle<Result<WorkerRunReport, WorkerGrpcError>>>,
}

impl Worker {
    async fn start(url: &str, pairing_code: &str, worker_id: &str) -> Self {
        let runner = timeout(
            WAIT,
            WorkerGrpcRunner::connect(
                WorkerGrpcRunnerConfig::new(url, "tools-instance-1")
                    .with_pairing_code(pairing_code)
                    .with_identity("tools-test", std::env::consts::OS, "0.1-test")
                    .with_capabilities(["echo"]),
            ),
        )
        .await
        .expect("Worker connect bounded")
        .expect("real Worker connects and pairs");
        assert_eq!(runner.worker_id(), worker_id);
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

    async fn stop(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let join = self.join.take().expect("Worker join handle");
        match timeout(WAIT, join).await {
            Ok(Ok(Ok(_report))) => {}
            Ok(Ok(Err(error))) => panic!("Worker stopped with error: {error:?}"),
            Ok(Err(error)) => panic!("Worker task failed: {error:?}"),
            Err(_) => panic!("Worker did not stop within {WAIT:?}"),
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(join) = self.join.take() {
            join.abort();
        }
    }
}

fn definition(name: &str) -> ToolDefinition {
    ToolDefinition {
        name: name.to_owned(),
        description: "Run a harmless real OS process on one explicit Worker".to_owned(),
        parameters: json!({
            "type": "object",
            "required": ["argv"],
            "properties": {"argv": {"type": "array", "items": {"type": "string"}}}
        }),
    }
}

fn call(tool_name: &str, arguments: Value) -> ToolInvocation {
    ToolInvocation {
        turn: 1,
        tool_call_id: "worker-tool-call".to_owned(),
        tool_name: tool_name.to_owned(),
        arguments,
    }
}

fn exit_args(code: i32) -> Value {
    if cfg!(windows) {
        json!({"argv": ["cmd.exe", "/D", "/C", format!("exit {code}")]})
    } else {
        json!({"argv": ["/bin/sh", "-c", format!("exit {code}")]})
    }
}

fn long_running_args() -> Value {
    if cfg!(windows) {
        json!({"argv": ["cmd.exe", "/D", "/C", "ping -n 60 127.0.0.1 > nul"]})
    } else {
        json!({"argv": ["/bin/sh", "-c", "sleep 60"]})
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_worker_inline_success_failure_and_confirmed_cancel_reach_engine_outcomes() {
    let pairing = "pair-worker-tool-backend";
    let brain = Brain::start(pairing, "worker-tools").await;
    let worker = Worker::start(&brain.url, pairing, "worker-tools").await;
    assert!(brain.handle.wait_until_online("worker-tools", WAIT).await);

    let backend = Arc::new(
        WorkerToolBackend::new(
            brain.handle.clone(),
            [WorkerTool::requiring_approval(
                definition("echo"),
                "worker-tools",
                5_000,
                "policy-worker-tools-v1",
            )],
        )
        .expect("valid WorkerToolBackend"),
    );
    // This is the same coercible backend type accepted by V2Service::with_tools
    // and RunDriver::with_tools; no alternate mock ToolBackend is used here.
    let _injected: Arc<dyn ToolBackend> = backend.clone();

    // 1. A real OS process exits zero; ExitStatusHandler emits bounded inline JSON,
    //    the Brain persists it and the Engine-facing result is one text block.
    let success = backend
        .execute(&call("echo", exit_args(0)), &CancelToken::new())
        .await;
    let details = match success {
        ToolExecutionResult::Success { content, details } => {
            assert_eq!(
                content,
                vec![ContentBlock::Text {
                    text: r#"{"exit_code":0,"success":true}"#.to_owned()
                }]
            );
            details.expect("inline result metadata")
        }
        other => panic!("real Worker success mapped to {other:?}"),
    };
    assert_eq!(details["worker_id"], "worker-tools");
    assert_eq!(details["result_kind"], "inline_json");
    assert_eq!(details["content_delivered"], true);
    let success_job = details["job_id"].as_str().expect("success job id");
    let completed = brain
        .handle
        .attempt(success_job)
        .await
        .expect("success attempt");
    assert_eq!(completed.state, AttemptState::Terminal);
    assert!(matches!(
        completed.terminal,
        Some(TerminalOutcome::Completed { .. })
    ));
    assert!(brain.handle.job_result(success_job).await.is_some());

    // 2. A real nonzero exit is a definitive tool failure, not Unknown/Success.
    let failed = backend
        .execute(&call("echo", exit_args(7)), &CancelToken::new())
        .await;
    match failed {
        ToolExecutionResult::Failed { message, details } => {
            assert!(message.contains("PROCESS_EXIT_NONZERO"), "{message}");
            assert!(message.contains("code 7"), "{message}");
            let details = details.expect("failure metadata");
            assert_eq!(details["worker_id"], "worker-tools");
            assert_eq!(details["failure_code"], "PROCESS_EXIT_NONZERO");
            assert_eq!(details["retryable"], false);
            let job_id = details["job_id"].as_str().expect("failed job id");
            assert_eq!(
                brain.handle.attempt(job_id).await.unwrap().terminal,
                Some(TerminalOutcome::Failed {
                    code: "PROCESS_EXIT_NONZERO".to_owned(),
                    message: "process exited with code 7".to_owned(),
                    retryable: false,
                })
            );
        }
        other => panic!("real Worker nonzero exit mapped to {other:?}"),
    }

    // 3. Cancellation is returned only after the Worker confirms the real process
    //    tree stopped; cancellation never fabricates a terminal outcome.
    let cancel = CancelToken::new();
    let signal = cancel.clone();
    let task_backend = backend.clone();
    let task = tokio::spawn(async move {
        task_backend
            .execute(&call("echo", long_running_args()), &cancel)
            .await
    });
    let deadline = Instant::now() + Duration::from_secs(6);
    let job_id = loop {
        if let Some(job_id) = brain
            .handle
            .worker_snapshot("worker-tools")
            .await
            .in_flight_job
        {
            break job_id;
        }
        assert!(
            Instant::now() < deadline,
            "real Worker did not accept the long-running job"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    brain
        .handle
        .wait_for_state(&job_id, AttemptState::Running, Duration::from_secs(6))
        .await
        .expect("real process is Running before cancel is requested");
    signal.cancel();
    let cancelled = timeout(Duration::from_secs(10), task)
        .await
        .expect("backend cancellation bounded")
        .expect("backend task joined");
    match cancelled {
        ToolExecutionResult::Cancelled { message, details } => {
            assert!(message.contains("confirmed termination"));
            let details = details.expect("cancel metadata");
            assert_eq!(details["worker_id"], "worker-tools");
            assert_eq!(details["job_id"], job_id);
        }
        other => panic!("real Worker confirmed cancel mapped to {other:?}"),
    }
    let terminal = brain
        .handle
        .attempt(&job_id)
        .await
        .expect("cancelled attempt");
    assert_eq!(terminal.state, AttemptState::Terminal);
    assert_eq!(terminal.terminal, Some(TerminalOutcome::Cancelled));
    assert!(terminal.cancel_requested);
    assert!(brain.handle.job_result(&job_id).await.is_none());

    drop(backend);
    worker.stop().await;
    brain.stop().await;
}
