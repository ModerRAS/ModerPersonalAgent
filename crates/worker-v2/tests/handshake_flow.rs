//! Cross-module flow tests: Brain routing state machine <-> Worker session state machine,
//! driven directly with generated protobuf frames and the in-memory supervisor.
//! No network, no real process.

use personal_agent_worker_v2::pb;
use personal_agent_worker_v2::routing::{
    AttemptState, BrainState, DisconnectAction, JobSpec, TerminalOutcome, UnknownReason,
};
use personal_agent_worker_v2::worker_session::{
    AttemptTerminal, CancelOutcome, DisconnectOutcome, InMemorySupervisor, StartOutcome,
    WorkerSession, WorkerSessionConfig,
};

#[test]
fn dispatch_commit_start_complete_and_confirmed_cancel_flow_end_to_end() {
    let mut brain = BrainState::new(4);
    let mut worker = WorkerSession::new(WorkerSessionConfig::new("w1", "instance-1")).unwrap();
    let mut supervisor = InMemorySupervisor::new();
    let conn = worker.begin_connection().unwrap();

    // --- job 1: natural completion -----------------------------------------
    brain
        .enqueue(JobSpec::new(
            "job-1",
            "w1",
            "echo",
            "{\"text\":\"hello\"}",
            5_000,
        ))
        .unwrap();
    let d1 = brain.dispatch_next("w1", 1_000).unwrap().unwrap();
    let accepted = worker.accept_dispatch(conn, &d1).unwrap();
    assert_eq!(accepted.worker_id, "w1");
    assert_eq!(accepted.worker_id, d1.target_worker_id);
    brain.accept_dispatch(&accepted).unwrap();

    let committed = brain
        .commit_start("w1", "job-1", &d1.attempt_id, d1.fence_epoch)
        .unwrap();
    assert_eq!(committed.start_token, 1);
    let start = brain.take_job_start(&committed).unwrap();
    let StartOutcome::Started {
        frame: started,
        handle,
    } = worker
        .handle_job_start(conn, &start, 1_500, &mut supervisor)
        .unwrap()
    else {
        panic!("expected a successful spawn");
    };
    assert_eq!(started.start_token, start.start_token);
    brain.on_job_started(&started).unwrap();
    assert_eq!(brain.attempt("job-1").unwrap().state, AttemptState::Running);

    let result = pb::JobResult {
        job_id: "job-1".into(),
        attempt_id: d1.attempt_id.clone(),
        attempt_no: d1.attempt_no,
        fence_epoch: d1.fence_epoch,
        worker_id: "w1".into(),
        start_token: start.start_token,
        terminal_id: "term-1".into(),
        payload: Some(pb::job_result::Payload::InlineJson("{\"ok\":true}".into())),
    };
    worker.complete_job(conn, &result, &mut supervisor).unwrap();
    brain.on_job_result(&result).unwrap();
    assert_eq!(
        brain.attempt("job-1").unwrap().terminal,
        Some(TerminalOutcome::Completed {
            terminal_id: "term-1".into()
        })
    );
    assert!(!supervisor.is_running(&handle));
    assert_eq!(supervisor.running_count(), 0);
    assert!(worker.active_attempt().is_none());
    assert_eq!(
        worker.terminal("job-1", &d1.attempt_id).unwrap().terminal,
        AttemptTerminal::Completed {
            terminal_id: "term-1".into()
        }
    );

    // --- job 2: cancel confirmed by the supervisor --------------------------
    brain
        .enqueue(JobSpec::new("job-2", "w1", "sleep", "{}", 5_000))
        .unwrap();
    let d2 = brain.dispatch_next("w1", 2_000).unwrap().unwrap();
    assert_eq!(d2.job_id, "job-2");
    assert_eq!(d2.attempt_no, 1);
    let accepted = worker.accept_dispatch(conn, &d2).unwrap();
    brain.accept_dispatch(&accepted).unwrap();
    let committed = brain
        .commit_start("w1", "job-2", &d2.attempt_id, d2.fence_epoch)
        .unwrap();
    assert_eq!(committed.start_token, 2, "start tokens stay monotonic");
    let start = brain.take_job_start(&committed).unwrap();
    let StartOutcome::Started {
        frame: started,
        handle: handle2,
    } = worker
        .handle_job_start(conn, &start, 2_500, &mut supervisor)
        .unwrap()
    else {
        panic!("expected a successful spawn");
    };
    brain.on_job_started(&started).unwrap();

    let cancel = brain
        .request_cancel("w1", "job-2", &d2.attempt_id, d2.fence_epoch, "user")
        .unwrap();
    assert_eq!(
        brain.attempt("job-2").unwrap().state,
        AttemptState::Running,
        "a cancel request alone does not make the attempt terminal"
    );
    let outcome = worker
        .handle_cancel(conn, &cancel, &mut supervisor)
        .unwrap();
    let CancelOutcome::Confirmed {
        frame: Some(cancelled),
        evidence: Some(evidence),
        terminal: AttemptTerminal::Cancelled { reason },
    } = outcome
    else {
        panic!("expected a supervisor-confirmed cancellation");
    };
    assert!(evidence.confirmed);
    assert_eq!(reason, "user");
    assert!(cancelled.exit_confirmed);
    assert_eq!(cancelled.start_token, start.start_token);
    brain.on_job_cancelled(&cancelled).unwrap();
    assert_eq!(
        brain.attempt("job-2").unwrap().terminal,
        Some(TerminalOutcome::Cancelled)
    );
    assert!(!supervisor.is_running(&handle2));
    assert_eq!(supervisor.running_count(), 0);
    assert!(worker.active_attempt().is_none());

    // A late natural result cannot overwrite the confirmed cancellation on either side.
    let late = pb::JobResult {
        job_id: "job-2".into(),
        attempt_id: d2.attempt_id.clone(),
        attempt_no: d2.attempt_no,
        fence_epoch: d2.fence_epoch,
        worker_id: "w1".into(),
        start_token: start.start_token,
        terminal_id: "late".into(),
        payload: Some(pb::job_result::Payload::InlineJson("{}".into())),
    };
    assert!(brain.on_job_result(&late).is_err());
    assert_eq!(
        brain.attempt("job-2").unwrap().terminal,
        Some(TerminalOutcome::Cancelled)
    );
    assert!(matches!(
        worker.complete_job(conn, &late, &mut supervisor),
        Err(personal_agent_worker_v2::worker_session::SessionError::AlreadyTerminal { .. })
    ));
    assert_eq!(supervisor.terminate_calls(), 1);
}

#[test]
fn disconnect_before_start_requeues_but_disconnect_after_start_is_unknown() {
    let mut brain = BrainState::new(7);
    let mut worker = WorkerSession::new(WorkerSessionConfig::new("w1", "instance-1")).unwrap();
    let mut supervisor = InMemorySupervisor::new();
    let conn1 = worker.begin_connection().unwrap();
    brain
        .enqueue(JobSpec::new("job-a", "w1", "echo", "{}", 5_000))
        .unwrap();
    brain
        .enqueue(JobSpec::new("job-b", "w1", "echo", "{}", 5_000))
        .unwrap();

    // Dispatch, accept and commit job-a, but never hand out the JobStart frame.
    let d1 = brain.dispatch_next("w1", 1_000).unwrap().unwrap();
    let accepted = worker.accept_dispatch(conn1, &d1).unwrap();
    brain.accept_dispatch(&accepted).unwrap();
    let stale_commit = brain
        .commit_start("w1", "job-a", &d1.attempt_id, d1.fence_epoch)
        .unwrap();
    assert_eq!(stale_commit.start_token, 1);

    let report = brain.on_worker_disconnect("w1").unwrap();
    let DisconnectAction::Requeued {
        new_attempt_no: 2, ..
    } = &report.action
    else {
        panic!("expected requeue before JobStart was handed out");
    };
    let worker_report = worker.handle_disconnect(&mut supervisor);
    assert!(matches!(
        worker_report.outcome,
        DisconnectOutcome::AbandonedAccepted
    ));
    assert!(supervisor.spawned_specs().is_empty());
    assert_eq!(supervisor.terminate_calls(), 0);

    // Reconnect. The stale token-1 commit cannot be used; requeue gets attempt 2 / token 2.
    let conn2 = worker.begin_connection().unwrap();
    assert_eq!(conn2, 2);
    let d2 = brain.dispatch_next("w1", 2_000).unwrap().unwrap();
    assert_eq!(d2.job_id, "job-a");
    assert_eq!(d2.attempt_no, 2);
    assert_ne!(d2.attempt_id, d1.attempt_id);
    assert!(worker.accept_dispatch(conn1, &d2).is_err());
    let accepted = worker.accept_dispatch(conn2, &d2).unwrap();
    brain.accept_dispatch(&accepted).unwrap();
    let committed = brain
        .commit_start("w1", "job-a", &d2.attempt_id, d2.fence_epoch)
        .unwrap();
    assert_eq!(committed.start_token, 2);
    let start = brain.take_job_start(&committed).unwrap();
    let StartOutcome::Started {
        frame: started,
        handle,
    } = worker
        .handle_job_start(conn2, &start, 2_500, &mut supervisor)
        .unwrap()
    else {
        panic!("expected a successful spawn for attempt 2");
    };
    brain.on_job_started(&started).unwrap();
    assert_eq!(brain.attempt("job-a").unwrap().state, AttemptState::Running);
    assert_eq!(supervisor.spawned_specs().len(), 1);
    assert_eq!(supervisor.spawned_specs()[0].attempt_no, 2);
    assert_eq!(supervisor.spawned_specs()[0].start_token, 2);

    // Disconnect after JobStart was handed out: job-a becomes Unknown, never requeued.
    let report = brain.on_worker_disconnect("w1").unwrap();
    assert_eq!(report.job_id.as_deref(), Some("job-a"));
    assert_eq!(
        report.action,
        DisconnectAction::Unknown {
            reason: UnknownReason::DisconnectedAfterStart
        }
    );
    assert_eq!(
        brain.attempt("job-a").unwrap().terminal,
        Some(TerminalOutcome::Unknown {
            reason: UnknownReason::DisconnectedAfterStart
        })
    );
    let worker_report = worker.handle_disconnect(&mut supervisor);
    let DisconnectOutcome::CleanupConfirmed { evidence, terminal } = worker_report.outcome else {
        panic!("expected confirmed disconnect cleanup");
    };
    assert!(evidence.confirmed);
    assert!(matches!(terminal, AttemptTerminal::Unknown { .. }));
    assert!(!supervisor.is_running(&handle));
    assert_eq!(supervisor.running_count(), 0);

    // A late result for the unknown attempt is rejected on the Brain and cannot change it.
    let late_result = pb::JobResult {
        job_id: "job-a".into(),
        attempt_id: d2.attempt_id.clone(),
        attempt_no: d2.attempt_no,
        fence_epoch: d2.fence_epoch,
        worker_id: "w1".into(),
        start_token: start.start_token,
        terminal_id: "late".into(),
        payload: Some(pb::job_result::Payload::InlineJson("{}".into())),
    };
    assert!(brain.on_job_result(&late_result).is_err());
    assert_eq!(
        brain.attempt("job-a").unwrap().terminal,
        Some(TerminalOutcome::Unknown {
            reason: UnknownReason::DisconnectedAfterStart
        })
    );

    // The next FIFO job is job-b; job-a is not redispatched even under a fresh connection.
    let conn3 = worker.begin_connection().unwrap();
    assert_eq!(conn3, 3);
    let d3 = brain.dispatch_next("w1", 3_000).unwrap().unwrap();
    assert_eq!(d3.job_id, "job-b");
    assert_eq!(d3.attempt_no, 1);
    let accepted = worker.accept_dispatch(conn3, &d3).unwrap();
    brain.accept_dispatch(&accepted).unwrap();
    assert_eq!(
        brain.worker_snapshot("w1").in_flight_job.as_deref(),
        Some("job-b")
    );
    assert_eq!(brain.attempt("job-a").unwrap().attempt_no, 2);
    assert_eq!(
        brain.attempt("job-a").unwrap().state,
        AttemptState::Terminal
    );
}
