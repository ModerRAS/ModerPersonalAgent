use super::*;

const WORKER: &str = "w1";
const INSTANCE: &str = "inst-1";
const EPOCH: u64 = 7;

fn config() -> WorkerSessionConfig {
    WorkerSessionConfig::new(WORKER, INSTANCE)
}

fn new_session() -> WorkerSession {
    WorkerSession::new(config()).unwrap()
}

fn connect(session: &mut WorkerSession) -> ConnectionGeneration {
    session.begin_connection().unwrap()
}

fn dispatch(job: &str, attempt_no: u32, epoch: u64) -> pb::JobDispatch {
    pb::JobDispatch {
        job_id: job.into(),
        attempt_id: format!("{job}#e{epoch}#a{attempt_no}"),
        attempt_no,
        fence_epoch: epoch,
        target_worker_id: WORKER.into(),
        tool_name: "echo".into(),
        arguments_json: "{\"text\":\"hi\"}".into(),
        timeout_ms: 5_000,
        deadline_unix_ms: 100_000,
    }
}

fn start_from(dispatch: &pb::JobDispatch, token: u64) -> pb::JobStart {
    pb::JobStart {
        job_id: dispatch.job_id.clone(),
        attempt_id: dispatch.attempt_id.clone(),
        attempt_no: dispatch.attempt_no,
        fence_epoch: dispatch.fence_epoch,
        target_worker_id: dispatch.target_worker_id.clone(),
        start_token: token,
    }
}

fn result_from(
    dispatch: &pb::JobDispatch,
    token: u64,
    terminal_id: &str,
    inline_json: &str,
) -> pb::JobResult {
    pb::JobResult {
        job_id: dispatch.job_id.clone(),
        attempt_id: dispatch.attempt_id.clone(),
        attempt_no: dispatch.attempt_no,
        fence_epoch: dispatch.fence_epoch,
        worker_id: WORKER.into(),
        start_token: token,
        terminal_id: terminal_id.into(),
        payload: Some(pb::job_result::Payload::InlineJson(inline_json.into())),
    }
}

fn failed_from(dispatch: &pb::JobDispatch, token: u64, code: &str) -> pb::JobFailed {
    pb::JobFailed {
        job_id: dispatch.job_id.clone(),
        attempt_id: dispatch.attempt_id.clone(),
        attempt_no: dispatch.attempt_no,
        fence_epoch: dispatch.fence_epoch,
        worker_id: WORKER.into(),
        start_token: token,
        code: code.into(),
        message: "tool error".into(),
        retryable: false,
        failed_at_ms: 9_000,
    }
}

fn cancel_from(dispatch: &pb::JobDispatch, reason: &str) -> pb::JobCancel {
    pb::JobCancel {
        job_id: dispatch.job_id.clone(),
        attempt_id: dispatch.attempt_id.clone(),
        attempt_no: dispatch.attempt_no,
        fence_epoch: dispatch.fence_epoch,
        target_worker_id: WORKER.into(),
        reason: reason.into(),
    }
}

#[derive(Debug)]
struct Running {
    dispatch: pb::JobDispatch,
    start: pb::JobStart,
    handle: ProcessHandle,
    started: pb::JobStarted,
}

fn begin_running_on_accepted(
    session: &mut WorkerSession,
    connection: ConnectionGeneration,
    supervisor: &mut InMemorySupervisor,
    dispatch: &pb::JobDispatch,
    token: u64,
) -> Running {
    let start = start_from(dispatch, token);
    match session
        .handle_job_start(connection, &start, 4_000, supervisor)
        .unwrap()
    {
        StartOutcome::Started { frame, handle } => Running {
            dispatch: dispatch.clone(),
            start,
            handle,
            started: frame,
        },
        other => panic!("expected Started, got {other:?}"),
    }
}

fn begin_running(
    session: &mut WorkerSession,
    connection: ConnectionGeneration,
    supervisor: &mut InMemorySupervisor,
    job: &str,
    attempt_no: u32,
    epoch: u64,
    token: u64,
) -> Running {
    let dispatch = dispatch(job, attempt_no, epoch);
    session.accept_dispatch(connection, &dispatch).unwrap();
    begin_running_on_accepted(session, connection, supervisor, &dispatch, token)
}

#[test]
fn config_validation_connections_and_generations() {
    for bad in [
        WorkerSessionConfig::new("", INSTANCE),
        WorkerSessionConfig::new("   ", INSTANCE),
        WorkerSessionConfig::new(WORKER, ""),
        WorkerSessionConfig::new(WORKER, INSTANCE).with_cancel_confirm_timeout_ms(0),
        WorkerSessionConfig::new(WORKER, INSTANCE).with_cleanup_timeout_ms(0),
        WorkerSessionConfig::new(WORKER, INSTANCE).with_max_terminal_history(0),
    ] {
        assert!(matches!(
            WorkerSession::new(bad),
            Err(SessionError::InvalidConfig(_))
        ));
    }
    // An inline limit of zero is valid (it simply forbids inline results).
    assert!(WorkerSession::new(config().with_max_inline_result_bytes(0)).is_ok());

    let mut session = new_session();
    let mut supervisor = InMemorySupervisor::new();
    assert!(!session.is_connected());
    assert_eq!(session.connection_generation(), 0);
    assert_eq!(session.highest_fence_epoch(), 0);
    assert_eq!(session.last_start_token(), 0);
    assert!(session.active_attempt().is_none());
    assert!(session.pending_cleanup().is_none());

    // Disconnected sessions reject all frames.
    let d = dispatch("a", 1, EPOCH);
    assert_eq!(
        session.accept_dispatch(0, &d),
        Err(SessionError::NotConnected)
    );
    assert_eq!(
        session.handle_job_start(0, &start_from(&d, 1), 1, &mut supervisor),
        Err(SessionError::NotConnected)
    );

    let first = connect(&mut session);
    assert_eq!(first, 1);
    assert!(session.is_connected());
    assert_eq!(
        session.begin_connection(),
        Err(SessionError::AlreadyConnected)
    );
    assert_eq!(
        session.accept_dispatch(0, &d),
        Err(SessionError::WrongConnection { current: 1, got: 0 })
    );
    assert!(session.active_attempt().is_none());

    let report = session.handle_disconnect(&mut supervisor);
    assert!(matches!(report.outcome, DisconnectOutcome::Idle));
    assert_eq!(report.job_id, None);
    assert!(!session.is_connected());
    assert_eq!(
        session.accept_dispatch(first, &d),
        Err(SessionError::NotConnected)
    );

    let second = connect(&mut session);
    assert_eq!(second, 2);
    assert_eq!(
        session.accept_dispatch(first, &d),
        Err(SessionError::WrongConnection { current: 2, got: 1 })
    );
    session.accept_dispatch(second, &d).unwrap();
    assert_eq!(session.active_attempt().unwrap().job_id, "a");
}

#[test]
fn dispatch_rejects_wrong_target_stale_epoch_bad_fields_and_busy() {
    let mut supervisor = InMemorySupervisor::new();
    let mut session = new_session();
    let conn = connect(&mut session);

    // Wrong target (this Worker is w1).
    let mut wrong_target = dispatch("other", 1, EPOCH);
    wrong_target.target_worker_id = "w2".into();
    assert_eq!(
        session.accept_dispatch(conn, &wrong_target),
        Err(SessionError::TargetMismatch {
            worker: WORKER.into(),
            target: "w2".into()
        })
    );
    assert_eq!(session.highest_fence_epoch(), 0);
    assert!(session.active_attempt().is_none());

    // Malformed fields are rejected without consuming the epoch.
    let mut bad = dispatch("bad", 1, 5);
    bad.job_id = "  ".into();
    assert!(matches!(
        session.accept_dispatch(conn, &bad),
        Err(SessionError::InvalidFrame(_))
    ));
    let mut bad = dispatch("bad", 1, 5);
    bad.attempt_id = String::new();
    assert!(matches!(
        session.accept_dispatch(conn, &bad),
        Err(SessionError::InvalidFrame(_))
    ));
    let bad = dispatch("bad", 0, 5);
    assert!(matches!(
        session.accept_dispatch(conn, &bad),
        Err(SessionError::InvalidFrame(_))
    ));
    let mut bad = dispatch("bad", 1, 5);
    bad.tool_name = String::new();
    assert!(matches!(
        session.accept_dispatch(conn, &bad),
        Err(SessionError::InvalidFrame(_))
    ));
    let mut bad = dispatch("bad", 1, 5);
    bad.timeout_ms = 0;
    assert!(matches!(
        session.accept_dispatch(conn, &bad),
        Err(SessionError::InvalidFrame(_))
    ));
    assert_eq!(session.highest_fence_epoch(), 0);
    assert!(session.active_attempt().is_none());

    // First real dispatch is accepted and records epoch 5.
    let d_a = dispatch("a", 1, 5);
    let accepted = session.accept_dispatch(conn, &d_a).unwrap();
    assert_eq!(
        accepted,
        pb::JobAccepted {
            job_id: "a".into(),
            attempt_id: "a#e5#a1".into(),
            attempt_no: 1,
            fence_epoch: 5,
            worker_id: WORKER.into(),
        }
    );
    assert_eq!(session.highest_fence_epoch(), 5);
    let view = session.active_attempt().unwrap();
    assert_eq!(view.phase, ActivePhase::Accepted);
    assert_eq!(view.start_token, None);

    // Stale epoch is rejected even while busy.
    assert_eq!(
        session.accept_dispatch(conn, &dispatch("old", 1, 4)),
        Err(SessionError::StaleEpoch { got: 4, highest: 5 })
    );
    // Any second attempt while busy is rejected; a higher epoch is not consumed.
    for epoch in [5, 6] {
        assert_eq!(
            session.accept_dispatch(conn, &dispatch("b", 1, epoch)),
            Err(SessionError::Busy {
                job_id: "a".into(),
                attempt_id: "a#e5#a1".into()
            })
        );
    }
    assert_eq!(session.highest_fence_epoch(), 5);
    assert_eq!(session.active_attempt().unwrap().job_id, "a");

    // Complete a, then a higher-epoch dispatch is accepted and raises the highest epoch.
    let running = begin_running_on_accepted(&mut session, conn, &mut supervisor, &d_a, 1);
    session
        .complete_job(conn, &result_from(&d_a, 1, "t-a", "{}"), &mut supervisor)
        .unwrap();
    assert!(session.active_attempt().is_none());
    assert!(!supervisor.is_running(&running.handle));
    assert_eq!(
        session.accept_dispatch(conn, &dispatch("c", 1, 6)),
        Ok(pb::JobAccepted {
            job_id: "c".into(),
            attempt_id: "c#e6#a1".into(),
            attempt_no: 1,
            fence_epoch: 6,
            worker_id: WORKER.into(),
        })
    );
    assert_eq!(session.highest_fence_epoch(), 6);
    assert_eq!(session.active_attempt().unwrap().job_id, "c");
}

#[test]
fn job_start_requires_accepted_attempt_current_connection_identity_and_monotonic_token() {
    let mut supervisor = InMemorySupervisor::new();
    let mut session = new_session();
    let conn = connect(&mut session);
    let d = dispatch("a", 1, EPOCH);

    // Nothing accepted yet: a JobStart must not spawn anything.
    assert_eq!(
        session.handle_job_start(conn, &start_from(&d, 10), 1_000, &mut supervisor),
        Err(SessionError::NoActiveAttempt)
    );
    assert!(supervisor.spawned_specs().is_empty());

    session.accept_dispatch(conn, &d).unwrap();
    let good = start_from(&d, 10);

    assert_eq!(
        session.handle_job_start(0, &good, 1_000, &mut supervisor),
        Err(SessionError::WrongConnection { current: 1, got: 0 })
    );
    let mut wrong_target = good.clone();
    wrong_target.target_worker_id = "w2".into();
    assert_eq!(
        session.handle_job_start(conn, &wrong_target, 1_000, &mut supervisor),
        Err(SessionError::TargetMismatch {
            worker: WORKER.into(),
            target: "w2".into()
        })
    );
    let mut stale_epoch = good.clone();
    stale_epoch.fence_epoch = EPOCH - 1;
    assert_eq!(
        session.handle_job_start(conn, &stale_epoch, 1_000, &mut supervisor),
        Err(SessionError::StaleEpoch {
            got: EPOCH - 1,
            highest: EPOCH
        })
    );
    let mut future_epoch = good.clone();
    future_epoch.fence_epoch = EPOCH + 1;
    assert_eq!(
        session.handle_job_start(conn, &future_epoch, 1_000, &mut supervisor),
        Err(SessionError::EpochMismatch {
            expected: EPOCH,
            got: EPOCH + 1
        })
    );
    let mut wrong_job = good.clone();
    wrong_job.job_id = "b".into();
    assert!(matches!(
        session.handle_job_start(conn, &wrong_job, 1_000, &mut supervisor),
        Err(SessionError::AttemptMismatch { .. })
    ));
    let mut wrong_attempt = good.clone();
    wrong_attempt.attempt_id = "a#e7#a9".into();
    assert!(matches!(
        session.handle_job_start(conn, &wrong_attempt, 1_000, &mut supervisor),
        Err(SessionError::AttemptMismatch { .. })
    ));
    let mut wrong_no = good.clone();
    wrong_no.attempt_no = 2;
    assert!(matches!(
        session.handle_job_start(conn, &wrong_no, 1_000, &mut supervisor),
        Err(SessionError::AttemptMismatch { .. })
    ));
    // Token zero is never a valid monotonic token.
    assert_eq!(
        session.handle_job_start(conn, &start_from(&d, 0), 1_000, &mut supervisor),
        Err(SessionError::StaleStartToken { last: 0, got: 0 })
    );

    // None of the rejected frames spawned, consumed the token or changed the phase.
    assert!(supervisor.spawned_specs().is_empty());
    assert_eq!(session.last_start_token(), 0);
    assert_eq!(
        session.active_attempt().unwrap().phase,
        ActivePhase::Accepted
    );
    assert_eq!(session.active_attempt().unwrap().start_token, None);

    let outcome = session
        .handle_job_start(conn, &good, 12_345, &mut supervisor)
        .unwrap();
    let StartOutcome::Started { frame, handle } = outcome else {
        panic!("expected spawn success");
    };
    assert_eq!(frame.job_id, "a");
    assert_eq!(frame.attempt_id, "a#e7#a1");
    assert_eq!(frame.attempt_no, 1);
    assert_eq!(frame.fence_epoch, EPOCH);
    assert_eq!(frame.worker_id, WORKER);
    assert_eq!(frame.start_token, 10);
    assert_eq!(frame.started_at_ms, 12_345);
    assert_eq!(handle.start_token, 10);
    assert_eq!(handle.job_id, "a");
    assert_eq!(handle.attempt_id, "a#e7#a1");
    assert_eq!(session.last_start_token(), 10);
    assert_eq!(supervisor.spawned_specs().len(), 1);
    let spec = &supervisor.spawned_specs()[0];
    assert_eq!(spec.job_id, "a");
    assert_eq!(spec.attempt_id, "a#e7#a1");
    assert_eq!(spec.attempt_no, 1);
    assert_eq!(spec.fence_epoch, EPOCH);
    assert_eq!(spec.worker_id, WORKER);
    assert_eq!(spec.start_token, 10);
    assert_eq!(spec.tool_name, "echo");
    assert_eq!(spec.arguments_json, "{\"text\":\"hi\"}");
    assert_eq!(spec.timeout_ms, 5_000);
    assert_eq!(spec.deadline_unix_ms, 100_000);
    assert_eq!(supervisor.running_count(), 1);
    assert!(supervisor.is_running(&handle));
    let view = session.active_attempt().unwrap();
    assert_eq!(view.phase, ActivePhase::Running);
    assert_eq!(view.start_token, Some(10));
    assert_eq!(view.last_cleanup_error, None);

    // A duplicate JobStart for the running attempt is rejected and cannot spawn again.
    assert_eq!(
        session.handle_job_start(conn, &good, 2_000, &mut supervisor),
        Err(SessionError::InvalidPhase {
            phase: ActivePhase::Running,
            frame: "JobStart"
        })
    );
    assert_eq!(supervisor.spawned_specs().len(), 1);
    assert_eq!(supervisor.running_count(), 1);
    assert_eq!(session.last_start_token(), 10);
}

#[test]
fn spawn_failure_reports_job_failed_consumes_token_and_keeps_worker_free() {
    let mut supervisor = InMemorySupervisor::new();
    let mut session = new_session();
    let conn = connect(&mut session);
    let d_a = dispatch("a", 1, 1);
    session.accept_dispatch(conn, &d_a).unwrap();
    supervisor.fail_next_spawn("boom");

    let outcome = session
        .handle_job_start(conn, &start_from(&d_a, 5), 7_000, &mut supervisor)
        .unwrap();
    let StartOutcome::Failed { frame, error } = outcome else {
        panic!("expected spawn failure");
    };
    assert_eq!(error, SupervisorError::SpawnFailed("boom".into()));
    assert_eq!(frame.job_id, "a");
    assert_eq!(frame.attempt_id, "a#e1#a1");
    assert_eq!(frame.attempt_no, 1);
    assert_eq!(frame.fence_epoch, 1);
    assert_eq!(frame.worker_id, WORKER);
    assert_eq!(frame.start_token, 5);
    assert_eq!(frame.code, "SPAWN_FAILED");
    assert_eq!(frame.message, "spawn failed: boom");
    assert!(!frame.retryable);
    assert_eq!(frame.failed_at_ms, 7_000);
    assert_eq!(session.last_start_token(), 5);
    assert!(session.active_attempt().is_none());
    assert!(supervisor.spawned_specs().is_empty());
    assert_eq!(supervisor.running_count(), 0);
    assert_eq!(supervisor.terminate_calls(), 0);
    let record = session.terminal("a", "a#e1#a1").unwrap();
    assert_eq!(
        record.terminal,
        AttemptTerminal::Failed {
            code: "SPAWN_FAILED".into()
        }
    );
    assert_eq!(record.start_token, Some(5));

    // Replaying the JobStart (same or newer token) cannot spawn or reset the attempt.
    for token in [5, 6] {
        assert!(matches!(
            session.handle_job_start(conn, &start_from(&d_a, token), 8_000, &mut supervisor),
            Err(SessionError::AlreadyTerminal { .. })
        ));
    }
    assert!(supervisor.spawned_specs().is_empty());
    assert_eq!(session.last_start_token(), 5);

    // A new job cannot reuse the already consumed token either.
    let d_b = dispatch("b", 1, 1);
    session.accept_dispatch(conn, &d_b).unwrap();
    for token in [5, 4] {
        assert_eq!(
            session.handle_job_start(conn, &start_from(&d_b, token), 9_000, &mut supervisor),
            Err(SessionError::StaleStartToken {
                last: 5,
                got: token
            })
        );
    }
    assert_eq!(
        session.active_attempt().unwrap().phase,
        ActivePhase::Accepted
    );
    assert_eq!(session.last_start_token(), 5);
    let outcome = session
        .handle_job_start(conn, &start_from(&d_b, 6), 9_000, &mut supervisor)
        .unwrap();
    let StartOutcome::Started { handle, .. } = outcome else {
        panic!("expected token 6 to start the next job");
    };
    assert_eq!(handle.start_token, 6);
    assert_eq!(session.last_start_token(), 6);
    assert_eq!(supervisor.spawned_specs().len(), 1);
    assert_eq!(supervisor.running_count(), 1);
}

#[test]
fn completion_requires_running_attempt_matching_identity_token_and_bounded_payload() {
    let mut supervisor = InMemorySupervisor::new();
    let mut session = WorkerSession::new(config().with_max_inline_result_bytes(8)).unwrap();
    let conn = connect(&mut session);
    let d_a = dispatch("a", 1, EPOCH);
    session.accept_dispatch(conn, &d_a).unwrap();

    // An accepted attempt has no running process yet.
    let early = result_from(&d_a, 1, "term-a", "{}");
    assert_eq!(
        session.complete_job(conn, &early, &mut supervisor),
        Err(SessionError::InvalidPhase {
            phase: ActivePhase::Accepted,
            frame: "JobResult"
        })
    );
    assert_eq!(
        session.active_attempt().unwrap().phase,
        ActivePhase::Accepted
    );
    assert!(supervisor.released_handles().is_empty());

    let running = begin_running_on_accepted(&mut session, conn, &mut supervisor, &d_a, 1);
    let good = result_from(&d_a, 1, "term-a", "12345678");

    assert_eq!(
        session.complete_job(0, &good, &mut supervisor),
        Err(SessionError::WrongConnection { current: 1, got: 0 })
    );
    let mut wrong_worker = good.clone();
    wrong_worker.worker_id = "w2".into();
    assert_eq!(
        session.complete_job(conn, &wrong_worker, &mut supervisor),
        Err(SessionError::TargetMismatch {
            worker: WORKER.into(),
            target: "w2".into()
        })
    );
    let mut stale_epoch = good.clone();
    stale_epoch.fence_epoch = EPOCH - 1;
    assert_eq!(
        session.complete_job(conn, &stale_epoch, &mut supervisor),
        Err(SessionError::StaleEpoch {
            got: EPOCH - 1,
            highest: EPOCH
        })
    );
    let mut future_epoch = good.clone();
    future_epoch.fence_epoch = EPOCH + 1;
    assert_eq!(
        session.complete_job(conn, &future_epoch, &mut supervisor),
        Err(SessionError::EpochMismatch {
            expected: EPOCH,
            got: EPOCH + 1
        })
    );
    let mut wrong_attempt = good.clone();
    wrong_attempt.attempt_id = "a#e7#a9".into();
    assert!(matches!(
        session.complete_job(conn, &wrong_attempt, &mut supervisor),
        Err(SessionError::AttemptMismatch { .. })
    ));
    let mut wrong_no = good.clone();
    wrong_no.attempt_no = 2;
    assert!(matches!(
        session.complete_job(conn, &wrong_no, &mut supervisor),
        Err(SessionError::AttemptMismatch { .. })
    ));
    let mut wrong_job = good.clone();
    wrong_job.job_id = "b".into();
    assert!(matches!(
        session.complete_job(conn, &wrong_job, &mut supervisor),
        Err(SessionError::AttemptMismatch { .. })
    ));
    let mut wrong_token = good.clone();
    wrong_token.start_token = 2;
    assert_eq!(
        session.complete_job(conn, &wrong_token, &mut supervisor),
        Err(SessionError::StartTokenMismatch {
            expected: 1,
            got: 2
        })
    );

    // Invalid payloads: empty terminal id, missing payload, empty inline, too
    // large inline, empty artifact id, malformed artifact digest.
    let mut bad = good.clone();
    bad.terminal_id = "  ".into();
    assert!(matches!(
        session.complete_job(conn, &bad, &mut supervisor),
        Err(SessionError::InvalidResult(_))
    ));
    let mut bad = good.clone();
    bad.payload = None;
    assert!(matches!(
        session.complete_job(conn, &bad, &mut supervisor),
        Err(SessionError::InvalidResult(_))
    ));
    let mut bad = good.clone();
    bad.payload = Some(pb::job_result::Payload::InlineJson(String::new()));
    assert!(matches!(
        session.complete_job(conn, &bad, &mut supervisor),
        Err(SessionError::InvalidResult(_))
    ));
    let mut bad = good.clone();
    bad.payload = Some(pb::job_result::Payload::InlineJson("123456789".into()));
    assert!(matches!(
        session.complete_job(conn, &bad, &mut supervisor),
        Err(SessionError::InvalidResult(_))
    ));
    let mut bad = good.clone();
    bad.payload = Some(pb::job_result::Payload::Artifact(pb::ArtifactRef {
        artifact_id: "  ".into(),
        size_bytes: 1,
        sha256_hex: "a".repeat(64),
    }));
    assert!(matches!(
        session.complete_job(conn, &bad, &mut supervisor),
        Err(SessionError::InvalidResult(_))
    ));
    let mut bad = good.clone();
    bad.payload = Some(pb::job_result::Payload::Artifact(pb::ArtifactRef {
        artifact_id: "art-1".into(),
        size_bytes: 1,
        sha256_hex: "zz".into(),
    }));
    assert!(matches!(
        session.complete_job(conn, &bad, &mut supervisor),
        Err(SessionError::InvalidResult(_))
    ));

    // No rejected completion mutated the attempt, the archive or the supervisor.
    let view = session.active_attempt().unwrap();
    assert_eq!(view.phase, ActivePhase::Running);
    assert_eq!(view.start_token, Some(1));
    assert_eq!(session.terminal_history_len(), 0);
    assert!(supervisor.is_running(&running.handle));
    assert!(supervisor.released_handles().is_empty());
    assert_eq!(supervisor.running_count(), 1);

    // Exact byte-cap inline result is accepted and archives the real terminal.
    session.complete_job(conn, &good, &mut supervisor).unwrap();
    assert!(session.active_attempt().is_none());
    assert_eq!(
        supervisor.released_handles(),
        std::slice::from_ref(&running.handle)
    );
    assert!(!supervisor.is_running(&running.handle));
    assert_eq!(supervisor.running_count(), 0);
    let record = session.terminal("a", "a#e7#a1").unwrap();
    assert_eq!(
        record.terminal,
        AttemptTerminal::Completed {
            terminal_id: "term-a".into()
        }
    );
    assert_eq!(record.start_token, Some(1));
    assert_eq!(record.attempt_no, 1);
    assert_eq!(record.fence_epoch, EPOCH);

    // Duplicate completion returns AlreadyTerminal and does not release twice.
    let completed = AttemptTerminal::Completed {
        terminal_id: "term-a".into(),
    };
    assert_eq!(
        session.complete_job(conn, &good, &mut supervisor),
        Err(SessionError::AlreadyTerminal {
            job_id: "a".into(),
            attempt_id: "a#e7#a1".into(),
            terminal: completed.clone()
        })
    );
    assert_eq!(supervisor.released_handles().len(), 1);
    assert_eq!(session.terminal_history_len(), 1);

    // With no active attempt and no history entry, a result is a stray frame.
    let d_ghost = dispatch("ghost", 1, EPOCH);
    assert_eq!(
        session.complete_job(conn, &result_from(&d_ghost, 1, "t", "{}"), &mut supervisor),
        Err(SessionError::NoActiveAttempt)
    );

    // Artifact-referenced result works on the next job without inline bytes.
    let running_b = begin_running(&mut session, conn, &mut supervisor, "b", 1, EPOCH, 2);
    let mut artifact_result = result_from(&running_b.dispatch, 2, "term-b", "ignored");
    artifact_result.payload = Some(pb::job_result::Payload::Artifact(pb::ArtifactRef {
        artifact_id: "art-1".into(),
        size_bytes: 42,
        sha256_hex: "0123456789abcdef".repeat(4),
    }));
    session
        .complete_job(conn, &artifact_result, &mut supervisor)
        .unwrap();
    assert_eq!(
        session.terminal("b", "b#e7#a1").unwrap().terminal,
        AttemptTerminal::Completed {
            terminal_id: "term-b".into()
        }
    );
    assert!(!supervisor.is_running(&running_b.handle));
}

#[test]
fn failure_requires_running_attempt_and_archives_the_real_failure() {
    let mut supervisor = InMemorySupervisor::new();
    let mut session = new_session();
    let conn = connect(&mut session);
    let d_a = dispatch("a", 1, EPOCH);
    session.accept_dispatch(conn, &d_a).unwrap();
    assert_eq!(
        session.fail_job(conn, &failed_from(&d_a, 1, "EARLY"), &mut supervisor),
        Err(SessionError::InvalidPhase {
            phase: ActivePhase::Accepted,
            frame: "JobFailed"
        })
    );
    assert_eq!(
        session.active_attempt().unwrap().phase,
        ActivePhase::Accepted
    );

    let running = begin_running_on_accepted(&mut session, conn, &mut supervisor, &d_a, 1);
    let mut wrong_token = failed_from(&d_a, 1, "TOOL_ERROR");
    wrong_token.start_token = 2;
    assert_eq!(
        session.fail_job(conn, &wrong_token, &mut supervisor),
        Err(SessionError::StartTokenMismatch {
            expected: 1,
            got: 2
        })
    );
    let mut wrong_worker = failed_from(&d_a, 1, "TOOL_ERROR");
    wrong_worker.worker_id = "w2".into();
    assert!(matches!(
        session.fail_job(conn, &wrong_worker, &mut supervisor),
        Err(SessionError::TargetMismatch { .. })
    ));
    assert_eq!(
        session.fail_job(conn, &failed_from(&d_a, 1, "   "), &mut supervisor),
        Err(SessionError::InvalidFrame(
            "JobFailed.code must be non-empty"
        ))
    );
    assert_eq!(session.terminal_history_len(), 0);
    assert!(supervisor.is_running(&running.handle));
    assert!(supervisor.released_handles().is_empty());

    let mut failed = failed_from(&d_a, 1, "TOOL_ERROR");
    failed.message = "exit status 2".into();
    failed.retryable = true;
    session.fail_job(conn, &failed, &mut supervisor).unwrap();
    assert!(session.active_attempt().is_none());
    assert_eq!(
        supervisor.released_handles(),
        std::slice::from_ref(&running.handle)
    );
    assert!(!supervisor.is_running(&running.handle));
    assert_eq!(supervisor.running_count(), 0);
    let record = session.terminal("a", "a#e7#a1").unwrap();
    assert_eq!(
        record.terminal,
        AttemptTerminal::Failed {
            code: "TOOL_ERROR".into()
        }
    );
    assert_eq!(record.start_token, Some(1));

    // A late failure, late cancel or late result cannot replace the real failure.
    assert!(matches!(
        session.fail_job(conn, &failed, &mut supervisor),
        Err(SessionError::AlreadyTerminal { .. })
    ));
    assert_eq!(supervisor.released_handles().len(), 1);
    let cancel = cancel_from(&d_a, "late");
    let outcome = session
        .handle_cancel(conn, &cancel, &mut supervisor)
        .unwrap();
    let CancelOutcome::AlreadyTerminal { terminal } = outcome else {
        panic!("late cancel after failure must not cancel");
    };
    assert_eq!(
        terminal,
        AttemptTerminal::Failed {
            code: "TOOL_ERROR".into()
        }
    );
    assert_eq!(supervisor.terminate_calls(), 0);
    assert!(session.active_attempt().is_none());
    assert_eq!(
        session.terminal("a", "a#e7#a1").unwrap().terminal,
        AttemptTerminal::Failed {
            code: "TOOL_ERROR".into()
        }
    );
}

#[test]
fn natural_completion_then_late_cancel_preserves_the_real_terminal() {
    let mut supervisor = InMemorySupervisor::new();
    let mut session = new_session();
    let conn = connect(&mut session);
    let running = begin_running(&mut session, conn, &mut supervisor, "a", 1, EPOCH, 1);
    let result = result_from(&running.dispatch, 1, "term-a", "{\"done\":true}");
    session
        .complete_job(conn, &result, &mut supervisor)
        .unwrap();
    let completed = AttemptTerminal::Completed {
        terminal_id: "term-a".into(),
    };
    assert_eq!(
        session.terminal("a", "a#e7#a1").unwrap().terminal,
        completed
    );

    let cancel = cancel_from(&running.dispatch, "too-late");
    let outcome = session
        .handle_cancel(conn, &cancel, &mut supervisor)
        .unwrap();
    let CancelOutcome::AlreadyTerminal { terminal } = outcome else {
        panic!("late cancel after natural completion must not produce JobCancelled");
    };
    assert_eq!(terminal, completed);
    assert_eq!(
        supervisor.terminate_calls(),
        0,
        "no termination after natural completion"
    );
    assert!(!supervisor.is_running(&running.handle));
    assert!(session.active_attempt().is_none());
    assert_eq!(session.terminal_history_len(), 1);
    assert_eq!(
        session.terminal("a", "a#e7#a1").unwrap().terminal,
        AttemptTerminal::Completed {
            terminal_id: "term-a".into()
        }
    );

    // A cancel from an older epoch is rejected at the protocol layer as well.
    let mut stale = cancel.clone();
    stale.fence_epoch = EPOCH - 1;
    assert_eq!(
        session.handle_cancel(conn, &stale, &mut supervisor),
        Err(SessionError::StaleEpoch {
            got: EPOCH - 1,
            highest: EPOCH
        })
    );
    assert_eq!(supervisor.terminate_calls(), 0);
    // A duplicate completion still sees the preserved Completed terminal.
    assert_eq!(
        session.complete_job(conn, &result, &mut supervisor),
        Err(SessionError::AlreadyTerminal {
            job_id: "a".into(),
            attempt_id: "a#e7#a1".into(),
            terminal: completed.clone()
        })
    );
    assert_eq!(
        session.terminal("a", "a#e7#a1").unwrap().terminal,
        completed
    );
}

#[test]
fn cancel_is_unconfirmed_until_supervisor_confirms_exit_then_emits_job_cancelled() {
    let mut supervisor = InMemorySupervisor::new();
    let mut session = WorkerSession::new(
        config()
            .with_cancel_confirm_timeout_ms(4_321)
            .with_cleanup_timeout_ms(8_765),
    )
    .unwrap();
    let conn = connect(&mut session);
    let running = begin_running(&mut session, conn, &mut supervisor, "a", 1, EPOCH, 1);
    let cancel = cancel_from(&running.dispatch, "user requested");

    // 1. Supervisor cannot confirm: no JobCancelled, no archived terminal.
    supervisor.set_termination(FakeTermination::Fail("cannot kill".into()));
    let outcome = session
        .handle_cancel(conn, &cancel, &mut supervisor)
        .unwrap();
    let CancelOutcome::Unconfirmed { error } = outcome else {
        panic!("expected an unconfirmed cancellation");
    };
    assert_eq!(
        error,
        SupervisorError::ConfirmationFailed("cannot kill".into())
    );
    assert_eq!(supervisor.terminate_calls(), 1);
    assert_eq!(supervisor.last_terminate_timeout_ms(), Some(4_321));
    assert!(supervisor.is_running(&running.handle));
    assert_eq!(supervisor.released_handles().len(), 0);
    assert_eq!(session.terminal_history_len(), 0);
    let view = session.active_attempt().unwrap();
    assert_eq!(
        view.phase,
        ActivePhase::Cleanup(CleanupReason::CancelRequested)
    );
    assert_eq!(view.start_token, Some(1));
    assert_eq!(
        view.last_cleanup_error,
        Some(SupervisorError::ConfirmationFailed("cannot kill".into()))
    );
    let pending = session.pending_cleanup().unwrap();
    assert_eq!(pending.job_id, "a");
    assert_eq!(pending.attempt_id, "a#e7#a1");
    assert_eq!(pending.attempt_no, 1);
    assert_eq!(pending.fence_epoch, EPOCH);
    assert_eq!(pending.start_token, 1);
    assert_eq!(pending.reason, CleanupReason::CancelRequested);
    assert_eq!(
        pending.last_error,
        Some(SupervisorError::ConfirmationFailed("cannot kill".into()))
    );

    // While cleanup is pending, duplicate cancels are rejected.
    let duplicate = session.handle_cancel(conn, &cancel, &mut supervisor);
    assert_eq!(
        duplicate.unwrap_err(),
        SessionError::InvalidPhase {
            phase: ActivePhase::Cleanup(CleanupReason::CancelRequested),
            frame: "JobCancel"
        }
    );
    // A result with a forged token or invalid payload is still rejected and
    // must not clear the pending cleanup.
    let result = result_from(&running.dispatch, 1, "term-a", "{}");
    let mut forged_token = result.clone();
    forged_token.start_token = 2;
    assert_eq!(
        session.complete_job(conn, &forged_token, &mut supervisor),
        Err(SessionError::StartTokenMismatch {
            expected: 1,
            got: 2
        })
    );
    let mut forged_payload = result.clone();
    forged_payload.terminal_id = "   ".into();
    assert!(matches!(
        session.complete_job(conn, &forged_payload, &mut supervisor),
        Err(SessionError::InvalidResult(_))
    ));
    assert_eq!(supervisor.terminate_calls(), 1);
    assert!(session.pending_cleanup().is_some());
    assert_eq!(session.terminal_history_len(), 0);

    // 2. Retry times out: still pending, still no terminal frame.
    supervisor.set_termination(FakeTermination::Timeout);
    let outcome = session.retry_cleanup(&mut supervisor).unwrap();
    let CleanupOutcome::Unconfirmed { error } = outcome else {
        panic!("expected retry timeout to stay unconfirmed");
    };
    assert!(matches!(
        error,
        SupervisorError::ConfirmationTimeout {
            timeout_ms: 4_321,
            ..
        }
    ));
    assert_eq!(supervisor.terminate_calls(), 2);
    assert_eq!(supervisor.last_terminate_timeout_ms(), Some(4_321));
    assert!(session.pending_cleanup().unwrap().last_error.is_some());
    assert_eq!(session.terminal_history_len(), 0);
    assert!(supervisor.is_running(&running.handle));
    assert!(session.active_attempt().is_some());

    // 3. Positive confirmation finally arrives.
    supervisor.set_termination(FakeTermination::Confirm {
        exit_code: Some(137),
    });
    let outcome = session.retry_cleanup(&mut supervisor).unwrap();
    let CleanupOutcome::Confirmed {
        frame,
        evidence,
        terminal,
    } = outcome
    else {
        panic!("expected confirmed cleanup");
    };
    let frame = frame.expect("cancel is still deliverable on the live connection");
    assert_eq!(frame.job_id, "a");
    assert_eq!(frame.attempt_id, "a#e7#a1");
    assert_eq!(frame.attempt_no, 1);
    assert_eq!(frame.fence_epoch, EPOCH);
    assert_eq!(frame.worker_id, WORKER);
    assert_eq!(frame.start_token, 1);
    assert_eq!(frame.cancel_reason, "user requested");
    assert!(frame.exit_confirmed);
    assert_eq!(frame.detail, evidence.detail);
    assert_eq!(
        evidence,
        ExitEvidence {
            confirmed: true,
            pid: running.handle.pid,
            exit_code: Some(137),
            detail: evidence.detail.clone(),
        }
    );
    assert!(evidence.confirmed);
    assert_eq!(evidence.exit_code, Some(137));
    assert_eq!(
        terminal,
        AttemptTerminal::Cancelled {
            reason: "user requested".into()
        }
    );
    assert_eq!(supervisor.terminate_calls(), 3);
    assert_eq!(supervisor.last_terminate_timeout_ms(), Some(4_321));
    assert_eq!(
        supervisor.released_handles(),
        std::slice::from_ref(&running.handle)
    );
    assert!(!supervisor.is_running(&running.handle));
    assert_eq!(supervisor.running_count(), 0);
    assert!(session.active_attempt().is_none());
    assert!(session.pending_cleanup().is_none());
    let record = session.terminal("a", "a#e7#a1").unwrap();
    assert_eq!(
        record.terminal,
        AttemptTerminal::Cancelled {
            reason: "user requested".into()
        }
    );
    assert_eq!(record.start_token, Some(1));

    // Nothing left to retry; the Worker slot is free for the next job.
    assert_eq!(
        session.retry_cleanup(&mut supervisor).unwrap_err(),
        SessionError::NoCleanupPending
    );
    let next = begin_running(&mut session, conn, &mut supervisor, "b", 1, EPOCH, 2);
    assert_eq!(next.started.start_token, 2);
    assert_eq!(next.started.worker_id, WORKER);
}

#[test]
fn natural_completion_during_unconfirmed_cancel_wins_over_cancelled() {
    let mut supervisor = InMemorySupervisor::new();
    let mut session = new_session();
    let conn = connect(&mut session);
    let running = begin_running(&mut session, conn, &mut supervisor, "a", 1, EPOCH, 1);
    let cancel = cancel_from(&running.dispatch, "user requested");

    // Cancel was requested first, but the supervisor cannot confirm exit.
    supervisor.set_termination(FakeTermination::Fail("cannot kill".into()));
    let outcome = session
        .handle_cancel(conn, &cancel, &mut supervisor)
        .unwrap();
    assert!(matches!(outcome, CancelOutcome::Unconfirmed { .. }));
    assert_eq!(
        session.pending_cleanup().unwrap().reason,
        CleanupReason::CancelRequested
    );
    assert_eq!(session.terminal_history_len(), 0);
    assert_eq!(supervisor.terminate_calls(), 1);

    // The tool finishes naturally while cancellation confirmation is pending.
    let result = result_from(&running.dispatch, 1, "term-a", "{\"finished\":true}");
    session
        .complete_job(conn, &result, &mut supervisor)
        .unwrap();
    assert!(session.active_attempt().is_none());
    assert!(session.pending_cleanup().is_none());
    let record = session.terminal("a", "a#e7#a1").unwrap();
    assert_eq!(
        record.terminal,
        AttemptTerminal::Completed {
            terminal_id: "term-a".into()
        }
    );
    assert_eq!(
        supervisor.terminate_calls(),
        1,
        "natural completion must not require another termination"
    );
    assert_eq!(
        supervisor.released_handles(),
        std::slice::from_ref(&running.handle)
    );
    assert!(!supervisor.is_running(&running.handle));
    assert_eq!(
        session.retry_cleanup(&mut supervisor).unwrap_err(),
        SessionError::NoCleanupPending
    );

    // A late cancel sees Completed and can never turn it into Cancelled.
    let late = session
        .handle_cancel(conn, &cancel, &mut supervisor)
        .unwrap();
    let CancelOutcome::AlreadyTerminal { terminal } = late else {
        panic!("late cancel after natural completion must be ignored");
    };
    assert_eq!(
        terminal,
        AttemptTerminal::Completed {
            terminal_id: "term-a".into()
        }
    );
    assert_eq!(supervisor.terminate_calls(), 1);

    // The same rule applies to a real natural failure while cancel is pending.
    let second = begin_running(&mut session, conn, &mut supervisor, "b", 1, EPOCH, 2);
    let cancel_b = cancel_from(&second.dispatch, "user requested");
    let outcome = session
        .handle_cancel(conn, &cancel_b, &mut supervisor)
        .unwrap();
    assert!(matches!(outcome, CancelOutcome::Unconfirmed { .. }));
    let failure = failed_from(&second.dispatch, 2, "TOOL_ERROR");
    session.fail_job(conn, &failure, &mut supervisor).unwrap();
    assert!(session.active_attempt().is_none());
    assert_eq!(
        session.terminal("b", "b#e7#a1").unwrap().terminal,
        AttemptTerminal::Failed {
            code: "TOOL_ERROR".into()
        }
    );
    assert_eq!(supervisor.terminate_calls(), 2);
    let late_b = session
        .handle_cancel(conn, &cancel_b, &mut supervisor)
        .unwrap();
    assert!(matches!(
        late_b,
        CancelOutcome::AlreadyTerminal {
            terminal: AttemptTerminal::Failed { .. }
        }
    ));
    assert_eq!(supervisor.terminate_calls(), 2);
}

#[test]
fn confirmed_cancel_emits_job_cancelled_once_and_late_frames_cannot_repeat_it() {
    let mut supervisor = InMemorySupervisor::new();
    let mut session = new_session();
    let conn = connect(&mut session);
    let running = begin_running(&mut session, conn, &mut supervisor, "a", 1, EPOCH, 3);
    let cancel = cancel_from(&running.dispatch, "stop");

    let outcome = session
        .handle_cancel(conn, &cancel, &mut supervisor)
        .unwrap();
    let CancelOutcome::Confirmed {
        frame,
        evidence,
        terminal,
    } = outcome
    else {
        panic!("expected confirmed cancel");
    };
    let frame = frame.expect("running cancel must produce JobCancelled");
    assert_eq!(frame.job_id, "a");
    assert_eq!(frame.attempt_id, "a#e7#a1");
    assert_eq!(frame.attempt_no, 1);
    assert_eq!(frame.fence_epoch, EPOCH);
    assert_eq!(frame.worker_id, WORKER);
    assert_eq!(frame.start_token, 3);
    assert_eq!(frame.cancel_reason, "stop");
    assert!(frame.exit_confirmed);
    let evidence = evidence.expect("running cancel must carry exit evidence");
    assert!(evidence.confirmed);
    assert_eq!(evidence.pid, running.handle.pid);
    assert_eq!(evidence.exit_code, Some(0));
    assert_eq!(
        terminal,
        AttemptTerminal::Cancelled {
            reason: "stop".into()
        }
    );
    assert!(session.active_attempt().is_none());
    assert!(session.pending_cleanup().is_none());
    assert_eq!(supervisor.terminate_calls(), 1);
    assert_eq!(
        supervisor.last_terminate_timeout_ms(),
        Some(DEFAULT_CANCEL_CONFIRM_TIMEOUT_MS)
    );
    assert_eq!(
        supervisor.released_handles(),
        std::slice::from_ref(&running.handle)
    );
    assert_eq!(supervisor.running_count(), 0);
    let record = session.terminal("a", "a#e7#a1").unwrap();
    assert_eq!(
        record.terminal,
        AttemptTerminal::Cancelled {
            reason: "stop".into()
        }
    );

    // Duplicate cancel is now a late frame for a terminal attempt: no repeat.
    let duplicate = session
        .handle_cancel(conn, &cancel, &mut supervisor)
        .unwrap();
    let CancelOutcome::AlreadyTerminal { terminal } = duplicate else {
        panic!("duplicate cancel must be ignored");
    };
    assert_eq!(
        terminal,
        AttemptTerminal::Cancelled {
            reason: "stop".into()
        }
    );
    assert_eq!(supervisor.terminate_calls(), 1);
    assert_eq!(supervisor.released_handles().len(), 1);

    // Late natural result / failure / start cannot overwrite Cancelled.
    let result = result_from(&running.dispatch, 3, "term-a", "{}");
    assert!(matches!(
        session.complete_job(conn, &result, &mut supervisor),
        Err(SessionError::AlreadyTerminal { .. })
    ));
    assert!(matches!(
        session.fail_job(
            conn,
            &failed_from(&running.dispatch, 3, "LATE"),
            &mut supervisor
        ),
        Err(SessionError::AlreadyTerminal { .. })
    ));
    assert!(matches!(
        session.handle_job_start(conn, &running.start, 5_000, &mut supervisor),
        Err(SessionError::AlreadyTerminal { .. })
    ));
    assert_eq!(supervisor.spawned_specs().len(), 1);
    assert_eq!(supervisor.terminate_calls(), 1);
    assert_eq!(
        session.terminal("a", "a#e7#a1").unwrap().terminal,
        AttemptTerminal::Cancelled {
            reason: "stop".into()
        }
    );
}

#[test]
fn cancel_before_job_start_archives_cancelled_without_spawning_or_terminating() {
    let mut supervisor = InMemorySupervisor::new();
    let mut session = new_session();
    let conn = connect(&mut session);
    let d = dispatch("a", 1, EPOCH);
    session.accept_dispatch(conn, &d).unwrap();
    let cancel = cancel_from(&d, "early");

    let outcome = session
        .handle_cancel(conn, &cancel, &mut supervisor)
        .unwrap();
    let CancelOutcome::Confirmed {
        frame,
        evidence,
        terminal,
    } = outcome
    else {
        panic!("accepted attempt has no process, so cancellation is trivially confirmed");
    };
    // No process existed and no start token existed: nothing is emitted for the wire.
    assert!(frame.is_none());
    assert!(evidence.is_none());
    assert_eq!(
        terminal,
        AttemptTerminal::Cancelled {
            reason: "early".into()
        }
    );
    assert!(session.active_attempt().is_none());
    let record = session.terminal("a", "a#e7#a1").unwrap();
    assert_eq!(record.start_token, None);
    assert_eq!(
        record.terminal,
        AttemptTerminal::Cancelled {
            reason: "early".into()
        }
    );
    assert!(supervisor.spawned_specs().is_empty());
    assert_eq!(supervisor.terminate_calls(), 0);
    assert_eq!(supervisor.released_handles().len(), 0);
    assert_eq!(session.last_start_token(), 0);

    // A late cancel is ignored via the archived Cancelled terminal.
    let late = session
        .handle_cancel(conn, &cancel, &mut supervisor)
        .unwrap();
    assert!(matches!(late, CancelOutcome::AlreadyTerminal { .. }));
    assert_eq!(supervisor.terminate_calls(), 0);
    // A result for the cancelled-before-start attempt is rejected as terminal.
    assert!(matches!(
        session.complete_job(conn, &result_from(&d, 1, "term-a", "{}"), &mut supervisor),
        Err(SessionError::AlreadyTerminal { .. })
    ));
    assert_eq!(session.terminal_history_len(), 1);

    // The Worker slot is free; a new job (new attempt id) can start with token 1.
    let next = begin_running(&mut session, conn, &mut supervisor, "b", 1, EPOCH, 1);
    assert_eq!(next.started.start_token, 1);
    assert_eq!(supervisor.spawned_specs().len(), 1);
    assert_eq!(session.last_start_token(), 1);
}

#[test]
fn disconnect_abandons_accepted_attempt_and_old_generation_frames_are_rejected() {
    let mut supervisor = InMemorySupervisor::new();
    let mut session = new_session();
    let conn1 = connect(&mut session);
    let old_d = dispatch("a", 1, EPOCH);
    session.accept_dispatch(conn1, &old_d).unwrap();

    let report = session.handle_disconnect(&mut supervisor);
    assert_eq!(report.job_id.as_deref(), Some("a"));
    assert_eq!(report.attempt_id.as_deref(), Some("a#e7#a1"));
    assert!(matches!(
        report.outcome,
        DisconnectOutcome::AbandonedAccepted
    ));
    assert!(session.active_attempt().is_none());
    assert!(!session.is_connected());
    assert!(supervisor.spawned_specs().is_empty());
    assert_eq!(supervisor.terminate_calls(), 0);
    let record = session.terminal("a", "a#e7#a1").unwrap();
    assert_eq!(
        record.terminal,
        AttemptTerminal::Unknown {
            detail: "connection lost before JobStart; no process was started".into()
        }
    );
    assert_eq!(record.start_token, None);

    let idle = session.handle_disconnect(&mut supervisor);
    assert!(matches!(idle.outcome, DisconnectOutcome::Idle));
    assert_eq!(idle.job_id, None);
    assert_eq!(
        session.accept_dispatch(conn1, &old_d),
        Err(SessionError::NotConnected)
    );

    let conn2 = connect(&mut session);
    assert_eq!(conn2, 2);
    assert_eq!(
        session.accept_dispatch(conn1, &old_d),
        Err(SessionError::WrongConnection { current: 2, got: 1 })
    );
    // The old attempt identity is archived: redelivering it cannot resurrect it.
    let replay = session.accept_dispatch(conn2, &old_d).unwrap_err();
    assert!(
        matches!(replay, SessionError::AlreadyTerminal { .. }),
        "unexpected: {replay:?}"
    );
    assert!(session.active_attempt().is_none());
    assert_eq!(session.highest_fence_epoch(), EPOCH);

    // The Brain requeues with a fresh attempt_no / attempt_id; that is accepted.
    let new_d = dispatch("a", 2, EPOCH);
    let accepted = session.accept_dispatch(conn2, &new_d).unwrap();
    assert_eq!(accepted.attempt_no, 2);
    assert_eq!(accepted.attempt_id, "a#e7#a2");
    let running = begin_running_on_accepted(&mut session, conn2, &mut supervisor, &new_d, 1);
    assert_eq!(running.started.start_token, 1);
    assert_eq!(running.started.attempt_id, "a#e7#a2");
    assert_eq!(running.started.attempt_no, 2);
}

#[test]
fn disconnect_while_running_with_confirmed_exit_archives_unknown_not_cancelled() {
    let mut supervisor = InMemorySupervisor::new();
    let mut session = WorkerSession::new(
        config()
            .with_cancel_confirm_timeout_ms(4_321)
            .with_cleanup_timeout_ms(8_765),
    )
    .unwrap();
    let conn1 = connect(&mut session);
    let running = begin_running(&mut session, conn1, &mut supervisor, "a", 1, EPOCH, 1);

    let report = session.handle_disconnect(&mut supervisor);
    assert_eq!(report.job_id.as_deref(), Some("a"));
    assert_eq!(report.attempt_id.as_deref(), Some("a#e7#a1"));
    let DisconnectOutcome::CleanupConfirmed { evidence, terminal } = report.outcome else {
        panic!("expected confirmed disconnect cleanup");
    };
    assert!(evidence.confirmed);
    assert_eq!(evidence.pid, running.handle.pid);
    assert_eq!(
        terminal,
        AttemptTerminal::Unknown {
            detail: "disconnected while running; process exit confirmed by supervisor".into()
        }
    );
    assert_eq!(supervisor.terminate_calls(), 1);
    assert_eq!(supervisor.last_terminate_timeout_ms(), Some(8_765));
    assert_eq!(
        supervisor.released_handles(),
        std::slice::from_ref(&running.handle)
    );
    assert!(!supervisor.is_running(&running.handle));
    assert_eq!(supervisor.running_count(), 0);
    assert!(session.active_attempt().is_none());
    assert!(session.pending_cleanup().is_none());
    assert!(!session.is_connected());
    let record = session.terminal("a", "a#e7#a1").unwrap();
    assert_eq!(record.terminal, terminal);
    assert_eq!(record.start_token, Some(1));

    // Old generation frames are rejected even after reconnecting.
    let conn2 = connect(&mut session);
    assert_eq!(conn2, 2);
    assert_eq!(
        session.accept_dispatch(conn1, &dispatch("b", 1, EPOCH)),
        Err(SessionError::WrongConnection { current: 2, got: 1 })
    );
    assert_eq!(
        session.complete_job(
            conn1,
            &result_from(&running.dispatch, 1, "t-a", "{}"),
            &mut supervisor
        ),
        Err(SessionError::WrongConnection { current: 2, got: 1 })
    );
    assert_eq!(
        session
            .handle_cancel(
                conn1,
                &cancel_from(&running.dispatch, "late"),
                &mut supervisor
            )
            .unwrap_err(),
        SessionError::WrongConnection { current: 2, got: 1 }
    );
    assert_eq!(
        session
            .handle_job_start(
                conn1,
                &start_from(&running.dispatch, 2),
                100,
                &mut supervisor
            )
            .unwrap_err(),
        SessionError::WrongConnection { current: 2, got: 1 }
    );
    assert_eq!(supervisor.terminate_calls(), 1);
    assert!(supervisor.spawned_specs().len() == 1);

    // The archived Unknown terminal is what late frames on the new connection see.
    assert!(matches!(
        session.complete_job(
            conn2,
            &result_from(&running.dispatch, 1, "t-a", "{}"),
            &mut supervisor
        ),
        Err(SessionError::AlreadyTerminal {
            terminal: AttemptTerminal::Unknown { .. },
            ..
        })
    ));
    let late = session
        .handle_cancel(
            conn2,
            &cancel_from(&running.dispatch, "late"),
            &mut supervisor,
        )
        .unwrap();
    let CancelOutcome::AlreadyTerminal { terminal } = late else {
        panic!("disconnect cleanup must never turn into JobCancelled");
    };
    assert!(matches!(terminal, AttemptTerminal::Unknown { .. }));
    assert_eq!(supervisor.terminate_calls(), 1);
    assert!(session.pending_cleanup().is_none());

    // The slot is free for a different job on the new connection.
    let next = begin_running(&mut session, conn2, &mut supervisor, "b", 1, EPOCH, 2);
    assert_eq!(next.started.start_token, 2);
    assert_eq!(next.started.worker_id, WORKER);
}

#[test]
fn disconnect_with_unconfirmed_exit_keeps_pending_cleanup_and_blocks_new_dispatch() {
    let mut supervisor = InMemorySupervisor::new();
    let mut session = WorkerSession::new(
        config()
            .with_cancel_confirm_timeout_ms(4_321)
            .with_cleanup_timeout_ms(8_765),
    )
    .unwrap();
    let conn1 = connect(&mut session);
    let running = begin_running(&mut session, conn1, &mut supervisor, "a", 1, EPOCH, 1);
    supervisor.set_termination(FakeTermination::Timeout);

    let report = session.handle_disconnect(&mut supervisor);
    assert_eq!(report.job_id.as_deref(), Some("a"));
    assert_eq!(report.attempt_id.as_deref(), Some("a#e7#a1"));
    let DisconnectOutcome::CleanupPending { error } = report.outcome else {
        panic!("expected pending cleanup");
    };
    assert!(matches!(
        &error,
        SupervisorError::ConfirmationTimeout {
            timeout_ms: 8_765,
            ..
        }
    ));
    assert_eq!(supervisor.terminate_calls(), 1);
    assert_eq!(supervisor.last_terminate_timeout_ms(), Some(8_765));
    assert!(supervisor.is_running(&running.handle));
    assert!(supervisor.released_handles().is_empty());
    assert!(!session.is_connected());
    assert_eq!(session.terminal_history_len(), 0);
    let pending = session.pending_cleanup().unwrap();
    assert_eq!(pending.job_id, "a");
    assert_eq!(pending.attempt_id, "a#e7#a1");
    assert_eq!(pending.attempt_no, 1);
    assert_eq!(pending.fence_epoch, EPOCH);
    assert_eq!(pending.start_token, 1);
    assert_eq!(pending.reason, CleanupReason::Disconnected);
    assert_eq!(pending.last_error, Some(error.clone()));
    let view = session.active_attempt().unwrap();
    assert_eq!(
        view.phase,
        ActivePhase::Cleanup(CleanupReason::Disconnected)
    );
    assert_eq!(view.last_cleanup_error, Some(error));

    // Reconnecting is allowed, but no dispatch is accepted until cleanup confirms exit.
    let conn2 = connect(&mut session);
    assert_eq!(conn2, 2);
    let d_b = dispatch("b", 1, EPOCH);
    assert_eq!(
        session.accept_dispatch(conn2, &d_b),
        Err(SessionError::CleanupPending { job_id: "a".into() })
    );
    assert_eq!(session.highest_fence_epoch(), EPOCH);
    assert_eq!(supervisor.spawned_specs().len(), 1);
    assert!(session.active_attempt().is_some());

    // A second disconnect notification retries cleanup; still unconfirmed.
    let again = session.handle_disconnect(&mut supervisor);
    assert!(matches!(
        again.outcome,
        DisconnectOutcome::CleanupPending { .. }
    ));
    assert_eq!(supervisor.terminate_calls(), 2);
    assert!(!session.is_connected());
    assert!(session.pending_cleanup().is_some());

    // Reconnect again; now the supervisor confirms exit.
    let conn3 = connect(&mut session);
    assert_eq!(conn3, 3);
    supervisor.set_termination(FakeTermination::Confirm { exit_code: Some(9) });
    let outcome = session.retry_cleanup(&mut supervisor).unwrap();
    let CleanupOutcome::Confirmed {
        frame,
        evidence,
        terminal,
    } = outcome
    else {
        panic!("expected confirmed cleanup");
    };
    assert!(
        frame.is_none(),
        "disconnect cleanup never produces JobCancelled"
    );
    assert!(evidence.confirmed);
    assert_eq!(evidence.exit_code, Some(9));
    assert!(matches!(terminal, AttemptTerminal::Unknown { .. }));
    assert_eq!(supervisor.terminate_calls(), 3);
    assert_eq!(supervisor.last_terminate_timeout_ms(), Some(8_765));
    assert_eq!(
        supervisor.released_handles(),
        std::slice::from_ref(&running.handle)
    );
    assert!(!supervisor.is_running(&running.handle));
    assert_eq!(supervisor.running_count(), 0);
    assert!(session.active_attempt().is_none());
    assert!(session.pending_cleanup().is_none());
    let record = session.terminal("a", "a#e7#a1").unwrap();
    assert_eq!(record.terminal, terminal);
    assert_eq!(record.start_token, Some(1));
    assert!(matches!(record.terminal, AttemptTerminal::Unknown { .. }));

    // Now the queued-for-retry job is accepted on the current connection.
    session.accept_dispatch(conn3, &d_b).unwrap();
    let next = begin_running_on_accepted(&mut session, conn3, &mut supervisor, &d_b, 2);
    assert_eq!(next.started.start_token, 2);
    assert_eq!(
        session.retry_cleanup(&mut supervisor).unwrap_err(),
        SessionError::NoCleanupPending
    );
}

#[test]
fn disconnect_during_unconfirmed_cancel_never_delivers_cancelled_after_reconnect() {
    let mut supervisor = InMemorySupervisor::new();
    let mut session = WorkerSession::new(
        config()
            .with_cancel_confirm_timeout_ms(4_321)
            .with_cleanup_timeout_ms(8_765),
    )
    .unwrap();
    let conn1 = connect(&mut session);
    let running = begin_running(&mut session, conn1, &mut supervisor, "a", 1, EPOCH, 1);
    let cancel = cancel_from(&running.dispatch, "user requested");
    supervisor.set_termination(FakeTermination::Fail("stuck".into()));
    let outcome = session
        .handle_cancel(conn1, &cancel, &mut supervisor)
        .unwrap();
    assert!(matches!(outcome, CancelOutcome::Unconfirmed { .. }));
    assert_eq!(supervisor.terminate_calls(), 1);
    assert_eq!(supervisor.last_terminate_timeout_ms(), Some(4_321));
    assert_eq!(session.terminal_history_len(), 0);

    // The connection drops while the cancel is still unconfirmed.
    let report = session.handle_disconnect(&mut supervisor);
    assert_eq!(report.job_id.as_deref(), Some("a"));
    let DisconnectOutcome::CleanupPending { error } = report.outcome else {
        panic!("expected pending cleanup");
    };
    assert!(matches!(&error, SupervisorError::ConfirmationFailed(_)));
    assert_eq!(supervisor.terminate_calls(), 2);
    assert_eq!(supervisor.last_terminate_timeout_ms(), Some(4_321));
    assert!(!session.is_connected());
    assert_eq!(session.terminal_history_len(), 0);
    let pending = session.pending_cleanup().unwrap();
    assert_eq!(pending.reason, CleanupReason::CancelRequested);
    assert_eq!(pending.start_token, 1);
    assert!(pending.last_error.is_some());
    assert!(supervisor.is_running(&running.handle));

    // Reconnect, still blocked; then exit confirmation arrives.
    let conn2 = connect(&mut session);
    assert_eq!(conn2, 2);
    assert_eq!(
        session.accept_dispatch(conn2, &dispatch("b", 1, EPOCH)),
        Err(SessionError::CleanupPending { job_id: "a".into() })
    );
    supervisor.set_termination(FakeTermination::Confirm { exit_code: Some(0) });
    let outcome = session.retry_cleanup(&mut supervisor).unwrap();
    let CleanupOutcome::Confirmed {
        frame,
        evidence,
        terminal,
    } = outcome
    else {
        panic!("expected confirmed cleanup");
    };
    assert!(
        frame.is_none(),
        "a cancellation from the old connection must not be delivered after reconnect"
    );
    assert!(evidence.confirmed);
    assert!(matches!(terminal, AttemptTerminal::Unknown { .. }));
    assert_eq!(supervisor.terminate_calls(), 3);
    assert_eq!(supervisor.last_terminate_timeout_ms(), Some(4_321));
    assert_eq!(
        supervisor.released_handles(),
        std::slice::from_ref(&running.handle)
    );
    assert_eq!(supervisor.running_count(), 0);
    let record = session.terminal("a", "a#e7#a1").unwrap();
    assert_eq!(record.terminal, terminal);
    assert!(matches!(record.terminal, AttemptTerminal::Unknown { .. }));
    assert!(session.active_attempt().is_none());
    assert!(session.pending_cleanup().is_none());

    // The Worker is usable again on the new connection.
    let next = begin_running(&mut session, conn2, &mut supervisor, "b", 1, EPOCH, 2);
    assert_eq!(next.started.start_token, 2);
}

#[test]
fn highest_fence_epoch_is_remembered_and_older_epoch_frames_are_rejected() {
    let mut supervisor = InMemorySupervisor::new();
    let mut session = new_session();
    let conn = connect(&mut session);

    // Job a under epoch 9 completes; epoch 9 becomes the highest accepted.
    let run_a = begin_running(&mut session, conn, &mut supervisor, "a", 1, 9, 1);
    session
        .complete_job(
            conn,
            &result_from(&run_a.dispatch, 1, "t-a", "{}"),
            &mut supervisor,
        )
        .unwrap();
    assert_eq!(session.highest_fence_epoch(), 9);
    assert_eq!(
        session.accept_dispatch(conn, &dispatch("b", 1, 8)),
        Err(SessionError::StaleEpoch { got: 8, highest: 9 })
    );
    assert!(session.active_attempt().is_none());
    assert_eq!(session.highest_fence_epoch(), 9);

    // Job b under epoch 9 is running; old-epoch frames of every kind are rejected.
    let run_b = begin_running(&mut session, conn, &mut supervisor, "b", 1, 9, 2);
    let mut old_start = start_from(&run_b.dispatch, 3);
    old_start.fence_epoch = 8;
    assert_eq!(
        session
            .handle_job_start(conn, &old_start, 100, &mut supervisor)
            .unwrap_err(),
        SessionError::StaleEpoch { got: 8, highest: 9 }
    );
    let mut old_result = result_from(&run_b.dispatch, 2, "t-b", "{}");
    old_result.fence_epoch = 8;
    assert_eq!(
        session.complete_job(conn, &old_result, &mut supervisor),
        Err(SessionError::StaleEpoch { got: 8, highest: 9 })
    );
    let mut old_fail = failed_from(&run_b.dispatch, 2, "OLD");
    old_fail.fence_epoch = 8;
    assert_eq!(
        session.fail_job(conn, &old_fail, &mut supervisor),
        Err(SessionError::StaleEpoch { got: 8, highest: 9 })
    );
    let mut old_cancel = cancel_from(&run_b.dispatch, "old");
    old_cancel.fence_epoch = 8;
    assert_eq!(
        session
            .handle_cancel(conn, &old_cancel, &mut supervisor)
            .unwrap_err(),
        SessionError::StaleEpoch { got: 8, highest: 9 }
    );
    let view = session.active_attempt().unwrap();
    assert_eq!(view.job_id, "b");
    assert_eq!(view.phase, ActivePhase::Running);
    assert_eq!(view.start_token, Some(2));
    assert_eq!(supervisor.spawned_specs().len(), 2);
    assert_eq!(supervisor.terminate_calls(), 0);

    // A newer epoch cannot preempt the busy Worker; the highest epoch is unchanged.
    assert_eq!(
        session.accept_dispatch(conn, &dispatch("c", 1, 10)),
        Err(SessionError::Busy {
            job_id: "b".into(),
            attempt_id: "b#e9#a1".into()
        })
    );
    assert_eq!(session.highest_fence_epoch(), 9);
    session
        .complete_job(
            conn,
            &result_from(&run_b.dispatch, 2, "t-b", "{}"),
            &mut supervisor,
        )
        .unwrap();

    // Job c under epoch 10 is accepted and raises the highest epoch.
    let run_c = begin_running(&mut session, conn, &mut supervisor, "c", 1, 10, 3);
    assert_eq!(session.highest_fence_epoch(), 10);
    let mut stale_result = result_from(&run_c.dispatch, 3, "t-c", "{}");
    stale_result.fence_epoch = 9;
    assert_eq!(
        session.complete_job(conn, &stale_result, &mut supervisor),
        Err(SessionError::StaleEpoch {
            got: 9,
            highest: 10
        })
    );
    let mut stale_cancel = cancel_from(&run_c.dispatch, "old");
    stale_cancel.fence_epoch = 9;
    assert_eq!(
        session
            .handle_cancel(conn, &stale_cancel, &mut supervisor)
            .unwrap_err(),
        SessionError::StaleEpoch {
            got: 9,
            highest: 10
        }
    );
    let mut future_cancel = cancel_from(&run_c.dispatch, "future");
    future_cancel.fence_epoch = 11;
    assert!(matches!(
        session
            .handle_cancel(conn, &future_cancel, &mut supervisor)
            .unwrap_err(),
        SessionError::EpochMismatch {
            expected: 10,
            got: 11
        }
    ));
    assert_eq!(
        session.active_attempt().unwrap().phase,
        ActivePhase::Running
    );
    assert_eq!(session.active_attempt().unwrap().job_id, "c");
    // The old Brain's epoch-9 dispatch is now stale even though epoch 9 was once valid.
    assert_eq!(
        session.accept_dispatch(conn, &dispatch("d", 1, 9)),
        Err(SessionError::StaleEpoch {
            got: 9,
            highest: 10
        })
    );
    assert_eq!(session.highest_fence_epoch(), 10);
}

#[test]
fn terminal_history_is_bounded_and_evicted_late_frames_are_not_cancelled() {
    let mut supervisor = InMemorySupervisor::new();
    let mut session = WorkerSession::new(config().with_max_terminal_history(2)).unwrap();
    let conn = connect(&mut session);

    let run_a = begin_running(&mut session, conn, &mut supervisor, "a", 1, 1, 1);
    session
        .complete_job(
            conn,
            &result_from(&run_a.dispatch, 1, "t-a", "{}"),
            &mut supervisor,
        )
        .unwrap();
    let run_b = begin_running(&mut session, conn, &mut supervisor, "b", 1, 1, 2);
    session
        .complete_job(
            conn,
            &result_from(&run_b.dispatch, 2, "t-b", "{}"),
            &mut supervisor,
        )
        .unwrap();
    let run_c = begin_running(&mut session, conn, &mut supervisor, "c", 1, 1, 3);
    session
        .complete_job(
            conn,
            &result_from(&run_c.dispatch, 3, "t-c", "{}"),
            &mut supervisor,
        )
        .unwrap();

    assert_eq!(session.terminal_history_len(), 2);
    assert!(
        session.terminal("a", "a#e1#a1").is_none(),
        "oldest terminal record was evicted"
    );
    assert_eq!(
        session.terminal("b", "b#e1#a1").unwrap().terminal,
        AttemptTerminal::Completed {
            terminal_id: "t-b".into()
        }
    );
    assert_eq!(
        session.terminal("c", "c#e1#a1").unwrap().terminal,
        AttemptTerminal::Completed {
            terminal_id: "t-c".into()
        }
    );

    // With the attempt evicted, a late cancel is just a stray frame: no active
    // attempt exists and the supervisor is never asked to terminate anything.
    assert_eq!(
        session
            .handle_cancel(conn, &cancel_from(&run_a.dispatch, "late"), &mut supervisor)
            .unwrap_err(),
        SessionError::NoActiveAttempt
    );
    assert_eq!(
        session
            .handle_job_start(conn, &run_a.start, 4, &mut supervisor)
            .unwrap_err(),
        SessionError::NoActiveAttempt
    );
    assert_eq!(
        session.complete_job(
            conn,
            &result_from(&run_a.dispatch, 1, "t-a", "{}"),
            &mut supervisor
        ),
        Err(SessionError::NoActiveAttempt)
    );
    assert_eq!(supervisor.terminate_calls(), 0);
    assert!(session.active_attempt().is_none());

    // The most recent terminal is still remembered and late cancel is ignored.
    let late = session
        .handle_cancel(conn, &cancel_from(&run_b.dispatch, "late"), &mut supervisor)
        .unwrap();
    let CancelOutcome::AlreadyTerminal { terminal } = late else {
        panic!("late cancel for remembered b must be ignored");
    };
    assert_eq!(
        terminal,
        AttemptTerminal::Completed {
            terminal_id: "t-b".into()
        }
    );
    assert_eq!(supervisor.terminate_calls(), 0);
}

#[test]
fn stray_frames_without_an_active_attempt_are_rejected_and_spawn_nothing() {
    let mut supervisor = InMemorySupervisor::new();
    let mut session = new_session();
    let conn = connect(&mut session);
    let d = dispatch("a", 1, EPOCH);

    assert_eq!(
        session
            .handle_job_start(conn, &start_from(&d, 1), 1, &mut supervisor)
            .unwrap_err(),
        SessionError::NoActiveAttempt
    );
    assert_eq!(
        session.complete_job(conn, &result_from(&d, 1, "t", "{}"), &mut supervisor),
        Err(SessionError::NoActiveAttempt)
    );
    assert_eq!(
        session.fail_job(conn, &failed_from(&d, 1, "X"), &mut supervisor),
        Err(SessionError::NoActiveAttempt)
    );
    assert_eq!(
        session
            .handle_cancel(conn, &cancel_from(&d, "x"), &mut supervisor)
            .unwrap_err(),
        SessionError::NoActiveAttempt
    );
    assert_eq!(
        session.retry_cleanup(&mut supervisor).unwrap_err(),
        SessionError::NoCleanupPending
    );
    assert!(supervisor.spawned_specs().is_empty());
    assert_eq!(supervisor.terminate_calls(), 0);
    assert!(session.active_attempt().is_none());
    assert_eq!(session.terminal_history_len(), 0);

    // Mismatched attempt ids cannot complete or fail an accepted attempt.
    session.accept_dispatch(conn, &d).unwrap();
    let mut wrong = result_from(&d, 1, "t", "{}");
    wrong.attempt_id = "a#e7#a2".into();
    wrong.attempt_no = 2;
    assert!(matches!(
        session.complete_job(conn, &wrong, &mut supervisor),
        Err(SessionError::AttemptMismatch { .. })
    ));
    let mut wrong = failed_from(&d, 1, "X");
    wrong.attempt_id = "a#e7#a2".into();
    wrong.attempt_no = 2;
    assert!(matches!(
        session.fail_job(conn, &wrong, &mut supervisor),
        Err(SessionError::AttemptMismatch { .. })
    ));
    assert_eq!(
        session.active_attempt().unwrap().phase,
        ActivePhase::Accepted
    );
    assert!(supervisor.spawned_specs().is_empty());
    assert_eq!(supervisor.terminate_calls(), 0);
}

#[test]
fn in_memory_supervisor_reports_running_and_confirmed_exit_faithfully() {
    let mut supervisor = InMemorySupervisor::new();
    let mut session = new_session();
    let conn = connect(&mut session);
    let running = begin_running(&mut session, conn, &mut supervisor, "a", 1, EPOCH, 1);
    let handle = running.handle.clone();

    assert!(supervisor.is_running(&handle));
    assert_eq!(supervisor.running_count(), 1);
    assert_eq!(supervisor.tracked_process_count(), 1);

    let evidence = supervisor.terminate_and_confirm(&handle, 77).unwrap();
    assert!(evidence.confirmed);
    assert_eq!(evidence.pid, handle.pid);
    assert_eq!(evidence.exit_code, Some(0));
    assert_eq!(supervisor.last_terminate_timeout_ms(), Some(77));
    assert!(!supervisor.is_running(&handle));
    assert_eq!(supervisor.running_count(), 0);
    // Exited but not yet released: still tracked until the session releases it.
    assert_eq!(supervisor.tracked_process_count(), 1);
    let again = supervisor.terminate_and_confirm(&handle, 77).unwrap();
    assert!(again.confirmed);
    assert_eq!(again.exit_code, Some(0));
    assert_eq!(again.detail, "process had already exited");

    supervisor.release(&handle);
    assert_eq!(supervisor.tracked_process_count(), 0);
    assert_eq!(supervisor.released_handles(), std::slice::from_ref(&handle));

    let ghost = ProcessHandle {
        pid: 999_999,
        start_token: 1,
        job_id: "x".into(),
        attempt_id: "x#1".into(),
    };
    assert!(matches!(
        supervisor.terminate_and_confirm(&ghost, 10),
        Err(SupervisorError::UnknownProcess { .. })
    ));

    // A queued spawn failure is consumed by exactly one attempt and creates no process.
    let mut other = InMemorySupervisor::new();
    let mut other_session = new_session();
    let other_conn = connect(&mut other_session);
    let d = dispatch("z", 1, EPOCH);
    other_session.accept_dispatch(other_conn, &d).unwrap();
    other.fail_next_spawn("no");
    let outcome = other_session
        .handle_job_start(other_conn, &start_from(&d, 1), 1, &mut other)
        .unwrap();
    assert!(matches!(
        outcome,
        StartOutcome::Failed {
            error: SupervisorError::SpawnFailed(_),
            ..
        }
    ));
    assert!(other.spawned_specs().is_empty());
    assert_eq!(other.running_count(), 0);
    assert_eq!(other.tracked_process_count(), 0);
}
