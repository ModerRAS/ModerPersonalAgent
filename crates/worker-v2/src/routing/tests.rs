use super::*;

fn spec(job_id: &str, worker_id: &str) -> JobSpec {
    JobSpec::new(job_id, worker_id, "echo", "{\"text\":\"hello\"}", 5_000)
}

fn accept_frame(dispatch: &pb::JobDispatch, worker_id: &str) -> pb::JobAccepted {
    pb::JobAccepted {
        job_id: dispatch.job_id.clone(),
        attempt_id: dispatch.attempt_id.clone(),
        attempt_no: dispatch.attempt_no,
        fence_epoch: dispatch.fence_epoch,
        worker_id: worker_id.to_owned(),
    }
}

fn started_from(start: &pb::JobStart, worker_id: &str) -> pb::JobStarted {
    pb::JobStarted {
        job_id: start.job_id.clone(),
        attempt_id: start.attempt_id.clone(),
        attempt_no: start.attempt_no,
        fence_epoch: start.fence_epoch,
        worker_id: worker_id.to_owned(),
        start_token: start.start_token,
        started_at_ms: 1_234,
    }
}

fn result_from(
    start: &pb::JobStart,
    worker_id: &str,
    terminal_id: &str,
    inline_json: &str,
) -> pb::JobResult {
    pb::JobResult {
        job_id: start.job_id.clone(),
        attempt_id: start.attempt_id.clone(),
        attempt_no: start.attempt_no,
        fence_epoch: start.fence_epoch,
        worker_id: worker_id.to_owned(),
        start_token: start.start_token,
        terminal_id: terminal_id.to_owned(),
        payload: Some(pb::job_result::Payload::InlineJson(inline_json.to_owned())),
    }
}

fn failed_from(start: &pb::JobStart, worker_id: &str, code: &str) -> pb::JobFailed {
    pb::JobFailed {
        job_id: start.job_id.clone(),
        attempt_id: start.attempt_id.clone(),
        attempt_no: start.attempt_no,
        fence_epoch: start.fence_epoch,
        worker_id: worker_id.to_owned(),
        start_token: start.start_token,
        code: code.to_owned(),
        message: "tool failed".to_owned(),
        retryable: false,
        failed_at_ms: 2_000,
    }
}

fn cancel_from(dispatch: &pb::JobDispatch, reason: &str) -> pb::JobCancel {
    pb::JobCancel {
        job_id: dispatch.job_id.clone(),
        attempt_id: dispatch.attempt_id.clone(),
        attempt_no: dispatch.attempt_no,
        fence_epoch: dispatch.fence_epoch,
        target_worker_id: dispatch.target_worker_id.clone(),
        reason: reason.to_owned(),
    }
}

fn cancelled_from(
    cancel: &pb::JobCancel,
    worker_id: &str,
    start_token: u64,
    exit_confirmed: bool,
) -> pb::JobCancelled {
    pb::JobCancelled {
        job_id: cancel.job_id.clone(),
        attempt_id: cancel.attempt_id.clone(),
        attempt_no: cancel.attempt_no,
        fence_epoch: cancel.fence_epoch,
        worker_id: worker_id.to_owned(),
        start_token,
        cancel_reason: cancel.reason.clone(),
        exit_confirmed,
        detail: "test".to_owned(),
    }
}

fn accept_and_commit(state: &mut BrainState, dispatch: &pb::JobDispatch) -> CommittedStart {
    state
        .accept_dispatch(&accept_frame(dispatch, &dispatch.target_worker_id))
        .unwrap();
    state
        .commit_start(
            &dispatch.target_worker_id,
            &dispatch.job_id,
            &dispatch.attempt_id,
            dispatch.fence_epoch,
        )
        .unwrap()
}

fn start_running(
    state: &mut BrainState,
    dispatch: &pb::JobDispatch,
) -> (CommittedStart, pb::JobStart) {
    let committed = accept_and_commit(state, dispatch);
    let start = state.take_job_start(&committed).unwrap();
    state
        .on_job_started(&started_from(&start, &dispatch.target_worker_id))
        .unwrap();
    (committed, start)
}

fn run_queued_job(
    state: &mut BrainState,
    worker_id: &str,
    job_id: &str,
    now: u64,
) -> (pb::JobDispatch, pb::JobStart) {
    let dispatch = state
        .dispatch_next(worker_id, now)
        .unwrap()
        .expect("queued job must dispatch");
    assert_eq!(dispatch.job_id, job_id);
    let (_committed, start) = start_running(state, &dispatch);
    (dispatch, start)
}

#[test]
fn enqueue_requires_explicit_target_and_valid_fields() {
    let mut state = BrainState::new(7);
    for target in ["", "   ", "\t\n"] {
        assert_eq!(
            state.enqueue(spec("job-a", target)),
            Err(RoutingError::MissingTargetWorker)
        );
    }
    assert!(state.attempt("job-a").is_none());
    assert!(state.worker_snapshot("").queued_jobs.is_empty());

    let mut bad = spec("job-a", "w1");
    bad.job_id = "  ".into();
    assert_eq!(state.enqueue(bad), Err(RoutingError::InvalidJobId));

    let mut bad = spec("job-a", "w1");
    bad.tool_name = String::new();
    assert_eq!(state.enqueue(bad), Err(RoutingError::InvalidToolName));

    let mut bad = spec("job-a", "w1");
    bad.timeout_ms = 0;
    assert_eq!(state.enqueue(bad), Err(RoutingError::InvalidTimeout));
    assert!(state.attempt("job-a").is_none());
    assert!(state.worker_snapshot("w1").queued_jobs.is_empty());

    let record = state.enqueue(spec("job-a", "w1")).unwrap();
    assert_eq!(record.job_id, "job-a");
    assert_eq!(record.target_worker_id, "w1");
    assert_eq!(record.attempt_no, 1);
    assert_eq!(record.fence_epoch, 7);
    assert_eq!(record.state, AttemptState::Queued);
    assert_eq!(record.start_token, None);
    assert!(!record.start_sent);
    assert!(!record.cancel_requested);
    assert_eq!(record.deadline_unix_ms, None);
    assert_eq!(record.terminal, None);
    assert_eq!(record.attempt_id, "job-a#e7#a1");
    assert!(!record.is_in_flight());
    assert!(!record.is_terminal());

    // A job id may not be reused, and a rejected duplicate does not touch the queue.
    assert_eq!(
        state.enqueue(spec("job-a", "w2")),
        Err(RoutingError::DuplicateJob("job-a".into()))
    );
    assert_eq!(
        state.worker_snapshot("w1").queued_jobs,
        vec!["job-a".to_owned()]
    );
    assert!(state.worker_snapshot("w2").queued_jobs.is_empty());
}

#[test]
fn per_worker_fifo_allows_one_in_flight_and_releases_on_terminal() {
    let mut state = BrainState::new(3);
    for job in ["a", "b", "c"] {
        state.enqueue(spec(job, "w1")).unwrap();
    }
    state.enqueue(spec("d", "w2")).unwrap();
    assert_eq!(
        state.worker_snapshot("w1").queued_jobs,
        vec!["a".to_owned(), "b".to_owned(), "c".to_owned()]
    );
    assert_eq!(
        state.worker_snapshot("w2").queued_jobs,
        vec!["d".to_owned()]
    );

    // Only the target Worker's queue is consulted; the frame names w1 explicitly.
    assert!(state.dispatch_next("w2", 1_000).unwrap().is_some());
    let w2_dispatch = state.dispatch_next("w2", 1_000).unwrap();
    assert!(w2_dispatch.is_none(), "w2 is already busy with d");
    assert_eq!(
        state.worker_snapshot("w2").in_flight_job.as_deref(),
        Some("d")
    );

    let dispatch = state.dispatch_next("w1", 5_000).unwrap().unwrap();
    assert_eq!(dispatch.job_id, "a");
    assert_eq!(dispatch.target_worker_id, "w1");
    assert_eq!(dispatch.attempt_no, 1);
    assert_eq!(dispatch.fence_epoch, 3);
    assert_eq!(dispatch.tool_name, "echo");
    assert_eq!(dispatch.arguments_json, "{\"text\":\"hello\"}");
    assert_eq!(dispatch.timeout_ms, 5_000);
    assert_eq!(dispatch.deadline_unix_ms, 10_000);
    assert_eq!(dispatch.attempt_id, state.attempt("a").unwrap().attempt_id);
    assert_eq!(state.attempt("a").unwrap().state, AttemptState::Dispatched);
    assert_eq!(state.attempt("a").unwrap().deadline_unix_ms, Some(10_000));

    // While a is in flight no further w1 job may be dispatched; the rest stay FIFO.
    assert!(state.dispatch_next("w1", 6_000).unwrap().is_none());
    assert_eq!(state.attempt("b").unwrap().state, AttemptState::Queued);
    assert_eq!(state.attempt("c").unwrap().state, AttemptState::Queued);
    let snapshot = state.worker_snapshot("w1");
    assert_eq!(snapshot.in_flight_job.as_deref(), Some("a"));
    assert_eq!(snapshot.queued_jobs, vec!["b".to_owned(), "c".to_owned()]);
    assert!(state.dispatch_next("nobody", 7_000).unwrap().is_none());

    // Complete a: only now may b dispatch, and it keeps its FIFO position.
    let (_committed, start) = start_running(&mut state, &dispatch);
    state
        .on_job_result(&result_from(&start, "w1", "term-a", "{\"ok\":true}"))
        .unwrap();
    assert_eq!(
        state.attempt("a").unwrap().terminal,
        Some(TerminalOutcome::Completed {
            terminal_id: "term-a".into()
        })
    );
    assert_eq!(state.worker_snapshot("w1").in_flight_job, None);

    let next = state.dispatch_next("w1", 9_000).unwrap().unwrap();
    assert_eq!(next.job_id, "b");
    assert_eq!(next.attempt_no, 1);
    assert_eq!(next.deadline_unix_ms, 14_000);
    let snapshot = state.worker_snapshot("w1");
    assert_eq!(snapshot.in_flight_job.as_deref(), Some("b"));
    assert_eq!(snapshot.queued_jobs, vec!["c".to_owned()]);
    assert_eq!(state.attempt("c").unwrap().state, AttemptState::Queued);
    assert_eq!(
        state.worker_snapshot("w2").in_flight_job.as_deref(),
        Some("d")
    );
}

#[test]
fn only_the_target_worker_can_accept_and_identity_epoch_are_checked() {
    let mut state = BrainState::new(7);
    state.enqueue(spec("job-a", "w1")).unwrap();
    let dispatch = state.dispatch_next("w1", 1_000).unwrap().unwrap();
    let good = accept_frame(&dispatch, "w1");

    // A different Worker cannot claim the job even with perfect frame fields.
    let mut wrong_worker = accept_frame(&dispatch, "w2");
    assert_eq!(
        state.accept_dispatch(&wrong_worker),
        Err(RoutingError::WrongWorker {
            worker_id: "w2".into(),
            job_id: "job-a".into(),
            target_worker_id: "w1".into()
        })
    );
    assert_eq!(
        state.attempt("job-a").unwrap().state,
        AttemptState::Dispatched
    );

    // Old epoch / wrong epoch.
    let mut old_epoch = good.clone();
    old_epoch.fence_epoch = 6;
    assert_eq!(
        state.accept_dispatch(&old_epoch),
        Err(RoutingError::StaleEpoch {
            job_id: "job-a".into(),
            got: 6,
            current: 7
        })
    );
    old_epoch.fence_epoch = 8;
    assert_eq!(
        state.accept_dispatch(&old_epoch),
        Err(RoutingError::EpochMismatch {
            job_id: "job-a".into(),
            expected: 7,
            got: 8
        })
    );

    // Stale attempt id / attempt number.
    let mut old_attempt = good.clone();
    old_attempt.attempt_id = "job-a#e7#a0".into();
    assert!(matches!(
        state.accept_dispatch(&old_attempt),
        Err(RoutingError::AttemptMismatch { .. })
    ));
    let mut old_no = good.clone();
    old_no.attempt_no = 2;
    assert_eq!(
        state.accept_dispatch(&old_no),
        Err(RoutingError::AttemptNoMismatch {
            job_id: "job-a".into(),
            expected: 1,
            got: 2
        })
    );
    // Unknown job.
    let mut ghost = good.clone();
    ghost.job_id = "ghost".into();
    assert_eq!(
        state.accept_dispatch(&ghost),
        Err(RoutingError::UnknownJob("ghost".into()))
    );
    assert_eq!(
        state.attempt("job-a").unwrap().state,
        AttemptState::Dispatched
    );

    // Only the exact frame is accepted, exactly once.
    state.accept_dispatch(&good).unwrap();
    assert_eq!(
        state.attempt("job-a").unwrap().state,
        AttemptState::Accepted
    );
    assert_eq!(
        state.accept_dispatch(&good),
        Err(RoutingError::InvalidTransition {
            job_id: "job-a".into(),
            state: AttemptState::Accepted,
            frame: "JobAccepted"
        })
    );
    assert_eq!(
        state.attempt("job-a").unwrap().state,
        AttemptState::Accepted
    );
    // A non-target Worker still cannot interfere after acceptance.
    wrong_worker.attempt_id = good.attempt_id.clone();
    wrong_worker.attempt_no = good.attempt_no;
    wrong_worker.fence_epoch = good.fence_epoch;
    assert!(matches!(
        state.accept_dispatch(&wrong_worker),
        Err(RoutingError::WrongWorker { .. })
    ));
}

#[test]
fn two_phase_start_needs_accept_then_commit_and_is_handed_out_once() {
    let mut state = BrainState::new(7);
    let queued = state.enqueue(spec("job-a", "w1")).unwrap();
    let dispatch = state.dispatch_next("w1", 1_000).unwrap().unwrap();
    let committed = CommittedStart {
        job_id: "job-a".into(),
        attempt_id: dispatch.attempt_id.clone(),
        attempt_no: 1,
        fence_epoch: 7,
        target_worker_id: "w1".into(),
        start_token: 1,
    };

    // No commit before acceptance, and no JobStart frame before commit.
    assert_eq!(
        state.commit_start("w1", "job-a", &queued.attempt_id, 7),
        Err(RoutingError::InvalidTransition {
            job_id: "job-a".into(),
            state: AttemptState::Dispatched,
            frame: "commit_start"
        })
    );
    assert_eq!(
        state.take_job_start(&committed),
        Err(RoutingError::StartTokenMismatch {
            job_id: "job-a".into(),
            expected: None,
            got: 1
        })
    );
    assert_eq!(state.attempt("job-a").unwrap().start_token, None);
    assert!(!state.attempt("job-a").unwrap().start_sent);
    assert_eq!(
        state.attempt("job-a").unwrap().state,
        AttemptState::Dispatched
    );

    state
        .accept_dispatch(&accept_frame(&dispatch, "w1"))
        .unwrap();
    assert_eq!(
        state.take_job_start(&committed),
        Err(RoutingError::StartTokenMismatch {
            job_id: "job-a".into(),
            expected: None,
            got: 1
        })
    );
    assert_eq!(
        state.attempt("job-a").unwrap().state,
        AttemptState::Accepted
    );
    assert_eq!(state.attempt("job-a").unwrap().start_token, None);
    assert!(!state.attempt("job-a").unwrap().start_sent);

    // Commit: state moves to StartCommitted and the token is reserved, but no
    // frame has been handed out (start_sent is still false).
    let real = state
        .commit_start("w1", "job-a", &dispatch.attempt_id, 7)
        .unwrap();
    assert_eq!(real, committed);
    assert_eq!(real.start_token, 1);
    {
        let attempt = state.attempt("job-a").unwrap();
        assert_eq!(attempt.state, AttemptState::StartCommitted);
        assert_eq!(attempt.start_token, Some(1));
        assert!(!attempt.start_sent);
    }
    assert_eq!(
        state.commit_start("w1", "job-a", &dispatch.attempt_id, 7),
        Err(RoutingError::InvalidTransition {
            job_id: "job-a".into(),
            state: AttemptState::StartCommitted,
            frame: "commit_start"
        })
    );
    // A forged token or wrong worker cannot obtain the frame.
    let mut forged = real.clone();
    forged.start_token = 2;
    assert_eq!(
        state.take_job_start(&forged),
        Err(RoutingError::StartTokenMismatch {
            job_id: "job-a".into(),
            expected: Some(1),
            got: 2
        })
    );
    let mut other_worker = real.clone();
    other_worker.target_worker_id = "w2".into();
    assert!(matches!(
        state.take_job_start(&other_worker),
        Err(RoutingError::WrongWorker { .. })
    ));
    assert!(!state.attempt("job-a").unwrap().start_sent);

    let start = state.take_job_start(&real).unwrap();
    assert_eq!(start.job_id, "job-a");
    assert_eq!(start.attempt_id, dispatch.attempt_id);
    assert_eq!(start.attempt_no, 1);
    assert_eq!(start.fence_epoch, 7);
    assert_eq!(start.target_worker_id, "w1");
    assert_eq!(start.start_token, 1);
    {
        let attempt = state.attempt("job-a").unwrap();
        assert_eq!(attempt.state, AttemptState::StartCommitted);
        assert!(attempt.start_sent);
    }
    // Exactly once: a second take cannot produce another JobStart.
    assert_eq!(
        state.take_job_start(&real),
        Err(RoutingError::InvalidTransition {
            job_id: "job-a".into(),
            state: AttemptState::StartCommitted,
            frame: "JobStart"
        })
    );
    // JobStarted moves StartCommitted -> Running only after the frame was taken.
    state.on_job_started(&started_from(&start, "w1")).unwrap();
    assert_eq!(state.attempt("job-a").unwrap().state, AttemptState::Running);
    assert_eq!(
        state.on_job_started(&started_from(&start, "w1")),
        Err(RoutingError::InvalidTransition {
            job_id: "job-a".into(),
            state: AttemptState::Running,
            frame: "JobStarted"
        })
    );
}

#[test]
fn started_frame_is_validated_against_worker_epoch_attempt_and_token() {
    let mut state = BrainState::new(5);
    state.enqueue(spec("job-a", "w1")).unwrap();
    let dispatch = state.dispatch_next("w1", 1_000).unwrap().unwrap();
    let committed = accept_and_commit(&mut state, &dispatch);
    let start = state.take_job_start(&committed).unwrap();
    let good = started_from(&start, "w1");
    assert_eq!(
        state.attempt("job-a").unwrap().state,
        AttemptState::StartCommitted
    );

    let mut wrong_worker = good.clone();
    wrong_worker.worker_id = "w2".into();
    assert!(matches!(
        state.on_job_started(&wrong_worker),
        Err(RoutingError::WrongWorker { .. })
    ));

    let mut old_epoch = good.clone();
    old_epoch.fence_epoch = 4;
    assert_eq!(
        state.on_job_started(&old_epoch),
        Err(RoutingError::StaleEpoch {
            job_id: "job-a".into(),
            got: 4,
            current: 5
        })
    );
    let mut wrong_epoch = good.clone();
    wrong_epoch.fence_epoch = 6;
    assert_eq!(
        state.on_job_started(&wrong_epoch),
        Err(RoutingError::EpochMismatch {
            job_id: "job-a".into(),
            expected: 5,
            got: 6
        })
    );

    let mut wrong_attempt = good.clone();
    wrong_attempt.attempt_id = "job-a#e5#a9".into();
    assert!(matches!(
        state.on_job_started(&wrong_attempt),
        Err(RoutingError::AttemptMismatch { .. })
    ));

    let mut wrong_no = good.clone();
    wrong_no.attempt_no = 2;
    assert_eq!(
        state.on_job_started(&wrong_no),
        Err(RoutingError::AttemptNoMismatch {
            job_id: "job-a".into(),
            expected: 1,
            got: 2
        })
    );

    let mut wrong_token = good.clone();
    wrong_token.start_token = 99;
    assert_eq!(
        state.on_job_started(&wrong_token),
        Err(RoutingError::StartTokenMismatch {
            job_id: "job-a".into(),
            expected: Some(1),
            got: 99
        })
    );

    // Every rejected frame left the attempt untouched.
    assert_eq!(
        state.attempt("job-a").unwrap().state,
        AttemptState::StartCommitted
    );
    state.on_job_started(&good).unwrap();
    assert_eq!(state.attempt("job-a").unwrap().state, AttemptState::Running);
}

#[test]
fn started_before_take_start_is_rejected() {
    let mut state = BrainState::new(5);
    state.enqueue(spec("job-a", "w1")).unwrap();
    let dispatch = state.dispatch_next("w1", 1_000).unwrap().unwrap();
    let committed = accept_and_commit(&mut state, &dispatch);
    let premature = pb::JobStarted {
        job_id: committed.job_id.clone(),
        attempt_id: committed.attempt_id.clone(),
        attempt_no: committed.attempt_no,
        fence_epoch: committed.fence_epoch,
        worker_id: "w1".into(),
        start_token: committed.start_token,
        started_at_ms: 1_500,
    };
    // The token and identity match, but the JobStart frame was never handed out.
    assert_eq!(
        state.on_job_started(&premature),
        Err(RoutingError::InvalidTransition {
            job_id: "job-a".into(),
            state: AttemptState::StartCommitted,
            frame: "JobStarted"
        })
    );
    assert!(!state.attempt("job-a").unwrap().start_sent);
    assert_eq!(
        state.attempt("job-a").unwrap().state,
        AttemptState::StartCommitted
    );
}

#[test]
fn disconnect_while_only_dispatched_or_accepted_requeues_the_same_job() {
    let mut state = BrainState::new(2);
    state.enqueue(spec("job-a", "w1")).unwrap();
    state.enqueue(spec("job-b", "w1")).unwrap();

    // Dispatched, never accepted.
    let first = state.dispatch_next("w1", 100).unwrap().unwrap();
    let report = state.on_worker_disconnect("w1").unwrap();
    assert_eq!(report.job_id.as_deref(), Some("job-a"));
    assert_eq!(
        report.attempt_id.as_deref(),
        Some(first.attempt_id.as_str())
    );
    match &report.action {
        DisconnectAction::Requeued {
            previous_attempt_id,
            new_attempt_id,
            new_attempt_no,
        } => {
            assert_eq!(previous_attempt_id, &first.attempt_id);
            assert_eq!(*new_attempt_no, 2);
            assert_ne!(new_attempt_id, &first.attempt_id);
        }
        other => panic!("expected requeue, got {other:?}"),
    }
    let record = state.attempt("job-a").unwrap().clone();
    assert_eq!(record.state, AttemptState::Queued);
    assert_eq!(record.attempt_no, 2);
    assert_eq!(record.start_token, None);
    assert!(!record.start_sent);
    assert_eq!(record.deadline_unix_ms, None);
    assert_eq!(record.terminal, None);
    let snapshot = state.worker_snapshot("w1");
    assert_eq!(snapshot.in_flight_job, None);
    assert_eq!(
        snapshot.queued_jobs,
        vec!["job-a".to_owned(), "job-b".to_owned()]
    );

    // A stale accept for the abandoned attempt is rejected.
    assert!(matches!(
        state.accept_dispatch(&accept_frame(&first, "w1")),
        Err(RoutingError::AttemptMismatch { .. })
    ));

    // Second attempt: accepted, then disconnect before commit/start -> requeued again.
    let second = state.dispatch_next("w1", 200).unwrap().unwrap();
    assert_eq!(second.attempt_no, 2);
    assert_eq!(second.attempt_id, record.attempt_id);
    assert_eq!(second.deadline_unix_ms, 5_200);
    state.accept_dispatch(&accept_frame(&second, "w1")).unwrap();
    assert_eq!(
        state.attempt("job-a").unwrap().state,
        AttemptState::Accepted
    );
    let report = state.on_worker_disconnect("w1").unwrap();
    match &report.action {
        DisconnectAction::Requeued {
            previous_attempt_id,
            new_attempt_no,
            ..
        } => {
            assert_eq!(previous_attempt_id, &second.attempt_id);
            assert_eq!(*new_attempt_no, 3);
        }
        other => panic!("expected requeue, got {other:?}"),
    }
    assert_eq!(state.attempt("job-a").unwrap().state, AttemptState::Queued);
    assert_eq!(
        state.worker_snapshot("w1").queued_jobs,
        vec!["job-a".to_owned(), "job-b".to_owned()]
    );
    // Repeated stale accepts still cannot claim it.
    assert!(matches!(
        state.accept_dispatch(&accept_frame(&second, "w1")),
        Err(RoutingError::AttemptMismatch { .. })
    ));
    let third = state.dispatch_next("w1", 300).unwrap().unwrap();
    assert_eq!(third.attempt_no, 3);
    assert_eq!(third.attempt_id, "job-a#e2#a3");
    assert_eq!(third.fence_epoch, 2);

    // Disconnecting an unrelated Worker does not disturb this Worker's FIFO.
    let idle = state.on_worker_disconnect("nobody").unwrap();
    assert_eq!(idle.action, DisconnectAction::NoActiveAttempt);
    assert_eq!(idle.job_id, None);
    assert_eq!(
        state.worker_snapshot("w1").queued_jobs,
        vec!["job-b".to_owned()]
    );
    assert_eq!(
        state.worker_snapshot("w1").in_flight_job.as_deref(),
        Some("job-a")
    );
    assert_eq!(state.attempt("job-a").unwrap().attempt_no, 3);
}

#[test]
fn disconnect_without_handed_out_start_frame_requeues_even_after_commit() {
    let mut state = BrainState::new(9);
    state.enqueue(spec("job-a", "w1")).unwrap();
    state.enqueue(spec("job-b", "w1")).unwrap();
    let dispatch = state.dispatch_next("w1", 1_000).unwrap().unwrap();
    let committed = accept_and_commit(&mut state, &dispatch);
    assert_eq!(
        state.attempt("job-a").unwrap().state,
        AttemptState::StartCommitted
    );
    assert!(!state.attempt("job-a").unwrap().start_sent);

    // Disconnect after commit but before take_job_start: no JobStart was sent.
    let report = state.on_worker_disconnect("w1").unwrap();
    match &report.action {
        DisconnectAction::Requeued {
            previous_attempt_id,
            new_attempt_id,
            new_attempt_no,
        } => {
            assert_eq!(previous_attempt_id, &dispatch.attempt_id);
            assert_eq!(*new_attempt_no, 2);
            assert_eq!(new_attempt_id, "job-a#e9#a2");
        }
        other => panic!("expected requeue, got {other:?}"),
    }
    let record = state.attempt("job-a").unwrap();
    assert_eq!(record.state, AttemptState::Queued);
    assert_eq!(record.attempt_no, 2);
    assert_eq!(record.start_token, None);
    assert!(!record.start_sent);
    assert_eq!(record.terminal, None);
    assert_eq!(
        state.worker_snapshot("w1").queued_jobs,
        vec!["job-a".to_owned(), "job-b".to_owned()]
    );
    assert_eq!(state.worker_snapshot("w1").in_flight_job, None);

    // The old CommittedStart / JobStart frame / JobStarted cannot affect attempt 2.
    assert!(matches!(
        state.take_job_start(&committed),
        Err(RoutingError::AttemptMismatch { .. })
    ));
    let old_start = pb::JobStart {
        job_id: committed.job_id.clone(),
        attempt_id: committed.attempt_id.clone(),
        attempt_no: committed.attempt_no,
        fence_epoch: committed.fence_epoch,
        target_worker_id: committed.target_worker_id.clone(),
        start_token: committed.start_token,
    };
    assert!(matches!(
        state.on_job_started(&started_from(&old_start, "w1")),
        Err(RoutingError::AttemptMismatch { .. })
    ));
    assert_eq!(state.attempt("job-a").unwrap().state, AttemptState::Queued);

    // Redelivery uses a fresh attempt id and a fresh monotonic start token.
    let second = state.dispatch_next("w1", 2_000).unwrap().unwrap();
    assert_eq!(second.attempt_no, 2);
    assert_eq!(second.attempt_id, "job-a#e9#a2");
    assert!(matches!(
        state.accept_dispatch(&accept_frame(&dispatch, "w1")),
        Err(RoutingError::AttemptMismatch { .. })
    ));
    let recommitted = accept_and_commit(&mut state, &second);
    assert_eq!(recommitted.attempt_no, 2);
    assert_eq!(
        recommitted.start_token, 2,
        "old token 1 must never be reused"
    );
    let new_start = state.take_job_start(&recommitted).unwrap();
    assert_eq!(new_start.start_token, 2);
    assert_eq!(
        state.attempt("job-a").unwrap().state,
        AttemptState::StartCommitted
    );
    assert!(state.attempt("job-a").unwrap().start_sent);
    state
        .on_job_started(&started_from(&new_start, "w1"))
        .unwrap();
    assert_eq!(state.attempt("job-a").unwrap().state, AttemptState::Running);
}

#[test]
fn disconnect_after_start_frame_handed_out_is_unknown_and_not_redispatched() {
    let mut state = BrainState::new(4);
    for job in ["a", "b"] {
        state.enqueue(spec(job, "w1")).unwrap();
    }
    state.enqueue(spec("c", "w2")).unwrap();
    let d_a = state.dispatch_next("w1", 1_000).unwrap().unwrap();
    let committed = accept_and_commit(&mut state, &d_a);
    let start_a = state.take_job_start(&committed).unwrap();
    assert!(state.attempt("a").unwrap().start_sent);
    assert_eq!(
        state.attempt("a").unwrap().state,
        AttemptState::StartCommitted
    );

    // Disconnect after JobStart was handed out but before JobStarted arrived.
    let report = state.on_worker_disconnect("w1").unwrap();
    assert_eq!(report.job_id.as_deref(), Some("a"));
    assert_eq!(report.attempt_id.as_deref(), Some(d_a.attempt_id.as_str()));
    assert_eq!(
        report.action,
        DisconnectAction::Unknown {
            reason: UnknownReason::DisconnectedAfterStart
        }
    );
    let record = state.attempt("a").unwrap();
    assert_eq!(record.state, AttemptState::Terminal);
    assert_eq!(
        record.attempt_no, 1,
        "unknown attempts keep their identity for audit"
    );
    assert_eq!(
        record.terminal,
        Some(TerminalOutcome::Unknown {
            reason: UnknownReason::DisconnectedAfterStart
        })
    );
    let snapshot = state.worker_snapshot("w1");
    assert_eq!(snapshot.in_flight_job, None);
    assert_eq!(
        snapshot.queued_jobs,
        vec!["b".to_owned()],
        "a must not be requeued"
    );

    // Late frames for a are terminal-rejected, never applied.
    assert!(matches!(
        state.on_job_started(&started_from(&start_a, "w1")),
        Err(RoutingError::AlreadyTerminal { .. })
    ));
    assert!(matches!(
        state.on_job_result(&result_from(&start_a, "w1", "term-a", "{}")),
        Err(RoutingError::AlreadyTerminal { .. })
    ));
    assert!(matches!(
        state.on_job_failed(&failed_from(&start_a, "w1", "X")),
        Err(RoutingError::AlreadyTerminal { .. })
    ));
    assert_eq!(
        state.attempt("a").unwrap().terminal,
        Some(TerminalOutcome::Unknown {
            reason: UnknownReason::DisconnectedAfterStart
        })
    );

    // The slot is free for the next FIFO job; a is not dispatched again.
    let d_b = state.dispatch_next("w1", 2_000).unwrap().unwrap();
    assert_eq!(d_b.job_id, "b");
    assert_eq!(d_b.attempt_no, 1);
    assert_eq!(state.attempt("a").unwrap().attempt_no, 1);
    assert_eq!(
        state.worker_snapshot("w1").queued_jobs,
        Vec::<String>::new()
    );

    // Same rule while Running for w2's job c.
    let d_c = state.dispatch_next("w2", 3_000).unwrap().unwrap();
    let (_c, start_c) = start_running(&mut state, &d_c);
    assert_eq!(state.attempt("c").unwrap().state, AttemptState::Running);
    let report = state.on_worker_disconnect("w2").unwrap();
    assert_eq!(
        report.action,
        DisconnectAction::Unknown {
            reason: UnknownReason::DisconnectedAfterStart
        }
    );
    assert_eq!(
        state.attempt("c").unwrap().terminal,
        Some(TerminalOutcome::Unknown {
            reason: UnknownReason::DisconnectedAfterStart
        })
    );
    assert!(state.dispatch_next("w2", 4_000).unwrap().is_none());
    assert!(matches!(
        state.on_job_result(&result_from(&start_c, "w2", "term-c", "{}")),
        Err(RoutingError::AlreadyTerminal { .. })
    ));
    assert_eq!(
        state.attempt("c").unwrap().terminal,
        Some(TerminalOutcome::Unknown {
            reason: UnknownReason::DisconnectedAfterStart
        })
    );
}

#[test]
fn old_brain_epoch_frames_cannot_mutate_the_new_epoch_state() {
    let mut old = BrainState::new(5);
    old.enqueue(spec("a", "w1")).unwrap();
    old.enqueue(spec("queued", "w1")).unwrap();
    let d_a = old.dispatch_next("w1", 1_000).unwrap().unwrap();
    let (_committed, start_a) = start_running(&mut old, &d_a);
    let old_token = start_a.start_token;
    assert_eq!(old_token, 1);
    assert_eq!(old.attempt("queued").unwrap().state, AttemptState::Queued);

    // Brain restart: epoch advances and every volatile attempt is superseded.
    let new_epoch = old.advance_fence_epoch().unwrap();
    assert_eq!(new_epoch, 6);
    assert_eq!(old.fence_epoch(), 6);
    for job in ["a", "queued"] {
        let record = old.attempt(job).unwrap();
        assert_eq!(record.state, AttemptState::Terminal);
        assert_eq!(
            record.terminal,
            Some(TerminalOutcome::Unknown {
                reason: UnknownReason::BrainEpochSuperseded
            })
        );
    }
    assert_eq!(old.worker_snapshot("w1").in_flight_job, None);
    assert!(old.worker_snapshot("w1").queued_jobs.is_empty());

    // Old-epoch frames (even with otherwise valid identity/token) are rejected.
    let old_result = result_from(&start_a, "w1", "stale-terminal", "{}");
    assert_eq!(
        old.on_job_result(&old_result),
        Err(RoutingError::StaleEpoch {
            job_id: "a".into(),
            got: 5,
            current: 6
        })
    );
    assert_eq!(
        old.on_job_started(&started_from(&start_a, "w1")),
        Err(RoutingError::StaleEpoch {
            job_id: "a".into(),
            got: 5,
            current: 6
        })
    );
    assert_eq!(
        old.on_job_failed(&failed_from(&start_a, "w1", "X")),
        Err(RoutingError::StaleEpoch {
            job_id: "a".into(),
            got: 5,
            current: 6
        })
    );
    let cancel_old = cancel_from(&d_a, "old");
    assert!(matches!(
        old.request_cancel("w1", "a", &d_a.attempt_id, 5, "old"),
        Err(RoutingError::StaleEpoch { .. })
    ));
    assert_eq!(
        old.on_job_cancelled(&cancelled_from(&cancel_old, "w1", old_token, true)),
        Err(RoutingError::StaleEpoch {
            job_id: "a".into(),
            got: 5,
            current: 6
        })
    );
    assert_eq!(
        old.accept_dispatch(&accept_frame(&d_a, "w1")),
        Err(RoutingError::StaleEpoch {
            job_id: "a".into(),
            got: 5,
            current: 6
        })
    );
    assert_eq!(
        old.attempt("a").unwrap().terminal,
        Some(TerminalOutcome::Unknown {
            reason: UnknownReason::BrainEpochSuperseded
        })
    );

    // A fresh job under the new epoch works and old/future epoch frames fail.
    // (The old terminal job id "a" cannot be reused inside this BrainState.)
    let _fresh = old.enqueue(spec("fresh", "w1")).unwrap();
    assert_eq!(old.attempt("fresh").unwrap().fence_epoch, 6);
    assert_eq!(old.attempt("fresh").unwrap().attempt_no, 1);
    let d_new = old.dispatch_next("w1", 2_000).unwrap().unwrap();
    assert_eq!(d_new.job_id, "fresh");
    assert_eq!(d_new.fence_epoch, 6);
    assert_eq!(d_new.attempt_id, "fresh#e6#a1");
    let (_c, start_new) = start_running(&mut old, &d_new);
    assert_eq!(
        start_new.start_token, 2,
        "start tokens stay monotonic across epochs"
    );

    // Re-labelling the new epoch but keeping an old-style attempt id cannot match.
    let mut forged_epoch = result_from(&start_new, "w1", "forged", "{}");
    forged_epoch.attempt_id = "fresh#e6#a0".into();
    assert!(matches!(
        old.on_job_result(&forged_epoch),
        Err(RoutingError::AttemptMismatch { .. })
    ));
    let mut future_epoch = result_from(&start_new, "w1", "future", "{}");
    future_epoch.fence_epoch = 7;
    assert_eq!(
        old.on_job_result(&future_epoch),
        Err(RoutingError::EpochMismatch {
            job_id: "fresh".into(),
            expected: 6,
            got: 7
        })
    );
    // The old epoch-5 result still cannot touch the new running attempt.
    assert_eq!(
        old.on_job_result(&old_result),
        Err(RoutingError::StaleEpoch {
            job_id: "a".into(),
            got: 5,
            current: 6
        })
    );
    assert_eq!(old.attempt("fresh").unwrap().state, AttemptState::Running);
    assert_eq!(old.attempt("fresh").unwrap().terminal, None);
    assert_eq!(old.attempt("fresh").unwrap().start_token, Some(2));

    // A completely fresh state for the restarted Brain does not even know old jobs.
    let mut restarted = BrainState::new(6);
    assert_eq!(
        restarted.on_job_result(&old_result),
        Err(RoutingError::UnknownJob("a".into()))
    );
    assert!(
        restarted.enqueue(spec("a", "w1")).is_ok(),
        "new Brain may re-enqueue a from durable state"
    );
    assert_eq!(restarted.attempt("a").unwrap().fence_epoch, 6);
}

#[test]
fn natural_completion_wins_and_late_cancel_or_failure_is_rejected() {
    let mut state = BrainState::new(3);
    state.enqueue(spec("a", "w1")).unwrap();
    let (dispatch, start) = run_queued_job(&mut state, "w1", "a", 1_000);
    let result = result_from(&start, "w1", "term-a", "{\"ok\":true}");
    state.on_job_result(&result).unwrap();
    let completed = TerminalOutcome::Completed {
        terminal_id: "term-a".into(),
    };
    assert_eq!(state.attempt("a").unwrap().state, AttemptState::Terminal);
    assert_eq!(
        state.attempt("a").unwrap().terminal,
        Some(completed.clone())
    );
    assert_eq!(state.worker_snapshot("w1").in_flight_job, None);

    // Duplicate natural result.
    assert_eq!(
        state.on_job_result(&result),
        Err(RoutingError::AlreadyTerminal {
            job_id: "a".into(),
            outcome: completed.clone()
        })
    );
    // Late failure, late cancel request and late JobCancelled all see Completed.
    assert!(matches!(
        state.on_job_failed(&failed_from(&start, "w1", "LATE")),
        Err(RoutingError::AlreadyTerminal { .. })
    ));
    assert_eq!(
        state.request_cancel("w1", "a", &dispatch.attempt_id, 3, "too-late"),
        Err(RoutingError::AlreadyTerminal {
            job_id: "a".into(),
            outcome: completed.clone()
        })
    );
    let late_cancel = cancel_from(&dispatch, "too-late");
    assert_eq!(
        state.on_job_cancelled(&cancelled_from(&late_cancel, "w1", start.start_token, true)),
        Err(RoutingError::AlreadyTerminal {
            job_id: "a".into(),
            outcome: completed.clone()
        })
    );
    assert_eq!(state.attempt("a").unwrap().terminal, Some(completed));
    assert!(!state.attempt("a").unwrap().cancel_requested);

    // The Worker slot was released and the next job can dispatch.
    state.enqueue(spec("b", "w1")).unwrap();
    let next = state.dispatch_next("w1", 2_000).unwrap().unwrap();
    assert_eq!(next.job_id, "b");
}

#[test]
fn cancel_requires_confirmed_exit_and_natural_result_wins_the_late_race() {
    let mut state = BrainState::new(3);
    state.enqueue(spec("a", "w1")).unwrap();
    state.enqueue(spec("b", "w1")).unwrap();
    let (dispatch_a, start_a) = run_queued_job(&mut state, "w1", "a", 1_000);

    let cancel = state
        .request_cancel("w1", "a", &dispatch_a.attempt_id, 3, "user requested")
        .unwrap();
    assert_eq!(cancel.job_id, "a");
    assert_eq!(cancel.attempt_id, dispatch_a.attempt_id);
    assert_eq!(cancel.attempt_no, 1);
    assert_eq!(cancel.fence_epoch, 3);
    assert_eq!(cancel.target_worker_id, "w1");
    assert_eq!(cancel.reason, "user requested");
    // Requesting a cancel does not mark the job cancelled.
    {
        let record = state.attempt("a").unwrap();
        assert_eq!(record.state, AttemptState::Running);
        assert!(record.cancel_requested);
        assert_eq!(record.terminal, None);
        assert_eq!(
            state.worker_snapshot("w1").in_flight_job.as_deref(),
            Some("a")
        );
    }
    assert_eq!(
        state.request_cancel("w1", "a", &dispatch_a.attempt_id, 3, "again"),
        Err(RoutingError::CancelAlreadyRequested("a".into()))
    );
    // Unconfirmed exit cannot complete the cancellation.
    assert_eq!(
        state.on_job_cancelled(&cancelled_from(&cancel, "w1", start_a.start_token, false)),
        Err(RoutingError::CancellationNotConfirmed("a".into()))
    );
    {
        let record = state.attempt("a").unwrap();
        assert_eq!(record.state, AttemptState::Running);
        assert_eq!(record.terminal, None);
    }
    // Wrong Worker / wrong token cannot complete it either.
    assert!(matches!(
        state.on_job_cancelled(&cancelled_from(&cancel, "w2", start_a.start_token, true)),
        Err(RoutingError::WrongWorker { .. })
    ));
    assert_eq!(
        state.on_job_cancelled(&cancelled_from(
            &cancel,
            "w1",
            start_a.start_token + 7,
            true
        )),
        Err(RoutingError::StartTokenMismatch {
            job_id: "a".into(),
            expected: Some(start_a.start_token),
            got: start_a.start_token + 7
        })
    );
    assert_eq!(state.attempt("a").unwrap().state, AttemptState::Running);

    // The natural result arrives before JobCancelled: it wins the race.
    state
        .on_job_result(&result_from(&start_a, "w1", "term-a", "{\"done\":true}"))
        .unwrap();
    let completed = TerminalOutcome::Completed {
        terminal_id: "term-a".into(),
    };
    assert_eq!(
        state.attempt("a").unwrap().terminal,
        Some(completed.clone())
    );
    // The confirmed cancellation arriving late must not overwrite Completed.
    assert_eq!(
        state.on_job_cancelled(&cancelled_from(&cancel, "w1", start_a.start_token, true)),
        Err(RoutingError::AlreadyTerminal {
            job_id: "a".into(),
            outcome: completed.clone()
        })
    );
    assert_eq!(state.attempt("a").unwrap().terminal, Some(completed));
    assert_eq!(state.worker_snapshot("w1").in_flight_job, None);

    // Second job: the confirmed cancellation arrives first and wins.
    let d_b = state.dispatch_next("w1", 2_000).unwrap().unwrap();
    assert_eq!(d_b.job_id, "b");
    let (_c_b, start_b) = start_running(&mut state, &d_b);
    let cancel_b = state
        .request_cancel("w1", "b", &d_b.attempt_id, 3, "stop")
        .unwrap();
    // A result that arrives after cancellation was requested but before exit
    // confirmation would also be a valid natural terminal; here the Worker
    // instead confirms the exit.
    state
        .on_job_cancelled(&cancelled_from(&cancel_b, "w1", start_b.start_token, true))
        .unwrap();
    assert_eq!(
        state.attempt("b").unwrap().terminal,
        Some(TerminalOutcome::Cancelled)
    );
    assert_eq!(state.worker_snapshot("w1").in_flight_job, None);
    // Late natural result / duplicate cancellation cannot overwrite Cancelled.
    assert!(matches!(
        state.on_job_result(&result_from(&start_b, "w1", "term-b", "{}")),
        Err(RoutingError::AlreadyTerminal { .. })
    ));
    assert!(matches!(
        state.on_job_cancelled(&cancelled_from(&cancel_b, "w1", start_b.start_token, true)),
        Err(RoutingError::AlreadyTerminal { .. })
    ));
    assert_eq!(
        state.attempt("b").unwrap().terminal,
        Some(TerminalOutcome::Cancelled)
    );
}

#[test]
fn cancellation_is_only_valid_for_an_actually_requested_running_attempt() {
    let mut state = BrainState::new(4);
    state.enqueue(spec("a", "w1")).unwrap();
    let (dispatch_a, start_a) = run_queued_job(&mut state, "w1", "a", 1_000);
    // No request_cancel was issued: a confirmed JobCancelled is unexpected.
    let unrequested = cancel_from(&dispatch_a, "surprise");
    assert_eq!(
        state.on_job_cancelled(&cancelled_from(
            &unrequested,
            "w1",
            start_a.start_token,
            true
        )),
        Err(RoutingError::UnexpectedCancellation("a".into()))
    );
    assert_eq!(state.attempt("a").unwrap().state, AttemptState::Running);
    assert_eq!(state.attempt("a").unwrap().terminal, None);

    // Cancel requested while StartCommitted (JobStart handed out, not started)
    // is not a running attempt: neither request nor JobCancelled is accepted.
    let mut state = BrainState::new(4);
    state.enqueue(spec("b", "w1")).unwrap();
    let d_b = state.dispatch_next("w1", 1_000).unwrap().unwrap();
    let committed = accept_and_commit(&mut state, &d_b);
    let start_b = state.take_job_start(&committed).unwrap();
    assert_eq!(
        state.request_cancel("w1", "b", &d_b.attempt_id, 4, "early"),
        Err(RoutingError::InvalidTransition {
            job_id: "b".into(),
            state: AttemptState::StartCommitted,
            frame: "JobCancel"
        })
    );
    assert!(!state.attempt("b").unwrap().cancel_requested);
    let early_cancel = cancel_from(&d_b, "early");
    assert_eq!(
        state.on_job_cancelled(&cancelled_from(
            &early_cancel,
            "w1",
            start_b.start_token,
            true
        )),
        Err(RoutingError::InvalidTransition {
            job_id: "b".into(),
            state: AttemptState::StartCommitted,
            frame: "JobCancelled"
        })
    );
    assert_eq!(
        state.attempt("b").unwrap().state,
        AttemptState::StartCommitted
    );
}

#[test]
fn job_failed_is_allowed_after_start_handed_out_and_while_running() {
    let mut state = BrainState::new(4);
    state.enqueue(spec("spawn-fail", "w1")).unwrap();
    let d_a = state.dispatch_next("w1", 1_000).unwrap().unwrap();
    let committed = accept_and_commit(&mut state, &d_a);
    let start = state.take_job_start(&committed).unwrap();
    let failed = failed_from(&start, "w1", "SPAWN_FAILED");

    // Before the JobStart frame was handed out, JobFailed is rejected.
    let mut state_early = BrainState::new(4);
    state_early.enqueue(spec("spawn-fail", "w1")).unwrap();
    let d_early = state_early.dispatch_next("w1", 1_000).unwrap().unwrap();
    let c_early = accept_and_commit(&mut state_early, &d_early);
    let start_early = pb::JobStart {
        job_id: c_early.job_id.clone(),
        attempt_id: c_early.attempt_id.clone(),
        attempt_no: c_early.attempt_no,
        fence_epoch: c_early.fence_epoch,
        target_worker_id: c_early.target_worker_id.clone(),
        start_token: c_early.start_token,
    };
    assert_eq!(
        state_early.on_job_failed(&failed_from(&start_early, "w1", "SPAWN_FAILED")),
        Err(RoutingError::InvalidTransition {
            job_id: "spawn-fail".into(),
            state: AttemptState::StartCommitted,
            frame: "JobFailed"
        })
    );
    assert_eq!(
        state_early.attempt("spawn-fail").unwrap().state,
        AttemptState::StartCommitted
    );
    assert_eq!(
        state_early.worker_snapshot("w1").in_flight_job.as_deref(),
        Some("spawn-fail")
    );

    // Wrong token / empty code are rejected without changing state.
    let mut wrong_token = failed.clone();
    wrong_token.start_token += 1;
    assert!(matches!(
        state.on_job_failed(&wrong_token),
        Err(RoutingError::StartTokenMismatch { .. })
    ));
    let mut empty_code = failed.clone();
    empty_code.code = "  ".into();
    assert_eq!(
        state.on_job_failed(&empty_code),
        Err(RoutingError::InvalidFailureCode)
    );
    assert_eq!(
        state.attempt("spawn-fail").unwrap().state,
        AttemptState::StartCommitted
    );
    assert_eq!(
        state.worker_snapshot("w1").in_flight_job.as_deref(),
        Some("spawn-fail")
    );

    // A process that fails to spawn after JobStart was handed out is a real failure terminal.
    state.on_job_failed(&failed).unwrap();
    let expected = TerminalOutcome::Failed {
        code: "SPAWN_FAILED".into(),
        message: "tool failed".into(),
        retryable: false,
    };
    assert_eq!(
        state.attempt("spawn-fail").unwrap().terminal,
        Some(expected.clone())
    );
    assert_eq!(
        state.attempt("spawn-fail").unwrap().state,
        AttemptState::Terminal
    );
    assert_eq!(state.worker_snapshot("w1").in_flight_job, None);
    // Duplicate failure, late result and late cancel cannot alter it.
    assert_eq!(
        state.on_job_failed(&failed),
        Err(RoutingError::AlreadyTerminal {
            job_id: "spawn-fail".into(),
            outcome: expected.clone()
        })
    );
    assert!(matches!(
        state.on_job_result(&result_from(&start, "w1", "term", "{}")),
        Err(RoutingError::AlreadyTerminal { .. })
    ));
    assert!(matches!(
        state.request_cancel("w1", "spawn-fail", &d_a.attempt_id, 4, "late"),
        Err(RoutingError::AlreadyTerminal { .. })
    ));
    assert_eq!(
        state.attempt("spawn-fail").unwrap().terminal,
        Some(expected)
    );

    // JobFailed is also valid while Running.
    state.enqueue(spec("tool-fail", "w1")).unwrap();
    let (d_b, start_b) = run_queued_job(&mut state, "w1", "tool-fail", 2_000);
    assert_eq!(d_b.job_id, "tool-fail");
    let mut running_failure = failed_from(&start_b, "w1", "TOOL_ERROR");
    running_failure.retryable = true;
    state.on_job_failed(&running_failure).unwrap();
    assert_eq!(
        state.attempt("tool-fail").unwrap().terminal,
        Some(TerminalOutcome::Failed {
            code: "TOOL_ERROR".into(),
            message: "tool failed".into(),
            retryable: true
        })
    );
    assert_eq!(state.worker_snapshot("w1").in_flight_job, None);
}

#[test]
fn result_payload_must_have_terminal_id_and_be_bounded_or_a_valid_artifact_ref() {
    let mut state = BrainState::with_max_inline_result_bytes(3, 8);
    assert_eq!(state.max_inline_result_bytes(), 8);
    state.enqueue(spec("a", "w1")).unwrap();
    let (_d_a, start_a) = run_queued_job(&mut state, "w1", "a", 1_000);
    let good = result_from(&start_a, "w1", "term-a", "{}");

    let mut missing_terminal = good.clone();
    missing_terminal.terminal_id = "   ".into();
    assert_eq!(
        state.on_job_result(&missing_terminal),
        Err(RoutingError::InvalidTerminalId)
    );

    let mut missing_payload = good.clone();
    missing_payload.payload = None;
    assert_eq!(
        state.on_job_result(&missing_payload),
        Err(RoutingError::MissingResultPayload)
    );

    let mut empty_inline = good.clone();
    empty_inline.payload = Some(pb::job_result::Payload::InlineJson(String::new()));
    assert_eq!(
        state.on_job_result(&empty_inline),
        Err(RoutingError::EmptyInlineResult)
    );

    let mut too_large = good.clone();
    too_large.payload = Some(pb::job_result::Payload::InlineJson("123456789".into()));
    assert_eq!(
        state.on_job_result(&too_large),
        Err(RoutingError::InlineResultTooLarge { size: 9, limit: 8 })
    );

    let mut empty_artifact = good.clone();
    empty_artifact.payload = Some(pb::job_result::Payload::Artifact(pb::ArtifactRef {
        artifact_id: "  ".into(),
        size_bytes: 1,
        sha256_hex: "a".repeat(64),
    }));
    assert!(matches!(
        state.on_job_result(&empty_artifact),
        Err(RoutingError::InvalidArtifactRef(_))
    ));

    let mut bad_digest = good.clone();
    bad_digest.payload = Some(pb::job_result::Payload::Artifact(pb::ArtifactRef {
        artifact_id: "art-1".into(),
        size_bytes: 1,
        sha256_hex: "not-hex".into(),
    }));
    assert!(matches!(
        state.on_job_result(&bad_digest),
        Err(RoutingError::InvalidArtifactRef(_))
    ));

    // None of the rejected frames changed the Running attempt or freed the Worker.
    {
        let record = state.attempt("a").unwrap();
        assert_eq!(record.state, AttemptState::Running);
        assert_eq!(record.terminal, None);
        assert_eq!(
            state.worker_snapshot("w1").in_flight_job.as_deref(),
            Some("a")
        );
    }

    // An inline result exactly at the byte cap is accepted.
    let exact = result_from(&start_a, "w1", "term-a", "12345678");
    assert_eq!(
        exact.payload.as_ref().map(|p| match p {
            pb::job_result::Payload::InlineJson(s) => s.len(),
            _ => 0,
        }),
        Some(8)
    );
    state.on_job_result(&exact).unwrap();
    assert_eq!(
        state.attempt("a").unwrap().terminal,
        Some(TerminalOutcome::Completed {
            terminal_id: "term-a".into()
        })
    );

    // An artifact-referenced result is accepted without inline bytes.
    state.enqueue(spec("b", "w1")).unwrap();
    let (d_b, start_b) = run_queued_job(&mut state, "w1", "b", 4_000);
    assert_eq!(d_b.job_id, "b");
    let mut artifact_result = result_from(&start_b, "w1", "term-b", "ignored");
    artifact_result.payload = Some(pb::job_result::Payload::Artifact(pb::ArtifactRef {
        artifact_id: "art-1".into(),
        size_bytes: 42,
        sha256_hex: "0123456789abcdef".repeat(4),
    }));
    state.on_job_result(&artifact_result).unwrap();
    assert_eq!(
        state.attempt("b").unwrap().terminal,
        Some(TerminalOutcome::Completed {
            terminal_id: "term-b".into()
        })
    );
}

#[test]
fn start_tokens_stay_strictly_monotonic_across_jobs_attempts_and_epochs() {
    let mut state = BrainState::new(1);
    for job in ["a", "b", "c"] {
        state.enqueue(spec(job, "w1")).unwrap();
    }
    let (_d_a, start_a) = run_queued_job(&mut state, "w1", "a", 1_000);
    assert_eq!(start_a.start_token, 1);
    state
        .on_job_result(&result_from(&start_a, "w1", "t-a", "{}"))
        .unwrap();

    let (_d_b, start_b) = run_queued_job(&mut state, "w1", "b", 2_000);
    assert_eq!(start_b.start_token, 2);
    state
        .on_job_result(&result_from(&start_b, "w1", "t-b", "{}"))
        .unwrap();

    // Commit a third token, then requeue before it is handed out.
    let d_c = state.dispatch_next("w1", 3_000).unwrap().unwrap();
    let committed_c1 = accept_and_commit(&mut state, &d_c);
    assert_eq!(committed_c1.start_token, 3);
    let report = state.on_worker_disconnect("w1").unwrap();
    assert!(matches!(
        report.action,
        DisconnectAction::Requeued {
            new_attempt_no: 2,
            ..
        }
    ));
    let d_c2 = state.dispatch_next("w1", 4_000).unwrap().unwrap();
    assert_eq!(d_c2.job_id, "c");
    assert_eq!(d_c2.attempt_no, 2);
    // The already-issued token 3 can never be handed out for attempt 2.
    assert!(matches!(
        state.take_job_start(&committed_c1),
        Err(RoutingError::AttemptMismatch { .. })
    ));
    let committed_c2 = accept_and_commit(&mut state, &d_c2);
    assert_eq!(committed_c2.start_token, 4);
    let start_c2 = state.take_job_start(&committed_c2).unwrap();
    assert_eq!(start_c2.start_token, 4);
    assert_eq!(state.attempt("a").unwrap().start_token, Some(1));
    assert_eq!(state.attempt("b").unwrap().start_token, Some(2));
    assert_eq!(state.attempt("c").unwrap().start_token, Some(4));
    state
        .on_job_started(&started_from(&start_c2, "w1"))
        .unwrap();
    state
        .on_job_result(&result_from(&start_c2, "w1", "t-c", "{}"))
        .unwrap();

    // Epoch advance: next start token keeps increasing.
    state.advance_fence_epoch().unwrap();
    state.enqueue(spec("d", "w1")).unwrap();
    let (_d_d, start_d) = run_queued_job(&mut state, "w1", "d", 5_000);
    assert_eq!(start_d.start_token, 5);
    assert_eq!(start_d.fence_epoch, 2);
}

#[test]
fn dispatch_deadline_saturates_and_unknown_worker_lookup_is_be_empty() {
    let mut state = BrainState::new(1);
    let spec = JobSpec::new("long", "w1", "sleep", "{}", u64::MAX);
    state.enqueue(spec).unwrap();
    assert!(state.dispatch_next("w1", 123).unwrap().is_some());
    let record = state.attempt("long").unwrap();
    assert_eq!(record.deadline_unix_ms, Some(u64::MAX));
    assert_eq!(record.state, AttemptState::Dispatched);
    assert!(state.dispatch_next("w1", 999).unwrap().is_none());

    let snapshot = state.worker_snapshot("nobody");
    assert_eq!(snapshot.worker_id, "nobody");
    assert_eq!(snapshot.in_flight_job, None);
    assert!(snapshot.queued_jobs.is_empty());
    let idle = state.on_worker_disconnect("nobody").unwrap();
    assert_eq!(idle.action, DisconnectAction::NoActiveAttempt);
    assert_eq!(idle.job_id, None);
    assert_eq!(idle.attempt_id, None);
}

#[test]
fn unknown_jobs_frames_are_rejected_and_terminal_job_ids_cannot_be_reused() {
    let mut state = BrainState::new(1);
    state.enqueue(spec("a", "w1")).unwrap();
    let (d_a, start_a) = run_queued_job(&mut state, "w1", "a", 100);
    state
        .on_job_result(&result_from(&start_a, "w1", "t-a", "{}"))
        .unwrap();

    // Job ids are never reused, even after the job is terminal.
    assert_eq!(
        state.enqueue(spec("a", "w1")),
        Err(RoutingError::DuplicateJob("a".into()))
    );
    // Idle Worker disconnect does not disturb its queue (there is none here).
    let idle = state.on_worker_disconnect("w1").unwrap();
    assert_eq!(idle.action, DisconnectAction::NoActiveAttempt);
    assert_eq!(idle.job_id, None);

    // Every handler rejects frames for unknown jobs with UnknownJob.
    let ghost_accept = pb::JobAccepted {
        job_id: "ghost".into(),
        attempt_id: "ghost#e1#a1".into(),
        attempt_no: 1,
        fence_epoch: 1,
        worker_id: "w1".into(),
    };
    assert_eq!(
        state.accept_dispatch(&ghost_accept),
        Err(RoutingError::UnknownJob("ghost".into()))
    );
    assert_eq!(
        state.commit_start("w1", "ghost", "ghost#e1#a1", 1),
        Err(RoutingError::UnknownJob("ghost".into()))
    );
    let mut ghost_result = result_from(&start_a, "w1", "t", "{}");
    ghost_result.job_id = "ghost".into();
    assert_eq!(
        state.on_job_result(&ghost_result),
        Err(RoutingError::UnknownJob("ghost".into()))
    );
    let mut ghost_failed = failed_from(&start_a, "w1", "X");
    ghost_failed.job_id = "ghost".into();
    assert_eq!(
        state.on_job_failed(&ghost_failed),
        Err(RoutingError::UnknownJob("ghost".into()))
    );
    let mut ghost_cancel = cancel_from(&d_a, "x");
    ghost_cancel.job_id = "ghost".into();
    assert_eq!(
        state.on_job_cancelled(&cancelled_from(&ghost_cancel, "w1", 1, true)),
        Err(RoutingError::UnknownJob("ghost".into()))
    );
    assert_eq!(
        state.request_cancel("w1", "ghost", "ghost#e1#a1", 1, "x"),
        Err(RoutingError::UnknownJob("ghost".into()))
    );
    let mut ghost_start = started_from(&start_a, "w1");
    ghost_start.job_id = "ghost".into();
    assert_eq!(
        state.on_job_started(&ghost_start),
        Err(RoutingError::UnknownJob("ghost".into()))
    );

    // Disconnecting a Worker whose job is merely queued (not dispatched) is a no-op.
    state.enqueue(spec("b", "w2")).unwrap();
    let report = state.on_worker_disconnect("w2").unwrap();
    assert_eq!(report.action, DisconnectAction::NoActiveAttempt);
    assert_eq!(report.job_id, None);
    assert_eq!(state.attempt("b").unwrap().state, AttemptState::Queued);
    assert_eq!(
        state.worker_snapshot("w2").queued_jobs,
        vec!["b".to_owned()]
    );
}

#[test]
fn accepted_results_are_retained_with_provenance_and_never_overwritten() {
    let mut state = BrainState::new(5);
    for job in ["inline", "artifact", "failed", "cancelled", "disconnected"] {
        state.enqueue(spec(job, "w1")).unwrap();
    }
    let (dispatch_inline, start_inline) = run_queued_job(&mut state, "w1", "inline", 1_000);
    assert_eq!(state.attempt("inline").unwrap().result, None);
    let inline_json = "{\"text\":\"héllo\",\"n\":1}";
    let good = result_from(&start_inline, "w1", "term-inline", inline_json);

    // Every rejected frame leaves both the lifecycle and the retained result
    // untouched: the attempt stays Running with no stored payload.
    let mut wrong_token = good.clone();
    wrong_token.start_token += 1;
    assert!(matches!(
        state.on_job_result(&wrong_token),
        Err(RoutingError::StartTokenMismatch { .. })
    ));
    let mut wrong_epoch = good.clone();
    wrong_epoch.fence_epoch += 1;
    assert!(matches!(
        state.on_job_result(&wrong_epoch),
        Err(RoutingError::EpochMismatch { .. })
    ));
    let mut wrong_attempt = good.clone();
    wrong_attempt.attempt_id.push_str("-x");
    assert!(matches!(
        state.on_job_result(&wrong_attempt),
        Err(RoutingError::AttemptMismatch { .. })
    ));
    let mut wrong_attempt_no = good.clone();
    wrong_attempt_no.attempt_no += 1;
    assert!(matches!(
        state.on_job_result(&wrong_attempt_no),
        Err(RoutingError::AttemptNoMismatch { .. })
    ));
    let mut wrong_worker = good.clone();
    wrong_worker.worker_id = "w2".into();
    assert!(matches!(
        state.on_job_result(&wrong_worker),
        Err(RoutingError::WrongWorker { .. })
    ));
    let mut empty_terminal = good.clone();
    empty_terminal.terminal_id = "  ".into();
    assert_eq!(
        state.on_job_result(&empty_terminal),
        Err(RoutingError::InvalidTerminalId)
    );
    let bad_payloads = [
        None,
        Some(pb::job_result::Payload::InlineJson(String::new())),
        Some(pb::job_result::Payload::InlineJson(
            "x".repeat(state.max_inline_result_bytes() + 1),
        )),
        Some(pb::job_result::Payload::Artifact(pb::ArtifactRef {
            artifact_id: " ".into(),
            size_bytes: 1,
            sha256_hex: "0".repeat(64),
        })),
        Some(pb::job_result::Payload::Artifact(pb::ArtifactRef {
            artifact_id: "artifact-x".into(),
            size_bytes: 1,
            sha256_hex: "zz".into(),
        })),
    ];
    for payload in bad_payloads {
        let mut bad = good.clone();
        bad.payload = payload;
        assert!(state.on_job_result(&bad).is_err());
    }
    assert_eq!(
        state.attempt("inline").unwrap().state,
        AttemptState::Running
    );
    assert_eq!(state.attempt("inline").unwrap().result, None);
    assert_eq!(state.attempt("inline").unwrap().terminal, None);

    state.on_job_result(&good).unwrap();
    let retained = state.attempt("inline").unwrap().clone();
    let expected = JobResultRecord {
        job_id: "inline".into(),
        attempt_id: start_inline.attempt_id.clone(),
        attempt_no: start_inline.attempt_no,
        fence_epoch: 5,
        target_worker_id: "w1".into(),
        start_token: start_inline.start_token,
        terminal_id: "term-inline".into(),
        payload: JobResultPayload::InlineJson {
            inline_json: inline_json.into(),
        },
    };
    assert_eq!(retained.result, Some(expected.clone()));
    assert_eq!(retained.start_token, Some(expected.start_token));
    assert_eq!(
        retained.terminal,
        Some(TerminalOutcome::Completed {
            terminal_id: "term-inline".into()
        })
    );

    // A byte-identical replay is rejected as AlreadyTerminal and changes nothing.
    assert_eq!(
        state.on_job_result(&good),
        Err(RoutingError::AlreadyTerminal {
            job_id: "inline".into(),
            outcome: TerminalOutcome::Completed {
                terminal_id: "term-inline".into()
            }
        })
    );
    assert_eq!(
        state.attempt("inline").unwrap().result,
        Some(expected.clone())
    );
    // A conflicting late result (different terminal_id and payload) cannot
    // overwrite the first accepted outcome or its retained result.
    let mut conflicting = good.clone();
    conflicting.terminal_id = "term-other".into();
    conflicting.payload = Some(pb::job_result::Payload::InlineJson(
        "{\"other\":true}".into(),
    ));
    assert!(matches!(
        state.on_job_result(&conflicting),
        Err(RoutingError::AlreadyTerminal { .. })
    ));
    assert_eq!(
        state.attempt("inline").unwrap().result,
        Some(expected.clone())
    );
    // Late failure and late cancel requests also leave Completed intact.
    assert!(matches!(
        state.on_job_failed(&failed_from(&start_inline, "w1", "LATE")),
        Err(RoutingError::AlreadyTerminal { .. })
    ));
    assert!(matches!(
        state.request_cancel("w1", "inline", &dispatch_inline.attempt_id, 5, "late"),
        Err(RoutingError::AlreadyTerminal { .. })
    ));
    assert_eq!(state.attempt("inline").unwrap().result, Some(expected));

    // Artifact-backed completion keeps every ArtifactRef field.
    let (_dispatch_art, start_art) = run_queued_job(&mut state, "w1", "artifact", 2_000);
    let sha256_hex = "0123456789abcdef".repeat(4);
    let mut art_result = result_from(&start_art, "w1", "term-art", "{}");
    art_result.payload = Some(pb::job_result::Payload::Artifact(pb::ArtifactRef {
        artifact_id: "artifact-42".into(),
        size_bytes: 4_096,
        sha256_hex: sha256_hex.clone(),
    }));
    state.on_job_result(&art_result).unwrap();
    let artifact_record = state.attempt("artifact").unwrap().result.clone().unwrap();
    assert_eq!(
        artifact_record.payload,
        JobResultPayload::Artifact {
            artifact_id: "artifact-42".into(),
            size_bytes: 4_096,
            sha256_hex,
        }
    );
    assert_eq!(artifact_record.terminal_id, "term-art");
    assert_eq!(artifact_record.target_worker_id, "w1");
    assert_eq!(artifact_record.start_token, start_art.start_token);
    assert_eq!(artifact_record.attempt_id, start_art.attempt_id);
    assert_eq!(artifact_record.attempt_no, start_art.attempt_no);
    // The same rules apply to a duplicate artifact result.
    assert!(matches!(
        state.on_job_result(&art_result),
        Err(RoutingError::AlreadyTerminal { .. })
    ));
    assert_eq!(
        state.attempt("artifact").unwrap().result,
        Some(artifact_record)
    );

    // Failed, cancelled and unknown attempts never retain a result.
    let (_d_fail, start_fail) = run_queued_job(&mut state, "w1", "failed", 3_000);
    state
        .on_job_failed(&failed_from(&start_fail, "w1", "E"))
        .unwrap();
    let failed = state.attempt("failed").unwrap();
    assert!(matches!(
        failed.terminal,
        Some(TerminalOutcome::Failed { .. })
    ));
    assert_eq!(failed.result, None);

    let (dispatch_cancel, start_cancel) = run_queued_job(&mut state, "w1", "cancelled", 4_000);
    assert!(state
        .request_cancel("w1", "cancelled", &dispatch_cancel.attempt_id, 5, "stop")
        .is_ok());
    let cancel = cancel_from(&dispatch_cancel, "stop");
    state
        .on_job_cancelled(&cancelled_from(
            &cancel,
            "w1",
            start_cancel.start_token,
            true,
        ))
        .unwrap();
    let cancelled = state.attempt("cancelled").unwrap();
    assert_eq!(cancelled.terminal, Some(TerminalOutcome::Cancelled));
    assert_eq!(cancelled.result, None);

    let (_d_disconnect, _start_disconnect) =
        run_queued_job(&mut state, "w1", "disconnected", 5_000);
    let report = state.on_worker_disconnect("w1").unwrap();
    assert!(matches!(report.action, DisconnectAction::Unknown { .. }));
    let disconnected = state.attempt("disconnected").unwrap();
    assert!(matches!(
        disconnected.terminal,
        Some(TerminalOutcome::Unknown { .. })
    ));
    assert_eq!(disconnected.result, None);
}

fn snapshot_error(snapshot: BrainStateSnapshot) -> String {
    match BrainState::from_snapshot(snapshot) {
        Ok(_) => panic!("snapshot must be rejected"),
        Err(error) => error,
    }
}

fn snapshot_with_completed_inline_result() -> BrainStateSnapshot {
    let mut state = BrainState::new(4);
    state.enqueue(spec("done", "w1")).unwrap();
    let (_dispatch, start) = run_queued_job(&mut state, "w1", "done", 1_000);
    state
        .on_job_result(&result_from(&start, "w1", "term-done", "{\"ok\":true}"))
        .unwrap();
    state.export_snapshot()
}

#[test]
fn snapshot_roundtrip_preserves_results_and_accepts_legacy_snapshots() {
    let mut state = BrainState::new(9);
    state.enqueue(spec("inline", "w1")).unwrap();
    let (_d1, start1) = run_queued_job(&mut state, "w1", "inline", 1_000);
    state
        .on_job_result(&result_from(&start1, "w1", "term-inline", "{\"ok\":true}"))
        .unwrap();
    state.enqueue(spec("art", "w1")).unwrap();
    let (_d2, start2) = run_queued_job(&mut state, "w1", "art", 2_000);
    let mut art = result_from(&start2, "w1", "term-art", "{}");
    art.payload = Some(pb::job_result::Payload::Artifact(pb::ArtifactRef {
        artifact_id: "artifact-9".into(),
        size_bytes: 77,
        sha256_hex: "ab".repeat(32),
    }));
    state.on_job_result(&art).unwrap();
    state.enqueue(spec("queued", "w1")).unwrap();

    let before = state.export_snapshot();
    assert_eq!(before.format_version, BRAIN_STATE_SNAPSHOT_VERSION);
    assert_eq!(before.format_version, 2);
    assert!(serde_json::to_value(&before).unwrap()["attempts"]["queued"]
        .get("result")
        .is_none());
    let encoded = serde_json::to_string(&before).unwrap();
    let decoded: BrainStateSnapshot = serde_json::from_str(&encoded).unwrap();
    let restored = BrainState::from_snapshot(decoded).unwrap();
    assert_eq!(
        restored.attempt("inline").unwrap().result,
        state.attempt("inline").unwrap().result
    );
    assert_eq!(
        restored.attempt("art").unwrap().result,
        state.attempt("art").unwrap().result
    );
    assert_eq!(restored.attempt("queued").unwrap().result, None);
    let restored_inline = restored.attempt("inline").unwrap().result.clone().unwrap();
    assert_eq!(
        restored_inline.payload,
        JobResultPayload::InlineJson {
            inline_json: "{\"ok\":true}".into()
        }
    );
    let restored_art = restored.attempt("art").unwrap().result.clone().unwrap();
    assert_eq!(
        restored_art.payload,
        JobResultPayload::Artifact {
            artifact_id: "artifact-9".into(),
            size_bytes: 77,
            sha256_hex: "ab".repeat(32),
        }
    );
    // A restored state re-exports the identical snapshot, so a durable
    // commit after restore cannot lose the retained results.
    let after = restored.export_snapshot();
    assert_eq!(
        serde_json::to_value(&after).unwrap(),
        serde_json::to_value(&before).unwrap()
    );

    // A real legacy snapshot has format_version 1 and no `result` keys at all.
    let mut legacy_value = serde_json::to_value(&before).unwrap();
    legacy_value["format_version"] = serde_json::json!(LEGACY_BRAIN_STATE_SNAPSHOT_VERSION);
    for (job_id, attempt) in legacy_value["attempts"].as_object_mut().unwrap().iter_mut() {
        let removed = attempt.as_object_mut().unwrap().remove("result");
        if job_id == "inline" || job_id == "art" {
            assert!(
                removed.is_some(),
                "completed attempt must serialize its result"
            );
        } else {
            assert!(
                removed.is_none(),
                "no-result attempt omits the optional field"
            );
        }
    }
    let legacy: BrainStateSnapshot = serde_json::from_value(legacy_value.clone()).unwrap();
    let legacy_state = BrainState::from_snapshot(legacy).unwrap();
    for job in ["inline", "art"] {
        let attempt = legacy_state.attempt(job).unwrap();
        assert_eq!(attempt.state, AttemptState::Terminal);
        assert_eq!(attempt.result, None);
        assert!(matches!(
            attempt.terminal,
            Some(TerminalOutcome::Completed { .. })
        ));
    }
    // A version-1 snapshot is never allowed to smuggle in retained results.
    let mut forged_legacy = serde_json::to_value(&before).unwrap();
    forged_legacy["format_version"] = serde_json::json!(1);
    let error = snapshot_error(serde_json::from_value(forged_legacy).unwrap());
    assert!(error.contains("format 1 must not carry"), "{error}");
    // A version-2 completed attempt without a result is still valid (a legacy
    // outcome survives one durable commit before any new completion).
    let mut upgraded_value = serde_json::to_value(&before).unwrap();
    upgraded_value["attempts"]["inline"]
        .as_object_mut()
        .unwrap()
        .remove("result");
    let upgraded: BrainStateSnapshot = serde_json::from_value(upgraded_value).unwrap();
    let upgraded_state = BrainState::from_snapshot(upgraded).unwrap();
    assert_eq!(upgraded_state.attempt("inline").unwrap().result, None);
    assert!(upgraded_state.attempt("art").unwrap().result.is_some());
}

fn retained_record_mut(snapshot: &mut BrainStateSnapshot) -> &mut JobResultRecord {
    snapshot
        .attempts
        .get_mut("done")
        .unwrap()
        .result
        .as_mut()
        .unwrap()
}

#[test]
fn snapshot_restore_rejects_forged_or_inconsistent_retained_results() {
    // The untouched snapshot is valid.
    assert!(BrainState::from_snapshot(snapshot_with_completed_inline_result()).is_ok());

    let base = || snapshot_with_completed_inline_result();

    let mut s = base();
    retained_record_mut(&mut s).job_id = "other".into();
    assert!(snapshot_error(s).contains("job_id"));

    let mut s = base();
    retained_record_mut(&mut s).attempt_id = "done#e4#a2".into();
    assert!(snapshot_error(s).contains("attempt_id"));

    let mut s = base();
    retained_record_mut(&mut s).attempt_no = 2;
    assert!(snapshot_error(s).contains("attempt_no"));

    let mut s = base();
    retained_record_mut(&mut s).fence_epoch += 1;
    assert!(snapshot_error(s).contains("fence_epoch"));

    let mut s = base();
    retained_record_mut(&mut s).target_worker_id = "w2".into();
    assert!(snapshot_error(s).contains("target_worker_id"));

    let mut s = base();
    retained_record_mut(&mut s).start_token += 1;
    assert!(snapshot_error(s).contains("start_token"));

    let mut s = base();
    retained_record_mut(&mut s).terminal_id = "term-forged".into();
    assert!(snapshot_error(s).contains("terminal_id"));

    let mut s = base();
    s.attempts.get_mut("done").unwrap().terminal = Some(TerminalOutcome::Completed {
        terminal_id: "term-forged".into(),
    });
    assert!(snapshot_error(s).contains("terminal_id"));

    // A result cannot be attached to a Failed/Cancelled/Unknown or non-terminal try.
    let mut s = base();
    s.attempts.get_mut("done").unwrap().terminal = Some(TerminalOutcome::Failed {
        code: "E".into(),
        message: "failed".into(),
        retryable: false,
    });
    assert!(snapshot_error(s).contains("Completed terminal outcome"));

    let mut s = base();
    {
        // Keep the lifecycle structurally consistent (Running is the Worker's
        // in-flight job) so only the retained-result invariant can reject it.
        let attempt = s.attempts.get_mut("done").unwrap();
        attempt.state = AttemptState::Running;
        attempt.terminal = None;
        s.workers.get_mut("w1").unwrap().in_flight = Some("done".into());
    }
    let error = snapshot_error(s);
    assert!(error.contains("not Terminal"), "{error}");

    // Payload bounds from on_job_result still apply on restore.
    let mut s = base();
    retained_record_mut(&mut s).payload = JobResultPayload::InlineJson {
        inline_json: String::new(),
    };
    assert!(snapshot_error(s).contains("must not be empty"));

    let mut s = base();
    retained_record_mut(&mut s).payload = JobResultPayload::InlineJson {
        inline_json: "123456".into(),
    };
    s.max_inline_result_bytes = 5;
    assert!(snapshot_error(s).contains("exceeds the limit"));

    let mut s = base();
    retained_record_mut(&mut s).payload = JobResultPayload::Artifact {
        artifact_id: "artifact-1".into(),
        size_bytes: 10,
        sha256_hex: "zz".into(),
    };
    assert!(snapshot_error(s).contains("sha256_hex"));

    let mut s = base();
    retained_record_mut(&mut s).payload = JobResultPayload::Artifact {
        artifact_id: "   ".into(),
        size_bytes: 10,
        sha256_hex: "ab".repeat(32),
    };
    assert!(snapshot_error(s).contains("artifact_id must be non-empty"));

    // A matching, well-formed artifact reference is accepted after restore.
    let mut s = base();
    retained_record_mut(&mut s).payload = JobResultPayload::Artifact {
        artifact_id: "artifact-1".into(),
        size_bytes: 10,
        sha256_hex: "ab".repeat(32),
    };
    let restored = BrainState::from_snapshot(s).unwrap();
    assert_eq!(
        restored
            .attempt("done")
            .unwrap()
            .result
            .as_ref()
            .unwrap()
            .payload,
        JobResultPayload::Artifact {
            artifact_id: "artifact-1".into(),
            size_bytes: 10,
            sha256_hex: "ab".repeat(32),
        }
    );

    // Dropping the optional result from a valid Completed attempt stays legal.
    let mut s = base();
    let removed = s.attempts.get_mut("done").unwrap().result.take();
    assert!(removed.is_some());
    let restored = BrainState::from_snapshot(s).unwrap();
    assert_eq!(restored.attempt("done").unwrap().result, None);
}
