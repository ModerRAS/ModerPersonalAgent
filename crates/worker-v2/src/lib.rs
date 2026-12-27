//! # Personal Agent Worker V2 protocol core
//!
//! This crate is the first independently testable slice of the **V2** Worker
//! protocol. It is a fresh crate and does not modify or reuse the legacy V1
//! worker implementation. It contains:
//!
//! * [`pb`] — generated wire types for `proto/worker_v2.proto` (messages and
//!   gRPC stubs); the [`grpc`] module wires them to a real tonic runtime.
//! * [`grpc::BrainGrpcServer::open`] — optional durable SQLite-backed Brain
//!   state (WAL, snapshot per committed transition, hashed credentials and
//!   pairing verifiers, finalized artifacts) with conservative restart
//!   recovery; the default in-memory constructors and behavior are unchanged.
//! * [`routing`] — Brain-side, database-free routing and the two-phase start
//!   commit state machine.
//! * [`worker_session`] — Worker-side session state machine with an injectable
//!   [`worker_session::ProcessSupervisor`] and an in-memory fake.
//! * [`heartbeat`] — heartbeat configuration negotiation and offline thresholds
//!   that only tighten after `HeartbeatConfigAck`.
//! * [`artifact_upload`] — in-memory ordered, bounded, SHA-256-verified chunked
//!   artifact upload receiver.
//! * [`process_supervisor`] — [`process_supervisor::OsProcessSupervisor`], a real
//!   OS process supervisor implementing [`worker_session::ProcessSupervisor`]:
//!   one Windows Job Object per job attempt (suspended create → assign → resume,
//!   `KILL_ON_JOB_CLOSE`, no breakaway); on Linux a cgroup v2 subtree per attempt
//!   when a delegated root is usable (`PA_WORKER_CGROUP_ROOT` or an auto-detected
//!   writable `cgroup2` mount; child self-migrates in `pre_exec`, `cgroup.kill`,
//!   `cgroup.events populated 0` confirmation, stale-scope startup cleanup);
//!   otherwise the explicitly reported Unix process-group fallback
//!   (`process_group(0)`, `kill(-pgid, SIGKILL)`, `kill(-pgid, 0)` confirmation),
//!   which is **not** cgroup isolation. [`process_supervisor::IsolationMode`] and
//!   [`process_supervisor::OsProcessSupervisor::isolation_mode`] report the real
//!   mechanism: `windows-job-object`, `linux-cgroup-v2` or
//!   `unix-process-group-fallback`.
//! * [`grpc`] — a real tonic gRPC runtime: [`grpc::BrainGrpcServer`] serves the
//!   `WorkerV2` service (bidi `Attach` stream, plus the three unary RPCs) on top of
//!   a shared `BrainState` and `ArtifactUploadStore`; [`grpc::WorkerGrpcRunner`]
//!   connects with the generated client stub and drives a `WorkerSession` plus a
//!   real `OsProcessSupervisor`. Optional server TLS/mTLS and client CA/hostname
//!   verification are configured explicitly; plaintext remains the loopback
//!   default, and certificate PEMs are not loaded/rotated from files by this crate.
//!   Worker reconnection is opt-in: [`grpc::WorkerGrpcRunner::run_reconnecting`]
//!   (enabled with [`grpc::WorkerGrpcRunnerConfig::with_reconnect`] and a
//!   [`grpc::WorkerReconnectPolicy`]) retries retryable connect and
//!   attached-cycle failures on the same `brain_url` with deterministic capped
//!   exponential backoff (no jitter). After the first pairing it reconnects only
//!   with the retained credential and never replays the consumed single-use
//!   pairing code; local shutdown cancels a pending connect, a backoff sleep or an
//!   attached cycle promptly (the attached cycle still runs its normal cleanup and
//!   drain), and permanent rejections such as `UNAUTHENTICATED` stop with an error
//!   instead of being retried. The existing `connect` + `run` single-connection
//!   API and its default behavior are unchanged.
//!
//! ## Linux cgroup v2 isolation (honest scope)
//!
//! Linux supervisors attempt real cgroup v2 per-attempt isolation only when a
//! pre-created delegated root is usable: `PA_WORKER_CGROUP_ROOT` or the unified
//! `cgroup2` mount from `/proc/self/mountinfo` must be an absolute, writable
//! cgroup v2 directory on Linux 5.14+ (`cgroup.kill`) whose delegation permissions
//! let this process migrate children into it. The child writes its own pid to
//! its scope's `cgroup.procs` in `pre_exec` using only async-signal-safe raw
//! syscalls, so descendants inherit the scope even across `setsid`/double-fork.
//! Cancellation and natural exit with lingering descendants use `cgroup.kill`
//! and are confirmed only after the root is reaped and `cgroup.events` reports
//! `populated 0` with an empty `cgroup.procs`; empty scope directories are
//! removed with bounded retry, and startup removes stale scopes owned by dead
//! supervisor pids under a dedicated root. If the root is missing, not cgroup v2,
//! not writable or lacks `cgroup.kill`, [`process_supervisor::OsProcessSupervisor`]
//! reports [`process_supervisor::IsolationMode::ProcessGroupFallback`] (one-time
//! stderr warning on automatic fallback) and the fallback is **not** cgroup
//! isolation: a `setsid`/double-fork descendant can escape its process group.
//! The supervisor does not mount cgroup2, configure controllers/resource limits,
//! create a dedicated low-privilege account or claim full credential separation;
//! stale-scope recovery is best effort only. Local verification was Windows-only;
//! real Linux cgroup behavior is exercised by the Linux CI job.
//!
//! ## Explicitly out of scope for this round
//!
//! Dedicated low-privilege job accounts/tokens, cgroup controller/resource
//! limits, worker-side artifact upload, certificate rotation/revocation and TLS
//! material persistence, pairing-code expiry/revocation or rate limiting,
//! reconnect jitter, DNS refresh/address discovery, multi-Brain failover/HA, and
//! job timeout/deadline enforcement are **not implemented**.
//! Durable SQLite state is opt-in through [`grpc::BrainGrpcServer::open`]; the
//! default in-memory runtime keeps its routing/registration/artifact state in
//! memory only (lost on restart). The gRPC runtime accepts plaintext `http://` or
//! explicitly configured TLS/`https://` endpoints. The protocol state machines
//! themselves remain deterministic, in-memory and clock-injected. Unsafe code is
//! confined to the tightly scoped OS FFI in [`process_supervisor`] and one `Send`
//! marker in [`grpc`] for the Win32 handle owner (each carries a `SAFETY:` comment).

#![deny(unsafe_op_in_unsafe_fn)]

/// Generated protobuf / tonic types for `personal_agent.worker.v2`.
///
/// The [`grpc`] module implements both the server and the client side of this
/// contract.
#[allow(clippy::all, clippy::pedantic)]
pub mod pb {
    tonic::include_proto!("personal_agent.worker.v2");
}

pub mod artifact_upload;
pub mod grpc;
pub mod heartbeat;
pub mod job_result_resolution;
pub(crate) mod persistence;
pub mod process_supervisor;
pub mod routing;
pub mod worker_session;

#[cfg(test)]
mod proto_tests {
    use super::pb;
    use prost::Message;

    #[test]
    fn job_result_payloads_roundtrip_through_protobuf() {
        let artifact = pb::JobResult {
            job_id: "job-1".into(),
            attempt_id: "job-1#e7#a1".into(),
            attempt_no: 1,
            fence_epoch: 7,
            worker_id: "w1".into(),
            start_token: 42,
            terminal_id: "term-1".into(),
            payload: Some(pb::job_result::Payload::Artifact(pb::ArtifactRef {
                artifact_id: "art-1".into(),
                size_bytes: 123,
                sha256_hex: "ab".repeat(32),
            })),
        };
        let bytes = artifact.encode_to_vec();
        assert_eq!(pb::JobResult::decode(bytes.as_slice()).unwrap(), artifact);

        let inline = pb::JobResult {
            payload: Some(pb::job_result::Payload::InlineJson("{\"ok\":true}".into())),
            ..artifact.clone()
        };
        let bytes = inline.encode_to_vec();
        assert_eq!(pb::JobResult::decode(bytes.as_slice()).unwrap(), inline);

        // The oneof may legitimately be absent on the wire; the state machines
        // reject such a result explicitly (MissingResultPayload / InvalidResult).
        let empty = pb::JobResult {
            payload: None,
            ..artifact
        };
        let bytes = empty.encode_to_vec();
        assert_eq!(pb::JobResult::decode(bytes.as_slice()).unwrap(), empty);
    }

    #[test]
    fn envelopes_and_registration_auth_roundtrip_through_protobuf() {
        let hello = pb::Hello {
            protocol_version: 2,
            auth: Some(pb::hello::Auth::PairingCode("pair-once".into())),
            worker_id: String::new(),
            instance_id: "instance-1".into(),
            name: "laptop".into(),
            platform: "windows".into(),
            version: "0.1.0".into(),
            capabilities: vec!["echo".into(), "shell".into()],
        };
        let decoded = pb::Hello::decode(hello.encode_to_vec().as_slice()).unwrap();
        assert_eq!(decoded, hello);
        assert!(matches!(
            decoded.auth,
            Some(pb::hello::Auth::PairingCode(_))
        ));

        let credential_hello = pb::Hello {
            auth: Some(pb::hello::Auth::Credential("secret".into())),
            ..hello
        };
        let decoded = pb::Hello::decode(credential_hello.encode_to_vec().as_slice()).unwrap();
        assert_eq!(decoded, credential_hello);
        assert!(matches!(decoded.auth, Some(pb::hello::Auth::Credential(_))));

        let start = pb::JobStart {
            job_id: "job-1".into(),
            attempt_id: "job-1#e7#a1".into(),
            attempt_no: 1,
            fence_epoch: 7,
            target_worker_id: "w1".into(),
            start_token: 42,
        };
        let brain = pb::BrainMessage {
            body: Some(pb::brain_message::Body::JobStart(start.clone())),
        };
        let decoded = pb::BrainMessage::decode(brain.encode_to_vec().as_slice()).unwrap();
        assert_eq!(decoded, brain);
        assert_eq!(decoded.body, Some(pb::brain_message::Body::JobStart(start)));

        let worker = pb::WorkerMessage {
            body: Some(pb::worker_message::Body::ArtifactUploadChunk(
                pb::ArtifactUploadChunk {
                    upload_id: "u1".into(),
                    offset: 3,
                    data: vec![1, 2, 3],
                },
            )),
        };
        let decoded = pb::WorkerMessage::decode(worker.encode_to_vec().as_slice()).unwrap();
        assert_eq!(decoded, worker);

        let ack = pb::RegisterAck {
            worker_id: "w1".into(),
            credential: Some("one-time".into()),
            heartbeat_interval_ms: 15_000,
            offline_timeout_ms: 45_000,
            config_version: 1,
            fence_epoch: 7,
            brain_version: "0.1.0".into(),
            protocol_version: 2,
        };
        assert!(!ack.encode_to_vec().is_empty());
        let decoded = pb::RegisterAck::decode(ack.encode_to_vec().as_slice()).unwrap();
        assert_eq!(decoded, ack);
        assert_eq!(decoded.credential.as_deref(), Some("one-time"));

        let ack_no_credential = pb::RegisterAck {
            credential: None,
            ..ack
        };
        let decoded =
            pb::RegisterAck::decode(ack_no_credential.encode_to_vec().as_slice()).unwrap();
        assert_eq!(decoded, ack_no_credential);
        assert_eq!(decoded.credential, None);
    }
}
