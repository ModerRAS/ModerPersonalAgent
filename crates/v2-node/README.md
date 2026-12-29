# personal-agent-v2-node (experimental)

Standalone, runnable **V2 node executables** built on the real
`personal-agent-worker-v2` gRPC Brain/Worker runtime:

| Binary | Role |
| --- | --- |
| `personal-agent-v2-brain` | Listens on a TCP address and serves the V2 Worker gRPC service (`Attach` stream + unary RPCs). Optional durable SQLite state. |
| `personal-agent-v2-worker` | Connects to a Brain, registers (pairing or pre-provisioned credential), executes real OS commands dispatched as jobs, and reconnects with bounded exponential backoff. |

> **Status: experimental.** This is not the default V1 runtime and is not a
> production-hardened deployment. It is a thin process wrapper over the
> worker-v2 slice; see [Limitations](#limitations--non-goals) before relying on
> it for anything sensitive.

## Build and help

```powershell
cargo build --offline -p personal-agent-v2-node --bins
.	argetdebugpersonal-agent-v2-brain.exe --help
.	argetdebugpersonal-agent-v2-worker.exe --help
```

Both binaries accept only `--help` / `-h` (exit 0). Every setting comes from
environment variables; secrets are never accepted as command-line arguments.
Unknown arguments are rejected without echoing them. Configuration errors name
the variable and constraint but never echo its value.

## Brain binary

```powershell
# Minimal loopback, in-memory, single-use pairing:
$env:PA_V2_BRAIN_PAIRING_CODE = "<one-time-pairing-code>"
.	argetdebugpersonal-agent-v2-brain.exe

# Durable SQLite state on a fixed loopback port:
$env:PA_V2_BRAIN_BIND       = "127.0.0.1:50071"
$env:PA_V2_BRAIN_DB         = "C:\ProgramData\PersonalAgentV2\brain.sqlite3"
$env:PA_V2_BRAIN_PAIRING_CODE   = "<one-time-pairing-code>"
$env:PA_V2_BRAIN_PAIRING_WORKER = "worker-1"
.	argetdebugpersonal-agent-v2-brain.exe
```

| Variable | Required | Meaning |
| --- | --- | --- |
| `PA_V2_BRAIN_BIND` | no | Socket address to bind. Default `127.0.0.1:50071`. `127.0.0.1:0` asks the OS for a free port; the ready line prints the actual address. |
| `PA_V2_BRAIN_DB` | no | SQLite state path. **Set:** durable runtime (`BrainGrpcServer::open` / `open_durable`) reopened on restart. **Unset:** in-memory state only; everything is lost on exit. |
| `PA_V2_BRAIN_PAIRING_CODE` | no | Single-use pairing code. The Worker exchanges it once for a credential. |
| `PA_V2_BRAIN_PAIRING_WORKER` | with code | Worker id the code is bound to. Default when a code is set: `worker-1`. Rejected without a pairing code. |
| `PA_V2_BRAIN_WORKER_ID` | with credential | Pre-provisioned worker id. |
| `PA_V2_BRAIN_WORKER_CREDENTIAL` | with id | Pre-provisioned long-lived credential for that id. The id and credential must be set together. |
| `PA_V2_BRAIN_TLS_CERT_FILE` | TLS | Server certificate chain PEM, leaf first. |
| `PA_V2_BRAIN_TLS_KEY_FILE` | TLS | Matching server private key PEM. Must be set with the cert file. |
| `PA_V2_BRAIN_TLS_CLIENT_CA_FILE` | no | Client CA PEM. When set (requires cert + key), the Brain requires mutual TLS. |

Pairing and pre-provisioned credential may both be configured at once.

**Durable mode.** With `PA_V2_BRAIN_DB` the worker-v2 durable store keeps
routing state, credentials (only domain-separated SHA-256 verifiers, never
plaintext credentials), consumed pairing state, the fence epoch and artifacts
in SQLite (WAL, `synchronous = FULL`). Reopening the same file restores queued
work and consumes no pairing code twice. Pairing codes from configuration are
live only while their persisted verifier is unconsumed. A pairing exchange
also replaces any older credential for that worker id, so re-pairing rotates
the credential.

**In-memory mode.** Without `PA_V2_BRAIN_DB` `BrainGrpcServer::new` is used:
state, credentials and pairing consumption exist only for the lifetime of the
process. Restarting an in-memory Brain with the same pairing code issues a new
credential and consumes the code again.

### Brain stdout events

One line per event, flushed as written:

```text
personal-agent-v2-brain: ready addr=127.0.0.1:50071 mode=durable tls=none pairing=true provisioned_credential=false
personal-agent-v2-brain: event=worker_online worker_id="worker-1"
personal-agent-v2-brain: event=worker_offline worker_id="worker-1"
personal-agent-v2-brain: stopped addr=127.0.0.1:50071
```

* `mode` is `durable` or `memory`; `tls` is `none`, `tls` or `mtls`.
* `pairing` / `provisioned_credential` are booleans only; no values are shown.
* Online/offline events are derived by polling the Brain handle every 100 ms.
  They report the Brain's live gRPC sessions, not job outcomes. Worker ids are
  printed Debug-quoted so control characters cannot break the line format.
* The ready line is written once the listener is bound, immediately before
  serving starts.

## Worker binary

```powershell
# Pairing (one-shot): the Brain must be reachable when this first connects,
# or the Worker keeps retrying with the unconsumed code.
$env:PA_V2_WORKER_BRAIN_URL   = "http://127.0.0.1:50071"
$env:PA_V2_WORKER_PAIRING_CODE = "<one-time-pairing-code>"
$env:PA_V2_WORKER_ID          = "worker-1"   # optional with pairing; requested id
$env:PA_V2_WORKER_INSTANCE_ID = "host-1"     # optional
.	argetdebugpersonal-agent-v2-worker.exe

# Pre-provisioned credential (use this across Worker process restarts):
$env:PA_V2_WORKER_BRAIN_URL = "http://127.0.0.1:50071"
$env:PA_V2_WORKER_ID        = "worker-1"
$env:PA_V2_WORKER_CREDENTIAL = "<long-lived-credential>"
.	argetdebugpersonal-agent-v2-worker.exe
```

| Variable | Required | Meaning |
| --- | --- | --- |
| `PA_V2_WORKER_BRAIN_URL` | yes | Brain URL starting with `http://` or `https://`. Never printed or echoed in errors. |
| `PA_V2_WORKER_INSTANCE_ID` | no | Instance id reported at registration. Default `<hostname>-pid<pid>` (from `COMPUTERNAME` or `HOSTNAME`, sanitized; `worker-pid<pid>` if unavailable). 1–128 characters, no whitespace/control characters. |
| `PA_V2_WORKER_PAIRING_CODE` | auth mode 1 | Single-use pairing code. Mutually exclusive with `PA_V2_WORKER_CREDENTIAL`. |
| `PA_V2_WORKER_ID` | see auth | With pairing: optional requested worker id (must match a Brain-assigned pairing id). With credential: required expected worker id. |
| `PA_V2_WORKER_CREDENTIAL` | auth mode 2 | Pre-provisioned credential; requires `PA_V2_WORKER_ID` and is mutually exclusive with `PA_V2_WORKER_PAIRING_CODE` and `PA_V2_WORKER_CREDENTIAL_FILE`. |
| `PA_V2_WORKER_CREDENTIAL_FILE` | auth mode 2/3 | Path to the Worker credential file. With a pairing code, the issued worker id and credential are persisted after a successful handshake (mode 0600 on Unix, atomic replace) and reused on restart; without a pairing code, the file must already exist and supplies both id and credential. If `PA_V2_WORKER_ID` is also set it must match the stored id. Mutually exclusive with `PA_V2_WORKER_CREDENTIAL`; the file is never printed. |
| `PA_V2_WORKER_RECONNECT_INITIAL_MS` | no | Initial backoff, integer `10..=600000`. Default `250`. |
| `PA_V2_WORKER_RECONNECT_MAX_MS` | no | Backoff cap, integer `10..=3600000`, must be `>=` initial. Default `10000`. |
| `PA_V2_WORKER_RECONNECT_MAX_ATTEMPTS` | no | Cap on consecutive failed connects / retryable attached cycles, integer `1..=1000000`. **Unset means unlimited retries until shutdown.** |
| `PA_V2_WORKER_TLS_CA_FILE` | https | CA PEM used to verify the Brain certificate. Required for `https://`; forbidden with `http://`. |
| `PA_V2_WORKER_TLS_DOMAIN` | no | Hostname (or IP literal) verified against the Brain certificate instead of the URL host. Requires the CA file. |
| `PA_V2_WORKER_TLS_CLIENT_CERT_FILE` | no | Client certificate chain PEM for mutual TLS. Requires the CA file; must be paired with the key file. |
| `PA_V2_WORKER_TLS_CLIENT_KEY_FILE` | no | Matching client private key PEM. Must be paired with the cert file. |

Exactly one authentication mode is required; setting neither, or a worker id
alone, is a configuration error. Secrets are not trimmed (an accidental trailing
space is not silently "fixed"); they must be non-empty when set.

The reconnect policy is always attached. Backoff starts at the initial delay,
doubles (multiplier 2.0) up to the cap, and resets after a stable connection;
`--help` is the canonical summary. With `PA_V2_WORKER_RECONNECT_MAX_ATTEMPTS`
set, exhausting consecutive attempts ends the process with a non-zero exit.

### Worker stdout events

```text
personal-agent-v2-worker: starting brain_scheme=http instance_id=host-1 auth=pairing requested_worker_id=worker-1 tls=false reconnect_initial_ms=250 reconnect_max_ms=10000 reconnect_max_attempts=unlimited
personal-agent-v2-worker: stopped worker_id=Some("worker-1") cycles=1 reconnects=0 credential_issued=true credential_reused=false jobs_started=2 jobs_completed=2 jobs_failed=0 cleanup_unconfirmed=false
```

`starting` is printed before the first connection attempt; it does not mean
registration succeeded. The Brain's `worker_online` event confirms that. The
`stopped` summary is printed after a clean shutdown. Errors go to stderr
prefixed with the binary name and contain only sanitized error kinds, gRPC
status codes, brain rejection codes and counters — never the Brain URL,
pairing code, credential, certificate bytes or raw server messages.

### Reconnect and credential lifetime

* **Within one Worker process:** the first pairing exchange yields a
  credential that `WorkerGrpcRunner::run_reconnecting` retains in memory.
  `run_reconnecting` only replays that credential, never the pairing code. If
  the Brain restarts (same address and durable database) the Worker reconnects
  automatically and keeps executing jobs. If the Brain is down at Worker
  startup, the unconsumed pairing code is retried with backoff.
* **Across Worker process restarts:** the Worker binary does **not** write its
  credential to disk. A pairing code is single-use, so restarting the Worker
  with the same pairing code after a successful pairing will be rejected.
  Durable deployments must configure a pre-provisioned id + credential on both
  sides (or pair a fresh single-use code for a new credential rotation). Do not
  wrap this binary in a service manager that restarts it with a consumed
  pairing code and expect recovery.
* A rejected credential/registration is a permanent error: the Worker exits
  non-zero promptly instead of spinning.
* The durable Brain stores only the credential verifier; the plaintext
  credential remains operator-supplied for the Worker.

## TLS / mutual TLS

TLS is optional and file-based. The PEM files are read once into the in-memory
worker-v2 gRPC configuration when the process starts:

* Brain: set `PA_V2_BRAIN_TLS_CERT_FILE` + `PA_V2_BRAIN_TLS_KEY_FILE` for
  server TLS; add `PA_V2_BRAIN_TLS_CLIENT_CA_FILE` for mutual TLS.
* Worker: use an `https://` Brain URL plus `PA_V2_WORKER_TLS_CA_FILE`; add
  `PA_V2_WORKER_TLS_DOMAIN` if the verified name differs from the URL host;
  add `PA_V2_WORKER_TLS_CLIENT_CERT_FILE` + `PA_V2_WORKER_TLS_CLIENT_KEY_FILE`
  to present a client identity to an mTLS Brain.
* Misconfiguration (half a cert/key pair, TLS CA with `http://`, `https://`
  without a CA, client identity without a CA) is rejected before connecting.
  Unreadable files are reported by variable name and OS error kind only.

This crate does not generate, rotate or hot-reload certificates. Its automated
tests cover configuration validation and missing-file errors, and
`tests/node_tls.rs` generates a throw-away PKI in a temporary directory to drive
the real Brain and Worker binaries through TLS and mutual-TLS handshakes. That
suite also checks rejection of missing/untrusted client certificates, a wrong
domain or untrusted server CA, and that error output contains no secret or PEM
material. The generated test keys are not production credentials.

## Enqueueing jobs (no admin API)

The standalone Brain binary exposes **only** the Worker gRPC service. There is
no HTTP admin/enqueue API, no CLI to submit jobs, no test-only backdoor and no
remote shell endpoint. A job enters the system only through a Brain embedding
that holds a `BrainGrpcHandle` from `BrainGrpcServer::handle()`:

```rust,ignore
   let config = BrainGrpcConfig::new().with_pairing_code("<one-time-code>", "worker-1");
   let server = BrainGrpcServer::new(BrainState::new(1), config)?;
   let handle = server.handle();
   let listener = tokio::net::TcpListener::bind("127.0.0.1:50071").await?;
   let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
   tokio::spawn(server.serve_listener(listener, async move { let _ = shutdown_rx.await; }));

   let attempt = handle
       .enqueue_job(JobSpec::new(
           "job-1", "worker-1", "echo",
           r#"{"argv":["cmd.exe","/D","/C","echo hello"]}"#,
           10_000,
       ))
       .await?;
   let terminal = handle.wait_for_terminal("job-1", Duration::from_secs(20)).await?;
```

The Worker executes `echo`-style jobs as real OS processes through the
worker-v2 `OsProcessSupervisor`: `arguments_json` is
`{"argv":[...],"cwd":"...","env":{...},"clear_env":false}` (see
`crates/worker-v2/src/process_supervisor/mod.rs`). On Windows this is
typically `cmd.exe /D /C ...`; on Unix `/bin/sh -c ...`. Running a real
marker-writing command is what `tests/node_cli.rs` uses to prove job
execution.

To run a durable Brain populated by an embedding, use `BrainGrpcConfig` /
`BrainGrpcServer::open_durable` directly as `tests/node_cli.rs` does; the
standalone Brain binary is for serving an already-configured node, not for
submitting jobs.

## Shutdown and exit codes

* **Brain:** Ctrl-C resolves the shutdown future passed to
  `BrainGrpcServer::serve_listener`, which closes connected sessions with the
  protocol shutdown path and drains. Clean shutdown prints the `stopped` line
  and exits **0**. Bind/startup/serve failures exit **1** with a sanitized
  error on stderr.
* **Worker:** Ctrl-C resolves the shutdown future passed to
  `WorkerGrpcRunner::run_reconnecting`, which requests graceful runner
  shutdown and prints the `stopped` summary. Clean shutdown exits **0**.
  Configuration errors, permanent registration/credential rejection, exhausted
  reconnect attempts and unconfirmed cleanup exit **1**.
* `--help` exits **0** without reading or validating the environment.

On Windows the automated process tests cannot deliver a console Ctrl-C event to
an isolated child, so they terminate child processes abruptly
(`Child::kill`) and verify that the surviving peer handles the loss. The
clean-shutdown path is covered by tests calling the same library entry points
with a one-shot shutdown future, exactly what the binaries pass around
`tokio::signal::ctrl_c()`.

## Tests

```powershell
cargo fmt -p personal-agent-v2-node -- --check
cargo test --offline -p personal-agent-v2-node --no-fail-fast -- --test-threads=1
cargo clippy --offline -p personal-agent-v2-node --all-targets -- -D warnings
```

`tests/node_cli.rs` covers:

1. `--help`, unknown arguments and invalid/missing environment: exit codes and
   no secret values in stdout/stderr.
2. **Real Worker binary + in-process durable Brain:** pairs, runs a real
   `cmd.exe`/`/bin/sh` job that writes a marker file, observes the terminal
   `Completed` outcome and marker contents, keeps running while the Brain
   restarts from the same SQLite file without the pairing code configured,
   reconnects with the retained credential and runs a second real job.
3. **Real Brain binary + real Worker binary:** durable SQLite, `ready` and
   `event=worker_online` stdout lines, abrupt Brain kill, Brain restart on the
   same database/address, automatic reconnect of the same Worker PID, abrupt
   Worker loss reported as `event=worker_offline`, and no pairing code on any
   stdout/stderr line.
4. Wrong pre-provisioned credential: Worker exits non-zero with a sanitized
   rejection, Brain stays up.
5. Library CLI entry points return `Ok` on requested shutdown (Brain and
   Worker).

`tests/node_tls.rs` adds four real-process TLS/mTLS tests (the full workspace
run to date is 20 passed for this crate):

1. Real Brain (server TLS) + real Worker pair over HTTPS, then the Worker keeps
   its in-memory credential and completes a real marker job after the Brain is
   restarted from the same durable database and PKI.
2. Real mTLS Brain rejects both a Worker with no client certificate and one
   signed by an untrusted client CA with bounded, secret-free failures;
   a correctly provisioned Worker then succeeds and completes a real job.
3. Wrong domain and untrusted server CA are rejected with bounded attempts;
   an IP-SAN `https://127.0.0.1` Worker using the right CA then succeeds.
4. Missing/malformed TLS configuration for both binaries fails non-zero without
   echoing pairing codes, key paths or private-key material.

Unit tests in `src/lib.rs` cover parsing/validation, default values, redacted
`Debug` output, secret-free error messages and TLS file error handling.

## Limitations & non-goals

* **Experimental, not production hardened.** This crate does not ship or
  publish Helm charts, installers, Windows services or release packages. Its
  test/lab entry points remain plain executables. Experimental deployment
  assets live outside the crate in `deploy/v2/` (see
  [V2 deployment assets](../../deploy/v2/README.md)). GitHub Actions run
  `52119849673` (2026-12-27) really built both images and passed the metadata,
  content, `--help` and read-only Brain ready/SIGINT smoke checks on Linux.
  Run `52126436502` then exercised two separate Compose projects: a durable
  named-volume Brain and a host-loopback Worker registered with pre-provisioned
  credentials, both exited cleanly on SIGINT, and after Brain was recreated
  without any provisioning keys the restarted Worker was still accepted from
  the persisted SQLite state. Jobs running inside the Worker container,
  container TLS/mTLS, systemd, GHCR publishing and production hardening were
  not exercised and do not turn this crate into a supported production deployment.
* **No admin API.** No HTTP endpoint, web UI, job submission API, metrics or
  health endpoint. Brain state is inspectable only through an embedding's
  `BrainGrpcHandle`; stdout events are the only standalone observability.
* **Limited worker-side credential lifecycle.** With
  `PA_V2_WORKER_CREDENTIAL_FILE`, a pairing-issued credential is persisted
  atomically (mode `0600` on Unix) and reused on restart; there is still no
  rotation, revocation or expiry policy, and no automatic cleanup of a stale
  credential file. Pairing is single-use; once a credential is issued, the
  original pairing code is consumed and is never replayed by the reconnect loop.
* **Security baseline with remaining limits.** The Brain now mints paired
  credentials from OS randomness (`getrandom`) instead of a deterministic
  derivation, and credential-bearing Debug output is redacted. Pairing codes are
  still pre-provisioned by the embedding (`BrainGrpcConfig::with_pairing_code`),
  single-use, and have no built-in expiry or rate limiting. Use high-entropy
  codes and TLS/mTLS for untrusted networks; plaintext is still the default,
  and bind carefully when overriding `PA_V2_BRAIN_BIND`.
* **Process supervision limits.** The Worker executes real OS commands through
  the worker-v2 process supervisor: Windows Job Objects, Linux cgroup v2 scopes
  when a delegated writable cgroup root is detected, otherwise an explicit
  process-group fallback with a warning. This is membership/kill confirmation,
  not a sandbox, resource-limit controller or container runtime; jobs run with
  the Worker's OS user privileges and can inherit its environment. See
  worker-v2 documentation for cleanup guarantees and gaps.
* **One Worker binary per process.** It runs the single runner loop and
  reconnects; there is no multi-worker daemon mode.
* **Windows process tests use abrupt termination** for child processes (see
  Shutdown); a real console Ctrl-C is not automated in this crate.
* **TLS tests use a throw-away generated PKI.** Live TLS/mTLS and rejection
  behavior are exercised against real binaries on Windows; the same Rust test
  targets are configured for Unix CI, but production certificate lifecycle,
  rotation, revocation and external-network exposure are not provided.
