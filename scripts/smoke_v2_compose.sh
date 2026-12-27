#!/usr/bin/env bash
# V2 Compose deployment smoke: two independent projects, host-loopback Worker
# registration, graceful SIGINT stops, and the durable named-volume credential
# restart proof. Linux Docker host only (the Windows delivery host has no
# Docker and rehearses this script with a fake docker CLI).
#
# Preconditions:
#   - `docker compose` v2 with a reachable daemon and python3 or python.
#   - personal-agent-v2-brain:ci and personal-agent-v2-worker:ci already exist
#     (built by the earlier CI steps; this script never rebuilds them).
#   - deploy/v2/brain.env, deploy/v2/worker.env, Compose project containers
#     and the fixed named volume personal-agent-v2-brain-data do not exist.
#     If any do, the script refuses before touching them, so a real local
#     deployment is never overwritten or removed.
#
# What real containers must show:
#   1. :ci images are retagged :local and used with --no-build by two separate
#      Compose projects (brain project != worker project).
#   2. Brain runs read-only with cap-drop ALL, the named volume at /data and
#      50071/tcp published only on 127.0.0.1:<selected free port>. Its ready
#      line is mode=durable tls=none pairing=false provisioned_credential=true.
#   3. The Worker project (network_mode host) starts with auth=credential and
#      the configured worker id. Brain logs event=worker_online for that id.
#      (The Worker binary prints only starting/stopped lines; it never prints
#      an online line, so the Brain event is the registration evidence.)
#   4. compose stop sends SIGINT (stop_signal: SIGINT); both exit 0 with
#      OOMKilled=false and empty State.Error; both print their stopped lines.
#   5. deploy/v2/brain.env is rewritten to comments only (no pairing code, no
#      pre-provisioned worker id/credential; empty values would be rejected by
#      the binary, so keys are omitted entirely). Brain is recreated with
#      --force-recreate on the SAME named volume. It must report mode=durable
#      pairing=false provisioned_credential=false and still log a NEW
#      event=worker_online after a fresh Worker process reads unchanged
#      worker.env. That is the durable credential persistence proof.
#   6. Both stop cleanly again; down --volumes --remove-orphans removes both
#      compose resources and the named volume.
#
# Secret handling: the CI-only credential is 32 random bytes (64 hex chars),
# generated in memory and written only to the gitignored env files (created
# with noclobber under umask 077, mode 600). It is never echoed, never passed
# on a command line and never included in diagnostics. `docker compose config`
# is only ever called with --quiet. The EXIT trap removes env files we created,
# removes containers/volume created by this script, and restores prior :local
# tags (or removes the ones we added). Output is limited to safe status, ready/
# stopped lines, worker_online events and filtered personal-agent-v2 log tails.
#
# Local rehearsal without Docker only proves control flow. Real container
# results require the CI run triggered after this script is committed.
#
# Usage: bash scripts/smoke_v2_compose.sh
set -euo pipefail
umask 077

REPO_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
cd -- "$REPO_ROOT"

BRAIN_COMPOSE_FILE="docker-compose.v2.brain.yml"
WORKER_COMPOSE_FILE="docker-compose.v2.worker.yml"
BRAIN_IMAGE_CI="personal-agent-v2-brain:ci"
WORKER_IMAGE_CI="personal-agent-v2-worker:ci"
BRAIN_IMAGE_LOCAL="personal-agent-v2-brain:local"
WORKER_IMAGE_LOCAL="personal-agent-v2-worker:local"
BRAIN_ENV="deploy/v2/brain.env"
WORKER_ENV="deploy/v2/worker.env"
BRAIN_PROJECT="personal-agent-v2-brain"
WORKER_PROJECT="personal-agent-v2-worker"
BRAIN_VOLUME="personal-agent-v2-brain-data"
WORKER_ID="ci-worker-1"

# Exact safe stdout lines from crates/v2-node/src/lib.rs (run_brain/run_worker).
READY_FIRST_LINE="personal-agent-v2-brain: ready addr=0.0.0.0:50071 mode=durable tls=none pairing=false provisioned_credential=true"
READY_RESTART_LINE="personal-agent-v2-brain: ready addr=0.0.0.0:50071 mode=durable tls=none pairing=false provisioned_credential=false"
BRAIN_ONLINE_LINE="personal-agent-v2-brain: event=worker_online worker_id=\"${WORKER_ID}\""
BRAIN_STOPPED_LINE="personal-agent-v2-brain: stopped addr=0.0.0.0:50071"
WORKER_START_NEEDLE="personal-agent-v2-worker: starting brain_scheme=http "
WORKER_STOPPED_NEEDLE="personal-agent-v2-worker: stopped worker_id=Some(\"${WORKER_ID}\")"

# CI uses the defaults. The local fake-docker rehearsal may shorten them.
READY_TIMEOUT="${SMOKE_V2_COMPOSE_READY_TIMEOUT:-60}"
REGISTER_TIMEOUT="${SMOKE_V2_COMPOSE_REGISTER_TIMEOUT:-90}"
STOP_TIMEOUT="${SMOKE_V2_COMPOSE_STOP_TIMEOUT:-20}"
LOG_TIMEOUT="${SMOKE_V2_COMPOSE_LOG_TIMEOUT:-15}"
POLL_INTERVAL="${SMOKE_V2_COMPOSE_POLL_INTERVAL:-1}"

CLEANUP_ARMED=0
DOCKER_OWNED=0
BRAIN_ENV_CREATED=0
WORKER_ENV_CREATED=0
BRAIN_TAG_TOUCHED=0
WORKER_TAG_TOUCHED=0
BRAIN_PRIOR_ID=""
WORKER_PRIOR_ID=""
CLEANUP_PROBLEMS=0
CREDENTIAL=""
PORT=""

section() { printf "\n== %s ==\n" "$*"; }
pass() { printf "PASS  %s\n" "$*"; }
info() { printf "INFO  %s\n" "$*"; }
die() { printf "FAIL: %s\n" "$*" >&2; exit 1; }

compose_brain() { docker compose -f "$BRAIN_COMPOSE_FILE" "$@"; }
compose_worker() { docker compose -f "$WORKER_COMPOSE_FILE" "$@"; }

require_positive_int() {
  local name="$1" value="$2"
  [[ "$value" =~ ^[0-9]+$ ]] || die "$name must be a positive integer"
  (( value > 0 )) || die "$name must be greater than zero"
}
require_positive_int SMOKE_V2_COMPOSE_READY_TIMEOUT "$READY_TIMEOUT"
require_positive_int SMOKE_V2_COMPOSE_REGISTER_TIMEOUT "$REGISTER_TIMEOUT"
require_positive_int SMOKE_V2_COMPOSE_STOP_TIMEOUT "$STOP_TIMEOUT"
require_positive_int SMOKE_V2_COMPOSE_LOG_TIMEOUT "$LOG_TIMEOUT"
require_positive_int SMOKE_V2_COMPOSE_POLL_INTERVAL "$POLL_INTERVAL"

get_cid() {
  local role="$1"
  case "$role" in
    brain) compose_brain ps -a -q brain 2>/dev/null | sed -n "1p" || true ;;
    worker) compose_worker ps -a -q worker 2>/dev/null | sed -n "1p" || true ;;
    *) die "unknown role: $role" ;;
  esac
}

get_logs() {
  local role="$1"
  case "$role" in
    brain) compose_brain logs --no-color brain 2>/dev/null || true ;;
    worker) compose_worker logs --no-color worker 2>/dev/null || true ;;
    *) die "unknown role: $role" ;;
  esac
}

# Count occurrences of one fixed safe needle in the service log.
log_count() {
  local role="$1" needle="$2" logs
  logs="$(get_logs "$role")"
  printf "%s\n" "$logs" | grep -F -c -- "$needle" || true
}

# Bounded wait until the log contains at least $3 occurrences of the needle.
wait_for_count() {
  local role="$1" needle="$2" minimum="$3" timeout="$4" label="$5"
  local deadline=$((SECONDS + timeout)) count=""
  while :; do
    count="$(log_count "$role" "$needle")"
    if (( count >= minimum )); then
      pass "$label (log matches=$count, required>=$minimum)"
      return 0
    fi
    if (( SECONDS >= deadline )); then
      printf "FAIL: timed out after %ss waiting for %s (matches=%s, required>=%s)\n" \
        "$timeout" "$label" "${count:-0}" "$minimum" >&2
      return 1
    fi
    sleep "$POLL_INTERVAL"
  done
}

inspect_field() { docker inspect --format "$2" "$1"; }

assert_running_stable() {
  local role="$1" cid="$2" status oom restarts
  status="$(inspect_field "$cid" "{{.State.Status}}")" || die "cannot inspect $role container state"
  oom="$(inspect_field "$cid" "{{.State.OOMKilled}}")" || die "cannot inspect $role OOMKilled"
  restarts="$(inspect_field "$cid" "{{.RestartCount}}")" || die "cannot inspect $role RestartCount"
  [[ "$status" == "running" ]] || die "$role container is not running (status=$status)"
  [[ "$oom" == "false" ]] || die "$role container reported OOMKilled=$oom"
  [[ "$restarts" == "0" ]] || die "$role container restarted $restarts time(s); expected a stable first attempt"
  pass "$role container running: OOMKilled=false RestartCount=0"
}

assert_clean_exit() {
  local role="$1" cid="$2" status code oom err
  status="$(inspect_field "$cid" "{{.State.Status}}")" || die "cannot inspect $role state"
  code="$(inspect_field "$cid" "{{.State.ExitCode}}")" || die "cannot inspect $role exit code"
  oom="$(inspect_field "$cid" "{{.State.OOMKilled}}")" || die "cannot inspect $role OOMKilled"
  err="$(inspect_field "$cid" "{{.State.Error}}")" || die "cannot inspect $role State.Error"
  [[ "$status" == "exited" ]] || die "$role did not stop gracefully: Status=$status (expected exited)"
  [[ "$code" == "0" ]] || die "$role exit code is $code (expected 0; 137/143 would mean SIGKILL/SIGTERM, not the SIGINT graceful path)"
  [[ "$oom" == "false" ]] || die "$role was OOM-killed (OOMKilled=$oom)"
  [[ -z "$err" ]] || die "$role State.Error is not empty: $err"
  pass "$role stopped cleanly: Status=exited ExitCode=0 OOMKilled=false Error=\"\""
}

assert_brain_runtime() {
  local cid="$1" value
  section "Brain runtime controls (docker inspect)"
  value="$(inspect_field "$cid" "{{.HostConfig.ReadonlyRootfs}}")" || die "cannot inspect Brain ReadonlyRootfs"
  [[ "$value" == "true" ]] || die "Brain ReadonlyRootfs=$value (expected true)"
  pass "Brain HostConfig.ReadonlyRootfs=true"
  value="$(inspect_field "$cid" "{{json .HostConfig.CapDrop}}")" || die "cannot inspect Brain CapDrop"
  [[ "$value" == "[\"ALL\"]" ]] || die "Brain CapDrop=$value (expected [\"ALL\"])"
  pass "Brain HostConfig.CapDrop=[\"ALL\"]"
  value="$(inspect_field "$cid" "{{range .Mounts}}{{if eq .Destination \"/data\"}}{{.Type}} {{.Name}}{{end}}{{end}}")" || die "cannot inspect Brain mounts"
  [[ "$value" == "volume $BRAIN_VOLUME" ]] || die "Brain /data is not the named volume $BRAIN_VOLUME (got: ${value:-no /data mount})"
  pass "Brain /data is named volume $BRAIN_VOLUME"
  value="$(inspect_field "$cid" "{{.HostConfig.NetworkMode}}")" || die "cannot inspect Brain network mode"
  [[ "$value" != "host" ]] || die "Brain unexpectedly uses host networking"
  value="$(inspect_field "$cid" "{{index .Config.Labels \"com.docker.compose.project\"}}")" || die "cannot inspect Brain project label"
  [[ "$value" == "$BRAIN_PROJECT" ]] || die "Brain Compose project label is $value (expected $BRAIN_PROJECT)"
  pass "Brain project label=$BRAIN_PROJECT (not host network)"
  value="$(docker port "$cid" 50071/tcp)" || die "cannot inspect Brain published port"
  [[ "$value" == "127.0.0.1:$PORT" ]] || die "Brain 50071/tcp is published as $value (expected 127.0.0.1:$PORT)"
  pass "Brain publishes 50071/tcp only on 127.0.0.1:$PORT"
}

assert_worker_runtime() {
  local cid="$1" value
  section "Worker runtime controls (docker inspect)"
  value="$(inspect_field "$cid" "{{.HostConfig.NetworkMode}}")" || die "cannot inspect Worker network mode"
  [[ "$value" == "host" ]] || die "Worker NetworkMode=$value (expected host)"
  pass "Worker HostConfig.NetworkMode=host"
  value="$(inspect_field "$cid" "{{.HostConfig.ReadonlyRootfs}}")" || die "cannot inspect Worker ReadonlyRootfs"
  [[ "$value" == "true" ]] || die "Worker ReadonlyRootfs=$value (expected true)"
  pass "Worker HostConfig.ReadonlyRootfs=true"
  value="$(inspect_field "$cid" "{{json .HostConfig.CapDrop}}")" || die "cannot inspect Worker CapDrop"
  [[ "$value" == "[\"ALL\"]" ]] || die "Worker CapDrop=$value (expected [\"ALL\"])"
  pass "Worker HostConfig.CapDrop=[\"ALL\"]"
  value="$(inspect_field "$cid" "{{index .Config.Labels \"com.docker.compose.project\"}}")" || die "cannot inspect Worker project label"
  [[ "$value" == "$WORKER_PROJECT" ]] || die "Worker Compose project label is $value (expected $WORKER_PROJECT)"
  pass "Worker project label=$WORKER_PROJECT (separate Compose project, host network)"
}

assert_worker_start_fields() {
  local logs filtered
  logs="$(get_logs worker)"
  filtered="$(printf "%s\n" "$logs" | grep -F "personal-agent-v2-worker: starting brain_scheme=http " \
    | grep -F " auth=credential " \
    | grep -F " requested_worker_id=${WORKER_ID} " \
    | grep -F " tls=false " || true)"
  [[ -n "$filtered" ]] \
    || die "Worker starting line does not show brain_scheme=http auth=credential requested_worker_id=$WORKER_ID tls=false"
  pass "Worker starting line: brain_scheme=http auth=credential requested_worker_id=$WORKER_ID tls=false"
}

assert_worker_stopped_clean() {
  local last
  last="$(get_logs worker | grep -F "$WORKER_STOPPED_NEEDLE" | tail -n 1 || true)"
  [[ -n "$last" ]] || die "Worker stopped line for worker_id=$WORKER_ID was not found"
  [[ "$last" == *"cleanup_unconfirmed=false"* ]] \
    || die "Worker stopped line reports unconfirmed process cleanup"
  pass "Worker stopped line: worker_id=Some(\"$WORKER_ID\") cleanup_unconfirmed=false"
}

assert_db_nonempty() {
  compose_brain exec -T brain test -s /data/brain.sqlite3 \
    || die "Brain SQLite file /data/brain.sqlite3 is missing or empty inside the container"
  pass "Brain /data/brain.sqlite3 exists and is non-empty (docker compose exec test -s)"
}

assert_volume_exists() {
  docker volume inspect "$BRAIN_VOLUME" >/dev/null 2>&1 \
    || die "named volume $BRAIN_VOLUME disappeared unexpectedly"
  pass "named volume $BRAIN_VOLUME still exists"
}

generate_credential() {
  local out=""
  if command -v openssl >/dev/null 2>&1; then
    out="$(openssl rand -hex 32 2>/dev/null || true)"
  fi
  if [[ ! "$out" =~ ^[0-9a-f]{64}$ ]]; then
    out="$(od -An -N32 -tx1 /dev/urandom 2>/dev/null | tr -d \" \\n\" || true)"
  fi
  [[ "$out" =~ ^[0-9a-f]{64}$ ]] || return 1
  printf "%s" "$out"
}

select_host_port() {
  local candidate py="" out=""
  for candidate in python3 python; do
    if command -v "$candidate" >/dev/null 2>&1 && "$candidate" -c "import socket" >/dev/null 2>&1; then
      py="$candidate"
      break
    fi
  done
  [[ -n "$py" ]] || return 1
  out="$("$py" - <<'PY'
import socket
s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
try:
    s.bind(("127.0.0.1", 0))
    print(s.getsockname()[1])
finally:
    s.close()
PY
)" || return 1
  [[ "$out" =~ ^[0-9]+$ ]] || return 1
  (( out >= 1024 && out <= 65535 )) || return 1
  printf "%s" "$out"
}

preflight() {
  section "preflight"
  command -v docker >/dev/null 2>&1 || die "docker CLI not found"
  docker info >/dev/null 2>&1 || die "Docker daemon is not reachable"
  docker compose version >/dev/null 2>&1 || die "docker compose (Compose v2) is required"
  local img
  for img in "$BRAIN_IMAGE_CI" "$WORKER_IMAGE_CI"; do
    docker image inspect "$img" >/dev/null 2>&1 || die "required image $img is missing; build it before this smoke"
  done
  pass "docker + compose available; both :ci images are present"
  local path
  for path in "$BRAIN_ENV" "$WORKER_ENV"; do
    if [[ -e "$path" || -L "$path" ]]; then
      die "refusing to overwrite existing $path; remove it yourself only if it is disposable (never delete a real deployment env file)"
    fi
  done
  pass "no pre-existing deploy/v2/brain.env or worker.env"
  if docker volume inspect "$BRAIN_VOLUME" >/dev/null 2>&1; then
    die "refusing to reuse or remove existing named volume $BRAIN_VOLUME (it may hold a real local deployment)"
  fi
  local project cids
  for project in "$BRAIN_PROJECT" "$WORKER_PROJECT"; do
    cids="$(docker ps -a -q --filter "label=com.docker.compose.project=$project" 2>/dev/null || true)"
    [[ -z "$cids" ]] || die "refusing: Compose project $project already has containers"
  done
  pass "no pre-existing Compose containers or brain-data volume"
}

create_brain_env() {
  if ! (
    set -o noclobber
    {
      printf "%s\n" "# Round 10 CI Compose smoke - temporary, removed by trap."
      printf "PA_V2_BRAIN_WORKER_ID=%s\n" "$WORKER_ID"
      printf "PA_V2_BRAIN_WORKER_CREDENTIAL=%s\n" "$CREDENTIAL"
    } > "$BRAIN_ENV"
  ); then
    die "could not exclusively create $BRAIN_ENV (did a file appear concurrently?)"
  fi
  BRAIN_ENV_CREATED=1
  chmod 600 "$BRAIN_ENV" || die "could not chmod 600 $BRAIN_ENV"
  [[ "$(stat -c "%a" "$BRAIN_ENV")" == "600" ]] || die "$BRAIN_ENV mode is not 600"
  pass "created $BRAIN_ENV (mode 600, exclusive) with pre-provisioned worker id and generated credential"
}

create_worker_env() {
  if ! (
    set -o noclobber
    {
      printf "%s\n" "# Round 10 CI Compose smoke - temporary, removed by trap."
      printf "PA_V2_WORKER_BRAIN_URL=http://127.0.0.1:%s\n" "$PORT"
      printf "PA_V2_WORKER_ID=%s\n" "$WORKER_ID"
      printf "PA_V2_WORKER_CREDENTIAL=%s\n" "$CREDENTIAL"
    } > "$WORKER_ENV"
  ); then
    die "could not exclusively create $WORKER_ENV (did a file appear concurrently?)"
  fi
  WORKER_ENV_CREATED=1
  chmod 600 "$WORKER_ENV" || die "could not chmod 600 $WORKER_ENV"
  [[ "$(stat -c "%a" "$WORKER_ENV")" == "600" ]] || die "$WORKER_ENV mode is not 600"
  pass "created $WORKER_ENV (mode 600, exclusive) with URL http://127.0.0.1:$PORT and the same credential"
}

rewrite_brain_env_without_auth() {
  [[ "$BRAIN_ENV_CREATED" == 1 && -f "$BRAIN_ENV" ]] || die "refusing to rewrite brain.env: it was not created by this script"
  {
    printf "%s\n" "# Round 10 CI Compose smoke: deliberately NO pairing or provisioning config."
    printf "%s\n" "# On restart the persisted validator must come from SQLite on the named volume."
  } > "$BRAIN_ENV" || die "could not rewrite $BRAIN_ENV"
  chmod 600 "$BRAIN_ENV" || die "could not chmod 600 $BRAIN_ENV"
  pass "rewrote $BRAIN_ENV to comments only (no PA_V2_BRAIN_* keys at all)"
}

save_and_retag() {
  local kind="$1" ref="$2" ci="$3" prior=""
  prior="$(docker image inspect --format "{{.Id}}" "$ref" 2>/dev/null || true)"
  if [[ "$kind" == "brain" ]]; then
    BRAIN_PRIOR_ID="$prior"
    BRAIN_TAG_TOUCHED=1
  else
    WORKER_PRIOR_ID="$prior"
    WORKER_TAG_TOUCHED=1
  fi
  docker tag "$ci" "$ref" || die "docker tag $ci -> $ref failed"
  if [[ -n "$prior" ]]; then
    pass "retagged $ref (prior image id saved for restore) to reuse $ci without rebuilding"
  else
    pass "tagged $ci -> $ref to reuse the built image without rebuilding"
  fi
}

diagnose_failure() {
  local role cid state logs
  printf -- "-- compose smoke containers (safe fields) --\n" >&2
  docker ps -a --format "container {{.Names}} image={{.Image}} status={{.Status}}" 2>/dev/null \
    | grep -E "personal-agent-v2-(brain|worker)-" >&2 || true
  for role in brain worker; do
    cid="$(get_cid "$role")"
    if [[ -n "$cid" ]]; then
      state="$(docker inspect --format "{{.Name}} status={{.State.Status}} running={{.State.Running}} exit={{.State.ExitCode}} oom={{.State.OOMKilled}} error={{.State.Error}} restarts={{.RestartCount}}" "$cid" 2>/dev/null || true)"
      printf "%s\n" "${state:-$role: inspect failed}" >&2
    else
      printf "%s: no container id from docker compose ps -a -q\n" "$role" >&2
    fi
  done
  if docker volume inspect "$BRAIN_VOLUME" >/dev/null 2>&1; then
    printf "volume %s: present\n" "$BRAIN_VOLUME" >&2
  else
    printf "volume %s: absent\n" "$BRAIN_VOLUME" >&2
  fi
  for role in brain worker; do
    logs="$(get_logs "$role" | grep -E "personal-agent-v2-(brain|worker|node): " | tail -n 25 || true)"
    printf -- "-- %s safe log tail (last 25 personal-agent-v2 lines) --\n" "$role" >&2
    if [[ -n "$logs" ]]; then printf "%s\n" "$logs" >&2; else printf "(none)\n" >&2; fi
  done
}

restore_one_tag() {
  local ref="$1" prior="$2"
  if [[ -n "$prior" ]]; then
    docker tag "$prior" "$ref" >/dev/null 2>&1 || return 1
    return 0
  fi
  if docker image inspect "$ref" >/dev/null 2>&1; then
    docker image rm "$ref" >/dev/null 2>&1 || return 1
  fi
  if docker image inspect "$ref" >/dev/null 2>&1; then return 1; fi
  return 0
}

cleanup_all() {
  local failed=0 cid project cids
  if [[ "$DOCKER_OWNED" == 1 ]]; then
    printf "cleanup: docker compose worker down --volumes --remove-orphans\n"
    compose_worker down --volumes --remove-orphans || failed=1
    printf "cleanup: docker compose brain down --volumes --remove-orphans\n"
    compose_brain down --volumes --remove-orphans || failed=1
    for project in "$BRAIN_PROJECT" "$WORKER_PROJECT"; do
      cids="$(docker ps -a -q --filter "label=com.docker.compose.project=$project" 2>/dev/null || true)"
      if [[ -n "$cids" ]]; then
        for cid in $cids; do
          docker rm -f "$cid" >/dev/null 2>&1 || failed=1
        done
        cids="$(docker ps -a -q --filter "label=com.docker.compose.project=$project" 2>/dev/null || true)"
        [[ -z "$cids" ]] || failed=1
      fi
    done
    if docker volume inspect "$BRAIN_VOLUME" >/dev/null 2>&1; then
      docker volume rm "$BRAIN_VOLUME" >/dev/null 2>&1 || failed=1
    fi
    if docker volume inspect "$BRAIN_VOLUME" >/dev/null 2>&1; then
      printf "cleanup: named volume %s still exists\n" "$BRAIN_VOLUME" >&2
      failed=1
    fi
    if (( failed == 0 )); then
      DOCKER_OWNED=0
      pass "compose projects, containers and named volume removed"
    fi
  fi
  if [[ "$WORKER_ENV_CREATED" == 1 ]]; then
    if rm -f -- "$WORKER_ENV" && [[ ! -e "$WORKER_ENV" && ! -L "$WORKER_ENV" ]]; then
      WORKER_ENV_CREATED=0
      pass "removed temporary $WORKER_ENV (created by this script)"
    else
      printf "cleanup: could not remove %s\n" "$WORKER_ENV" >&2
      failed=1
    fi
  fi
  if [[ "$BRAIN_ENV_CREATED" == 1 ]]; then
    if rm -f -- "$BRAIN_ENV" && [[ ! -e "$BRAIN_ENV" && ! -L "$BRAIN_ENV" ]]; then
      BRAIN_ENV_CREATED=0
      pass "removed temporary $BRAIN_ENV (created by this script)"
    else
      printf "cleanup: could not remove %s\n" "$BRAIN_ENV" >&2
      failed=1
    fi
  fi
  CREDENTIAL=""
  if [[ "$BRAIN_TAG_TOUCHED" == 1 ]]; then
    if restore_one_tag "$BRAIN_IMAGE_LOCAL" "$BRAIN_PRIOR_ID"; then
      BRAIN_TAG_TOUCHED=0
      if [[ -n "$BRAIN_PRIOR_ID" ]]; then pass "restored prior $BRAIN_IMAGE_LOCAL tag"; else pass "removed temporary $BRAIN_IMAGE_LOCAL tag"; fi
    else
      printf "cleanup: could not restore %s tag\n" "$BRAIN_IMAGE_LOCAL" >&2
      failed=1
    fi
  fi
  if [[ "$WORKER_TAG_TOUCHED" == 1 ]]; then
    if restore_one_tag "$WORKER_IMAGE_LOCAL" "$WORKER_PRIOR_ID"; then
      WORKER_TAG_TOUCHED=0
      if [[ -n "$WORKER_PRIOR_ID" ]]; then pass "restored prior $WORKER_IMAGE_LOCAL tag"; else pass "removed temporary $WORKER_IMAGE_LOCAL tag"; fi
    else
      printf "cleanup: could not restore %s tag\n" "$WORKER_IMAGE_LOCAL" >&2
      failed=1
    fi
  fi
  if (( failed != 0 )); then
    CLEANUP_PROBLEMS=$((CLEANUP_PROBLEMS + 1))
    printf "cleanup: one or more cleanup steps failed\n" >&2
    return 1
  fi
  return 0
}

on_exit() {
  local rc=$?
  trap - EXIT INT TERM HUP
  set +e
  if [[ "${CLEANUP_ARMED:-0}" == "1" ]]; then
    if (( rc != 0 )); then
      printf "\n===== failure diagnostics (safe fields only) =====\n" >&2
      diagnose_failure
    fi
    cleanup_all
    if (( rc == 0 && CLEANUP_PROBLEMS > 0 )); then rc=1; fi
  fi
  exit "$rc"
}
trap on_exit EXIT
# CI cancellation/interrupt still funnels through the EXIT trap for cleanup.
trap "exit 130" INT
trap "exit 143" TERM
trap "exit 129" HUP

section "Round 10 V2 Compose smoke"
info "two independent Compose projects; fixed volume $BRAIN_VOLUME; worker id $WORKER_ID"
info "timeouts: ready=${READY_TIMEOUT}s register=${REGISTER_TIMEOUT}s stop=${STOP_TIMEOUT}s log=${LOG_TIMEOUT}s poll=${POLL_INTERVAL}s"

preflight

# From here on, everything we create is ours and must be cleaned by the trap.
CLEANUP_ARMED=1

section "runtime env files and host loopback port"
CREDENTIAL="$(generate_credential)" || die "could not generate a 32-byte random credential"
PORT="$(select_host_port)" || die "could not select a free host loopback port (python3/python with socket module is required)"
export PA_V2_BRAIN_HOST_PORT="$PORT"
pass "selected a free host loopback port; exported PA_V2_BRAIN_HOST_PORT"
create_brain_env
create_worker_env

section "validate Compose files with --quiet (never print resolved config)"
if ! compose_brain config --quiet; then die "docker compose config --quiet failed for $BRAIN_COMPOSE_FILE"; fi
pass "docker compose config --quiet passed for $BRAIN_COMPOSE_FILE"
if ! compose_worker config --quiet; then die "docker compose config --quiet failed for $WORKER_COMPOSE_FILE"; fi
pass "docker compose config --quiet passed for $WORKER_COMPOSE_FILE"

section "reuse the already-built :ci images (no rebuild)"
save_and_retag brain "$BRAIN_IMAGE_LOCAL" "$BRAIN_IMAGE_CI"
save_and_retag worker "$WORKER_IMAGE_LOCAL" "$WORKER_IMAGE_CI"

section "phase 1: start durable Brain in its own Compose project"
DOCKER_OWNED=1
compose_brain up -d --no-build brain || die "docker compose up -d --no-build brain failed"
BRAIN_CID_1="$(get_cid brain)"
[[ -n "$BRAIN_CID_1" ]] || die "Brain container id is empty after compose up"
assert_brain_runtime "$BRAIN_CID_1"
wait_for_count brain "$READY_FIRST_LINE" 1 "$READY_TIMEOUT" "Brain ready: mode=durable pairing=false provisioned_credential=true" \
  || die "Brain did not print the expected first-start durable ready line"
assert_running_stable Brain "$BRAIN_CID_1"
assert_db_nonempty
BRAIN_ONLINE_COUNT_1="$(log_count brain "$BRAIN_ONLINE_LINE")"
[[ "$BRAIN_ONLINE_COUNT_1" == "0" ]] || die "Brain already logged worker_online before the Worker was started; unexpected stale state"
BRAIN_STOPPED_COUNT_1=0

section "phase 1: start Worker in the other Compose project (host network)"
compose_worker up -d --no-build worker || die "docker compose up -d --no-build worker failed"
WORKER_CID_1="$(get_cid worker)"
[[ -n "$WORKER_CID_1" ]] || die "Worker container id is empty after compose up"
assert_worker_runtime "$WORKER_CID_1"
wait_for_count worker "$WORKER_START_NEEDLE" 1 "$READY_TIMEOUT" "Worker starting line (auth=credential expected)" \
  || die "Worker did not print its starting line"
assert_worker_start_fields
wait_for_count brain "$BRAIN_ONLINE_LINE" $((BRAIN_ONLINE_COUNT_1 + 1)) "$REGISTER_TIMEOUT" \
  "Brain event=worker_online for worker_id=\"$WORKER_ID\" over host loopback" \
  || die "Brain did not log worker_online for $WORKER_ID; cross-project registration failed"
assert_running_stable Brain "$BRAIN_CID_1"
assert_running_stable Worker "$WORKER_CID_1"
assert_db_nonempty
pass "phase 1: separate Compose projects registered across host loopback"

section "phase 1: graceful stop Worker, then Brain (compose stop honors stop_signal SIGINT)"
compose_worker stop -t "$STOP_TIMEOUT" worker || die "docker compose stop worker failed"
assert_clean_exit Worker "$WORKER_CID_1"
wait_for_count worker "$WORKER_STOPPED_NEEDLE" 1 "$LOG_TIMEOUT" "Worker stopped line" \
  || die "Worker did not print its stopped line after SIGINT"
assert_worker_stopped_clean
WORKER_STOPPED_COUNT_1="$(log_count worker "$WORKER_STOPPED_NEEDLE")"
WORKER_START_COUNT_1="$(log_count worker "$WORKER_START_NEEDLE")"
compose_brain stop -t "$STOP_TIMEOUT" brain || die "docker compose stop brain failed"
assert_clean_exit Brain "$BRAIN_CID_1"
wait_for_count brain "$BRAIN_STOPPED_LINE" 1 "$LOG_TIMEOUT" "Brain stopped line" \
  || die "Brain did not print its stopped line after SIGINT"
BRAIN_STOPPED_COUNT_1="$(log_count brain "$BRAIN_STOPPED_LINE")"
assert_volume_exists

section "phase 2: remove every auth/provisioning key from brain.env, keep worker.env unchanged"
rewrite_brain_env_without_auth
info "Worker credential stays only in worker.env and in durable SQLite state on the named volume"

section "phase 2: recreate Brain on the same named volume without provisioning config"
compose_brain up -d --no-build --force-recreate brain || die "docker compose up -d --no-build --force-recreate brain failed"
BRAIN_CID_2="$(get_cid brain)"
[[ -n "$BRAIN_CID_2" ]] || die "Brain container id is empty after restart"
if [[ "$BRAIN_CID_2" == "$BRAIN_CID_1" ]]; then
  READY_FALSE_BASE="$(log_count brain "$READY_RESTART_LINE")"
  ONLINE_BASE_2="$BRAIN_ONLINE_COUNT_1"
  BRAIN_STOP_BASE_2="$BRAIN_STOPPED_COUNT_1"
else
  READY_FALSE_BASE=0
  ONLINE_BASE_2=0
  BRAIN_STOP_BASE_2=0
fi
assert_brain_runtime "$BRAIN_CID_2"
wait_for_count brain "$READY_RESTART_LINE" $((READY_FALSE_BASE + 1)) "$READY_TIMEOUT" \
  "Brain restarted ready: mode=durable pairing=false provisioned_credential=false" \
  || die "Brain did not report durable ready with pairing=false provisioned_credential=false after rewrite"
assert_running_stable Brain "$BRAIN_CID_2"
assert_db_nonempty
pass "Brain restarted durable with no auth config in its environment"
CURRENT_ONLINE_BEFORE_WORKER_2="$(log_count brain "$BRAIN_ONLINE_LINE")"
(( CURRENT_ONLINE_BEFORE_WORKER_2 <= ONLINE_BASE_2 )) \
  || die "Brain already logs worker_online beyond the pre-restart baseline before the second Worker start (stale logs or leftover Worker)"

section "phase 2: start a fresh Worker process with the unchanged credential env"
compose_worker up -d --no-build worker || die "docker compose up -d --no-build worker (second run) failed"
WORKER_CID_2="$(get_cid worker)"
[[ -n "$WORKER_CID_2" ]] || die "Worker container id is empty after second up"
assert_worker_runtime "$WORKER_CID_2"
if [[ "$WORKER_CID_2" == "$WORKER_CID_1" ]]; then
  START_BASE_2="$WORKER_START_COUNT_1"
  WORKER_STOP_BASE_2="$WORKER_STOPPED_COUNT_1"
else
  START_BASE_2=0
  WORKER_STOP_BASE_2=0
fi
wait_for_count worker "$WORKER_START_NEEDLE" $((START_BASE_2 + 1)) "$READY_TIMEOUT" \
  "Worker restarted starting line (auth=credential expected)" \
  || die "Worker did not print a fresh starting line on its second run"
assert_worker_start_fields
wait_for_count brain "$BRAIN_ONLINE_LINE" $((ONLINE_BASE_2 + 1)) "$REGISTER_TIMEOUT" \
  "Brain NEW event=worker_online for worker_id=\"$WORKER_ID\" after credential env removal" \
  || die "Brain did not accept the Worker credential after restart without provisioning config (credential was not durable?)"
assert_running_stable Brain "$BRAIN_CID_2"
assert_running_stable Worker "$WORKER_CID_2"
assert_db_nonempty
pass "durable credential proof: provisioned_credential=false Brain accepted a fresh Worker process"

section "phase 2: graceful stop Worker, then Brain again"
compose_worker stop -t "$STOP_TIMEOUT" worker || die "docker compose stop worker (second run) failed"
assert_clean_exit Worker "$WORKER_CID_2"
wait_for_count worker "$WORKER_STOPPED_NEEDLE" $((WORKER_STOP_BASE_2 + 1)) "$LOG_TIMEOUT" \
  "Worker second stopped line" || die "Worker did not print its second stopped line after SIGINT"
assert_worker_stopped_clean
compose_brain stop -t "$STOP_TIMEOUT" brain || die "docker compose stop brain (second run) failed"
assert_clean_exit Brain "$BRAIN_CID_2"
wait_for_count brain "$BRAIN_STOPPED_LINE" $((BRAIN_STOP_BASE_2 + 1)) "$LOG_TIMEOUT" \
  "Brain second stopped line" || die "Brain did not print its second stopped line after SIGINT"
assert_volume_exists
pass "named volume survived both stops and the Brain recreation"

section "teardown: remove both projects, the named volume, temporary env files and temporary tags"
cleanup_all || true
if (( CLEANUP_PROBLEMS > 0 )); then die "teardown left resources or could not restore state"; fi
CLEANUP_ARMED=0
pass "Round 10 Compose smoke completed: durable restart credential proof and cleanup verified"