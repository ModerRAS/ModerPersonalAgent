#!/usr/bin/env bash
# Post-build smoke checks for the experimental V2 Brain/Worker images.
#
# CI builds these two local images first with real `docker build`:
#   personal-agent-v2-brain:ci
#   personal-agent-v2-worker:ci
# This script then checks image metadata, runtime contents, the real `--help`
# entrypoint, and a minimal live in-memory Brain container. It needs no
# credentials and never dumps container/process environment variables.
#
# Usage: bash scripts/smoke_v2_images.sh
set -euo pipefail

BRAIN_IMAGE="personal-agent-v2-brain:ci"
WORKER_IMAGE="personal-agent-v2-worker:ci"
SMOKE_CONTAINER="pa-v2-smoke-brain-${GITHUB_RUN_ID:-local}-${GITHUB_RUN_ATTEMPT:-0}-$$"
HELP_SENTINEL="ci-help-sentinel-must-not-appear-7c1e"

# Exact safe stdout lines from crates/v2-node/src/lib.rs (run_brain).
READY_LINE="personal-agent-v2-brain: ready addr=0.0.0.0:50071 mode=memory tls=none pairing=false provisioned_credential=false"
STOPPED_LINE="personal-agent-v2-brain: stopped addr=0.0.0.0:50071"

BRAIN_CID=""

section() { printf '\n== %s ==\n' "$*"; }
die() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }

expect_eq() {
  local label="$1" actual="$2" expected="$3"
  if [ "$actual" != "$expected" ]; then
    printf 'FAIL: %s\n--- expected ---\n%s\n--- actual ---\n%s\n' "$label" "$expected" "$actual" >&2
    exit 1
  fi
  printf 'PASS  %s = %s\n' "$label" "$(printf '%s' "$expected" | tr '\n' ' ')"
}

show_diagnostics() {
  printf '\n===== failure diagnostics =====\n' >&2
  docker images --format 'image {{.Repository}}:{{.Tag}} id={{.ID}} size={{.Size}}' >&2 2>&1 || true
  docker ps -a --format 'container {{.Names}} image={{.Image}} status={{.Status}}' >&2 2>&1 || true
  if docker inspect "$SMOKE_CONTAINER" >/dev/null 2>&1; then
    docker inspect --format 'smoke status={{.State.Status}} running={{.State.Running}} exit={{.State.ExitCode}} oom={{.State.OOMKilled}} error={{.State.Error}}' "$SMOKE_CONTAINER" >&2 2>&1 || true
    printf '%s\n' '----- docker logs (smoke container) -----' >&2
    docker logs "$SMOKE_CONTAINER" >&2 2>&1 || true
  fi
  printf '%s\n' '===== end failure diagnostics =====' >&2
}

cleanup() {
  local status=$?
  trap - EXIT INT TERM
  if [ "$status" -ne 0 ]; then
    show_diagnostics || true
  fi
  if [ -n "$BRAIN_CID" ] && docker inspect "$BRAIN_CID" >/dev/null 2>&1; then
    printf 'Removing smoke container %s\n' "$BRAIN_CID" >&2
    docker rm -f "$BRAIN_CID" >/dev/null 2>&1 || true
  fi
  # Also covers interruption after container creation but before id capture.
  if docker inspect "$SMOKE_CONTAINER" >/dev/null 2>&1; then
    docker rm -f "$SMOKE_CONTAINER" >/dev/null 2>&1 || true
  fi
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

verify_metadata() {
  local image="$1" want_user="$2" want_bin="$3"
  local actual_user actual_entry actual_signal
  section "Image metadata: $image"
  actual_user="$(docker image inspect --format '{{.Config.User}}' "$image")"
  actual_entry="$(docker image inspect --format '{{range .Config.Entrypoint}}{{println .}}{{end}}' "$image")"
  actual_signal="$(docker image inspect --format '{{.Config.StopSignal}}' "$image")"
  expect_eq "$image Config.User" "$actual_user" "$want_user"
  expect_eq "$image Config.StopSignal" "$actual_signal" "SIGINT"
  expect_eq "$image Config.Entrypoint" "$actual_entry" "$(printf '/usr/bin/tini\n-g\n--\n/usr/local/bin/%s' "$want_bin")"
}

verify_contents() {
  local image="$1" own="$2" other="$3"
  section "Runtime contents: $image"
  # Exec-form entrypoint is replaced only for this one-shot read-only check.
  # No docker cp and no assumption about the outer host filesystem.
  if ! docker run --rm --network none --entrypoint /bin/sh "$image" -ceu '
set -eu
own="$1"
other="$2"
pass() { printf "PASS[contents:%s] %s\n" "$own" "$1"; }
fail() { printf "FAIL[contents:%s] %s\n" "$own" "$1" >&2; exit 1; }
test -x "/usr/local/bin/$own" || fail "expected binary missing or not executable: /usr/local/bin/$own"
[ "$(command -v "$own")" = "/usr/local/bin/$own" ] || fail "expected binary is not resolved from PATH as /usr/local/bin/$own"
pass "expected binary executable at /usr/local/bin/$own"
[ "$(ls -A /usr/local/bin)" = "$own" ] || fail "/usr/local/bin must contain only $own; found: $(ls -A /usr/local/bin | tr "\n" " ")"
pass "/usr/local/bin contains only $own"
[ ! -e "/usr/local/bin/$other" ] || fail "other V2 binary present: /usr/local/bin/$other"
for p in "/usr/bin/$other" "/bin/$other" "/usr/local/sbin/$other" "/sbin/$other"; do
  [ ! -e "$p" ] || fail "other V2 binary present: $p"
done
if command -v "$other" >/dev/null 2>&1; then fail "other V2 binary is on PATH: $(command -v "$other")"; fi
pass "other V2 binary absent: $other"
for p in /usr/bin/chromium /usr/bin/chromium-browser /usr/bin/google-chrome /usr/bin/google-chrome-stable /usr/bin/chromedriver /usr/local/bin/chromium /usr/local/bin/chromium-browser /usr/local/bin/google-chrome /opt/google/chrome /usr/lib/chromium /usr/lib/chromium-browser; do
  [ ! -e "$p" ] || fail "Chromium/browser artifact present: $p"
done
for cmd in chromium chromium-browser google-chrome google-chrome-stable chromedriver; do
  if command -v "$cmd" >/dev/null 2>&1; then fail "browser executable found on PATH: $cmd -> $(command -v "$cmd")"; fi
done
pass "no Chromium/Google Chrome/ChromeDriver files or PATH commands found"
' sh "$own" "$other"; then
    die "runtime contents check failed for $image"
  fi
}

verify_help() {
  local image="$1" name="$2" env_name="$3"
  local help_out rc first_line
  section "Real entrypoint --help: $image"
  rc=0
  # --help is handled before config/env validation by the v2-node CLI. A
  # planted dummy env value proves the help path does not echo env values.
  if help_out="$(docker run --rm --network none -e "$env_name=$HELP_SENTINEL" "$image" --help 2>&1)"; then
    :
  else
    rc=$?
    printf 'FAIL: %s --help exited non-zero (%s)\n' "$image" "$rc" >&2
    printf '%s\n' "$help_out" >&2
    exit 1
  fi
  case "$help_out" in
    *"$HELP_SENTINEL"*) die "$image --help echoed the planted dummy env value" ;;
  esac
  case "$help_out" in
    *"USAGE:"*) : ;;
    *) printf 'FAIL: %s --help output lacks USAGE:\n%s\n' "$image" "$help_out" >&2; exit 1 ;;
  esac
  first_line="${help_out%%$'\n'*}"
  case "$first_line" in
    "$name "*) : ;;
    *) die "$image --help first line does not start with '$name ': $first_line" ;;
  esac
  printf 'PASS  %s --help exit=0 first_line=%s\n' "$image" "$first_line"
  printf 'PASS  %s --help output did not contain the planted dummy env value\n' "$image"
}

section "Checking CI-built local images"
for image in "$BRAIN_IMAGE" "$WORKER_IMAGE"; do
  if ! docker image inspect "$image" >/dev/null 2>&1; then
    die "image not found locally (run docker build first): $image"
  fi
  printf 'PASS  local image present: %s\n' "$image"
done

verify_metadata "$BRAIN_IMAGE" "10001:10001" "personal-agent-v2-brain"
verify_metadata "$WORKER_IMAGE" "10002:10002" "personal-agent-v2-worker"
verify_contents "$BRAIN_IMAGE" "personal-agent-v2-brain" "personal-agent-v2-worker"
verify_contents "$WORKER_IMAGE" "personal-agent-v2-worker" "personal-agent-v2-brain"
verify_help "$BRAIN_IMAGE" "personal-agent-v2-brain" "PA_V2_BRAIN_PAIRING_CODE"
verify_help "$WORKER_IMAGE" "personal-agent-v2-worker" "PA_V2_WORKER_PAIRING_CODE"

section "Minimal live Brain container smoke (in-memory)"
# No --rm: the container must survive docker stop so State.ExitCode can be
# inspected. The EXIT trap removes it on success, failure, and interruption.
BRAIN_CID="$(docker run -d \
  --name "$SMOKE_CONTAINER" \
  --read-only \
  --tmpfs /tmp:rw,noexec,nosuid,nodev,size=16m \
  --cap-drop ALL \
  --security-opt no-new-privileges:true \
  --publish 127.0.0.1::50071/tcp \
  --env PA_V2_BRAIN_BIND=0.0.0.0:50071 \
  "$BRAIN_IMAGE")"
printf 'Started Brain container id=%s name=%s\n' "$BRAIN_CID" "$SMOKE_CONTAINER"

published="$(docker port "$BRAIN_CID" 50071/tcp 2>/dev/null || true)"
case "$published" in
  127.0.0.1:*) printf 'PASS  loopback random host port published: %s -> 50071/tcp\n' "$published" ;;
  *) die "expected loopback 127.0.0.1:<random> port for 50071/tcp, got: ${published:-<none>}" ;;
esac

ready=0
logs=""
attempt=0
for attempt in $(seq 1 30); do
  logs="$(docker logs "$BRAIN_CID" 2>&1)" || printf 'docker logs failed on attempt %s\n' "$attempt" >&2
  if printf '%s\n' "$logs" | grep -Fx -- "$READY_LINE" >/dev/null; then
    ready=1
    break
  fi
  running="$(docker inspect --format '{{.State.Running}}' "$BRAIN_CID" 2>/dev/null || true)"
  if [ "$running" != "true" ]; then
    state="$(docker inspect --format 'status={{.State.Status}} exit={{.State.ExitCode}} error={{.State.Error}}' "$BRAIN_CID" 2>/dev/null || true)"
    printf 'Brain container stopped before ready line appeared: %s\n' "$state" >&2
    break
  fi
  if [ "$attempt" -lt 30 ]; then sleep 1; fi
done
if [ "$ready" -ne 1 ]; then
  printf '%s\n' '--- Brain container logs at failure ---' >&2
  docker logs "$BRAIN_CID" >&2 2>&1 || true
  die "Brain ready line was not observed within 30s (attempts=$attempt)"
fi
printf 'PASS  Brain ready line observed on attempt %s/30: %s\n' "$attempt" "$READY_LINE"

section "Graceful SIGINT shutdown via docker stop -t 10"
# Image STOPSIGNAL is SIGINT: docker stop sends SIGINT to tini, which forwards
# it to the Brain process group; tokio ctrl_c triggers graceful shutdown.
stop_rc=0
docker stop -t 10 "$BRAIN_CID" >/dev/null || stop_rc=$?
if [ "$stop_rc" -ne 0 ]; then
  printf 'docker stop -t 10 returned %s\n' "$stop_rc" >&2
  die "docker stop did not complete for $BRAIN_CID"
fi
state="$(docker inspect --format '{{.State.Status}}|{{.State.ExitCode}}|{{.State.OOMKilled}}|{{.State.Error}}' "$BRAIN_CID")"
expect_eq "Brain State.Status|ExitCode|OOMKilled|Error after docker stop" "$state" "exited|0|false|"

final_logs="$(docker logs "$BRAIN_CID" 2>&1)"
printf '%s\n' '--- final Brain container logs ---'
printf '%s\n' "$final_logs"
printf '%s\n' "$final_logs" | grep -Fx -- "$STOPPED_LINE" >/dev/null || die "graceful stopped line missing after docker stop"
printf 'PASS  graceful shutdown line observed: %s\n' "$STOPPED_LINE"

section "Remove smoke container"
docker rm -f "$BRAIN_CID" >/dev/null || die "failed to remove smoke container $BRAIN_CID"
printf 'PASS  removed Brain smoke container %s (no --rm; trap also force-removes on failure)\n' "$BRAIN_CID"
BRAIN_CID=""

printf '\nALL V2 IMAGE SMOKE CHECKS PASSED\n'
