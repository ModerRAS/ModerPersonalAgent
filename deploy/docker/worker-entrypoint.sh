#!/usr/bin/env bash
# worker 容器入口：把环境变量整理成 personal-agent-worker 参数，然后 exec 主进程。
# 首次配对用 PA_WORKER_PAIRING_CODE；之后 worker 自己把凭据持久化到 --credential-file。
set -euo pipefail

BRAIN_ADDR="${PA_BRAIN_ADDR:-127.0.0.1:50051}"
WORK_ROOT="${PA_WORKER_ROOT:-/workspace}"
CREDENTIAL_FILE="${PA_WORKER_CREDENTIAL_FILE:-/credentials/worker-credential.json}"
HEARTBEAT_MS="${PA_WORKER_HEARTBEAT_INTERVAL_MS:-15000}"
BROWSER_BIN="${PA_WORKER_BROWSER_BIN:-/usr/bin/chromium}"
PAIRING_CODE="${PA_WORKER_PAIRING_CODE:-}"

if [[ "$CREDENTIAL_FILE" != /* ]]; then
  echo "PA_WORKER_CREDENTIAL_FILE 必须是绝对路径：$CREDENTIAL_FILE" >&2
  exit 2
fi
if [[ ! "$HEARTBEAT_MS" =~ ^[1-9][0-9]*$ ]]; then
  echo "PA_WORKER_HEARTBEAT_INTERVAL_MS 必须是正整数毫秒：$HEARTBEAT_MS" >&2
  exit 2
fi

mkdir -p "$WORK_ROOT"
mkdir -p "$(dirname -- "$CREDENTIAL_FILE")"

args=(
  --brain "$BRAIN_ADDR"
  --root "$WORK_ROOT"
  --credential-file "$CREDENTIAL_FILE"
  --heartbeat-interval-ms "$HEARTBEAT_MS"
  --browser-bin "$BROWSER_BIN"
)

if [[ -n "$PAIRING_CODE" ]]; then
  args+=(--pairing "$PAIRING_CODE")
fi
if [[ -n "${PA_WORKER_SHELL_ALLOW:-}" ]]; then
  args+=(--shell-allow "$PA_WORKER_SHELL_ALLOW")
fi
if [[ -n "${PA_WORKER_DIR_ALLOW:-}" ]]; then
  args+=(--dir-allow "$PA_WORKER_DIR_ALLOW")
fi
if [[ -n "${PA_WORKER_HOST_ALLOW:-}" ]]; then
  args+=(--host-allow "$PA_WORKER_HOST_ALLOW")
fi
if [[ -n "${PA_WORKER_OP_ALLOW:-}" ]]; then
  args+=(--op-allow "$PA_WORKER_OP_ALLOW")
fi
if [[ "${PA_WORKER_ALLOW_LOOPBACK:-0}" == "1" ]]; then
  args+=(--allow-loopback)
fi
if [[ -n "${PA_WORKER_TLS_CA:-}" ]]; then
  args+=(--tls-ca "$PA_WORKER_TLS_CA")
fi

if [[ ! -f "$CREDENTIAL_FILE" && -z "$PAIRING_CODE" ]]; then
  echo "worker 还没有配对：请先在 brain 上创建 pairing code，并在 .env 设置 PA_WORKER_PAIRING_CODE 后重启 worker。" >&2
  echo "凭据文件位置：$CREDENTIAL_FILE（由 worker 在首次配对成功后自动创建，目录必须可写）。" >&2
  exit 2
fi

# 额外参数（compose command / docker run 末尾参数）原样追加，可覆盖前面的同名参数。
exec /usr/local/bin/personal-agent-worker "${args[@]}" "$@"
