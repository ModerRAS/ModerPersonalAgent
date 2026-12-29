#!/usr/bin/env bash
# Production V2 service smoke: real personal-agent-v2 image + docker-compose.v2.prod.yml
# with Caddy TLS proxy (plain HTTP test site), embedded Worker gRPC gateway,
# authenticated console API, and a real Worker pair/credential persistence.
#
# CI builds personal-agent-v2:ci and personal-agent-v2-worker:ci first. This
# script needs Docker; it never prints generated passwords, pairing codes or
# credentials. It refuses to overwrite operator-owned gitignored env/tools files.
set -euo pipefail

IMAGE="personal-agent-v2:ci"
WORKER_IMAGE="personal-agent-v2-worker:ci"
PROJECT="pa-v2-prod-smoke-${GITHUB_RUN_ID:-local}-$$"
DATA_VOLUME="${PROJECT}_v2-brain-data"
RESTORE_VOLUME=""
export PA_V2_DATA_VOLUME="$DATA_VOLUME"
SERVICE_ENV="deploy/v2/service.env"
TOOLS_FILE="deploy/v2/worker-tools.json"
JAR=""
CRED_DIR=""
WORKER_NAME=""
HEALTH_BODY=""
TLS_DIR="deploy/v2/secrets"
TLS_CA_CERT="${TLS_DIR}/smoke-ca.crt"
TLS_CA_KEY="${TLS_DIR}/smoke-ca.key"
TLS_SERVER_CERT="${TLS_DIR}/smoke-server.crt"
TLS_SERVER_KEY="${TLS_DIR}/smoke-server.key"
TLS_SERVER_CSR="${TLS_DIR}/smoke-server.csr"
TLS_EXT="${TLS_DIR}/smoke-server.ext"
TLS_MARKER="${TLS_DIR}/smoke-ca.srl"
TLS_CREATED=0
BACKUP_DIR=""
RESTORE_JAR=""

die() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }
section() { printf '\n== %s ==\n' "$*"; }
compose() { docker compose -p "$PROJECT" -f docker-compose.v2.prod.yml "$@"; }

cleanup() {
  local status=$?
  set +e
  if [[ $status -ne 0 ]]; then
    echo '== production smoke diagnostics (safe tail) =='
    compose logs --no-color --tail 80 brain proxy 2>&1 | tail -n 120 || true
    if [[ -n "$WORKER_NAME" ]]; then docker logs --tail 60 "$WORKER_NAME" 2>&1 || true; fi
  fi
  if [[ -n "$WORKER_NAME" ]]; then docker rm -f "$WORKER_NAME" >/dev/null 2>&1 || true; fi
  compose down -v --remove-orphans >/dev/null 2>&1 || true
  rm -f "$SERVICE_ENV" "$TOOLS_FILE"
  if [[ -n "$JAR" ]]; then rm -f "$JAR"; fi
  if [[ -n "$HEALTH_BODY" ]]; then rm -f "$HEALTH_BODY"; fi
  if [[ -n "$CRED_DIR" ]]; then rm -rf "$CRED_DIR"; fi
  if [[ -n "$BACKUP_DIR" ]]; then rm -rf "$BACKUP_DIR"; fi
  if [[ -n "$RESTORE_JAR" ]]; then rm -f "$RESTORE_JAR"; fi
  docker volume rm -f "$DATA_VOLUME" >/dev/null 2>&1 || true
  if [[ -n "$RESTORE_VOLUME" ]]; then docker volume rm -f "$RESTORE_VOLUME" >/dev/null 2>&1 || true; fi
  if [[ "$TLS_CREATED" == 1 ]]; then
    rm -f "$TLS_CA_CERT" "$TLS_CA_KEY" "$TLS_SERVER_CERT" "$TLS_SERVER_KEY" "$TLS_SERVER_CSR" "$TLS_EXT" "$TLS_MARKER"
  fi
  exit "$status"
}
trap cleanup EXIT

section 'prerequisites'
[[ ! -e "$SERVICE_ENV" ]] || die "refusing to overwrite $SERVICE_ENV"
[[ ! -e "$TOOLS_FILE" ]] || die "refusing to overwrite $TOOLS_FILE"
command -v docker >/dev/null || die 'docker is required'
command -v python3 >/dev/null || die 'python3 is required for JSON assertions'
command -v openssl >/dev/null || die 'openssl is required for random smoke secrets'
mkdir -p deploy/v2/secrets
cp deploy/v2/worker-tools.example.json "$TOOLS_FILE"
# Tool definitions are not secrets; the non-root service user (UID 10002)
# must be able to read the read-only bind mount.
chmod 644 "$TOOLS_FILE"

# Ephemeral CA and server certificate for the embedded Worker gRPC gateway.
# The certificate has an IP SAN so a Worker on the host can verify it while
# connecting to https://127.0.0.1:<port>. Files are world-readable only for
# this disposable smoke (the production image runs as UID 10002).
for f in "$TLS_CA_CERT" "$TLS_CA_KEY" "$TLS_SERVER_CERT" "$TLS_SERVER_KEY" "$TLS_SERVER_CSR" "$TLS_EXT" "$TLS_MARKER"; do
  [[ ! -e "$f" ]] || die "refusing to overwrite $f"
done
TLS_CREATED=1
openssl req -x509 -newkey rsa:2048 -nodes -keyout "$TLS_CA_KEY" -out "$TLS_CA_CERT" -days 2 \
  -subj '/CN=Personal Agent Smoke CA' -addext 'basicConstraints=critical,CA:TRUE' \
  -addext 'keyUsage=critical,keyCertSign,cRLSign' >/dev/null 2>&1
openssl req -newkey rsa:2048 -nodes -keyout "$TLS_SERVER_KEY" -out "$TLS_SERVER_CSR" \
  -subj '/CN=127.0.0.1' >/dev/null 2>&1
cat > "$TLS_EXT" <<'EOF'
subjectAltName=IP:127.0.0.1,DNS:localhost
extendedKeyUsage=serverAuth
keyUsage=critical,digitalSignature,keyEncipherment
basicConstraints=critical,CA:FALSE
EOF
openssl x509 -req -in "$TLS_SERVER_CSR" -CA "$TLS_CA_CERT" -CAkey "$TLS_CA_KEY" \
  -CAcreateserial -out "$TLS_SERVER_CERT" -days 2 -extfile "$TLS_EXT" >/dev/null 2>&1
chmod 644 "$TLS_CA_CERT" "$TLS_SERVER_CERT" "$TLS_SERVER_KEY"

# Distinct free loopback host ports for HTTP (through Caddy), unused HTTPS mapping
# and the embedded Worker gRPC gateway.
read -r HTTP_PORT HTTPS_PORT GRPC_PORT < <(python3 - <<'PY'
import socket
socks = []
ports = []
for _ in range(3):
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    ports.append(sock.getsockname()[1])
    socks.append(sock)
for sock in socks:
    sock.close()
print(*ports)
PY
)
[[ -n "${HTTP_PORT:-}" && -n "${HTTPS_PORT:-}" && -n "${GRPC_PORT:-}" ]] || die 'could not allocate smoke ports'

PASSWORD="$(openssl rand -hex 24)"
PAIRING_CODE="$(openssl rand -hex 24)"
umask 077
cat > "$SERVICE_ENV" <<EOF
PA_V2_PROVIDER=custom
PA_V2_MODEL=smoke-model
PA_V2_BASE_URL=http://127.0.0.1:9/v1
PA_V2_API=openai-completions
PA_V2_API_KEY_ENV=PA_V2_API_KEY
PA_V2_API_KEY=smoke-not-a-real-key
PA_V2_AUTH_PASSWORD=${PASSWORD}
PA_V2_AUTH_OPERATOR=smoke-operator
PA_V2_AUTH_COOKIE_SECURE=false
PA_V2_BRAIN_PAIRING_CODE=${PAIRING_CODE}
PA_V2_BRAIN_PAIRING_WORKER=worker-1
PA_V2_BRAIN_TLS_CERT_FILE=/run/secrets/smoke-server.crt
PA_V2_BRAIN_TLS_KEY_FILE=/run/secrets/smoke-server.key
EOF
umask 022

export PA_V2_IMAGE="$IMAGE"
export PA_V2_SITE_ADDRESS="http://"
export PA_V2_HTTP_PORT="$HTTP_PORT"
export PA_V2_HTTPS_PORT="$HTTPS_PORT"
export PA_V2_GRPC_BIND="127.0.0.1"
export PA_V2_GRPC_PORT="$GRPC_PORT"
export PA_V2_CADDY_IMAGE="${PA_V2_CADDY_IMAGE:-caddy:2.10-alpine}"

section 'compose config'
compose config --quiet

section 'start brain + TLS proxy'
compose up -d --no-build brain proxy
BRAIN_CID="$(compose ps -q brain)"
[[ -n "$BRAIN_CID" ]] || die 'brain container was not created'
health=''
for _ in $(seq 1 90); do
  health="$(docker inspect --format '{{.State.Health.Status}}' "$BRAIN_CID" 2>/dev/null || true)"
  if [[ "$health" == healthy ]]; then break; fi
  if [[ "$health" == unhealthy ]]; then die 'brain container became unhealthy'; fi
  sleep 2
done
[[ "$health" == healthy ]] || die "brain did not become healthy (last=$health)"

BASE_URL="http://127.0.0.1:${HTTP_PORT}"
HEALTH_BODY="$(mktemp)"
proxied=''
for _ in $(seq 1 60); do
  if curl -fsS "$BASE_URL/healthz" > "$HEALTH_BODY" 2>/dev/null; then proxied=1; break; fi
  sleep 1
done
[[ "$proxied" == 1 ]] || die 'healthz was not reachable through Caddy'
grep -q '"runtime":"v2"' "$HEALTH_BODY" || die 'healthz did not report runtime v2'

section 'authentication boundary through proxy'
code="$(curl -sS -o /dev/null -w '%{http_code}' "$BASE_URL/v2/agents")"
[[ "$code" == 401 ]] || die "unauthenticated /v2/agents returned $code"
JAR="$(mktemp)"
code="$(curl -sS -c "$JAR" -H 'Content-Type: application/json' -d "{\"password\":\"${PASSWORD}\"}" -o /dev/null -w '%{http_code}' "$BASE_URL/v2/session")"
[[ "$code" == 200 ]] || die "login through proxy returned $code"
code="$(curl -sS -b "$JAR" -o /dev/null -w '%{http_code}' "$BASE_URL/v2/agents")"
[[ "$code" == 200 ]] || die "authenticated /v2/agents returned $code"

section 'embedded Worker gateway + real pairing credential'
gateway_ready=''
for _ in $(seq 1 30); do
  if compose logs --no-color brain 2>&1 | grep -q 'embedded Worker gateway listening'; then gateway_ready=1; break; fi
  sleep 1
done
[[ "$gateway_ready" == 1 ]] || die 'embedded Worker gateway did not log listening'

CRED_DIR="$(mktemp -d)"
chmod 0777 "$CRED_DIR"
cp "$TLS_CA_CERT" "${CRED_DIR}/smoke-ca.crt"
chmod 644 "${CRED_DIR}/smoke-ca.crt"
WORKER_NAME="pa-v2-prod-smoke-worker-$$"
docker run -d --name "$WORKER_NAME" --network host \
  -v "${CRED_DIR}:/credentials" \
  -e "PA_V2_WORKER_BRAIN_URL=https://127.0.0.1:${GRPC_PORT}" \
  -e 'PA_V2_WORKER_TLS_CA_FILE=/credentials/smoke-ca.crt' \
  -e 'PA_V2_WORKER_TLS_DOMAIN=localhost' \
  -e 'PA_V2_WORKER_ID=worker-1' \
  -e "PA_V2_WORKER_PAIRING_CODE=${PAIRING_CODE}" \
  -e 'PA_V2_WORKER_CREDENTIAL_FILE=/credentials/worker-credential.json' \
  -e 'PA_V2_WORKER_INSTANCE_ID=ci-prod-smoke' \
  "$WORKER_IMAGE" >/dev/null
CRED_FILE="${CRED_DIR}/worker-credential.json"
credential_ok=''
for _ in $(seq 1 60); do
  if [[ -s "$CRED_FILE" ]]; then
    # The Worker writes its credential as its container UID (0600); read it
    # through the Worker container instead of requiring host-side read access.
    if docker exec "$WORKER_NAME" test -s /credentials/worker-credential.json 2>/dev/null &&
      docker exec "$WORKER_NAME" cat /credentials/worker-credential.json | python3 -c '
import json
import sys
data = json.load(sys.stdin)
assert data.get("worker_id") == "worker-1", "unexpected worker_id"
credential = data.get("credential")
assert isinstance(credential, str) and len(credential) >= 32, "missing credential"
'
    then credential_ok=1; break; fi
  fi
  sleep 1
done
[[ "$credential_ok" == 1 ]] || die 'Worker did not persist a paired credential'
running="$(docker inspect --format '{{.State.Running}}' "$WORKER_NAME")"
[[ "$running" == true ]] || die 'Worker container is not running after pairing'
docker logs "$WORKER_NAME" 2>&1 | grep -q 'personal-agent-v2-worker: starting brain_scheme=https' || die 'Worker starting log line missing brain_scheme=https'

section 'graceful brain stop'
compose stop -t 30 brain >/dev/null
running='true'; exit_code=''
for _ in $(seq 1 30); do
  running="$(docker inspect --format '{{.State.Running}}' "$BRAIN_CID")"
  exit_code="$(docker inspect --format '{{.State.ExitCode}}' "$BRAIN_CID")"
  if [[ "$running" == false ]]; then break; fi
  sleep 1
done
[[ "$running" == false && "$exit_code" == 0 ]] || die "brain graceful stop failed (running=$running exit=$exit_code)"

section 'offline backup and verify inside service image'
BACKUP_DIR="$(mktemp -d)"
chmod 0777 "$BACKUP_DIR"
compose run --rm --no-deps --entrypoint /usr/local/bin/personal-agent-v2-ops -v "$BACKUP_DIR:/backup" brain --help >/dev/null
compose run --rm --no-deps --entrypoint /usr/local/bin/personal-agent-v2-ops -v "$BACKUP_DIR:/backup" brain v2-backup --data-dir /data/store --dest /backup/smoke-backup --json > "$BACKUP_DIR/backup.json"
compose run --rm --no-deps --entrypoint /usr/local/bin/personal-agent-v2-ops -v "$BACKUP_DIR:/backup" brain v2-verify --backup /backup/smoke-backup --json > "$BACKUP_DIR/verify.json"
compose run --rm --no-deps --entrypoint sh -v "$BACKUP_DIR:/backup" brain -c 'for f in /data/brain.sqlite3*; do [ -e "$f" ] && cp -a "$f" /backup/; done'
[[ -s "$BACKUP_DIR/brain.sqlite3" ]] || die 'gateway SQLite was not copied into the backup directory'
python3 - "$BACKUP_DIR/backup.json" "$BACKUP_DIR/verify.json" <<'PY'
import json
import sys

backup = json.load(open(sys.argv[1], encoding="utf-8"))
verify = json.load(open(sys.argv[2], encoding="utf-8"))
assert backup.get("command") == "v2-backup", backup
assert verify.get("command") == "v2-verify", verify
manifest = backup.get("report", {}).get("manifest", {})
assert manifest.get("files"), backup
assert verify.get("manifest") == manifest, "verify manifest differs from backup manifest"
PY

section 'restore engine and gateway state into an empty volume and start it'
RESTORE_VOLUME="${PROJECT}_restore"
docker volume create "$RESTORE_VOLUME" >/dev/null
compose run --rm --no-deps --user 0:0 --entrypoint sh -v "$RESTORE_VOLUME:/restore" brain -c 'chown 10002:10002 /restore && chmod 700 /restore'
compose run --rm --no-deps --entrypoint /usr/local/bin/personal-agent-v2-ops -v "$BACKUP_DIR:/backup:ro" -v "$RESTORE_VOLUME:/restore" brain v2-restore --backup /backup/smoke-backup --dest /restore/store --json > "$BACKUP_DIR/restore.json"
compose run --rm --no-deps --entrypoint sh -v "$BACKUP_DIR:/backup:ro" -v "$RESTORE_VOLUME:/restore" brain -c 'cp -a /backup/brain.sqlite3* /restore/'
python3 - "$BACKUP_DIR/restore.json" <<'PY'
import json
import sys

restore = json.load(open(sys.argv[1], encoding="utf-8"))
assert restore.get("command") == "v2-restore", restore
PY

export PA_V2_DATA_VOLUME="$RESTORE_VOLUME"
compose up -d --no-build brain proxy
BRAIN_CID="$(compose ps -q brain)"
health=''
for _ in $(seq 1 90); do
  health="$(docker inspect --format '{{.State.Health.Status}}' "$BRAIN_CID" 2>/dev/null || true)"
  if [[ "$health" == healthy ]]; then break; fi
  if [[ "$health" == unhealthy ]]; then die 'restored brain container became unhealthy'; fi
  sleep 2
done
[[ "$health" == healthy ]] || die "restored brain did not become healthy (last=$health)"
RESTORE_JAR="$(mktemp)"
code="$(curl -sS -c "$RESTORE_JAR" -H 'Content-Type: application/json' -d "{\"password\":\"${PASSWORD}\"}" -o /dev/null -w '%{http_code}' "$BASE_URL/v2/session")"
[[ "$code" == 200 ]] || die "login against restored brain returned $code"
code="$(curl -sS -b "$RESTORE_JAR" -o /dev/null -w '%{http_code}' "$BASE_URL/v2/agents")"
[[ "$code" == 200 ]] || die "authenticated /v2/agents against restored brain returned $code"

printf '\nPASS: production V2 service image, Caddy proxy, auth boundary, embedded Worker gateway TLS and pairing credential, offline backup/verify and empty-volume restore OK\n'
