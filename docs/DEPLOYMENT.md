# 部署

> **适用版本：V1 现状（已冻结），不是 V2 部署目标。** 本文描述当前可运行的 V1：一个镜像包含 brain/worker、根 `docker-compose.yml` 中 worker 共享 brain 的网络命名空间、Worker 镜像预装 Chromium 供浏览器工具、systemd 仅作为“不使用 Docker 时”的备用，以及 V1 的共享网络 Compose。V2 目标（Brain 与 Worker 分机部署、各自独立镜像与 Compose、GHCR 多架构、Docker 与 systemd 均为一等部署）尚未实现，见 [V2_STATUS.md](V2_STATUS.md)、[design.md §V2](../specs/personal-agent/design.md) 与 ADR-042/043/048/054。下文命令仅用于运行或复现 V1。

V1 的部署方式是 **Docker Compose**：一个镜像同时包含 `personal-agent`（brain）和 `personal-agent-worker`，worker 与 brain 共享网络命名空间，通过 `127.0.0.1:50051` 走内部 gRPC。systemd 在 V1 中只作为不使用 Docker 时的可选备用方案。开发环境可以直接在仓库里运行：

```bash
cargo run -p personal-agent
```

它读取 `config/config.toml`，把数据库放到 `data/agent.db`。

## Docker Compose（V1 现状，非 V2 目标）

### 前置条件

- Linux 主机，已安装 Docker Engine 与 Compose v2（`docker compose version` 可用），构建使用 BuildKit（Docker 23+ 默认启用）。
- 宿主机不需要 Rust、protoc 或 Node。Dockerfile 在 `rust:1-bookworm` 构建阶段用 `protobuf-compiler` 编译 proto，并直接使用仓库中已跟踪的 `web/dist`（API crate 通过 `include_dir!` 把它编进二进制，不在镜像里构建前端）。
- 首次构建需要联网下载基础镜像和 Cargo 依赖。
- 镜像以非 root 用户 `personal-agent`（uid/gid 10001）运行，包含 `tini` 作为 PID 1 和 `curl` 供健康检查使用。两个目标都含 brain 和 worker 两个二进制；`worker` 目标额外安装 Chromium 与字体供 V1 的浏览器工具使用，因此镜像明显更大，`brain` 目标不含浏览器。如果不需要 V1 浏览器工具，可以把 compose 里 worker 的 `build.target` 改成 `brain`（并去掉 `PA_WORKER_BROWSER_BIN`），否则请使用默认的 `worker` 目标。**V1 专属：V2 目标明确不预装 Chromium，也不设 `local_browser`（ADR-043/048）。**

### 目录和默认配置

相关文件：

```text
Dockerfile                         多阶段构建：builder / worker / brain（默认目标）
docker-compose.yml                 brain + worker，数据卷与健康检查
deploy/docker/config/config.toml          brain 的生产配置（compose 挂载到 /etc/personal-agent）
deploy/docker/worker-entrypoint.sh worker 容器入口：把环境变量转换成 CLI 参数
deploy/docker/.env.example         compose 环境变量示例
```

`deploy/docker/config/config.toml` 的关键值：

- `[server] bind = "0.0.0.0:8080"`：容器内监听所有地址；compose 默认只把 8080 发布到宿主机 `127.0.0.1`。
- `[server] public_url = "http://localhost:8080"`：放到域名和反向代理后改成外部可访问的 URL（例如 `https://agent.example.com`）。
- `[database] path = "/data/agent.db"`、`[artifacts] root = "/data/artifacts"`：数据库、WAL/SHM 和产物都在持久化卷 `/data` 内。
- `[worker] grpc_bind = "127.0.0.1:50051"`、`offline_timeout_seconds = 45`：gRPC 只监听 brain 容器内的环回地址，由共享该网络命名空间的 worker 访问，因此 V1 这个 Compose 不需要 TLS，也不会被 `ports` 暴露。**这是 V1 共享网络现状；V2 的 Worker 在另一台机器，必须按 design §3.3 校验 TLS 链与主机名，不共享网络命名空间。**
- `[auth] password_env = "PA_AUTH_PASSWORD"`：密码只从环境变量读取；compose 缺少 `PA_AUTH_PASSWORD` 或少于 8 个字符时 brain 启动失败。
- `[secrets] master_key_env = ""`：默认不启用主密钥，启用方法见下文“主密钥轮换”。
- `[model] provider = "mock"`：默认 Mock，不访问网络。接入真实模型时改成 `openai_compatible`，填写 `endpoint`、`model`、`secret_ref`（如 `OPENAI_API_KEY`），并在 `.env` 里设置对应密钥。

compose 把宿主机目录 `${PA_CONFIG_DIR:-./deploy/docker/config}` 整体挂载到 `/etc/personal-agent`，容器内 `PA_CONFIG=/etc/personal-agent/config.toml`。所以直接编辑 `deploy/docker/config/config.toml` 再执行下文的重建命令即可，不需要重建镜像。

### 1. 准备 `.env`

```bash
cp deploy/docker/.env.example .env
chmod 600 .env
# 编辑 .env，至少设置 PA_AUTH_PASSWORD（8 个字符以上）
```

`.env` 已被 `.gitignore` 忽略，不要提交。compose 对 `PA_AUTH_PASSWORD` 使用 `${PA_AUTH_PASSWORD:?...}` 强制校验：未设置或为空时直接报错，不会以空密码或关闭认证的方式启动。

常用环境变量：

| 变量 | 必填 | 说明 |
| --- | --- | --- |
| `PA_AUTH_PASSWORD` | 是 | 管理界面和 API 的登录密码，至少 8 个字符。 |
| `PA_MASTER_KEY` | 否 | 仅在配置启用 `[secrets] master_key_env = "PA_MASTER_KEY"` 时需要，至少 16 个字符。 |
| `NEW_MASTER_KEY` | 否 | 主密钥轮换时的目标环境变量值，平时不用。 |
| `OPENAI_API_KEY` | 否 | 接入 OpenAI 兼容模型时传给容器，是否使用由 `[model]` 决定。 |
| `PA_WORKER_PAIRING_CODE` | 首次配对 | `POST /api/v1/worker-pairings` 返回的 `code`，配对成功后从 `.env` 删除。 |
| `PA_WORKER_HEARTBEAT_INTERVAL_MS` | 否 | worker 心跳间隔（毫秒），默认 `15000`；应明显小于 brain 的 `offline_timeout_seconds`（默认 45 秒）。 |
| `PA_WORKER_SHELL_ALLOW` 等 | 否 | `PA_WORKER_SHELL_ALLOW`、`PA_WORKER_DIR_ALLOW`、`PA_WORKER_HOST_ALLOW`、`PA_WORKER_OP_ALLOW`，逗号分隔，含义见“Worker CLI 参数”。 |
| `PA_WORKER_ALLOW_LOOPBACK` | 否 | 设为 `1` 才允许浏览器工具访问环回地址，默认 `0`。 |
| `PA_HTTP_BIND` / `PA_HTTP_PORT` | 否 | 宿主机发布地址和端口，默认 `127.0.0.1` / `8080`。 |
| `PA_CONFIG_DIR` | 否 | brain 的宿主机配置目录，默认 `./deploy/docker/config`，其中必须有 `config.toml`。 |

### 2. 首次启动 brain 并创建 pairing code

先只启动 brain，等它通过健康检查。管理界面没有 Worker 配对页面，配对码通过登录后的 HTTP API 创建：

```bash
docker compose up -d brain
docker compose ps brain                 # 等待 healthy
curl -fsS http://127.0.0.1:8080/api/v1/health   # {"status":"ok"}
```

下面的命令需要宿主机有 `curl` 和 `jq`，并且当前 shell 能读到 `.env`：

```bash
set -a
. ./.env
set +a
PA_URL=http://127.0.0.1:8080

# 登录：保存 pa_session / pa_csrf Cookie，并从响应取出 csrf_token。登录请求本身不需要 CSRF。
LOGIN=$(curl -fsS -c /tmp/pa.cookies -H 'Content-Type: application/json' \
  --data "$(jq -cn --arg p "$PA_AUTH_PASSWORD" '{password:$p}')" \
  "$PA_URL/api/v1/session")
CSRF=$(printf '%s' "$LOGIN" | jq -r .csrf_token)

# 创建一次性配对码（V1 当前实现 10 分钟内有效，明文只在这一次响应里出现；V2 目标默认 1 小时，见 ADR-042，尚未实现）。
PAIRING=$(curl -fsS -b /tmp/pa.cookies -H "X-CSRF-Token: $CSRF" \
  -H 'Content-Type: application/json' --data '{"name":"docker-worker"}' \
  "$PA_URL/api/v1/worker-pairings" | jq -r .code)
rm -f /tmp/pa.cookies

# 写入 .env，随后启动 worker。
printf '\nPA_WORKER_PAIRING_CODE=%s\n' "$PAIRING" >> .env
docker compose up -d
```

说明：

- pairing code 只在创建响应里出现一次，数据库只存哈希；过期或丢失就重新执行创建配对码的请求。
- 首次配对成功后，worker 把凭据写到 `worker-credentials` 卷里的 `/credentials/worker-credential.json`（JSON：`{"worker_id":"...","credential":"..."}`，worker 自行 chmod 0600）。后续启动优先使用该文件并发送空 pairing；`PA_WORKER_PAIRING_CODE` 不再需要，请从 `.env` 删除这一行（`sed -i '/^PA_WORKER_PAIRING_CODE=/d' .env`）。
- 既没有有效凭据文件、`PA_WORKER_PAIRING_CODE` 又为空时，worker 会报错退出；compose 的 `restart: unless-stopped` 会让它重试。先配置好配对码再启动 worker，或查看 `docker compose logs worker`。
- 凭据文件已存在但损坏时 worker 会报错，不会自动回退到 pairing code；此时修复卷或删除损坏文件后重新配对。
- 如果 `.env` 中密码含有 shell 特殊字符，不要用 `. ./.env` 的方式加载，请手工 `export PA_AUTH_PASSWORD=...`（或使用单引号）后执行上面两步请求。

也可以直接在浏览器打开 `http://127.0.0.1:8080/`，用 `PA_AUTH_PASSWORD` 登录；界面没有 worker 配对入口，创建配对码仍使用上面的 `POST /api/v1/worker-pairings`。

### 3. 验证和日常操作

```bash
docker compose ps
curl -fsS http://127.0.0.1:8080/api/v1/health
curl -fsS http://127.0.0.1:8080/api/v1/ready
docker compose logs -f brain worker
docker compose stop worker     # 只停 worker；brain 可继续提供 Web 和 API
docker compose up -d worker
```

- brain 提供 8080 的 HTTP 接口和静态管理界面，健康检查访问 `/api/v1/health`。
- worker 使用 `network_mode: "service:brain"` 共享 brain 的网络命名空间：它通过 `127.0.0.1:50051` 连接 gRPC，没有自己的 `ports`，因此 gRPC 不会暴露到容器外，也不需要 TLS。worker 仍使用自己的文件系统、PID 和 IPC 命名空间；`shm_size: "1g"` 供 Chromium 使用。
- 修改挂载的 `config.toml` 或 `.env` 后，用 `docker compose up -d --force-recreate` 重建容器使配置生效。不要只重启 brain：worker 共享 brain 的网络命名空间，brain 容器重建后 worker 也要一起重建。镜像本身没变时不需要 `build`。
- 更新代码后：`git pull`，然后 `docker compose up -d --build`。数据库和产物在 `pa-data` 卷中，worker 凭据在 `worker-credentials` 卷中，升级容器不会清空它们。
- 停止服务用 `docker compose down`，它保留所有命名卷。**不要**随意执行 `docker compose down -v`：它会删除 `pa-data`（数据库和产物）、`worker-credentials` 和 `worker-workspace`。
- 镜像内 `deploy/docker/config/config.toml` 是 `docker run` 的默认配置；compose 会用宿主机挂载目录覆盖 `/etc/personal-agent`。挂载的 `config.toml` 需要让容器内 uid 10001 可读；默认的 0644 即可。

卷（compose 项目名是 `personal-agent`）：

| 卷 | 容器路径 | 内容 |
| --- | --- | --- |
| `personal-agent_pa-data` | `/data` | `agent.db`、WAL/SHM、`artifacts/`、手工放在 `/data/backups/` 的备份 |
| `personal-agent_worker-credentials` | `/credentials` | worker 的 `worker-credential.json`（长期凭据，按机密保护） |
| `personal-agent_worker-workspace` | `/workspace` | worker 的 `--root` 工作目录，工具读写的文件 |

以上命名卷首次创建时会从镜像目录继承 `personal-agent`（uid/gid 10001）的属主。如果要改用宿主机目录 bind mount 挂载 `/data`、`/credentials` 或 `/workspace`，需要先在宿主机执行 `sudo chown -R 10001:10001 <目录>`（或改用匹配的用户），否则非 root 进程无法写入。

### 4. 对外暴露和 HTTPS

默认只把端口发布到宿主机 `127.0.0.1:8080`，推荐在宿主机同机放一层反向代理（Caddy、Nginx 等）终止 TLS 并转发到 `http://127.0.0.1:8080`。反向代理必须保留 Host/X-Forwarded 头，并限制请求体不超过 1 MB（与 API 上限一致）。部署到域名后把 `deploy/docker/config/config.toml` 的 `public_url` 改成外部 URL。认证始终由 `[auth] password_env = "PA_AUTH_PASSWORD"` 启用，不要通过改配置关闭认证再暴露公网。

如果确实要直接发布到其他地址，可在 `.env` 设置 `PA_HTTP_BIND=0.0.0.0`（或指定内网地址）。此时容器仍是明文 HTTP，请自行保证防火墙/内网边界，生产环境建议仍然使用 TLS 反向代理。

### 5. 独立运行 worker 容器

同一个 Dockerfile 的 `worker` 目标也可以单独 `docker run`，例如 worker 运行在另一台 Linux 主机；此时它不共享 brain 的网络命名空间，必须通过带 TLS 的 gRPC 连接 brain。先在 brain 所在主机把接线改为 TLS：brain 配置中设置 `grpc_bind = "0.0.0.0:50051"`、`tls_cert`、`tls_key`（非环回绑定没有 TLS 会被配置校验拒绝），把 50051 发布到受信任网络。当前 worker 客户端固定以 `localhost` 作为 TLS 域名校验（与 `--brain` 里写的主机名无关），所以 `tls_cert` 指向的证书必须包含 DNS SAN `localhost`；`--tls-ca` 指定签发它的 CA 证书。然后：

```bash
docker build --target worker -t personal-agent-worker:local .
docker volume create pa-worker-credentials
docker volume create pa-worker-workspace
docker run -d --name pa-worker --restart unless-stopped \
  -e PA_BRAIN_ADDR=brain.example.com:50051 \
  -e PA_WORKER_PAIRING_CODE="$PAIRING" \
  -e PA_WORKER_TLS_CA=/certs/ca.pem \
  -v "$PWD/ca.pem:/certs/ca.pem:ro" \
  -v pa-worker-credentials:/credentials \
  -v pa-worker-workspace:/workspace \
  personal-agent-worker:local
```

`PA_WORKER_TLS_CA` 是 `worker-entrypoint.sh` 识别的环境变量，对应 CLI 的 `--tls-ca <path>`。worker 主机还需要能解析和连通 brain 的 50051。首次配对成功后从容器环境去掉 `PA_WORKER_PAIRING_CODE`（`docker rm -f pa-worker` 后用同样的 `docker run` 但不再传 pairing 再创建，保留凭据卷）。不要让多个 worker 共享同一个凭据卷；每个 worker 单独配对、单独一个 `worker-credentials` 卷。`worker` 镜像已安装 Chromium 和 `fonts-liberation`，因此独立 worker 也带浏览器工具；`brain` 目标没有 Chromium。

> 验证状态：编写本机（Windows，未安装 Docker）时无法执行 `docker build` 或 `docker compose up`。Dockerfile、compose、入口脚本和配置只做了静态检查（路径/权限/脚本语法/Compose YAML），并未在本机实测构建或运行；首次在 Linux Docker 主机部署时请按上面步骤验证，发现问题请提交 issue。

## 配置检查

在宿主机直接运行时，二进制不在 `PATH` 里；systemd 安装路径是 `/opt/personal-agent/personal-agent`。所有命令都带 `PA_CONFIG`（compose 容器内已由镜像设置为 `/etc/personal-agent/config.toml`，可直接写 `personal-agent`）：

```bash
# systemd/手工安装
sudo env PA_CONFIG=/etc/personal-agent/config.toml /opt/personal-agent/personal-agent --check-config
sudo env PA_CONFIG=/etc/personal-agent/config.toml /opt/personal-agent/personal-agent --version

# Docker：把一次性容器加入 brain 的 compose 网络后执行；使用已挂载的配置
docker compose run --rm --no-deps --entrypoint /usr/local/bin/personal-agent brain --check-config
```

## 模型

`provider = "mock"` 不访问网络。`openai_compatible` 要求 `endpoint`、`model` 和 `secret_ref`。`secret_ref` 只是环境变量名；密钥放在同名环境变量里，不要写进 `config.toml`：

- Docker：把密钥写进仓库根目录的 `.env`（例如 `OPENAI_API_KEY=...`，compose 已把它传入 brain 容器），按需修改 `deploy/docker/config/config.toml` 的 `[model]`，然后 `docker compose up -d --force-recreate`。
- systemd：使用 `Environment=OPENAI_API_KEY=...` 或管理员控制的密钥文件注入 unit 的环境，再 `sudo systemctl restart personal-agent`。

## 备份

备份和恢复不启动 HTTP 服务。备份用 `VACUUM INTO` 写出 `agent.db`，复制 `artifacts/`，并写 `manifest.json`；不复制 WAL。目标目录不能放在产物目录里面，也不接受符号链接。没有 HTTP 备份接口。

### Docker

备份放到 `/data/backups/...`（它不在 `/data/artifacts` 内），然后把备份复制出卷保存：

```bash
STAMP=$(date +%Y%m%d-%H%M%S)
# compose 容器内 PA_CONFIG 已指向 /etc/personal-agent/config.toml
docker compose exec brain /usr/local/bin/personal-agent backup --dest "/data/backups/$STAMP"
docker compose cp "brain:/data/backups/$STAMP" "./pa-backup-$STAMP"
```

备份不需要停 worker；备份期间 brain 仍可服务。备份文件包含数据库和产物，可能含敏感数据，请限制权限。

### systemd / 手工安装

```bash
STAMP=$(date +%Y%m%d-%H%M%S)
sudo env PA_CONFIG=/etc/personal-agent/config.toml \
  /opt/personal-agent/personal-agent backup --dest "/var/backups/personal-agent/$STAMP"
```

`deploy/install.sh` 不会自动备份或清理旧备份，请自行用 cron/timer 调度并限制保留份数。

## 恢复

恢复要求目标数据库、WAL 和 SHM 都不存在，且产物目录为空或不存在。只复制数据库会丢产物，所以数据库和产物一起恢复。恢复前先停止 brain（以及 worker），并把现有数据库/产物移走留底。

### Docker

假设备份在 `/data/backups/2026-12-25-120000`（在 `pa-data` 卷中；如果是宿主机目录，先 `docker compose cp ./pa-backup-... brain:/data/backups/...` 复制进去）：

```bash
docker compose down                         # 保留命名卷，移除容器
# 移走现有数据库、WAL/SHM 和产物目录；文件不存在时跳过对应 mv，不要用通配符误删
docker compose run --rm --no-deps --entrypoint /bin/sh brain -c '
  set -eu
  [ ! -e /data/agent.db ] || mv /data/agent.db "/data/agent.db.before-restore-$(date +%s)"
  rm -f /data/agent.db-wal /data/agent.db-shm
  [ ! -e /data/artifacts ] || mv /data/artifacts "/data/artifacts.before-restore-$(date +%s)"
'
docker compose run --rm --no-deps --entrypoint /usr/local/bin/personal-agent brain \
  restore --from /data/backups/2026-12-25-120000
docker compose up -d
```

恢复完成后检查 `/api/v1/health` 和 `/api/v1/ready`。`worker-credentials` 卷不在 brain 备份里：如果备份早于 worker 配对，恢复后 worker 的旧凭据可能不在数据库里，需要删除 worker 凭据文件后重新配对。

### systemd / 手工安装

```bash
sudo systemctl stop personal-agent
# 移走现有数据库、WAL/SHM 和产物目录（备份到别处），再用绝对路径和 PA_CONFIG 恢复
sudo mv /var/lib/personal-agent/agent.db /var/lib/personal-agent/agent.db.before-restore
sudo rm -f /var/lib/personal-agent/agent.db-wal /var/lib/personal-agent/agent.db-shm
sudo mv /var/lib/personal-agent/artifacts /var/lib/personal-agent/artifacts.before-restore
sudo env PA_CONFIG=/etc/personal-agent/config.toml \
  /opt/personal-agent/personal-agent restore --from /var/backups/personal-agent/2026-12-25-120000
sudo systemctl start personal-agent
```

## 主密钥轮换

`rotate-master-key --env NEW_MASTER_KEY` 读取 `PA_CONFIG` 指向的配置，要求当前 `[secrets] master_key_env` 非空、新旧两个环境变量都已设置且各至少 16 个字符；命令只把配置里的环境变量名改成新名字并写一条审计，明文不写进配置或数据库。两个变量里应放同一个主密钥值，否则已有密文无法解密。改完后重启进程，并让新名字成为新的 `master_key_env` 所指向的值（可以删掉旧变量）。

### Docker

前提：`deploy/docker/config/config.toml` 的 `master_key_env` 已设为 `"PA_MASTER_KEY"` 并且 `PA_MASTER_KEY` 已设置；`.env` 里同时设置新的 `NEW_MASTER_KEY`（值与旧值相同）。`rotate-master-key` 会在配置同目录写临时文件再 rename，所以挂载的配置目录必须对容器内 uid 10001 可写（克隆后通常需要一次）：

```bash
sudo chown -R 10001:10001 deploy/docker/config
# .env 中设置 PA_MASTER_KEY 和 NEW_MASTER_KEY（两者值相同，至少 16 个字符）
docker compose run --rm --no-deps --entrypoint /usr/local/bin/personal-agent brain \
  rotate-master-key --env NEW_MASTER_KEY
docker compose up -d --force-recreate
# 确认 brain 使用新变量名启动后，从 .env 删除旧的 PA_MASTER_KEY；之后 NEW_MASTER_KEY 就是长期使用的新变量名
```

轮换后 `config.toml` 的 `master_key_env` 变成 `NEW_MASTER_KEY`，compose 已把 `.env` 里的 `NEW_MASTER_KEY` 传给 brain。若想使用其他变量名，需要在 `docker-compose.yml` 的 `brain.environment` 里显式增加对应的 `${名字:-}` 传递项（或改用 `env_file`/compose override）。

### systemd / 手工安装

假设当前配置指向 `PA_MASTER_KEY`，新名字是 `NEW_MASTER_KEY`，两个环境变量值相同：

```bash
sudo env PA_CONFIG=/etc/personal-agent/config.toml \
  PA_MASTER_KEY="$PA_MASTER_KEY" NEW_MASTER_KEY="$NEW_MASTER_KEY" \
  /opt/personal-agent/personal-agent rotate-master-key --env NEW_MASTER_KEY
sudo systemctl restart personal-agent
```

## 安装和升级（systemd，V1 可选备用；V2 目标中与 Docker 并列）

只有不使用 Docker 时才需要这一节。仓库同时提供 `deploy/install.sh`、`deploy/personal-agent.service` 和 `deploy/config.example.toml`。服务单元 `deploy/personal-agent.service` 使用 `/opt/personal-agent/personal-agent`、`Environment=PA_CONFIG=/etc/personal-agent/config.toml`、`WorkingDirectory=/var/lib/personal-agent`。

### 使用 install.sh

```bash
cargo build --release -p personal-agent
sudo ./deploy/install.sh             # 首次安装：写二进制/示例配置/unit，启用并启动（已运行则重启）
sudo ./deploy/install.sh --upgrade   # 升级：替换二进制并重启服务
```

行为说明：

- 安装到 `$PREFIX/opt/personal-agent`、`$PREFIX/etc/personal-agent`、`$PREFIX/var/lib/personal-agent`；`PREFIX` 为空时使用系统路径（`/opt`、`/etc`、`/var/lib`）。`--prefix DIR` 或 `PREFIX=DIR` 可改前缀，`BINARY` 可指向要安装的二进制（默认 `target/release/personal-agent`，不存在时报错退出）。
- 已有 `config.toml` 绝不覆盖；只有缺失时才从 `config.example.toml` 安装。`deploy/install.sh --upgrade` 同样只在配置缺失时补装，不会覆盖数据库、WAL、产物或已有配置；它会替换 `/opt/personal-agent/personal-agent`，缺失的 unit 也会补装。
- 只在未设置 `PREFIX`、未设置 `SKIP_SYSTEMCTL=1`、存在 `systemctl` 且 `/run/systemd/system` 存在（systemd 正在运行）时操作 systemd：先 `daemon-reload`，首次安装执行 `enable`，服务未运行则 `start`、已运行则 `restart`；`--upgrade` 执行 `restart`。任一 systemctl 步骤失败都会打印提示并以非零状态退出。
- 设置了 `PREFIX`、`SKIP_SYSTEMCTL=1`、没有 `systemctl` 或 systemd 未运行时，跳过 systemctl 并打印说明；脚本本身仍安装文件。在容器/非 systemd 环境请优先使用 Docker Compose。
- `deploy/install.sh` 只安装 brain 二进制；需要本机 systemd worker 时请自行用 supervisor/systemd 运行 `personal-agent-worker`，并传入下节的参数。

### 手工 systemd 安装（不覆盖已有配置）

`personal-agent` 不在 `PATH` 中，必须写绝对路径并用 `PA_CONFIG` 指向配置。示例配置默认 `password_env = ""`、监听 `127.0.0.1:8080`；要监听非环回地址，必须先配置 `[auth] password_env`。

```bash
cargo build --release -p personal-agent
sudo install -d /opt/personal-agent /etc/personal-agent /var/lib/personal-agent/artifacts
sudo install -m 0755 target/release/personal-agent /opt/personal-agent/personal-agent
if [ -e /etc/personal-agent/config.toml ]; then
  echo "保留已有 /etc/personal-agent/config.toml"
else
  sudo install -m 0640 deploy/config.example.toml /etc/personal-agent/config.toml
  echo "已安装示例配置：请先编辑 /etc/personal-agent/config.toml（认证、模型、public_url）"
fi
sudo install -m 0644 deploy/personal-agent.service /etc/systemd/system/personal-agent.service
sudo systemctl daemon-reload
sudo systemctl enable --now personal-agent
sudo systemctl status personal-agent --no-pager
sudo journalctl -u personal-agent -f
```

不要直接执行 `install -m 0640 deploy/config.example.toml /etc/personal-agent/config.toml` 覆盖已有配置；上面的条件判断或改用 `install -m 0640 deploy/config.example.toml /etc/personal-agent/config.toml.new` 人工比较合并。升级二进制后执行 `sudo systemctl restart personal-agent`；只替换二进制不会自动重启正在运行的进程。

若服务启动失败：`sudo env PA_CONFIG=/etc/personal-agent/config.toml /opt/personal-agent/personal-agent --check-config` 检查配置，或 `sudo systemctl status personal-agent` / `journalctl -u personal-agent` 查看原因。

## Worker CLI 参数

`personal-agent-worker` 镜像内位于 `/usr/local/bin/personal-agent-worker`，不在 `PATH` 中；Compose 通过 `deploy/docker/worker-entrypoint.sh` 组装下列参数。手工运行示意：

```bash
/usr/local/bin/personal-agent-worker \
  --brain 127.0.0.1:50051 --root /workspace \
  --credential-file /credentials/worker-credential.json \
  --browser-bin /usr/bin/chromium --heartbeat-interval-ms 15000
```

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `--brain <host:port>` | 无（必填） | brain 的 gRPC 地址。Compose 内是 `127.0.0.1:50051`。 |
| `--pairing <code>` | 空 | 一次性配对码；可省略或传空字符串。仅在没有有效 `--credential-file` 时需要。有一个有效的凭据文件时优先使用文件并发送空 pairing；两者都没有则报错。 |
| `--credential-file <path>` | 无 | 凭据 JSON 文件路径：`{"worker_id":"...","credential":"..."}`。首次配对成功后 worker 自动创建父目录、在父目录写临时文件后 rename 原子替换，并在 Unix 上 chmod 0600。文件损坏或不可读时直接报错，不回退 pairing。不传该参数时每次启动都要 pairing。 |
| `--root <dir>` | 无（必填） | 工具的工作根目录；相对目录（`--dir-allow`）以前缀相对它解析。 |
| `--heartbeat-interval-ms <ms>` | `15000` | 心跳间隔（毫秒），必须是正整数。brain 的 `offline_timeout_seconds` 默认 45 秒，心跳间隔必须明显小于它，否则会被判定离线。 |
| `--shell-allow <csv>` | 空 | 允许 `shell` 工具执行的程序名（不含路径），逗号分隔；空列表表示不允许任何 shell 命令。 |
| `--dir-allow <csv>` | 空 | 限制工具访问的目录前缀（相对 `--root`），逗号分隔；空列表表示不额外限制（仍限制在 `--root` 内）。 |
| `--host-allow <csv>` | 空 | 浏览器工具允许访问的主机名（精确、忽略大小写），逗号分隔；空列表表示不限制主机名，但仍做私网/环回检查。 |
| `--op-allow <csv>` | 空 | 允许的工具操作，逗号分隔：`echo`、`read`、`list`、`write`、`shell`、`browser`；空列表表示全部允许。 |
| `--allow-loopback` | 关闭 | 允许浏览器工具访问环回地址（默认拒绝）；在 Compose 中谨慎开启，因为 worker 与 brain 共享网络命名空间。 |
| `--browser-bin <path>` | `google-chrome` | Chromium/Chrome 可执行文件；Docker worker 镜像使用 `/usr/bin/chromium`，并已安装其运行依赖和 `fonts-liberation`。浏览器工具以 `--headless=new --no-sandbox ...` 无头方式启动，不需要桌面环境。 |
| `--tls-ca <path>` | 无 | 读取 PEM CA 并改用 TLS 连接 brain。当前客户端固定以 `localhost` 作为 TLS 域名校验（与 `--brain` 的主机名无关），所以 brain 的证书需要包含 DNS SAN `localhost`。仅独立 worker 跨主机连接带 TLS 的 brain 时需要。 |

worker 的 `--credential-file` 文件与 `worker-credentials` 卷属于长期机密：不要放进镜像、日志或 Git。轮换或吊销凭据使用 `POST /api/v1/workers/{id}/rotate-credential`、`POST /api/v1/workers/{id}/revoke`（需要已登录会话和 CSRF）：

- 轮换响应的 JSON 是 `{"worker_id":"...","credential":"..."}`，正好是凭据文件格式；把这个响应保存到 worker 的凭据文件（如 `docker compose exec -T worker sh -c 'cat > /credentials/worker-credential.json && chmod 600 /credentials/worker-credential.json' < new-credential.json`），再重启 worker。旧凭据立即失效，已建立的连接会在下一次心跳/任务通知时断开。
- 吊销后旧凭据永久失效；删除 worker 的凭据文件并重新创建 pairing code、重启 worker，会以同一个配对名称登记一个新的 Worker。
