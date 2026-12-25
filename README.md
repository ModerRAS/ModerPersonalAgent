# Personal Agent

用户自己控制的个人智能体运行平台。Cloud Brain 负责 Agent、对话、模型和持久化。Local Worker 主动连上 Cloud Brain，执行云端碰不到的本机工具。

当前仓库是一个 Rust 模块化单体，已经能创建 Agent、保存对话、用 Mock 模型完成执行，并在进程重启后保留历史。工具循环、任务、审批恢复、多 Agent 委派、记忆授权、反思、事件入口、调度、本地 Worker、单用户登录和 React 管理界面已经接入。Worker 可以在启用 TLS 后绑定非环回地址，并在本机执行文件、shell 和浏览器工具。产物可以显式共享。调度接受标准五段 cron，进程每秒做 Reconciliation。Outbox 可以把投递发到外部 HTTP。密钥只保存环境变量名。数据库和产物可以一起备份。

生产部署首选 **Docker Compose**：一个镜像包含 `personal-agent`（brain）和 `personal-agent-worker`，worker 与 brain 共享网络命名空间并通过内部 `127.0.0.1:50051` 连接 gRPC；数据库和产物放在 `/data` 持久化卷，worker 凭据放在独立卷。systemd 仅作为不使用 Docker 时的可选备用方案。

## 技术栈

Rust（edition 2021，`rust-version = 1.85`）、Tokio、Axum、Tonic、SQLite WAL、SQLx、React 19 + Vite 管理界面。管理界面的 `web/dist` 随仓库跟踪并由 API crate 编进二进制，运行时不依赖 Node。模型调用走统一网关，测试使用 Mock，不需要 API Key。编译 Worker 的 protobuf 需要本机有 `protoc`（Docker 构建阶段已安装）。

## 平台说明

项目的目标运行平台是 **Linux + Docker**；生产请使用仓库根目录的 `Dockerfile` / `docker-compose.yml`（见下文）。Rust 代码可在 Windows 上编译和运行用于开发，但 worker 的本机工具（浏览器可执行文件、文件权限、进程控制等）在 Windows 上存在平台差异，不保证与 Linux 行为一致。

## Docker 快速开始（推荐）

前置条件：Linux 主机，Docker Engine 与 Compose v2 可用（`docker compose version`）。构建镜像不需要宿主机安装 Rust、protoc 或 Node。

```bash
cp deploy/docker/.env.example .env
chmod 600 .env
# 编辑 .env，至少设置 PA_AUTH_PASSWORD（至少 8 个字符）

docker compose up -d brain            # 先只启动 brain，等待 healthy
curl -fsS http://127.0.0.1:8080/api/v1/health
```

worker 首次启动需要一次性配对码。管理界面没有配对页面，需用登录后的 API 创建（宿主机需要 `curl` 和 `jq`，完整命令见 [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md#2-首次启动-brain-并创建-pairing-code)）：先 `POST /api/v1/session` 登录拿到 `csrf_token`，再带会话 Cookie 和 `X-CSRF-Token` 调用 `POST /api/v1/worker-pairings`（body：`{"name":"docker-worker"}`），把响应中的 `code` 写入 `.env` 的 `PA_WORKER_PAIRING_CODE`，然后：

```bash
docker compose up -d
docker compose ps
docker compose logs -f brain worker
```

配对成功后凭据保存在 `worker-credentials` 卷的 `/credentials/worker-credential.json`（0600），之后可以从 `.env` 删除 `PA_WORKER_PAIRING_CODE`。管理界面在 `http://127.0.0.1:8080/`，用 `PA_AUTH_PASSWORD` 登录。compose 默认只把 8080 发布到宿主机 `127.0.0.1`；公网访问请放在带 TLS 的反向代理后，并把 `deploy/docker/config/config.toml` 的 `public_url` 改成外部 URL。默认模型是 Mock，接入真实模型与 `OPENAI_API_KEY` 的方法见部署文档。

> Docker 构建与 compose 流程在开发机（未安装 Docker）上只做了静态检查，尚未实际执行 `docker build` / `docker compose up`；首次部署请按 [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md) 验证。

## 开发

```bash
cargo test --workspace
cargo run -p personal-agent -- --check-config
cargo run -p personal-agent
```

管理界面源码在 `web/`，需要 Node.js `^20.19.0` 或 `>=22.12.0`（Vite 7 的要求）：

```bash
cd web
npm ci
npm run build        # 产物写入已跟踪的 web/dist，提交前必须重新构建并一并提交
```

GitHub Actions 在 push 和 pull_request 上执行 `cargo fmt --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo test --workspace`，并在 Node 24 下执行 `npm ci`、`npm run build`，校验 `web/dist` 与源码一致。不需要模型 API Key。

本地运行（非 Docker）默认监听 `127.0.0.1:8080`，配置文件是 `config/config.toml`，也可以用环境变量 `PA_CONFIG` 指向别的文件。浏览器打开 `http://127.0.0.1:8080/` 就是管理界面。要启用登录，把 `[auth] password_env` 设成环境变量名，并在该变量里放至少 8 个字符的密码。

健康检查：

```bash
curl http://127.0.0.1:8080/api/v1/health
```

创建对话并发送消息的接口见 [docs/API.md](docs/API.md)。

## 备份与恢复

备份和恢复不启动 HTTP 服务。安装到 systemd 路径后二进制不在 `PATH` 中，必须带 `PA_CONFIG` 并使用绝对路径：

```bash
PA_CONFIG=/etc/personal-agent/config.toml \
  /opt/personal-agent/personal-agent backup --dest /tmp/pa-backup
PA_CONFIG=/etc/personal-agent/config.toml \
  /opt/personal-agent/personal-agent restore --from /tmp/pa-backup
```

Docker 下的备份、恢复、主密钥轮换和 systemd 可选安装步骤都在 [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md)。`deploy/install.sh` 只是可选备用方案：`--upgrade` 替换二进制并在 systemd 可用时重启，不覆盖已有配置、数据库和产物；Docker 部署使用 `docker compose up -d --build`，不要运行安装脚本。

## 真实模型

把 `[model]` 改成 `openai_compatible`，填写 `endpoint`、`model` 和 `secret_ref`。`secret_ref` 是环境变量名，不是密钥本身。

```bash
export OPENAI_API_KEY=...
```

Docker 部署把 `OPENAI_API_KEY` 写进仓库根目录的 `.env`（compose 已传入 brain 容器），修改 `deploy/docker/config/config.toml` 后执行 `docker compose up -d --force-recreate`。没有配置真实密钥时，保持 `provider = "mock"`。

## 文档

- [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md)：Docker Compose 生产部署、worker 配对与 CLI 参数、备份/恢复/主密钥轮换，以及可选的 systemd 安装。
- [docs/API.md](docs/API.md)：HTTP API、认证和各资源接口。
- [docs/IMPLEMENTATION_STATUS.md](docs/IMPLEMENTATION_STATUS.md)：当前进度；架构约束和后续阶段在 `docs/` 与 `specs/personal-agent/`。

## 许可

GPL-3.0-only。见 [LICENSE](LICENSE)。
