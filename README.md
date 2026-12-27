# Personal Agent

> **当前状态（2026-12-27）：V2 尚未完成主链路替换；不设置 `PA_RUNTIME` 时当前可运行的完整程序仍是已冻结的 V1。**
> V2 已有独立内核库、实验性 `PA_RUNTIME=v2` HTTP 入口与离线运维子命令，但尚无 V1 等价的认证/Web/部署验收，不能把独立库或实验入口当作默认主链路已经切换。V1 的共享网络单 Compose、systemd 备用、内置 `local_browser`/浏览器工具、SQLite 内联消息与 FTS5、池化 Worker 都不是 V2 目标。

| 想知道 | 看 |
| --- | --- |
| 现在实际有什么、没有什么（权威状态） | [docs/V2_STATUS.md](docs/V2_STATUS.md) |
| V2 目标设计 | [specs/personal-agent/design.md](specs/personal-agent/design.md) 的 `# V2 目标设计` 章节 |
| 目标依据与新旧决策 | [docs/DECISIONS.md](docs/DECISIONS.md) 的 ADR-038～054 |
| V2 任务、需求与内核边界 | [specs/personal-agent/tasks.md](specs/personal-agent/tasks.md)、[requirements.md](specs/personal-agent/requirements.md)、[rust-port-contract.md](specs/personal-agent/rust-port-contract.md) |

## V2 目标与当前进度

- **数据与恢复**：Thread 历史改为追加式 JSONL，SQLite 只保留控制面；删除 `messages`/`message_parts`/FTS 与同步触发器；大对象内容寻址外置，SQLite 字段有界；恢复以已提交完整消息为界，外部副作用另记尝试和唯一终态，`unknown` 不自动重发（ADR-038～041、053）。
- **运行时与模型**：每 Thread 一个 Actor + Mailbox，单写者与持久 Run 驱动；PI 风格 Rust Agent Loop + 协议族 Provider 适配器；审批等待、租约与跨重启恢复由驱动层负责，不把内存 loop 当持久状态机（ADR-046、049～053）。
- **Worker 与选机**：Worker 是 Agent 显式选择的命名执行机器（`worker_id` 或 Agent 明确默认目标）；Brain 只向目标排队派发；单 Worker 同时一个 Job，忙时进入该 Worker 的持久 FIFO；不按空闲改派、不做负载均衡或自动故障转移；目标不可用明确失败，由 Agent 决定稍后重试或显式换机（ADR-054）。
- **Worker 协议与隔离**：`worker.toml` + `credentials.json` 的 `register`/`run`/`reset`；Brain 下发心跳/离线配置并经确认；TLS 校验证书链、有效期和主机名/SAN；两阶段 Job 握手；取消须终止整个 JobScope 并等待退出确认；Linux 每 Job cgroup v2、Windows 每 Job Job Object（ADR-042～044、054）。
- **工具与审批**：Worker 只提供 `local_fs`、`local_fs_write`、`local_shell`、`local_echo`；**没有 `local_browser`、`browser_bin`、`host_allow` 或浏览器环回豁免**；浏览器由 Agent 通过 shell/文件工具安装并运行，由 JobScope 统一清理，网络限制交给系统/容器策略；审批绑定 `worker_id`、规范化工作目录与参数、payload hash 和策略版本（ADR-048、054）。
- **部署与 CI**：Brain 与 Worker 部署在不同机器，各自独立镜像与 Compose；GHCR 发布 `linux/amd64`、`linux/arm64`；Worker 镜像不预装 Chromium；Docker 与 systemd（brain、worker）并列为一等部署方式；原生 Linux/Windows Worker；CI 用 buildx/QEMU 实际构建并做启动冒烟（ADR-043）。

以上均为目标，**当前默认主链路尚未替换，不能把目标当作已验收能力**。仓库已落地 `personal-agent-pi-ai`、`personal-agent-agent-loop`、`personal-agent-engine`、`personal-agent-worker-v2` 与 `personal-agent-v2-api`，并由同一 `personal-agent` 二进制通过实验性 `PA_RUNTIME=v2` 提供真实 HTTP 服务；离线 V2 备份/校验/恢复/GC 命令也已接入主二进制。各项真实测试、接线状态、安全边界与剩余工作（默认切换、V1 等价认证/Web、Worker 自动重连与主程序接入、维护写门禁、cgroup v2 与远端 CI 等）以 [docs/V2_STATUS.md](docs/V2_STATUS.md) 为唯一权威状态页。

## V1 现状（可运行，已冻结）

当前可运行的完整程序是 **V1**：单进程 Cloud Brain（`personal-agent`）加 gRPC Worker，已具备 Agent 对话、工具、任务、审批、委派、记忆、反思、事件与调度、本地 Worker、认证和 React 管理界面。**V1 已冻结：保留可运行现状，但不再作为 V2 的演进基线。**

在 `HEAD 0846cfb` 上审计实测：`cargo test --workspace` 为 **249 passed / 2 ignored**，`cargo fmt --check` 与 Clippy 通过；这是 V1 的基线，不是 V2 验收。V1 仍用 SQLite 内联消息 + FTS5、同步 runtime、池化 Worker、内置 `local_browser`，部署仍是共享网络单 Compose、systemd 作备用。V1 已知限制见 [docs/V2_STATUS.md](docs/V2_STATUS.md) 与 [docs/WORKER_PROTOCOL.md](docs/WORKER_PROTOCOL.md)。

## V1 现状运行说明（已冻结，非 V2 目标）

> 以下命令只用于运行或复现当前 V1。请勿把其中的单 Compose/共享网络、预装 Chromium 的 Worker 或 systemd 备用地位当成 V2 部署推荐或 V2 验收。

### 本地开发与运行（V1）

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

V1 的 GitHub Actions 在 push 和 pull_request 上执行 `cargo fmt --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo test --workspace`，并在 Node 24 下执行 `npm ci`、`npm run build`，校验 `web/dist` 与源码一致；不需要模型 API Key。

本地运行默认监听 `127.0.0.1:8080`，配置文件是 `config/config.toml`，也可以用环境变量 `PA_CONFIG` 指向别的文件。浏览器打开 `http://127.0.0.1:8080/` 是管理界面。要启用登录，把 `[auth] password_env` 设成环境变量名，并在该变量里放至少 8 个字符的密码。

健康检查：

```bash
curl http://127.0.0.1:8080/api/v1/health
```

创建对话并发送消息的接口见 [docs/API.md](docs/API.md)。技术栈是 Rust（edition 2021，`rust-version = 1.85`）、Tokio、Axum、Tonic、SQLite WAL、SQLx、React 19 + Vite；`web/dist` 由 API crate 编进二进制，运行时不依赖 Node。

### V1 Docker Compose 现状（非 V2 目标）

V1 的部署方式是 **Docker Compose**：一个镜像同时包含 `personal-agent`（brain）和 `personal-agent-worker`，worker 与 brain 共享网络命名空间并通过内部 `127.0.0.1:50051` 连接 gRPC；数据库和产物放在 `/data` 持久化卷，worker 凭据放在独立卷。systemd 在 V1 中只是不使用 Docker 时的可选备用。这些是 **V1 已实现行为**，与 V2 的两机独立镜像/独立 Compose 目标不同。

前置条件：Linux 主机，Docker Engine 与 Compose v2 可用（`docker compose version`）。构建镜像不需要宿主机安装 Rust、protoc 或 Node。

```bash
cp deploy/docker/.env.example .env
chmod 600 .env
# 编辑 .env，至少设置 PA_AUTH_PASSWORD（至少 8 个字符）

docker compose up -d brain            # 先只启动 brain，等待 healthy
curl -fsS http://127.0.0.1:8080/api/v1/health
```

worker 首次启动需要一次性配对码。管理界面没有配对页面，需用登录后的 API 创建（宿主机需要 `curl` 和 `jq`，完整命令见 [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md#2-首次启动-brain-并创建-pairing-code)）：先 `POST /api/v1/session` 登录拿到 `csrf_token`，再带会话 Cookie 和 `X-CSRF-Token` 调用 `POST /api/v1/worker-pairings`（body：`{"name":"docker-worker"}`），把响应中的 `code` 写入 `.env` 的 `PA_WORKER_PAIRING_CODE`。V1 当前配对码 10 分钟内有效；V2 目标是默认 1 小时过期（ADR-042），尚未实现。然后：

```bash
docker compose up -d
docker compose ps
docker compose logs -f brain worker
```

配对成功后凭据保存在 `worker-credentials` 卷的 `/credentials/worker-credential.json`（0600），之后可以从 `.env` 删除 `PA_WORKER_PAIRING_CODE`。管理界面在 `http://127.0.0.1:8080/`，用 `PA_AUTH_PASSWORD` 登录。compose 默认只把 8080 发布到宿主机 `127.0.0.1`；公网访问请放在带 TLS 的反向代理后，并把 `deploy/docker/config/config.toml` 的 `public_url` 改成外部 URL。默认模型是 Mock，接入真实模型与 `OPENAI_API_KEY` 的方法见部署文档。

> 在 V1 基线上，Docker 构建与 compose 流程在未安装 Docker 的开发机上只做了静态检查，尚未在该环境实际执行 `docker build` / `docker compose up`；首次运行请按 [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md) 验证。

### V1 备份与恢复

备份和恢复不启动 HTTP 服务。安装到 systemd 路径后二进制不在 `PATH` 中，必须带 `PA_CONFIG` 并使用绝对路径：

```bash
PA_CONFIG=/etc/personal-agent/config.toml \
  /opt/personal-agent/personal-agent backup --dest /tmp/pa-backup
PA_CONFIG=/etc/personal-agent/config.toml \
  /opt/personal-agent/personal-agent restore --from /tmp/pa-backup
```

V1 的备份、恢复、主密钥轮换和 systemd 可选安装步骤都在 [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md)。`deploy/install.sh` 在 V1 中只是可选备用方案：`--upgrade` 替换二进制并在 systemd 可用时重启，不覆盖已有配置、数据库和产物；V1 的 Docker 部署使用 `docker compose up -d --build`，不要运行安装脚本。V2 的部署/备份/恢复目标另见 V2 目标章节与设计文档，尚未实现。

### V1 真实模型

把 `[model]` 改成 `openai_compatible`，填写 `endpoint`、`model` 和 `secret_ref`。`secret_ref` 是环境变量名，不是密钥本身。

```bash
export OPENAI_API_KEY=...
```

V1 的 Docker 部署把 `OPENAI_API_KEY` 写进仓库根目录的 `.env`（compose 已传入 brain 容器），修改 `deploy/docker/config/config.toml` 后执行 `docker compose up -d --force-recreate`。没有配置真实密钥时，保持 `provider = "mock"`。V2 的 Provider 层目标见 design §8 与 ADR-050～053；`pi-ai` 的 OAuth 等能力尚未实现且未接线。

## 文档导航

- [docs/V2_STATUS.md](docs/V2_STATUS.md)：**权威当前状态页**（V1 现状、已落地未接线内核、V2 未开始模块、当前优先工作、明确不做）。
- [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md)：**V1 现状**部署说明，仅用于运行/复现 V1，不是 V2 部署目标。
- [docs/WORKER_PROTOCOL.md](docs/WORKER_PROTOCOL.md)：**V1 现状** gRPC 协议与已知差异；V2 目标见 design §3。
- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)、[docs/DATA_MODEL.md](docs/DATA_MODEL.md)：**V1 现状快照**，不是 V2 目标架构/数据模型。
- [docs/IMPLEMENTATION_STATUS.md](docs/IMPLEMENTATION_STATUS.md)、[docs/CHANGELOG.md](docs/CHANGELOG.md)、[docs/IMPLEMENTATION_PLAN.md](docs/IMPLEMENTATION_PLAN.md)、[docs/IMPLEMENTATION_PROMPT.md](docs/IMPLEMENTATION_PROMPT.md)：**V1 历史记录**，不代表 V2 进度或待办。
- [docs/API.md](docs/API.md)、[docs/SECURITY.md](docs/SECURITY.md)、[docs/TESTING.md](docs/TESTING.md)：**V1 现状**的 API、安全与测试口径；V2 目标见 design §5、§6、§8 与 ADR-044。
- [docs/DECISIONS.md](docs/DECISIONS.md)：ADR 记录；被取代的旧条目已标注。
- [specs/personal-agent/design.md](specs/personal-agent/design.md)、[requirements.md](specs/personal-agent/requirements.md)、[tasks.md](specs/personal-agent/tasks.md)、[rust-port-contract.md](specs/personal-agent/rust-port-contract.md)：V2 设计、需求、任务与 PI 内核契约。

## 许可

GPL-3.0-only。见 [LICENSE](LICENSE)。
