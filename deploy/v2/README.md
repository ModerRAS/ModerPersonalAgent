# Personal Agent V2 Brain / Worker 独立部署资产（实验性）

> **状态：实验性，不是生产硬化部署。** 本目录及根目录的 `Dockerfile.v2.*`、
> `docker-compose.v2.*.yml` 只提供可审查的独立部署骨架。本地交付环境（Windows）没有可用的 Docker CLI/daemon，
> 所以本地只做了静态校验和 Cargo 清单/编译检查，**本地未实际构建镜像、未实际启动容器、未执行 `docker compose up`，也没有启动任何 systemd unit**。
> 仓库 `.github/workflows/ci.yml` 的独立 `v2-container-smoke` job 已在真实 GitHub Actions run `52126436502`（提交 `ae9235a`，2026-12-27）**执行成功**（2m16s）：在 `ubuntu-latest` 的 Docker 29.4.2/overlayfs 上真实构建 Brain/Worker 镜像并完成元数据/内容/`--help`/只读 Brain 冒烟；随后用两个独立 Compose 项目真实 `config --quiet`、`up --no-build`、CPU 限额/只读/named volume/仅 loopback 发布检查，Worker 经 host loopback 注册 `worker_online`，SIGINT 后两容器 exit 0，去掉 Brain provisioning 配置并用同一卷重启后仍接受持久化 Worker 凭据（详见第 8 节）。本地未运行 Docker；Compose 只验证了这条内存/预置凭据注册与重启路径，**systemd、容器 TLS/mTLS、Worker 容器实际执行 Job、GHCR 多架构与完整部署验收仍未完成**。
> 详见[实际验证与未执行项](#8-实际验证与未执行项)。

对应节点实现与精确行为以 `crates/v2-node/README.md`、`crates/worker-v2/README.md` 和源码为准。
`crates/v2-node/README.md` 的 “Limitations & non-goals” 里“未提供 Docker/systemd”描述的是该 crate 自身；
本目录是新增的实验性适配资产，不改变该 crate 的 API，也不意味着它变成受支持的生产部署方式。

## 1. 范围、能力与明确缺口

新增内容（不修改现有 V1 `Dockerfile`、`docker-compose.yml`、`deploy/docker`、Rust 源码、
`Cargo.toml`、`Cargo.lock` 或 `docs/V2_STATUS.md`；`.github/workflows/ci.yml` 的既有 `test`/`web-dist` 保持不变，只追加独立的 `v2-container-smoke` job）：

| 路径 | 作用 |
| --- | --- |
| `Dockerfile.v2.brain` / `Dockerfile.v2.brain.dockerignore` | 只编译并安装 `personal-agent-v2-brain` 的多阶段镜像定义与 BuildKit 按 Dockerfile 生效的构建上下文 allowlist |
| `Dockerfile.v2.worker` / `Dockerfile.v2.worker.dockerignore` | 只编译并安装 `personal-agent-v2-worker` 的独立镜像定义与上下文 allowlist |
| `docker-compose.v2.brain.yml` | 只含 Brain 的独立 Compose 项目（只读根、持久卷、loopback 发布） |
| `docker-compose.v2.worker.yml` | 只含 Worker 的独立 Compose 项目（显式 URL、Linux host 网络、只读根、无持久卷） |
| `deploy/v2/brain.env.example`、`deploy/v2/worker.env.example` | 仅含真实 `v2-node` 环境变量名的示例配置 |
| `deploy/v2/systemd/personal-agent-v2-brain.service`、`deploy/v2/systemd/personal-agent-v2-worker.service` | 并列的原生 systemd 安装方式（不是容器内入口的替代品） |
| `deploy/v2/systemd/personal-agent-v2-worker.service.d/10-cgroup-delegation.conf.example` | 可选的 Worker cgroup v2 委派示例，未启用、未实测 |
| `deploy/v2/secrets/.gitkeep`、`deploy/v2/.gitignore` | TLS PEM 目录占位；忽略生成的环境文件和密钥文件 |
| `scripts/verify_v2_deploy_assets.py` | Python 标准库静态校验脚本（不装依赖、不联网、不构建） |
| `scripts/smoke_v2_images.sh` | CI 构建后的镜像元数据/内容/`--help`/Brain 只读容器冒烟脚本；本地无 Docker 只做静态/模拟演练，已在真实 run `52119849673` 执行通过 |
| `scripts/smoke_v2_compose.sh` | CI 中复用已构建镜像，真实执行两份独立 Compose、持久卷重启和 Worker 注册的冒烟脚本；本地无 Docker 只做 `bash -n`/fake-docker 演练，已在真实 run `52126436502` 通过 |

### 能做什么

* Brain：监听 gRPC、可选 TLS/mTLS、可选 durable SQLite；Worker：出站连接 Brain，注册后执行被派发的命令，断开时有界重连。
* 两个容器镜像互相独立：Brain 镜像不含 `personal-agent-v2-worker`，Worker 镜像不含 `personal-agent-v2-brain`；两者都不安装 Chromium；最终层只有对应二进制、`ca-certificates`、`tini` 和 Debian slim 基础系统。
* 两个 Compose 文件是**两个独立项目、没有共享网络**，不要把文件合并，也不要给 Worker 添加指向 Brain 的 Compose 服务名/默认 URL。
* 原生 systemd 与容器是并列替代方案，二选一；systemd unit 不用于容器内部。

### 明确不能做什么

* **没有 admin API、HTTP/Web、指标或健康检查端点（no admin API）。** `personal-agent-v2-node` 的独立 Brain 二进制不能从外部 enqueue 作业，也没有 CLI 提交作业；只有持有 `BrainGrpcHandle` 的嵌入进程（例如 `crates/v2-node/tests` 中的用法）才能提交。Worker 注册后只是等待 Brain 派发，**不存在隐式空闲调度/自动扩缩容/任务轮询**。只启动这两个节点不会产生可执行的业务作业。
* **没有 pairing/admin 管理流程或接口可编造。** 配对码/预置凭据只能通过 Brain 启动时的环境变量配置；没有 HTTP 管理 API 来创建、列出、撤销配对码或凭据。不能把这个缺口包装成“管理后台”。
* **没有 Worker 任务账号或凭据隔离。** 实际 `worker-v2` 以 Worker 自身 UID 运行 Job，没有独立低权限任务用户/token、allowlist 或资源限额。任何被派发的 Job 都应与 Worker 同等可信；详见[凭据与内存/进程边界](#44-凭据配对与内存进程边界)。
* **没有生产级高可用、热重载、度量、审计或强孤儿恢复。** 只有 `v2-node` README 已记录的行为与限制。

## 2. 真实环境变量（不要发明 `_FILE` 或 CLI flag）

两个二进制只接受 `--help` / `-h`，其余参数一律被拒绝；所有配置来自环境变量。
Worker 已支持 `PA_V2_WORKER_CREDENTIAL_FILE` 持久化配对签发的凭据；Brain 的配对码/预置凭据仍只能通过环境变量传入，TLS 证书/密钥使用文件路径变量。
以下变量名已由校验脚本与 `crates/v2-node/src/lib.rs` 交叉核对。

### Brain

| 变量 | 说明 |
| --- | --- |
| `PA_V2_BRAIN_BIND` | 默认 `127.0.0.1:50071`。Compose 内设为 `0.0.0.0:50071` 才能被 Docker 端口发布命中；该 Compose 只把宿主端口发布在 `127.0.0.1`。systemd 默认固定回环。 |
| `PA_V2_BRAIN_DB` | SQLite 文件路径；设置即 durable 模式，重启重开；未设置为纯内存。Compose 设 `/data/brain.sqlite3`，systemd 设 `/var/lib/personal-agent-v2-brain/brain.sqlite3`。 |
| `PA_V2_BRAIN_PAIRING_CODE` | 一次性配对码（可选）。消耗状态在 durable DB 中持久化。 |
| `PA_V2_BRAIN_PAIRING_WORKER` | 与配对码绑定的 worker id；有配对码时默认 `worker-1`，无配对码时设置会被拒绝。 |
| `PA_V2_BRAIN_WORKER_ID` / `PA_V2_BRAIN_WORKER_CREDENTIAL` | 预置 worker id 与长期凭据，必须成对设置。可与配对码同时配置。 |
| `PA_V2_BRAIN_TLS_CERT_FILE` / `PA_V2_BRAIN_TLS_KEY_FILE` | 服务端证书链（叶证书在前）与匹配私钥路径，必须成对。 |
| `PA_V2_BRAIN_TLS_CLIENT_CA_FILE` | 可选客户端 CA；设置后要求 Worker 双向 TLS（mTLS）。 |

### Worker

| 变量 | 说明 |
| --- | --- |
| `PA_V2_WORKER_BRAIN_URL` | **必填**，`http://` 或 `https://` 开头。部署资产没有默认值，Compose 也没有从服务名推导；必须显式写在 `deploy/v2/worker.env`。 |
| `PA_V2_WORKER_INSTANCE_ID` | 可选；注册时上报的实例 id，默认 `<hostname>-pid<pid>`。 |
| `PA_V2_WORKER_PAIRING_CODE` | 一次性配对码；与 `PA_V2_WORKER_CREDENTIAL` 互斥。 |
| `PA_V2_WORKER_ID` | 配对时可选请求 id（须与 Brain 绑定 id 相符）；预置凭据模式必填。 |
| `PA_V2_WORKER_CREDENTIAL` | 预置长期凭据；需要 `PA_V2_WORKER_ID`，与配对码互斥。 |
| `PA_V2_WORKER_CREDENTIAL_FILE` | Worker 凭据文件路径。带配对码时首次握手后原子写入 `{worker_id, credential}`（Unix 0600）并在重启后复用；不带配对码时必须已存在并同时提供 worker id 与凭据。与 `PA_V2_WORKER_CREDENTIAL` 互斥；文件内容/路径不回显。 |
| `PA_V2_WORKER_RECONNECT_INITIAL_MS` / `PA_V2_WORKER_RECONNECT_MAX_MS` / `PA_V2_WORKER_RECONNECT_MAX_ATTEMPTS` | 可选重连退避与最大连续尝试次数；边界见 `crates/v2-node/README.md`。 |
| `PA_V2_WORKER_TLS_CA_FILE` | `https://` 时必填的 CA PEM 路径；`http://` 时不应设置。 |
| `PA_V2_WORKER_TLS_DOMAIN` | 可选，覆盖用于校验 Brain 证书的主机名。 |
| `PA_V2_WORKER_TLS_CLIENT_CERT_FILE` / `PA_V2_WORKER_TLS_CLIENT_KEY_FILE` | 可选 mTLS 客户端证书链与匹配私钥，必须成对。 |
| `PA_WORKER_CGROUP_ROOT` | 由 `worker-v2` 直接读取（不是 `v2-node` 自己的 `PA_V2_*` 解析器），指定可写、已委派的 cgroup v2 根。仅在真正委派后设置；详见[第 6 节](#6-worker-job-cgroup-v2-与隔离边界)。 |

日志只输出到 stdout/stderr（ready/worker_online/worker_offline/stopped 等安全行）；不包含配对码、凭据、证书/私钥内容或原始 Brain URL。

## 3. 镜像设计

* 两者都是多阶段构建：`rust:1-bookworm` 编译 → `debian:bookworm-slim` 运行。`rust:1-bookworm` 是仓库根 Dockerfile 已在用的官方浮动 tag，本次无法实际拉取验证其它更具体 tag，因此不声称 Rust 版本已锁定（未用 digest 固定）；`debian:bookworm-slim` 同样是 bookworm 系列浮动 tag。需要 BuildKit（`# syntax=docker/dockerfile:1`、cache mount、按 Dockerfile 命名的 ignore 文件）。
* 构建上下文 ignore 使用 Docker/BuildKit 的按 Dockerfile 命名约定：`Dockerfile.v2.brain.dockerignore` / `Dockerfile.v2.worker.dockerignore` 会随各自 `-f` 自动生效；没有单独的 `.dockerignore.v2`（Docker 不会自动加载该名字）。不识别该约定的旧 builder 需改用 BuildKit/buildx。
* 构建上下文 allowlist 只放行 `Cargo.toml`、`Cargo.lock`、`rust-toolchain.toml` 与各 workspace member 的 crate 源（`crates/`，排除 `tests/`、`*.md`、`.gitignore` 及所有 VCS/web/deploy/文档等无关文件）。之所以不裁掉其它 crate，是因为 `Cargo.lock` 覆盖整个 workspace，只拷两个 crate 时 `cargo build --locked` 会因锁文件需更新而失败（已实测；`--no-deps` metadata 通过并不代表 `--locked` 构建通过）。因此保持清单与锁文件原样，只用 `cargo build --release --locked -p personal-agent-v2-node --bin <对应角色>` 选择构建一个二进制；不编译其它 workspace crate。
* 仓库 `rust-toolchain.toml` 写的是 `channel = "stable"`；builder 在拷贝后删除该文件，避免 rustup 再下载一个浮动 stable，而是使用 `RUST_IMAGE` 镜像内置的工具链；但 `rust:1-bookworm` 本身是浮动 tag（无 digest），所以这只是减少漂移、不是可复现的版本锁定。运行镜像只安装 `ca-certificates`、`tini`；不安装 curl/wget/Chromium/Rust 工具链（Debian slim 自带基础 `/bin/sh`/coreutils）。Brain 固定以 UID/GID `10001:10001` 运行，数据目录 `/data`；Worker 固定以 `10002:10002` 运行，工作目录 `/workspace`。
* `ENTRYPOINT` 为 exec 形式 `tini -g -- /usr/local/bin/personal-agent-v2-<role>`；`STOPSIGNAL SIGINT`，因为二进制用 `tokio::signal::ctrl_c()` 处理优雅退出，直接发 SIGTERM 不会走该路径。Tini 作为 PID 1 转发信号和回收子进程。
* 本地交付环境只对这些定义做了静态检查；CI job `v2-container-smoke` 已在真实 run `52119849673` 构建镜像并完成最小运行冒烟，本地没有 Docker 因而未在本地重跑（见第 8 节）。

## 4. 容器部署（Linux，Docker Compose v2）

### 4.1 Brain

```bash
cp deploy/v2/brain.env.example deploy/v2/brain.env   # 编辑凭据/TLS，不要提交
chmod 600 deploy/v2/brain.env
mkdir -p deploy/v2/secrets                           # 可选 TLS PEM（git 忽略）
docker compose -f docker-compose.v2.brain.yml up -d --build
docker compose -f docker-compose.v2.brain.yml logs -f brain
```

* Brain 内部 `PA_V2_BRAIN_BIND=0.0.0.0:50071` 是 Docker 端口发布所必需；宿主只发布 `127.0.0.1:${PA_V2_BRAIN_HOST_PORT:-50071} -> 50071/tcp`。不要把宿主绑定改成 `0.0.0.0` 而不加 TLS、防火墙和访问控制。
* `read_only: true`；可写位置只有 named volume `personal-agent-v2-brain-data` 挂载的 `/data`（SQLite/wal/shm 与持久状态）和 16 MiB 的 `/tmp` tmpfs。`cap_drop: [ALL]`、`no-new-privileges:true`、无 `privileged`、无宿主网络。
* `PA_V2_BRAIN_DB=/data/brain.sqlite3` 使 Compose 部署默认 durable；不要把 DB 指到 tmpfs 或只读根。若要 bind mount 替代 named volume，宿主目录须可由 UID/GID `10001:10001` 写入（例如 `chown 10001:10001`）。
* `brain.env.example` 的认证/TLS 行默认全部是注释；启动前必须至少启用配对码或预置凭据之一（并设置凭据值），否则 Brain 会以无认证、仅回环监听的试验状态启动，只适合一次性本地验证。
* 新 named volume 通常继承镜像内 `/data` 的属主 `10001:10001`；本次未实际运行验证。若你的 Docker 创建出的卷是 root 属主导致 SQLite 无法创建，先停容器、用一次性 root 容器 `chown 10001:10001` 该卷，或改用属主正确的 bind mount。
* 启动后正常会打印 `personal-agent-v2-brain: ready addr=... mode=durable tls=none|tls|mtls pairing=<bool> provisioned_credential=<bool>`；没有 HTTP 健康端点，不能把“进程存活”当成端到端作业就绪。
* TLS PEM 放在 `deploy/v2/secrets/`（只读挂到 `/run/secrets`），并在 `brain.env` 中用 `/run/secrets/<file>` 路径引用；文件须对容器内 UID/GID 10001 可读，私钥权限收紧（如 `0440 root:10001`，或同组可读）。
* 停止：`docker compose -f docker-compose.v2.brain.yml stop brain`（经 `STOPSIGNAL SIGINT` 走优雅关闭）。`down` 保留 named volume；`down -v` 或 `docker volume rm personal-agent-v2-brain-data` 会永久删除 Brain 状态。
* 备份/恢复：先 `stop brain`，备份整个 `/data` 卷（包含 SQLite、WAL/SHM 和任何 artifacts），不要只拷裸 `.sqlite3` 而漏掉 WAL；恢复时把完整内容放回空卷并保持属主 UID 10001；备份包含凭据校验器等状态，应按密钥材料保护。

### 4.2 Worker

```bash
cp deploy/v2/worker.env.example deploy/v2/worker.env   # 显式设置 URL 与认证模式
chmod 600 deploy/v2/worker.env
docker compose -f docker-compose.v2.worker.yml up -d --build
docker compose -f docker-compose.v2.worker.yml logs -f worker
```

* 独立项目 `personal-agent-v2-worker`，只有一个 `worker` 服务；没有 `depends_on` Brain、没有共享网络、没有从 `brain` 服务名推导 URL。`PA_V2_WORKER_BRAIN_URL` 必须由你在 `worker.env` 显式设置（示例的 `http://127.0.0.1:50071` 是同机 Linux 试验值；远端 Brain 改成真实 `https://` URL）。
* 默认 `network_mode: host`（Linux）且 Worker 不监听入站端口；这样同机 Linux 上可访问 Brain 发布到宿主 `127.0.0.1:50071` 的端口。Docker Desktop（Windows/macOS）默认不启用 host networking，这类环境请用原生/systemd Worker，或另写显式 URL 的网络方案并自行验证；不要把 host-gateway 与仅回环发布的端口硬凑。
* `read_only: true`；不挂任何持久卷；仅 `/tmp`（64 MiB）和 `/workspace`（256 MiB，`mode=1777`）两个 tmpfs 可写，`noexec,nosuid,nodev`。Job 默认继承 cwd `/workspace`，所以**输出在容器停止后丢失**。若作业需要执行写入工作区的二进制或需要持久工作区，请显式挂载并调整 `noexec`/属主（UID/GID `10002:10002`）；持久工作区等于允许 Job 落盘，不再是“Worker 不落盘”的默认姿态。
* 镜像只有 Debian slim 的 `/bin/sh`、基础 coreutils 和 CA/tini；没有 Chromium、编译器、git、python 等工具。需要额外工具请自行派生镜像并承担相应风险。
* `restart: on-failure`：网络暂时中断由 Worker 内部退避重连；永久性配置/凭据拒绝会让进程非零退出，可能被重启策略反复拉起，应看日志修正而不是当成自动恢复。停止：`docker compose -f docker-compose.v2.worker.yml stop worker`（SIGINT 优雅退出）。`down -v` 不涉及 Brain 数据（不同项目）。
* 不要把 `docker-compose.v2.brain.yml` 与 `docker-compose.v2.worker.yml` 合并并使用同一网络来“省事”；那会违背“显式 URL、独立 host”的设计目标。

### 4.3 TLS

* 回环/本机实验可暂用 `http://`；**跨不受信任网络必须用 `https://` + CA/mTLS**。明文 HTTP 会暴露凭据与作业内容。
* Brain：`PA_V2_BRAIN_TLS_CERT_FILE` + `PA_V2_BRAIN_TLS_KEY_FILE`；要 mTLS 再加 `PA_V2_BRAIN_TLS_CLIENT_CA_FILE`。三个变量都是文件路径，无内联 PEM 变量。
* Worker：URL 为 `https://` 时必须 `PA_V2_WORKER_TLS_CA_FILE`；默认按 URL 主机名校验证书，可用 `PA_V2_WORKER_TLS_DOMAIN` 指定证书中的名字。mTLS 用 `PA_V2_WORKER_TLS_CLIENT_CERT_FILE` + `PA_V2_WORKER_TLS_CLIENT_KEY_FILE`。
* 证书必须包含客户端实际连接的主机名/IP SAN。TLS 材料只在启动配置时读取，轮换后需重启 Brain/Worker；没有热重载、自动轮换或证书持久化。同步轮换时先用预置凭据并安排好重启顺序。

### 4.4 凭据、配对与内存/进程边界

* Brain 侧可在启动时同时配置配对码与预置凭据；配对码一次性，durable 模式下消耗状态写入 SQLite。Brain 只存 SHA-256 校验器，不存明文凭据；配对换得的长期凭据由 OS 随机数（`getrandom`，32 字节 hex）生成，不再使用确定性推导。配对码仍由嵌入配置提供，没有过期 TTL、限流或吊销管理 API。
* Worker 可用两种认证之一：配对码，或预置凭据（`PA_V2_WORKER_ID` + `PA_V2_WORKER_CREDENTIAL`）。默认配对换得的长期凭据只在 Worker 内存中；若设置 `PA_V2_WORKER_CREDENTIAL_FILE`，首次配对后会原子写入该文件并在重启后复用。未配置文件时，重启后的 Worker 需要另一个未消费的配对码，或改用预置凭据。可重启的服务建议用预置凭据或凭据文件（示例中已说明）。不要同时设置两种认证。
* 无论 `env_file` 还是 Compose `environment`，值最终都会出现在 Worker 进程环境和容器配置中（Docker daemon/root 可 `docker inspect`，宿主 root 可信）。systemd 的 `EnvironmentFile` 用 `0600` 保护静态文件，但值仍进入服务进程环境；系统的 root/管理员始终在信任边界内。TLS 私钥只作为文件挂载/读取，同样要收紧权限。
* **Job 不是独立的低权限主体。** 默认情况下 Worker 启动的 Job 继承 Worker 环境（包括 `PA_V2_WORKER_CREDENTIAL` 等）。调度方可在 job 的 `arguments_json` 里放 `"clear_env": true` 并只传必要环境来降低直接继承；但 Job 仍以同一个 Worker UID 运行，Linux 同 UID 进程仍可读 `/proc/<worker-pid>/environ` 等，cgroup 隔离也不改变这一点。**不要把不可信代码交给当前 Worker 执行；这些部署资产不提供 Worker 与 Job 之间的凭据隔离。**
* Worker 只有在显式设置 `PA_V2_WORKER_CREDENTIAL_FILE` 时才写凭据文件（文件应放在受保护持久卷并限制权限）；Job 仍可以按自己的行为写 `/workspace`、`/tmp` 或它有权写的任何位置；默认 Compose 用 tmpfs 让容器内位置不持久，不能阻止 Job 通过显式挂载/网络外传。

## 5. systemd 原生部署（Linux）

与容器并列的原生方式；要求 Linux + systemd，使用与容器镜像中相同名字的真实二进制。下面命令假定以仓库根目录为 cwd、目标架构二进制已通过 `cargo build --release --locked -p personal-agent-v2-node --bin personal-agent-v2-brain --bin personal-agent-v2-worker` 生成；不要求 Docker。

```bash
sudo useradd --system --user-group --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin personal-agent-v2-brain
sudo useradd --system --user-group --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin personal-agent-v2-worker
sudo install -m 0755 target/release/personal-agent-v2-brain target/release/personal-agent-v2-worker /usr/local/bin/
sudo install -d -m 0755 /etc/personal-agent-v2
sudo install -m 0600 deploy/v2/brain.env.example /etc/personal-agent-v2/brain.env
sudo install -m 0600 deploy/v2/worker.env.example /etc/personal-agent-v2/worker.env
# 编辑 /etc/personal-agent-v2/brain.env 与 worker.env：worker.env 必须显式设 BRAIN_URL；
# systemd 的 TLS 路径用 /etc/personal-agent-v2/tls/...（不是容器里的 /run/secrets）。
sudo install -m 0644 deploy/v2/systemd/personal-agent-v2-brain.service deploy/v2/systemd/personal-agent-v2-worker.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now personal-agent-v2-brain.service personal-agent-v2-worker.service
```

* 两个 unit 是并列的独立服务，使用各自用户/组。Brain `ExecStart=/usr/local/bin/personal-agent-v2-brain`，Worker `ExecStart=/usr/local/bin/personal-agent-v2-worker`，均不附加任何不存在的 CLI flag；配置只来自 `/etc/personal-agent-v2/brain.env` / `worker.env`（`EnvironmentFile=` 缺失时启动失败）。
* Brain unit 显式设置 `PA_V2_BRAIN_BIND=127.0.0.1:50071` 与 `PA_V2_BRAIN_DB=/var/lib/personal-agent-v2-brain/brain.sqlite3`，`StateDirectory=personal-agent-v2-brain` 且 `ReadWritePaths=/var/lib/personal-agent-v2-brain`（**唯一持久可写路径**）。要监听远程须自行 drop-in 并同时配置 TLS、mTLS、防火墙。
* Worker unit 不设置 `PA_V2_WORKER_BRAIN_URL`（只接受 `worker.env` 中显式的值），没有 `StateDirectory`/`ReadWritePaths`；`RuntimeDirectory=personal-agent-v2-worker` 提供 `/run/personal-agent-v2-worker` 临时 cwd（重启/停止即失，`RuntimeDirectoryMode=0700`），`PrivateTmp=yes` 提供私有 `/tmp`。需要持久工作区时用 drop-in 自行设置 `WorkingDirectory=` 和 `ReadWritePaths=` 指向你准备好的目录并确认属主。
* 两者都设置 `Restart=on-failure`、`RestartSec=5`（含 StartLimit）、`NoNewPrivileges=yes`、`ProtectSystem=strict`、`ProtectHome=yes`、`PrivateTmp=yes`、`PrivateDevices=yes`、无 capability、`UMask=0077`、`KillSignal=SIGINT`（`tokio` 的 ctrl_c 优雅路径）、`KillMode=mixed`；Brain `TimeoutStopSec=30`，Worker `45`。unit 中的 key 由静态脚本按允许列表核对，避免不存在的配置项。
* 启动/状态/日志：`systemctl status personal-agent-v2-brain personal-agent-v2-worker`；`journalctl -u personal-agent-v2-brain -f`；`journalctl -u personal-agent-v2-worker -f`。没有健康检查 API；`active` 不等于端到端可用。
* 停止与回滚（保留 Brain 数据）：`sudo systemctl disable --now personal-agent-v2-worker.service personal-agent-v2-brain.service`；确认停止后删除 `/etc/systemd/system/personal-agent-v2-*.service`、`/etc/personal-agent-v2/` 下环境文件与 TLS 文件，按需删除 `/usr/local/bin/personal-agent-v2-*` 和两个系统用户，然后 `sudo systemctl daemon-reload`。Brain 数据在 `/var/lib/personal-agent-v2-brain`，**回滚不会自动删除**；先备份再显式 `sudo rm -rf /var/lib/personal-agent-v2-brain`。Docker 回滚同理：`down` 保留 `personal-agent-v2-brain-data` 卷，确认不再需要卷后才显式删除。

## 6. Worker Job cgroup v2 与隔离边界

`worker-v2` 在 Linux 上会探测是否能用 cgroup v2：需要 Linux 5.14+（`cgroup.kill`）、统一 cgroup2 层级、绝对路径的已委派且可写根（`PA_WORKER_CGROUP_ROOT`，未设时自动取 `/proc/self/mountinfo` 的 cgroup2 挂载），并且能创建子 cgroup、迁移进程（要能写目标 `cgroup.procs` 以及与调用者当前 cgroup 的共同祖先的 `cgroup.procs`）。成功时每个 Job attempt 在 `pa-w-*` 子 cgroup 中运行，取消/自然退出用 `cgroup.kill` 并确认 `populated 0`。

* **默认是降级，不是隔离。** 容器默认没有宿主 cgroup 写权限，systemd unit 默认 `ProtectControlGroups=yes`；探测失败时 `worker-v2` 向 stderr 打警告并回退到 process-group 隔离（`setsid`/double-fork 后代可能逃逸，**不是 cgroup 隔离**）。这些资产从不使用 `privileged: true` 或 `cgroup: host` 来冒充 cgroup 隔离；请把降级当作受支持的受限模式并向调用方说明。
* **原生 systemd 可选 cgroup 委派：** 复制 `deploy/v2/systemd/personal-agent-v2-worker.service.d/10-cgroup-delegation.conf.example` 到 `/etc/systemd/system/personal-agent-v2-worker.service.d/10-cgroup-delegation.conf` 后 reload/restart。示例使用 `Delegate=yes`（systemd 在 `User=` 下把 unit cgroup 子树交给该用户）和 `ProtectControlGroups=no`（否则 `/sys/fs/cgroup` 对 unit 只读），并把 `PA_WORKER_CGROUP_ROOT` 指向默认 system unit cgroup 路径；请用 `systemctl show -p ControlGroup personal-agent-v2-worker.service` 核对实际路径，把 `/sys/fs/cgroup` 前缀拼上。该示例**本次未在真实 systemd/cgroup 环境执行**；启用后必须确认 Worker 日志中没有 fallback 警告，并在 Job 运行时检查 `/proc/<job-pid>/cgroup` 位于 `pa-w-*`。若探测失败会自动回退，不会假装成功。
* **容器内 cgroup：** 如确实需要，须由宿主管理员先为 UID `10002` 准备一个专用的已委派 cgroup v2 子树（例如用宿主 systemd 的 `Delegate=yes` scope/unit），再把该专属子树（不是整个可写宿主 cgroup 根）以读写方式挂进容器，并保证 Worker 当前 cgroup 位于该委派子树内（例如宿主 cgroupns + cgroup parent 的受控组合），最后把 `PA_WORKER_CGROUP_ROOT` 设为容器内对应路径。默认 Compose 未提供这一主机相关配置，因为不同发行版/slice 路径不同；这也是未实测项。**不要用 `privileged: true` 代替委派。**
* cgroup 只覆盖进程生命周期遏制，不等于 Job 资源限额：`worker-v2` 不会启用控制器或设置 CPU/内存限额，也不会切换专用任务账号。需要限额时由宿主管理员在委派子树/父级上配置 cgroup 控制器；它不是凭据或权限隔离（见 4.4）。

## 7. 可观测性、持久化与其它边界

* Brain：durable SQLite 存在 named volume/`StateDirectory` 中；单进程单机，没有复制、HA、备份自动调度。stdout 事件行是唯一内建状态输出；没有 `/healthz`、metrics 或 admin enqueue。
* Worker：默认没有持久卷且不写凭据；显式启用 `PA_V2_WORKER_CREDENTIAL_FILE` 时必须为凭据提供受限持久卷（systemd 示例使用 `StateDirectory`）。tmpfs/runtime 输出易失；没有 artifact 上传/完整 stdout/stderr 捕获、没有资源限额、没有专用任务账号、没有任务 allowlist；只有 best-effort 启动清理过期 cgroup scope，**不是**强崩溃后孤儿保证。详见 `crates/worker-v2/README.md` 的 non-goals。
* 两个节点的日志各自输出到 Docker json-file（已限 10m × 3）或 journald；生产环境请按自己的日志保留/脱敏策略处理。
* 本目录不引入 TLS 证书签发、DNS、反向代理、主机防火墙、宿主机加固或密钥管理方案；这些是部署者/平台的责任。

## 8. 实际验证与未执行项

### 已实际执行（本机 Windows，2026-12-27；交付报告同源）

* `python scripts/verify_v2_deploy_assets.py` → `RESULT: PASS — 483 static checks passed, 0 failed`，exit 0。
* `cargo metadata --offline --no-deps --format-version 1` → exit 0；`personal-agent-v2-node` 0.1.0 的 targets 含 `personal-agent-v2-brain`（bin）与 `personal-agent-v2-worker`（bin），源码路径分别为 `crates/v2-node/src/bin/personal-agent-v2-brain.rs` / `personal-agent-v2-worker.rs`（脚本另外用 `tomllib` 核对了 `crates/v2-node/Cargo.toml` 的两个 bin 名）。
* 在临时副本中模拟上下文 allowlist（workspace manifests + `crates/`，删除 `tests/`、`*.md`、`.gitignore`）后执行 `cargo check --offline --locked -p personal-agent-v2-node --bin personal-agent-v2-worker` → `Finished dev profile ... in 8.10s`，exit 0，且 `Cargo.lock` 前后逐字节一致（另一次真实工作区 `cargo check --offline --locked -p personal-agent-v2-node --bin personal-agent-v2-brain` 为 exit 0，34.65s）。这些只验证源码/清单可解析与编译，不是镜像构建。
* 反例记录：把 workspace 临时裁成只剩 `worker-v2` + `v2-node` 时，`cargo metadata --offline --no-deps --locked` 虽 exit 0，但 `cargo check --offline --locked` 以 exit 101 失败（`cannot update the lock file ... because --locked was passed`）。因此最终 Dockerfile 不裁 workspace，只按 `-p/-bin` 选择构建目标。
* `git check-ignore -v --no-index deploy/v2/brain.env deploy/v2/worker.env deploy/v2/secrets/test.key` 确认生成的 env/TLS 文件被 `deploy/v2/.gitignore` 忽略，`.gitkeep` 不被忽略。

### CI 真实构建 job（已由真实 run `52119849673` 验证成功）

* `.github/workflows/ci.yml` 新增独立的 `v2-container-smoke` job（`ubuntu-latest`，`actions/checkout@v7.0.1`）。它先输出 `docker version`/`docker buildx version` 诊断，再真实执行 `docker build -f Dockerfile.v2.brain -t personal-agent-v2-brain:ci .` 与 `docker build -f Dockerfile.v2.worker -t personal-agent-v2-worker:ci .`，最后运行 `scripts/smoke_v2_images.sh`。
* `scripts/smoke_v2_images.sh`：inspect `Config.User`/`Config.Entrypoint`/`Config.StopSignal`；在镜像内以 `/bin/sh` 检查只存在对应节点二进制且无 Chromium/ChromeDriver；调用真实入口执行 `--help`（退出码 0，且不回显植入的哑环境变量值，不传真实密钥）；启动 in-memory、只读根文件系统、`--tmpfs /tmp`、`--cap-drop ALL`、`no-new-privileges`、loopback 随机端口发布的 Brain 容器，有界等待真实 `ready addr=...` 日志，再用 `docker stop -t 10`（镜像 `STOPSIGNAL SIGINT`）验证退出码 0 与 `stopped addr=...` 日志。失败时打印 Docker 诊断，并由 trap 强制删除冒烟容器。
* `smoke_v2_images.sh` 阶段 Worker 仅做元数据、镜像内容与 `--help` 检查；后续 Compose 阶段由 `scripts/smoke_v2_compose.sh` 以预置凭据启动 Worker，并验证 Brain `worker_online` 与 SIGINT 优雅退出（真实结果见下节 Round 10）。**真实结果（2026-12-27，引入 Compose 冒烟之前的 run `52119849673`）：** `v2-container-smoke` 在 run `52119849673`（提交 `83972bf`）completed/success，耗时 2m09s（14:04:12–14:06:21 UTC）。日志确认 Docker server 29.4.2 / overlayfs，两次 `docker build` 实际产出 `personal-agent-v2-brain:ci` 与 `personal-agent-v2-worker:ci`；inspect 校验 UID/GID、tini Entrypoint、SIGINT；两镜像实际 `--help` 退出 0 且不回显哑 sentinel；Brain 以只读根、tmpfs、cap-drop ALL、no-new-privileges 启动到 `ready addr=0.0.0.0:50071 mode=memory tls=none ...`，`docker stop -t 10` 后 inspect 为 `exited|0|false|`，日志包含 `stopped addr=...`，容器成功删除。此前的 YAML 解析、`bash -n`、fake-docker 演练只是本地静态准备，不代替上述真实结果。

### Round 10 Compose 冒烟（已由真实 run `52126436502` 验证成功）

* 已新增 `scripts/smoke_v2_compose.sh`，并在 `v2-container-smoke` 既有镜像构建与 `smoke_v2_images.sh` 成功路径之后新增调用；只把已构建的 `:ci` 镜像 tag 成 Compose 期望的 `:local`，不重复编译。job 的 `timeout-minutes: 70` 保持不变。
* 脚本生成 gitignored 的一次性 `deploy/v2/brain.env` 与 `worker.env`（独占创建、mode 0600；已有文件则拒绝运行，trap 删除自己创建的文件）。它运行两个独立 Compose 项目，检查 Brain 只读根/cap-drop ALL/named volume/仅 `127.0.0.1` 发布与 durable ready（首启 `pairing=false provisioned_credential=true`），确认 Worker 由 host 网络经宿主 loopback 注册（Brain 记录 `worker_online`），并用 `compose stop -t` 按 `stop_signal: SIGINT` 验证 exit 0 与 stopped 日志。
* 持久化证明：把 `brain.env` 改写为只含注释（没有任何 provisioning/pairing 键，空值会被二进制拒绝），对同一 Compose 项目/同一 named volume 用 `up -d --no-build --force-recreate` 重启 Brain，要求 ready 为 `mode=durable pairing=false provisioned_credential=false`；重启的 Worker 进程读取未变的 `worker.env` 后，Brain 必须记录新的 `worker_online`。成功与失败都由 trap 执行 `down --volumes --remove-orphans`、清理临时 env 并恢复原 `:local` tag（如有）。
* **真实结果（2026-12-27）：** 上述 `scripts/smoke_v2_compose.sh` 已由 run `52126436502`（提交 `ae9235a`）的 `v2-container-smoke` job 实际执行成功，job 14:58:08–15:00:24 UTC 共 2m16s。真实日志确认：两独立 Compose 项目 `config --quiet` 与 `up -d --no-build`（复用 `:ci` 重标 `:local`，不重复构建）通过；Brain 为只读根、`CapDrop=["ALL"]`、`/data` 挂 named volume `personal-agent-v2-brain-data`、仅发布 `127.0.0.1:56837->50071`，日志 `mode=durable ... pairing=false provisioned_credential=true` 且 `/data/brain.sqlite3` 非空；另一项目的 Worker `NetworkMode=host`、只读根、`CapDrop=["ALL"]`，以 `auth=credential requested_worker_id=ci-worker-1` 启动后 Brain 日志出现 `event=worker_online worker_id="ci-worker-1"`。`docker compose stop -t 20` 按 `stop_signal: SIGINT` 使两容器均 `Status=exited ExitCode=0 OOMKilled=false Error=""`，Worker 输出 `cleanup_unconfirmed=false` 与 stopped，Brain 输出 stopped，named volume 保留。随后 `brain.env` 改为仅注释并 `--force-recreate` 同一项目/卷，Brain ready 为 `mode=durable pairing=false provisioned_credential=false`；用未变的 worker.env 启动全新 Worker 后 Brain 记录了新的 `worker_online`，证明 Worker 凭据保存在 named volume 的 SQLite 中跨 Brain 去 provisioning 重启仍有效。最后再次优雅停止并 `down --volumes --remove-orphans`，真实日志确认两项目容器/卷、临时 env 与临时 `:local` tag 全部清理。此前的本地 `bash -n`、YAML 解析、静态校验和 fake-docker 演练只是准备，不代替上述真实 Docker 结果。

### 未执行（诚实标注）

* **本地交付环境（Windows）未构建任何 Docker 镜像，未运行任何容器，未执行 `docker compose config/up/down`**：PATH 上没有 `docker`（`Get-Command docker` 缺失）。真实镜像构建、最小容器冒烟、Compose 解析/启动/停止/清理、named volume 持久化重启与 Worker host-loopback 注册已在上述 CI Ubuntu job 成功；本地没有重跑，不应把本地静态/fake 演练当作真实 Docker 结果。
* CI 成功实际验证了本次 `rust:1-bookworm` / `debian:bookworm-slim` 浮动 tag 当时的解析组合能够完成 `cargo build --release --locked` 并运行；仍未记录具体 rustc 版本、未做 digest 锁定，未来 tag 漂移需重新跑 CI；`Cargo.lock` 未被本资产修改。
* **未启动/测试 systemd unit 或 cgroup 委派**：环境为 Windows，且可选 drop-in 本身标注为 host-specific 未实测。
* **仍未执行：** Worker 容器实际连接并执行真实 Job（独立 Brain 无 admin/enqueue，Compose 冒烟只验证认证注册与在线）、容器内 TLS/mTLS 或真实密钥轮换、systemd unit 与可选 cgroup 委派 drop-in、容器内 cgroup 委派/资源限额、GHCR amd64/arm64 发布、Compose 健康检查/升级回滚演练、生产高可用。真实 run 覆盖两镜像构建、元数据/内容/`--help`、Brain 内存模式只读容器 ready→SIGINT→exit 0，以及上述 Compose/卷/注册路径；静态校验只检查文件结构/allowlist/配置引用与源码头，不能替代这些未执行验收。
* `crates/v2-node/README.md` 已同步注明：crate 自身不发布服务单元或镜像；根目录与 `deploy/v2/` 是实验性适配资产，虽然镜像与 Compose 注册/持久卷路径已由 CI 真实跑通，仍不等于生产硬化或完整部署，也不改变该 crate 的非生产支持声明。

## 9. 生产 V2 服务镜像与单机 Compose（HTTP API/控制台 + 内嵌 Worker 网关 + Caddy TLS）

> 这是在上述实验性节点镜像之外新增的**生产目标部署形态**。自动部署与 Linux/Windows Worker 发布工作流已加入（见第 10/11 节），但尚无真实公网主机联调、完整安全验收与默认入口切换；不要把本节等同于已完成生产验收。

新增资产：

| 路径 | 作用 |
| --- | --- |
| `Dockerfile.v2.service` / `Dockerfile.v2.service.dockerignore` | 构建并运行 `personal-agent-v2`（`v2-api` crate：HTTP API/控制台 + 可选内嵌 Worker gRPC 网关）与随镜像提供的离线运维二进制 `personal-agent-v2-ops`；运行镜像包含 curl 供健康检查、tini、ca-certificates，非 root UID 10002 |
| `docker-compose.v2.prod.yml` | 单机生产 Compose：`brain`（HTTP 仅容器网络，发布 gRPC 50071，持久卷 `/data`，只读根，cap-drop ALL，健康检查）+ `proxy`（Caddy 终止 HTTPS，反代 8080，SSE 不缓冲） |
| `deploy/v2/Caddyfile` | Caddy 站点配置，`PA_V2_SITE_ADDRESS` 为公网域名时自动申请 HTTPS；`flush_interval -1` 保证 `/v2/threads/{id}/events` SSE 流式转发 |
| `deploy/v2/service.env.example` | 复制为 `deploy/v2/service.env`：模型 Provider/API key、单操作员登录密码、Worker 配对码、gRPC TLS 文件路径；gitignored |
| `deploy/v2/prod.env.example` | 复制为 `deploy/v2/prod.env`：`PA_V2_IMAGE`、`PA_V2_SITE_ADDRESS`、HTTP/HTTPS/gRPC 发布端口、Caddy 镜像、可选 `PA_V2_DATA_VOLUME`（恢复后的数据卷切换/回滚）；gitignored |
| `scripts/smoke_v2_service.sh` | CI 真实构建 `personal-agent-v2:ci` 后运行：Compose 启动 brain+proxy、经代理访问 `/healthz` 验证 `runtime=v2`、验证未认证 401 与登录 200、检查内嵌网关监听日志、生成临时 CA 与服务端证书挂载到 Brain，内嵌网关以 TLS 监听；真实 Worker 用 `https://` + CA 校验完成配对并校验凭据文件、SIGINT 优雅停机退出 0，并在停机后用镜像内 `personal-agent-v2-ops` 完成 `v2-backup`、`v2-verify`、网关 SQLite 复制，恢复到空命名卷并通过 `PA_V2_DATA_VOLUME` 启动恢复后的 Brain，验证 `/healthz`、登录与认证 API |

### 启动（单台 Linux 服务器）

1. 准备 DNS：把 `PA_V2_SITE_ADDRESS` 指向服务器，并开放 80/443（Caddy 自动 HTTPS）与 Worker gRPC 端口 50071（需在 `service.env` 配置 gRPC TLS，公网不得明文暴露 gRPC）。
2. 准备文件：

```bash
cp deploy/v2/prod.env.example deploy/v2/prod.env
cp deploy/v2/service.env.example deploy/v2/service.env
cp deploy/v2/worker-tools.example.json deploy/v2/worker-tools.json
chmod 600 deploy/v2/prod.env deploy/v2/service.env
chmod 644 deploy/v2/worker-tools.json   # 非密钥；容器以 UID 10002 只读挂载，需可读
mkdir -p deploy/v2/secrets
# 编辑 prod.env：PA_V2_IMAGE / PA_V2_SITE_ADDRESS / 发布端口 / Caddy 镜像
# 编辑 service.env：模型 Provider 与 API key、PA_V2_AUTH_PASSWORD、Worker 配对码
# 若公网发布 50071：生成服务器证书/私钥与可选客户端 CA，放入 deploy/v2/secrets/，
# 并在 service.env 设置 PA_V2_BRAIN_TLS_CERT_FILE / _KEY_FILE / 可选 _CLIENT_CA_FILE。
# TLS 文件同样需容器 UID 10002 可读（例如 chown 10002:10002 后私钥 600、证书/CA 644）。
docker compose --env-file deploy/v2/prod.env -f docker-compose.v2.prod.yml up -d --build
docker compose --env-file deploy/v2/prod.env -f docker-compose.v2.prod.yml ps
curl -fsS https://<PA_V2_SITE_ADDRESS>/healthz   # 期望 runtime=v2
```

3. 浏览器打开 `https://<PA_V2_SITE_ADDRESS>/`，用 `service.env` 中的 `PA_V2_AUTH_PASSWORD` 登录单操作员控制台。首次成功后从 `service.env` 删除或轮换已消费的配对码；`PA_V2_BRAIN_PAIRING_CODE` 是单次使用，Brain 只持久化其哈希/消费状态。
4. 远端 Worker（Linux/Windows 二进制或 Linux 容器）显式配置：`PA_V2_WORKER_BRAIN_URL=https://<domain>:50071`、`PA_V2_WORKER_TLS_CA_FILE`（如用自签/私有 CA）、`PA_V2_WORKER_ID=worker-1`、`PA_V2_WORKER_PAIRING_CODE`、`PA_V2_WORKER_CREDENTIAL_FILE`（挂到受保护持久卷；重启复用凭据）。Worker 主动连出，不需要 Brain 反向连接 Worker；`worker-tools.json` 中工具的 `target_worker_id` 必须与 Worker ID 一致。
5. 回滚/停止：`docker compose --env-file deploy/v2/prod.env -f docker-compose.v2.prod.yml down`（不加 `-v` 保留数据卷）；恢复时用相同卷和镜像重新 `up -d`。

### 备份、校验、恢复与回滚（生产运维）

生产服务镜像同时包含 `personal-agent-v2-ops`，支持离线 `v2-backup` / `v2-verify` / `v2-restore` / `v2-gc`。Engine 数据目录为 `/data/store`（维护锁 `/data/.store.maintenance.lock` 落在可写数据卷上），Worker 网关 SQLite 为 `/data/brain.sqlite3`；这两份状态都需要备份。这些命令必须先停止 `brain`（释放数据目录独占维护租约）；只停止 `proxy` 无效。真实 CI 冒烟已验证镜像内 `v2-backup`、`v2-verify`，以及把 Engine 备份与网关 SQLite 恢复到空卷后以 `PA_V2_DATA_VOLUME` 启动并完成登录/认证 API 检查。

```bash
COMPOSE="docker compose --env-file deploy/v2/prod.env -f docker-compose.v2.prod.yml"
BACKUP_DIR="$PWD/backups/$(date +%Y%m%d%H%M%S)"
sudo install -d -o 10002 -g 10002 -m 700 "$BACKUP_DIR"

# 1) 停止 brain（保留 proxy 和所有卷）
$COMPOSE stop -t 30 brain

# 2) 备份 Engine 数据目录（/data/store）到宿主目录，并复制 Worker 网关 SQLite
$COMPOSE run --rm --no-deps --entrypoint /usr/local/bin/personal-agent-v2-ops \
  -v "$BACKUP_DIR:/backup" brain \
  v2-backup --data-dir /data/store --dest /backup/engine --json > "$BACKUP_DIR/backup.json"
$COMPOSE run --rm --no-deps --entrypoint sh -v "$BACKUP_DIR:/backup" brain \
  -c 'for f in /data/brain.sqlite3*; do [ -e "$f" ] && cp -a "$f" /backup/; done'

# 3) 只读校验备份（可随时执行）
$COMPOSE run --rm --no-deps --entrypoint /usr/local/bin/personal-agent-v2-ops \
  -v "$BACKUP_DIR:/backup:ro" brain \
  v2-verify --backup /backup/engine --json > "$BACKUP_DIR/verify.json"

# 4) 重新启动服务
$COMPOSE up -d brain proxy
$COMPOSE ps
curl -fsS "https://<PA_V2_SITE_ADDRESS>/healthz"
```

**从已验证备份恢复（不覆盖原卷）**：

1. 停止 `brain`，再创建一个空命名卷作为恢复目标（不要用 `down -v`）：

```bash
NEW_VOLUME="personal-agent-v2-restored-$(date +%Y%m%d%H%M%S)"
docker volume create "$NEW_VOLUME"
$COMPOSE run --rm --no-deps --user root --entrypoint sh \
  -v "$NEW_VOLUME:/restore" brain -c 'chown 10002:10002 /restore && chmod 700 /restore'
$COMPOSE run --rm --no-deps --entrypoint /usr/local/bin/personal-agent-v2-ops \
  -v "$BACKUP_DIR:/backup:ro" -v "$NEW_VOLUME:/restore" brain \
  v2-restore --backup /backup/engine --dest /restore/store --json > "$BACKUP_DIR/restore.json"
$COMPOSE run --rm --no-deps --entrypoint sh \
  -v "$BACKUP_DIR:/backup:ro" -v "$NEW_VOLUME:/restore" brain \
  -c 'cp -a /backup/brain.sqlite3* /restore/'
```

2. 在 `deploy/v2/prod.env` 设置 `PA_V2_DATA_VOLUME=$NEW_VOLUME`，启动 `brain proxy` 并检查 `/healthz`、已有线程与 Worker 重连。旧数据卷保持不动；若新卷验证失败，把 `PA_V2_DATA_VOLUME` 改回旧卷名（默认 `personal-agent-v2-prod_v2-brain-data`）后重新 `up -d`。`service.env`、`secrets/` 和 `worker-tools.json` 不在数据卷内，按配置单独备份/恢复。

**应用版本回滚**：自动发布工作流在健康检查失败时会把 `PA_V2_IMAGE` 回退到运行前的上一镜像并再次 `compose up`；手工回滚时把 `prod.env` 的 `PA_V2_IMAGE` 设置为上一 GHCR 镜像 tag/sha，执行 `$COMPOSE up -d --no-build brain proxy`。数据迁移前先做上面的备份；回滚应用版本不会回退数据卷，若数据也已切换，需同时把 `PA_V2_DATA_VOLUME` 指回旧卷。

### 当前安全/运维边界（必须知道）

* **TLS 由 Caddy 终止 HTTP**；`personal-agent-v2` 自身不监听 HTTPS。若绕过本 Compose 直接把 8080 暴露公网，Cookie/凭据将暴露；不要把 `brain` 的 8080 发布到公网。
* **gRPC 的 TLS 必须显式配置在 `service.env`**（`PA_V2_BRAIN_TLS_CERT_FILE` + `_KEY_FILE`，可选 `_CLIENT_CA_FILE` 启用 mTLS）；未配置时 50071 为明文，仅适合本机/受信网络。CI 生产冒烟 `scripts/smoke_v2_service.sh` 已用临时 CA 与 `127.0.0.1/localhost` SAN 证书验证内嵌网关 TLS 及 Worker `https://` + CA 校验；公网域名证书需在目标主机验证。
* **单操作员**：仅一个 `PA_V2_AUTH_PASSWORD` / 操作员身份或一个 `PA_V2_API_TOKEN`；没有 RBAC、多租户、密码找回/改密接口或独立审计表。V2 控制台 header 固定显示“单操作员模式 · 单一密码/Token 拥有全部权限”。完整边界、验收清单与残余风险见 [`docs/V2_SECURITY.md`](../../docs/V2_SECURITY.md)（实现细节见 `crates/v2-api/README.md` Security boundaries）。
* **Worker 配对码管理仍是边界**：配对码由 `service.env` 预置并单次消费，Brain 没有内置配对 TTL、限流或吊销 API；务必使用高熵随机值、限制 `service.env` 权限、首次配对成功后立即移除该变量。Worker 凭据轮换也需手工完成。
* **自动发布（需 GitHub Secrets）：** `deploy-v2.yml` 在推送 `v2-prod-*` tag 或手动触发时构建 `Dockerfile.v2.service` 并推送 GHCR，SSH 到服务器同步 Compose/Caddyfile、登录 GHCR、`compose up -d` 并等待健康检查，失败自动回退上一个镜像。必须在仓库 Secrets 配置 `V2_DEPLOY_HOST`、`V2_DEPLOY_USER`、`V2_DEPLOY_PATH`、`V2_DEPLOY_SSH_KEY`，可选 `V2_DEPLOY_PORT`（默认 22）与 `V2_DEPLOY_KNOWN_HOSTS`（不填则 `ssh-keyscan`）。同步到服务器的 `prod.env`/`service.env`/`worker-tools.json`/`secrets` 不会被工作流覆盖，需按第 9 节预先准备；首次真实发布仍需在目标主机联调。
* **Worker 发布包：** `release-v2-worker.yml` 在 `v2-prod-*` tag 或手动触发时用 Linux/Windows runner 构建 `personal-agent-v2-worker`，上传 `personal-agent-v2-worker-linux-x86_64.tar.gz` / `personal-agent-v2-worker-windows-x86_64.zip` 到 GitHub Release 并生成 `SHA256SUMS.txt`。二进制未签名；Windows 可能显示 SmartScreen 提示。
* **仍未完成：** 公网域名 TLS/跨互联网 Worker 验收（本地容器 gRPC TLS 冒烟已覆盖）、备份/恢复脚本与升级回滚演练、外部 API 的产物/密钥/审计/系统提示对齐、默认入口切换；`docs/V2_STATUS.md` 记录长期待办。

## 10. GitHub Actions 自动部署（单台 Linux 服务器）

工作流：`.github/workflows/deploy-v2.yml`。触发方式：推送 `v2-prod-*` tag，或 GitHub Actions 页面手动 `workflow_dispatch`（当前提交的 SHA 镜像）。

需要的 Repository Secrets：

| Secret | 必填 | 含义 |
| --- | --- | --- |
| `V2_DEPLOY_HOST` | 是 | 服务器 SSH 地址（IP/域名） |
| `V2_DEPLOY_USER` | 是 | 有 Docker 权限的 SSH 用户 |
| `V2_DEPLOY_SSH_KEY` | 是 | 私钥全文（对应公钥加入服务器 authorized_keys） |
| `V2_DEPLOY_PATH` | 是 | 服务器部署根目录（需含 `deploy/v2/prod.env`、`service.env`、`worker-tools.json`、`secrets/`） |
| `V2_DEPLOY_PORT` | 否 | SSH 端口，默认 22 |
| `V2_DEPLOY_KNOWN_HOSTS` | 否 | 预置 known_hosts 内容；不填则工作流用 `ssh-keyscan` |

工作流流程：构建并推送 `ghcr.io/<owner>/<repo>-v2-service:<commit_sha>`（小写命名）→ SSH 上传 `docker-compose.v2.prod.yml` 与 `deploy/v2/Caddyfile`（不覆盖 env/secrets）→ 用本次 `GITHUB_TOKEN` 在远端 `docker login ghcr.io` → `PA_V2_IMAGE=<镜像> docker compose --env-file deploy/v2/prod.env -f docker-compose.v2.prod.yml up -d --pull always --no-build brain proxy` → 轮询 brain healthy 与 proxy running（最多 120s）→ 失败打印日志并把 `PA_V2_IMAGE` 恢复到上一个容器镜像、再次等待健康。

服务器一次性准备：Docker Engine + Compose v2；按第 9 节放置 `deploy/v2/prod.env`、`deploy/v2/service.env`（600）、`deploy/v2/worker-tools.json`（644）、`deploy/v2/secrets/`（TLS 文件对 UID 10002 可读）；`PA_V2_SITE_ADDRESS` 指向服务器并开放 80/443 与已配置 TLS 的 gRPC 50071。

## 11. Linux/Windows Worker 发布包与跨互联网接入

工作流 `.github/workflows/release-v2-worker.yml` 在 `v2-prod-*` tag（或手动触发，仅产出 Actions artifact）构建 release 二进制，tag 触发时创建 GitHub Release，附带：

- `personal-agent-v2-worker-linux-x86_64.tar.gz`（Linux x86_64）
- `personal-agent-v2-worker-windows-x86_64.zip`（Windows x86_64，含 `.exe`）
- `SHA256SUMS.txt`

Worker 只需主动向 Brain 发起出站 gRPC 连接，不需要任何入站端口；Brain 通过该连接派发/取消/恢复 Job。跨互联网必须让 Brain 在公网发布 gRPC TLS 端口（例如 50071，`service.env` 设置 `PA_V2_BRAIN_TLS_CERT_FILE`/`PA_V2_BRAIN_TLS_KEY_FILE`，可选客户端 CA 开启 mTLS），**不得明文暴露**。

Linux（可配 systemd）：

```bash
mkdir -p /opt/personal-agent-worker /var/lib/personal-agent-worker
tar -xzf personal-agent-v2-worker-linux-x86_64.tar.gz -C /opt/personal-agent-worker
chmod 700 /var/lib/personal-agent-worker
export PA_V2_WORKER_BRAIN_URL=https://<brain-domain>:50071
export PA_V2_WORKER_TLS_CA_FILE=/etc/personal-agent-worker/ca.pem    # 私有/自签 CA 时
export PA_V2_WORKER_ID=linux-worker-1
export PA_V2_WORKER_PAIRING_CODE=<一次性配对码>                     # 仅首次，之后从环境/配置移除
export PA_V2_WORKER_CREDENTIAL_FILE=/var/lib/personal-agent-worker/worker-credential.json
exec /opt/personal-agent-worker/personal-agent-v2-worker
```

Windows（PowerShell，可注册为服务/计划任务持久运行）：

```powershell
New-Item -ItemType Directory -Force 'C:\ProgramData\personal-agent-worker' | Out-Null
Expand-Archive .\personal-agent-v2-worker-windows-x86_64.zip -DestinationPath 'C:\ProgramData\personal-agent-worker' -Force
$env:PA_V2_WORKER_BRAIN_URL = 'https://<brain-domain>:50071'
$env:PA_V2_WORKER_TLS_CA_FILE = 'C:\ProgramData\personal-agent-worker\ca.pem'
$env:PA_V2_WORKER_ID = 'windows-worker-1'
$env:PA_V2_WORKER_PAIRING_CODE = '<一次性配对码>'
$env:PA_V2_WORKER_CREDENTIAL_FILE = 'C:\ProgramData\personal-agent-worker\worker-credential.json'
& 'C:\ProgramData\personal-agent-worker\personal-agent-v2-worker.exe'
```

说明：`PA_V2_WORKER_TLS_DOMAIN` 可在证书 SAN 与 URL 主机名不同、需要显式覆盖时设置；mTLS 可加 `PA_V2_WORKER_TLS_CLIENT_CERT_FILE` 与 `PA_V2_WORKER_TLS_CLIENT_KEY_FILE`。`worker-tools.json` 中工具的 `target_worker_id` 必须等于对应 Worker 的 `PA_V2_WORKER_ID`。凭据文件原子持久化（0600），重启后复用；配对码由 `service.env` 预配置且一次性消费，首次成功后应移除并轮换。`release-v2-worker.yml` 尚未对二进制做代码签名，生产分发需要后续签名决策。
