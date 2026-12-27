# Worker 协议（V1 现状与 V2 目标差异）

> **适用版本：V1 现状（可运行，已冻结），不是 V2 目标协议。** 本文记录 V1 实际生成的 protobuf、CLI `Attach`/`--heartbeat-interval-ms`、`--credential-file` 路径、池化 Job 派发、内置 `local_browser` 能力，以及 V1 的 TLS/取消行为。V2 目标见 [design.md §3](../specs/personal-agent/design.md) 与 ADR-042～044、054：`register`/`run`/`reset`、Brain 下发心跳与配置确认、单 Worker 单 Job、显式 `worker_id`、JobScope 退出确认、分块上传、删除浏览器工具等均尚未实现；权威现状见 [V2_STATUS.md](V2_STATUS.md)。

gRPC 双向流已经实现。`worker.tls_cert` 和 `worker.tls_key` 必须同时配置或同时留空。两者都配置时，服务端使用该证书接受 TLS，客户端用对应的 CA 连接，V1 校验的域名固定是 `localhost`（与 `--brain` 中的主机名无关）；V2 要求校验证书链、有效期及 URL 主机名/SAN，自定义 CA 不豁免主机名校验（见 design §3.3）。没有 TLS 时，配置若把 `worker.grpc_bind` 指到非环回地址，进程拒绝启动。示例配置使用 `127.0.0.1:50051`；省略该字段时，代码默认绑定 `127.0.0.1:0`。

## 连接

Worker 主动向 Cloud Brain 建立出站连接，不要求用户开放本地入站端口。当前传输是 gRPC 双向流。RPC 名为 `Attach`，避免和 Tonic 客户端自己的 `connect` 方法重名：

```protobuf
service WorkerService {
  rpc Attach(stream WorkerFrame) returns (stream ServerFrame);
}
```

`WorkerFrame` 和 `ServerFrame` 使用 oneof。

Worker 到云端：

- Hello
- Heartbeat
- JobAccepted
- JobStarted
- JobProgress
- JobResult
- JobFailed
- JobCancelled
- ArtifactUpload
- CapabilityUpdate

云端到 Worker：

- RegisterAck
- HeartbeatAck
- JobDispatch
- JobCancel
- ConfigUpdate（V2 目标；当前 protobuf 未生成）
- Error

V1 当前 protobuf 包含 Hello、Heartbeat、JobAccepted、JobStarted、JobResult、JobFailed、JobCancelled、ArtifactUpload，以及 RegisterAck、HeartbeatAck、JobDispatch、JobCancel、Error 和 ArtifactAck。**JobProgress、CapabilityUpdate 和 ConfigUpdate 仍是 V2 协议目标，当前 protobuf 未生成；V1 没有 Brain 下发心跳/离线参数或 `HeartbeatConfigAck`。** ArtifactUpload 携带任务 ID、文件名、类型和正文；服务端按内容哈希落盘后回 ArtifactAck；文件名不能包含斜杠。V2 目标改为上传开始/分块/完成三段式并校验大小与 SHA-256，大负载不塞进单帧或 SQLite（ADR-044）。

V1 客户端实现：注册成功后启动独立心跳任务，默认每 `15000` 毫秒发送一帧 `Heartbeat { sent_at_ms }`（可用 `--heartbeat-interval-ms` 调整），并处理 `HeartbeatAck`。执行 Job 时同时读取入站帧，收到匹配当前 Job 的 `JobCancel` 后停止执行并回 `JobCancelled`；空闲时收到取消帧直接忽略。服务端取消 Run 或 Task 时，事务性把对应未完成 Worker Job 与工具调用标为 `cancelled`，并在连接循环里向负责的 Worker 下发 `JobCancel`；已取消任务的迟到结果、失败或产物不会把状态改成失败，也不会因此断开整条流。

**V1 与 V2 目标的关键差异（取消）：** 上述 V1 流程中，Brain 在发 `JobCancel` 时就把 Job/工具调用标为 `cancelled`，不等待 Worker 确认整个进程树退出，Worker 停止执行属于尽力而为。V2 目标要求：取消与派发在同一事务竞争；已提交 `JobStart` 后只置取消请求并下发 `JobCancel`；Worker 必须终止该 Job 的整个隔离域（Linux cgroup v2 / Windows Job Object）并确认全部退出后，Brain 才标 `cancelled`；不可达或无法确认时记 `unknown`/`cancel_unconfirmed`，不自动重做，也不能提前伪报“已终止”（ADR-042/054、design §3.5～§3.6）。

## 身份

1. 用户在 Cloud Brain 生成一次性配对码。响应返回明文，数据库保存 SHA-256。
2. Worker 用配对码连接。
3. Cloud Brain 验证后分配 Worker ID，并在 RegisterAck 里颁发可撤销的长期凭据。凭据明文只出现这一次。
4. 后续连接使用 Worker ID 和凭据。不能只靠 Worker 名称识别设备。

吊销已经实现，并使仍有效的凭据失效。`POST /workers/{id}/rotate-credential` 吊销旧哈希并颁发新凭据，明文只出现在这次响应里。已建立的流在下一次心跳或任务通知时断开。已经开始的任务进入 unknown，不自动再执行。凭据明文不进 `workers` 表，也不写日志。V1 客户端可用 `--credential-file <path>` 把首次配对得到的 `{worker_id, credential}` 原子保存到本地 JSON（Unix 权限 0600，父目录自动创建）；后续启动优先使用该文件，发送空的 `pairing_code`，不再消耗一次性配对码。凭据文件损坏会直接报错，不会偷偷退回配对。V1 当前配对码有效期为 10 分钟（代码常量 `600_000` ms）；V2 目标是默认 1 小时过期、可配置（ADR-042），并改用 `worker.toml` + 受保护的 `credentials.json` 与 `register`/`run`/`reset`，尚未实现。

## 能力

V1 内置工具 `local_echo`、`local_fs`、`local_fs_write`、`local_shell` 和 `local_browser` 要求 Worker 声明同名能力；**其中 `local_browser`（连同 `browser_bin`、`host_allow`、浏览器专用环回豁免与 `browser` 操作）已被 ADR-048 从 V2 删除，属 V1 历史**。`local_fs` 的读取和列出是 auto。V1 中写入、shell 和浏览器需要审批，批准后才派发。Worker 进程把文件路径限制在自己的工作目录内，拒绝 `..` 和跳出该目录的符号链接。`--dir-allow` 可以再收窄到若干相对目录。shell 只接受允许列表里的命令名，参数数组不经过 shell 解释。浏览器默认拒绝私网地址，只有 Worker 显式允许环回时才能打开本机页面。`--host-allow` 再限制主机名。`--op-allow` 限制 `echo`、`read`、`list`、`write`、`shell` 和 `browser`。这些列表留空时不额外收窄。`desktop`、`ssh` 和通用 `http` 仍是以后的能力名。能力声明不等于授权。

SSH 私钥、浏览器 Cookie、本地数据库密码和设备凭据应留在 Worker。Cloud Brain 只保存能力名称。

## Job

（V1 现状）每个 Job 包含 Job ID、Tool Call ID、幂等键、租约、超时和参数。状态包括 `queued`、`dispatched`、`acknowledged`、`running`、`succeeded`、`failed`、`cancelled`、`unknown`。

V1 中 Worker 默认每 15 秒发送 Heartbeat，服务端刷新 `last_seen_at`；超过 `worker.offline_timeout_seconds`（默认 45 秒）未收到心跳才标为 `offline`，因此空闲或长任务不会被误判离线。还没开始的 Job 可以重新派发。已经开始的 Job 不直接判失败，标为 `unknown`，不自动再执行。V1 的取消是尽力而为，不确认完整进程树退出，也不撤销已经发生的外部副作用。V2 目标改为 Brain 下发心跳/离线参数并等待 `HeartbeatConfigAck`；每 Worker 单活跃 Job；派发采用 `JobDispatch → JobAccepted → 服务端提交 JobStart → 进程启动` 两阶段握手；取消须确认 JobScope 全部退出（design §3.4～§3.6、ADR-042/054）。

幂等工具只在上一次调用已经成功时复用结果。无法确认结果时不得自动执行第二次。

## 实现约束

V1 的 Cloud Brain 和 Worker 都使用 Rust 和 Tonic。Worker 二进制是 `personal-agent-worker`，用 `--brain`、`--root` 以及首次配对的 `--pairing`（或已保存凭据的 `--credential-file`）连接，可选 `--tls-ca`、`--shell-allow`、`--dir-allow`、`--host-allow`、`--op-allow`、`--allow-loopback`、`--browser-bin` 和 `--heartbeat-interval-ms`（默认 15000）。V1 的 `local_browser` 能力调用本机的无头 Chrome 打印 DOM，不在云端启动浏览器；该能力及上述 `--host-allow`/`--allow-loopback`/`--browser-bin` 均属 V1 历史，已被 ADR-048 从 V2 删除。V1 在 Windows 上可编译并通过心跳/凭据/取消与端到端主流程测试，但 Unix 专属的浏览器进程组和旧式 Worker shell 单测只在 Linux 运行；V1 的部署口径是 Linux + Docker。测试覆盖进程内的 `local_echo`、真实 Worker 进程的 TLS/文件/shell/浏览器，以及短离线阈值下的心跳保活、凭据文件重启复用和 JobCancel 端到端流程。不要为了浏览器把 Cloud Brain 改成 Node。本地执行日志可以使用 SQLite 或轻量文件，但它不是 Cloud Brain 的事实来源。

## V2 目标协议差异（尚未实现）

- **身份与配置**：`worker.toml` + 受保护权限的 `credentials.json`；`personal-agent-worker register --config <worker.toml>`、`run --config <worker.toml>`、`reset` 按 self-hosted runner 模式工作；配对码默认 1 小时、单次消费、只存哈希，响应丢失需重新签发；注册/后续心跳可携带配置版本，Worker 回 `HeartbeatConfigAck` 前按旧阈值判定（ADR-042；design §3.2～§3.4）。
- **单 Worker 单 Job**：每 Worker 同时只执行一个 Job；服务端不向同一 Worker 并发派发；`JobDispatch` → `JobAccepted` → 服务端提交 `JobStart` → 进程启动的两阶段握手；结果按 `terminal_id` 幂等，ACK 丢失可重传同一终态（design §3.5）。
- **显式选机**：Worker 是 Agent 显式选择的命名执行机器；工具调用必须带 `worker_id`（或 Agent 配置的明确默认目标）；Brain 不按空闲分配、不负载均衡、不透明故障转移、不自动改派；目标忙时进入该 Worker 的持久 FIFO，带自己的 deadline 并显式取消；目标离线/策略不符立即失败，由 Agent 决定重试或显式换机（ADR-054）。
- **审批目标绑定**：`local_fs_write` 与 `local_shell`（包括通过 shell 启动浏览器/Playwright）的审批绑定 `worker_id`、规范化工作目录、参数、payload hash 与策略版本；批准只向该 Worker 派发，目标不可用不得自动换机；没有独立浏览器审批项（design §3.7、ADR-054）。
- **隔离与取消确认**：Linux 每 Job 独立 cgroup v2 子树，取消写 `cgroup.kill` 并以 `cgroup.events` 的 `populated=0` 确认；Windows 每 Job 独立 Job Object（禁止 breakaway、`KILL_ON_JOB_CLOSE`、挂起创建后加入再恢复），取消用 `TerminateJobObject` 并确认全部退出；不支持的环境只能声明受限模式。只有确认退出后 Worker 才回 `JobCancelled`，Brain 才可标 `cancelled`；不可达/无法确认记 `unknown`/`cancel_unconfirmed`，不自动重做（design §3.5～§3.6、ADR-042/054）。
- **工具集合**：V2 Worker 只保留 `local_fs`、`local_fs_write`、`local_shell`、`local_echo`；不设 `local_browser`、`browser_bin`、`host_allow` 或浏览器环回豁免；浏览器由 Agent 通过 shell/文件工具安装并运行，输出按普通产物上传，网络限制由 OS/容器策略负责（ADR-048）。
- **大负载与 TLS**：Artifact 上传为开始/分块/完成三段式，校验总大小与 SHA-256；Brain 非环回绑定必须 TLS；客户端校验证书链、有效期与主机名/SAN，自定义 CA 不豁免主机名校验，无跳过验证开关（ADR-044、design §3.3）。
- **系统边界**：V2 的 Worker 不预装 Chromium；交付原生 Linux 与 Windows Worker；Brain 不含平台业务逻辑；Docker 与 systemd（brain、worker 两个 unit）并列为一等部署方式，GHCR 镜像覆盖 linux/amd64 与 linux/arm64（ADR-043）。
