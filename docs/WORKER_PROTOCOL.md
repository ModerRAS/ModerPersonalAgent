# Worker 协议

gRPC 双向流已经实现。`worker.tls_cert` 和 `worker.tls_key` 必须同时配置或同时留空。两者都配置时，服务端使用该证书接受 TLS，客户端用对应的 CA 连接，校验的域名是 `localhost`。没有 TLS 时，配置若把 `worker.grpc_bind` 指到非环回地址，进程拒绝启动。示例配置使用 `127.0.0.1:50051`；省略该字段时，代码默认绑定 `127.0.0.1:0`。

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
- ConfigUpdate
- Error

当前 protobuf 包含 Hello、Heartbeat、JobAccepted、JobStarted、JobResult、JobFailed、JobCancelled、ArtifactUpload，以及 RegisterAck、HeartbeatAck、JobDispatch、JobCancel、Error 和 ArtifactAck。JobProgress、CapabilityUpdate 和 ConfigUpdate 仍是协议目标，还没有生成。ArtifactUpload 携带任务 ID、文件名、类型和正文。服务端按内容哈希落盘后回 ArtifactAck。文件名不能包含斜杠。

客户端实现：注册成功后启动独立心跳任务，默认每 `15000` 毫秒发送一帧 `Heartbeat { sent_at_ms }`（可用 `--heartbeat-interval-ms` 调整），并处理 `HeartbeatAck`。执行 Job 时同时读取入站帧，收到匹配当前 Job 的 `JobCancel` 后停止执行并回 `JobCancelled`；空闲时收到取消帧直接忽略。服务端取消 Run 或 Task 时，事务性把对应未完成 Worker Job 与工具调用标为 `cancelled`，并在连接循环里向负责的 Worker 下发 `JobCancel`；已取消任务的迟到结果、失败或产物不会把状态改成失败，也不会因此断开整条流。

## 身份

1. 用户在 Cloud Brain 生成一次性配对码。响应返回明文，数据库保存 SHA-256。
2. Worker 用配对码连接。
3. Cloud Brain 验证后分配 Worker ID，并在 RegisterAck 里颁发可撤销的长期凭据。凭据明文只出现这一次。
4. 后续连接使用 Worker ID 和凭据。不能只靠 Worker 名称识别设备。

吊销已经实现，并使仍有效的凭据失效。`POST /workers/{id}/rotate-credential` 吊销旧哈希并颁发新凭据，明文只出现在这次响应里。已建立的流在下一次心跳或任务通知时断开。已经开始的任务进入 unknown，不自动再执行。凭据明文不进 `workers` 表，也不写日志。客户端可用 `--credential-file <path>` 把首次配对得到的 `{worker_id, credential}` 原子保存到本地 JSON（Unix 权限 0600，父目录自动创建）；后续启动优先使用该文件，发送空的 `pairing_code`，不再消耗一次性配对码。凭据文件损坏会直接报错，不会偷偷退回配对。

## 能力

内置工具 `local_echo`、`local_fs`、`local_fs_write`、`local_shell` 和 `local_browser` 要求 Worker 声明同名能力。`local_fs` 的读取和列出是 auto。写入、shell 和浏览器需要审批，批准后才派发。Worker 进程把文件路径限制在自己的工作目录内，拒绝 `..` 和跳出该目录的符号链接。`--dir-allow` 可以再收窄到若干相对目录。shell 只接受允许列表里的命令名，参数数组不经过 shell 解释。浏览器默认拒绝私网地址，只有 Worker 显式允许环回时才能打开本机页面。`--host-allow` 再限制主机名。`--op-allow` 限制 `echo`、`read`、`list`、`write`、`shell` 和 `browser`。这些列表留空时不额外收窄。`desktop`、`ssh` 和通用 `http` 仍是以后的能力名。能力声明不等于授权。

SSH 私钥、浏览器 Cookie、本地数据库密码和设备凭据应留在 Worker。Cloud Brain 只保存能力名称。

## Job

每个 Job 包含 Job ID、Tool Call ID、幂等键、租约、超时和参数。状态包括 `queued`、`dispatched`、`acknowledged`、`running`、`succeeded`、`failed`、`cancelled`、`unknown`。

Worker 默认每 15 秒发送 Heartbeat，服务端刷新 `last_seen_at`；超过 `worker.offline_timeout_seconds`（默认 45 秒）未收到心跳才标为 `offline`，因此空闲或长任务不会被误判离线。还没开始的 Job 可以重新派发。已经开始的 Job 不直接判失败，标为 `unknown`，不自动再执行。取消是尽力而为，不撤销已经发生的外部副作用。

幂等工具只在上一次调用已经成功时复用结果。无法确认结果时不得自动执行第二次。

## 实现约束

Cloud Brain 和 Worker 都使用 Rust 和 Tonic。Worker 二进制是 `personal-agent-worker`，用 `--brain`、`--root` 以及首次配对的 `--pairing`（或已保存凭据的 `--credential-file`）连接，可选 `--tls-ca`、`--shell-allow`、`--dir-allow`、`--host-allow`、`--op-allow`、`--allow-loopback`、`--browser-bin` 和 `--heartbeat-interval-ms`（默认 15000）。浏览器能力调用本机的无头 Chrome 打印 DOM，不在云端启动浏览器。Windows 可编译并通过心跳/凭据/取消与端到端主流程测试，但 Unix 专属的浏览器进程组和旧式 Worker shell 单测只在 Linux 运行；生产运行目标是 Linux + Docker。测试覆盖进程内的 `local_echo`、真实 Worker 进程的 TLS/文件/shell/浏览器，以及短离线阈值下的心跳保活、凭据文件重启复用和 JobCancel 端到端流程。不要为了浏览器把 Cloud Brain 改成 Node。本地执行日志可以使用 SQLite 或轻量文件，但它不是 Cloud Brain 的事实来源。
