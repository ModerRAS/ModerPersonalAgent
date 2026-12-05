# Worker 协议

本文件只是协议基线。Protobuf、Tonic 服务和 Worker 进程都还没有实现。

## 连接

Worker 主动向 Cloud Brain 建立出站 TLS 连接，不要求用户开放本地入站端口。传输是 gRPC 双向流：

```protobuf
service WorkerService {
  rpc Connect(stream WorkerFrame) returns (stream ServerFrame);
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

## 身份

1. 用户在 Cloud Brain 生成一次性配对凭据。
2. Worker 用配对凭据连接。
3. Cloud Brain 验证后分配 Worker ID，并颁发可撤销的长期身份。
4. 后续连接使用该身份。不能只靠 Worker 名称识别设备。

长期凭据支持撤销、轮换、权限限制和设备禁用。凭据明文不进 `workers` 表。

## 能力

注册时报告平台和能力，例如 `filesystem`、`shell`、`browser`、`desktop`、`ssh`、`http`。能力声明不等于授权。执行时仍然检查目录、主机和操作类型。

SSH 私钥、浏览器 Cookie、本地数据库密码和设备凭据留在 Worker。Cloud Brain 只知道这个 Worker 可以执行哪类已授权操作。

## Job

每个 Job 包含 Job ID、Tool Call ID、幂等键、租约、超时、参数和权限范围。状态至少包括 `queued`、`dispatched`、`acknowledged`、`running`、`succeeded`、`failed`、`cancelled`、`unknown`。

心跳超时后 Worker 标为 `offline`。还没开始的 Job 可以重新派发。已经开始的 Job 不直接判失败。重连后能确认结果的恢复原状态，不能确认的进入 `unknown`。取消是尽力而为，不撤销已经发生的外部副作用。

无法提供幂等或状态查询的工具，在断线后不得自动执行第二次。

## 实现约束

Worker Core 使用 Rust 和 Tonic。浏览器自动化以后用独立的 Playwright Node 子进程。不要为了浏览器把 Cloud Brain 改成 Node。Windows 桌面接口放到独立平台模块。本地执行日志可以使用 SQLite 或轻量文件，但它不是 Cloud Brain 的事实来源。
