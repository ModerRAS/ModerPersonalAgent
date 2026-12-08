# 技术方案

## 架构

单进程模块化单体。第一轮的调用链：

```mermaid
flowchart LR
    Client[HTTP 客户端] --> API[Axum API]
    API --> Runtime[Agent Runtime]
    Runtime --> Model[Model Gateway]
    Runtime --> Tools[Tool Gateway]
    Model --> Provider[Mock 或 OpenAI 兼容 API]
    Runtime --> DB[(SQLite WAL)]
    API --> DB
```

以后的 Tool Gateway、Event Engine、Scheduler 和 Worker Manager 仍在这个进程内，通过 Rust 接口和数据库协作。Worker 是另一个进程，主动建立 gRPC 双向流。

## 技术栈

| 领域 | 选择 |
| --- | --- |
| 语言 | Rust，edition 2021，rust-version 1.85 |
| 异步 | Tokio |
| HTTP | Axum 0.7 |
| 数据库 | SQLite WAL，SQLx 0.8 |
| 搜索 | FTS5 trigram |
| 配置 | TOML |
| 日志 | tracing |
| 模型 | 外部 OpenAI 兼容 API，测试用 Mock |
| 许可 | GPL-3.0-only |

Tonic 和 Protobuf 用于 Worker 双向流。配置了证书和私钥后，这条流使用 TLS，非环回绑定必须启用 TLS。管理界面是 `web/` 里的 React 应用，构建结果放在 `web/dist`，由 API 进程直接提供。

## 数据

十一个迁移位于 `crates/database/migrations`。0011 增加产物归属唯一索引和只保存环境变量名的 `secret_refs`。写路径是一个 actor：调用方把闭包送进有界通道，单连接执行并返回结果。读路径是连接池。事务不能包含网络请求。

标识使用 UUIDv7。时间使用 UTC 毫秒。费用使用整数微单位，0 表示该限制未启用。

## 执行

`AgentRuntime::handle_user_message` 完成需求 2 到需求 5 和需求 8。`AgentRuntime::decide_approval` 在 hash 一致时继续被拦住的 Run。`AgentRuntime::run_task` 完成需求 9。`AgentRuntime::delegate` 完成需求 10。每一轮模型调用前，运行时按需求 11 装入当前 Agent 可见的 active 记忆。`AgentRuntime::reflect` 完成需求 12。`AgentRuntime::ingest_event` 和 `tick_schedules` 完成需求 13。`AgentRuntime::accept_worker_hello` 和工具排队完成需求 14。模型返回工具调用时，先把该轮模型请求记为成功，再交给 Tool Gateway。内置 `echo`、`clock`、`delegate`、`remember`、`local_echo`、`local_fs`、`local_fs_write`、`local_shell` 和 `local_browser` 在启动时注册。名称以 `local_` 开头的工具执行位置是 worker，云端不代为执行。`local_fs` 的读取和列出是 auto，写入、shell 和浏览器需要审批。调度的 cron 是标准五段表达式。`http.delivery` 类型的 Outbox 发到外部 HTTP：连接失败可重试，发出后无法确认则标为 unknown 并不再重试。上下文版本号是 `context-builder-v0`。Token 估算是字符数除以 4。并发使用信号量和每个 Agent 的计数。软限制只记日志。Schema 校验目前支持对象、数组和标量类型，以及 required 与 additionalProperties。

委派先写一条 `agent_messages` 记录，再为目标创建私有 Thread。Thread 的 `metadata_json` 标记 `purpose=delegation`，因此这次 Run 的 `fork_type` 是 `delegation`，`trigger_type` 是 `agent`。工具路径把当前 Run 记为父 Run。HTTP 路径没有父 Run。目标上下文只含它自己的系统提示和这条指令。助手回复另写一条 `reply` 消息。委派回调返回装箱后的未来，避免和 Run 循环形成不能跨线程发送的递归类型。

记忆写入 `memories` 和只追加的 `memory_versions`。共享只经过 `memory_grants`。运行时每轮读取最多 20 条可见 active 记忆：当前 Agent 自己的、当前 Thread 用户的，以及授给二者的。预算不足时先丢掉重要性较低的记忆。`remember` 只能写当前 Agent 或当前对话用户。`prompt_hash` 仍只哈希原始系统提示词。

反思先写一条 `reflections` 记录和一条 `fork_type=reflection` 的 Run，Thread 与主 Run 分开。基础修订取开始时最新快照的 revision。主 Run 继续推进后，这条反思变为 stale。反思 Run 上的工具调用在模型请求结算后直接失败，不进入 Tool Gateway。`accept` 在主 Thread 追加 user 角色的 `context_injection`，`agent_run_id` 为空，因此它不属于主 Run。上下文快照把这类消息记入 `untrusted_sources`。`risk_based` 在工具执行成功的用户 Run 返回前自动再发起一条 final 反思，失败只记在反思上。启动恢复在 Run 和任务之后收口仍打开的反思。

任务没有单独的执行器。每个步骤向任务私有 Thread 发送一次用户消息，因此工具、取消和历史与普通对话共用一条路径。调度是串行的：同一时刻只有一个 ready 步骤进入 running。Thread 标识存在 `tasks.input_json` 的 `thread_id` 字段，步骤正文存在 `task_steps.input_json` 的 `content` 字段。启动恢复先处理 Run，再处理 running 任务，然后收口反思、继续未完成事件，检查一次到期调度，并核对心跳超时的 Worker。进程入口每秒再检查调度和 Worker；数据库关闭后循环退出。

事件写入 `events` 后才匹配 `triggers`。投递写入 `trigger_deliveries`，再进入 `outbox`。执行使用私有 Thread，`metadata_json.purpose` 为 `event`，因此 Run 的 `trigger_type` 是 `event`，不会按用户消息自动反思。模板渲染后的正文作为这条消息，不写入系统提示。调度只负责计算槽位和调用同一条事件入口。

启动时 `recover_incomplete_runs` 处理崩溃留下的 Run。已经 `started` 的模型请求改为 `unknown`。没有发出的 `running` Run 改为 `failed`。

## 接口

HTTP 见 `docs/API.md`。SSE 只用于服务端到客户端的文本和状态。错误码来自 `AppError::code()`，不靠解析错误字符串。

## 安全

密钥只以环境变量名进入配置和数据库。Webhook 和外部 HTTP 的签名在发送或校验时读取该变量，错误信息不回显密钥。Worker 配对码和凭据只存哈希。配置 `auth.password_env` 后，管理 API 需要会话和 CSRF。未配置 TLS 时，Worker gRPC 只能绑定环回地址。文件工具把路径限制在 Worker 自己的工作目录里。外部 HTTP 默认拒绝私网、环回、链路本地、CGNAT 和组播，并且不跟随重定向。

## 测试

单元测试覆盖状态机和配置。集成测试使用临时 SQLite 文件。模型测试使用 Mock 和本机 TCP 夹具。重新打开数据库的测试使用 `synchronous = FULL`。不要求真实 API Key。

## 未实现但已占位

工具定义、调用、权限、云端只读执行和审批恢复已经接入。任务的创建、依赖推进、失败策略、取消和 unknown 停止已经接入。委派和 Agent 消息投递已经接入。记忆的版本、授权、检索和上下文注入已经接入。反思的平行 Run、过期、只读和接受后注入已经接入。事件入口、Webhook HMAC、触发器投递、进程内 Outbox、外部 HTTP Outbox 和五段 cron 已经接入。Worker gRPC、可选 TLS、配对哈希、`local_echo`、文件、shell、浏览器和按内容哈希保存的产物已经接入。需要审批的 Worker 工具先停下，批准后才派发。单用户登录、CSRF 和 React 管理界面已经接入。产物可以按内容哈希显式共享，不复制文件。Reconciliation 每秒补投递，不重试 unknown。审计可以查询，表只追加。Secret Store 只登记环境变量名，主密钥不进数据库。独立上下文检查器在调用模型前拒绝外部正文进入系统轮次。`model_requests_limit` 限制同时进行的模型请求，默认 8。`worker_jobs_limit` 限制同时进行的 Worker 任务。`batch_size` 和 `batch_interval_ms` 用于排空写入队列，不合并事务。`default_max_iterations` 和 `default_max_tool_calls` 已用于工具循环。主密钥轮换只改环境变量名。凭据轮换只保存新哈希。Worker 可以按目录、主机和操作再收窄。管理界面有产物、密钥引用和审计页。真实供应商冒烟还没有。
