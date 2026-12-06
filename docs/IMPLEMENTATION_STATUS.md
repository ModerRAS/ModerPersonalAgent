# 实施状态

更新时间：2026-12-06 10:17 CST

长期目标里的工具执行、任务、多 Agent 协作、记忆、反思、事件与调度、本地 Worker、认证审批和管理界面都已经可运行，并且有自动化测试。进程级端到端测试覆盖启动、健康检查、对话、流式输出、执行中取消、错误码、优雅退出后的历史，以及重启后把已经发出的模型请求标为 unknown。

## 当前总体进度

Phase 0、第一轮对话闭环、Tool Gateway、Task Engine、审批恢复、多 Agent 委派、记忆授权、反思、事件入口和调度已经通过 `cargo test --workspace`。系统可以在单进程里创建 Agent、Thread、Message、Agent Run 和 Task，调用 Mock 模型，保存上下文快照，执行已注册的云端工具，按依赖推进步骤，并在数据库重新打开后保留历史。等待审批的工具只有在 payload hash 一致时才会执行，然后继续原来的 Run。Router 和专业 Agent 可以把一条指令委派给另一个专业或临时 Agent；对方只看到这条指令，调用方只拿回复。Agent 只会把自己的记忆、当前对话用户的记忆，以及显式授权的记忆放进上下文。反思使用单独的 Run 和私有 Thread，不改主 Run；只有接受后才把发现注入后续上下文。事件先写入数据库，外部 ID 或载荷哈希重复时返回原记录。匹配的触发器经 Outbox 启动一次 `trigger_type=event` 的 Run。调度到点后走同一条入口。Worker 主动连上双向 gRPC。没有同时配置证书和私钥时只能绑定环回地址；配置后使用 TLS。配对码和长期凭据只存哈希。`local_echo`、文件读取、shell 和浏览器在 Worker 上执行，云端不代跑。写入、shell 和浏览器要先审批。读到的文件按内容哈希上传。还没开始的任务断线后重新排队；已经开始的任务标为 unknown，不自动再执行。配置 `auth.password_env` 后，管理 API 需要会话和 CSRF，审批决定者是已登录操作者。`/` 提供 React 管理界面。cron 接受标准五段表达式。Outbox 可以把 `http.delivery` 发到外部 HTTP；连接失败可重试，发出后无法确认则不再重试。

产物在 Agent 之间共享、独立的上下文检查器和 Reconciliation 还没有。Secret Store 还没有。未配置 `auth.password_env` 时，HTTP 仍是本机开放模式。

## 已完成阶段

- Phase 0：Workspace、配置、日志、Axum、SQLite WAL、十个迁移、单写入器、systemd 示例。
- Phase 1 的最小闭环：Agent Definition / Version、Thread、Message、Run、Context Snapshot、Model Request、Mock Provider、OpenAI 兼容客户端、Runtime、最小 HTTP API。
- Phase 2 的工具部分：Tool Definition、Schema 子集、云端只读 echo 和 clock、调用记录、auto / approval / deny、幂等复用、超时、执行中取消、running 工具调用在重启后变为 unknown，以及批准时复核 payload hash 后继续执行。
- Phase 2 的任务部分：Task、Step、依赖、fail_fast / continue_on_error / retry_then_fail / manual_recovery、幂等键、执行中取消，以及 unknown 步骤在启动后停止任务。
- Phase 3 的委派部分：Router 和专业 Agent 可委派，临时 Agent 不能发起，不能委派给自己或 Router。目标使用新的私有 Thread，只接收指令，只返回回复。相同幂等键不重新执行。目标结果 unknown 时不自动重试。一层委派不能再委派。
- Phase 4 的记忆部分：用户记忆和 Agent 私有记忆、不可变版本、显式授权、FTS 检索，以及把当前可见记忆注入上下文。归档后不再注入。读取授权不能修改。
- Phase 5：平行反思。记录基础修订和快照。主 Run 继续时反思变为 stale，不能执行工具，也不能改主 Run。接受后才注入一条 context_injection。次数和平行数有上限。
- Phase 6：事件先落库再投递。外部 ID 去重，没有外部 ID 时按载荷哈希和时间窗去重。触发器规则匹配后写投递记录。需要审批的触发器只记 skipped，不调用模型。通用 Webhook 和 GitHub Webhook 用 HMAC 校验，签名不对不落库。Outbox 领取进程内投递，也可以把 `http.delivery` 发到外部 HTTP。未知结果不自动重试。
- Phase 7 的调度部分：once、interval 和五段 cron。漏执行按 skip、fire_once 或 fire_all 处理。启动时检查一次，进程内每秒再检查一次。
- Phase 8 的 Worker 部分：gRPC 双向流、可选 TLS、一次性配对码、可吊销的凭据哈希、心跳超时、按能力派发、断线后未开始任务重排、已开始任务进入 unknown。本机能力包括回声、文件、shell 和浏览器。产物按内容哈希保存。
- Phase 9 的认证和界面：单用户登录、HttpOnly 会话、CSRF、登录频率限制。审批决定者是已登录操作者。React 管理界面由进程提供，可创建 Agent、对话、发消息并处理审批。

## 正在执行的阶段

没有进行中的实现任务。下一阶段是产物共享和 Reconciliation。

## 阻塞问题

没有阻塞编译或测试的问题。真实模型供应商的计费和工具调用格式还没有用线上密钥验证，CI 不依赖 API Key。

## 下一步任务

1. P3-03 产物共享。上传和内容寻址已经存在，Agent 之间的共享还没有。
2. P7-02 Reconciliation。
3. Secret Store 和审计查询。

## 最近一次测试结果

命令：`cargo test --workspace -- --test-threads=8`

结果：`cargo test --workspace` 115 项通过、0 失败，其中包括 `crates/app/tests/e2e.rs` 的 19 个进程级端到端测试。`cargo clippy --workspace --all-targets -- -D warnings` 通过。时间是 2026-12-06 10:12 CST。

浏览器里核对过 React 管理界面：登录、创建 Agent 后下拉框选中新建项、发送消息并看到回声、审批空态、退出，以及 390 宽的页面没有挡住标题。没有跑真实供应商、压力测试或故障注入全集。

## 已实现但不等于完成的部分

- `model_requests_limit` 和 `worker_jobs_limit` 已解析，运行时还没有使用。`default_max_iterations` 和 `default_max_tool_calls` 会限制工具循环。
- `batch_size` 和 `batch_interval_ms` 已解析。写入器不合并无关事务。
- Agent Run 软限制只会记警告。硬限制和单 Agent 上限会拒绝新的 Run。
- `GET /api/v1/runs/{id}/events` 回放已保存的助手文本，不是实时扇出。实时增量在 `POST /threads/{id}/messages` 且 `stream: true` 时提供。
- 数据库里已经有事件、Worker 和 Outbox 表。事件、触发器、投递、订阅、调度、进程内 Outbox 和外部 HTTP Outbox 已经有执行器。Worker 可以配对、派发，并回写回声、文件、shell 和浏览器结果。产物按内容哈希保存，还不能在 Agent 之间共享。审批会在工具等待时写入 pending 记录；批准、拒绝和过期都会落库。通过时写入 `consumed_at`，摘要不一致时不改状态、不执行。
- 委派不复制对方的 Thread。目标 Run 若仍在 waiting，工具结果只报告 `waiting`，不把对方历史交回调用方。产物共享还没有实现。
- 启动时先恢复 Run：已经发出的模型请求标成 UNKNOWN，running 的工具调用标成 UNKNOWN，两者都没有的 RUNNING 标成 FAILED。然后恢复 running 的任务，再收口反思，再投递仍是 received 或 processing 的事件，检查一次到期调度，并核对心跳超时的 Worker。步骤对应的 Run 是 unknown 时，任务标成 unknown，不自动继续，也不重试。不会把 RUNNING 重置成 PENDING。事件 Run 为 unknown 时，投递记为失败，不自动再跑一次。

## 不要在下一轮做的事

不要引入 Redis、PostgreSQL、NATS、Kafka、Temporal 或 Kubernetes。不要把每个模块拆成独立进程。不要在没有测试的情况下把后续 Phase 标成完成。
