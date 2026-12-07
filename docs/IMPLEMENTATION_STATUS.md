# 实施状态

更新时间：2026-12-06 11:48 CST

长期目标里的工具执行、任务、多 Agent 协作、记忆、反思、事件与调度、本地 Worker、认证审批和管理界面都已经可运行，并且有自动化测试。产物可以按内容哈希共享给指定 Agent。上下文在调用模型前由独立检查器复核。每秒 Reconciliation 补投递，不重试 unknown。Secret Store 只登记环境变量名。审计可以查询，表仍然只追加。数据库和产物可以一起备份、恢复。安装脚本升级时只替换二进制。

## 当前总体进度

Phase 0 到 Phase 10 的工程项里，除 P1-09 外都已有实现和测试。系统可以在单进程里创建 Agent、Thread、Message、Agent Run 和 Task，调用 Mock 模型，保存上下文快照，执行已注册的云端工具，按依赖推进步骤，并在数据库重新打开后保留历史。等待审批的工具只有在 payload hash 一致时才会执行，然后继续原来的 Run。Router 和专业 Agent 可以把一条指令委派给另一个专业或临时 Agent；对方只看到这条指令，调用方只拿回复。Agent 只会把自己的记忆、当前对话用户的记忆，以及显式授权的记忆放进上下文。调用模型前，独立检查器要求系统轮次只等于 Agent 提示词和已授权记忆。反思使用单独的 Run 和私有 Thread，不改主 Run；接受后以 user 角色注入一条 context_injection。事件先写入数据库，外部 ID 或载荷哈希重复时返回原记录。匹配的触发器经 Outbox 启动一次 `trigger_type=event` 的 Run。调度到点后走同一条入口。进程每秒做一次 Reconciliation：补缺失的 Outbox、排空队列、恢复事件、检查到期调度，并保持 unknown 不动。Worker 主动连上双向 gRPC。没有同时配置证书和私钥时只能绑定环回地址；配置后使用 TLS。配对码和长期凭据只存哈希。`local_echo`、文件读取、shell 和浏览器在 Worker 上执行，云端不代跑。写入、shell 和浏览器要先审批。读到的文件按内容哈希上传，并记到该 Run 的 Agent。操作者可以把 ready 产物显式共享给另一个 Agent，不复制文件。配置 `auth.password_env` 后，管理 API 需要会话和 CSRF，审批决定者是已登录操作者。`/` 提供 React 管理界面。cron 接受标准五段表达式。Outbox 可以把 `http.delivery` 发到外部 HTTP；连接失败可重试，发出后无法确认则不再重试。模型密钥、Webhook、外部 HTTP 和主密钥都只保存环境变量名。`personal-agent backup` 和 `restore` 一起处理数据库与产物。`deploy/install.sh` 安装或升级，升级不覆盖配置、数据库和产物。

未配置 `auth.password_env` 时，HTTP 仍是本机开放模式。

## 已完成阶段

- Phase 0：Workspace、配置、日志、Axum、SQLite WAL、十一个迁移、单写入器、systemd 示例。
- Phase 1 的最小闭环：Agent Definition / Version、Thread、Message、Run、Context Snapshot、Model Request、Mock Provider、OpenAI 兼容客户端、Runtime、最小 HTTP API。
- Phase 2 的工具部分：Tool Definition、Schema 子集、云端只读 echo 和 clock、调用记录、auto / approval / deny、幂等复用、超时、执行中取消、running 工具调用在重启后变为 unknown，以及批准时复核 payload hash 后继续执行。
- Phase 2 的任务部分：Task、Step、依赖、fail_fast / continue_on_error / retry_then_fail / manual_recovery、幂等键、执行中取消，以及 unknown 步骤在启动后停止任务。
- Phase 3：委派规则，以及产物共享。Run 有全局和单 Agent 上限。模型请求有并发上限，默认 8。共享是显式的 `artifact_links` 关系，不复制字节，也不自动传给第三方。
- Phase 4：记忆、版本、授权、FTS，以及独立上下文检查器。检查失败时 Run 记为 failed，不调用模型，错误不包含外部正文。
- Phase 5：平行反思。记录基础修订和快照。主 Run 继续时反思变为 stale，不能执行工具，也不能改主 Run。接受后才注入一条 user 角色的 context_injection。次数和平行数有上限。
- Phase 6：事件先落库再投递。外部 ID 去重，没有外部 ID 时按来源名和载荷哈希去重。触发器规则匹配后写投递记录。需要审批的触发器只记 skipped，不调用模型。通用 Webhook 和 GitHub Webhook 用 HMAC 校验，签名不对不落库。Outbox 领取进程内投递，也可以把 `http.delivery` 发到外部 HTTP。未知结果不自动重试。
- Phase 7：once、interval 和五段 cron，以及 Reconciliation。漏执行按 skip、fire_once 或 fire_all 处理。启动时检查一次，之后每秒 `reconcile`。
- Phase 8 的 Worker 部分：gRPC 双向流、可选 TLS、一次性配对码、可吊销的凭据哈希、心跳超时、按能力派发、断线后未开始任务重排、已开始任务进入 unknown。本机能力包括回声、文件、shell 和浏览器。产物按内容哈希保存。
- Phase 9：单用户登录、HttpOnly 会话、CSRF、登录频率限制。审批决定者是已登录操作者，批准时复核 payload hash 并一次性消费。Secret Store 没有密钥列。审计查询是只读的。React 管理界面由进程提供。
- Phase 10：`VACUUM INTO` 备份数据库并复制产物，恢复拒绝覆盖已有数据。故障注入由现有 unknown 测试和 Reconciliation 测试覆盖。16 个 Run、最多 8 个同时模型请求，且进程 VmRSS 低于 1 GiB。安装脚本支持升级且不替换数据。

## 正在执行的阶段

没有进行中的实现任务。

## 阻塞问题

没有阻塞编译或测试的问题。真实模型供应商的计费和工具调用格式还没有用线上密钥验证。CI 不依赖 API Key。

## 下一步任务

1. P1-09 用真实供应商密钥做一次线上冒烟。当前没有密钥，测试和 CI 不能依赖它。
2. `worker_jobs_limit` 仍只校验大于 0，运行时没有按它限制 Worker 任务。`batch_size` 和 `batch_interval_ms` 也还没有用于合并写入。
3. 主密钥轮换、凭据轮换，以及按目录、主机和操作类型的更细权限还没有单独流程。管理界面还没有产物共享、密钥登记和审计查询页面。

## 最近一次测试结果

命令：`cargo test --workspace`

结果：130 项通过、0 失败。其中包括 `crates/app/tests/e2e.rs` 的 21 个进程级端到端测试，以及 `crates/agent-runtime/tests/concurrency.rs` 的 16 Run / 8 模型请求 / 1 GiB 压力测试。`cargo clippy --workspace --all-targets -- -D warnings` 通过。时间是 2026-12-06 11:48 CST。

CI 在 `.github/workflows/ci.yml`。`push` 和 `pull_request` 上运行 `cargo fmt --check`、`cargo clippy --workspace --all-targets -- -D warnings` 和 `cargo test --workspace`。不配置模型 API Key。

这次没有改 Web 界面，所以没有做浏览器走查。

## 已实现但不等于完成的部分

- `model_requests_limit` 已用于模型调用的信号量，默认 8，许可在工具派发前释放。`worker_jobs_limit` 已解析且必须大于 0，运行时还没有使用。`default_max_iterations` 和 `default_max_tool_calls` 会限制工具循环。
- `batch_size` 和 `batch_interval_ms` 已解析。写入器不合并无关事务。
- Agent Run 软限制只会记警告。硬限制和单 Agent 上限会拒绝新的 Run。
- `GET /api/v1/runs/{id}/events` 回放已保存的助手文本，不是实时扇出。实时增量在 `POST /threads/{id}/messages` 且 `stream: true` 时提供。
- 数据库里已经有事件、Worker、Outbox、产物和审计表，迁移 0011 增加产物归属唯一索引和 `secret_refs`。事件、触发器、投递、订阅、调度、进程内 Outbox、外部 HTTP Outbox 和 Reconciliation 已经有执行器。Worker 可以配对、派发，并回写回声、文件、shell 和浏览器结果。产物按内容哈希保存，并可以显式共享。审批会在工具等待时写入 pending 记录；批准、拒绝和过期都会落库。通过时写入 `consumed_at`，摘要不一致时不改状态、不执行。
- 委派不复制对方的 Thread。目标 Run 若仍在 waiting，工具结果只报告 `waiting`，不把对方历史交回调用方。产物共享不复制对方的对话或文件字节。
- 启动时先恢复 Run：已经发出的模型请求标成 UNKNOWN，running 的工具调用标成 UNKNOWN，两者都没有的 RUNNING 标成 FAILED。然后恢复 running 的任务，再收口反思，再投递仍是 received 或 processing 的事件，检查一次到期调度，并核对心跳超时的 Worker。之后每秒 Reconciliation。步骤对应的 Run 是 unknown 时，任务标成 unknown，不自动继续，也不重试。不会把 RUNNING 重置成 PENDING。事件 Run 为 unknown 时，投递记为失败，不自动再跑一次。

## 不要在下一轮做的事

不要引入 Redis、PostgreSQL、NATS、Kafka、Temporal 或 Kubernetes。不要把每个模块拆成独立进程。不要在没有测试的情况下把后续工作标成完成。不要为了 P1-09 把真实 API Key 放进测试或 CI。
