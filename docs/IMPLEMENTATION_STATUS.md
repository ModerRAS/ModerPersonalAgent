# 实施状态

更新时间：2026-12-06 00:16 CST

长期目标：把系统做到 V1 可运行，并用进程级端到端测试守住启动、对话、流式输出、执行中取消、错误码和重启恢复。Tool Gateway、任务执行、审批恢复、多 Agent 委派、记忆授权和反思已经可运行。事件、Worker、登录和界面仍未实现，目标保持进行中。

## 当前总体进度

Phase 0、第一轮对话闭环、Tool Gateway、Task Engine、审批恢复、多 Agent 委派、记忆授权和反思已经通过 `cargo test --workspace`。系统可以在单进程里创建 Agent、Thread、Message、Agent Run 和 Task，调用 Mock 模型，保存上下文快照，执行已注册的云端工具，按依赖推进步骤，并在数据库重新打开后保留历史。等待审批的工具只有在 payload hash 一致时才会执行，然后继续原来的 Run。Router 和专业 Agent 可以把一条指令委派给另一个专业或临时 Agent；对方只看到这条指令，调用方只拿回复。Agent 只会把自己的记忆、当前对话用户的记忆，以及显式授权的记忆放进上下文。反思使用单独的 Run 和私有 Thread，不改主 Run；只有接受后才把发现注入后续上下文。

这还不是 V1.0。事件、Scheduler、Local Worker、登录和 Web Console 都还没有执行引擎。产物共享也还没有。

## 已完成阶段

- Phase 0：Workspace、配置、日志、Axum、SQLite WAL、八个迁移、单写入器、systemd 示例。
- Phase 1 的最小闭环：Agent Definition / Version、Thread、Message、Run、Context Snapshot、Model Request、Mock Provider、OpenAI 兼容客户端、Runtime、最小 HTTP API。
- Phase 2 的工具部分：Tool Definition、Schema 子集、云端只读 echo 和 clock、调用记录、auto / approval / deny、幂等复用、超时、执行中取消、running 工具调用在重启后变为 unknown，以及批准时复核 payload hash 后继续执行。
- Phase 2 的任务部分：Task、Step、依赖、fail_fast / continue_on_error / retry_then_fail / manual_recovery、幂等键、执行中取消，以及 unknown 步骤在启动后停止任务。
- Phase 3 的委派部分：Router 和专业 Agent 可委派，临时 Agent 不能发起，不能委派给自己或 Router。目标使用新的私有 Thread，只接收指令，只返回回复。相同幂等键不重新执行。目标结果 unknown 时不自动重试。一层委派不能再委派。
- Phase 4 的记忆部分：用户记忆和 Agent 私有记忆、不可变版本、显式授权、FTS 检索，以及把当前可见记忆注入上下文。归档后不再注入。读取授权不能修改。
- Phase 5：平行反思。记录基础修订和快照。主 Run 继续时反思变为 stale，不能执行工具，也不能改主 Run。接受后才注入一条 context_injection。次数和平行数有上限。

## 正在执行的阶段

没有进行中的实现任务。下一阶段是事件入口。

## 阻塞问题

没有阻塞编译或测试的问题。真实模型供应商的计费和工具调用格式还没有用线上密钥验证，CI 不依赖 API Key。

## 下一步任务

1. P6-01 事件入口：先落库、按来源去重，再返回。
2. P3-03 产物共享。并发上限已经存在，产物共享还没有。
3. P9-01 在绑定非本机地址之前加入登录和 Session。当前 API 没有认证，审批决定者记为 `local-operator`。

## 最近一次测试结果

命令：`cargo test --workspace -- --test-threads=8`

结果：`cargo test --workspace` 91 项通过、0 失败，其中包括 `crates/app/tests/e2e.rs` 的 11 个进程级端到端测试。`cargo clippy --workspace --all-targets -- -D warnings` 通过。时间是 2026-12-06 00:16 CST。

没有跑真实供应商、浏览器界面、压力测试或故障注入全集。Web 界面本轮不存在，因此没有做浏览器验证。

## 已实现但不等于完成的部分

- `model_requests_limit` 和 `worker_jobs_limit` 已解析，运行时还没有使用。`default_max_iterations` 和 `default_max_tool_calls` 会限制工具循环。
- `batch_size` 和 `batch_interval_ms` 已解析。写入器不合并无关事务。
- Agent Run 软限制只会记警告。硬限制和单 Agent 上限会拒绝新的 Run。
- `GET /api/v1/runs/{id}/events` 回放已保存的助手文本，不是实时扇出。实时增量在 `POST /threads/{id}/messages` 且 `stream: true` 时提供。
- 数据库里已经有事件、Worker 和 Outbox 表。任务表、Agent 消息、记忆和反思已经有执行器。事件和 Worker 没有执行模块。审批会在工具等待时写入 pending 记录；批准、拒绝和过期都会落库。通过时写入 `consumed_at`，摘要不一致时不改状态、不执行。
- 委派不复制对方的 Thread。目标 Run 若仍在 waiting，工具结果只报告 `waiting`，不把对方历史交回调用方。产物共享还没有实现。
- 启动时先恢复 Run：已经发出的模型请求标成 UNKNOWN，running 的工具调用标成 UNKNOWN，两者都没有的 RUNNING 标成 FAILED。然后恢复 running 的任务。步骤对应的 Run 是 unknown 时，任务标成 unknown，不自动继续，也不重试。不会把 RUNNING 重置成 PENDING。

## 不要在下一轮做的事

不要引入 Redis、PostgreSQL、NATS、Kafka、Temporal 或 Kubernetes。不要把每个模块拆成独立进程。不要在没有测试的情况下把后续 Phase 标成完成。
