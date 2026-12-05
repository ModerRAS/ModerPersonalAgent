# 实施状态

更新时间：2026-12-05 23:22 CST

长期目标：把系统做到 V1 可运行，并用进程级端到端测试守住启动、对话、流式输出、执行中取消、错误码和重启恢复。Tool Gateway 的云端只读路径和 Task Engine 已经可运行。协作、记忆、反思、事件、Worker、认证消费和界面仍未实现，目标保持进行中。

## 当前总体进度

Phase 0、第一轮对话闭环、Tool Gateway 的云端路径和 Task Engine 已经通过 `cargo test --workspace`。系统可以在单进程里创建 Agent、Thread、Message、Agent Run 和 Task，调用 Mock 模型，保存上下文快照，执行已注册的云端工具，按依赖推进步骤，并在数据库重新打开后保留历史。

这还不是 V1.0。多 Agent 协作、记忆写入、Reflection、事件、Scheduler、Local Worker、认证和 Web Console 都还没有执行引擎。审批只会把 Run 停在 waiting。

## 已完成阶段

- Phase 0：Workspace、配置、日志、Axum、SQLite WAL、八个迁移、单写入器、systemd 示例。
- Phase 1 的最小闭环：Agent Definition / Version、Thread、Message、Run、Context Snapshot、Model Request、Mock Provider、OpenAI 兼容客户端、Runtime、最小 HTTP API。
- Phase 2 的工具部分：Tool Definition、Schema 子集、云端只读 echo 和 clock、调用记录、auto / approval / deny、幂等复用、超时、执行中取消，以及 running 工具调用在重启后变为 unknown。
- Phase 2 的任务部分：Task、Step、依赖、fail_fast / continue_on_error / retry_then_fail / manual_recovery、幂等键、执行中取消，以及 unknown 步骤在启动后停止任务。

## 正在执行的阶段

没有进行中的实现任务。下一阶段是批准后的执行恢复。

## 阻塞问题

没有阻塞编译或测试的问题。真实模型供应商的计费和工具调用格式还没有用线上密钥验证，CI 不依赖 API Key。

## 下一步任务

1. 批准 waiting Run 后继续执行工具，并在执行前复核 payload hash。
2. P2-04 剩下的部分：步骤里的工具副作用已经遵守幂等、超时和 UNKNOWN。批准后的恢复还不在这条路径上。
3. P3-01 多 Agent 调度。
4. P9-01 在绑定非本机地址之前加入登录和 Session。当前 API 没有认证。

## 最近一次测试结果

命令：`cargo test --workspace -- --test-threads=8`

结果：`cargo test --workspace` 71 项通过、0 失败，其中包括 `crates/app/tests/e2e.rs` 的 6 个进程级端到端测试。`cargo clippy --workspace --all-targets -- -D warnings` 通过。时间是 2026-12-05 23:22 CST。

没有跑真实供应商、浏览器界面、压力测试或故障注入全集。Web 界面本轮不存在，因此没有做浏览器验证。

## 已实现但不等于完成的部分

- `model_requests_limit` 和 `worker_jobs_limit` 已解析，运行时还没有使用。`default_max_iterations` 和 `default_max_tool_calls` 会限制工具循环。
- `batch_size` 和 `batch_interval_ms` 已解析。写入器不合并无关事务。
- Agent Run 软限制只会记警告。硬限制和单 Agent 上限会拒绝新的 Run。
- `GET /api/v1/runs/{id}/events` 回放已保存的助手文本，不是实时扇出。实时增量在 `POST /threads/{id}/messages` 且 `stream: true` 时提供。
- 数据库里已经有记忆、事件、Worker 和 Outbox 表。任务表已经有执行器。协作、记忆、事件和 Worker 没有执行模块。审批表会在工具等待时写入 pending 记录。
- 启动时先恢复 Run：已经发出的模型请求标成 UNKNOWN，running 的工具调用标成 UNKNOWN，两者都没有的 RUNNING 标成 FAILED。然后恢复 running 的任务。步骤对应的 Run 是 unknown 时，任务标成 unknown，不自动继续，也不重试。不会把 RUNNING 重置成 PENDING。

## 不要在下一轮做的事

不要引入 Redis、PostgreSQL、NATS、Kafka、Temporal 或 Kubernetes。不要把每个模块拆成独立进程。不要在没有测试的情况下把后续 Phase 标成完成。
