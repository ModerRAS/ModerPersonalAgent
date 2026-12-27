# 数据模型（V1 现状快照）

> **适用版本：V1 现状（可运行，已冻结），不是 V2 目标数据模型。** 下文记录审计基线 `HEAD 0846cfb` 时的 V1 十一个迁移与 SQLite 内联消息、`message_parts`、`agent_messages`、FTS5 等已实现 schema；其后并行 V1 修复新增的迁移以 `crates/database/migrations/` 为准，未纳入本摘要。V2 目标已由 [design.md §V2](../specs/personal-agent/design.md) 与 ADR-038～041/045/053 取代：Thread 历史改为追加式 JSONL，SQLite 只作控制面，大对象内容寻址外置，删除 FTS 与旧消息表，并重建初始 schema（不保留兼容迁移）。当前权威状态见 [V2_STATUS.md](V2_STATUS.md)。

事实来源是 `crates/database/migrations/`。下面是审计基线 `HEAD 0846cfb` 的 V1 十一个迁移的约束摘要（不是 V2 目标 schema）。改 V1 表时先加迁移，再改这段说明；V2 实施时按 ADR-038～041 重建。

通用约定：主键 TEXT，存 UUIDv7。时间是 UTC Unix 毫秒 INTEGER。JSON 列使用 `json_valid()`。可空幂等键使用部分唯一索引，避免多个 NULL 互相冲突。

## 0001 核心

- `model_profiles`：供应商、endpoint、模型名、`secret_ref`、参数、超时、上下文长度。状态 `active` 或 `disabled`。
- `agents`：`router`、`specialist`、`temporary`。状态 `active`、`disabled`、`archived`。归档必须带 `archived_at`。
- `agent_versions`：`(agent_id, version)` 唯一，`(agent_id, id)` 唯一。更新触发器拒绝改写历史版本。
- `agent_active_versions`：复合外键保证当前版本属于该 Agent。
- `threads`：一个 Thread 只属于一个 Agent。`(id, owner_agent_id)` 唯一，供消息外键使用。

## 0002 执行

- `tasks`：幂等键非空时唯一。状态包含 `unknown`。
- `task_steps`：`(task_id, step_index)` 唯一。
- `task_step_dependencies`：依赖必须属于同一个 Task，并且不能依赖自己。应用层还要检查环。
- `agent_runs`：版本、Thread 和 Agent 通过复合外键对齐。`fork_type` 为 `normal`、`reflection`、`review`、`delegation`。`trigger_type` 为 `user`、`agent`、`schedule`、`event`、`reflection`、`system`。
- `messages`：`(thread_id, sequence)` 唯一。`(thread_id, agent_id)` 必须等于 Thread 的所有者。`agent_run_id` 非空时必须和 Run 的 Agent、Thread 一致。`complete` 后内容不可改。
- `context_snapshots`：`(agent_run_id, revision)` 唯一。
- `model_requests`：`(logical_call_id, attempt_number)` 唯一。状态 `pending`、`started`、`succeeded`、`failed`、`unknown`。
- `tool_definitions`、`tool_versions`、`tool_calls`：工具定义版本化。调用必须能回到发起它的 Model Request。

## 0003 协作

- `run_state_transitions`：追加状态历史。
- `agent_messages`：非空幂等键唯一。
- `reflections`：记录 parent run、base revision 和 base snapshot。

## 0004 记忆

- `memories.owner_type` 只有 `user` 和 `agent`。
- `memory_versions` 不可覆盖。
- `memory_grants` 单独授权，不因为 Agent 协作自动共享。

## 0005 事件

- `events`：`(source_name, external_event_id)` 在外部 ID 非空时唯一。
- `triggers`、`trigger_deliveries`：一个事件和一个触发器只有一条投递记录。
- `subscriptions`：保存 `secret_ref`，不保存明文 secret。
- `scheduled_jobs`：时区非空。漏执行策略是 `skip`、`fire_once`、`fire_all`。
- `scheduled_occurrences`：`(scheduled_job_id, scheduled_for)` 唯一。

## 0006 Worker

- `workers` 状态：`pairing`、`online`、`offline`、`disabled`、`revoked`。没有长期明文凭据列。
- `worker_jobs`：分派前 `worker_id` 可以为空。非空幂等键唯一。
- `worker_job_attempts`：每次派发单独记录，不覆盖第一次失败。

## 0009 Worker 凭据

- `worker_pairing_codes` 只保存配对码的 SHA-256。明文只在创建响应里出现一次。过期或已消费的码不能再次使用。
- `worker_credentials` 只保存长期凭据的 SHA-256。吊销 Worker 时，仍为 active 的凭据一并标为 revoked。

## 0010 登录会话

- `operator_sessions` 只保存会话令牌和 CSRF 的 SHA-256。密码不进数据库。吊销写入 `revoked_at`，过期会话不能继续使用。

## 0007 文件与安全

- `artifacts`、`artifact_links`：文件本体不进 SQLite。关联表表达归属。`(artifact_id, owner_type, owner_id, relation_type)` 唯一。Agent 列表只看 `owner_type=agent`。共享关系是 `share`，Worker 产出是 `produced`，上传是 `upload`。共享不复制文件。
- `approvals`：状态不含 `consumed`。消费时间在 `consumed_at`。
- `audit_logs`：追加触发器拒绝更新和删除。
- `outbox`：至少一次投递。`trigger.dispatched` 在进程内启动 Run。`http.delivery` 发到外部 HTTP。连接失败可以重试；请求已经发出但响应无法确认时记为 failed，`last_error` 以 `unknown:` 开头，并且不再领取。
- `usage_ledger`：Token 和费用。费用是整数微单位。

## 0008 搜索

`messages_fts` 和 `memory_versions_fts` 是外部内容 FTS5 trigram 索引，使用表的 INTEGER rowid。删除或消息内容变化时由触发器维护。索引可以重建，不能把它当成事实来源。

## 0011 共享与密钥引用

- `artifact_links_owner_uidx` 保证同一归属只有一条关系。
- `secret_refs` 保存 `name` 和 `purpose`。`purpose` 只能是 `model`、`webhook`、`http`、`operator`、`master` 或 `other`。没有密钥列。触发器拒绝更新，删除没有开放接口。

## 写入

写操作经过 `Database::write`。读操作使用 `read_pool`。生产建议 `journal_mode = WAL`、`synchronous = NORMAL`、`foreign_keys = ON`、`busy_timeout = 5000`。
