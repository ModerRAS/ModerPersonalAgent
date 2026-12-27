# 实施计划（V1 历史）

> **适用版本：V1 历史归档，不是 V2 待办清单。** 本页的 Phase 0～10 与任务状态记录 V1 已完成/历史工作，不代表 V2 已实现。V2 的当前状态见 [V2_STATUS.md](V2_STATUS.md)，V2 实施清单见 [tasks.md](../specs/personal-agent/tasks.md)（全部未完成；仅两个独立库先行落地且未接线），目标见 [design.md §V2](../specs/personal-agent/design.md) 与 ADR-038～054。不要再把本页的 V1 任务当作 `READY` 工作；V1 的 `local_browser`、共享网络单 Compose、池化 Worker 等已被取消或取代。

Phase 是里程碑。下表里的任务才是可验收单元。状态：`TODO`、`READY`、`IN_PROGRESS`、`BLOCKED`、`PARTIAL`、`REVIEW`、`DONE`。

## Phase 0：工程骨架

| ID | 标题 | 依赖 | 状态 |
| --- | --- | --- | --- |
| P0-01 | Rust Workspace、GPL-3.0-only、stable 工具链 | 无 | DONE |
| P0-02 | TOML 配置和校验，密钥只保存引用名 | P0-01 | DONE |
| P0-03 | SQLite WAL、外键、sqlx 迁移 0001–0008 | P0-01 | DONE |
| P0-04 | 单写入器，读连接池，短事务 | P0-03 | DONE |
| P0-05 | 健康检查、请求 ID、1 MB 请求体限制 | P0-02 | DONE |
| P0-06 | systemd 与示例配置 | P0-02 | DONE |

验收：`cargo test --workspace` 通过；空配置使用文档中的默认值；配置错误会拒绝启动。

## Phase 1：最小 Agent 闭环

| ID | 标题 | 依赖 | 状态 |
| --- | --- | --- | --- |
| P1-01 | Agent、不可变版本、启停和归档 | P0-03 | DONE |
| P1-02 | Thread 与 Message，完成后不可改写 | P0-03 | DONE |
| P1-03 | Agent Run 状态机和迁移历史 | P1-01 | DONE |
| P1-04 | Context Snapshot 与 Model Request | P1-03 | DONE |
| P1-05 | Mock Provider 与 OpenAI 兼容客户端 | P0-01 | DONE |
| P1-06 | 一轮 Runtime：上下文、预算、流式结果、取消 | P1-04, P1-05 | DONE |
| P1-07 | 最小 HTTP API | P1-06 | DONE |
| P1-08 | 启动时恢复未完成 Run | P1-06 | DONE |
| P1-09 | 用真实供应商密钥做一次线上冒烟 | P1-05 | TODO |

P1-05 的客户端已用本地 HTTP 夹具测试。P1-09 仍待有密钥的环境。

## Phase 2：工具与任务

| ID | 标题 | 依赖 | 状态 |
| --- | --- | --- | --- |
| P2-01 | Tool Definition、Schema 校验、云端只读工具 | P1-06 | DONE |
| P2-02 | Tool Call 持久化和权限策略 AUTO / APPROVAL / DENY | P2-01 | DONE |
| P2-03 | Task、Step、DAG 依赖、失败策略 | P1-03 | DONE |
| P2-04 | 幂等键、超时、取消、UNKNOWN 覆盖工具副作用 | P2-02, P2-03 | DONE |

P2-03 把每个步骤实现成任务私有 Thread 上的一次 Agent Run，按依赖顺序一次执行一个 ready 步骤。P2-04 覆盖幂等复用、超时、取消和 unknown，并且批准前会复核 payload hash。任务遇到 unknown 步骤会停止，不重试，也不启动新步骤。未注册、拒绝、参数不合法或执行位置不是 cloud 的调用不会执行处理函数。摘要不一致、拒绝或过期都不会调用处理函数。

## Phase 3：多 Agent

| ID | 标题 | 依赖 | 状态 |
| --- | --- | --- | --- |
| P3-01 | Router、专业 Agent、临时 Agent 的调度规则 | P1-01 | DONE |
| P3-02 | Agent Message Bus 与 Delegation | P3-01, P0-04 | DONE |
| P3-03 | 并发池与产物共享边界 | P3-02 | DONE |

P3-01 和 P3-02 允许 Router 与专业 Agent 把一条指令委派给一个启用中的专业或临时 Agent。临时 Agent 不能发起。不能委派给自己或 Router。同名 Agent 多于一个时拒绝。目标在新的私有 Thread 上运行，只看到指令，调用方只收到回复文本。委派中的 Run 不能再委派。相同幂等键直接返回原结果。目标结果为 unknown 时不自动重试。Run 的全局和单 Agent 并发上限已经在运行。模型请求使用 `model_requests_limit`，默认 8。产物共享不复制文件：操作者把 ready 产物显式链接给目标 Agent，关系是 `share`。目标已经有任意 Agent 链接时返回原关系，不新增。共享不会自动再传给其他 Agent。Worker 上传时会给该 Run 的 Agent 记一条 `produced`。`worker_jobs_limit` 限制同时进行的 Worker 任务。超出的任务留在队列里。

## Phase 4：记忆与上下文

| ID | 标题 | 依赖 | 状态 |
| --- | --- | --- | --- |
| P4-01 | 用户记忆、Agent 私有记忆、授权共享 | P0-03 | DONE |
| P4-02 | Memory Version 与 FTS5 检索接入 Context Builder | P4-01 | DONE |
| P4-03 | 上下文检查器 | P1-04, P4-02 | DONE |

P4-01 和 P4-02 把当前版本写入上下文。Agent 只能看到自己的记忆、当前对话用户的记忆，以及 `memory_grants` 显式授权的记忆。全文检索使用同一条可见性条件，不提供无主的全局搜索。版本只追加。读取授权不能修改。归档和 tombstone 不再注入。P4-03 的检查器独立于 Context Builder。系统轮次必须是第一条，且全文等于 Agent 提示词加上已授权记忆。历史里不能有 system 角色。`event`、`tool_call`、`tool_result`、`context_injection`、`reflection`、`approval` 和 `agent_message` 必须出现在 `untrusted_sources`，并且不能进入系统轮次。失败时 Run 在调用模型前结束，错误是“上下文检查未通过：外部内容不能进入系统提示”，不回显正文。接受反思写入的 `context_injection` 使用 user 角色。

## Phase 5：Reflection

| ID | 标题 | 依赖 | 状态 |
| --- | --- | --- | --- |
| P5-01 | Reflection Fork、base_revision、STALE | P1-06 | DONE |
| P5-02 | 只读约束和 Context Injection | P5-01 | DONE |
| P5-03 | Reflection 预算 | P5-01 | DONE |

反思是一条 `fork_type=reflection` 的平行 Run，写在新的私有 Thread 上。`base_revision` 是开始时的上下文快照修订。主 Run 的执行修订或更新的快照超过它时，反思变为 stale，不能接受。反思里的工具调用不会执行处理函数。`accept` 才在主 Thread 追加一条 user 角色的 `context_injection`，不改主 Run 的状态、结果和原有消息。`max_reflection_runs` 用尽返回预算错误，`max_parallel_runs` 用尽返回过载。默认策略 `risk_based` 只在成功的用户 Run 使用过工具后自动发起 final 反思；`manual` 只接受显式调用，`always` 在每次成功的用户 Run 后发起。启动时收口仍处于 pending 或 running 的反思记录。

## Phase 6：事件与 Webhook

| ID | 标题 | 依赖 | 状态 |
| --- | --- | --- | --- |
| P6-01 | Event Ingress、去重、先落库再返回 | P0-04 | DONE |
| P6-02 | GitHub HMAC 与通用 Webhook | P6-01 | DONE |
| P6-03 | Trigger 与 Delivery 记录 | P6-01 | DONE |
| P6-04 | Outbox Dispatcher | P0-04 | DONE |

事件先提交到 `events`，再匹配启用的触发器。相同外部 ID 返回已有事件，不另开 Run。没有外部 ID 时，在 `dedup_window_seconds` 内按来源名和载荷哈希去重。规则只认 `source_type`、`source_name`、`event_type` 和 `payload.<字段>`。`approval_policy=required` 的投递记为 skipped，不调用模型。签名失败的 Webhook 不插入事件。密钥只保存环境变量名。Outbox 领取 `trigger.dispatched`，同一投递已有 Thread 时不创建第二次 Run。Run 为 unknown 时投递失败且不重试。`http.delivery` 发到外部 HTTP，连接失败可重试，发出后无法确认则不再重试。

## Phase 7：调度与核对

| ID | 标题 | 依赖 | 状态 |
| --- | --- | --- | --- |
| P7-01 | 持久化 Scheduler，含时区和漏执行策略 | P6-03 | DONE |
| P7-02 | Reconciliation | P6-04, P1-08 | DONE |

调度任务写入 `scheduled_jobs`，到点后生成 `source_type=scheduler` 的事件，再走事件入口。`once` 的表达式是 Unix 毫秒。`interval` 是不小于 1000 的毫秒间隔。`cron` 接受五段表达式，支持星号、列表、范围和步长。日和星期都受限制时按或关系匹配。时区是 UTC、GMT 或 `UTC±小时[:分钟]`。`skip` 跳过错过的槽，`fire_once` 只补最近一个，`fire_all` 按顺序补，单次最多 8 个。外部 ID 是 `{job_id}:{scheduled_for}`。进程启动时检查一次。之后每秒调用 `reconcile`：先数出 unknown 的 Run、工具、Worker 任务和不再重试的 Outbox，并保持它们不动；再为缺少 Outbox 的已匹配或已派发投递补 `trigger.dispatched`，排空 Outbox，恢复事件，最后检查到期调度。只有真的补上投递、领走 Outbox、恢复事件或触发调度时才写审计。不合成 `source_type=reconciliation` 的新事件。`POST /reconciliation` 走同一条路径。

## Phase 8：Local Worker

| ID | 标题 | 依赖 | 状态 |
| --- | --- | --- | --- |
| P8-01 | Protobuf 与双向 gRPC | P2-02 | DONE |
| P8-02 | 配对、心跳、能力声明 | P8-01 | DONE |
| P8-03 | Job 派发、重连、UNKNOWN | P8-02 | DONE |

协议说明见 `docs/WORKER_PROTOCOL.md`。已实现的是 gRPC `Attach` 双向流、可选 TLS、配对码哈希、可吊销凭据、心跳超时、`local_echo`、文件、shell、浏览器、产物上传，以及已开始任务断线后进入 unknown。写入、shell 和浏览器需要审批。

## Phase 9：安全与界面

| ID | 标题 | 依赖 | 状态 |
| --- | --- | --- | --- |
| P9-01 | 单用户登录、Session、CSRF | P1-07 | DONE |
| P9-02 | Secret Store，主密钥不进数据库 | P0-02 | DONE |
| P9-03 | Approval 绑定 payload hash，一次性消费 | P2-02 | DONE |
| P9-04 | Audit 查询接口 | P0-03 | DONE |
| P9-05 | 管理界面 | P9-01, P1-07 | DONE |

配置 `auth.password_env` 后，除健康检查、登录和 Webhook 外，API 需要会话和 CSRF。密码只存在该环境变量里。未配置时只允许绑定环回地址，审批决定者记为 `local-operator`。管理界面在 `/`，由同一进程提供。P9-03 在批准前复核 payload hash，通过后写 `consumed_at`，重复决定不再次执行。P9-02 的 `secret_refs` 只有名字、用途和创建时间，没有密钥列，也不能更新。用途是 `model`、`webhook`、`http`、`operator`、`master` 或 `other`。请求体若带 `value`、`secret`、`password`、`api_key`、`token`、`credential` 或 `master_key`，返回 400，且错误不回显该值。`[secrets] master_key_env` 为空则不启用；非空时必须是环境变量名，启动时读取并要求至少 16 个字符，然后丢掉明文，再连接数据库。模型、Webhook 和外部 HTTP 在使用时才读环境变量。P9-04 只有 `GET /audit-logs`。审计详情拒绝密钥字段名。表上的触发器继续拒绝更新和删除。`personal-agent rotate-master-key --env 新变量名` 只替换环境变量名。`POST /workers/{id}/rotate-credential` 轮换凭据哈希。Worker 可以用目录、主机和操作列表再收窄权限。管理界面可以登记密钥引用、查询审计，并把产物共享给另一个 Agent。

## Phase 10：可靠性与发布

| ID | 标题 | 依赖 | 状态 |
| --- | --- | --- | --- |
| P10-01 | 数据库和 Artifact 一起备份、恢复演练 | P0-03 | DONE |
| P10-02 | 故障注入清单 | P2-04, P6-04, P8-03 | DONE |
| P10-03 | 16 个 Run、8 个模型请求的压力测试 | P1-06 | DONE |
| P10-04 | 安装和升级脚本 | P0-06, P10-01 | DONE |

`personal-agent backup --dest 目录` 在进程外执行：用 `VACUUM INTO` 写出 `agent.db`，复制 `artifacts/`，并写 `manifest.json`。不复制 WAL。目标不能嵌在产物目录里，也不接受符号链接。`personal-agent restore --from 目录` 只在数据库、WAL、SHM 都不存在且产物目录为空时复制回去，不启动服务。没有 HTTP 备份接口。故障清单由测试覆盖：模型响应丢失、工具超时、外部 HTTP 无法确认、Worker 在任务开始后断开、unknown 步骤停止任务，以及 Reconciliation 只投递一次且不重试 unknown。压力测试启动 16 个 Run，模型许可为 8，断言同时在途的模型请求峰值是 8，且 VmRSS 大于 0、小于 1 GiB。`deploy/install.sh` 安装二进制、示例配置和 systemd 单元。`--upgrade` 只替换二进制；已有配置、数据库和产物保持不动。测试用 `PREFIX` 和 `BINARY`，不调用真实的 systemctl。

## 依赖关系

P0 完成后才能做 P1。P2 依赖 P1 的 Run 和模型记录。P3 依赖 P1 的 Agent 身份。P4 可以在 P1 稳定后和 P3 并行，但要沿用现有 Agent、Thread、Message、Run 结构。P5 依赖 Runtime。P6 依赖写入器和 Outbox 表。P8 依赖工具调用记录。P9 的界面依赖 API。P10 最后做。
