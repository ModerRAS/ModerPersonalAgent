# 技术方案

> **适用版本（2026-12-27 标注）：** 本行以下至下一条分隔线前的 V1 章节是 **V1 已实现范围的历史记录（已冻结）**，不是 V2 目标或待办。V1 的 `local_browser`、`browser_bin`、`host_allow`、浏览器环回豁免等浏览器工具抽象已被 ADR-048 从 V2 删除，不得据此恢复成 V2 设计；V2 目标见下方 `# V2 目标设计` 章节（待实施）。当前状态见 [docs/V2_STATUS.md](../../docs/V2_STATUS.md)。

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

`AgentRuntime::handle_user_message` 完成需求 2 到需求 5 和需求 8。`AgentRuntime::decide_approval` 在 hash 一致时继续被拦住的 Run。`AgentRuntime::run_task` 完成需求 9。`AgentRuntime::delegate` 完成需求 10。每一轮模型调用前，运行时按需求 11 装入当前 Agent 可见的 active 记忆。`AgentRuntime::reflect` 完成需求 12。`AgentRuntime::ingest_event` 和 `tick_schedules` 完成需求 13。`AgentRuntime::accept_worker_hello` 和工具排队完成需求 14。模型返回工具调用时，先把该轮模型请求记为成功，再交给 Tool Gateway。内置 `echo`、`clock`、`delegate`、`remember`、`local_echo`、`local_fs`、`local_fs_write`、`local_shell` 和 `local_browser`（仅 V1 历史；ADR-048 已从 V2 删除）在启动时注册。名称以 `local_` 开头的工具执行位置是 worker，云端不代为执行。`local_fs` 的读取和列出是 auto，写入、shell 和浏览器（V1 历史）需要审批。调度的 cron 是标准五段表达式。`http.delivery` 类型的 Outbox 发到外部 HTTP：连接失败可重试，发出后无法确认则标为 unknown 并不再重试。上下文版本号是 `context-builder-v0`。Token 估算是字符数除以 4。并发使用信号量和每个 Agent 的计数。软限制只记日志。Schema 校验目前支持对象、数组和标量类型，以及 required 与 additionalProperties。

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

## V1 已实现范围（历史）

工具定义、调用、权限、云端只读执行和审批恢复已经接入。任务的创建、依赖推进、失败策略、取消和 unknown 停止已经接入。委派和 Agent 消息投递已经接入。记忆的版本、授权、检索和上下文注入已经接入。反思的平行 Run、过期、只读和接受后注入已经接入。事件入口、Webhook HMAC、触发器投递、进程内 Outbox、外部 HTTP Outbox 和五段 cron 已经接入。Worker gRPC、可选 TLS、配对哈希、`local_echo`、文件、shell、按内容哈希保存的产物已经接入；V1 的内置浏览器工具（`local_browser`）、`browser_bin`、`host_allow` 与浏览器环回豁免属于 V1 历史，已被 ADR-048 从 V2 删除。需要审批的 Worker 工具先停下，批准后才派发。单用户登录、CSRF 和 React 管理界面已经接入。产物可以按内容哈希显式共享，不复制文件。Reconciliation 每秒补投递，不重试 unknown。审计可以查询，表只追加。Secret Store 只登记环境变量名，主密钥不进数据库。独立上下文检查器在调用模型前拒绝外部正文进入系统轮次。`model_requests_limit` 限制同时进行的模型请求，默认 8。`worker_jobs_limit` 限制同时进行的 Worker 任务。`batch_size` 和 `batch_interval_ms` 用于排空写入队列，不合并事务。`default_max_iterations` 和 `default_max_tool_calls` 已用于工具循环。主密钥轮换只改环境变量名。凭据轮换只保存新哈希。Worker 可以按目录、主机和操作再收窄（V1 历史）。管理界面有产物、密钥引用和审计页。真实供应商冒烟还没有。

---

# V2 目标设计（2026-12-25 确定，待实施）

> 这一节是下一轮重构的基线。项目没有发布过生产版本，因此不保留坏的内联消息 schema 的兼容性，不写补救式迁移；实施时重建干净的初始 schema。上一节只记录 V1 实现，不再作为数据、Worker 和部署目标。

## 架构总览

![Personal Agent V2 架构](architecture-v2.svg)

图示对应本节的 V2 目标设计：Brain 内的 Thread Actor 邮箱负责串行调度，SQLite 只存控制面，消息历史只追加到 Thread JSONL，大对象按 SHA-256 外置；Worker 是独立机器/容器上的执行进程，仅主动出站连接 Brain。

## 1. 总原则

- **SQLite 是控制面，不是正文仓库。** 只保存有界的控制状态、关系、授权、状态机、队列、哈希与引用。任何没有硬上限的文本、模型输出、工具结果、事件载荷、记忆正文和请求/响应原文都不能内联进 SQLite。
- **会话历史是追加式 JSONL 日志。** Thread 对话和 Agent 间消息采用 pi 风格的 JSONL 条目树，搜索采用常规文本扫描，不使用 FTS5。
- **大对象按内容寻址落盘。** 不进入 JSONL 原文的二进制、附件、原始模型请求/响应、事件载荷、记忆版本和快照清单放对象存储，数据库只存哈希、字节数和引用。
- **Brain 跨平台且不含 Worker 的系统操作。** Brain 不在进程内启动 shell、浏览器或用户子进程。OS 相关行为集中在 Worker 的平台层。
- **Worker 是独立机器上的独立进程。** Brain 和 Worker 不共享网络命名空间，不使用同一个 Compose。Worker 原生支持 Linux 和 Windows；Docker 是两种平台之外的 Linux 容器运行方式，不是唯一方式。
- **Docker 与 systemd 都是一等部署方式。** 不把 systemd 降级成“不推荐的后备”。
- **所有已宣称且设计成立的能力都要验收。** 包括备份恢复、安装脚本、Worker 工具、管理 API/UI；不能用“未实现”掩盖文档已经承诺的行为。

### 1.1 运行时模型：Thread Actor + Mailbox

- **执行单元是 Thread Actor**：一个 Thread 对应一个 actor，独占该 Thread 的 JSONL 写入、当前活跃 Run、待处理命令和等待状态。Agent 是逻辑身份，可以拥有多个 Thread Actor；每个 actor 独立串行，互不共享可变状态。这样既满足同一 Thread 同时最多一个活跃 Run，也允许不同 Thread 并行。
- **所有输入统一作为信封进入 actor 的 mailbox**：用户消息、Agent 直接消息/委派指令、任务步骤、事件、审批决定、模型/Worker 任务的完成、失败、取消回执、调度唤醒、取消、恢复命令，都通过消息投递。逐 token 流式增量不进入 mailbox（见下）。HTTP 路由、调度器、Worker 连接和 Agent 工具都只发消息，不直接改另一个 Thread 的状态或日志。
- **actor 一次处理一个信封，但不等网络请求**：actor 处理消息时只做短状态转换/日志追加/数据库短事务；模型调用、Worker 调用、HTTP 投递等长操作作为任务在 actor 外执行，结果再作为 mailbox 信封送回。因此 actor 在 Run 等待模型或 Worker 时仍能立即处理 `Cancel`、新到消息和心跳控制，不会卡住整个邮箱。
- **Mailbox 是执行队列，不是第二份消息历史**：信封被 actor 接收后，需要持久化的消息直接追加到接收方 Thread JSONL，待执行 Run 写 SQLite pending 状态；内存 mailbox 只是唤醒/命令通道。进程崩溃后从 JSONL 与 pending Run/恢复意图重建邮箱，不丢消息；**不创建单独的 mailbox JSONL、Redis 队列、`agent_messages` 表或消息内容表**。
- actor 收到 `DeliverAgentMessage` 信封时先检查目标 Agent 的并发上限：已达上限直接回执 `target_busy`，不追加接收条目也不创建 Run；否则把 `received_agent_message` 追加到目标 Thread JSONL，再创建/排队目标 Run 并回执发送方的工具调用。目标 Thread 正在跑 Run 但 Agent 尚有并发额度时仍可接收并排队。取消信封直接作用于当前活跃 Run 的取消令牌和 Worker Job；等待队列中的 Run 按 FIFO 顺序逐个处理。
- 所有日志追加仍经过该 Thread actor（或 actor 委托给单写者的 transcript writer）串行执行；没有跨 actor 直接写文件或共享锁状态。启动时每个 Thread actor 重放未完成恢复意图、挂起 Run，再开始接收 mailbox 消息。
- **Mailbox 不承载逐 token 流式数据**：模型流式任务把增量直接送入 SSE/订阅者并有节流地写 staging 文件，Actor 只接收开始、完成、失败/取消等生命周期信封，避免 mailbox 被 token 风暴淹没或重复占用内存。取消通过取消令牌直接打断流式任务，最终由 Actor 收口。
- 外部命令（用户消息、取消、审批决定、投递消息）只有在 Actor 已把对应状态/条目持久化后才向调用方确认；Worker 的结果、产物提交等改变控制状态的事件也先经持久化确认。内存 mailbox 中尚未确认的短暂信封在进程崩溃后由控制表、pending Run 或恢复意图重建，不承诺未落盘的内存命令存活。
- **Actor 是懒加载的工作集，不是常驻线程**：没有活跃 Run 且 mailbox 已排空的空闲 Thread Actor 可以从内存卸载，下次请求时从 JSONL + SQLite 状态重建；有活跃 Run、staging 流或待处理队列的 Actor 保持在内存。这样大量历史 Thread 不会各占一个常驻 Tokio task/上下文缓存，满足单进程内存目标。
- **每 Thread 至多一个活 Actor，SQLite 仍是单写者**：ActorManager 串行决定创建、复用或卸载，两个并发请求不能给同一 Thread 创建两个写者，消息到达正在卸载的 Actor 时等待卸载完成后重建或复用。Thread Actor 不各自打开并发写连接，SQLite 写操作进入进程内单一 DB writer 队列并保持短事务；文件追加由各 Thread Actor 串行执行，两者仍用 §2.6 的意图/恢复规则对账。

### 1.2 恢复与提交：完整消息是恢复点，loop 本身不持久化

- **Agent Loop 是纯内存异步内核，不理解数据库、重启或恢复。** 它不保存程序计数器，也不要求工具端口返回“稍后可恢复的 Future”；输入是历史与 prompt，输出是完整消息和事件。进程存活时的取消/超时由该 loop 协作收口并保留部分文本；硬崩溃时在途流直接丢失。
- **已提交的完整对话消息就是恢复日志。** `staging/<run_id>.jsonl` 只是实时缓冲：正常完成或活跃进程内取消/超时，由 loop 收口为完整消息再提交；进程硬崩溃则丢弃 staging，不据它补造终态。恢复程序从对话尾部与少量控制记录推导下一步：已提交 assistant 中尚无结果的 tool call 是待办清单，已有结果的不再执行。
- **恢复不复活旧 loop，而是新建 continuation。** 每个 Run 固定分支和输入前缀（`base_entry_id/base_seq`），loop 只消费该前缀及本 Run 自己提交的条目，运行中新到消息留给后续 Run。恢复规则：等待审批且尚未派发的动作，批准后由驱动执行一次、提交真实 toolResult，再以末尾为 toolResult 的新调用继续；工具结果已提交且没有在途模型尝试，可安全新建 `continue_run`；模型请求或 Worker `JobStart` 已发出但没有唯一终态，则记 `unknown`，保留占用与费用敞口，不重发也不自动续跑。
- **只有外部副作用边界需要轻量尝试账本，不是每步写检查点。** 模型请求、审批消费、Worker 派发、Agent 消息投递等在提交/发送前持久化尝试记录（唯一 attempt/幂等身份、目标、状态、固定输入或 payload 哈希）；结果/明确终态先提交再 ACK，重复回执按终态身份幂等。取消与完成竞争由唯一终态裁决；`unknown` 保存迟到证据供对账，但不被自动改写成成功。普通对话条目的追加仍只需覆盖半行的意图恢复，不能从“JSONL 中出现结果”反推外部动作成功。
- **Run 不会靠内存永远停在 running。** 每个 pending/running/waiting Run 都有持久唤醒条件或截止时间，以及一个驱动租约；等待由状态与等待代次 CAS 推进。顶层 supervisor 捕获 loop panic/异常退出，启动与周期巡检把没有活驱动租约的孤儿 Run 收口为可安全继续、failed 或 unknown；重启只从已提交事实重建，不重放协作者闭包。

## 2. 数据布局

`data_dir`（默认见配置）下分四类：

| 内容 | 位置 | 事实来源 |
| --- | --- | --- |
| 控制面数据库 | `data_dir/agent.db`（SQLite WAL） | 控制状态/关系/索引 |
| Thread 历史 | `data_dir/threads/<thread_id>.jsonl` | 该 Thread 的消息历史 |
| 大对象/产物 | `data_dir/objects/<hash前2位>/<sha256>` | 二进制、原文、附件、快照清单等 |
| 运行中暂存 | `data_dir/staging/<run_id>.jsonl` | 流式输出的未定稿增量，不是历史 |

对象目录和数据库写入同一 `data_dir`，备份、恢复、迁移和权限设置都覆盖整个目录；路径可通过配置挂载到宿主机或容器卷。JSONL 和对象文件都不存放在 SQLite 内，也不为每条 JSONL 消息建立一条对象表记录。

### 2.1 Thread JSONL

- 一个 Thread 一个文件，UTF-8，每行一个完整 JSON 对象，以 `\n` 结尾。首行固定为 `header`：`version`、`thread_id`、`owner_agent_id`、`created_at`。
- 每条条目至少有 `type`、`id`、`parent_id`、`timestamp`；消息条目另有递增的 `seq`（用于列表分页）、`run_id`、`role`、`message_type`、`source_type/source_id`、`status` 和 `content`。
- `content` 是有序 part 数组，支持 text、json、artifact_ref；二进制永远只引用 `artifact_id`，不写 base64。
- 消息 `message_type` 包含：`user`、`assistant`、`system`、`tool_call`、`tool_result`、`sent_agent_message`、`received_agent_message`、`context_injection`、`event`、`approval`、`reflection`。
- `id/parent_id` 形成树：正常对话是线性链，Sibling 分支可以以后追加；压缩、分支摘要、编辑上下文都用新条目表示，旧条目永不改写或删除。
- 已提交条目只追加、不 UPDATE、不 DELETE。文件尾部若因崩溃留下没有换行的半行或无法解析的最后一行，恢复时截断到最后一条完整条目；中间完整行损坏则报告档案损坏，不静默跳过。
- 在线读取/搜索只消费到读取开始时的最后一个换行符为止；追加中的尾部半行不等于已提交消息。新文件先写 header 并 fsync，再提交 SQLite thread；启动恢复清理/接管无对应 thread 的空文件，缺少 header 的非法文件报错。
- 流式生成时增量只写 `staging/<run_id>.jsonl` 作为实时缓冲，不写 Thread JSONL。正常完成、活跃进程内取消或超时，由 loop 收口为一条完整消息条目（`complete`、`cancelled` 或 `failed`）追加到 Thread，再删除 staging；取消必须保留已生成正文。硬崩溃直接丢弃 staging，不根据它恢复或再追加终态，Run 按 §1.2 的尝试状态收口。

示例：

```json
{"type":"header","version":1,"thread_id":"019...","owner_agent_id":"019...","created_at":1700000000000}
{"type":"message","id":"019...","parent_id":null,"seq":1,"timestamp":1700000000001,"run_id":null,"role":"user","message_type":"user","source_type":"api","source_id":null,"status":"complete","content":[{"type":"text","text":"..."}]}
{"type":"message","id":"019...","parent_id":"019...","seq":2,"timestamp":1700000000002,"run_id":"019...","role":"assistant","message_type":"assistant","source_type":"model","source_id":"019...","status":"complete","content":[{"type":"text","text":"..."}]}
```

### 2.2 Agent 间消息

- 采用 Grok Bot 的模型：**Agent 直接发消息就是双方对话记录里的一等消息条目，不是独立信箱、不是跨文件引用，也不建通用 `agent_messages` 表。** Grok Bot 的 `SendToAgent` 工具参数是 `tool_call_id`、目标 Agent、消息、投递方式和可选的标题/模型/追踪任务；发送方记录 `sent_agent_message(recipient, text)`，接收方记录 `received_agent_message(sender, text)`，工具结果直接返回投递状态（送达、重复、目标不存在、禁止、不可达、无效目标）。
- 本系统的 `send_agent_message` / `delegate` 是云端工具：投递成功时，接收方目标 Thread JSONL 直接追加 `received_agent_message` 条目（发送方身份、正文、附件引用、来源 `tool_call_id`），发送方当前 Thread JSONL 追加 `sent_agent_message` 条目（目标 Agent/Thread、发送方 Run、`tool_call_id`/幂等键、正文与附件引用）。两侧各自在自己的 JSONL 中保存正文，不再用 mailbox 文件、内容哈希或 `thread_entry_id` 把接收条目指回首条目。
- 两种工具的 Thread 落点固定：`delegate` 按需求 10 每次为任务新建目标私有 Thread，并把最终助手回复作为工具结果交还发起方；`send_agent_message` 投递到目标 Agent 专属的 `agent_inbox` Thread（每个 Agent 懒创建一个，`owner_agent_id` 是该 Agent，`metadata_json.purpose=agent_inbox`），用于长期、多轮、异步的直接交流。`send_agent_message` 的结果只表示已投递入目标档案；目标回复时同样调用 `send_agent_message` 回到发送方的对应 Thread，不自动把目标所有助手文本都回灌给发送方。
- 发送顺序：每次调用由工具网关生成全局唯一 `delivery_id`，并把发送方 Run/tool call、发送方 Agent 幂等键、目标 Agent/Thread、payload 哈希写入只含控制字段的 `agent_deliveries`（不存正文）；模型或供应商的 `tool_call_id` 只在所属 Run 内有效，不能单独作全局幂等键。发送方 Actor 向目标 Thread Actor 发送携带 `delivery_id` 的 `DeliverAgentMessage` 信封（新建委派 Thread 由 Agent 路由器幂等创建）；目标 Actor 串行检查状态/并发/幂等，先持久化 `accepted`，再以确定的条目 ID 追加 `received_agent_message` 并 fsync，随后在 SQLite 事务中幂等创建/绑定唯一 pending Run 与接收 `seq`，转 `run_bound` 后才回执 `delivered`（附真实目标 Thread/Run）。恢复按 `delivery_id`、确定条目 ID 和状态机补齐未完成步骤；同一幂等键换 payload 返回冲突。`target_busy`、`forbidden`、`target_not_found`、`invalid_target`、`unreachable` 只写工具调用失败结果，不写 `sent_agent_message` 或接收条目。发送方在目标已 `run_bound`、自己尚未写完发送条目/工具结果时崩溃，发送方按尝试账本记 `unknown`，不自动重发；可用 `delivery_id` 只读查询目标事实，目标不能因此重复触发。
- 接收条目是接收方的正常对话输入：触发一个 `trigger_type=agent`、`fork_type=delegation`（委派）或直接消息 Run，并进入它的上下文。目标 Thread 已有活跃 Run 时，先把接收条目写入 JSONL，再创建 `pending` Run 排队，等该 Thread 空闲后按顺序执行；同一 Thread 仍最多一个活跃 Run。
- 直接 Agent 消息、委派指令和外部事件都属于外部不可信输入：只能作为接收方上下文中的非系统来源（记录到快照的 `untrusted_sources`），不能提升成 system prompt 或绕过本地审批/权限；接收方模型不能因为消息发送者是另一个 Agent 就获得发送方的记忆、工具权限或私有 Thread 访问权。
- 直接消息和委派的可见性：发送方看到自己的发送条目与工具结果；接收方只看到收到的这条消息和它自己的对话，不获得发送方或其他 Thread 的历史；委派只把目标的最终助手回复作为工具结果交还发起方（同时保留在目标 Thread 中）。
- 投递结果作为发送方工具调用结果，状态集合至少包括 `delivered`（附目标 Thread/Run）、`duplicate`、`target_busy`、`target_not_found`、`forbidden`、`invalid_target`、`unreachable`。`agent_deliveries` 保存 `delivery_id`、`(sender_agent_id, idempotency_key)` 唯一约束、`source_run_id`、`source_tool_call_id`、目标 Agent/Thread、payload 哈希、条目 ID/seq、目标 Run、状态与时间，正文仍只写双方 JSONL，不建存通用正文的 `agent_messages` 表。重复信封返回原来的成功回执，不再追加条目或触发 Run；同一幂等键不同 payload 必须冲突。目标从控制行和 JSONL 校验恢复，不能仅凭 `received_agent_message` 重建回执；目标 JSONL 没有对应条目或 Run 未绑定就不算 delivered。所有并发投递、唯一 inbox 创建和生命周期变更由目标 Actor/等价 epoch CAS 串行化，`(owner_agent_id, purpose=agent_inbox)` 在数据库中唯一。
- 删除 SQLite 的通用 `agent_messages` 表；只保留上述无正文投递控制行。`delegate` 另有持久关联记录来源 Run/工具调用、目标 Thread/Run、等待代次、截止时间、目标终态、结果条目位置及源消费状态：目标终态提交时原子写结果位置并唤醒源；源恢复按记录幂等写入一次 toolResult，已取消的源不复活。目标成功/明确失败映射为源工具结果；目标 `unknown` 使尚未被用户取消的源进入 `unknown`，用户显式取消优先且不被迟到回执改写；目标取消不是副作用未知，按明确取消结果处理。委派跨重启保留 deadline，到时先请求取消目标，确认停止后源 `failed`，无法确认则 `unknown`。正文和结果仍只在 JSONL/对象，不保存第二份。

### 2.3 其他大对象

新增内部对象表 `objects(hash TEXT PRIMARY KEY, size_bytes INTEGER NOT NULL, media_type TEXT NOT NULL, storage_path TEXT NOT NULL, created_at INTEGER NOT NULL)`，其中 `hash` 是文件内容 SHA-256（64 位十六进制），`storage_path` 相对对象根目录。

- 写入：流式写同目录临时文件 → 计算 SHA-256 → `fsync` → 校验大小 → 原子 rename；相同 hash 已存在则去重并删除临时文件。
- 读取：先按 hash 定位并校验大小与内容哈希；缺失/不一致必须返回可识别的完整性错误，不返回空内容。
- 同一个 hash 的并发写入只有一个原子发布成功，其余删除临时文件；崩溃残留的临时文件不参与读取，由维护任务清理。对象先落盘再被数据库行引用；崩溃留下的未被引用对象由宽限期 GC 处理。
- 用户产物 `artifacts` 引用 `objects.hash`（并保存显示文件名、类型、元数据、状态）；共享仍只通过 `artifact_links`。内部对象不出现在产物列表，不授予产物共享权限。
- 对象存放内容：Worker 上传的文件和产物、模型请求/响应原文（去掉鉴权头）、事件原始 payload、审批快照、记忆版本正文、上下文快照 manifest、超长的工具/任务/反思/审计详情、超过内联上限的结构化 JSON。
- 冗余对象只由维护任务在无任何引用且超过宽限期后清理；备份和恢复包含整个 objects 树。

### 2.4 SQLite 目标表结构

删除 `messages`、`message_parts`、`messages_fts`、`memory_versions_fts` 以及全部 FTS 同步触发器。保留控制面表，但把无界内容列改成引用或有界字段：

| 表 | V2 变化 |
| --- | --- |
| `objects`（新增） | 内部大对象元数据，见 §2.3 |
| `threads` | 仅元数据；`metadata_json` 有界（≤16 KiB）；消息通过 JSONL 文件关联 |
| Agent 间消息 | 不建存正文的 `agent_messages` 表；正文只在双方 Thread JSONL 的 `sent_agent_message` / `received_agent_message` 条目；新增只含身份、哈希、绑定、状态的无正文 `agent_deliveries` 与 `delegations` 控制表，详见 §2.2 |
| `effect_attempts`（新增） | 外部动作统一尝试账本：`attempt_id`、kind、owner run/tool call、目标、幂等键（唯一）、固定输入/payload 哈希、目标代次/围栏、唯一终态及引用；不存正文 |
| `run_waits` / 驱动租约（新增） | 等待类型、引用、等待代次、`deadline_at`、驱动租约；启动扫描和周期巡检按它唤醒或收口，永不只靠内存定时器 |
| 预算与并发预留（新增） | 模型/Worker/Agent 配额槽位和预算预留绑定 Run/attempt，SQLite 原子占用、结算与释放；`unknown` 只保留敞口，不自动退款或释放 Worker 槽位 |
| `worker_sessions`（新增） | 每个 Worker 的当前实例、会话代次/围栏、租约、心跳配置版本与确认状态；不存凭据明文 |
| `memories` / `memory_grants` | 归属、状态、授权；不变 |
| `memory_versions` | 删除 `content`；增加 `content_object_hash`（外键 objects）、`content_bytes`；保留版本、哈希、来源、置信度、有界 metadata；不可改写触发器保留 |
| `context_snapshots` | 删除 `context_manifest_json`；增加 `manifest_object_hash`、`manifest_bytes`；保留 prompt_hash、content_hash、token_count、模型参数（有界）和可选 rendered_context_artifact_id；条目 ID 与哈希清单位于 manifest 对象 |
| `model_requests` | 删除内联 request/response 原文；增加 `request_object_hash`、`response_object_hash`；结构化状态、Token、费用、耗时、provider request id 保留；错误摘要截断，长详情入对象 |
| `tool_calls` | 完整 arguments/result/error 详情入 Thread JSONL/对象；控制表保留状态、哈希、字节数、对象/条目引用，内联摘要硬上限 |
| `worker_jobs` / `worker_job_attempts` | 请求和结果全文入对象/产物；控制表保留状态、租约、时间、结果/错误引用与哈希、有界错误摘要；增加取消请求时间与确认相关字段 |
| `events` | payload 原文入对象；保留 `payload_hash`、`payload_object_hash`、`payload_bytes`、来源、状态、时间，错误摘要有界 |
| `outbox` | 不复制事件正文；保存目标、聚合引用/事件 ID、可选 payload 对象引用、状态、尝试次数、租约 |
| `approvals` | 请求快照放对象，保留 `payload_hash`、`request_object_hash`、动作类型与有界描述、状态、决定者、过期/消费时间 |
| `tasks` / `task_steps` / `agent_runs` | 输入/结果/错误全文放对象/JSONL，控制字段、哈希/引用、有界错误摘要保留；状态机不变 |
| `reflections` | findings/suggested_actions 全文入对象；控制表保留状态、决定、引用、哈希和字节数 |
| `audit_logs` | 固定控制字段；长 details 入对象，表内只保留有界摘要/引用；仍只增不改不删 |
| `triggers` / `subscriptions` / `model_profiles` / `agent_versions` | 配置类 JSON 有界并加 CHECK；不接收无界运行产物。`secret_refs` 仍只存环境变量名 |

所有 SQLite 中允许内联的 TEXT/JSON 列必须有硬长度 CHECK（例如配置 ≤64 KiB、错误摘要 ≤8 KiB），不允许用“约定不要太大”替代约束。

### 2.5 幂等索引纠正

按原 ADR-0004 修改：`tasks` 唯一约束为 `(created_by_agent_id, idempotency_key)`；`tool_calls` 为 `(agent_run_id, idempotency_key)`；`worker_jobs` 保持全局；`events` 为 `(source_name, external_event_id)`；其余组合唯一约束不变。所有可空键都是 `WHERE idempotency_key IS NOT NULL` 的 partial unique index。直接 Agent 消息使用 `agent_deliveries.delivery_id` 全局唯一与 `(sender_agent_id, idempotency_key)` 唯一约束（同键不同 payload 冲突），源工具调用 ID 只能作为复合来源字段；委派控制记录按 `delegation_id` 与来源幂等键唯一。所有外部动作还按 `effect_attempts` 的尝试身份去重。

### 2.6 JSONL 与 SQLite 的一致性

SQLite 事务与文件追加无法组成一个原子事务，采用**意图 → 日志 fsync → 确认**协议，不依赖双写碰运气：

1. 所有事务核实与额度预留由单写 SQLite 事务在 `BEGIN IMMEDIATE` 中串行完成。每个 Thread 用单写者队列串行追加；不同 Thread 可并行，但争用全局并发、预算、Worker 槽位或幂等键时必须由唯一约束裁决，不能先查后写。
2. 追加前写 `log_intents`：`intent_id`、`entry_id`、kind、thread_id/run_id、`base_seq`、`base_offset`、预期前一条哈希、期望条目字节数与哈希、可选 payload 对象哈希、幂等键、状态与时间；不存正文。状态为 `PREPARED → APPENDED → COMMITTED/ABORTED`。同一 Thread 同时最多一个未终结的追加意图。
3. 对象先完整写并发布，正文写到目标 JSONL 的预期偏移并 `fsync`（新文件还要 fsync 目录），再标记 `APPENDED`；确认控制状态前不向调用方返回成功。
4. SQLite 短事务把控制状态推进（创建/推进 Run、绑定投递的 Run、确认结果等）并把意图置 `COMMITTED`。创建 Run 与占用模型/Worker 槽位和预算预留在同一事务，不在事务外补扣。
5. 启动恢复扫描意图与 JSONL 尾部，且必须幂等：只有位于预期偏移、带尾换行、解析成功且哈希/entry_id/seq 匹配的条目才算已追加，恢复只截断未达预期偏移的残尾。纯消息条目在完整匹配时可完成 `COMMITTED`；未确认的 Run 创建标 `RECOVERY_UNCOMMITTED`/`failed`，不调用模型、不派发 Worker；外部动作只能由 `effect_attempts` 判定，已确认有发出意图而无唯一终态即 `unknown`，不能因为 JSONL 有工具调用/结果或 intent 存在就推断成功或补发。每种 intent kind 都要有明确恢复测试与动作矩阵，恢复两次不得改变结果。
6. 启动恢复顺序：校验/截断 JSONL 尾部 → 修复意图/投递绑定 → 按账本隔离在途动作与孤儿 Run → 登记持久等待 → Worker 会话/任务恢复 → 接收新信封。
7. 同一消息 ID、Run ID、attempt ID 或终态 ID 重复出现视为幂等重放，不追加第二条；同幂等键不同 payload 是冲突。Thread 在 SQLite 保存 `head_entry_id`/`revision`，任何追加以期望 head CAS；Run 创建固定 `base_entry_id/base_seq` 与分支头，之后只能读取该前缀和本 Run 自己的条目，运行期间新输入不能渗入本次工具循环。

### 2.7 上下文快照与压缩

- 每次模型调用前从该 Run 固定的分支前缀加载已提交条目（不读“此刻最新 head”），应用压缩选择得到模型可见上下文；原始条目不变。模型调用尝试记录 `context_snapshot_id`，恢复时仍从同一前缀和本 Run 自己产生的已提交消息重建。
- 生成有序 manifest（前缀端点、条目 ID、内容 SHA-256、prompt 哈希、模型参数）写入 objects，`context_snapshots` 只保存 manifest 哈希/引用等有界字段。摘要若要超过一次请求内投影，须是新条目/不可变产物，记录来源范围与哈希、模型/提示词版本；摘要生成失败不改变当前选择，且永远不能覆盖最新用户消息或充当授权/审批依据。
- 摘要/压缩以新的 JSONL 条目追加（记录 summary、first_kept_entry_id 等）或仅作为派生上下文产物，模型看到摘要后的上下文，但原文仍可还原和搜索；摘要不能删除原始消息。
- 原始内容哈希校验失败或对象缺失时本次请求失败并报告完整性错误，不静默省略。

### 2.8 搜索

- 彻底移除 FTS5 表、触发器和 SQL MATCH 查询。
- 搜索实现为流式文件扫描：按当前操作者/Agent 的可见范围选择 Thread JSONL 和允许访问的记忆对象文件，逐行解析 JSON，对文本字段做大小写不敏感的 Unicode 字面子串匹配。
- 支持中文和 1–2 字符短词；不依赖 trigram；可支持多个关键词 AND。返回条目 ID、Thread/Agent、时间、命中片段和有限上下文；默认上限 20、最大 100。
- 权限过滤必须在选择文件时完成，不能先扫描全部再裁剪结果；不暴露私有 Thread、未授权记忆或内部对象。
- 不建持久搜索索引；如以后性能需要，可选用外部 ripgrep 加速，但只能扫描允许的文件并保持同样语义，不把全文复制回 SQLite。
- 搜索只覆盖已提交的 Thread JSONL 和可读记忆对象，不扫描 `staging` 半成品；未完成的流式正文只在完成/取消定稿后进入搜索结果。

### 2.9 备份、恢复与清理

- 备份/恢复要求 Brain 停止或持有独占维护写门禁（暂停 Actor 追加、投递、终态化、Worker 结果提交与对象预留）；锁文件位于**不会随数据目录切换的父目录固定路径**（如 `<data_dir>.lock`，由 supervisor/服务账户持有），备份目标在 `data_dir` 外。数据采用固定活动目录加待发布代次：在独立 staging 组装，使用 fsync 的发布 journal，成功后切换活动版本/原子发布；POSIX 与 Windows 均可在任意步骤中断后只完成或回滚到唯一确定版本。
- 备份在 staging 目录完成：SQLite 一致性快照（`VACUUM INTO`）、所有 JSONL、staging（若有未完成恢复项需拒绝备份）、objects、artifacts 和 manifest（格式版本、每文件 SHA-256 与字节数、数据库静态快照哈希、创建时间）；全部校验后发布，拒绝覆盖非空目标。
- 恢复先在副本上验证 manifest、路径合法性（拒绝绝对路径、`..`、重复/大小写冲突路径、符号链接逃逸）、所有文件哈希/数量和结构/schema/版本，预检 JSONL、意图、对象引用与可启动性，全部通过后才发布；中途失败清理且原数据不动。SQLite 哈希只验证备份静态交付文件，打开后 WAL 恢复/checkpoint 改变主文件字节不算损坏。恢复后运行权限同样收紧。
- GC 只在同一独占维护写门禁内运行：冻结 SQLite 快照与对象图，从所有仍存活的 artifacts、JSONL 条目和控制行出发，沿对象内容内显式登记的子引用边做完整可达性；不可解析的引用视为损坏并拒绝删除，未提交的预留和宽限期内的新对象保活。同一哈希多个引用按引用归零后才删除；删除记审计。JSONL 不自动删除或静默截断。
- Brain 的 `data_dir`、JSONL、对象、SQLite、staging、维护锁/备份默认仅服务账户可读写（Unix 0700/0600，Windows 收紧 ACL），启动检查实际权限；备份沿用受限权限。应用不做静态加密，磁盘/卷加密由部署者负责并在运维文档明确。

## 3. Worker 目标设计

### 3.1 运行位置与身份

- Worker 与 Brain 可在不同机器/不同网络；Worker 主动出站连接 Brain gRPC，Brain 不反向连接 Worker。
- 原生 Worker 支持 Linux 与 Windows；Docker Worker 镜像只承载 Linux 运行。Brain 自身跨平台，除进程信号收尾外不按 OS 分支。
- 每个 Worker 实例有本地配置目录：
  - `worker.toml`：Brain URL、CA 证书路径、Worker 名称、工作目录、权限/白名单、日志级别等非秘密设置。
  - `credentials.json`：`{worker_id, credential}`，长期身份，只在本地保存；Unix 0600/目录 0700，Windows 限制为安装账户/系统 ACL。
  - `workspace/`：工作目录、工具安装与缓存；可放在单独卷/目录。

### 3.2 注册与配置（GitHub Actions self-hosted runner 模式）

- Brain 管理员通过已认证 API/UI 创建短时配对码：CSPRNG 至少 128 bit，默认 1 小时过期（可配置），服务端只存哈希，明文只在创建响应返回一次；消费、作废旧码与创建 Worker/凭据在同一 SQLite 事务完成，并发注册只有一个成功，失败尝试限速；无效/过期/已使用/已撤销统一报错且不回显。长期凭据同样至少 128 bit、服务端只存哈希。
- Worker CLI 分为 `register`、`run`、`reset`：
  - `personal-agent-worker register --config <worker.toml> [--pairing-code-file ...]` ：读取/生成配置，连接 Brain（非环回必须 TLS），用配对码交换长期凭据，原子写 `credentials.json`；配对码不写入配置或凭据文件，不记录日志；可用环境变量/标准输入提供，避免出现在命令行历史。
  - `personal-agent-worker run --config <worker.toml>`：读取本地配置与 `credentials.json`，连接原 Brain，不需要配对码；支持服务管理器自动重启。启动时先对状态/工作目录获取独占 OS 文件锁（崩溃自动释放），第二实例在恢复清理或联网之前直接报错退出；每次启动生成随机 `instance_id`。
  - `personal-agent-worker reset --config <worker.toml>`：取得同一独占锁，先显式终止并确认本实例活跃 JobScope 已消失，再删除本地凭据和作业记录；服务端撤销/删除仍需管理员操作，之后才能用新配对码注册。
- 注册响应丢失时配对码已经消费且明文凭据无法再次取回：按安全规则必须作废旧 Worker 记录、重新签发配对码重新注册（同 GitHub runner 需重新配置的场景）。
- 正常重启、进程/容器重启只读本地身份，不重新配对；轮换/撤销由服务端使旧凭据失效，Worker 收到认证拒绝后停止重试并明确报错要求重新注册。

### 3.3 TLS 与协议

- Brain gRPC 绑定非环回地址时必须配置证书和私钥并启用 TLS；未同时配置 cert/key 只能绑定环回。Worker 配置 `brain_url`（`https://` 非环回）和可选自定义 CA 证书；默认使用系统信任库，必须同时验证证书链、有效期及 URL 主机名/SAN，自定义 CA 不豁免主机名校验；不提供跳过证书验证开关，仅当验证通过的 TLS 连接建立后才发送 Hello 或凭据。
- Hello 带协议版本、`worker_id`/长期凭据或一次性配对码、每次启动随机的 `instance_id`、名称、平台、版本和能力。服务端校验协议版本并持久化当前实例和单调递增的 `fence_epoch`；不兼容版本返回可识别的错误。
- 能力声明表示 Worker 支持的工具类别（文件、shell、echo 等），不包含也不声明浏览器工具；Agent 之后通过 shell 安装/运行任何浏览器或脚本，不需要重新注册或发能力更新。
- 配对码只在首次注册 Hello 中使用；长期凭据只在已验证 TLS 的 Hello 认证一次，随后 Brain 签发连接级随机短期 `session_id`。后续帧只带 `session_id`、`fence_epoch` 和当前 attempt 围栏，不再逐帧携带长期 bearer；流断开使会话失效，凭据撤销在下一次握手/心跳被拒。抓取日志中的会话 ID 不能在其他连接重放。
- 心跳与配置由 Brain 下发：`RegisterAck` 首次给出 `(heartbeat_ms, offline_timeout_ms, config_version)`，之后 `HeartbeatAck` 可携带新版本；Worker 必须回 `HeartbeatConfigAck(version)`，Brain 收到确认前按对 Worker 更宽松的旧阈值判定，确认后才切换并持久化。默认 15 秒心跳、45 秒离线超时，离线超时必须严格大于心跳间隔的安全倍数（默认 3 倍）且大于 Worker 本地失活检测加清理上限，作为替换实例的最短租约门槛。服务端存活计时用单调时钟，墙上时间仅重启后作保守参考。
- 大产物/结果不走单条消息内联：Artifact 上传改为开始（上传 ID、元数据、总大小、SHA-256）→ 顺序分块（offset/bytes，服务端拒绝跳号、重复或乱序块）→ 结束并确认；服务端写 Job 专属临时文件，校验大小与 SHA-256 后原子 rename，断线/任务终止/超时清理临时文件。上传重试从头开始且只有完整确认的产物可被结果引用；设置可配置的最大产物大小和磁盘空间检查。JobResult 仅返回受上限约束的内联结果或 artifact 引用。

### 3.4 重连、心跳与在线状态

- 断流/网络错误/TLS 临时失败：Worker 进程内部自动重连，指数退避带抖动（从 1 秒起，上限 60 秒，成功注册后重置）；不依赖 Docker/systemd 立即重启。重连前必须先完成本地活跃任务清理并确认 JobScope 为空；清理失败或超时不得注册新会话接收新 Job，只报告无法确认并保持关闭。
- Worker 发送心跳后在约定的本地失活窗口内收不到服务端帧，认为连接失效：先终止当前活跃任务的全部 JobScope 并确认清空，再重连；不能一边无法确认旧进程已死一边接新任务。
- 同一 Worker 的同一凭据同一时刻只允许一个执行会话：同一实例旧流尚在时拒绝新连接；Brain 重启后不把持久 `started` 尝试当空闲，先将它们保持 unknown/隔离。另一 `instance_id` 只有在旧租约到期且超过 Worker 最迟本地清理时间加安全余量后才可成为当前实例；切换提升 `fence_epoch`。旧 epoch 的 Start、结果、取消确认全部拒绝或仅存证据，不能改写新状态。
- Brain 用单调时钟按确认的心跳配置判离线；Worker 也用单调时钟。Brain 持久化会话租约仅作重启后的保守依据，重启恢复不能凭墙上时间立即重派旧尝试。

### 3.5 任务调度、取消和断线语义

- **Worker 是 Agent 显式选择的命名执行机器，不是调度器分配的通用算力池。** Brain 向 Agent 提供可用的 `worker_id`、在线状态、平台、允许目录与用途说明；工具调用必须带 `worker_id`（或 Agent 配置中明确的默认目标），由 Agent 根据任务需要选择。Brain 只向该目标派发，不按空闲情况改派、不做跨 Worker 负载均衡或透明故障转移。每个 Worker 同时只执行一个 Job；目标在线但忙时，新 Job 进入该 Worker 的持久 FIFO 队列，工具调用带着自己的 deadline 等待或被显式取消；目标离线、禁用该工具或策略不符时立即返回明确失败，由 Agent 决定稍后用新调用重试或显式改用另一台机器。`worker_jobs_limit` 只限制全局在途容量，不改变目标。
- 派发使用两阶段启动协议消除“进程已启动但 JobStarted 丢失导致重排”的歧义：Brain 发 `JobDispatch` → Worker 回 `JobAccepted`（此时绝不启动进程）→ Brain 在 SQLite 事务把该 attempt 标为 `start_committed`、固定 `(attempt_id, fence_epoch)`，提交后才在同一会话发 `JobStart` → Worker 校验并持久化该围栏与尝试，才创建 JobScope 启动进程并可回 `JobStarted`。Brain 在提交/发出 `JobStart` 之前断线可安全改派该目标上的新 attempt；提交之后（即使帧可能未到 Worker）按已开始进入 `unknown`，不自动重做。`JobStart` 只对指定的当前会话、Worker 实例代次、attempt 与未取消状态有效，旧连接/旧尝试/旧 epoch 的迟到帧忽略。
- 取消与派发在同一 SQLite 事务竞争：若 `JobStart` 尚未提交，取消原子终止该 attempt 并禁止再发 Start；若已提交，只置 `cancel_requested_at` 并给目标会话下发 `JobCancel`。Worker 对其 JobScope 终止整个隔离域并等待确认全部消失；Brain 只有在收到确认后才把对应 Worker 尝试标为 `cancelled`，期间不提前伪报“已终止”。若进程在取消到达前已自然结束，Worker 只报告真实唯一终态（成功/失败），不能伪造 `JobCancelled`；Brain 收到竞争终态时保留第一份有效终态并审计另一证据。Worker 不可达或无法确认退出时记录 `unknown`/`cancel_unconfirmed`，绝不自动重做。Run 可立即记录用户的取消意图，同时保留工具副作用尚未确认的子状态。
- 断线时以 Brain 是否已提交 `JobStart` 为界：之前（queued、dispatched、仅 accepted）的尝试可安全重排；之后进入 `unknown`，不自动重做。每个 attempt 在 Worker 先持久化唯一 terminal 记录（`terminal_id`、终态、结果哈希/引用）再报告；Brain 对相同 terminal 的重复报告幂等返回原确认。已提交终态但 ACK 丢失后，Worker 重连重传同一 terminal，不重复副作用；Brain 在结果提交前崩溃则恢复标 `unknown`，Worker 重传只存为迟到证据，不自动改写。Worker 在断线/失联时终止本地活跃任务并确认清理。
- Worker 正常完成/失败也清理该 Job 的全部子进程；进程只保证活在所属 JobScope 内，安装文件/缓存可跨 Job 持久化，后台常驻服务不在首版承诺内。

### 3.6 进程管理与 Windows/Linux

- 每个 Job 建立独立 `JobScope`，边界由内核/OS 强制：Linux 使用每 Job 独立 cgroup v2 子树（先建 scope 再启动，子进程自动归属），取消写 `cgroup.kill` 并以 `cgroup.events` 的 `populated=0` 确认，不依赖 PGID（`setsid`/double-fork 可逃逸）；不支持委托 cgroup 的环境只能声明受限模式，不得宣称完整隔离。Windows 为每 Job 创建禁止 breakaway、`KILL_ON_JOB_CLOSE` 的 Job Object，子进程先挂起创建、加入 Job 后再恢复，取消用 `TerminateJobObject` 并等待确认全部退出。
- 平台差异封装在 `worker` 的平台模块中：`ProcessSupervisor`（创建隔离域、启动、等待、终止）与 `SecureFile`（0600/Windows ACL）。协议、配置、心跳、重连、工具语义共用跨平台实现。
- 无法在超时内确认整个隔离域为空时，Worker 返回取消失败/unknown，不发送成功取消；错误中说明未能确认的 scope。
- Worker 自身崩溃后不能留下孤儿任务进程：Windows Job Object 的 `KILL_ON_JOB_CLOSE` 在 supervisor 消失时终止整棵树；Linux 通过持久化的独立系统级 cgroup scope（由 cgroup release/启动恢复清理）或容器级清理覆盖，不按裸 PGID 杀进程。启动时先取得本地实例锁，再读取持久化的 `scope_id/attempt_id` 并清理上代遗留 scope，确认为空后才联网/接新任务；不能误杀同机另一实例的活跃 Job。
- 调用方中断、连接断开、Worker 收到关闭信号以及正常 Job 结束都执行同样的 JobScope 收尾，不只限 JobCancel。
- **Worker supervisor 与 Job 执行权限分离。** Job 以受限专用 OS 主体运行，不能读取 `credentials.json`、worker 配置/允许列表/本地状态或控制 supervisor，也不能加入 supervisor 的 Job Object 外逃；配对码与长期凭据只在 supervisor 内处理。Linux 用专用低权限用户加 cgroup/系统隔离，Windows 用专用低权限账户和受限令牌；Job 拥有对显式 workspace 的读写权及被允许可执行文件，不能通过 shell/包管理器脚本提权读取后台凭据。
- Worker 只提供通用原语：`local_fs`（读/列目录）、`local_fs_write`（写文件/落脚本）、`local_shell`（按白名单执行命令，参数数组不经过 shell 解释器）和 `local_echo`。**不设 `local_browser` 工具，不设 `browser_bin`、浏览器 profile/DOM 接口、`host_allow` 或浏览器专用环回豁免。** 浏览器只是 Agent 自行安装并由 shell 启动的普通程序：Agent 用 `local_shell` 安装 Chromium/Playwright/Node 等到持久化 workspace/home，用 `local_fs_write` 写脚本，再用 `local_shell` 启动；输出文件按普通产物上传。持久化位置由 Agent 安装时决定，容器重建保留由卷挂载保证。
- `local_fs`/`local_fs_write` 根目录限制（解析符号链接/Windows junction/重新解析点，拒绝路径逃逸）；`local_shell` 只从配置的命令名白名单选择可执行文件并直接传参数数组，支持显式 `*` 白名单或列出安装/运行浏览器所需命令；默认白名单为空或由部署模板明确配置。Worker 的 `dir_allow`/`op_allow` 等本地限制仍由 Worker 执行，但没有浏览器专用开关。需要限制网络时用操作系统/容器网络策略，不在工具层假装做浏览器 SSRF 检查。
- stdout/stderr、DOM、文件读取结果超过内联上限时自动写对象/artifact 并在结果中引用；不得把整个大输出塞进 gRPC 单帧或 SQLite。

### 3.7 工具与批准

- Worker 工具只有文件读取/列表/写入、shell、本地 echo；Worker 工具永远只在 Worker 机器执行，Brain 不代跑。浏览器不是工具：它由 Agent 通过 shell/文件能力安装和运行，产生的仍然是 shell/文件调用。
- 需要审批的 `local_fs_write` 和 `local_shell`（包括通过 shell 启动浏览器/运行 Playwright）必须先由 Brain 通过审批，审批绑定 `worker_id`、规范化工作目录与参数、payload hash 及策略版本，批准后只向该 Worker 派发；目标不可用不得自动换一台机器。Worker 权限白名单和路径限制是第二道防线，不能绕过云端批准。不存在单独的浏览器审批项。

## 4. 部署目标

### 4.1 镜像与 CI

- 两个独立镜像，分别部署在不同机器：`ghcr.io/moderrras/personal-agent-brain` 和 `ghcr.io/moderrras/personal-agent-worker`，均发布 `linux/amd64`、`linux/arm64`，可直接 `docker pull`。
- GitHub Actions 用 buildx/QEMU 构建并推送多架构镜像；标签至少包含 `latest` 和提交/版本标签；镜像构建后用静态 Compose 校验并在 runner 上做实际启动/健康检查冒烟；本地无 Docker 不等于可以不验证，必须由 CI 实测通过后才声明可用。
- Brain 镜像：非 root 运行，包含 ca-certificates/curl/tini 及必要依赖；挂载配置文件目录（可写以支持主密钥轮换）和 `/data`；健康检查 `/api/v1/health`；`restart: unless-stopped`。
- Worker 镜像：不预装 Chromium；保留包管理器、curl/git/python/node 等让 Agent 自行安装浏览器/工具；以可安装系统包的运行用户运行（容器内默认 root 或由部署者显式配置），`HOME`、包管理器用户目录、工具缓存和 `/workspace` 放持久卷，使重新创建容器后安装内容可复用；`/config` 持久化 worker.toml 与 credentials.json；通过出站 TLS 连接 `https://brain:<grpc-port>`。安装文档明确：写入系统路径的 `apt` 包只随容器层存活到重建，要跨重建保留浏览器应安装到持久目录（用户目录/workspace/Playwright 缓存）或构建派生镜像；需要系统库时由 Agent 用允许的 shell 安装或部署者提供派生镜像。
- Compose 分开：`deploy/docker/brain/compose.yml` 和 `deploy/docker/worker/compose.yml`，绝不共享 network namespace 或同一个 Compose；Brain 发布本机 HTTP 管理端口（默认 127.0.0.1:8080 供反向代理）和 TLS gRPC 端口（如 50051），Worker 只发起出站连接。

### 4.2 systemd 与 Windows

- systemd 继续是一等部署：提供 brain 与 worker 的 unit/template、安装/升级脚本和说明；Docker 和 systemd 并列，不互相取代或标注“后备”。
- Windows Worker 提供原生 exe 构建与测试（GitHub Actions windows job），配置目录默认 `%ProgramData%\PersonalAgentWorker`（或指定），可用任务计划/服务包装器常驻；Linux 原生 Worker 可由 systemd 管理，二者都通过自身自动重连；Brain Windows 构建也能通过跨平台测试。

## 5. API、安全与运维决定

- 所有失败请求统一返回机器可读 JSON 错误体（包括 JSON 解析、缺失字段、body 超限、Content-Type 不支持、404/405/422 和服务器内部错误），带稳定错误码和请求关联 ID；SSE 错误事件保持同样 code 语义。
- 登录、会话、CSRF、密码环境变量和 secrets 只保存引用的规则不变；新配对 API 走管理认证；Webhook HMAC 必须带 `sha256=` 前缀；`/api/v1/health`、`/api/v1/ready` 保持免认证探针；登录启用前非环回拒绝启动。
- 数据目录、凭据、日志和备份权限收紧；JSONL、对象、模型原始请求/响应中不得写入 API key、认证头、Cookie 或配对码明文；日志脱敏。
- Brain 配置修改后重启生效；唯一动态下发配置是心跳/存活参数。Worker 配置启动时读取；证书轮换通过替换文件并重启服务完成。

## 6. 实施顺序与验收

### 实施顺序

1. 先按本设计重建数据库 schema、对象存储与 JSONL 日志模块，删除 FTS 和旧消息表；更新 SQLite repository、运行时上下文、API/SSE、附件/产物、上下文快照、搜索、备份恢复及迁移测试。
2. 按新结构实现 Brain/Worker 协议、Worker 本地配置与 register/run/reset、TLS、服务端心跳下发、自动重连、单 Worker 单任务、取消确认和进程树终止；跨平台测试 Linux/Windows。
3. 重做 Dockerfile 两个镜像、分离 Compose、systemd 并列、GHCR 多架构 CI 和实际冒烟；同步所有文档与安装脚本。
4. 最后修 API 统一错误、Webhook 严格签名及此前审计发现的文档/测试偏差，跑完整验收。

### 必须覆盖的验收测试

- 存储：多 MB 的单条用户/助手/Agent 消息写入后 SQLite 文件大小基本不随正文增长；JSONL 完整追加、Unicode、树形分支、压缩摘要不改原文；在追加前后/完整行无换行/确认前后逐点杀进程，恢复两次状态不变且不重复模型调用或工具派发；同键不同 payload 冲突；流式取消保留部分正文，硬崩溃不补造终态；重启后历史、固定的上下文前缀、快照和搜索可恢复。
- 恢复与外部动作：等待审批时杀进程、审批后通过只执行一次并新建 loop continuation；toolResult 已提交且模型未派发可安全继续；模型已派发无终态、Worker 已提交 JobStart 后断线、取消确认前断线均为 unknown 且不重发；自然完成与取消竞争保留一个真实终态；迟到回执只存证据；task panic/租约孤儿被巡检收口，Run 不永久 running；委派结果跨重启恰好消费一次，目标 unknown 不覆盖源显式 cancelled。
- 额度与等待：多 Actor 同刻争最后一个并发/预算/Worker 槽位只有允许者获批；预算预留→结算幂等；无 usage 的 unknown 不自动退款；审批/工具/委派超时跨重启只触发一次；取消先胜不创建 Job，批准先胜后取消不能在 Worker 本地启动。
- 搜索：中文、1–2 字短词、大小写不敏感、结果限制、权限隔离、无 FTS 表/触发器和 SQL MATCH；授权记忆可见、未授权记忆和私有 Thread 不可见；长扫描中途撤权后后续页不再泄露。
- 对象与备份：对象 SHA-256 去重、原子写入、缺失/损坏报错；备份拒绝非空目标且包含全部 JSONL/objects；恢复在副本预检并覆盖 Windows/POSIX 各发布阶段崩溃后仍只有唯一可写版本；manifest 路径逃逸/符号链接被拒；孤儿 GC 在写门禁内覆盖对象内部多层引用、共享哈希与未提交预留不误删，删后审计。
- 数据库约束：幂等键按 owner 作用域不互相碰撞、可空键 partial unique；内联列长度 CHECK；所有不可变表/触发器生效；inbox 唯一约束生效。
- Worker：首次注册配对码并发只成功一次、凭据 0600/Windows ACL、失败配对不回显；重启不需要配对码；断网自动退避重连；服务端修改心跳参数须收到 ConfigAck 才切换阈值，NTP 跳变不误判；凭据撤销停止重试；同凭据/同状态目录双实例只有一个能执行；旧 epoch 的 Start/Result/Cancel 不能影响新实例；派发目标固定不漂移、目标离线不回退到其他 Worker；未开始 Job 断线重排、已开始 Job unknown 不重试；结果 ACK 丢失重传幂等；正常结束/取消后包括 setsid/double-fork 的所有 Job 子进程全部消失（Linux cgroup v2 与 Windows Job Object 各测）；Job 无法读取 supervisor 凭据；大文件分块上传哈希一致；TLS 强制链+主机名校验；路径逃逸含 symlink/junction 被拒。
- 部署：CI 在 Linux runner 实际构建 brain/worker 的多架构镜像并做 brain 健康检查、Worker 配对/心跳/退出清理冒烟；两个 systemd unit 和安装脚本语法/升级测试；Windows Worker 原生构建测试；GHCR 镜像实际 pull 验证。
- API/前端：统一 JSON 错误体覆盖框架级错误、Webhook 前缀校验、React 构建和静态资源、登录/审批流程回归。
- Actor/Mailbox：同一 Thread 多消息 FIFO、排队 Run 不并发写日志、模型等待期间取消和新投递可处理、流式 token 不经过 Actor mailbox 导致堆积、目标 Agent 并发已满返回 `target_busy` 且不写新 Run、崩溃后 pending Run 与恢复意图重建 mailbox、重复 `DeliverAgentMessage` 不重复追加或触发。

## 7. 开始实现前的遗漏与边界清单（已决定）

以下问题在开工前定稿，实施时不再临时选择：

1. **同一 Thread 的并发 Turn 与并发限制：** 同一 Thread 同时只允许一个活跃 Run。新的用户请求先按需求 4.3 检查 Agent 并发上限（未结束的 pending/running/waiting Run 计入）；达上限时在写消息前拒绝。未达上限但该 Thread 已有活跃 Run 时，消息持久化并创建 `pending` Run 按 FIFO 排队，不返回冲突，不交叉追加两个 Run 的消息、不产生隐式分支。不同 Thread 可并行至配置上限。Agent 直接消息投递同样计入目标 Agent 上限；目标已满时返回明确的 `target_busy`，不静默丢弃，也不越过上限启动 Run。分支只能通过显式 fork 产生。
2. **流式增量与正式日志分离：** SSE 实时推送和模型流任务产生增量，Actor 只接收阶段/完成/取消信封；增量有节流地写入暂存文件，提交正式 JSONL 时才定稿。客户端断开不会取消或丢失 Run（只有显式取消才取消）；活跃进程内取消/超时保留已生成正文并正常定稿，进程硬崩溃则丢弃暂存，Run 按 §1.2 从已提交消息和尝试记录恢复，不补造第二条终态。
3. **在线读取一致性：** 读 Thread 时只读取到有换行的完整条目；API 分页用 `after_seq`/限制条数，列表/搜索不全量载入整个文件；业务读到的最后一条未提交尾行不算消息。
4. **Thread 创建与文件恢复：** 新建 Thread 先原子创建带 header 的 JSONL 并 fsync，再提交 threads 行；失败清理。启动时清理无主空文件，发现 DB 有 Thread 而文件丢失/header 损坏报告完整性错误，不静默显示空历史。
5. **写意图表的生命周期：** `log_intents` 只存控制字段，不含正文，必须包含偏移/序号/期望哈希与状态，按 §2.6 的逐步提交和按 kind 的恢复矩阵处理；已提交确认后清除。恢复不依赖进程内状态，不能把日志中条目的出现当作外部动作成功的证据。所有 Thread JSONL 追加（含双方直接消息条目）都走同一协议，重复 entry id 幂等。
6. **对象写入与 GC：** 先完整写对象再引用；孤儿对象宽限期后清；GC 需与备份同级的独占维护写门禁，从全部控制引用、JSONL 引用及对象内容内的显式引用边计算可达性，任何可达或未清算预留的对象不删。删除对象/失败清理错误要记录审计，不静默。JSONL 引用的附件必须是已提交 artifact，不直接引用匿名临时对象。
7. **完整性错误行为：** 缺失/损坏对象、JSONL 中间坏行、manifest 与哈希不一致都返回带错误码的完整性错误，不在上下文构建时静默跳过。尾部未提交半行例外，按崩溃恢复规则截断。
8. **Worker 派发两阶段：** 使用 `JobDispatch → JobAccepted → 服务端提交并发 JobStart → Worker 启动`；只有服务端提交 JobStart 后断线才标 unknown，之前可重排；Worker 绝不先启动再等确认。
9. **Worker 目标与超时：** Agent 只能从 Brain 暴露的 Worker 信息中按 `worker_id`（或其明确配置的默认目标）选择；派发只向该目标，不在空闲 Worker 间自动选路。同 Worker 单任务，目标忙时进入该 Worker 的持久 FIFO 队列并受工具调用 deadline 限制，可被显式取消；目标离线、禁用该工具或策略不符时立即返回明确失败。Job 到 deadline 时 Worker 终止进程树并报告超时/失败。换目标是一次新的显式调用，不能自动迁移已有未终结副作用的尝试。
10. **Worker 崩溃清理与执行隔离：** Windows 用每 Job 禁 breakaway 的 Job Object 和 KILL_ON_JOB_CLOSE；Linux 用每 Job 独立 cgroup v2 scope 加持久化 scope 记录清理，不能靠 PGID、整服务 control-group 或整个容器 PID namespace 冒充每 Job 隔离。Worker 启动先取本地单实例锁，按持久化 scope 清理旧代；Job 以受限 OS 主体运行，不能读取 supervisor 的长期凭据、允许列表或控制状态。进程只在所属 Job 内受管，安装文件和缓存可持久，后台服务跨 Job 存活不在首版承诺内。
11. **外部动作尝试与唯一终态：** 模型请求、审批消费、Worker 派发、跨 Agent 投递每次先持久化尝试身份、目标、输入/ payload 哈希与围栏，再发送/提交；结果先持久化唯一终态再 ACK，重复回执幂等，冲突终态审计而不覆盖。模型请求或已提交的 JobStart 之后无终态即 unknown；取消只在确认停止后标 cancelled；未知不得自动重试或释放 Worker 槽位。
12. **审批、等待与预算：** 审批消费、取消与派发按 Run/等待代次和 Job 状态在 SQLite 原子竞争，取消先胜时不能创建/启动 Job；批准先胜而 Worker 前取消则由 Worker 启动前校验阻止。每个待审批、定时器、委派等待或其他非终态等待都持久化引用、代次和截止时间，重启扫描及周期巡检能幂等唤醒；原子预留预算/并发槽位，预留→实际结算，未取得 usage 的 unknown 保留敞口，所有辅助模型调用同账本。
13. **Thread 头、快照与终态：** threads 保存唯一 head/revision，追加以期望 head CAS；Run 固定 base 前缀与分支头，运行中到达的新输入只属后续 Run；纯消息硬崩溃不产生第二条终态，恢复依据 §1.2 与 §2.6。上下文快照/摘要不得越出所选前缀或吞掉最新用户消息，安全授权每次从权威控制记录重新检查。

## 8. Agent Loop 内核与 Provider 层（实施基线）

> **实施状态（2026-12-26）：** 首批两个库 crate 已实现，`pi-ai` 覆盖 OpenAI Chat Completions、Anthropic Messages、Google Generative AI 与环境变量 API key，`agent-loop` 提供无持久化的 PI 风格异步内核；两者均已通过本地 fixture/注入端口测试，尚未接入旧 runtime/API/Worker。它们的范围与后续持久执行层待补项见 [rust-port-contract.md](rust-port-contract.md)。

### 8.1 Agent Loop 以 PI 内核为蓝本，用 Rust 重写

- **不直接引入 Bun/Node/TypeScript 运行时。** 本机核对 `@oh-my-pi/pi-agent-core`：agent-loop、agent、compaction、proxy、run-collector、telemetry 都是 TypeScript/Bun 源码，Rust 仅在 pi-natives 加速库；整包带入会违背单 Rust 二进制、跨平台和低内存目标。OMP 只参考 compaction、事件流、工具钩子和上下文管理思路，不搬运行时。
- **PI 核心内核很小，用 Rust 重写成独立 crate。** 首批代码拆成 `personal-agent-pi-ai`（`crates/pi-ai`，规范类型与 Provider 适配）和 `personal-agent-agent-loop`（`crates/agent-loop`，异步 loop 内核），便于并行实现和假端口测试；后续由 `agent-runtime` 通过适配层接入，不直接耦合旧 V1 循环。主要语义：`AgentMessage` 到 LLM message 的转换边界、流式事件、`AbortSignal` 式取消、工具调用循环、工具结果回灌、turn/agent 结束事件、可取消的部分文本。保留 MIT 版权声明；不搬 PI 的 TUI、内置 coding tools、扩展生态或 provider 全家桶。
- **Actor 只在 Thread 外层。** Thread Coordinator/Actor 负责入站排队、选 Run、JSONL/SQLite 持久化、提交取消与对外事件；PI 风格 Agent Loop 是普通异步状态机/事件流，不知道 SQLite、JSONL、HTTP、gRPC、Worker 或 Actor 的存在。Agent Loop 不把每次模型回调/工具回调改造成 Actor 消息，只接受取消信号并向事件回调输出事件；长模型调用和 Worker 等待在 Actor 外任务运行，生命周期事件回 Actor。
- **依赖注入的端口：** loop 只依赖 `ModelClient`（流式事件、abort、usage/error）、`ToolExecutor`（工具 schema 发现/执行/取消/unknown）、`ContextSource`（上下文消息与工具结果）、`EventSink`、取消令牌。Provider 具体实现只出现在 Model Gateway 之后；工具具体实现在 Tool Gateway 之后。
- **工具边界：** PI 的内置文件/shell/edit 工具全部去除；文件、shell、其它本机/系统工具统一通过 Tool Gateway 路由到 Worker，Brain 不代跑。必须修改 Brain 自身控制面的动作（`delegate`、`remember`、审批/预算/控制任务）保留为 Tool Gateway 的 Brain 内部工具，不发给 Worker 反向控制 Brain。初期工具执行按顺序模式，不启用自动重试；只有明确只读且无副作用的调用才可考虑并行。
- **适配原需求而不是照抄 PI 默认行为：** 模型请求发出后响应丢失仍为 `unknown` 且不自动重试；明确 provider 错误为 `failed`；工具审批、payload hash、预算、上下文快照、压缩不删原文、跨 Agent 历史隔离均由外层 Gateway/存储保证；取消时保留已生成部分文本。
- **事件对齐：** loop 输出规范化事件（run/agent 开始、turn 开始、消息开始/增量/完成、工具调用开始/增量/完成、turn 结束、agent 结束、错误/取消、usage），直接映射到内部持久化/SSE。模型流式增量继续绕过 Actor mailbox，按 §1.1 节流写 staging、直接推 SSE。

### 8.2 Provider 层的职责与规范消息

- Provider 不是每个品牌一份大代码，而是三层：**Provider 预设（数据）→ API 协议族（代码适配器）→ Auth/Credential（解析/刷新）**。PI 的 pi-ai 就是按这个结构组织：Anthropic/OpenAI/Google/Vertex/Bedrock/Mistral 等少数协议实现，被几十个 provider preset 复用；混合 API 的 provider（如 GitHub Copilot/OpenCode Zen）按 model 选择协议。
- **规范消息类型** 固定在 loop 一侧（可参考 PI 的 `AgentMessage`/`Message` 语义）：text、thinking/reasoning、toolCall、toolResult、image/artifact reference、usage、stopReason，以及 provider 专用的不透明 `provider_meta`。每次请求由当前 model profile 的适配器转成 provider wire format；解析响应后转回规范消息，再交给 loop/JSONL/SSE。
- **协议族适配器**（按优先级）覆盖：
  1. `openai-completions`（现有兼容面，覆盖多数 OpenAI-compatible 服务、DeepSeek、Groq、Cerebras、OpenRouter、xAI、本地 Ollama/vLLM 等）；
  2. `anthropic-messages`（Anthropic 与兼容端点）；
  3. `openai-responses`（含 Azure Responses 变体）；
  4. `google-generative-ai` 与 `google-vertex`；
  5. `bedrock-converse-stream`；
  6. `mistral-conversations`；
  7. 混合/特殊 provider（Copilot、OpenCode Zen、Codex/ChatGPT 订阅路线等）复用上述协议加专门 auth/header 策略。
- 不至少为每个品牌写单独 HTTP 客户端；provider 预设以静态数据（内置 JSON 资源）加配置覆盖存在：`provider_id`、API 协议、默认 base URL、认证策略、模型目录（context window、max output、工具/推理/图片能力、价格）。模型目录可随代码内置并允许 `model_profiles`/配置覆盖；不依赖运行时拉取供应商目录。
- 自定义/私有 OpenAI-compatible 或 Anthropic-compatible 端点保留为自定义 provider 配置，可填 base URL、API family、认证引用和模型能力；不在仓库里捆绑供应商 SDK，HTTP/SSE 解析由统一适配层用 Rust 实现。PI/OMP 的图片生成、分类器、llama.cpp、Pi 私有协议不在本轮核心范围；若未来需要，作为新协议适配器接入同一 trait。

### 8.3 Provider 模型状态与跨 provider 切换

- 有状态字段必须原样保留在 assistant 消息的 JSONL 条目中：thinking block/signature、Google thought signature、OpenAI Responses 的 reasoning item/encrypted content、provider request/cache 标识等；作为不透明 `provider_meta`，不进入用户可见正文，不参与跨 provider 解释。
- 同 provider/模型继续对话时把不透明字段回放给适配器；切换到其他 provider/模型时只保留规范文本/工具调用/工具结果，丢弃不兼容的 reasoning/provider 状态，并在快照 manifest 记录 provider/model 与转换结果；不能让旧 provider 的签名导致新 provider 报错，也不能把隐藏 reasoning 泄露进可见文本。
- 工具 schema 与结果：统一 JSON Schema/参数校验；适配器负责 provider 的严格 schema、tool call ID、并行调用、工具结果角色映射；流式 tool-call 参数先累积并校验，非法/截断参数按规范错误处理。
- 用量与费用：适配器把 provider usage 归一为 input/output/cached/reasoning tokens；模型目录提供单价换算为微单位，拿不到 usage 时用估算并标注来源；请求前预算闸门仍用估算，响应后账本记实际值；`unknown` 不记成功费用但保留未确认请求记录。

### 8.4 认证、凭据与 OAuth

- **API key（第一优先）：** 沿用 `secret_ref` 只存环境变量名的规则；provider 定义声明认证 header/查询方式；不把明文密钥写入配置/DB/日志/JSONL/原始请求快照。
- **OAuth/订阅账号与云认证（后续同层接入）：** 凭据存本机受保护文件（config 目录、0600/Windows ACL、原子写），DB/模型配置只存 auth 引用；实现 PKCE + loopback 回调、device code/手动粘贴 fallback，支持 refresh token 单飞刷新、撤销/失效状态。`personal-agent auth login/logout/status` 作为管理入口；Docker 将认证目录挂持久卷；退出/失效必须明确报错，不静默回退到另一账号重发请求。
- **OAuth 实现清单参考 PI：** Anthropic Claude 账号、OpenAI/ChatGPT/Codex、GitHub Copilot、OpenRouter、xAI、Kimi 等模块化 OAuth；先完整落地 API key 和 OpenAI-compatible + Anthropic + Google 等高频 provider，随后补 Responses/Vertex/Bedrock/Mistral 和 OAuth。具体 client id/endpoint 作为 provider 目录数据，适配器不把 token 写入数据库或日志。
- **数据保护：** 所有 raw 请求/响应落对象前移除 Authorization、Cookie、API key、OAuth token；错误消息过滤供应商返回中的敏感头；OAuth credential 文件不进入 Brain 数据备份，登出清除。

### 8.5 错误、超时与取消语义

- 请求未发出前失败（配置/构建请求/认证解析失败）→ Run failed，无模型请求生效；请求一旦发出后连接中断/流在终止事件前断开/结果不可确认 → Run `unknown`，绝不自动重试；供应商明确返回 HTTP 错误或终止 error 事件 → `failed`；用户取消 → `cancelled`，保存已收到的部分文本。
- provider 流解析器必须区分：正常 stop、tool_use、max tokens、content filter、明确 provider error、连接丢失、协议损坏；未知事件忽略但记录诊断，不能把缺 final 事件当成功。
- 取消令牌贯穿 DNS/连接/读取/流式解析；超时包括连接、首字节、空闲间隔与总时长（由模型配置/默认值决定）；取消/超时后释放连接；错误不回显 API key/OAuth token。

### 8.6 Provider 验收测试

- 使用本地 Mock HTTP/SSE 服务录制的协议夹具测试各协议族，不需要真实 API Key：流式文本、thinking、工具调用分片/并行、usage/费用、stopReason、错误响应、流中断、超时、取消。
- 覆盖规范消息双向转换、跨 provider 切换时丢弃不兼容的不透明状态、同 provider 回放签名、模型目录定价/上下文窗口、custom endpoint；OAuth 登录/PKCE state 校验/refresh 单飞/失效错误/凭据权限与脱敏；tracing、DB、JSONL、原始请求快照均不含密钥/token。
