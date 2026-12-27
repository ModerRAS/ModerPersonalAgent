# 架构决策

这里记录已经落地的决定。后续如果要改，先补一条新记录，不要直接改掉旧行为。

> **版本口径（2026-12-27 标注）：** 本文件是按时间累积的决策日志，条目本身不表示已实现。ADR-001～036 主要是 V1 已实施决定；**V2 目标以 ADR-038～054 为准**。已被后续 ADR 取代的旧条目只加标注、保留原文作历史，不重写旧决定。哪些已实现只看 [V2_STATUS.md](V2_STATUS.md)；V2 目标设计见 [design.md §V2](../specs/personal-agent/design.md)。

## ADR-001 模块化单体

Cloud Brain 是一个 Rust 进程。模块通过 Rust 接口和数据库通信，不拆微服务，不引入 Redis、PostgreSQL、NATS、Kafka、Temporal 或 Kubernetes。

## ADR-002 状态机采用第一份规格

Agent 只有 `active`、`disabled`、`archived`。没有 `draft`。Run 使用 `pending`、`running`、`waiting`、`succeeded`、`failed`、`cancelled`、`unknown`。`unknown` 不是终态，也不能直接改成 `cancelled`。等待原因放在 `wait_reason`，不拆成 `waiting_model` 之类的状态。

## ADR-003 标识和时间

主键是 UUIDv7，数据库里存 TEXT。业务时间是 UTC Unix 毫秒。JSON 字段用 TEXT，并用 `json_valid()` 约束。

## ADR-004 迁移顺序

`model_profiles` 放在 `0001_core.sql`，因为 Agent Version 要引用它。`messages` 放在 `0002_execution.sql`，因为它要引用 Agent Run。版本表使用 sqlx 的 `_sqlx_migrations`，不再自建 `schema_migrations`。

## ADR-005 不建立循环外键

`agent_runs` 用可延迟外键指向 `task_steps`。`task_steps.agent_run_id` 不反向声明外键，由应用保证。复合外键要求被引用列按同样顺序具有 UNIQUE。

## ADR-006 记忆归属

`memories.owner_type` 只有 `user` 和 `agent`。共享通过 `memory_grants`，不因为协作关系自动共享私有记忆。

## ADR-007 单写入器

所有写操作进入一个有界队列和一条 SQLite 连接。读使用连接池。`batch_size` 被解析，但不把无关业务事务合并到同一个 SQLite 事务。事务里不能等待模型、Worker 或 HTTP。

## ADR-008 费用零值

费用和 Token 上限小于或等于 0 表示不启用。判断是 `projected > limit`。没有内置供应商价目表。Mock 费用是 0。

## ADR-009 模型副作用

连接失败是可重试的 `Unavailable`。请求发出后超时或响应丢失是 `ResponseLost`，Run 进入 `unknown`，不自动再调用一次。供应商返回了 HTTP 错误体，则视为已确认失败。

## ADR-010 启动恢复

`running` 且存在 `started` 模型请求：模型请求和 Run 都标为 `unknown`。`running` 且存在 `running` 工具调用：工具调用和 Run 都标为 `unknown`，不自动再执行。`running` 但模型请求和工具都没有处于未确认状态：Run 标为 `failed`，原因是执行被中断，不重新排队。`pending` 保持 `pending`，并出现在恢复报告里。`waiting` 保持等待。

## ADR-011 工具调用只经过 Tool Gateway

模型返回工具调用后，模型请求记为 `succeeded`，然后进入 Tool Gateway。`auto` 且执行位置为 `cloud` 的工具在 Schema 通过后执行，结果写回对话并进入下一轮模型调用。`deny`、参数不合法、未注册、没有执行器，以及 `worker` / `external` 工具都不会调用处理函数。`approval` 写入待审批记录并把 Run 改为 `waiting`。超时或执行中断记为 `unknown`，不自动重试。幂等工具的成功结果按参数复用。

## ADR-012 并发

Agent Run 硬限制和单 Agent 上限会拒绝超出的请求。软限制只记录警告。单 Agent 配置项名字沿用 `per_agent_soft_limit`，执行时按硬上限处理。模型请求并发和 Worker Job 并发尚未执行。

> 后续更新：模型请求并发已由模型信号量实现（见 ADR-034），Worker Job 并发已由 ADR-031 实现；本条后半句只保留为当时的历史记录。

## ADR-013 实时通道

用户流式输出使用 SSE。Worker 以后使用 gRPC 双向流。本轮不引入 WebSocket。`GET /runs/{id}/events` 只回放已落库的文本。

## ADR-014 认证后置

V1 是单用户，但认证留到 Phase 9。在此之前 API 默认绑定 `127.0.0.1`。不要把未认证的服务暴露到公网。

## ADR-015 密钥

配置和数据库只保存 `secret_ref`。OpenAI 兼容客户端从该环境变量读取密钥。`Debug` 输出固定写成 `<redacted>`。错误信息不包含响应正文，避免把密钥打进日志。

## ADR-016 全文检索

Messages 和 Memory Versions 使用 FTS5 trigram，`case_sensitive` 为 0，内容表使用底层 INTEGER rowid。FTS 是派生索引。搜索结果即使以后暴露，也必须再做权限过滤。

## ADR-017 审批消费

审批状态保持规格中的 `pending`、`approved`、`rejected`、`expired`、`cancelled`。消费使用 `consumed_at`，不新增 `consumed` 状态。执行前比较调用方提交的 hash、库存 hash 和当前参数的 SHA-256。三者不一致就不改状态、不调用处理函数。批准和执行开始放在同一个写入事务里，避免两次批准都执行。

## ADR-018 Worker 队列

尚未分派的 Worker Job 允许 `worker_id` 为空。Worker 表不保存长期明文凭据。

## ADR-019 测试同步级别

生产默认 `synchronous = NORMAL`。会关闭再打开数据库的测试使用 `FULL`，并在重新打开前做 checkpoint。

## ADR-020 许可

仓库根目录的 LICENSE 是 GPL-3，因此 crate 使用 `GPL-3.0-only`。

## ADR-021 查询方式

数据库访问使用 sqlx 运行时查询，而不是编译期 `query!` 宏。这样不要求构建机预先准备离线数据库。迁移文件仍然是 schema 的事实来源。

## ADR-022 上下文预算

第一版 Context Builder 按字符数除以 4 估算 Token。历史从最旧的一条开始丢弃，但始终保留最后一条用户消息。装不下最后一条时，Run 失败，不静默截断。当时记忆检索还没有接入，引用是空数组。ADR-025 之后，实际注入的记忆写入 `memory_refs`；预算不足时先丢掉重要性较低的记忆。

## ADR-023 任务执行

每个步骤是任务私有 Thread 上的一次 Agent Run，这样历史、工具和取消都复用现有执行器。调度一次只取一个依赖已满足的步骤，不并行。`unknown` 表示副作用可能已经发生，任务停住，不重试，也不启动新步骤。`retry_then_fail` 只重试已确认失败的步骤。`manual_recovery` 的 resume 不恢复仍在 waiting 的审批。启动时先恢复 Run，再恢复任务；步骤已经是 unknown 时不继续调用模型。

## ADR-024 委派不共享对话

委派只传递一条指令。目标 Agent 在新的私有 Thread 上执行，上下文里没有调用方或其他 Thread 的历史。调用方只保存目标的助手回复。Router 和专业 Agent 可以发起；临时 Agent 不能。目标必须是唯一的启用中专业或临时 Agent，不能是自己，也不能是 Router。已经处于委派中的 Run 不能再委派。幂等键命中时返回已有记录，不创建第二次执行。目标 Run 为 unknown 时，调用方也记为 unknown，不自动重试。

## ADR-025 记忆可见性

记忆的拥有者是 user 或 agent。Agent 执行时只能注入三类 active 记忆：自己拥有的、当前 Thread 用户拥有的，以及 `memory_grants` 授给该 Agent 或该用户的。没有授权时，看不到其他 Agent 的私有记忆。`read` 不能追加版本，`write` 可以。版本表拒绝更新和删除。内容不变时不新增版本。归档和 tombstone 退出上下文和检索。上下文快照的 `memory_refs` 记录实际注入的记忆 ID。全文检索复用同一条可见性条件。

## ADR-026 反思不改主 Run

反思创建新的私有 Thread 和 `fork_type=reflection` 的 Run，并记下当时的快照修订。它不迁移主 Run 的状态，不改主 Run 的结果，也不改主 Thread 里已经存在的消息。模型如果在反思中请求工具，这次 Run 失败，处理函数不会被调用。主 Run 的执行修订或更新的快照超过基础修订时，反思记为 stale，不能接受。只有 `accept` 才追加一条 `context_injection`。这条消息不属于主 Run。反思不能再发起反思。次数和同时进行的条数分别受 `max_reflection_runs` 和 `max_parallel_runs` 限制。

## ADR-027 事件先落库，调度走同一入口

事件在返回成功之前先提交。带外部 ID 时按来源名和外部 ID 返回已有记录，不另开 Run。没有外部 ID 时，在配置的时间窗内按来源名和载荷哈希去重。Webhook 只保存 `secret_ref`。签名是正文的 HMAC-SHA256，比对失败或环境变量缺失时返回 403，并且不插入事件。日志和错误信息不包含密钥。触发器 `approval_policy=required` 只记录 skipped。事件 Run 的 `trigger_type` 是 `event`，因此不会按用户消息的风险策略自动反思。Outbox 保证同一投递最多启动一次 Run；结果 unknown 时不重试。调度不直接调用模型，而是写入 `source_type=scheduler` 的事件。漏执行的 `skip` 不触发，`fire_once` 只补最近一个槽，`fire_all` 按槽补齐并限制单次数量。cron 使用五段表达式和显式时区偏移。日和星期都受限制时按或关系计算。Outbox 的 `http.delivery` 发到外部 HTTP：连接失败可重试，发出后无法确认则标为 unknown 并不再重试。

## ADR-028 Worker 凭据和已开始任务

配对码和长期凭据只保存 SHA-256，明文不进 `workers` 表，也不写日志。配对码消费和 Worker 登记放在调用方顺序完成；码过期、已用或不存在时返回同一句“无效”，不回显原文。没有同时配置证书和私钥时，gRPC 拒绝非环回绑定。能力声明不是授权，云端仍不执行 `execution_location=worker` 的工具。写入、shell 和浏览器先走审批，批准后才派发。文件路径限制在 Worker 工作目录内。shell 使用参数数组，不经过 shell 解释器。幂等工具只在上一次调用已经 succeeded 时复用结果。未开始的 Job 在断线后回到队列。已经写入 `started_at` 的 Job 标为 unknown，Run 先从 waiting 回到 running，再进入 unknown，不自动派发第二次。等待中的 Run 不能直接改成 unknown。

## ADR-029 单用户会话

操作者密码只放在 `auth.password_env` 指向的环境变量里，不写入配置文件或数据库。会话令牌和 CSRF 令牌只保存 SHA-256。Cookie `pa_session` 是 HttpOnly、SameSite=Strict。修改请求必须带 `X-CSRF-Token`，并且和库存哈希一致。错误密码和过多尝试的错误信息不包含提交的密码。启用登录后，审批 `decided_by` 使用配置中的操作者名称。未启用时服务只能绑定环回地址，决定者保持 `local-operator`。Webhook 继续使用 HMAC，不要求会话。

## ADR-030 写入批次不合并事务

`batch_size` 和 `batch_interval_ms` 让写入器在处理完一条任务后，继续取走已经在队列里的任务，最多 `batch_size` 条。间隔大于 0 时，队列暂时为空可以再等一小段时间。每一条任务仍然单独提交。一条失败不会回滚同一批里已经提交的另一条。事务里仍然不能等待模型、Worker 或 HTTP。

## ADR-031 Worker 任务并发

`worker_jobs_limit` 是全局上限。状态为 dispatched、acknowledged 或 running 的任务占用名额。领取和计数在同一个写入事务里完成。超出的任务保持 queued，不失败，也不标成 unknown。名额空出来后，下一次领取才继续派发。

## ADR-032 凭据和主密钥轮换

轮换 Worker 凭据时，旧的 active 哈希改为 revoked，并插入新哈希。明文只在这一次响应里返回。审计不记录明文或哈希。已经开始的任务不会因为轮换被自动重做；连接在下一次心跳或任务通知时断开，已开始的任务按断线进入 unknown。主密钥轮换只替换配置里的环境变量名。两个变量都要在轮换时读到至少 16 个字符，然后立刻丢掉。

## ADR-033 Worker 本地权限

目录、主机和操作类型的额外限制由 Worker 进程执行。`--dir-allow` 是工作目录内的相对前缀，`--host-allow` 是浏览器主机，`--op-allow` 是 echo、read、list、write、shell、browser。留空表示不在原有工作目录、命令允许列表和网络检查之外再收窄。这些限制不是云端授权，云端仍不代跑 Worker 工具。

## ADR-034 模型请求并发已执行

模型请求并发上限默认 8，由共享信号量执行；`concurrency.model_requests_limit` 为 0 时配置校验拒绝启动。16 个 Run 同时请求、只有 8 个模型调用在途的压力测试覆盖了该上限。

## ADR-035 Worker 心跳、凭据文件与取消

> **已被 ADR-042 取代（V2 目标）。** V1 当前实现仍沿用本条描述的 CLI 心跳、凭据文件与“收到取消即标 cancelled”行为，见 [WORKER_PROTOCOL.md](WORKER_PROTOCOL.md) 的 V1 标注；不要把它当作 V2 目标。

Worker 客户端注册成功后启动独立心跳任务，默认每 15 秒发送 `Heartbeat`，`--heartbeat-interval-ms` 可调；服务端收到心跳后刷新 `workers.last_seen_at`，每秒的 `reconcile_workers` 在超过 `offline_timeout_seconds` 后把 Worker 标为 offline 并按既有规则处理在途任务。首次配对成功时，若指定 `--credential-file`，客户端把 `{worker_id, credential}` 原子写入该 JSON 文件（Unix 权限 0600，目录自动创建）；后续启动优先读取该文件并发空 `pairing_code`，不重复消费一次性配对码。服务端在取消 Run 或 Task 时把未完成 Worker Job 和对应工具调用标为 cancelled，通过连接通知下发 `JobCancel`，Worker 在执行任务期间同时读取入站帧并以 `JobCancelled` 确认；已取消任务的迟到结果或产物不会把取消改回失败，也不会打断连接。

## ADR-036 调度步进与备份恢复完整性

五段 cron 的单值步长（如 `1/5`）按标准从该值走到字段域上界。`tick_schedules` 逐条处理到期任务，单条失败记录后继续其余任务并在结束时返回首个错误。备份在任何写入前检查目标（非空目录拒绝覆盖、目录嵌套拒绝且不留目录），在同一父目录的 staging 目录完成 `VACUUM INTO`、产物复制和 manifest 后原子 rename 发布，失败清理 staging。恢复先验证 manifest 格式、文件数、字节数和产物目录，再复制；中途失败清理本次新建的 DB 与产物。

## ADR-037 Docker 优先部署

> **已被 ADR-043 取代（V2 目标）。** 下文仅作 V1 历史：共享网络单 Compose、Worker 镜像预装 Chromium 与 systemd 仅作可选备用，均不再是 V2 目标；V2 为分机双镜像、Docker 与 systemd 并列。V1 当前可运行方式见 [DEPLOYMENT.md](DEPLOYMENT.md)（已标 V1）。

生产部署首选仓库根目录的 Dockerfile 与 docker-compose.yml：多阶段镜像同时构建 brain 和 worker 两个二进制，运行镜像非 root（uid 10001），brain 以 `/data` 卷保存数据库与产物，worker 通过 `network_mode: service:brain` 共享环回网络连接 gRPC（不需要对外暴露 50051 或 TLS），用独立卷 `/credentials` 持久化凭据文件、`/workspace` 保存工作目录。`PA_AUTH_PASSWORD` 由 compose 强制必填，配置默认启用认证；worker 镜像安装 Chromium 以支持浏览器工具。systemd 与 `deploy/install.sh` 保留为不使用 Docker 的可选方案。

## ADR-038 会话历史改为 JSONL，SQLite 只做控制面

2026-12-25 重新设计，取代 V1 把 `messages`、`message_parts`、`agent_messages.content` 等正文内联进 SQLite 的做法。每个 Thread 使用一个追加式 JSONL 条目树，`id/parent_id` 支持以后的分支与压缩；完整条目只追加不改写，流式输出先写 staging 文件，完成/取消时再追加完整消息。Agent 间消息正文写 Agent mailbox JSONL，接收方 Thread 只追加引用；SQLite `agent_messages` 只保存投递、幂等和条目引用。`memories` 的版本正文也不再内联，放内容寻址对象并由 `memory_versions` 引用。项目未发布生产版本，因此重建干净的初始 schema，不保留旧的 messages/message_parts 表和兼容迁移。

## ADR-039 删除 FTS，搜索改为文件扫描

删除 `messages_fts`、`memory_versions_fts` 及全部同步触发器，数据库不再保存全文副本。搜索按当前操作者/Agent 可见范围扫描 Thread JSONL、Agent mailbox 和授权记忆对象文件，解析 JSON 后做大小写不敏感的 Unicode 字面子串匹配，支持中文与 1–2 字符短词。权限过滤在选择文件时完成；采用纯 Rust 流式扫描，不依赖外部 `rg`，不建立持久索引。

## ADR-040 大对象外置与有界 SQLite 字段

新增内容寻址对象表 `objects` 和 `data_dir/objects` 文件存储，写入采用临时文件、SHA-256 校验、fsync、原子 rename；`artifacts` 引用对象哈希，内部对象不进入用户产物共享权限。原始模型请求/响应（脱敏）、事件载荷、审批快照、上下文快照 manifest、记忆版本正文、超大工具/Worker 结果、任务/反思/审计详情以及超过上限的 JSON 都进入对象存储或 JSONL；SQLite 只保留控制状态、哈希、字节数和引用，所有允许内联的文本/JSON 列必须有硬长度 CHECK。同步纠正幂等作用域：tasks 按 `(created_by_agent_id, idempotency_key)`，tool_calls 按 `(agent_run_id, idempotency_key)`，agent_messages 按 `(sender_agent_id, idempotency_key)`，可空键一律 partial unique。

## ADR-041 JSONL 与 SQLite 的一致性及备份

文件追加不放入 SQLite 事务。写入采用“SQLite 轻量意图行（不含正文）→ 追加 JSONL 并 fsync → SQLite 确认控制状态”；启动时截断未完成尾行，按 `log_intents` 补齐已落盘条目对应的状态、作废未落盘意图；未创建 Run 的孤儿用户消息恢复为 failed `RECOVERY_UNCOMMITTED`，已开始但未确认的模型请求保持 unknown 且不重试。数据目录加独占进程锁，单 Thread 串行追加。备份/恢复要求独占维护状态，覆盖 SQLite 一致性快照、全部 JSONL、objects、artifacts 和逐文件 SHA-256 清单；恢复先校验全部文件再原子发布，失败清理。

## ADR-042 Worker 注册、自动重连与取消确认

> **部分被取代/细化（2026-12-27 标注）：** 其中“Worker 崩溃遗留进程通过 Job Object/容器 PID 命名空间/systemd control-group 与启动清理处理”的粗粒度清理，已被 [design.md §3.6](../specs/personal-agent/design.md) 与 ADR-054 的**每 Job 独立 JobScope**（Linux 每 Job cgroup v2 子树、Windows 每 Job Job Object，取消/结束须确认全部子进程消失）取代；Artifact 上传由 ADR-044 改为分块。注册/心跳配置下发与确认、两阶段 Job 握手、单 Worker 单 Job、取消确认、显式 `worker_id`/FIFO 不自动改派仍是 V2 依据。**V1 当前实现未达到本 ADR（见 [V2_STATUS.md](V2_STATUS.md) 与 [WORKER_PROTOCOL.md](WORKER_PROTOCOL.md)）。**

取代 ADR-035 的 CLI 心跳和“收到取消即标 cancelled”语义。Worker 使用本地 `worker.toml` 加受保护权限的 `credentials.json`，按 GitHub Actions self-hosted runner 模式提供 `register`（一次性配对码换长期凭据）/`run`（重启复用本地身份）/`reset`；配对码默认 1 小时过期、单次消费、只存哈希，响应丢失需重新签发。断流后 Worker 在进程内指数退避重连（1–60 秒带抖动），不是退出靠服务重启。心跳与离线参数由 Brain 下发：RegisterAck 及后续 HeartbeatAck 携带最新心跳间隔，默认 15 秒心跳/45 秒离线超时且离线超时必须大于心跳安全倍数。单个 Worker 同时只执行一个 Job，服务端也只派发一个；Job 必须经 `JobDispatch → JobAccepted → 服务端提交并发 JobStart → 进程启动` 两阶段握手，避免把已启动任务误重排。取消必须实际终止该 Job 的完整进程树/Windows Job Object 并等待退出确认后，Worker 才回 JobCancelled，Brain 才能标记 cancelled；断线或失联时 Worker 终止活跃任务，服务端把未发 JobStart 的 Job 重新排队、已开始 Job 与 Run 标 unknown 不自动重做。Worker 崩溃遗留进程通过 Job Object/容器 PID 命名空间/systemd control-group 与启动清理处理。

## ADR-043 分机部署、GHCR 多架构镜像与双平台 Worker

取代 ADR-037 的同一 Compose 与共享网络方案。Brain 和 Worker 部署在不同机器，分别提供独立 Compose 和镜像 `ghcr.io/moderrras/personal-agent-brain`、`ghcr.io/moderrras/personal-agent-worker`，均发布 linux/amd64 与 linux/arm64 到 GHCR，由 CI 用 buildx/QEMU 实际构建并做启动冒烟。Brain 容器非 root、挂载配置与数据；Worker 容器不预装 Chromium，保留包管理器和持久化 workspace/home 缓存，让 Agent 自行安装浏览器及工具（容器默认具有安装权限）。配置和用户数据必须挂载到宿主机/卷。Docker 与 systemd 均为一等部署方式，systemd 提供 brain 与 worker unit。Worker 还提供原生 Linux 与 Windows 可执行文件；OS 差异仅存在于 Worker 的进程组/Job Object 和文件权限平台层，Brain 不含平台业务逻辑；Windows CI 实际编译并测试。

## ADR-044 协议大载荷与 API/安全收口

Worker ArtifactUpload 改为元数据/分块/完成三段式，大输出、DOM、stdout 超限自动落 artifact 并引用，不把大正文塞进单帧 gRPC 或 SQLite JobResult。Brain API 所有失败请求（包括框架级 JSON/Content-Type/body 超限/404/405/422/500）统一返回带稳定 code 的 JSON 错误体；Webhook HMAC 强制 `sha256=` 前缀；health/ready 公开，管理 API 保持登录与 CSRF。具体实施按 `specs/personal-agent/design.md` 的 V2 目标和验收矩阵执行。

## ADR-045 Agent 间直接消息改为双方对话条目（Grok Bot 模型）

取代 ADR-038/039/040 中关于 `agent-mailboxes`、`agent_messages` 投递表和消息内容哈希/条目引用的设计。参考 Grok Bot：`SendToAgent` 是一个工具调用，参数含 `tool_call_id`、目标 Agent、消息、投递方式等；发送方记录 `sent_agent_message(recipient, text)`，接收方记录 `received_agent_message(sender, text)`，工具结果直接返回送达、重复、目标不存在、禁止、不可达或无效目标；消息是对话记录的一等条目，不是单独信箱。我们的实现：`send_agent_message`/`delegate` 直接在发送方 Thread JSONL 追加发送条目、在目标 Thread JSONL 追加接收条目并触发/排队接收 Run；双方各自保存正文，不用 mailbox JSONL，不用共享哈希引用，不建通用 `agent_messages` 表。删除正文结构化 payload 的二级存储；直接消息投递结果作为源工具调用结果保存，幂等以源工具调用 ID/幂等键为准，重复调用不追加、不重复触发。委派 HTTP 接口若需按幂等键返回原记录，只保留最小控制字段的委派记录。接收 Thread 已有活跃 Run 时把接收 Run 置 pending 排队，仍保持同一 Thread 同时最多一个活跃 Run。

## ADR-046 运行时采用 Thread Actor 与 Mailbox

执行模型正式采用 actor：每个 Thread 一个 actor，独占该 Thread 的 JSONL、活跃 Run 和待处理状态；Agent 是身份，可拥有多个 Thread actor。用户消息、Agent 消息/委派、任务步骤、事件、审批、模型流式结果、Worker 结果、调度唤醒、取消与恢复全部作为信封进入目标 actor 的 mailbox，统一串行处理，外部系统只发消息不直接改状态。actor 在等待模型/Worker/HTTP 时只启动任务，不阻塞 mailbox，任务结果再以信封回来，因此取消和新消息可随时处理。Mailbox 是执行队列：接收的 Agent 消息直接追加到目标 Thread JSONL 的 `received_agent_message` 并创建 pending Run；内存 mailbox 可重建，不设独立 mailbox 文件或消息表。`DeliverAgentMessage` 由发送方 actor 发给目标 actor，目标 actor 落盘接收条目、排队 Run 后回执，因而目标忙碌时仍能投递并保证同一 Thread 单活跃 Run。

## ADR-047 Actor 模型的补充边界

> **注（2026-12-27）：第 4 条已被 ADR-048 取代。** V2 不设 `local_browser` 工具及相应 `browser_bin`/`host_allow`/浏览器环回豁免；其余条款仍适用。第 4 条原文仅保留作 V1 历史。

1. 并发上限沿用需求 4.3：pending/running/waiting Run 都计入 Agent 的非终止执行数，达上限的新请求在写消息前拒绝；未达上限但同 Thread 已有活跃 Run 时排队为 pending，不再以 `RUN_ACTIVE` 拒绝。Agent 直接消息计目标上限，已满返回 `target_busy`，不追加接收条目、不创建 Run、不丢已有请求也不越限。
2. 逐 token 的模型增量不进入 mailbox；流任务直接推 SSE、节流写 staging 文件，Actor 只接收开始/完成/失败/取消等生命周期消息。客户端断开不取消 Run。
3. `delegate` 按需求 10 为每次任务新建私有 Thread，只把最终助手回复返回；`send_agent_message` 投递到目标 Agent 懒创建的 `agent_inbox` Thread，异步多轮交流，目标回复需通过自己的发送工具回到发送方，不自动回灌全部助手输出。
4. **【已被 ADR-048 取代，仅 V1 历史】** ~~`local_browser` 只启动 Worker 配置中明确给出的可执行文件路径，不做 PATH/workspace 自动发现、安装监听或热更新；缺失/不可执行报错。Agent 自行安装浏览器是普通文件安装，若要交给 `local_browser` 使用需部署者配置路径并重启 Worker；外部命令只有 Actor 持久化状态后才对调用方确认。~~ V2 改为由 Agent 通过 `local_shell`/`local_fs_write` 安装并运行普通程序，不设 `local_browser`。
5. 空闲 Thread Actor 在没有活跃 Run、staging 和待处理队列时按 LRU/TTL 卸载，从 JSONL 与 SQLite 懒重建，避免每 Thread 常驻任务和内存。
6. 收到或发送的 Agent 消息都是不可信外部内容，只进入接收方普通上下文并记录 `untrusted_sources`，不能提升为系统提示或携带发送方的权限/记忆/私有 Thread。

## ADR-048 取消浏览器工具抽象

原需求 17 曾点名 `local_browser` 及其审批、环回例外，V1 据此实现了独立浏览器工具和配置。重新从能力模型审视：浏览器不是 Worker 的通用原语，只是 Agent 可以安装并启动的一个程序，单独抽象会把具体软件形态写进协议、配置、审批和权限模型。V2 删除 `local_browser` 工具、`browser_bin`、`host_allow`、浏览器专用环回豁免和 DOM/浏览器解析；Worker 只保留文件读取/列表/写入、shell 和 echo 原语。Agent 通过被允许的 shell 安装 Chromium/Playwright/Node 等到持久化工作目录或 home，写脚本后由 shell 启动，由 JobScope 统一捕获并清理整个进程树，输出按普通产物上传。`local_fs_write` 与 `local_shell`（含通过 shell 启动的浏览器）仍需要云端审批和命令白名单；网络限制由部署者的系统/容器网络策略负责。需求 17 的用户故事、第 5 和第 7 条已同步修订。

## ADR-049 Actor 单实例、跨 Actor 投递顺序与排队 Run 边界

ActorManager 负责同一 Thread 至多一个活 Actor，懒加载/卸载/重建互斥；Thread Actor 的 SQLite 操作进入全局单写者队列，JSONL 仍由该 Thread Actor 独占追加。Agent 直接消息按目标先落盘、回 delivered、发送方再追加 sent_agent_message/工具结果的顺序完成；target_busy 等拒绝只写工具失败结果；目标 Actor 从自身 JSONL 的 source_tool_call_id 重建幂等回执，不建消息/回执表；跨 Actor 崩溃窗口归入发送方 unknown，不自动重发。停用 Agent 拒绝新请求，已排队 pending Run 在开始前标 failed；归档 Agent/Thread 要求无非终止 Run；取消 pending Run 保留已写用户消息、移出队列、后续 FIFO 继续。搜索和流式正文不把 staging 半成品纳入。

## ADR-050 Agent Loop 以 PI 核心语义用 Rust 重写，Actor 留在 Thread 外层

核对本机 OMP `@oh-my-pi/pi-agent-core`：agent-loop、agent、compaction、proxy、run-collector、telemetry 均为 TypeScript/Bun 源，Rust 只在 pi-natives；不直接引入 Bun/OMP 核心。采用 PI 的小核心画风（AgentMessage→LLM、事件流、AbortSignal、工具循环、convertToLlm、可取消部分文本），在 agent-runtime 内用 Rust 重写为普通异步状态机/事件流；不搬 TUI、内置 coding tools、扩展或 provider 全家桶。Actor/Mailbox 只做 Thread 外层入站串行调度和持久化，Agent Loop 本身不 actor 化，只依赖 ModelClient/ToolExecutor/ContextSource/EventSink/取消令牌；长调用在 Actor 外运行，生命周期事件回 Actor、token 流不进 mailbox。PI 内置工具全部移除，本机工具经 Tool Gateway 去 Worker；delegate/remember/审批/预算等 Brain 控制动作保留为 Brain 内部工具。保留 MIT 版权声明。

## ADR-051 Provider 层：协议族适配器 + 数据驱动预设 + 模块化认证

Provider 接入按 PI pi-ai 的分层实现，而不是每个供应商写一套：Provider 预设是静态数据（provider id、API family、base URL、auth、模型目录/价格/能力），API 协议族是 Rust 适配器（openai-completions、anthropic-messages、openai-responses 含 Azure/Codex、google-generative-ai、google-vertex、bedrock-converse-stream、mistral-conversations，混合 provider 按模型路由），Auth 独立解析/刷新。规范消息包括 text/thinking/toolCall/toolResult/artifactRef/usage/stopReason/provider_meta；同 provider 回放不透明 thinking/Responses 状态，跨 provider 切换丢弃不兼容状态。API key 继续只存环境变量名引用；OAuth/云凭据放 config 目录受保护文件，只存 auth 引用，支持 PKCE/loopback/device-code/手动回退、单飞刷新和撤销错误；密钥/token 不进 DB/JSONL/日志/原始快照。先交付 OpenAI-compatible、Anthropic Messages、Google 等高频协议和 API key，再补 Responses/Vertex/Bedrock/Mistral 与 OAuth；图片生成/分类器/llama.cpp 等非工具聊天能力暂不纳入。错误语义保持：请求发出后丢失→unknown 不重试，明确 provider 错误→failed，取消→cancelled 且保留部分文本。

## ADR-052 PI Provider 与 Agent Loop 拆为两个独立 Rust crate

为让 Provider 层与 Agent Loop 能并行实现、各自以假端口测试并避免循环依赖，首批实现拆为 `personal-agent-pi-ai`（`crates/pi-ai`）与 `personal-agent-agent-loop`（`crates/agent-loop`）：前者拥有规范模型消息、流事件、Provider 目录/认证抽象与协议适配器；后者只依赖前者的规范类型，通过模型流、工具执行、上下文和事件端口运行，不依赖 HTTP、SQLite、Worker 或 Actor。旧 `model-gateway` 与 `agent-runtime` 暂时保持可用，后续通过适配层接入或替换，不做破坏性迁移。此决定只调整 ADR-050 中 loop 代码的落点，不改变 PI 风格内核、可取消部分文本和 Actor 留在 Thread 外层的语义；首批工作边界见 `specs/personal-agent/rust-port-contract.md`。

## ADR-053 恢复以已提交完整消息为界，外部副作用另记尝试

回读 PI 1.5.0：`Agent`/`agentLoop` 只维护内存消息与工具状态；产品外壳仅在完整消息结束时写会话 JSONL，流中 token 不持久化。重启时重建上下文并空闲，`continue` 只从末尾 user/toolResult 边界发起新模型调用；孤立 tool call 仅由 pi-ai 在请求转换层临时补 `isError` 结果，OMP 则从模型投影中剥离，均不把它当持久工具结果。因此 V2 不把 loop 改成可挂起工作流引擎，不要求检查点或 Deferred 工具端口；每个 Run 固定分支与输入前缀，恢复时不复活旧 loop。审批等待且未派发时，审批通过后由驱动执行一次并提交真实 toolResult，再新建 continuation；有已提交 toolResult 且无在途模型尝试时可安全继续；模型请求或 Worker `JobStart` 已发出而无终态则 `unknown`，不重发。`staging` 只是实时缓冲，硬崩溃丢弃；活跃进程内取消/超时仍保留部分文本并正常提交。虽然 PI 的提示性补洞保持协议可回放，它不能证明外部副作用是否发生，故 V2 在模型派发、审批消费、Worker 派发和跨 Agent 投递边界记录轻量尝试与唯一终态；不能用供应商原始 `tool_call_id` 当全局幂等键。Run 驱动持有租约，持久等待有唤醒条件或截止时间，使任务 panic/被杀不会永远留在 running。

## ADR-054 Worker 是 Agent 显式选择的执行机器

Worker 代表不同的可执行机器和持久工作区，不是可互换的调度资源。Brain 向 Agent 暴露 Worker 清单（ID、在线状态、平台、允许目录与用途），Agent 通过工具参数（或自身配置的明确默认目标）选择 `worker_id`；Brain 仅做鉴权、按目标排队、派发与接收结果，不按空闲情况分配 Worker，不做负载均衡、透明改派或自动故障转移。目标忙时调用进入该 Worker 的持久 FIFO 队列并受自身 deadline 限制，可显式取消；离线或策略不允许时返回明确失败，由 Agent 决定稍后新调用重试或显式改用另一台机器。需要审批的调用绑定目标 Worker、工作目录、参数、payload hash 与策略版本；审批不会因目标不可用而漂移到另一机器。跨 Worker 的工作环境迁移由 Agent 自己的文件/产物操作显式完成，不属于调度器职责。
