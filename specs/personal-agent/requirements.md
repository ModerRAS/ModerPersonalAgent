# 需求文档

> **适用版本说明（2026-12-27）：** 本文件以 V1 验收基线为基础，并已按 ADR 修订 V2 目标条款；凡注明 ADR 依据的新增或修改条款描述 V2 目标，尚未在当前可运行的 V1 中实现。V1 的实际行为以 V1 代码与测试为准；当前状态见 [docs/V2_STATUS.md](../../docs/V2_STATUS.md)，目标见 [design.md](design.md) 的 V2 章节与 [docs/DECISIONS.md](../../docs/DECISIONS.md) ADR-038～054。

## 介绍

Personal Agent 是用户自己部署的个人智能体系统。Cloud Brain 负责交互、Agent、模型调用、历史和以后的事件调度。Local Worker 以后负责访问云端碰不到的本机资源。第一轮（V1）只要求工程骨架和一条可验证的对话闭环。

后续阶段不得静默删除或改写本文件里的 V1 约束。对 V1 验收的真实修订只以 `design.md` 的 V2 目标设计（从第 76 行起）和 `docs/DECISIONS.md` ADR-038～054 的明文为准，并逐条记录在文末“V2 修订依据”。被 ADR 取消或取代的条款（例如 ADR-048 取消 `local_browser`）只对 V2 生效，不得据此改写 V1 已实现行为；V2 条款是否已落地以 `docs/V2_STATUS.md` 为准。

## 需求

### 需求 1 - 工程骨架

**用户故事：** 作为部署者，我希望在一台 VPS 上用一个进程启动系统，这样不需要维护额外的数据库或消息中间件。

#### 验收标准

1. When 配置文件缺少可选项时，Personal Agent shall 使用文档中的默认值启动。
2. When 配置违反并发、数据库或模型约束时，Personal Agent shall 拒绝启动并给出明确错误。
3. When 进程启动时，Personal Agent shall 打开 SQLite WAL 数据库并执行尚未应用的迁移。
4. While 多个模块需要写入，Personal Agent shall 通过一个写入器串行提交短事务。
5. Personal Agent shall 不依赖 Redis、PostgreSQL、NATS、Kafka、Temporal 或 Kubernetes。

### 需求 2 - Agent 与对话

**用户故事：** 作为用户，我希望创建多个 Agent，并直接和其中一个对话，同时保留原始历史。

#### 验收标准

1. When 用户创建一个 Agent 时，Personal Agent shall 保存不可变的第一版配置，并把当前版本指向它。
2. When 用户追加配置时，Personal Agent shall 创建新版本，而不是覆盖旧版本。
3. When Agent 被归档后，Personal Agent shall 拒绝再启用它。
4. While Agent 处于停用状态，when 用户发送新消息时，Personal Agent shall 拒绝开始新的 Run。
5. When 用户向启用中的 Agent 发送消息时，Personal Agent shall 持久化用户原文、Agent Run、模型请求和助手原文。
6. When 进程重新打开同一数据库时，Personal Agent shall 仍能读到此前的消息。

### 需求 3 - 模型调用

**用户故事：** 作为用户，我希望模型调用被记录，并且在结果不确定时系统不要假装失败后自动再做一次。

#### 验收标准

1. When Runtime 需要模型时，Personal Agent shall 只通过 Model Gateway 调用。
2. When 使用测试配置时，Personal Agent shall 用 Mock Provider 完成对话，不要求真实 API Key。
3. When 模型请求发出后响应丢失时，Personal Agent shall 把 Run 标为 unknown，并且 shall 不自动重试。
4. When 供应商返回了明确的错误响应时，Personal Agent shall 把 Run 标为 failed。
5. When 模型请求未注册、被拒绝或参数不合法的工具时，Personal Agent shall 记录模型请求成功，不调用工具处理函数，并把 Run 标为 failed。
6. Personal Agent shall 不把 API Key 写入提示词、调试输出或普通错误文本。

### 需求 4 - 预算、取消和恢复

**用户故事：** 作为用户，我希望一次执行受到预算和并发限制，并在进程崩溃后能分辨哪些外部调用不确定。

#### 验收标准

1. When 全局费用已经超过启用的预算时，Personal Agent shall 在写入新消息之前拒绝这次请求。
2. When 预计 Token 或执行时间超过本次 Run 的启用预算时，Personal Agent shall 把 Run 标为 failed，并且 shall 不调用模型。
3. While 一个 Agent 的执行数达到上限，when 又一个请求到达时，Personal Agent shall 拒绝它。
4. While 模型调用仍在进行，when 用户取消 Run 时，Personal Agent shall 保持 cancelled，并保存已经返回的助手文本。
5. When 进程重启时，Personal Agent shall 把已经发出但未完成的模型请求标为 unknown。
6. When 进程重启时，Personal Agent shall 把尚未发出模型请求的 running Run 标为 failed。

### 需求 5 - 上下文追溯

**用户故事：** 作为用户，我希望知道某次模型调用看见了哪些消息。

#### 验收标准

1. When Runtime 发起模型请求时，Personal Agent shall 写入 Context Snapshot，其中包含消息 ID、提示词哈希和内容哈希。
2. When 历史超过上下文预算时，Personal Agent shall 省略较旧的消息，并保留最新的用户消息。
3. When 最新消息本身无法放入预算时，Personal Agent shall 失败，而不是静默截断。
4. Personal Agent shall 不因为摘要而删除原始消息。

### 需求 6 - 管理接口

**用户故事：** 作为用户，我希望用 HTTP 管理 Agent、查看对话并停止执行。

#### 验收标准

1. When 客户端调用健康检查时，Personal Agent shall 返回进程存活状态。
2. When 客户端请求就绪检查时，Personal Agent shall 确认数据库可以读取。
3. When 客户端发送 `stream: true` 时，Personal Agent shall 用 SSE 返回增量文本和最终状态。
4. When 客户端取消一个仍可取消的 Run 时，Personal Agent shall 按状态机迁移。
5. When 请求失败时，Personal Agent shall 返回带机器可读错误码的 JSON。
6. While 认证尚未实现，Personal Agent shall 默认只监听本机地址。

### 需求 7 - 后续能力不得被提前砍掉

**用户故事：** 作为系统所有者，我希望第一轮的简化不会变成永久删减。

#### 验收标准

1. Personal Agent shall 保留三层 Agent、Task 与 Run 分离、记忆授权、Reflection Fork、事件、调度、Worker、审批和 Outbox 的数据边界。
2. While 这些模块还没有执行引擎，Personal Agent shall 在状态文档中把它们标为未完成。
3. Personal Agent shall 不让多个 Agent 默认读取彼此的全部对话或私有记忆。
4. Personal Agent shall 不让 Reflection 直接修改主 Run。

### 需求 8 - 工具执行

**用户故事：** 作为用户，我希望模型请求的工具先经过校验和权限，只读工具可以执行，不确定的副作用不会被自动重做。

#### 验收标准

1. When 模型请求已注册且策略为 auto 的云端工具时，Personal Agent shall 校验参数、执行工具、保存调用和结果，并把结果交给下一轮模型调用。
2. When 工具策略为 deny 时，Personal Agent shall 不执行处理函数。
3. When 工具策略为 approval 时，Personal Agent shall 写入待审批记录，把 Run 标为 waiting，并且 shall 不执行处理函数。
4. When 工具执行超时，或进程在工具仍为 running 时中断，Personal Agent shall 把该调用和 Run 标为 unknown，并且 shall 不自动重试。
5. When 幂等工具已经有相同参数的成功结果时，Personal Agent shall 复用该结果，并且 shall 不再次执行处理函数。
6. When 工具执行位置不是 cloud 时，Personal Agent shall 不在云端代为执行。
7. While 本次 Run 的工具调用次数达到上限，Personal Agent shall 在执行这批工具之前停止。
8. When 用户批准等待中的工具且提交的 payload hash 与当前参数一致时，Personal Agent shall 执行该工具并继续原来的 Run。对 Worker 工具，还须满足需求 14 第 13 条的目标绑定：`worker_id`、规范化工作目录与参数、payload hash 和策略版本一致，且绑定目标可用。
9. When payload hash 不一致、审批被拒绝、审批已过期，或对 Worker 工具绑定目标不可用/已变化时，Personal Agent shall 不执行处理函数，也不得自动改派到另一台 Worker。

### 需求 9 - 任务执行

**用户故事：** 作为用户，我希望把多步工作交给一个 Agent，并在某一步不确定时停下来，而不是自动继续。

#### 验收标准

1. When 用户提交一个无环任务时，Personal Agent shall 按依赖顺序执行步骤，并把每个步骤记录为一次 Agent Run。
2. When 任务的依赖形成环、标题为空或没有步骤时，Personal Agent shall 拒绝创建。
3. When 提交的幂等键已经存在时，Personal Agent shall 返回原来的任务，并且 shall 不重新执行。
4. When 失败策略为 fail_fast 且步骤失败时，Personal Agent shall 取消尚未开始的步骤并把任务标为 failed。
5. When 失败策略为 continue_on_error 时，Personal Agent shall 继续执行不依赖失败步骤的步骤，并跳过被挡住的步骤。
6. While 失败策略为 retry_then_fail 且重试次数未用尽，when 步骤失败时，Personal Agent shall 再次执行该步骤。
7. When 失败策略为 manual_recovery 且步骤失败时，Personal Agent shall 把任务停在 waiting，并在 resume 后继续无关步骤。
8. When 步骤结果为 unknown 时，Personal Agent shall 把任务标为 unknown，并且 shall 不自动重试或启动新步骤。
9. When 用户在步骤执行期间取消任务时，Personal Agent shall 保留任务和该步骤的 cancelled 状态。

### 需求 10 - 多 Agent 委派

**用户故事：** 作为用户，我希望一个 Agent 把一条指令交给另一个 Agent，同时双方的既有对话仍然各自保留。

#### 验收标准

1. When Router 或专业 Agent 委派给一个启用中的专业或临时 Agent 时，Personal Agent shall 在目标的新私有 Thread 上执行该指令，并且 shall 只把助手回复交还发起方。
2. Personal Agent shall 不把发起方或其他 Thread 的历史放进目标的模型上下文。
3. When 发起方是临时 Agent，或目标是自己、Router、未启用或不唯一时，Personal Agent shall 拒绝委派，并且 shall 不调用目标模型。
4. While 当前 Run 已经是委派，when 它再次委派时，Personal Agent shall 拒绝，并且 shall 不为下一层创建对话。
5. When 委派幂等键已经存在时，Personal Agent shall 返回原来的记录，并且 shall 不重新执行。
6. When 目标执行结果为 unknown 时，Personal Agent shall 把发起方标为 unknown，并且 shall 不自动重试。

### 需求 11 - 记忆授权

**用户故事：** 作为操作者，我希望 Agent 记住事实，同时默认看不到其他 Agent 的私有记忆。

#### 验收标准

1. When 为 user 或 agent 保存记忆，Personal Agent shall 写入不可变版本，并在内容未变化时保持当前版本不变。
2. While 一条记忆属于某个 Agent 且没有授权，when 另一个 Agent 执行，Personal Agent shall 不把该记忆放进后者的上下文。
3. When 向一个 Agent 授予 read，Personal Agent shall 允许该 Agent 在后续上下文中读取这条 active 记忆，但不得允许它追加版本。
4. When 向一个 Agent 授予 write，Personal Agent shall 允许该 Agent 追加新版本，且不得改写旧版本。
5. When 记忆状态变为 archived 或 tombstone，Personal Agent shall 不再把它注入上下文，也不得在 Agent 检索中返回它。
6. While Thread 带有 user id，when 该用户拥有一条 active 记忆，Personal Agent shall 只在这个用户的对话上下文中注入它。

### 需求 12 - 反思

**用户故事：** 作为操作者，我希望系统能复盘一次执行，同时不改写那次执行本身。

#### 验收标准

1. When 对一次已有上下文快照的 Run 发起反思，Personal Agent shall 创建一条独立的反思 Run，并记录当时的基础修订和快照。
2. Personal Agent shall 不改变主 Run 的状态和结果，也不得改写主 Thread 中已有的消息。
3. When 反思中的模型请求工具时，Personal Agent shall 不调用处理函数。
4. While 主 Run 的执行修订或更新的快照已经超过基础修订，Personal Agent shall 把反思标为 stale，并且 shall 拒绝接受它。
5. When 决定为 accept 且反思仍然成功，Personal Agent shall 只追加一条上下文注入，供后续执行读取。
6. When 决定为 reject，Personal Agent shall 不注入发现。
7. When 反思次数或平行条数达到上限，Personal Agent shall 拒绝新的反思。
8. Personal Agent shall 拒绝对一次反思再发起反思。

### 需求 13 - 事件与调度

**用户故事：** 作为操作者，我希望外部事件和到点任务先被记下来，再决定是否让 Agent 执行，重复到达时不重复执行。

#### 验收标准

1. When 收到一条事件，Personal Agent shall 先把事件写入数据库，再匹配触发器。
2. While 已有相同来源名和外部 ID 的事件，when 再次提交，Personal Agent shall 返回原事件，并且 shall 不再启动一次新的 Run。
3. While 事件没有外部 ID，when 在去重时间窗内出现相同来源名和载荷哈希，Personal Agent shall 返回已有事件。
4. When Webhook 签名缺失、环境变量缺失或签名不一致，Personal Agent shall 拒绝请求，并且 shall 不插入事件。密钥 shall 只以环境变量名保存。
5. When 触发器要求审批，Personal Agent shall 把投递记为 skipped，并且 shall 不调用模型。
6. When 没有触发器匹配，Personal Agent shall 把事件记为 ignored。
7. When 事件 Run 的结果是 unknown，Personal Agent shall 不自动重试该投递。
8. When 调度到达或错过执行时间，Personal Agent shall 按 skip、fire_once 或 fire_all 处理，并把要执行的槽写成调度事件。
9. Personal Agent shall 用 `{任务 ID}:{计划时间}` 作为调度事件的外部 ID，避免重复检查启动第二次 Run。

### 需求 14 - 本地 Worker

**用户故事：** 作为操作者，我希望本机 Worker 主动连上 Cloud Brain，由 Agent 显式选择具体 Worker 执行云端碰不到的工具，并且在结果不确定时不要自动再做一次。

#### 验收标准

1. When 创建一个配对码时，Personal Agent shall 按 ADR-042 默认 1 小时过期（可配置）、单次消费、只保存哈希，并且 shall 只在当次响应返回明文；响应丢失时旧码作废并需重新签发。
2. When 配对码过期、已使用或不存在时，Personal Agent shall 拒绝连接，并且 shall 不回显提交的码。
3. When Worker 使用已吊销的凭据连接时，Personal Agent shall 拒绝连接，并且 shall 不回显凭据。
4. While 工具的执行位置是 worker，when 模型请求调用它，Personal Agent shall 把任务排队并把 Run 标为 waiting，并且 shall 不在云端执行该工具。
5. When 相同幂等参数已经成功执行过，Personal Agent shall 复用该结果，并且 shall 不再派发一次任务。
6. When Worker 在任务开始前断开，Personal Agent shall 把任务放回队列。
7. When Worker 在任务开始后断开，Personal Agent shall 把任务和 Run 标为 unknown，并且 shall 不自动再执行。
8. While 尚未启用 TLS，when 配置把 Worker gRPC 绑定到非环回地址，Personal Agent shall 拒绝启动。
9. Personal Agent shall 向 Agent 暴露可用 Worker 清单（`worker_id`、在线状态、平台、允许目录与用途）；Worker 是 Agent 显式选择的命名执行机器，不是调度器分配的通用算力池。
10. When 模型请求的 Worker 工具没有携带 `worker_id`，且 Agent 配置中也没有明确的默认目标时，Personal Agent shall 拒绝该调用，不得猜测或分配目标。
11. Brain shall 只对 `worker_id`（或 Agent 配置中明确的默认目标）做鉴权、排队、派发与结果接收；不得按空闲情况分配 Worker，不得跨 Worker 负载均衡、透明故障转移或自动改派；`worker_jobs_limit` 只限制全局在途容量，不改变目标。
12. While 目标 Worker 在线但忙，Personal Agent shall 使新 Job 进入该 Worker 的持久 FIFO 队列，工具调用带着自身 deadline 等待或可被显式取消；当目标离线、禁用了该工具或策略不符时，shall 立即返回明确失败，由 Agent 决定稍后用新调用重试或显式改用另一台机器，Brain shall 不自动换机。
13. When 需要审批的调用（`local_fs_write`、`local_shell` 等）等待批准时，Personal Agent shall 将审批绑定到 `worker_id`、规范化工作目录与参数、payload hash 和策略版本；批准后 shall 只向该绑定目标派发，目标不可用或参数/策略变化时 shall 不派发，也不得把批准漂移到另一台 Worker；Worker 权限白名单与路径限制是第二道防线，shall 不能绕过云端审批，不存在单独的浏览器审批项。
14. When 取消一个已派发的 Worker Job 时，Personal Agent shall 仅在 Worker 终止该 Job 的完整进程树/隔离域（Linux cgroup v2 / Windows Job Object）并确认全部退出后才把 Worker 尝试标为 `cancelled`；Worker 不可达或无法确认退出时 shall 记 `unknown` / `cancel_unconfirmed`，shall 不自动重做，也不得提前伪报“已终止”。

### 需求 15 - 登录与管理界面

**用户故事：** 作为操作者，我希望用密码进入管理界面，并让审批记录下是谁做的决定。

#### 验收标准

1. While 没有配置密码环境变量，when 把 HTTP 绑定到非环回地址，Personal Agent shall 拒绝启动。
2. When 密码不正确时，Personal Agent shall 拒绝登录，并且 shall 不在响应或日志中回显密码。
3. While 已启用登录，when 请求没有有效会话，Personal Agent shall 拒绝管理 API。健康检查、登录和带 HMAC 的 Webhook 除外。
4. While 已启用登录，when 修改请求没有匹配的 CSRF 令牌，Personal Agent shall 拒绝该请求。
5. When 操作者批准一条审批，Personal Agent shall 把决定者记为已登录的操作者。
6. When 进程重新打开同一数据库，Personal Agent shall 仍然接受尚未过期且未吊销的会话。
7. When 操作者打开管理界面，Personal Agent shall 提供创建 Agent、发起对话、发送消息和决定审批的页面。

### 需求 16 - 标准 cron 与外部 HTTP

**用户故事：** 作为操作者，我希望用普通的五段 cron 安排任务，并把事件投递到自己的 HTTP 服务，同时不要让失败的请求打到内网。

#### 验收标准

1. When 调度表达式是五段 cron，Personal Agent shall 接受星号、列表、范围和步长，并按日和星期同时受限时的或关系计算下一次。
2. When cron 表达式无法解析，Personal Agent shall 拒绝创建调度。
3. When 创建外部 HTTP 投递，Personal Agent shall 拒绝指向私网、环回、链路本地、CGNAT 或组播地址的目标，除非测试配置明确允许环回。
4. When HTTP 连接在发出请求前失败，Personal Agent shall 可以重试，并且 shall 不超过三次。
5. When 请求已经发出但响应无法确认，Personal Agent shall 把投标记为 unknown，并且 shall 不再重试。
6. Personal Agent shall 不跟随重定向。签名密钥 shall 只以环境变量名保存，发送时再读取。

### 需求 17 - Worker 传输与本机能力

**用户故事：** 作为操作者，我希望 Worker 用 TLS 连接，并在本机读写文件、运行允许的命令，同时把读到的文件作为产物交回云端。

#### 验收标准

1. When 同时配置证书和私钥，Personal Agent shall 用 TLS 接受 Worker 连接。
2. While 没有同时配置证书和私钥，when Worker gRPC 绑定到非环回地址，Personal Agent shall 拒绝启动。
3. When Worker 上传产物，Personal Agent shall 按内容哈希保存文件，并把记录关联到对应任务。文件名 shall 不能包含路径分隔符。
4. While 工具是 local_fs，when Worker 执行读取或列出，Personal Agent shall 只允许工作目录内的相对路径，并且 shall 拒绝跳出该目录的路径。
5. When 模型请求 local_fs_write 或 local_shell（包括通过 shell 启动浏览器等程序），Personal Agent shall 先等待审批，批准后才把任务派给 Worker。
6. When Worker 执行 shell，Personal Agent shall 只运行允许列表中的命令名，并且 shall 不经过 shell 解释器。
7. Personal Agent shall 不抽象独立的 local_browser 工具；浏览器、Playwright 等由 Agent 通过 shell 和文件工具安装、运行，并统一受命令白名单、审批和 JobScope 进程树管理，网络限制由部署者的系统/容器网络策略负责。
8. 对 `local_fs_write`、`local_shell` 的审批 shall 按需求 14 第 13 条绑定 `worker_id`、规范化工作目录与参数、payload hash 和策略版本；目标不可用时 shall 不派发、不自动改派。第 7 条已按 ADR-048 取消 `local_browser`、`browser_bin`、`host_allow` 和浏览器专用环回豁免；V1 仍保留的内置浏览器工具只属于 V1 历史。

### 需求 18 - React 管理界面

**用户故事：** 作为操作者，我希望管理界面是可构建的 React 页面，而不是单独维护的一段 HTML。

#### 验收标准

1. When 操作者打开 `/` 或 `/console`，Personal Agent shall 返回构建后的 React 页面。
2. When 页面请求 `/assets/` 下的脚本或样式，Personal Agent shall 在未登录时也能返回这些静态文件。
3. While 已启用登录，when 操作者在页面中登录，Personal Agent shall 允许继续创建 Agent、发送消息和决定审批。

## V2 修订依据（2026-12-27 记录）

下表只记录已被 V2 设计/ADR 明确修订或需要解释口径的条款；“V2 条款”是目标，不代表 V1 已实现，落地状态见 [docs/V2_STATUS.md](../../docs/V2_STATUS.md)。

| 条款 | 依据 | 修订与说明 |
| --- | --- | --- |
| 介绍：原“后续阶段不得把 V1 约束删掉” | ADR-038～054（尤其 ADR-048）、design.md §V2 | 改为：V1 约束仍不得静默删改；对 V1 验收的修订必须有 design §V2/ADR 明文依据并在此记录，取消项只对 V2 生效。这样既保留 V1 基线，也不与需求 17 已按 ADR-048 删除 `local_browser` 相矛盾。 |
| 需求 14 第 1 条 | ADR-042、design §3.2 | 配对码默认 1 小时过期（可配置）、单次消费、只存哈希，响应丢失需重新签发。V1 当前实现为 10 分钟，V2 条款尚未实现。 |
| 需求 14 第 9～14 条（新增） | ADR-054；ADR-042/044/053；design §3.5～§3.7 | 写入显式 `worker_id`/Agent 明确默认目标、只向目标派发、禁止自动改派/负载均衡/透明故障转移、单 Worker 单 Job 与持久 FIFO、审批绑定（`worker_id`、规范化工作目录与参数、payload hash、策略版本）、取消须确认 JobScope 全部退出、`unknown`/`cancel_unconfirmed` 不重做。 |
| 需求 8 第 8～9 条 | ADR-054 | 为 Worker 工具的审批补充目标/目录/参数/策略版本绑定，与需求 14 第 13 条一致；目标不可用或已变化时不执行、不改派。 |
| 需求 17 第 5、7、8 条 | ADR-048、ADR-054 | 需求 17 原文已按 ADR-048 取消 `local_browser`，改为 Agent 通过 shell/文件工具安装运行浏览器并由 JobScope 清理；本次补充审批目标绑定引用，并说明 V1 的内置浏览器工具只是 V1 历史。 |
| 需求 4 第 4～6 条、需求 8 第 4 条（口径说明，未改原文） | ADR-053、design §1.2 | V2 恢复以已提交完整消息为界，外部副作用另记尝试与唯一终态；活跃进程内取消/超时保留部分正文，硬崩溃丢弃 staging；模型请求或 Worker `JobStart` 已派发而无终态即 `unknown`，不重发。原文不删除，按此口径执行。 |
| 需求 10（口径说明，未改原文）与需求 7 第 1 条 | ADR-045、ADR-047 第 3 条、ADR-048 | `delegate` 仍为每次任务新建私有 Thread、只回传最终回复，不因 ADR-045 的直接消息改动。ADR-045 新增的 `send_agent_message` 是双方各自 Thread 的一等对话条目，不共享私有上下文；需求 7 的“保留数据边界”不豁免已被 ADR-048 取消的浏览器抽象。 |
| 需求 17 第 1～4、6 条及其他未列条款 | design §V2、ADR-038～054 | 复核未发现与 V2 直接冲突，原文保留作为 V1/V2 共同验收基线；V2 目标尚未实现的部分以 design 与 ADR 为准。 |
