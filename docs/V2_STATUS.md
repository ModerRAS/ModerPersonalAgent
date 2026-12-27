# V2 当前状态（权威状态页）

> **更新时间：** 2026-12-27（Asia/Shanghai）  
> **本轮实测：** workspace `cargo test --offline --workspace --no-fail-fast` **404 passed / 0 failed / 2 ignored**（49 个测试套件）；`cargo fmt --all -- --check` 与 `cargo clippy --offline --workspace --all-targets -- -D warnings` 通过。V1 热修、独立的 `personal-agent-engine` 与 `personal-agent-worker-v2` 库已落地并测试；但 **V2 尚未接入现有 `personal-agent` 主程序、旧 API 或 Web**，不能当作 V2 主链路完成。
> **并行进度说明：** 文档统一口径见提交 `af25d66`；V1 热修与 V2 engine 在同轮随后提交。下文的 V1 审计限制记录的是 `HEAD 0846cfb` 基线；已在 V1 热修中解决的项目见“本轮进展”。

本页是“**现在仓库里实际有什么、没有什么**”的权威入口。目标口径只来自 [design.md 的 V2 目标设计章节](../specs/personal-agent/design.md)（`# V2 目标设计` 起）、[DECISIONS.md](DECISIONS.md) 的 ADR-038～054 与 [rust-port-contract.md](../specs/personal-agent/rust-port-contract.md)。若其他文档仍以现行口吻描述 V1（共享网络单 Compose、systemd 仅作备用、内置浏览器工具、SQLite 内联消息与 FTS、已完整实现等），以本页判断现状，以 design §V2 与 ADR 判断目标；那些文字只作 V1 参考。

## 一句话结论

- **V2 尚未完成主链路替换：** 现有能运行的完整程序仍是 **V1**；V1 热修后更安全可靠，但仍已冻结，不继承为 V2 架构。
- **已落地但未接入主程序：** `personal-agent-pi-ai`（52 tests）、`personal-agent-agent-loop`（45 tests）、`personal-agent-engine`（60 tests，含 V2 干净 schema/JSONL/objects/effect 账本、RunDriver 与审批门控工具的持久挂起恢复、自动驱动的 Thread Actor，以及离线备份/校验/恢复与保守对象 GC），以及 `personal-agent-worker-v2`（89 tests，V2 协议、纯状态机与真实 Windows Job Object 进程监管器）。`personal-agent`、旧 API、Web 和 V1 Worker 仍未依赖这些 V2 库；主程序接线是下一阶段的主任务。
- **V1 当前不是 V2：** V1 使用 SQLite 内联消息 + FTS5、同步 runtime、池化 Worker、内置 `local_browser`、共享网络的单 Docker Compose（systemd 为可选备用）。这些不能宣传为 V2 能力或部署目标。

## V1 现状（可运行，已冻结）

V1 是当前可运行的实现：单进程模块化单体 Cloud Brain（`personal-agent`）加 gRPC Worker，工具循环、任务、审批、委派、记忆、反思、事件与调度、本地 Worker、认证和管理界面都已接入并有测试。**冻结的含义是：它保留当前可运行的现状与回归基线，但不再作为 V2 的演进基线；V2 不继承它的数据布局、Worker 调度模型、浏览器工具抽象和部署口径。**

验证证据（2026-12-26 审计，在 `HEAD 0846cfb` 上实测）：`cargo test --workspace` **249 passed / 2 ignored**；`cargo fmt --check` 与 Clippy 通过。该数字是 V1 与两个独立库的基线，不是 V2 验收结果。

| 维度 | V1 现状（可运行，已冻结） | V2 目标（未实现，见 design §V2 与 ADR） |
| --- | --- | --- |
| 数据 | SQLite 内联 `messages` / `message_parts`，FTS5 trigram，V1 迁移目录 | 每 Thread 追加式 JSONL 条目树，SQLite 只作控制面，删除 FTS 与旧消息表；内容寻址对象、bounded 字段（ADR-038～041） |
| 运行时与恢复 | 同步 `AgentRuntime` 直接写库；中断时按 Model Request 是否已发出区分 unknown / failed | Thread Actor + Mailbox；PI 风格 Rust loop；恢复以已提交完整消息为界，外部副作用用轻量尝试与唯一终态，`unknown` 不重发（ADR-046/049/050/053） |
| Provider 与 loop | `model-gateway` 的 OpenAI 兼容客户端 + 旧 runtime 工具循环 | `pi-ai`（协议族适配器/预设/认证）与 `agent-loop`（纯内存内核）**已作为独立库落地，未接线**；V2 驱动层还需承担持久化与 attempt 边界（ADR-050～053） |
| Worker 调度 | 池化任务，`worker_jobs_limit` 限制并发；V1 实现允许同时向单 Worker 派发多个 Job | Agent 显式选择 `worker_id`（或自身明确默认目标）；Brain 只向目标派发；每 Worker 同时一个 Job，忙时进入该 Worker 的持久 FIFO；不按空闲改派、不做负载均衡或自动故障转移（ADR-054） |
| Worker 协议与安全 | CLI `Attach`；`--heartbeat-interval-ms`；ConfigUpdate 未生成；配对码当前实现 10 分钟；TLS 客户端固定校验 `localhost`；JobCancel 立即回 `JobCancelled`，Brain 随即标 cancelled | `worker.toml` + `credentials.json` 的 `register` / `run` / `reset`；Brain 下发心跳/离线配置并等待确认；配对码默认 1 小时；TLS 校验链、有效期与主机名/SAN；两阶段 Job 握手；取消须终止整个 JobScope 并确认后才标 cancelled，否则 unknown / cancel_unconfirmed（ADR-042/044/054） |
| Worker 工具与进程 | 内置 `local_browser`、`browser_bin`、`host_allow`、浏览器环回豁免；进程树清理依赖平台尽力而为 | 只有 `local_fs`、`local_fs_write`、`local_shell`、`local_echo`；**没有 `local_browser`**；浏览器由 Agent 通过 shell/文件工具自行安装运行，网络限制交给 OS/容器策略；每 Job 独立 cgroup v2 或 Windows Job Object，取消/结束确认全部退出（ADR-048/054） |
| 审批 | 复核 payload hash；批准后派发，未绑定目标 Worker | 审批绑定 `worker_id`、规范化工作目录与参数、payload hash 与策略版本；目标不可用不漂移到另一台机器；Worker 白名单只是第二道防线（ADR-054） |
| 部署 | 一个 `Dockerfile` 产出 brain/worker，根 `docker-compose.yml` 的 worker 共享 brain 网络命名空间；Worker 镜像预装 Chromium；systemd 是“不使用 Docker 时”的备用方案 | Brain 与 Worker 部署在不同机器，各自镜像与 Compose；GHCR 发布 `linux/amd64` 与 `linux/arm64`；Worker 镜像不预装 Chromium；Docker 与 systemd（brain、worker 两个 unit）均为一等部署方式；原生 Linux 与 Windows Worker；CI 实际构建、冒烟、Windows 测试（ADR-043） |

### V1 已知限制（审计基线 `HEAD 0846cfb`；不要当作 V2 已完成或安全可依赖）

- V1 的目标选择是“共享网络单 Compose”，不是 V2 的分机部署；V1 没有 V2 要求的 GHCR 多架构发布、独立 Worker systemd unit、Windows CI 等。以下为审计基线发现；并行 V1 修复是否解决以合并后的测试与审计为准，未计入 V2 进度。
- V1 的 Worker 端到端链路存在审计已确认的缺口：`worker_jobs_limit` 允许向单 Worker 一次派发多个 Job，Worker 会丢帧；Worker TLS 固定校验 `localhost` 且没有符合 V2 要求的 CA/主机名校验；JobCancel 在进程树退出确认前就回执；配置中的 `heartbeat_interval_seconds` 未被读取；配对码当前是 10 分钟而不是 ADR-042 的 1 小时。
- `ConfigUpdate`、`JobProgress`、`CapabilityUpdate` 仍在协议目标里，当前 protobuf 未生成；见 [WORKER_PROTOCOL.md](WORKER_PROTOCOL.md)。
- 把 V1 的 `local_browser`、共享网络 Compose、内联 SQLite/FTS、池化 Worker 写进 V2 验收或任务，是口径错误。

## 已落地但未接线的独立库

| crate | 位置 | 已有测试与验收 | 接线状态 | 明确边界 |
| --- | --- | --- | --- | --- |
| `personal-agent-pi-ai` | `crates/pi-ai` | **52 个测试**；fmt 与 `clippy --all-targets -- -D warnings` 通过（离线验收） | 未被 `model-gateway`、`agent-runtime`、API 或 Worker 依赖/调用 | 14 个 OpenAI/Anthropic/Google 预设、三种流式协议、环境变量 API key 与脱敏；尚未实现 Responses 等适配器、真实 OAuth/凭据文件/刷新、自动重试，且 `Provider` 终态事件还不能区分“明确未发出”与“发出后结果不明” |
| `personal-agent-agent-loop` | `crates/agent-loop` | **45 个测试**；fmt 与 Clippy 通过（离线验收） | 由 `engine` 的 RunDriver 依赖/调用；未被 V1 runtime 或主程序依赖/调用 | 纯内存异步内核：注入 `ModelClient` / `ToolExecutor` / `ContextSource` / `EventSink` / `CancelToken`；没有持久化或 RunDriver 检查点，`ToolOutcome::Unknown` 直接结束本次内核运行，不能当作完整可靠状态机 |
| `personal-agent-engine` | `crates/engine` | **60 个测试**（lib 7、actor 2、actor_approval 2、actor_driver 3、approvals 4、lifecycle 9、maintenance 7、runtime 8、runtime_approvals 11、runtime_tools 7）；fmt 与 Clippy 通过（离线验收） | 未被主程序、API、Web 或 V1 Worker 依赖/调用 | V2 控制面与驱动内核：schema/JSONL/objects/effect 账本、审批门控工具与恢复、自动驱动的每 Thread Actor、离线备份/恢复/GC；边界见下节 |
| `personal-agent-worker-v2` | `crates/worker-v2` | **89 个测试**（unit 77、handshake_flow 2、Windows 真实进程集成 10；另有 6 个 Linux-gated 测试在 Windows 未运行）；fmt 与 Clippy 通过（离线验收） | 只生成 tonic stubs；未被 Brain、V1 Worker 或主程序依赖/调用 | 协议定义 + 纯内存路由/会话/心跳/分块上传状态机 + 真实 `OsProcessSupervisor`（Windows Job Object 已实测；Unix 仅进程组 fallback）；没有真实 gRPC 传输/服务端、Linux cgroup v2、持久化/恢复或 artifact 落盘；边界见下节 |

两条验收的完整说明见 [rust-port-contract.md](../specs/personal-agent/rust-port-contract.md)。它们的存在只说明“内核库先行落地”，**不说明 V2 的调度、持久化、Provider 接入或 Worker 已实现**。

## 2026-12-27 本轮已落地（不等于 V2 主链路完成）

- **文档止血：** 统一 README/状态/部署/协议等文档口径，修正旧 ADR 取代标记、需求总则与需求 14 显式选机；详见提交 `af25d66`。
- **V1 热修：** `worker_jobs_limit` 默认 1 且数据库领取按 `worker_id` 硬限制同时一个 in-flight；Worker TLS 由 `--brain` 实际主机名校验、非环回强制 https、可走系统信任库；JobCancel 先登记再等待 Worker 停止进程组/根进程并确认后才置 cancelled（新增迁移 0012），离线/取消清理失败收口 unknown；移除无效心跳配置。Windows 真进程树单测、Worker/runtime/e2e 针对性测试通过；Unix 进程组路径需 Linux CI 实跑（本机未验证）。该机制仍使用进程组/taskkill，不是 V2 每 Job cgroup v2/Job Object 隔离。
- **V2 engine 库（`crates/engine`）：** 新建干净 `0001_v2` schema（agents/threads/runs/log_intents/effect_attempts/agent_deliveries/budget_reservations）；Thread JSONL 追加/fsync、半行与最后坏行修复、中间损坏报错；SHA-256 对象存储；用户消息与 pending Run 的单意图提交及恢复滚动/回滚；每 Thread 锁与单 SQLite 连接；pending FIFO 与启动水位/prompt 身份；effect 幂等准备→派发→唯一终态、Run 终态受未解 effect 约束；等待代次/截止时间；预算预留/结算/未结敞口。
- **PI RunDriver 与审批门控工具（`crates/engine`）：** 新增 `ProviderModelClient` 与 `RunDriver`：租约领取、固定输入水位、`MessageEnd` 落 JSONL、模型 effect 先记后发、流缺失终态/协议损坏/已派发无结果 => `unknown` 不重发、可恢复已提交终态或标记 `unknown`、取消入口。`ToolBackend` 新增默认预授权的 `approval_requirement(run, call)`：任一调用需审批时先持久化整轮审批并让 Run 进入 `Waiting(Approval)`，不写合成 `toolResult`、不派发任何调用、不复活旧 loop；`RunDriver::resume_waiting(run_id)` 以等待代次 CAS/租约抢占，按已提交 JSONL 重建 pending 调用，批准/拒绝/到期或取消后经 effect ledger 在 loop 外至多执行一次已批准调用，追加真实 `toolResult`，再以末尾结果边界新建 continuation。绑定 `run_id/tool_call_id/tool_name/worker_id/working_dir/policy_version/payload_hash/expires_at` 全等校验；旧 `Prepared` 仅派发一次，旧 `Dispatched`/已终态缺结果保守 `Unknown` 不重放。runtime 8、runtime_tools 7、runtime_approvals 11、actor_approval 2 覆盖重启、到期、取消、stale、mixed 多调用与绝对 turn effect key。**边界：** 审批后端仍需调用方提供并保证同一已提交调用策略确定性；Worker 工具/委派未接；backend 若不观察取消且永不返回，driver 会等待；`resume_waiting` 已把 Run 从 Waiting claim 为 Running 后、派发/重挂起前硬崩溃仍会落入一般 abandoned Running 恢复，不会自动重新进入审批恢复（claim 前已批准窗口已覆盖）；stale 审批只拒绝并让模型/调用方按新策略重试。
- **审批控制表：** `approvals` 持久化 Run/tool_call 绑定的工具名、可选 Worker/工作目录、payload hash、策略版本与有效期；请求、幂等/冲突决策、过期清理、Run 终态/取消时批量取消 pending；4 个控制面测试通过；已接入上面的 preflight 与 resume（11 个运行时测试）。未实现审批 UI/通知投递。
- **Thread Actor 自动驱动：** `ActorManager` 为每 Thread 懒创建单 mpsc 串行执行器，提交、追加用户消息、读取、取消、审批请求/决策/过期均经该 Thread 校验归属；`ActorManager::with_driver` 在提交、决策/过期、取消后唤醒驱动，模型/工具在 actor 外的独立任务运行，仅完成信封回到 mailbox；`wait_for_idle` 观测调度空闲（Waiting 也算空闲，便于审批测试/运维）。批准/拒绝经 Actor 决策会自动 `resume_waiting` 并完成；模型调用阻塞时读取仍立即响应；并发入队按固定水位排除后续输入，JSONL 追加顺序保真。actor 2、actor_driver 3、actor_approval 2 通过。**边界：** idle Actor 卸载、Mailbox 优先级/启动主动扫描、Agent 间投递与委派尚未实现；外部仿造 `request_approval` 不自动挂起 Run，只有驱动内策略钩子管理完整绑定。
- **Worker V2 与真实 OS 进程监管：** `crates/worker-v2` 定义 V2 proto（Hello/注册、心跳 ACK、两阶段 Job 派发/Start token、结果/取消确认、分块上传/终态），纯内存 `BrainState` 实现显式目标、单 Worker 单 in-flight FIFO、fence epoch；`WorkerSession` 支持真实 `OsProcessSupervisor`：Windows 每 attempt 独立匿名 Job Object，`CREATE_SUSPENDED → AssignProcessToJobObject → ResumeThread` 消除快速子进程逃逸，`TerminateJobObject` 后等待 Job signaled 并核对 `ActiveProcesses=0` 才确认退出，Drop/Terminate 清理后代，仅确有证据才返回 `exit_confirmed`；真实自然退出/终止/进程树/取消与 drop 等 10 个 Windows 集成测试通过；Unix 仅进程组 fallback。心跳 ACK 前不收紧、丢 ACK 重发及分块上传状态机沿用测试。共 89 tests。**边界：** 仍是独立库，仅 tonic stubs，无真实 gRPC server/client/TLS/重连；Windows 隔离可用但尚未接 Worker 运行时，Linux cgroup v2 未实现/未在 Linux 实跑；无 SQLite/attempt 日志持久化与崩溃恢复、无 artifact 真实落盘/传输、deadline 计时或 JobResult 幂等重传；`ProcessSpec` 只有 `arguments_json`，`OsProcessSupervisor` 从中解码 `argv/program/cwd/env`，命令策略/白名单/审批强制由上层负责且尚未接；V1 Worker/协议未改。
- **离线备份、恢复与对象 GC：** `Engine` 新增 `maintenance`：`backup_engine` 在数据目录外以 `VACUUM INTO` 快照数据库、复制 threads/objects/artifacts，校验后写带每文件 SHA-256/字节数与 DB 静态哈希的 manifest，最终 rename 发布；拒绝非空/重叠目标与未完成恢复 staging。`verify_backup` 校验 manifest 路径穿越/重复/额外文件、逐文件哈希、SQLite integrity/foreign_key/schema、未完成 log intents、JSONL 严格尾换行/头与连续 seq、DB head 对照、object 布局/内容寻址/显式引用图；`restore_backup` 逐文件复制时重算哈希，在 staging 全部预检通过后才发布，失败原目标不动并清理 staging。`collect_garbage` 以 Thread `ArtifactRef.sha256` + 显式 `extra_roots` 为根，沿声明 `object_schema=personal-agent.object.v1` 对象的 `object_refs` 做可达性；未引用且超 grace 的对象可 dry-run 或删除并返回审计，引用缺失/对象损坏/非法边在删除前中止；7 个测试覆盖 roundtrip、篡改/额外文件/穿越、悬空引用、坏 JSONL、dry-run/宽限/可达图。**边界：** 调用方必须先停写或持有独占维护门禁；当前 engine 尚无跨进程维护锁/统一 gate，不能对活跃写入者调用；manifest 是完整性校验不是签名/来源认证；GC 只识别上述显式引用约定（包括嵌套 ToolResult 的 ArtifactRef），不会自动推断其他控制行/artifacts 根，不自动删除/截断 JSONL，也未收紧文件权限或实现 staging 自动清理。

## V2 未开始 / 未完成的模块

以下按 design §6 与 ADR-038～054 归纳。截至本轮，**V2 的代码都在独立内核/engine/worker-v2 库中，没有任何一项主链路模块接入现有程序**：


| 模块 | 目标（摘要） | 依据 |
| --- | --- | --- |
| 存储与恢复底座 | 重建 schema：Thread JSONL 追加、staging、`log_intents` 与恢复、删除 messages/message_parts/FTS 与触发器、对象存储与 GC、bounded 列、幂等索引、备份/恢复、搜索文件扫描、上下文快照与压缩 | design §1～§2；ADR-038～041/053 |
| Thread Actor、Mailbox 与 Run 驱动 | 每 Thread 单活 Actor、懒加载/卸载与单写者、Mailbox 串行调度、pending 排队；RunDriver 租约、attempt 日志、审批 continuation、预算预留与结算、委派/投递恰好一次边界 | design §1.1～§1.2；ADR-046/049/053 |
| PI 内核接线与 Provider 层 | 把 `pi-ai` + `agent-loop` 通过适配层接入 V2 运行时；补齐已发出/结果不明分类、工具结果映射、持久驱动与外层 `unknown` 处理；未实现 Provider 适配器/真实 OAuth 不在首批 | design §8；ADR-050～053；rust-port-contract |
| Agent 间消息与委派新模型 | `send_agent_message` / `delegate` 直接写双方 Thread 对话条目（不再有 mailbox JSONL 或通用 `agent_messages` 表）；幂等以源工具调用为准，目标忙时排队 | ADR-045/047/049 |
| Worker V2 协议与身份 | `worker.toml` + `credentials.json`；`register`/`run`/`reset`；Brain 下发心跳/离线配置并收 `HeartbeatConfigAck`；TLS 链/有效期/主机名校验与自定义 CA；断线退避、实例 fenced epoch；Artifact 三段式上传 | design §3；ADR-042/044/054 |
| Worker 显式选机与调度 | 暴露 Worker 清单；工具调用带 `worker_id` 或 Agent 明确默认目标；仅目标派发、持久 FIFO、单 Worker 单活跃 Job、deadline/显式取消、目标不可用时明确失败且不自动改派；审批绑定目标/目录/参数/hash/策略版本 | ADR-054；design §3.5、§3.7 |
| JobScope 隔离与跨平台 Worker | Linux 每 Job cgroup v2 子树并确认 `populated=0`；Windows 每 Job Job Object 与挂起创建；Job 不能读取 supervisor 凭据；取消/断线/崩溃清理全部子进程；原生 Linux 与 Windows Worker | design §3.6；ADR-042/054 |
| 部署与 CI | 两个独立镜像发布 GHCR（amd64/arm64）；Brain/Worker 分离 Compose；Worker 镜像不预装 Chromium；systemd 两个 unit 并列一等；buildx/QEMU 实际构建与启动/健康冒烟；Windows CI 实际编译测试 | ADR-043；design §4 |
| API/安全收口 | 所有失败（含框架级 JSON/Content-Type/body 超限/404/405/422/500）统一带稳定 code 的 JSON 错误体；Webhook HMAC 强制 `sha256=`；health/ready 公开；管理 API 保持登录+CSRF | ADR-044；design §5 |
| 验收与文档同步 | 按 design §6 验收矩阵补测试；仅在有实现与测试证据后更新状态页、文档、安装脚本；本页与 tasks 状态随验收更新 | design §6；ADR-038～054 |

> 说明：V1 的“已实现”清单见 [IMPLEMENTATION_STATUS.md](IMPLEMENTATION_STATUS.md)（V1 历史快照），那是 V1 的历史记录，不代表 V2 进度。

## 当前优先工作

按 [design.md §6「实施顺序」](../specs/personal-agent/design.md) 执行；下列顺序是目标依赖关系，不表示前面完全未开工。底座、PI RunDriver、审批恢复、Actor 自动驱动、离线备份/恢复/GC、Worker V2 状态机与 Windows 进程监管已有独立库实现与测试；**当前最优先是把这些内核接入主程序/API/Web 并补齐剩余控制面，再完成真实 Worker V2 gRPC 传输、Linux cgroup v2 隔离、部署/CI 与崩溃恢复验收。**

1. **先重建数据与存储底座**：schema、对象存储、JSONL 日志模块，删除 FTS 与旧消息表；同步更新 repository、运行时上下文、API/SSE、附件/产物、上下文快照、搜索、备份恢复与迁移/恢复测试（ADR-038～041/045/053）。这是后续所有模块的前置。
2. **再实现 V2 Brain/Worker 协议与 Worker**：注册/运行/重置、TLS、服务端心跳配置下发与确认、自动重连、单 Worker 单 Job、两阶段 Job 握手、取消确认、每 Job 隔离与进程清理；按 ADR-054 把显式 `worker_id`、目标 FIFO、禁自动改派和审批目标绑定作为验收条件，并进行 Linux/Windows 测试。
3. **重做部署与 CI**：两个独立镜像、分离 Compose、Docker 与 systemd 并列、GHCR 多架构发布与实际冒烟、Windows 构建测试；同步安装脚本与文档。
4. **最后收口 API/安全/文档与完整验收**：统一错误体、Webhook 严格签名、前端与文档偏差，跑完整验收矩阵。

贯穿上述各步的硬前置：`pi-ai` / `agent-loop` 虽然已落地，但必须先补齐持久驱动与“已发出无终态 => unknown 不重发”的接线（ADR-053），才允许接入主链路；不得把内存内核直接当可靠 Run 状态机。任何一步只有完成实现、测试通过并符合验收矩阵后才算完成。

## 明确不做（已取消或被取代，不得列成 V2 待办）

- 不设 `local_browser` 工具，不设 `browser_bin`、浏览器 profile/DOM 接口、`host_allow`、浏览器专用环回豁免或单独的浏览器审批项（ADR-048）。浏览器是 Agent 通过 shell/文件工具自行安装、由 shell/JobScope 启动和清理的普通程序。
- 不把“预装 Chromium 的 Worker 镜像/浏览器工具”当作 V2 目标（ADR-043/048）。
- 不把共享网络的单 Compose、`systemd` 仅作备用写进 V2 目标；V2 是分机部署，Docker 与 systemd 并列（ADR-043）。
- 不保留 SQLite 内联消息、`messages`/`message_parts`、FTS5 或兼容迁移作为 V2 方案（ADR-038/039）。
- 不做 Worker 通用算力池、按空闲自动分配、跨 Worker 负载均衡、透明故障转移、自动改派或把一次审批漂移到另一台机器（ADR-054）。
- 不用服务和容器的整体重启/整命名空间清理冒充每 Job 隔离；V2 用 JobScope + 退出确认（design §3.6、ADR-054）。

## 维护规则

- 只有合并后的实现 + 对应测试证据才能把某项从“未开始/未完成”改为完成；工作树里的未提交改动、规划或独立库测试都不算。
- 修改现状时更新本页，并保持 [README.md](../README.md)、[tasks.md](../specs/personal-agent/tasks.md) 与本页一致；目标变化先写 ADR，再同步 design.md。
- 引用测试数量时注明核对基线（`HEAD 0846cfb`）；后续测试数变化以新的实测记录为准。
