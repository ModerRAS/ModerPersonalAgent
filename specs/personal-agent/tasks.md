# 实施任务（V2）

> **状态基线（2026-12-27）：** 以 2026-12-26 审计基线 `HEAD 0846cfb` 与 [V2_STATUS.md](../../docs/V2_STATUS.md) 为准。下表 V2 待办全部**未完成**；只有实现接入主程序并通过测试/验收证据才可勾选。**进行中未验收：** `crates/engine` 的初始 schema/JSONL/objects/effect 尝试正在并行落地，尚未接入主程序，不计为完成。

## 已落地但未接线（不属于 V2 主链路完成项）

- `personal-agent-pi-ai`（`crates/pi-ai`）：52 个测试，fmt/Clippy 通过；未被 `model-gateway`、`agent-runtime`、API 或 Worker 使用。
- `personal-agent-agent-loop`（`crates/agent-loop`）：45 个测试，fmt/Clippy 通过；纯内存内核，未被任何运行时使用，也没有持久化/审批恢复/RunDriver。

边界见 [rust-port-contract.md](rust-port-contract.md)；两者均不能算作 V2 调度、持久化、Provider 接线或 Worker 已完成。

## V2 待办（按 design §6 的实施顺序）

- [ ] **W1 重建数据与存储底座**（未完成；`crates/engine` 初始 schema/JSONL/objects/effect 尝试正在并行落地、未验收）：按 V2 重建初始 schema；Thread JSONL 条目树、staging、`log_intents` 与恢复；删除 `messages`/`message_parts`/FTS/同步触发器；对象存储与 GC；bounded 列与幂等索引；搜索改文件扫描；上下文快照/压缩。同步改 repository、API/SSE、产物、备份恢复和迁移/恢复测试。
  _依据：design §1～§2；ADR-038～041/045/053；需求 1, 2, 5, 7_
- [ ] **W2 Thread Actor 与 Mailbox**：每 Thread 至多一个活 Actor，懒加载/卸载/重建互斥；全局 SQLite 单写者 + 每 Thread JSONL 独占追加；入站信封串行处理；同 Thread 活跃 Run 时排队 pending、取消与停用/归档边界；Agent 直接消息按目标先落盘等顺序。
  _依据：design §1.1；ADR-046/049；需求 2, 4, 6, 7_
- [ ] **W3 持久 RunDriver 与恢复**：Run 租约与巡检回收；以已提交完整消息为恢复点，不复活旧 loop；模型派发、审批消费、Worker 派发、跨 Agent 投递记录 attempt 与唯一终态；已发出无终态 => `unknown` 不重发；审批等待与 continuation；预算预留/结算幂等；staging 崩溃丢弃、进程内取消/超时保留部分正文。
  _依据：design §1.2、§2.6；ADR-053；需求 3, 4, 8, 9, 10_
- [ ] **W4 接线 PI 内核与 Provider 层**：通过适配层把 `pi-ai`、`agent-loop` 接入 V2 运行时；补齐 `Provider` 终态“明确未发出/发出后不明”分类与模型尝试边界；`ToolOutcome::Unknown` 交外层持久映射；工具统一经 Tool Gateway，文件/shell 仅走 Worker，Brain 控制工具保留内部。
  _依据：design §8；ADR-050～053；rust-port-contract.md；需求 3, 8_
- [ ] **W5 Agent 间直接消息与委派新模型**：`send_agent_message` / `delegate` 直接向双方 Thread JSONL 追加发送/接收条目并触发或排队接收 Run；不建通用 `agent_messages` 表或 mailbox 文件；幂等以源工具调用为准；`delegate` 每次新建私有 Thread、只回传最终回复的语义保持。
  _依据：ADR-045/047/049；需求 7, 10_
- [ ] **W6 Worker V2 身份、配置与 TLS**：`worker.toml` + 受保护 `credentials.json`；`register`/`run`/`reset`；配对码默认 1 小时、单次消费、只存哈希；Brain 下发心跳/离线配置并收 `HeartbeatConfigAck`；客户端校验证书链、有效期、主机名/SAN（自定义 CA 不豁免主机名）；断线指数退避重连，先清理后注册。
  _依据：design §3.2～§3.4；ADR-042/044；需求 14, 17_
- [ ] **W7 Worker 显式选机、调度与审批**：向 Agent 暴露 Worker 清单；工具调用必须带 `worker_id` 或 Agent 明确默认目标；仅目标派发、单 Worker 单活跃 Job、忙时该 Worker 持久 FIFO、deadline/显式取消；不按空闲分配、不负载均衡、不透明故障转移、不自动改派；`worker_jobs_limit` 仅限全局在途容量；审批绑定 `worker_id`、规范化工作目录与参数、payload hash、策略版本，目标不可用不漂移。
  _依据：design §3.5、§3.7；ADR-054；需求 8, 14, 17_
- [ ] **W8 JobScope 隔离、取消确认与跨平台 Worker**：取消与派发同事务竞争；两阶段 `JobDispatch`→`JobAccepted`→Brain 提交 `JobStart`→启动；Linux 每 Job cgroup v2 子树（取消 `cgroup.kill`、确认 `populated=0`）；Windows 每 Job Job Object（禁 breakaway、`KILL_ON_JOB_CLOSE`、挂起创建后加入）；Job 不能读取 supervisor 凭据；只有退出确认后才回 `JobCancelled`、Brain 才标 cancelled；否则 `unknown`/`cancel_unconfirmed` 不重做；原生 Linux 与 Windows Worker。
  _依据：design §3.1、§3.5～§3.7；ADR-042/054；需求 14, 17_
- [ ] **W9 Artifact 分块上传与大输出外置**：上传开始→顺序分块→完成确认；Job 专属临时文件，校验大小与 SHA-256 后原子 rename；断线/终止清理临时文件；大输出、stdout 超限自动落对象/artifact 并在结果引用，不塞进 gRPC 单帧或 SQLite。
  _依据：ADR-044；design §2.3、§3；需求 17_
- [ ] **W10 重做部署与镜像**：分别构建发布 `ghcr.io/moderrras/personal-agent-brain`、`personal-agent-worker`（`linux/amd64`、`linux/arm64`）；Brain/Worker 分机独立 Compose；Brain 非 root、挂载配置与数据；Worker 不预装 Chromium、保留包管理器与持久 workspace/home；Docker 与 systemd（brain/worker 两 unit）并列一等；安装脚本同步。
  _依据：ADR-043/048；design §4；需求 14, 17_
- [ ] **W11 CI 与冒烟**：buildx/QEMU 实际构建并推送多架构镜像；静态 Compose 校验 + runner 上启动/健康/配对/心跳/退出清理冒烟；Windows CI 实际编译并测试原生 Worker；实际 pull GHCR 镜像验证。
  _依据：design §4.1、§6；ADR-043；需求 1, 14_
- [ ] **W12 API/安全收口**：所有失败响应（含框架级 JSON/Content-Type/body 超限/404/405/422/500）返回带稳定 code 的 JSON 错误体；Webhook HMAC 强制 `sha256=` 前缀；health/ready 保持公开、管理 API 保持会话+CSRF；外部 HTTP 私网限制等既有安全约束不退化。
  _依据：ADR-044；design §5；需求 6, 8, 15, 16_
- [ ] **W13 验收、文档与状态页**：补齐 design §6 验收矩阵（存储/恢复/额度/搜索/对象/约束/Worker/部署/API/前端）；同步文档与安装脚本；仅在实现与测试通过后更新 [V2_STATUS.md](../../docs/V2_STATUS.md) 与本页勾选。
  _依据：design §6；ADR-038～054；需求 1～18_

## 明确不做（已取消或被取代，不得加入 V2 待办）

- `local_browser` 工具、`browser_bin`、浏览器 profile/DOM 接口、`host_allow`、浏览器专用环回豁免、单独浏览器审批项（ADR-048）。
- 预装 Chromium 供浏览器工具的 Worker 镜像（ADR-043/048）；浏览器由 Agent 用 `local_fs_write`/`local_shell` 自行安装运行，由 JobScope 统一清理。
- 共享网络单 Compose 作为 V2 目标、systemd 仅作备用；保留 SQLite 内联消息/FTS5 或兼容迁移（ADR-037→043、ADR-038/039）。
- 池化 Worker、按空闲自动分配、跨 Worker 负载均衡、透明故障转移、自动改派、审批跨机器漂移（ADR-054）。
- 用服务/容器整体重启或整命名空间清理冒充每 Job 隔离（design §3.6、ADR-054）。

## 附录：V1 历史实施清单（已冻结，仅归档，不是 V2 待办）

> 以下条目全部是 V1 的历史完成记录，不能作为 V2 已完成的证据。其中 V1 的 `local_browser`/浏览器、环回 gRPC、池化 Worker 等已被 ADR-048/054 取消或取代，禁止照此制定 V2 任务。V2 清单以上方为准。

- [x] 1. 建立 Workspace、配置、SQLite 写入器和迁移
- 交付可编译的 Cloud Brain 骨架和持久化边界
- _需求: 1

- [x] 2. 实现 Agent、Thread、Message、Run 和模型请求记录
- 保证版本不可覆盖，消息归属一致，Run 状态机可测试
- _需求: 2, 3

- [x] 3. 实现 Mock 模型、OpenAI 兼容客户端和一轮 Runtime
- 覆盖预算、取消、响应丢失、工具调用失败关闭和上下文省略
- _需求: 3, 4, 5

- [x] 4. 实现最小 HTTP API、SSE 和启动恢复
- 客户端可以创建 Agent、发送消息、取消 Run，并在重启后识别不确定的模型调用
- _需求: 4, 6

- [x] 4.1 用真实进程做端到端测试
- 覆盖启动、对话、流式输出、执行中取消、错误码、重启后的历史和 unknown
- _需求: 2, 3, 4, 6

- [x] 5. 写架构、数据模型、接口、安全和进度文档（V1 口径）
- 后续 V2 开发只看 V2_STATUS/tasks 与 design §V2
- _需求: 7

- [x] 6. 接入 Tool Gateway
- 云端只读工具、Schema 校验、AUTO/APPROVAL/DENY、幂等复用、超时和取消、重启后的 unknown
- _需求: 3, 8

- [x] 6.1 接入 Task Engine
- 把 Task、Step 和依赖接到可执行状态机。unknown 停止任务，四种失败策略和执行中取消有测试
- _需求: 3, 9

- [x] 6.2 批准后继续执行
- 复核 payload hash，通过后执行工具并继续 Run；拒绝、过期和摘要不一致不执行
- _需求: 8

- [x] 7. 接入多 Agent 委派
- Router 和专业 Agent 可把一条指令交给专业或临时 Agent。私有 Thread、只回传回复、幂等键、拒绝嵌套和 unknown 不重试都有测试
- _需求: 7, 10

- [x] 7.1 接入记忆授权
- 版本只追加。私有记忆默认不可见，read 不能修改，归档后退出上下文
- _需求: 5, 7, 11

- [x] 7.2 接入 Reflection
- 平行 Run 不改主 Run。工具不执行。过期不能接受。接受后才注入
- _需求: 5, 7, 12

- [x] 7.3 接入事件和调度
- 先落库再投递。外部 ID 和载荷哈希去重。签名不对不落库。审批触发器不调用模型。调度漏执行按策略补或跳过
- _需求: 5, 7, 13

- [x] 8. 接入 Local Worker（V1：环回 gRPC、池化派发、配对哈希、断线 unknown；非 V2 目标）
- _需求: 14

- [x] 9. 接入认证和管理界面
- 密码只在环境变量里。会话可在重启后继续。界面可以完成对话和审批
- _需求: 6, 7, 15

- [x] 9.1 扩展 cron、外部 HTTP、Worker TLS 和 V1 本机能力（文件、shell；浏览器为 V1 历史，已被 ADR-048 从 V2 取消）
- 五段 cron、带 SSRF 限制的 HTTP Outbox、TLS、产物上传、文件、shell、浏览器，以及 React 管理界面
- _需求: 13, 14, 16, 17, 18

- [x] 10.1 补上 V1 运行时限额、轮换和管理页（池化并发与 `host_allow` 等不作为 V2 目标）
- Worker 任务并发、写入批次、凭据和主密钥轮换、Worker 目录主机操作限制，以及产物、密钥和审计页面都有测试
- _需求: 1, 6, 14, 15

- [x] 10. 做备份恢复、故障注入、并发压力测试和安装脚本
- 数据库和产物一起备份、恢复。故障注入确认 unknown 不自动重试。16 个 Agent Run、最多 8 个模型请求，且 VmRSS 低于 1 GiB。升级只替换二进制
- _需求: 1, 4
