# PI 内核 Rust 重写：首批实现边界

本文件约束 `crates/pi-ai` 与 `crates/agent-loop` 的首批并行实现。目标设计见 [design.md §8](design.md#8-agent-loop-内核与-provider-层实施基线)，决策见 [DECISIONS.md](../../docs/DECISIONS.md) 的 ADR-050～054。总体现状（V1 冻结、这两个库已落地但未接线、V2 主链路未实现）见 [docs/V2_STATUS.md](../../docs/V2_STATUS.md)。

## 实施状态（2026-12-26）

首批两个独立库 crate 已落地并通过离线验收：`personal-agent-pi-ai` 52 个测试，`personal-agent-agent-loop` 45 个测试；两个 crate 的 `cargo fmt --check` 和带依赖的 `cargo clippy --all-targets -- -D warnings` 通过，完整 workspace 的既有测试保持通过（以上为 2026-12-26 的 `HEAD 0846cfb` 基线；当前状态见 [docs/V2_STATUS.md](../../docs/V2_STATUS.md)）。两 crate 尚未接入 `model-gateway`、`agent-runtime`、API 或 Worker；本轮不宣称 V2 调度/持久化已实现。接入前必须按 ADR-052/053 补齐外层持久驱动、已发出/结果不明分类与 `unknown` 边界，不能把纯内存内核直接当完整 Run 状态机。

- **pi-ai 已实现：** 14 个 OpenAI、Anthropic、Google 直连模型预设；OpenAI Chat Completions、Anthropic Messages、Google Generative AI 三个流式协议；环境变量 API key 解析与脱敏、JSON 目录覆盖、OpenAI/Anthropic 兼容端点注册、SSE 分帧、增量累计、取消与 usage/费用规范化。
- **pi-ai 未实现：** OpenAI Responses/Azure/Codex、Google Vertex、Bedrock、Mistral 适配器；真实 OAuth/浏览器/设备码登录、受保护凭据文件、刷新与撤销；自动重试、共享 Provider 限流；Google thinking/signature 重放和 Chat Completions reasoning 回放。`Provider` 的终态事件尚未结构化区分“明确未发出”与“发出后结果不明”，接入层不能仅凭收到 `Error` 事件判定请求未执行，必须先把请求分类补到驱动层/适配器。
- **agent-loop 已实现：** 注入式 `ModelClient`、`ToolExecutor`、`ContextSource`、`EventSink` 与 `CancelToken`；流式累计、顺序/显式只读并行工具、工具结果回填、步数上限、输出长度截断保护、取消保留部分文本、协议错误失败，以及可序列化事件。
- **agent-loop 未实现：** 它仍是无持久化的纯内核，没有审批/外部任务的挂起恢复协议或 RunDriver 检查点；`ToolOutcome::Unknown` 结束本次内核运行，模型断流/协议错误归一为失败事件。外层 V2 运行时必须记录“已发出”边界并把可能已产生副作用的失败映射为 `unknown`、不自动重放；不得把当前内核直接当成完整可靠的 Run 状态机。后续接入前还要按 ADR-052 与 V2 持久执行协议补齐这一层。

## 两个独立库 crate

| crate | 作用 | 明确不做 |
| --- | --- | --- |
| `personal-agent-pi-ai`（`crates/pi-ai`） | 规范模型消息、流事件、模型/能力目录、Provider/API 协议适配、认证解析与凭据接口 | 不依赖 Agent Loop、Thread、SQLite、Worker；首批不实现 OAuth 浏览器流程、非聊天（图片/分类）接口 |
| `personal-agent-agent-loop`（`crates/agent-loop`） | PI 风格异步循环内核：流式助手轮次、工具调用/结果回填、事件发射、取消、异常与上下文转换 | 不实现 Provider HTTP、Thread Actor、Mailbox、持久化、Worker 工具或内置工具本体 |

现有 `model-gateway` 与 `agent-runtime` 是 V1 实现，本轮保持可用；不得为了接新 crate 做破坏性改动。后续由适配/集成层替换旧循环，两个新 crate 之间只通过 `pi-ai` 的规范类型和 loops 自身注入的端口连接。

## 已固定的共享契约

- `crates/pi-ai/src/types.rs`：`Message`、`UserMessage`、`AssistantMessage`、`ToolResultMessage`、`ContentBlock`、`ToolCall`、`Usage`、`Cost`、`StopReason`、`ToolDefinition`。`provider_meta` 仅保留同 Provider 回放所需的不透明状态。
- `crates/pi-ai/src/events.rs`：`AssistantMessageEvent`、`DoneReason`、`ErrorReason`、`AssistantMessageEventStream`。每个模型调用最终必须且只能产生一个 `Done` 或 `Error`。
- 对已固定类型只允许向后兼容的增量：增加有默认值字段、辅助方法或新类型；不改已有字段名/含义/序列化标签。若实际需要破坏性改动，先记录原因并让 Lead 协调另一工作流，不能单方面改。
- 规范语义：输入 token 仅计非缓存输入，缓存读写单列，reasoning 是输出子集；费用用百万分之一货币单位整数。运行时不保存 API key 到消息、事件、错误文本或测试快照。

## pi-ai 首批能力

1. Provider 注册表与静态目录：数据驱动预设（至少覆盖 PI 中常见的 OpenAI、Anthropic、Google 直连模型，并允许自定义 OpenAI/Anthropic-compatible 端点），模型元数据包含 API 族、上下文窗口、最大输出、工具支持/推理能力与价格。配置可覆盖预设，但不要硬编码密钥。
2. 认证与请求构造：环境变量引用 API key 是默认路径，凭据解析与 Provider 适配解耦；预留 OAuth/凭据存储接口但不实现真实登录。请求头、query 参数、错误与 tracing 输出必须脱敏。
3. 流式协议适配：先把 SSE 分帧、增量装配、usage/stop_reason、工具调用参数增量、流中断/无终止与取消转成规范文本/thinking/toolCall 事件。使用可注入/本地 HTTP fixture 验证，不发真实网络请求。
4. 首批协议：`openai-completions`、`anthropic-messages`、`google-generative-ai`。优先把三类请求/响应（文本、工具调用、思考/推理与 usage）测扎实；Responses/Vertex/Bedrock/Mistral/OAuth 留作同接口扩展，不在本轮半成品硬塞。
5. 错误分类保持结果可判定：请求发出后断流/缺少终止状态不能伪装成正常 `Done`；取消尽量保留已累积的部分 `AssistantMessage` 并以 `ErrorReason::Aborted` 结束；明确 Provider 拒绝返回 `ErrorReason::Error` 且不自动重试。

## agent-loop 首批能力

1. 参考本机 PI `pi-agent-core@16.1.10` 的真实行为，但用 Rust async 状态机/流实现。不要引入 Bun/Node/OMP 整包，也不依赖旧 V1 runtime。
2. 注入端口至少覆盖模型流、工具 schema/执行、上下文消息源、事件接收；模型与工具端口必须可替换为假实现，测试无需 HTTP 或真实密钥。
3. 主循环语义：先发用户消息及事件，随后交替执行助手轮次与工具轮次；累积流式文本/思考/工具调用；支持 sequential 与显式只读工具并行；工具结果回填历史后继续，直到无工具调用、达到停止原因/步数上限、取消或错误。
4. 取消与失败：取消产生终态事件/错误且不重发已发出的模型请求；保留已累积部分文本；工具失败变为错误结果交回模型；工具执行中未知结果不能自动重复副作用。step 上限/溢出要明确失败而非无限循环。
5. 上下文转换仅在模型调用边界执行，保留每条消息的原始身份以正确建立临时上下文和回填；不修改外层历史所有权。事件至少区分 agent 开始/结束、turn 开始/结束、消息开始/增量/结束、工具开始/增量/结束；token 增量不经过 Thread Actor mailbox（此处只作为事件/流输出）。
6. 可移植的错误/取消、钩子或配置能力按实际参考源码取舍并写清；不实现 Worker 工具、审批 UI、预算、数据库或 Thread 取消语义。

## 工作边界与验收

- 两个 crate 的实现分别只写自己的目录（`crates/pi-ai/**` 或 `crates/agent-loop/**`）；不要改根 `Cargo.toml`、`Cargo.lock`、其他 crate、设计文档或 git 历史。需要新依赖先报告 Lead。
- 测试实际执行 `cargo test --offline -p <package>`；还须通过 `cargo fmt --check`（仅自己的 crate）与 `cargo clippy --offline -p <package> --all-targets -- -D warnings`，MSRV 1.85。
- 保留上游 MIT 版权归属说明；可参考行为和重写，不把上游整套源码逐字搬入。说明哪些语义来自 PI/OMP 观察，哪些是项目新增。
- 完成后报告：公开 API、已实现/未实现项、测试与 lint 的实际结果、任何与其他 crate 接口相关的限制。不要提交或推送。

## 与 V2 持久执行层的边界（2026-12-26 定稿）

- `personal-agent-agent-loop` 是纯内存异步内核，不保存程序计数器、不持久化等待、也不要求工具端口返回可挂起的 Future。它在进程内正常等待模型流、审批型工具和 Worker 工具；硬崩溃时在途 loop 和未完整输出的流丢失。
- 驱动层在完整消息结束的事件边界提交已完成的 user/assistant/toolResult 消息。已提交历史是恢复日志；只需在模型请求派发、审批消费、Worker 派发、跨 Agent 投递等外部副作用边界另记轻量尝试。
- 恢复不复活旧 loop。后续模型轮次用已提交历史新建 continuation；末尾必须有 user 或 toolResult。对 assistant 已提交但缺少结果且尚未派发的工具调用，由驱动在审批/执行一次并提交 toolResult 后再继续；已派发的调用按尝试终态决定，`unknown` 不重发。
- `staging` 只是实时缓冲，硬崩溃丢弃，不据它再追加一条 cancelled/failed 终态。活跃进程内的取消/超时仍由 loop 收口并提交带部分文本的完整消息。
- `Provider` 目前把认证/配置/HTTP/SSE/协议错误都包成首个 `Start` 后的终态 `Error` 事件；外层驱动必须结合发送前校验与模型尝试状态判断是否真的派发过，不能把所有 `Error` 直接映射为 `failed`。`agent-loop` 对 `ToolOutcome::Unknown` 停止本次 run，外层不得把它当普通工具错误自动 `continue`。
- Worker 是 Agent 显式选择的命名执行机器。`agent-loop` 只管工具端口；`worker_id` 的选择、按目标排队和审批绑定均在工具调用参数/网关与控制面实现，不在 loop 内自动选机或重试。
- 已知未完成：审批等待、预算/并发预留、Run 租约与驱动重组、工具 `unknown` 终态持久化适配器均属于后续 V2 运行时实现，不属于这两个库 crate 的首批交付。
