# 测试（V1 现状）

> **适用版本：V1 现状（可运行，已冻结），不是 V2 验收计划。** 下文的命令、模块与测试统计描述 V1 与两个独立库的离线测试；浏览器、共享网络 Compose、池化 Worker、SQLite 内联/FTS 等测试点属于 V1，不是 V2 验收依据。V2 验收矩阵见 [design.md §6](../specs/personal-agent/design.md)，按 V2 设计实现的测试尚待补齐；当前状态与已落地库的测试证据见 [V2_STATUS.md](V2_STATUS.md)。

日常命令：

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

`cargo test --workspace` 包含库测试和 `crates/app/tests/e2e.rs` 的进程级端到端测试。测试不需要模型 API Key。Mock 延迟只在子进程设置 `PA_TEST_MODEL_DELAY_MS` 时生效，用来覆盖执行中取消。用户消息以 `/tool ` 开头时，Mock 会返回工具调用。`/tool delegate 名字 指令` 会委派给同名 Agent，`/tool remember 标题 内容` 会写入当前 Agent 的记忆，`/tool local_echo 文本`、`/tool local_fs 操作 路径`、`/tool local_shell 参数...` 和 `/tool local_browser 地址` 会交给本地 Worker。这只用于测试。

## 覆盖

| 包 | 覆盖 |
| --- | --- |
| common | 状态机、UTC 日界、哈希、HMAC 已知向量、依赖环 |
| config | 默认值、硬限制小于软限制、OpenAI 配置必须有 secret_ref、secret_ref 必须是环境变量名且错误不回显原文 |
| database | 十一个迁移、WAL、外键、复合外键、幂等 NULL、不可变版本和消息、审计追加、Run 迁移、启动恢复、运行中的工具调用恢复为 unknown、任务依赖环、任务幂等键、Agent 消息幂等键和参与者范围、记忆版本不可变、记忆授权前后的检索范围、Schema 子集、中文 FTS、重新打开数据库、产物显式共享且不复制字节、secret_refs 不把密钥写入 SQLite 文件、备份后恢复数据库和产物、写入批次不合并事务 |
| model | Mock 由 Runtime 覆盖；SSE 解析；本地 HTTP 完成和流；工具调用；超时变成未知副作用；连接失败可重试；调试输出不包含密钥 |
| runtime | 回声持久化、快照、重新打开、响应丢失、已确认的供应商错误、未注册工具失败关闭、echo 工具回灌模型、参数校验、拒绝、审批等待、摘要一致后继续执行、拒绝和过期不执行、批准后任务继续、超时 unknown、幂等复用、工具次数上限、工具执行中取消、Token 预算、全局费用、执行时间、停用 Agent、单 Agent 并发、模型执行中取消、旧历史被省略、任务依赖顺序、失败策略、重试、人工恢复、执行中取消、unknown 步骤不继续、委派隔离历史、拒绝自己、Router 和临时发起方、嵌套委派、委派幂等键、unknown 委派不重试、私有记忆只注入拥有者、授权后可见、归档后移除、用户记忆只进入对应用户的对话、remember 工具、反思不改主 Run、拒绝后不注入、接受后才进入下一轮、反思不能再反思、反思中的工具不执行、基础修订变化后为 stale、反思次数和平行上限、纯文本回复不自动反思、用过工具后按风险策略自动反思、事件先落库且重复外部 ID 不再调用模型、无匹配触发器记为 ignored、需要审批的触发器不调用模型、缺失/裸十六进制/错误前缀大小写/其他方案及错误 Webhook 签名返回 403 且不落库、正确 sha256= 签名会投递、只入库的事件在恢复时投递一次、调度的 skip、fire_once 和 fire_all、五段 cron、外部 HTTP 的环回投递和私网拒绝、发出后无法确认则不再重试、Worker 配对码只存哈希、错误凭据不回显、local_echo 排队后由 Worker 完成、相同幂等参数不重复派发、已开始任务断线后为 unknown、未开始任务重新排队、心跳超时后 Worker 离线、`worker_jobs_limit` 把多余任务留在队列、凭据轮换后旧哈希失效且数据库不含明文、上下文检查器拒绝把事件升成系统提示且不调用模型、Reconciliation 补投递一次并保持 unknown 不动 |
| runtime 压力 | 16 个 Run 共享一个 Agent，模型许可为 8。Mock 在持有许可时睡眠。断言同时在途的模型请求峰值是 8，且该进程 VmRSS 大于 0、小于 1 GiB |
| runtime 新增 | Worker 心跳循环周期发帧；凭据文件往返与 0600 权限；取消 Run 会取消 Worker Job、工具调用并暴露给 JobCancel 下发，迟到的进度/结果保持 cancelled；cron 单值步进与单条调度失败隔离 |
| api | 健康检查、创建 Agent 和 Thread、JSON 与 SSE 消息、回放、停用后拒绝、空消息、不存在的资源、取消 pending Run、未登录返回 401、错误密码不回显、缺少 CSRF 返回 403、登录后可以创建 Agent、连续失败后返回 429、产物共享、拒绝密钥明文、审计查询、对账接口 |
| app | 组装后的健康检查；重启时把已经发出的模型请求标为 unknown；主密钥不进入数据库 |
| app e2e | 启动真实进程：版本与错误配置、完整 HTTP 路径、流式输出、执行中取消、优雅退出后历史仍在、重启后把已发出的模型请求标为 unknown、云端只读 echo 工具和未注册工具、两步任务、幂等重放、依赖环、执行中取消任务、审批摘要不一致时不执行、摘要一致后 echo 继续完成、委派不读取目标原有对话且相同幂等键不重复执行、私有记忆不进入其他 Agent 的上下文、授权后进入、归档后移除、反思不改写主 Run 且事后消息不进入反思 Thread、接受后才出现 context_injection、用过工具的成功 Run 自动产生一条 final 反思、事件投递和外部 ID 重放、缺失、裸十六进制、错误前缀大小写或其他方案的通用 Webhook 签名及裸十六进制 GitHub Webhook 签名返回 403、不落库，正确的 `sha256=` 通用签名和 GitHub 签名会创建事件、过期的 once 调度在 fire_once 时写出消息、Worker 配对后执行 local_echo 并回到对话、已开始的 Worker 任务在流断开后变为 unknown、取消等待中的 Worker Run 会收到 JobCancel、短离线阈值下真实 Worker 发送 Heartbeat 保持在线且凭据文件可在重启后复用、React 管理界面、未登录不能创建 Agent、登录后审批决定者是操作者、会话在重启后仍然有效、五段 cron、外部 HTTP 投递和私网拒绝、TLS 上的 local_echo、真实 Worker 的文件读取、产物、shell 和浏览器、安装脚本升级不覆盖数据、backup 与 restore 保留 Agent 和产物 |

会重新打开数据库的测试使用 `synchronous = FULL`，并先做 checkpoint。

## 故障注入清单

这些测试确认不确定的副作用不会被自动再做一次：

| 场景 | 测试 |
| --- | --- |
| 模型响应丢失 | `response_lost_becomes_unknown_and_is_not_retried` |
| 工具超时 | `tool_timeout_is_unknown_and_is_not_retried` |
| 外部 HTTP 已经发出但无法确认 | `http_outbox_signs_a_loopback_delivery_and_does_not_retry_unknown` |
| Worker 在任务开始后断开 | `local_worker_runs_a_tool_then_replays_and_marks_a_started_job_unknown`，以及 e2e `started_worker_job_becomes_unknown_when_the_stream_drops` |
| unknown 步骤停止任务 | `recovering_an_unknown_step_does_not_continue_the_task` |
| 漏掉的事件只补投递一次，unknown 保持不动 | `reconciliation_dispatches_a_stored_event_once_and_leaves_unknown_alone` |
| 外部正文被升成系统提示 | `context_checker_rejects_an_event_elevated_to_system_without_calling_the_model` |

## 还没有覆盖

- 真实模型供应商。P1-09 仍待有密钥的环境。
- 未配置密码时的本机开放模式仍把决定者记为 `local-operator`。启用登录后的决定者已经覆盖。

外部模型测试必须继续提供 Mock 或本地夹具。CI 运行 `cargo fmt --check`、Clippy 和 `cargo test --workspace`，并执行前端 `npm ci && npm run build` 与 `git diff --exit-code -- web/dist`，不要要求 API Key。

Windows 上 `cargo test --workspace` 已可全绿：安装脚本测试与真实 shell/浏览器 Worker 的 2 个 e2e 被标记为 `ignore`，3 个旧的 Unix Worker 单测不编译；Linux 上它们照常运行。Docker 镜像构建尚未在 CI 或本机执行（本机无 Docker），compose 的配置由 YAML/TOML 解析、entrypoint 参数组装和安装脚本临时 `PREFIX` 测试覆盖。
