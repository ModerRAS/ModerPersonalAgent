# 测试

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
| config | 默认值、硬限制小于软限制、OpenAI 配置必须有 secret_ref |
| database | 十个迁移、WAL、外键、复合外键、幂等 NULL、不可变版本和消息、审计追加、Run 迁移、启动恢复、运行中的工具调用恢复为 unknown、任务依赖环、任务幂等键、Agent 消息幂等键和参与者范围、记忆版本不可变、记忆授权前后的检索范围、Schema 子集、中文 FTS、重新打开数据库 |
| model | Mock 由 Runtime 覆盖；SSE 解析；本地 HTTP 完成和流；工具调用；超时变成未知副作用；连接失败可重试；调试输出不包含密钥 |
| runtime | 回声持久化、快照、重新打开、响应丢失、已确认的供应商错误、未注册工具失败关闭、echo 工具回灌模型、参数校验、拒绝、审批等待、摘要一致后继续执行、拒绝和过期不执行、批准后任务继续、超时 unknown、幂等复用、工具次数上限、工具执行中取消、Token 预算、全局费用、执行时间、停用 Agent、单 Agent 并发、模型执行中取消、旧历史被省略、任务依赖顺序、失败策略、重试、人工恢复、执行中取消、unknown 步骤不继续、委派隔离历史、拒绝自己、Router 和临时发起方、嵌套委派、委派幂等键、unknown 委派不重试、私有记忆只注入拥有者、授权后可见、归档后移除、用户记忆只进入对应用户的对话、remember 工具、反思不改主 Run、拒绝后不注入、接受后才进入下一轮、反思不能再反思、反思中的工具不执行、基础修订变化后为 stale、反思次数和平行上限、纯文本回复不自动反思、用过工具后按风险策略自动反思、事件先落库且重复外部 ID 不再调用模型、无匹配触发器记为 ignored、需要审批的触发器不调用模型、错误 Webhook 签名不落库、正确签名会投递、只入库的事件在恢复时投递一次、调度的 skip、fire_once 和 fire_all、五段 cron、外部 HTTP 的环回投递和私网拒绝、Worker 配对码只存哈希、错误凭据不回显、local_echo 排队后由 Worker 完成、相同幂等参数不重复派发、已开始任务断线后为 unknown、未开始任务重新排队、心跳超时后 Worker 离线 |
| api | 健康检查、创建 Agent 和 Thread、JSON 与 SSE 消息、回放、停用后拒绝、空消息、不存在的资源、取消 pending Run、未登录返回 401、错误密码不回显、缺少 CSRF 返回 403、登录后可以创建 Agent、连续失败后返回 429 |
| app | 组装后的健康检查；重启时把已经发出的模型请求标为 unknown |
| app e2e | 启动真实进程：版本与错误配置、完整 HTTP 路径、流式输出、执行中取消、优雅退出后历史仍在、重启后把已发出的模型请求标为 unknown、云端只读 echo 工具和未注册工具、两步任务、幂等重放、依赖环、执行中取消任务、审批摘要不一致时不执行、摘要一致后 echo 继续完成、委派不读取目标原有对话且相同幂等键不重复执行、私有记忆不进入其他 Agent 的上下文、授权后进入、归档后移除、反思不改写主 Run 且事后消息不进入反思 Thread、接受后才出现 context_injection、用过工具的成功 Run 自动产生一条 final 反思、事件投递和外部 ID 重放、错误 Webhook 签名返回 403 且不落库、正确的通用签名和 GitHub 签名会创建事件、过期的 once 调度在 fire_once 时写出消息、Worker 配对后执行 local_echo 并回到对话、已开始的 Worker 任务在流断开后变为 unknown、React 管理界面、未登录不能创建 Agent、登录后审批决定者是操作者、会话在重启后仍然有效、五段 cron、外部 HTTP 投递和私网拒绝、TLS 上的 local_echo、真实 Worker 的文件读取、产物、shell 和浏览器 |

会重新打开数据库的测试使用 `synchronous = FULL`，并先做 checkpoint。

## 还没有覆盖

- 真实模型供应商。
- 未配置密码时的本机开放模式仍把决定者记为 `local-operator`。启用登录后的决定者已经覆盖。
- 16 个并发 Run 的压力和内存曲线。
- 备份恢复。
- 产物在 Agent 之间共享。内容寻址上传已经覆盖。

外部模型测试必须继续提供 Mock 或本地夹具。不要把 CI 建成必须持有 API Key 才能通过。
