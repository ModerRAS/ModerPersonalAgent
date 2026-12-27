# 架构（V1 现状快照）

> **适用版本：V1 现状快照（可运行，已冻结），不是 V2 目标架构。** 本文的 SQLite 内联消息与 FTS5、同步 Runtime、`model-gateway`、池化 Worker、内置浏览器工具、共享网络/单 Compose 与 systemd 备用描述均为 V1 实现。V2 目标见 [design.md §V2](../specs/personal-agent/design.md) 与 [DECISIONS.md](DECISIONS.md) ADR-038～054；当前权威状态见 [V2_STATUS.md](V2_STATUS.md)。

Personal Agent 是自托管的 Cloud Brain 加 Local Worker（V1 已实现 gRPC Worker；V2 目标为独立机器部署）。Cloud Brain 不运行本地大模型，也不操作桌面或浏览器。模型使用外部 API。数据留在用户自己的服务器上，但发送给模型供应商的内容仍由该供应商处理。

## 进程

现在只有一个 Cloud Brain 进程 `personal-agent`。Agent 是逻辑实体，Agent Run 是 Tokio 任务，不是操作系统进程。

```text
HTTP / SSE
    |
    v
personal-agent-api
    |
    v
personal-agent-runtime ----> personal-agent-model ----> Mock 或 OpenAI 兼容 API
    |
    v
personal-agent-database ----> SQLite WAL
```

| Crate | 职责 |
| --- | --- |
| personal-agent-common | ID、时钟、错误码、Agent 和 Run 状态机 |
| personal-agent-config | TOML 配置 |
| personal-agent-database | 迁移、单写入器、Repository |
| personal-agent-model | Provider trait、Mock、OpenAI 兼容客户端 |
| personal-agent-runtime | 一轮执行：上下文、预算、模型、落库 |
| personal-agent-api | `/api/v1` HTTP 和 SSE |
| personal-agent | 组装、恢复、监听和退出 |

## 一次用户消息

1. 校验消息长度，确认 Thread 属于一个 `active` Agent。
2. 取得并发许可。超限直接拒绝，不写消息。
3. 检查全局日预算和月预算。超限时不写消息。
4. 写入用户消息，创建 `pending` Run，再转到 `running`。
5. 检查本次 Run 的时间和 Token 预算。不够则把 Run 标为 `failed`，不调用模型。
6. 用最近的历史和系统提示构建上下文，写入 Context Snapshot 和 `started` Model Request。
7. 流式调用模型。
8. 文本结果写入助手消息，Run 变为 `succeeded`。
9. 工具调用只经过 Tool Gateway。未注册、拒绝、参数不合法或非云端工具不会执行。
10. 响应丢失使 Run 变为 `unknown`。
11. 如果调用期间用户已经把 Run 取消，完成写入保留 `cancelled`，同时保存已经返回的助手文本。

数据库是事实来源。内存里的 Tokio 任务消失后，启动恢复按 ADR-010 和 ADR-023 处理。

## 一次任务

1. 确认被分配的 Agent 处于 `active`。
2. 为任务创建私有 Thread。相同的非空幂等键直接返回已有任务，不新建 Thread，也不再执行。
3. 没有依赖的步骤是 `ready`，其余是 `pending`。依赖成环时拒绝创建。
4. 一次只执行一个 `ready` 步骤。每个步骤是该 Thread 上的一次 Agent Run。
5. 步骤成功后，依赖它的步骤才可能变为 `ready`。
6. `unknown` 停止任务，不重试，不启动新步骤。`manual_recovery` 停在 waiting，只有显式 resume 才继续与失败无关的步骤。

## 已实现的后续模块（V1）

Tool Gateway 已执行云端只读工具，并提供 `delegate`。需要审批的调用会停下，直到决定携带相同的 payload hash。Task Engine 已按依赖执行步骤，步骤停在审批时会在批准后继续。委派会写入 Agent 消息，并为目标新建私有 Thread；调用方拿不到对方的原有对话。记忆按拥有者和授权注入上下文，默认不共享私有记忆。反思是平行 Run，不改主 Run，接受后才把发现注入后续上下文。事件先落库，再按触发器投递；调度到点后写入同一条入口。Worker 从本机主动连接 gRPC。没有 TLS 时只能绑定环回地址；配置证书和私钥后可以接受非环回连接。云端不执行 `execution_location=worker` 的工具。文件、shell 和浏览器（V1 的内置浏览器工具已被 ADR-048 从 V2 删除）在 Worker 进程里执行，读到的文件可以按内容哈希上传。配置密码后，管理 API 需要会话。进程在 `/` 提供 React 管理界面。产物可以显式共享，审计可以查询，Reconciliation 每秒补投递且不重试 unknown。Secret Store 只登记环境变量名。管理界面可以登记密钥引用、查询审计，并共享产物。`worker_jobs_limit` 限制同时进行的 Worker 任务。写入器按批次取走队列，但每条业务写入仍单独提交。以上均为 V1 实现，不代表 V2 目标已实现，也不要从目录名称推断未写进状态文档的行为已经可执行。

目标形态仍然是规格中的模块化单体：Router、常驻专业 Agent、临时 Agent、平行 Reflection、Webhook 加 Reconciliation、出站 Worker。拆分服务或增加基础设施之前，必须先有测试证明单进程方案不够。
