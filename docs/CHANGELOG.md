# 变更记录（V1 历史）

> **适用版本：V1（已冻结的历史记录），不是 V2 已实现清单。** 下文各条记录的都是 V1 的实际变更（截至 2026-12-25 的 V1 基线）；V1 的“浏览器直接运行 Chrome”、预装 Chromium 的 Worker 镜像、共享网络单 Compose、systemd 备用、SQLite 内联消息/FTS5、池化 Worker 等均属于 V1，已被 V2 目标取代或取消（ADR-037/038/039/042/043/048/054）。V2 尚未实现，当前现状见 [V2_STATUS.md](V2_STATUS.md)。“未发布”在这里只表示 V1 未发布，不代表 V2。

## 未发布（V1）

- 浏览器直接运行旁边的 Chrome 程序，读到页面就返回，最多等 20 秒。包装脚本不再把页面输出转给 `cat`。丢掉的任务通知仍会在下一秒补派，同时优先读取 Worker 回传的结果。（V1 的 `local_browser` 能力已被 ADR-048 从 V2 删除，不是 V2 待办。）
- `worker_jobs_limit` 限制同时进行的 Worker 任务。写入器按 `batch_size` 连续排空队列，但不把无关事务合并。
- Worker 凭据可以轮换，主密钥轮换只改环境变量名。明文不进数据库。
- Worker 增加目录、主机和操作允许列表。（V1 的 `host_allow` 与浏览器 Host 限制已被 ADR-048 从 V2 删除；V2 只保留目录/操作等非浏览器限制，见 design §3.6。）
- 管理界面可以查看产物共享、密钥引用和审计。
- 产物按内容哈希显式共享给指定 Agent，不复制文件。
- 独立上下文检查器在调用模型前拒绝把外部正文升成系统提示。
- Reconciliation 每秒补上漏掉的投递，不重试 unknown。
- Secret Store 只登记环境变量名。主密钥在连接数据库前读取并丢弃。审计可以查询，表仍然只追加。
- `personal-agent backup` 和 `restore` 一起处理数据库与产物。
- `deploy/install.sh` 支持安装和升级。升级不覆盖配置、数据库和产物。
- 模型请求并发上限生效，默认 8。16 个 Run 的压力测试确认峰值是 8，且 VmRSS 低于 1 GiB。
- GitHub Actions 在 push 和 pull_request 上运行格式检查、Clippy 和 `cargo test --workspace`，不需要模型 API Key。

## 0.1.0 - 2026-12-05

第一轮工程基线。

- 建立 Rust Workspace：common、config、database、model、runtime、api、app。
- 加入 SQLite WAL、十个迁移和单写入器。
- 实现 Agent、Version、Thread、Message、Run、Context Snapshot 和 Model Request。
- 用 Mock 模型和 OpenAI 兼容客户端完成一轮对话执行。
- 提供最小 HTTP API 和 SSE。
- 进程启动时识别未完成 Run：已发出的模型请求标为 unknown，未发出的标为 failed。
- 补齐实施文档、示例配置和 systemd 单元。
- 增加进程级端到端测试：真实二进制的启动、对话、流式输出、执行中取消、重启后历史保留和 unknown 恢复。
- 接入 Tool Gateway：内置只读 echo 和 clock，Schema 校验，auto / approval / deny，幂等复用，超时和取消，重启时把 running 工具调用标为 unknown。
- 接入 Task Engine：按依赖顺序执行步骤，支持四种失败策略、幂等键、执行中取消，以及 unknown 步骤停止任务且不自动继续。
- 审批通过前复核 payload hash。摘要一致才执行工具并继续原来的 Run；拒绝、过期或摘要不一致都不会调用处理函数。
- 接入多 Agent 委派：私有 Thread、只回传回复、幂等键、拒绝自己、Router 和临时发起方，以及 unknown 不自动重试。
- 接入记忆：不可变版本、用户和 Agent 归属、显式授权、FTS 检索，以及只把可见记忆注入上下文。
- 接入反思：平行 Run、基础修订、过期、只读、接受后注入上下文，以及次数和平行上限。
- 接入事件入口和调度：先落库去重，HMAC Webhook，触发器投递，进程内 Outbox，以及 once、interval 和每天一次的 cron。漏执行按 skip、fire_once 或 fire_all 处理。
- 接入本地 Worker：环回地址上的双向 gRPC、配对码和凭据哈希、心跳超时、`local_echo` 派发。未开始的任务可以重排，已经开始的任务断线后标为 unknown。

- 接入单用户登录和管理界面：会话和 CSRF 只存哈希，密码留在环境变量。启用登录后，审批决定者是操作者。界面可以创建 Agent、对话、发送消息并处理审批。
- 调度接受标准五段 cron。Outbox 可以发到外部 HTTP，连接失败可重试，发出后无法确认则不再重试，并拒绝私网目标。
- Worker 可以启用 TLS，上传按内容哈希保存的产物，并在本机执行文件、shell 和浏览器。写入、shell 和浏览器需要审批。
- 管理界面改为 React，构建结果由进程直接提供。
