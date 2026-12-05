# 后续开发约束

下一轮开发先读 `docs/IMPLEMENTATION_STATUS.md`，再选一个依赖已经满足的 `READY` 任务。一次只完成一个可以测试的任务。

## 必须保留

- Router、专业 Agent、临时 Agent。
- Agent Definition 与 Agent Run 分离。
- Task 与 Run 分离。
- Agent 之间用消息协作，不默认共享上下文或私有记忆。
- Reflection 是平行 Run，不暂停主 Run，也不能直接改主任务。
- 原始历史优先于摘要。每次重要模型调用有 Context Snapshot。
- 事件先落库再向发送方返回成功。
- Webhook 负责低延迟，Reconciliation 负责兜底。
- 工具调用只经过 Tool Gateway。
- 外部副作用考虑幂等。`unknown` 不是 `failed`，不能自动重试。
- Outbox 至少一次投递，不承诺跨网络 exactly-once。
- SQLite 单写入器。大文件进文件系统。
- Worker 主动连接云端。本地凭据留在本地。
- Secret 不进入提示词、普通日志和审计明文。

## 禁止

- 一次生成整个 V1 并宣称完成。
- 没有编译和测试就标记 `DONE`。只能部分完成时标记 `PARTIAL`。
- 为了目录整齐重写已经通过测试的代码。
- 引入 Redis、PostgreSQL、NATS、Kafka、RabbitMQ、Temporal、Kubernetes、独立向量库。
- 把 Agent 做成每个一个操作系统进程。
- 删除用途不明的现有文件，或丢弃未提交修改。

## 完成一个任务时

1. 将任务改成 `IN_PROGRESS`。
2. 实现并运行相关测试。外部模型使用 Mock。
3. 更新 schema、协议或权限时同步改对应文档。
4. 写明测试命令、通过数量和未覆盖项。
5. 列出接下来 3 到 5 个 `READY` 任务。

错误要能区分校验、权限、供应商、网络、超时、工具、Worker、存储、冲突、未知副作用和内部错误。可重试与不可重试分开。
