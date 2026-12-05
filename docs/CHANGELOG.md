# 变更记录

## 0.1.0 - 2026-12-05

第一轮工程基线。

- 建立 Rust Workspace：common、config、database、model、runtime、api、app。
- 加入 SQLite WAL、八个迁移和单写入器。
- 实现 Agent、Version、Thread、Message、Run、Context Snapshot 和 Model Request。
- 用 Mock 模型和 OpenAI 兼容客户端完成一轮对话执行。
- 提供最小 HTTP API 和 SSE。
- 进程启动时识别未完成 Run：已发出的模型请求标为 unknown，未发出的标为 failed。
- 补齐实施文档、示例配置和 systemd 单元。
- 增加进程级端到端测试：真实二进制的启动、对话、流式输出、执行中取消、重启后历史保留和 unknown 恢复。

还没有 Tool Gateway、任务执行、Worker、事件、记忆写入、Reflection、认证和 Web 界面。
