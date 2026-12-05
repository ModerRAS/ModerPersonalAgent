# 测试

日常命令：

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

2026-12-05 22:35 CST 的库测试是 46 项通过。同日补充的进程级端到端测试在 `crates/app/tests/e2e.rs`，由 `cargo test --workspace` 一起执行。测试不需要模型 API Key。Mock 延迟只在子进程设置 `PA_TEST_MODEL_DELAY_MS` 时生效，用来覆盖执行中取消。

## 覆盖

| 包 | 覆盖 |
| --- | --- |
| common | 状态机、UTC 日界、哈希、依赖环 |
| config | 默认值、硬限制小于软限制、OpenAI 配置必须有 secret_ref |
| database | 八个迁移、WAL、外键、复合外键、幂等 NULL、不可变版本和消息、审计追加、Run 迁移、启动恢复、中文 FTS、重新打开数据库 |
| model | Mock 由 Runtime 覆盖；SSE 解析；本地 HTTP 完成和流；工具调用；超时变成未知副作用；连接失败可重试；调试输出不包含密钥 |
| runtime | 回声持久化、快照、重新打开、响应丢失、已确认的供应商错误、工具调用失败关闭、Token 预算、全局费用、执行时间、停用 Agent、单 Agent 并发、执行中取消、旧历史被省略 |
| api | 健康检查、创建 Agent 和 Thread、JSON 与 SSE 消息、回放、停用后拒绝、空消息、不存在的资源、取消 pending Run |
| app | 组装后的健康检查；重启时把已经发出的模型请求标为 unknown |
| app e2e | 启动真实进程：版本与错误配置、完整 HTTP 路径、流式输出、执行中取消、优雅退出后历史仍在、重启后把已发出的模型请求标为 unknown |

会重新打开数据库的测试使用 `synchronous = FULL`，并先做 checkpoint。

## 还没有覆盖

- 真实模型供应商。
- 多轮工具循环。
- Webhook 签名和重复投递。
- Worker 断线。
- 16 个并发 Run 的压力和内存曲线。
- 备份恢复。
- 浏览器界面。本轮没有前端。

外部模型测试必须继续提供 Mock 或本地夹具。不要把 CI 建成必须持有 API Key 才能通过。
