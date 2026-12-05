# 实施计划

- [x] 1. 建立 Workspace、配置、SQLite 写入器和八个迁移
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

- [x] 5. 写架构、数据模型、接口、安全和进度文档
- 后续开发从 `docs/IMPLEMENTATION_STATUS.md` 继续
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

- [ ] 7.2 接入 Reflection 和事件
- Reflection 不修改主 Run
- _需求: 5, 7

- [ ] 8. 接入 Local Worker、认证、审批和 Web Console
- Worker 主动出站。认证完成前不暴露管理端口
- _需求: 6, 7

- [ ] 9. 做备份恢复、故障注入和并发压力测试
- 16 个 Agent Run 和 1 GB 内存目标必须用测试确认
- _需求: 1, 4
