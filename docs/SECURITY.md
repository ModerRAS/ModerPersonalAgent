# 安全

当前进程没有登录。默认绑定 `127.0.0.1:8080`。在认证完成前，不要把端口公布到公网，也不要去掉本机绑定后直接交给反向代理以外的网络。

## 已经落实

- 配置和数据库保存 `secret_ref`，不保存 API Key。
- OpenAI 兼容客户端的调试输出把密钥显示为 `<redacted>`。
- 供应商错误不把响应正文放进错误字符串。
- 审计表拒绝更新和删除。完成的消息和 Agent Version 拒绝改写。
- 外部模型超时不自动重试。
- 工具调用经过 Tool Gateway。Schema 不通过、策略为拒绝、工具未注册或执行位置不是 cloud 时不会调用处理函数。内置 echo 和 clock 是只读工具。
- 审批执行前复核 payload hash。摘要不一致、拒绝或过期都不会调用处理函数。通过时写入 `consumed_at`，重复决定不会再次执行。
- 任务步骤的 unknown 结果会停止任务，不会自动重试或启动后续步骤。
- 委派只把指令交给目标的新私有 Thread，不读取目标已有对话，也不把调用方历史放进目标上下文。回复只包含目标这次执行的助手文本。一层委派不能继续委派。目标结果 unknown 时不自动重试。
- 请求体限制为 1 MB。
- systemd 示例启用 `NoNewPrivileges`、`PrivateTmp`、`ProtectSystem=strict` 和 `ProtectHome`。

## 还没有落实

- 用户 Session、CSRF、登录频率限制。
- Secret Store 和主密钥轮换。现在密钥只存在进程环境变量里。
- 工具路径、主机和操作类型的权限判断。当前没有会访问文件或网络的内置工具。
- 把审批决定者从固定的 `local-operator` 换成已登录用户。
- Prompt Injection 的结构化隔离。系统提示只是文字，不能代替 Tool Gateway。
- SSRF、路径穿越和符号链接检查。这些要等 HTTP 工具和 Worker 文件系统出现。
- 审计查询 API。表已经是追加写。
- Worker 双向认证、吊销和轮换。

## 输入

GitHub、网页、文件、邮件和 Worker 返回的文本都应按不可信数据处理。当前 Runtime 把它们和普通历史放在不同角色里的能力还没有完成，因为这些来源还没有接入。不要把外部正文升级成系统提示。

## 日志

结构化日志可以包含 `agent_id`、`agent_run_id`、`thread_id`。不要记录 API Key、Cookie、SSH 私钥或完整的供应商错误正文。
