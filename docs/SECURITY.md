# 安全

默认绑定 `127.0.0.1:8080`。未配置 `auth.password_env` 时，HTTP 是本机开放模式，不能改绑到非环回地址。配置后，管理 API 需要登录会话和 CSRF。Webhook 仍用 HMAC，不走会话。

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
- 记忆默认私有。Agent 上下文和 Agent 检索只包含自己的记忆、当前对话用户的记忆和显式授权。读取授权不能修改。版本不能改写。
- 反思不能执行工具，也不能改写主 Run。发现只有在接受后才进入后续上下文，并标为不可信来源。基础修订变化后不能接受。
- Webhook 只保存环境变量名。签名使用正文的 HMAC-SHA256，缺失环境变量或签名不一致返回 403，并且不写入事件。错误信息只提到变量名，不包含密钥。
- 事件正文进入用户角色的消息，不升级成系统提示。需要审批的触发器不启动 Run。未知的事件 Run 不自动重试。
- 请求体限制为 1 MB。
- systemd 示例启用 `NoNewPrivileges`、`PrivateTmp`、`ProtectSystem=strict` 和 `ProtectHome`。

## 还没有落实

- Secret Store 和主密钥轮换。现在密钥只存在进程环境变量里。
- 工具路径、主机和操作类型的权限判断。当前没有会访问文件或网络的内置工具。
- Prompt Injection 的结构化隔离。系统提示只是文字，不能代替 Tool Gateway。
- SSRF、路径穿越和符号链接检查。这些要等 HTTP 工具和 Worker 文件系统出现。
- 审计查询 API。表已经是追加写。
- Worker TLS、凭据轮换，以及本地路径和主机权限。配对码和长期凭据已经只存哈希，吊销会使凭据失效。gRPC 在启用 TLS 之前只能绑定环回地址。

## 输入

GitHub、网页、文件、邮件和 Worker 返回的文本都应按不可信数据处理。事件正文现在会进入一条 `message_type=event` 的用户消息，不会写成系统提示。独立的上下文检查器还没有实现。不要把外部正文升级成系统提示。

## 日志

结构化日志可以包含 `agent_id`、`agent_run_id`、`thread_id`。不要记录 API Key、Webhook 密钥、操作者密码、配对码、Worker 凭据、Cookie、SSH 私钥或完整的供应商错误正文。

## 登录

`auth.password_env` 指向环境变量名。密码不进配置和数据库。会话 Cookie `pa_session` 是 HttpOnly、SameSite=Strict，数据库只保存它的 SHA-256。CSRF 令牌同样只存哈希，修改请求要带 `X-CSRF-Token`。连续错误登录会暂时拒绝。启用登录后，审批的 `decided_by` 是配置里的操作者名称。
