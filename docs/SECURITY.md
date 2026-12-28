# 安全（V1 现状）

> **适用版本：V1 现状（可运行，已冻结），不是 V2 目标安全模型或验收。** 下文“已落实/未落实”事项均为 V1 实现：Worker 工具仍含 `local_browser`/`--host-allow`/浏览器环回豁免，审批只复核 payload hash，TLS 客户端固定校验 `localhost`，凭据与心跳仍为 V1 CLI 语义。V2 目标（删除 `local_browser`/`browser_bin`/`host_allow` 与浏览器环回豁免；Worker 仅通用文件/shell 原语；每 Job 独立 JobScope；审批绑定 `worker_id`、工作目录、参数、payload hash 与策略版本；分机部署与 TLS 主机名校验；统一 JSON 错误体等）见 [design.md §V2](../specs/personal-agent/design.md)（§3、§5）与 ADR-042～054，均尚未实现。现状见 [V2_STATUS.md](V2_STATUS.md)。

默认绑定 `127.0.0.1:8080`。未配置 `auth.password_env` 时，HTTP 是本机开放模式，不能改绑到非环回地址。配置后，管理 API 需要登录会话和 CSRF。Webhook 仍用 HMAC，不走会话。

## 已经落实

- Secret Store 的 `secret_refs` 只保存环境变量名和用途。没有密钥列，触发器拒绝更新。模型、Webhook、外部 HTTP 和主密钥都在使用时读取环境变量。错误文本只出现变量名。
- `[secrets] master_key_env` 非空时，进程在连接数据库前读取它，要求至少 16 个字符，然后丢掉明文。主密钥不进数据库。登记接口拒绝带明文的字段，错误也不回显原文。
- 配置和数据库保存 `secret_ref`，不保存 API Key。
- OpenAI 兼容客户端的调试输出把密钥显示为 `<redacted>`。
- 供应商错误不把响应正文放进错误字符串。
- 审计表拒绝更新和删除。查询只有 `GET /audit-logs`，没有客户端写入接口。详情 JSON 不能包含 password、secret、api_key、token、authorization、cookie、pairing_code、credential、master_key 或 private_key。完成的消息和 Agent Version 拒绝改写。
- 外部模型超时不自动重试。
- 工具调用经过 Tool Gateway。Schema 不通过、策略为拒绝或工具未注册时不会调用处理函数。执行位置是 worker 的工具只排队，云端不代为执行。内置 echo 和 clock 是只读工具。
- 审批执行前复核 payload hash。摘要不一致、拒绝或过期都不会调用处理函数。通过时写入 `consumed_at`，重复决定不会再次执行。
- 任务步骤的 unknown 结果会停止任务，不会自动重试或启动后续步骤。
- 委派只把指令交给目标的新私有 Thread，不读取目标已有对话，也不把调用方历史放进目标上下文。回复只包含目标这次执行的助手文本。一层委派不能继续委派。目标结果 unknown 时不自动重试。
- 记忆默认私有。Agent 上下文和 Agent 检索只包含自己的记忆、当前对话用户的记忆和显式授权。读取授权不能修改。版本不能改写。
- 反思不能执行工具，也不能改写主 Run。发现只有在接受后才进入后续上下文，并标为不可信来源。基础修订变化后不能接受。
- Webhook 只保存环境变量名。签名使用正文的 HMAC-SHA256，必须带完整的小写 `sha256=` 前缀；裸十六进制、其他方案、错误大小写前缀和首尾空白均拒绝，前缀后的十六进制大小写不敏感并常量时间比较。缺失环境变量或签名不合规/不一致返回 403，并且不写入事件。错误信息只提到变量名，不包含密钥。
- 事件正文进入用户角色的消息，不升级成系统提示。独立上下文检查器在调用模型前复核：系统轮次只能是 Agent 提示词和已授权记忆，外部正文不能升成系统角色。检查失败不调用模型，错误不包含正文。需要审批的触发器不启动 Run。未知的事件 Run 不自动重试。Reconciliation 也不重试 unknown。
- 请求体限制为 1 MB。
- systemd 示例启用 `NoNewPrivileges`、`PrivateTmp`、`ProtectSystem=strict` 和 `ProtectHome`。

## 还没有落实

- Prompt Injection 的进一步隔离。检查器阻止外部正文进入系统轮次，但不能代替 Tool Gateway。
- 真实模型供应商的线上冒烟。测试和 CI 不配置 API Key。

## 轮换和 Worker 权限

`personal-agent rotate-master-key --env 新变量名` 在重启前把配置里的环境变量名换成新名字。新旧变量都要至少 16 个字符。明文读完即丢，不写入配置、数据库或审计。`POST /workers/{id}/rotate-credential` 只把新凭据的哈希留下，旧哈希立即失效。Worker 可以用 `--dir-allow`、`--host-allow` 和 `--op-allow` 把文件、浏览器和操作再收窄。云端仍然不执行这些工具。

## 外部 HTTP 和本机工具

外部 HTTP Outbox 在解析后拒绝私网、环回、链路本地、CGNAT 和组播。只有 `http.allow_loopback` 为真时才允许环回，生产配置默认关闭。请求不跟随重定向。签名密钥只保存环境变量名。连接失败最多尝试 3 次。请求已经发出但响应无法确认时不再重试。

Worker gRPC 在同时配置证书和私钥后才接受非环回绑定。文件读取和写入先把相对路径拼进 Worker 工作目录，再规范化并要求结果仍在该目录内。shell 只运行允许列表中的命令名，不启动 shell 解释器。浏览器在 DNS 解析后拒绝私网地址，除非这个 Worker 启动时明确允许环回。产物按内容哈希存放，数据库不保存正文。

## 输入

GitHub、网页、文件、邮件和 Worker 返回的文本都应按不可信数据处理。事件正文进入一条 `message_type=event` 的用户消息。接受后的反思发现是 user 角色的 `context_injection`。检查器拒绝把这些正文放进系统提示。

## 日志

结构化日志可以包含 `agent_id`、`agent_run_id`、`thread_id`。不要记录 API Key、Webhook 密钥、操作者密码、配对码、Worker 凭据、Cookie、SSH 私钥或完整的供应商错误正文。

## 登录

`auth.password_env` 指向环境变量名。密码不进配置和数据库。会话 Cookie `pa_session` 是 HttpOnly、SameSite=Strict，数据库只保存它的 SHA-256。CSRF 令牌同样只存哈希，修改请求要带 `X-CSRF-Token`。连续错误登录会暂时拒绝。启用登录后，审批的 `decided_by` 是配置里的操作者名称。
