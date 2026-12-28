# HTTP API（V1 现状）

> **适用版本：V1 现状（可运行，已冻结），不是 V2 目标 API 契约；V2 目标尚未实现。** 本文记录 V1 实际路由与行为：当前 Worker 走 `WorkerService.Attach`，内置 `local_browser`，`ConfigUpdate` 未生成，Webhook HMAC 已强制 `sha256=` 前缀，框架级错误体尚未统一，Artifact 仍为单帧上传。V2 目标见 [design.md §V2](../specs/personal-agent/design.md)（§5、§8）与 ADR-044/048/054：统一所有失败响应为带稳定 code 的 JSON 错误体、Artifact 分块上传、Worker 显式选机/审批绑定/JobScope 取消确认等；现状见 [V2_STATUS.md](V2_STATUS.md)。

基路径是 `/api/v1`。请求体上限 1 MB。响应带 `x-request-id`。由 `ApiError` / `AppError` 产生的业务错误使用以下统一格式：

```json
{ "error": { "code": "VALIDATION_ERROR", "message": "消息不能为空" } }
```

| code | HTTP |
| --- | --- |
| VALIDATION_ERROR | 400 |
| NOT_FOUND | 404 |
| CONFLICT | 409 |
| UNAUTHENTICATED | 401 |
| PERMISSION_ERROR | 403 |
| BUDGET_EXCEEDED | 429 |
| OVERLOADED | 429 |
| PROVIDER_ERROR | 502 |
| UNKNOWN_SIDE_EFFECT | 502 |
| STORAGE_ERROR | 500 |
| INTERNAL_ERROR | 500 |

上表只覆盖 `ApiError` / `AppError` 业务错误。Axum 框架自身产生的错误（例如请求体不是合法 JSON、JSON 字段缺失或类型不符、缺少 `Content-Type: application/json`）会直接返回框架状态码（常见 400、415、422 等），响应体是框架的文本，不保证是上面的 `{ "error": ... }` 格式；客户端应同时检查 HTTP 状态码。

认证：未配置 `auth.password_env` 时，服务只能绑定本机，所有请求按 `local-operator` 处理。配置后，除以下公开路径外都需要有效的 `pa_session` 会话 Cookie：`GET /`、`GET /console`、`/assets/*`、`/favicon.ico`、`GET /api/v1/health`、`GET /api/v1/ready`、`/api/v1/webhooks/*`，以及 `GET /api/v1/session` 和 `POST /api/v1/session`（登录本身）。除公开路径外，写请求（POST/PUT/PATCH/DELETE，包括 `DELETE /session`）还必须带与登录响应 `csrf_token` 一致的 `X-CSRF-Token` 请求头；缺失或不匹配返回 403。未登录、Cookie 缺失或会话失效访问受保护接口返回 401。管理界面在 `/`。

## 系统

- `GET /health` 返回 `{ "status": "ok" }`。
- `GET /ready` 探测数据库，返回 `{ "status": "ready" }`。

## Agent

- `GET /agents?status=&limit=&offset=`
- `POST /agents`
- `GET /agents/{id}`
- `PATCH /agents/{id}` 只改名称和描述。
- `POST /agents/{id}/enable`
- `POST /agents/{id}/disable`
- `POST /agents/{id}/archive`
- `GET /agents/{id}/versions`
- `POST /agents/{id}/versions` 追加不可变版本并切换当前版本。
- `POST /agents/{id}/delegations`
- `GET /agents/{id}/messages` 只返回该 Agent 发出或收到的 Agent 消息，不返回它的对话历史。
- `GET /agents/{id}/memories?q=&user_id=&limit=` 只返回该 Agent 可见的 active 记忆。
- `POST /agents/{id}/memories/{memory_id}/versions` 以该 Agent 的身份追加版本。没有写权限时返回 403，不可见时返回 404。

创建 Agent 时可以省略 `model_profile_id`，此时使用名为 `default` 的模型配置。`agent_type` 默认 `specialist`。

## 模型配置

- `GET /model-profiles`
- `GET /model-profiles/{id}`

返回的 `secret_ref` 是环境变量名，不是密钥。

## Thread 和 Message

- `GET /threads?agent_id=`
- `POST /threads`，body：`{ "agent_id" }`；可选 `title`（默认空字符串）、`visibility`（默认 `private`）、`user_id`（可选字符串，空白视为未提供）。返回 201。
- `GET /threads/{id}`
- `POST /threads/{id}/archive`
- `GET /threads/{id}/messages`
- `POST /threads/{id}/messages`

消息 body：

```json
{ "content": "你好", "stream": false }
```

`stream` 为 false 时返回 JSON：

```json
{
  "user_message": {},
  "run": { "status": "succeeded" },
  "assistant_message": { "content": "echo: 你好" }
}
```

`stream` 为 true 时返回 `text/event-stream`：

```text
event: delta
data: {"text":"echo: "}

event: done
data: {"run_id":"...","status":"succeeded","message_id":"..."}
```

失败时发送 `event: error`。客户端断开后，服务端仍会把这次执行写完。

## Run

- `GET /runs?thread_id=`
- `GET /runs/{id}`
- `POST /runs/{id}/cancel`
- `GET /runs/{id}/events`
- `GET /runs/{id}/tool-calls`
- `GET /runs/{id}/context` 返回这次 Run 最新的上下文快照。

取消只对状态机允许的迁移生效。已经成功、失败或取消的 Run 返回 409。`unknown` 不能通过取消接口抹掉。

`events` 以 SSE 回放已经保存的助手消息，不是正在执行时的实时流（实时流使用发送消息接口）：有助手消息时先发一条 `event: delta`，`data` 只有 `text`；最后发 `event: done`，`data` 是 `{"run_id":"...","status":"...","replay":true}`。`replay` 字段只出现在 `done` 事件的 `data` 中，`delta` 没有该字段。

`tool-calls` 返回这次 Run 的工具调用，包括状态、参数、结果和错误。不存在的 Run 返回 404。

## Task

- `GET /tasks`
- `POST /tasks`
- `GET /tasks/{id}`
- `GET /tasks/{id}/steps`
- `POST /tasks/{id}/cancel`
- `POST /tasks/{id}/resume`

创建请求包含 `title`、`assigned_agent_id`、可选的 `description`（默认空字符串）、可选的 `failure_policy`（默认 `fail_fast`）、可选的 `idempotency_key`，以及 `steps`。每个步骤有 `name`、`content`、`max_retries` 和 `depends_on`。`depends_on` 是步骤下标，不是 ID。`failure_policy` 默认 `fail_fast`，还可以是 `continue_on_error`、`retry_then_fail` 或 `manual_recovery`。

新建任务返回 201。相同的非空幂等键再次提交时返回 200，`replayed` 为 true，并且不会再执行。依赖成环、空标题或空步骤返回 400。停用的 Agent 返回 409。

执行时每个步骤是一次 Agent Run。一次只推进一个依赖已满足的步骤。`unknown` 会停止整个任务，不自动重试，也不启动后续步骤。`fail_fast` 取消尚未开始的步骤。`continue_on_error` 继续执行不依赖失败步骤的其他步骤，并跳过被挡住的步骤。`retry_then_fail` 在 `retry_count < max_retries` 时重新执行该步骤，耗尽后按失败停止。`manual_recovery` 在步骤失败后把任务停在 waiting；`resume` 只继续这种等待，不会恢复仍在等待审批的步骤。`unknown` 任务不能取消。

## Approval

- `GET /approvals?status=pending`
- `GET /approvals/{id}`
- `POST /approvals/{id}/decide`

决定请求包含 `decision`、`payload_hash` 和可选的 `reason`。`decision` 只能是 `approve` 或 `reject`。`payload_hash` 必须等于创建审批时保存的摘要，也必须等于当前工具参数的 SHA-256。不一致时返回 400，审批保持 pending，工具不会执行。

批准后把审批标为 approved 并写入 `consumed_at`，然后执行原来的工具调用，再继续这次 Run 的模型循环。拒绝或过期把 Run 标为 failed，不调用处理函数。重复决定返回 409。启用登录时，`decided_by` 是操作者名称；否则是 `local-operator`。

## 登录

- `GET /session` 返回 `auth_required`、`authenticated`，以及按状态出现的 `operator`：未配置 `auth.password_env` 时是 `{ "auth_required": false, "authenticated": true, "operator": "local-operator" }`；已配置认证且带有效会话时 `authenticated` 为 true 并带 `operator`（配置里的操作者名称）；未登录、Cookie 无效或会话已失效时是 `{ "auth_required": true, "authenticated": false }`，没有 `operator` 字段。
- `POST /session` 提交 `{ "password": "..." }`。成功时设置 `pa_session` 和 `pa_csrf` Cookie，响应里的 `csrf_token` 只出现这一次。密码错误返回 403，并且不回显密码。尝试过多返回 429。
- `DELETE /session` 需要会话和 CSRF，吊销当前会话。

## Delegation

`POST /agents/{id}/delegations` 的请求包含 `agent_name`、`instruction` 和可选的 `idempotency_key`。发起方必须是启用中的 Router 或专业 Agent。目标必须是唯一的启用中专业或临时 Agent。新建成功返回 201。相同幂等键再次提交返回 200，`replayed` 为 true，并且不会再执行。

响应包含 `request`、`reply`、`receiver_run`、`target_name` 和 `replayed`。`receiver_run.fork_type` 为 `delegation`，`trigger_type` 为 `agent`。直接通过 HTTP 发起时没有父 Run，`parent_run_id` 为空。目标的原有对话不会出现在回复或新 Thread 里。

内置工具 `delegate` 接受 `agent_name`、`instruction` 和可选的 `idempotency_key`。它由当前 Run 的 Agent 发起。委派中的 Run 再次调用时失败，并且不会创建下一层对话。目标 Run 为 unknown 时，这次工具调用和当前 Run 也标为 unknown，不自动重试。目标仍在 waiting 时，工具结果只包含状态 `waiting`，不包含对方历史。

## Memory

- `POST /memories` 创建或按标题更新一条记忆。内容没变时不新增版本。
- `GET /memories/{id}`
- `POST /memories/{id}/versions` 给指定 ID 追加版本，不按标题重建。
- `POST /memories/{id}/status` 的 `status` 只能是 `active`、`archived` 或 `tombstone`。
- `POST /memories/{id}/grants`
- `DELETE /memories/{id}/grants/{grant_id}`

创建请求包含 `owner_type`、`owner_id`、`category`、`title`、`content`，以及可选的 `importance` 和 `source_type`。`owner_type` 只能是 `user` 或 `agent`。新建返回 201。已有同标题记忆返回 200，响应里的 `created` 为 false。归档后按 ID 追加返回 409。授权请求包含 `grantee_type`、`grantee_id` 和 `permission`。`permission` 是 `read` 或 `write`。

`GET /runs/{id}/context` 的 `context_manifest_json` 包含实际注入的 `memory_refs`。Agent 的上下文只包含自己的 active 记忆、当前 Thread 用户的 active 记忆，以及授给该 Agent 或该用户的 active 记忆。

内置工具 `remember` 接受 `title`、`content`，以及可选的 `category` 和 `scope`。`scope` 默认 `agent`，也可以是 `user`。它只写当前 Agent 或当前对话用户自己的记忆。

## Reflection

- `POST /runs/{id}/reflections` 的请求可以包含 `reflection_type`。缺省是 `final`，还可以是 `planning`、`continuous` 或 `memory`。新建返回 201。
- `GET /runs/{id}/reflections`
- `GET /reflections/{id}`
- `POST /reflections/{id}/decide` 的 `decision` 只能是 `accept`、`reject`、`defer` 或 `request_more`。

反思使用新的私有 Thread。响应里的 `parent_run` 仍是原来的状态和结果。`accept` 在主 Thread 追加一条 user 角色的 `context_injection`，不改主 Run。检查器把它视为不可信来源，不放进系统提示。基础修订已经落后时，状态变为 `stale`，接受会返回 409，并且不注入。反思次数用尽返回 429 预算错误，平行条数用尽返回 429 过载。不能对反思再发起反思。

默认策略 `risk_based`：成功的用户 Run 如果执行过工具，响应返回前会再发起一条 final 反思。这条自动反思失败不会改变主 Run。`manual` 不自动发起。`always` 对每次成功的用户 Run 都发起。

## Event

- `POST /triggers` 创建触发器。`trigger_type` 是 `event`、`schedule` 或 `webhook`。`rule` 至少包含一个 `source_type`、`source_name`、`event_type` 或 `payload.<字段>`。`approval_policy` 是 `none` 或 `required`。返回 201。
- `GET /triggers`
- `POST /events` 先落库再投递。新建返回 201，重复的外部 ID 或时间窗内相同载荷返回 200，`replayed` 为 true。
- `GET /events/{id}`
- `GET /events/{id}/deliveries`
- `POST /subscriptions` 的 body 包含必填的 `provider`（`github` 或 `webhook`）、必填且非空的 `external_resource`、必填的 `secret_ref`（必须是环境变量名，不是密钥本身），以及可选的 `trigger_id`（关联的触发器 UUID 字符串，空字符串或省略表示不关联）。返回 201。
- `POST /webhooks/{source_name}` 读取原始正文。GitHub 使用 `X-Hub-Signature-256`、`X-GitHub-Event` 和 `X-GitHub-Delivery`。通用 Webhook 使用 `X-Personal-Agent-Signature`、`X-Event-Type` 和 `X-External-Event-Id`。签名是原始请求正文的 HMAC-SHA256 十六进制摘要，必须带完整的小写 `sha256=` 前缀；缺失签名、裸十六进制、其他方案、错误大小写前缀以及首尾空白都拒绝，前缀后的十六进制大小写不敏感且比较为常量时间。签名不合规或不对返回 403，并且不创建事件。

事件 Run 写在新的私有 Thread 上，`trigger_type` 是 `event`。模板默认是 `事件 {{event_type}} 来自 {{source_name}}：{{payload}}`，也可以在 `task_template.content` 里写 `{{source_type}}` 和 `{{event_id}}`。需要审批的触发器把投递标为 skipped，不调用模型。没有匹配触发器时事件状态是 `ignored`。

## Schedule

- `POST /schedules` 创建触发器和 `scheduled_jobs`。`schedule_type` 是 `once`、`interval` 或 `cron`。`once` 和 `interval` 的表达式是整数毫秒，间隔至少 1000。`cron` 是五段表达式：分、时、日、月、星期。支持星号、列表、范围和步长。日和星期都受限制时按或关系匹配。星期日是 0 或 7。`timezone` 默认 `UTC`，也可以是 `GMT` 或 `UTC±小时[:分钟]`。`misfire_policy` 默认 `fire_once`，还可以是 `skip` 或 `fire_all`。返回 201。
- `GET /schedules`
- `POST /scheduler/tick` 立即检查到期任务，返回 `{ "fired": 数量 }`。进程启动时也会检查一次，之后每秒检查。

到点的任务写入一条调度事件，外部 ID 是 `{job_id}:{scheduled_for}`，因此重复检查不会再跑一次。

## HTTP Outbox

- `POST /outbox/http` 接收 `{ "url", "secret_ref", "body" }`。`secret_ref` 是环境变量名，可以为空。返回 201，字段是 `id`、`status`、`attempts` 和 `last_error`。

目标在发送前解析。私网、环回、链路本地、CGNAT 和组播会被拒绝，测试配置 `http.allow_loopback = true` 时才允许环回。请求不跟随重定向。连接失败最多再试到 3 次。请求已经发出但响应无法确认时，`status` 为 `failed`，`last_error` 以 `unknown:` 开头，并且不会再投。2xx 记为 delivered，4xx 记为 failed 且不重试。签名放在 `x-personal-agent-signature`，格式是 `sha256=` 加 HMAC-SHA256。密钥不写入载荷。

## Worker

- `POST /worker-pairings` 接收 `{ "name": "desk" }`，返回 201 和一次性 `code`。数据库只保存哈希。
- `GET /workers` 返回已登记的 Worker，不包含凭据。
- `POST /workers/{id}/revoke` 吊销 Worker 和仍有效的凭据。
- `POST /workers/{id}/rotate-credential` 吊销当前凭据并返回一次新的明文。数据库只保存新哈希。审计不记录明文。已停用的 Worker 返回 409。已经建立的连接在下一次心跳或任务通知时断开，已经开始的任务进入 unknown，不自动重试。

Worker 使用 gRPC `WorkerService.Attach` 主动连接。配置了 `worker.tls_cert` 和 `worker.tls_key` 时这条连接使用 TLS，非环回绑定必须同时给出这两个文件。第一帧必须是 Hello。配对成功后的 RegisterAck 带一次性凭据；重连时凭据为空。`execution_location=worker` 的工具会让 Run 进入 `waiting`，`wait_reason` 为 `worker`。云端不执行这类工具。`local_fs_write`、`local_shell` 和 `local_browser` 先进入审批，批准后才派发。Worker 可以在任务仍处于 dispatched、acknowledged 或 running 时上传产物，服务端回 `ArtifactAck`。上传成功后，该 Run 的 Agent 得到一条 `produced` 关系。

## Artifact

- `GET /agents/{id}/artifacts` 返回该 Agent 的产物链接。字段是 `id`、`filename`、`mime_type`、`size_bytes`、`content_hash`、`status` 和 `relation_type`。不返回存储路径。
- `GET /artifacts/{id}` 返回同一份元数据，没有 `relation_type`，也没有存储路径。
- `POST /artifacts/{id}/shares` 接收 `{ "grantee_agent_id": "..." }`。产物必须是 `ready`。新共享返回 201，关系是 `share`，`replayed` 为 false。目标 Agent 已经有这条产物的任意 Agent 链接时返回 200，`replayed` 为 true，并带回原关系。两种情况都不复制文件。共享不会自动传给其他 Agent。

## Secret

- `GET /secrets` 返回已登记的环境变量名。
- `GET /secrets/{name}` 返回一条引用。
- `POST /secrets` 接收 `{ "name": "OPENAI_API_KEY", "purpose": "model" }`。`name` 必须是环境变量名。`purpose` 是 `model`、`webhook`、`http`、`operator`、`master` 或 `other`。新建返回 201，相同名字和用途再次登记返回 200。请求体若包含 `value`、`secret`、`password`、`api_key`、`token`、`credential` 或 `master_key`，返回 400，消息是“不能提交密钥明文”，不回显提交的值。响应和数据库都没有密钥。

`[secrets] master_key_env` 为空表示不启用。非空时，进程在连接数据库前读取该变量，要求至少 16 个字符，然后丢掉明文。

## Audit

- `GET /audit-logs` 可按 `resource_type`、`resource_id` 和 `action` 过滤。`limit` 默认 50，限制在 1 到 100。`offset` 默认 0。结果按时间升序。没有创建、修改或删除审计的客户端接口。表触发器拒绝更新和删除。

## Reconciliation

- `POST /reconciliation` 立即执行一次核对，返回 `events_recovered`、`outbox_claimed`、`schedules_fired`、`deliveries_repaired` 和 `unknown_left_alone`。已经是 unknown 的 Run、工具、Worker 任务和不再重试的 Outbox 保持原状。进程内每秒也会执行一次。只有真的补上投递、领走 Outbox、恢复事件或触发调度时才写 `reconciliation.run` 审计。

Mock 模型在用户消息以 `/tool ` 开头时返回工具调用，供没有 API Key 的测试使用。`/tool echo 文本` 调用内置只读 echo，`/tool clock` 返回当前 UTC 毫秒，`/tool local_echo 文本`、`/tool local_fs 操作 路径`、`/tool local_fs_write 路径 内容`、`/tool local_shell 参数...` 和 `/tool local_browser 地址` 交给声明了同名能力的 Worker。`/tool delegate 名字 指令` 调用委派，`/tool remember 标题 内容` 写入当前 Agent 的记忆。其他名称会记为未注册工具并失败。这不是面向用户的正式命令协议。步骤内容可以使用同样的测试写法。测试进程可以设置 `PA_TEST_TOOL_APPROVAL=echo`，让内置 echo 在新数据库里要求审批。这只用于测试。
