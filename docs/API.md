# HTTP API

基路径是 `/api/v1`。请求体上限 1 MB。响应带 `x-request-id`。错误格式：

```json
{ "error": { "code": "VALIDATION_ERROR", "message": "消息不能为空" } }
```

| code | HTTP |
| --- | --- |
| VALIDATION_ERROR | 400 |
| NOT_FOUND | 404 |
| CONFLICT | 409 |
| PERMISSION_ERROR | 403 |
| BUDGET_EXCEEDED | 429 |
| OVERLOADED | 429 |
| PROVIDER_ERROR | 502 |
| UNKNOWN_SIDE_EFFECT | 502 |
| STORAGE_ERROR | 500 |
| INTERNAL_ERROR | 500 |

本轮没有认证。服务应绑定本机。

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

创建 Agent 时可以省略 `model_profile_id`，此时使用名为 `default` 的模型配置。`agent_type` 默认 `specialist`。

## 模型配置

- `GET /model-profiles`
- `GET /model-profiles/{id}`

返回的 `secret_ref` 是环境变量名，不是密钥。

## Thread 和 Message

- `GET /threads?agent_id=`
- `POST /threads`，body：`{ "agent_id", "title", "visibility" }`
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

取消只对状态机允许的迁移生效。已经成功、失败或取消的 Run 返回 409。`unknown` 不能通过取消接口抹掉。

`events` 回放已经保存的助手消息，数据里带 `"replay": true`。它不是正在执行时的实时流。实时流使用发送消息接口。

`tool-calls` 返回这次 Run 的工具调用，包括状态、参数、结果和错误。不存在的 Run 返回 404。

## Task

- `GET /tasks`
- `POST /tasks`
- `GET /tasks/{id}`
- `GET /tasks/{id}/steps`
- `POST /tasks/{id}/cancel`
- `POST /tasks/{id}/resume`

创建请求包含 `title`、`assigned_agent_id`、`failure_policy`、可选的 `idempotency_key`，以及 `steps`。每个步骤有 `name`、`content`、`max_retries` 和 `depends_on`。`depends_on` 是步骤下标，不是 ID。`failure_policy` 默认 `fail_fast`，还可以是 `continue_on_error`、`retry_then_fail` 或 `manual_recovery`。

新建任务返回 201。相同的非空幂等键再次提交时返回 200，`replayed` 为 true，并且不会再执行。依赖成环、空标题或空步骤返回 400。停用的 Agent 返回 409。

执行时每个步骤是一次 Agent Run。一次只推进一个依赖已满足的步骤。`unknown` 会停止整个任务，不自动重试，也不启动后续步骤。`fail_fast` 取消尚未开始的步骤。`continue_on_error` 继续执行不依赖失败步骤的其他步骤，并跳过被挡住的步骤。`retry_then_fail` 在 `retry_count < max_retries` 时重新执行该步骤，耗尽后按失败停止。`manual_recovery` 在步骤失败后把任务停在 waiting；`resume` 只继续这种等待，不会恢复仍在等待审批的步骤。`unknown` 任务不能取消。

## Approval

- `GET /approvals?status=pending`
- `GET /approvals/{id}`
- `POST /approvals/{id}/decide`

决定请求包含 `decision`、`payload_hash` 和可选的 `reason`。`decision` 只能是 `approve` 或 `reject`。`payload_hash` 必须等于创建审批时保存的摘要，也必须等于当前工具参数的 SHA-256。不一致时返回 400，审批保持 pending，工具不会执行。

批准后把审批标为 approved 并写入 `consumed_at`，然后执行原来的工具调用，再继续这次 Run 的模型循环。拒绝或过期把 Run 标为 failed，不调用处理函数。重复决定返回 409。当前没有登录，决定者记为 `local-operator`。

## Delegation

`POST /agents/{id}/delegations` 的请求包含 `agent_name`、`instruction` 和可选的 `idempotency_key`。发起方必须是启用中的 Router 或专业 Agent。目标必须是唯一的启用中专业或临时 Agent。新建成功返回 201。相同幂等键再次提交返回 200，`replayed` 为 true，并且不会再执行。

响应包含 `request`、`reply`、`receiver_run`、`target_name` 和 `replayed`。`receiver_run.fork_type` 为 `delegation`，`trigger_type` 为 `agent`。直接通过 HTTP 发起时没有父 Run，`parent_run_id` 为空。目标的原有对话不会出现在回复或新 Thread 里。

内置工具 `delegate` 接受 `agent_name`、`instruction` 和可选的 `idempotency_key`。它由当前 Run 的 Agent 发起。委派中的 Run 再次调用时失败，并且不会创建下一层对话。目标 Run 为 unknown 时，这次工具调用和当前 Run 也标为 unknown，不自动重试。目标仍在 waiting 时，工具结果只包含状态 `waiting`，不包含对方历史。

Mock 模型在用户消息以 `/tool ` 开头时返回工具调用，供没有 API Key 的测试使用。`/tool echo 文本` 调用内置只读 echo，`/tool clock` 返回当前 UTC 毫秒，`/tool delegate 名字 指令` 调用委派。其他名称会记为未注册工具并失败。这不是面向用户的正式命令协议。步骤内容可以使用同样的测试写法。测试进程可以设置 `PA_TEST_TOOL_APPROVAL=echo`，让内置 echo 在新数据库里要求审批。这只用于测试。
