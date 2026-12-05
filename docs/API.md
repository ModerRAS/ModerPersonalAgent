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

Mock 模型在用户消息以 `/tool ` 开头时返回工具调用，供没有 API Key 的测试使用。`/tool echo 文本` 调用内置只读 echo，`/tool clock` 返回当前 UTC 毫秒，其他名称会记为未注册工具并失败。这不是面向用户的正式命令协议。
