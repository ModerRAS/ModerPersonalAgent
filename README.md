# Personal Agent

用户自己控制的个人智能体运行平台。Cloud Brain 负责 Agent、对话、模型和持久化，Local Worker 以后负责访问本机资源。

当前仓库是 V0.1 工程基线：一个 Rust 模块化单体，已经能创建 Agent、保存对话、用 Mock 模型完成执行，并在进程重启后保留历史。工具循环、任务、审批恢复、多 Agent 委派和记忆授权已经接入。Worker、Webhook、Reflection 和 Web 界面还没有接入。

## 技术栈

Rust、Tokio、Axum、SQLite WAL、SQLx。模型调用走统一网关，测试使用 Mock，不需要 API Key。

## 开发

```bash
cargo test --workspace
cargo run -p personal-agent -- --check-config
cargo run -p personal-agent
```

服务默认监听 `127.0.0.1:8080`。配置文件是 `config/config.toml`，也可以用环境变量 `PA_CONFIG` 指向别的文件。

健康检查：

```bash
curl http://127.0.0.1:8080/api/v1/health
```

创建对话并发送消息的接口见 [docs/API.md](docs/API.md)。

## 真实模型

把 `[model]` 改成 `openai_compatible`，填写 `endpoint`、`model` 和 `secret_ref`。`secret_ref` 是环境变量名，不是密钥本身。

```bash
export OPENAI_API_KEY=...
```

没有配置真实密钥时，保持 `provider = "mock"`。

## 文档

从 [docs/IMPLEMENTATION_STATUS.md](docs/IMPLEMENTATION_STATUS.md) 看当前进度。架构约束和后续阶段在 `docs/` 与 `specs/personal-agent/`。

## 许可

GPL-3.0-only。见 [LICENSE](LICENSE)。
