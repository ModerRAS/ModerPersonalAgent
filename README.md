# Personal Agent

用户自己控制的个人智能体运行平台。Cloud Brain 负责 Agent、对话、模型和持久化。Local Worker 主动连上 Cloud Brain，执行云端碰不到的本机工具。

当前仓库是一个 Rust 模块化单体，已经能创建 Agent、保存对话、用 Mock 模型完成执行，并在进程重启后保留历史。工具循环、任务、审批恢复、多 Agent 委派、记忆授权、反思、事件入口、调度、本地 Worker、单用户登录和 React 管理界面已经接入。Worker 可以在启用 TLS 后绑定非环回地址，并在本机执行文件、shell 和浏览器工具。产物可以显式共享。调度接受标准五段 cron，进程每秒做 Reconciliation。Outbox 可以把投递发到外部 HTTP。密钥只保存环境变量名。数据库和产物可以一起备份。

## 技术栈

Rust、Tokio、Axum、Tonic、SQLite WAL、SQLx。模型调用走统一网关，测试使用 Mock，不需要 API Key。编译 Worker 的 protobuf 需要本机有 `protoc`。

## 开发

```bash
cargo test --workspace
cargo run -p personal-agent -- --check-config
cargo run -p personal-agent
```

GitHub Actions 在 push 和 pull_request 上执行 `cargo fmt --check`、`cargo clippy --workspace --all-targets -- -D warnings` 和 `cargo test --workspace`。不需要模型 API Key。

备份不启动服务：

```bash
cargo run -p personal-agent -- backup --dest /tmp/pa-backup
```

恢复要求目标数据库和产物目录都还不存在。安装和升级用 `deploy/install.sh`。`--upgrade` 只替换二进制。

服务默认监听 `127.0.0.1:8080`。配置文件是 `config/config.toml`，也可以用环境变量 `PA_CONFIG` 指向别的文件。浏览器打开 `http://127.0.0.1:8080/` 就是管理界面。要启用登录，把 `[auth] password_env` 设成环境变量名，并在该变量里放至少 8 个字符的密码。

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
