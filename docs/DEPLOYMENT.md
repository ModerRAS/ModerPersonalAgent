# 部署

开发环境直接在仓库里运行：

```bash
cargo run -p personal-agent
```

它读取 `config/config.toml`，把数据库放到 `data/agent.db`。

## 单机目录

```text
/opt/personal-agent/personal-agent
/etc/personal-agent/config.toml
/var/lib/personal-agent/agent.db
/var/lib/personal-agent/artifacts/
```

程序、配置和数据分开。升级二进制时不要覆盖数据库和 Artifact。

```bash
cargo build --release -p personal-agent
sudo install -m 0755 target/release/personal-agent /opt/personal-agent/personal-agent
sudo install -d /etc/personal-agent /var/lib/personal-agent/artifacts
sudo install -m 0640 deploy/config.example.toml /etc/personal-agent/config.toml
sudo install -m 0644 deploy/personal-agent.service /etc/systemd/system/personal-agent.service
sudo systemctl daemon-reload
sudo systemctl enable --now personal-agent
```

进程通过 `PA_CONFIG=/etc/personal-agent/config.toml` 找到配置。前面需要一层只转发到本机端口的 HTTPS 反向代理。认证完成前，反向代理也不能把管理接口暴露给不受信任的客户端。

## 配置检查

```bash
PA_CONFIG=/etc/personal-agent/config.toml personal-agent --check-config
personal-agent --version
```

## 模型

`provider = "mock"` 不访问网络。`openai_compatible` 要求 `endpoint`、`model` 和 `secret_ref`。密钥放在同名环境变量里，例如 systemd 的 `Environment=OPENAI_API_KEY=...`，或者由管理员使用的密钥文件注入。不要写进 `config.toml`。

## 备份

本轮没有备份命令。手工备份至少要包含 SQLite 文件和 `artifacts/`。只复制数据库会丢掉以后写入的文件。在线备份应使用 SQLite backup API，而不是在写入时直接拷贝 WAL。恢复演练属于 Phase 10。

## Docker

可以以后再加。运行不能依赖 Docker。
