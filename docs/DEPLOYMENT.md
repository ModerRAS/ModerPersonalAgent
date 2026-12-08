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

## 安装和升级

`deploy/install.sh` 把二进制装到 `$PREFIX/opt/personal-agent`，示例配置装到 `$PREFIX/etc/personal-agent`，数据目录是 `$PREFIX/var/lib/personal-agent`。`PREFIX` 为空时使用系统路径。已有 `config.toml` 不会被覆盖。`--upgrade` 只替换二进制，不覆盖数据库和产物。`BINARY` 可指向要安装的文件。`SKIP_SYSTEMCTL=1` 或设置了 `PREFIX` 时不调用 systemctl。

## 备份

备份和恢复不启动 HTTP 服务：

```bash
personal-agent backup --dest /var/backups/personal-agent/2026-12-06
personal-agent restore --from /var/backups/personal-agent/2026-12-06
```

备份使用 `VACUUM INTO` 写出 `agent.db`，复制 `artifacts/`，并写 `manifest.json`。不复制 WAL。目标目录不能放在产物目录里面，也不接受符号链接。恢复要求目标数据库、WAL 和 SHM 都不存在，且产物目录为空或不存在。只复制数据库会丢掉产物，所以两条命令一起处理。没有 HTTP 备份接口。

## 主密钥轮换

`personal-agent rotate-master-key --env NEW_MASTER_KEY` 读取 `PA_CONFIG` 指向的配置。当前名和新名对应的环境变量都要已设置，并且至少 16 个字符。命令只改配置里的环境变量名，并写一条审计。明文不进配置和数据库。改完后重启进程。

## Worker

`personal-agent-worker` 用 `--brain`、`--pairing` 和 `--root` 连接。可选 `--shell-allow`、`--dir-allow`、`--host-allow` 和 `--op-allow`，都是逗号分隔。目录前缀相对工作目录。主机列表限制浏览器。操作列表可以是 `echo`、`read`、`list`、`write`、`shell`、`browser`。留空表示沿用原来的工作目录、命令允许列表和网络检查。

## Docker

可以以后再加。运行不能依赖 Docker。
