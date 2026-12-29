# V2 单操作员生产安全边界与验收

本文是 Personal Agent V2 首版生产部署的单操作员安全口径、已知边界与验收清单。实现细节见
[`crates/v2-api/README.md`](../crates/v2-api/README.md) 与
[`deploy/v2/README.md`](../deploy/v2/README.md)。

## 1. 已确认的产品边界

* **单操作员、单身份、全权限**：部署只配置一个操作员密码（`PA_V2_AUTH_PASSWORD` + `PA_V2_AUTH_OPERATOR`）或一个静态 Token（`PA_V2_API_TOKEN`）；不存在用户表、角色、租户、权限分组或按操作员隔离的数据。任何持有该密码/Token 的客户端都拥有同一个控制面全部权限。
* **不实现**：多用户、RBAC、租户隔离、密码找回/自助改密、独立审计表、细粒度 API 权限。
* **数据边界**：V2 首版为干净启动，不迁移 V1 的 SQLite 消息/审批/预算数据；V1 仍保留原入口，二者通过各自运行时使用。
* **控制台提示**：V2 模式在页面 header 固定显示“单操作员模式 · 单一密码/Token 拥有全部权限”；V1 模式不显示。

## 2. 认证模式与安全不变量

| 配置 | 受保护 `/v2/*` 的认证 | 适用场景 |
| --- | --- | --- |
| 未配置 Token 与密码 | 开放（仅 loopback 默认绑定） | 本机开发；**禁止**用于公网生产 |
| `PA_V2_API_TOKEN` | `Authorization: Bearer <token>`，无 Cookie/CSRF | 脚本/机器调用或单操作员 API |
| `PA_V2_AUTH_PASSWORD`（+ `PA_V2_AUTH_OPERATOR`） | `pa_session` Cookie；写操作需 `X-CSRF-Token` | 浏览器控制台 |
| 两者都配置 | Bearer 或 Cookie 二选一，严格按请求头优先 | 控制台 + 自动化并存 |

安全不变量（已由 `crates/v2-api` 测试覆盖）：

* 非 loopback 绑定要求至少配置一种认证；`PA_V2_AUTH_PASSWORD` 空/过短、`PA_V2_AUTH_OPERATOR` 空白或超长在启动时拒绝。
* `POST /v2/session` 是唯一公开的 `/v2/*` 路由（4 KB 请求体上限）；密码/Token 不写入日志或响应。
* 会话与 CSRF Token 均由 OS CSPRNG 生成（32 字节 hex）；Cookie 为 `HttpOnly`/`SameSite=Strict`，HTTPS 下加 `Secure`；`X-CSRF-Token` 以常量时间比较。
* 所有未认证 `/v2/*`（含 SSE）在进入 handler/actor 前返回 JSON `401`；Cookie 写请求缺少/错误 CSRF 返回 `403` 且不产生状态变更。
* 登录失败限流为进程内全局滑动窗口（8 次/60 秒，重启清零，不按 IP/代理头区分）；它**不是**分布式防爆破，公网应额外在网络/WAF 层限速。
* 会话有 TTL（默认 12 小时）、可在退出时撤销；静态 Token 无过期/吊销接口，需通过更换环境变量并重启服务轮换。
* 不启用 CORS；安全头包含 CSP、`X-Content-Type-Options: nosniff`、`X-Frame-Options: DENY`、`Referrer-Policy: no-referrer`、`Permissions-Policy`。

## 3. 生产部署网络与主机边界

* **HTTP 入口只经 Caddy TLS 反代**：Compose 中 `brain` 只监听内部 8080，不把 8080 发布到公网；Caddy 负责 80/443、自动 HTTPS 与 SSE 刷新。
* **gRPC 50071 跨互联网必须是 TLS**：`service.env` 配置 `PA_V2_BRAIN_TLS_CERT_FILE`/`PA_V2_BRAIN_TLS_KEY_FILE`（可加 `PA_V2_BRAIN_CLIENT_CA_FILE` 做 mTLS）；不带 TLS 的 50071 只能本机/受信网络使用。
* **Worker 主动出站**：Worker 不需要入站端口，使用 `https://<Brain域名或IP>:50071`、`PA_V2_WORKER_TLS_CA_FILE`（私有 CA 时）和匹配的 `PA_V2_WORKER_TLS_DOMAIN` 连接；凭据文件 0600 原子持久化、重启复用，首次配对后从 `service.env` 移除一次性配对码。
* **秘密文件**：`prod.env`/`service.env`/`worker-tools.json`/证书私钥不属于仓库；工作流不会覆盖服务器上的这些文件。`service.env` 建议 0600，`service.env` 与私有 CA/私钥需让容器 UID 10002 可读（私钥 0600 并 chown）。

## 4. 验收清单（当前证据）

- [x] 单操作员认证配置/登录/退出/CSRF/限流/静态 Token 边界：`cargo test --offline -p personal-agent-v2-api --test auth`（18 tests）。
- [x] V2 控制台构建产物包含单操作员提示，且静态资源安全头完整：`cargo test --offline -p personal-agent-v2-api --lib web::tests`（2 tests，重建 dist 后）。
- [x] 生产 Compose 冒烟通过 Caddy TLS 检查 `/healthz`、未认证 `/v2/session` 401、登录 200、内嵌 Worker 网关 TLS + Worker CA 配对与 0600 凭据持久化：`v2-container-smoke` 作业（`scripts/smoke_v2_service.sh`）。
- [x] 部署资产静态校验覆盖 Compose/Caddy/env/Dockerfile/文档关键字段：`python scripts/verify_v2_deploy_assets.py`（483 checks）。
- [x] 工作区全量回归、fmt、Clippy 在 CI 四 job 通过（以 `docs/V2_STATUS.md` 最新轮次为准）。
- [ ] 真实 Linux 服务器的 DNS/80/443/证书、GitHub Environment `production` Secrets 与首次 `deploy-v2.yml` 联调（需运维提供 Secrets，见 deploy/v2 README 第 10 节）。
- [ ] 真实公网域的 Linux/Windows Worker 跨互联网连接与取消/恢复端到端验收（需公网主机+TLS 证书）。
- [ ] Worker 二进制代码签名（当前未签名；Windows SmartScreen 可能提示）。

## 5. 明确接受的残余风险

1. 单操作员模型下无法区分协作人员或限制部分操作；共享密码即共享全部权限。
2. 无密码找回/在线改密；改密通过更换 `PA_V2_AUTH_PASSWORD` 并重启服务完成。会话持久化在 Engine SQLite 的 `v2_operator_sessions` 表，改密或重启**不会**自动撤销已签发的旧会话；需点“退出”/等待 TTL，或在停服维护窗口清理该表（直接改库属运维操作）。
3. 无独立 V2 审计表；需要审计追踪时以部署平台日志、Caddy 访问日志和 Engine 持久运行记录为准。
4. 登录限流是进程内全局的，重启清零；公网额外限速/封禁由反向代理或防火墙承担。
5. Worker 配对码由 `service.env` 预置、单次消费且无内置 TTL/限流/吊销 API；必须高熵生成、限制文件权限、配对后移除并手工轮换凭据。
6. 产物/密钥/系统提示等 V1 控制面能力尚未在 V2 对齐，属于首版范围外或后续迭代；不影响现有线程/运行/审批控制面。

## 6. 运维检查建议

* 上线前：确认 `brain` 未发布 8080；`service.env` 中 `PA_V2_AUTH_PASSWORD`/`PA_V2_API_TOKEN` 未为空且高熵；`PA_V2_BRAIN_TLS_CERT_FILE` 与 `_KEY_FILE` 成对；`worker-tools.json` 权限/所有者正确。
* 生效后：验证 `https://<domain>/healthz` 返回 `runtime:"v2"`；未登录 `/v2/session` 返回 401；用正确密码登录可进入控制台且 header 显示单操作员模式；`50071` 用 `openssl s_client -connect <domain>:50071 -servername <domain>` 验证证书 SAN。
* 轮换：Worker 配对码首次成功后移除并重启；静态 Token 更换后重启；证书到期前通过 Caddy/证书文件更新。
