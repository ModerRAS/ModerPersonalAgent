//! 把 Outbox 发到外部 HTTP。连接失败可以再试；发出后失去响应则标为 unknown，不再试。

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::time::Duration;

use personal_agent_common::{hmac_sha256_hex, new_id, AppError};
use personal_agent_database::repo::{enqueue_outbox, finish_outbox, OutboxRecord};
use serde_json::{json, Value};

use crate::AgentRuntime;

const MAX_HTTP_ATTEMPTS: i64 = 3;

impl AgentRuntime {
    pub async fn enqueue_http_delivery(
        &self,
        url: &str,
        secret_ref: &str,
        body: &Value,
    ) -> Result<OutboxRecord, AppError> {
        let url = check_http_target(url, self.config.http_allow_loopback).await?;
        let secret_ref = secret_ref.trim();
        if !secret_ref.is_empty()
            && !secret_ref
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
        {
            return Err(AppError::Validation {
                message: "secret_ref 只能包含字母、数字和下划线".into(),
            });
        }
        let payload = json!({
            "url": url,
            "secret_ref": secret_ref,
            "body": body,
        })
        .to_string();
        if payload.len() > self.config.max_event_payload_bytes {
            return Err(AppError::Validation {
                message: "HTTP 正文超过上限".into(),
            });
        }
        let record = enqueue_outbox(
            &self.db,
            "http.delivery",
            "http_delivery",
            new_id(),
            &payload,
            self.now_ms(),
        )
        .await?;
        self.dispatch_outbox().await?;
        personal_agent_database::repo::get_outbox(&self.db, record.id).await
    }

    pub(crate) async fn deliver_http(&self, item: OutboxRecord) -> Result<(), AppError> {
        let payload: Value = serde_json::from_str(&item.payload_json).unwrap_or_else(|_| json!({}));
        let url = payload.get("url").and_then(Value::as_str).unwrap_or("");
        let secret_ref = payload
            .get("secret_ref")
            .and_then(Value::as_str)
            .unwrap_or("");
        let body = payload.get("body").cloned().unwrap_or(Value::Null);
        let checked = match check_http_target(url, self.config.http_allow_loopback).await {
            Ok(url) => url,
            Err(err) => {
                finish_outbox(
                    &self.db,
                    item.id,
                    "failed",
                    None,
                    Some(err.to_string()),
                    self.now_ms(),
                )
                .await?;
                return Ok(());
            }
        };
        let bytes = serde_json::to_vec(&body).unwrap_or_else(|_| b"null".to_vec());
        let mut request = reqwest::Client::builder()
            .timeout(Duration::from_millis(self.config.http_timeout_ms.max(1)))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| AppError::Internal {
                message: "无法创建 HTTP 客户端".into(),
            })?
            .post(&checked)
            .header("content-type", "application/json")
            .body(bytes.clone());
        if !secret_ref.is_empty() {
            let secret = match personal_agent_database::repo::read_secret_value(secret_ref) {
                Ok(value) => value,
                Err(_) => {
                    finish_outbox(
                        &self.db,
                        item.id,
                        "failed",
                        None,
                        Some(format!("环境变量 {secret_ref} 没有值")),
                        self.now_ms(),
                    )
                    .await?;
                    return Ok(());
                }
            };
            let signature = hmac_sha256_hex(secret.as_bytes(), &bytes);
            request = request.header("x-personal-agent-signature", format!("sha256={signature}"));
        }
        match request.send().await {
            Ok(response) if response.status().is_success() => {
                finish_outbox(&self.db, item.id, "delivered", None, None, self.now_ms()).await?;
            }
            Ok(response) => {
                let status = response.status();
                let outcome = if status.is_client_error() {
                    "failed"
                } else {
                    "unknown"
                };
                finish_outbox(
                    &self.db,
                    item.id,
                    "failed",
                    None,
                    Some(format!("{outcome}: HTTP {status}")),
                    self.now_ms(),
                )
                .await?;
            }
            Err(err) if err.is_connect() && item.attempts < MAX_HTTP_ATTEMPTS => {
                finish_outbox(
                    &self.db,
                    item.id,
                    "pending",
                    None,
                    Some("连接失败，稍后重试".into()),
                    self.now_ms().saturating_add(200),
                )
                .await?;
            }
            Err(err) if err.is_connect() => {
                finish_outbox(
                    &self.db,
                    item.id,
                    "failed",
                    None,
                    Some("连接失败".into()),
                    self.now_ms(),
                )
                .await?;
            }
            Err(_) => {
                finish_outbox(
                    &self.db,
                    item.id,
                    "failed",
                    None,
                    Some("unknown: 请求发出后没有确认响应".into()),
                    self.now_ms(),
                )
                .await?;
            }
        }
        Ok(())
    }
}

pub async fn check_http_target(url: &str, allow_loopback: bool) -> Result<String, AppError> {
    let parsed = reqwest::Url::parse(url).map_err(|_| AppError::Validation {
        message: "HTTP 地址无效".into(),
    })?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(AppError::Validation {
            message: "HTTP 地址不能包含用户信息".into(),
        });
    }
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(AppError::Validation {
            message: "HTTP 地址只支持 http 和 https".into(),
        });
    }
    let host = parsed.host_str().ok_or_else(|| AppError::Validation {
        message: "HTTP 地址缺少主机".into(),
    })?;
    if let Ok(ip) = host.parse::<IpAddr>() {
        if blocked_ip(ip, allow_loopback) {
            return Err(AppError::Validation {
                message: "HTTP 地址指向不允许的网络".into(),
            });
        }
    }
    let port = parsed.port_or_known_default().unwrap_or(80);
    let addresses =
        tokio::net::lookup_host((host, port))
            .await
            .map_err(|_| AppError::Validation {
                message: "HTTP 地址无法解析".into(),
            })?;
    let mut saw = false;
    for address in addresses {
        saw = true;
        if blocked_ip(address.ip(), allow_loopback) {
            return Err(AppError::Validation {
                message: "HTTP 地址指向不允许的网络".into(),
            });
        }
    }
    if !saw {
        return Err(AppError::Validation {
            message: "HTTP 地址无法解析".into(),
        });
    }
    Ok(parsed.to_string())
}

fn blocked_ip(ip: IpAddr, allow_loopback: bool) -> bool {
    match ip {
        IpAddr::V4(ip) => blocked_v4(ip, allow_loopback),
        IpAddr::V6(ip) => {
            if let Some(v4) = ip.to_ipv4_mapped() {
                return blocked_v4(v4, allow_loopback);
            }
            if allow_loopback && ip.is_loopback() {
                return false;
            }
            ip.is_loopback()
                || ip.is_unspecified()
                || is_unique_local(ip)
                || matches!(ip.segments()[0] & 0xffc0, 0xfe80)
        }
    }
}

fn blocked_v4(ip: Ipv4Addr, allow_loopback: bool) -> bool {
    if allow_loopback && ip.is_loopback() {
        return false;
    }
    ip.is_private()
        || ip.is_loopback()
        || ip.is_link_local()
        || ip.is_broadcast()
        || ip.is_documentation()
        || ip.is_unspecified()
        || ip.octets()[0] == 0
        || is_cgnat(ip)
        || ip.octets()[0] >= 224
}

fn is_cgnat(ip: Ipv4Addr) -> bool {
    let [a, b, _, _] = ip.octets();
    a == 100 && (64..=127).contains(&b)
}

fn is_unique_local(ip: Ipv6Addr) -> bool {
    (ip.segments()[0] & 0xfe00) == 0xfc00
}
