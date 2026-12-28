//! 事件先落库再投递。外部 ID 相同就返回原记录，不另开一次执行。
//! Webhook 签名不通过时不写事件。密钥只从环境变量名读取，不写入日志。

use personal_agent_common::{
    hex_signatures_match, hmac_sha256_hex, sha256_hex, AgentStatus, AppError, RunStatus, Uuid,
};
use personal_agent_database::repo::{
    claim_outbox, enqueue_outbox, find_active_subscription, find_thread_by_delivery, finish_outbox,
    get_agent, get_event, get_trigger, insert_delivery, insert_event, insert_subscription,
    insert_thread, insert_trigger, list_deliveries, list_enabled_triggers, list_events_by_status,
    list_runs, requeue_outbox, set_delivery_status, set_event_status, DeliveryRecord, EventRecord,
    NewEvent, NewSubscription, NewThread, NewTrigger, OutboxRecord, SubscriptionRecord,
    TriggerRecord,
};
use serde::Serialize;
use serde_json::{json, Value};

use crate::{AgentRuntime, HandleMessage, RunOutcome};

const MAX_TEMPLATE_CHARS: usize = 8_000;
const OUTBOX_LEASE_MS: i64 = 30_000;
const OUTBOX_RETRY_MS: i64 = 1_000;
const OUTBOX_ATTEMPTS: i64 = 3;

#[derive(Debug, Clone)]
pub struct EventSpec {
    pub source_type: String,
    pub source_name: String,
    pub event_type: String,
    pub external_event_id: Option<String>,
    pub payload_json: String,
}

#[derive(Debug, Clone)]
pub struct TriggerSpec {
    pub name: String,
    pub trigger_type: String,
    pub target_agent_id: Uuid,
    pub rule_json: String,
    pub task_template_json: String,
    pub approval_policy: String,
}

#[derive(Debug, Clone)]
pub struct SubscriptionSpec {
    pub provider: String,
    pub external_resource: String,
    pub secret_ref: String,
    pub trigger_id: Option<Uuid>,
}

#[derive(Debug, Clone)]
pub struct WebhookRequest {
    pub source_name: String,
    pub body: Vec<u8>,
    pub signature: Option<String>,
    pub event_type: Option<String>,
    pub external_event_id: Option<String>,
    pub provider: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct EventIngestView {
    pub event: EventRecord,
    pub deliveries: Vec<DeliveryRecord>,
    pub runs: Vec<personal_agent_database::repo::RunRecord>,
    pub replayed: bool,
}

impl AgentRuntime {
    pub async fn create_trigger(&self, spec: TriggerSpec) -> Result<TriggerRecord, AppError> {
        let name = spec.name.trim().to_string();
        if name.is_empty() {
            return Err(AppError::Validation {
                message: "触发器名称不能为空".into(),
            });
        }
        if !matches!(spec.trigger_type.as_str(), "event" | "schedule" | "webhook") {
            return Err(AppError::Validation {
                message: "trigger_type 只能是 event、schedule 或 webhook".into(),
            });
        }
        validate_rule(&spec.rule_json)?;
        if spec.task_template_json.trim().is_empty() {
            return Err(AppError::Validation {
                message: "任务模板不能为空".into(),
            });
        }
        serde_json::from_str::<Value>(&spec.task_template_json).map_err(|_| {
            AppError::Validation {
                message: "任务模板必须是 JSON".into(),
            }
        })?;
        let policy = if spec.approval_policy.trim().is_empty() {
            "none".to_string()
        } else {
            spec.approval_policy
        };
        insert_trigger(
            &self.db,
            NewTrigger {
                name,
                trigger_type: spec.trigger_type,
                target_agent_id: Some(spec.target_agent_id),
                rule_json: spec.rule_json,
                task_template_json: spec.task_template_json,
                approval_policy: policy,
                now_ms: self.now_ms(),
            },
        )
        .await
    }

    pub async fn create_subscription(
        &self,
        spec: SubscriptionSpec,
    ) -> Result<SubscriptionRecord, AppError> {
        if !matches!(spec.provider.as_str(), "github" | "webhook") {
            return Err(AppError::Validation {
                message: "订阅提供方只能是 github 或 webhook".into(),
            });
        }
        if spec.external_resource.trim().is_empty() {
            return Err(AppError::Validation {
                message: "订阅资源不能为空".into(),
            });
        }
        insert_subscription(
            &self.db,
            NewSubscription {
                trigger_id: spec.trigger_id,
                provider: spec.provider,
                external_resource: spec.external_resource,
                secret_ref: spec.secret_ref,
                now_ms: self.now_ms(),
            },
        )
        .await
    }

    pub async fn ingest_event(&self, spec: EventSpec) -> Result<EventIngestView, AppError> {
        if spec.payload_json.len() > self.config.max_event_payload_bytes {
            return Err(AppError::Validation {
                message: "事件载荷超过大小上限".into(),
            });
        }
        serde_json::from_str::<Value>(&spec.payload_json).map_err(|_| AppError::Validation {
            message: "事件载荷必须是 JSON".into(),
        })?;
        let now = self.now_ms();
        let external = spec
            .external_event_id
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string);
        let dedup_since = if external.is_some() {
            None
        } else {
            Some(now.saturating_sub(self.config.event_dedup_window_ms))
        };
        let (event, created) = insert_event(
            &self.db,
            NewEvent {
                source_type: spec.source_type,
                source_name: spec.source_name,
                event_type: spec.event_type,
                external_event_id: external,
                payload_json: spec.payload_json.clone(),
                payload_hash: sha256_hex(spec.payload_json.as_bytes()),
                received_at: now,
                dedup_since_ms: dedup_since,
            },
        )
        .await?;
        if !created && matches!(event.status.as_str(), "processed" | "ignored" | "failed") {
            let mut view = self.event_view(event).await?;
            view.replayed = true;
            return Ok(view);
        }
        let mut view = self.dispatch_event(event.id).await?;
        view.replayed = !created;
        Ok(view)
    }

    pub async fn accept_webhook(
        &self,
        request: WebhookRequest,
    ) -> Result<EventIngestView, AppError> {
        let subscription =
            find_active_subscription(&self.db, &request.provider, request.source_name.trim())
                .await?
                .ok_or_else(|| AppError::NotFound {
                    resource: "订阅",
                    id: request.source_name.clone(),
                })?;
        verify_signature(
            &subscription.secret_ref,
            &request.body,
            request.signature.as_deref(),
        )?;
        let payload_json = serde_json::from_slice::<Value>(&request.body)
            .map(|value| value.to_string())
            .map_err(|_| AppError::Validation {
                message: "Webhook 正文必须是 JSON".into(),
            })?;
        let event_type = request
            .event_type
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| "webhook".into());
        self.ingest_event(EventSpec {
            source_type: request.provider,
            source_name: request.source_name,
            event_type,
            external_event_id: request.external_event_id,
            payload_json,
        })
        .await
    }

    pub async fn read_event(&self, event_id: Uuid) -> Result<EventIngestView, AppError> {
        let event = get_event(&self.db, event_id).await?;
        self.event_view(event).await
    }

    pub async fn dispatch_event(&self, event_id: Uuid) -> Result<EventIngestView, AppError> {
        let event = get_event(&self.db, event_id).await?;
        if matches!(event.status.as_str(), "processed" | "ignored" | "failed") {
            return self.event_view(event).await;
        }
        if list_deliveries(&self.db, event.id).await?.is_empty() {
            self.match_triggers(&event).await?;
        }
        self.drain_outbox().await?;
        let event = self.finalize_event(event_id).await?;
        self.event_view(event).await
    }

    pub async fn recover_events(&self) -> Result<usize, AppError> {
        let pending = list_events_by_status(&self.db, &["received", "processing"]).await?;
        let count = pending.len();
        for event in pending {
            self.dispatch_event(event.id).await?;
        }
        Ok(count)
    }

    async fn match_triggers(&self, event: &EventRecord) -> Result<(), AppError> {
        let triggers = list_enabled_triggers(&self.db).await?;
        let mut matched = 0;
        for trigger in triggers {
            if !rule_matches(&trigger.rule_json, event) {
                continue;
            }
            matched += 1;
            if trigger.approval_policy == "required" {
                insert_delivery(
                    &self.db,
                    event.id,
                    trigger.id,
                    "skipped",
                    self.now_ms(),
                    Some(json!({ "code": "APPROVAL_REQUIRED" }).to_string()),
                )
                .await?;
                continue;
            }
            let Some(agent_id) = trigger.target_agent_id else {
                insert_delivery(
                    &self.db,
                    event.id,
                    trigger.id,
                    "failed",
                    self.now_ms(),
                    Some(
                        json!({ "code": "VALIDATION_ERROR", "message": "触发器没有目标 Agent" })
                            .to_string(),
                    ),
                )
                .await?;
                continue;
            };
            if get_agent(&self.db, agent_id).await?.status != AgentStatus::Active {
                insert_delivery(
                    &self.db,
                    event.id,
                    trigger.id,
                    "failed",
                    self.now_ms(),
                    Some(json!({ "code": "CONFLICT", "message": "目标 Agent 未启用" }).to_string()),
                )
                .await?;
                continue;
            }
            let delivery = match insert_delivery(
                &self.db,
                event.id,
                trigger.id,
                "matched",
                self.now_ms(),
                None,
            )
            .await
            {
                Ok(delivery) => delivery,
                Err(AppError::Conflict { .. }) => continue,
                Err(err) => return Err(err),
            };
            enqueue_outbox(
                &self.db,
                "trigger.dispatched",
                "trigger_delivery",
                delivery.id,
                &json!({
                    "event_id": event.id,
                    "trigger_id": trigger.id,
                    "delivery_id": delivery.id,
                })
                .to_string(),
                self.now_ms(),
            )
            .await?;
        }
        let status = if matched == 0 {
            "ignored"
        } else {
            "processing"
        };
        let processed_at = if matched == 0 {
            Some(self.now_ms())
        } else {
            None
        };
        set_event_status(&self.db, event.id, status, processed_at, None).await?;
        Ok(())
    }

    pub async fn dispatch_outbox(&self) -> Result<(), AppError> {
        self.drain_outbox().await.map(|_| ())
    }

    pub(crate) async fn drain_outbox(&self) -> Result<usize, AppError> {
        let claimed = claim_outbox(&self.db, self.now_ms(), OUTBOX_LEASE_MS, 16).await?;
        let count = claimed.len();
        for item in claimed {
            match item.event_type.as_str() {
                "trigger.dispatched" => self.deliver_outbox(item).await?,
                "http.delivery" => self.deliver_http(item).await?,
                _ => {
                    finish_outbox(
                        &self.db,
                        item.id,
                        "failed",
                        None,
                        Some("不支持的 outbox 类型".into()),
                        self.now_ms(),
                    )
                    .await?;
                }
            }
        }
        Ok(count)
    }

    async fn deliver_outbox(&self, item: OutboxRecord) -> Result<(), AppError> {
        let payload: Value = serde_json::from_str(&item.payload_json).unwrap_or_else(|_| json!({}));
        let delivery_id = match payload
            .get("delivery_id")
            .and_then(|value| value.as_str())
            .and_then(|value| Uuid::parse_str(value).ok())
        {
            Some(id) => id,
            None => {
                finish_outbox(
                    &self.db,
                    item.id,
                    "failed",
                    None,
                    Some("投递 ID 无效".into()),
                    self.now_ms(),
                )
                .await?;
                return Ok(());
            }
        };
        if let Some(thread) = find_thread_by_delivery(&self.db, delivery_id).await? {
            self.settle_existing_delivery(&item, delivery_id, thread.id)
                .await?;
            return Ok(());
        }
        match self.start_delivery(&payload, delivery_id).await {
            Ok(outcome) => self.settle_started(&item, delivery_id, outcome).await,
            Err(err) => {
                self.retry_or_fail(&item, delivery_id, &err.to_string())
                    .await
            }
        }
    }

    async fn settle_existing_delivery(
        &self,
        item: &OutboxRecord,
        delivery_id: Uuid,
        thread_id: Uuid,
    ) -> Result<(), AppError> {
        let runs = list_runs(&self.db, Some(thread_id), 1, 0).await?;
        let Some(run) = runs.first() else {
            set_delivery_status(
                &self.db,
                delivery_id,
                "failed",
                Some(json!({ "code": "INTERNAL", "message": "对话已存在但没有执行" }).to_string()),
            )
            .await?;
            finish_outbox(
                &self.db,
                item.id,
                "failed",
                None,
                Some("对话已存在但没有执行".into()),
                self.now_ms(),
            )
            .await?;
            return Ok(());
        };
        match run.status {
            RunStatus::Succeeded => {
                set_delivery_status(&self.db, delivery_id, "succeeded", None).await?;
                self.finish_delivered(item, delivery_id, run.id).await
            }
            RunStatus::Failed | RunStatus::Cancelled => {
                set_delivery_status(
                    &self.db,
                    delivery_id,
                    "failed",
                    Some(json!({ "code": run.status.as_str() }).to_string()),
                )
                .await?;
                self.finish_delivered(item, delivery_id, run.id).await
            }
            RunStatus::Unknown => {
                set_delivery_status(
                    &self.db,
                    delivery_id,
                    "failed",
                    Some(json!({ "code": "UNKNOWN_SIDE_EFFECT" }).to_string()),
                )
                .await?;
                finish_outbox(
                    &self.db,
                    item.id,
                    "failed",
                    None,
                    Some("执行结果未知，不自动重试".into()),
                    self.now_ms(),
                )
                .await?;
                Ok(())
            }
            _ => {
                requeue_outbox(
                    &self.db,
                    item.id,
                    self.now_ms().saturating_add(OUTBOX_RETRY_MS),
                )
                .await?;
                Ok(())
            }
        }
    }

    async fn start_delivery(
        &self,
        payload: &Value,
        delivery_id: Uuid,
    ) -> Result<RunOutcome, AppError> {
        let event_id = payload
            .get("event_id")
            .and_then(|value| value.as_str())
            .and_then(|value| Uuid::parse_str(value).ok())
            .ok_or_else(|| AppError::Validation {
                message: "事件 ID 无效".into(),
            })?;
        let trigger_id = payload
            .get("trigger_id")
            .and_then(|value| value.as_str())
            .and_then(|value| Uuid::parse_str(value).ok())
            .ok_or_else(|| AppError::Validation {
                message: "触发器 ID 无效".into(),
            })?;
        let event = get_event(&self.db, event_id).await?;
        let trigger = get_trigger(&self.db, trigger_id).await?;
        let agent_id = trigger
            .target_agent_id
            .ok_or_else(|| AppError::Validation {
                message: "触发器没有目标 Agent".into(),
            })?;
        let agent = get_agent(&self.db, agent_id).await?;
        if agent.status != AgentStatus::Active {
            return Err(AppError::Conflict {
                message: "目标 Agent 未启用".into(),
            });
        }
        let now = self.now_ms();
        let thread = insert_thread(
            &self.db,
            NewThread {
                owner_agent_id: agent.id,
                user_id: None,
                title: format!("事件 {}", event.event_type)
                    .chars()
                    .take(80)
                    .collect(),
                visibility: "private".into(),
                metadata_json: json!({
                    "purpose": "event",
                    "event_id": event.id,
                    "delivery_id": delivery_id,
                })
                .to_string(),
                now_ms: now,
            },
        )
        .await?;
        let content = render_template(&trigger.task_template_json, &event);
        self.handle_user_message(HandleMessage {
            thread_id: thread.id,
            content,
            on_delta: None,
            task_id: None,
            task_step_id: None,
        })
        .await
    }

    async fn settle_started(
        &self,
        item: &OutboxRecord,
        delivery_id: Uuid,
        outcome: RunOutcome,
    ) -> Result<(), AppError> {
        match outcome.run.status {
            RunStatus::Succeeded => {
                set_delivery_status(&self.db, delivery_id, "succeeded", None).await?;
                self.finish_delivered(item, delivery_id, outcome.run.id)
                    .await
            }
            RunStatus::Unknown => {
                set_delivery_status(
                    &self.db,
                    delivery_id,
                    "failed",
                    Some(json!({ "code": "UNKNOWN_SIDE_EFFECT" }).to_string()),
                )
                .await?;
                finish_outbox(
                    &self.db,
                    item.id,
                    "failed",
                    None,
                    Some("执行结果未知，不自动重试".into()),
                    self.now_ms(),
                )
                .await?;
                Ok(())
            }
            RunStatus::Failed | RunStatus::Cancelled => {
                set_delivery_status(
                    &self.db,
                    delivery_id,
                    "failed",
                    Some(json!({ "code": outcome.run.status.as_str() }).to_string()),
                )
                .await?;
                self.finish_delivered(item, delivery_id, outcome.run.id)
                    .await
            }
            _ => {
                set_delivery_status(&self.db, delivery_id, "dispatched", None).await?;
                requeue_outbox(
                    &self.db,
                    item.id,
                    self.now_ms().saturating_add(OUTBOX_RETRY_MS),
                )
                .await?;
                Ok(())
            }
        }
    }

    async fn finish_delivered(
        &self,
        item: &OutboxRecord,
        delivery_id: Uuid,
        run_id: Uuid,
    ) -> Result<(), AppError> {
        let mut payload: Value =
            serde_json::from_str(&item.payload_json).unwrap_or_else(|_| json!({}));
        if let Some(object) = payload.as_object_mut() {
            object.insert("run_id".into(), json!(run_id));
            object.insert("delivery_id".into(), json!(delivery_id));
        }
        finish_outbox(
            &self.db,
            item.id,
            "delivered",
            Some(payload.to_string()),
            None,
            self.now_ms(),
        )
        .await?;
        Ok(())
    }

    async fn retry_or_fail(
        &self,
        item: &OutboxRecord,
        delivery_id: Uuid,
        message: &str,
    ) -> Result<(), AppError> {
        if item.attempts >= OUTBOX_ATTEMPTS {
            set_delivery_status(
                &self.db,
                delivery_id,
                "failed",
                Some(json!({ "code": "INTERNAL", "message": message }).to_string()),
            )
            .await?;
            finish_outbox(
                &self.db,
                item.id,
                "failed",
                None,
                Some(message.to_string()),
                self.now_ms(),
            )
            .await?;
        } else {
            finish_outbox(
                &self.db,
                item.id,
                "pending",
                None,
                Some(message.to_string()),
                self.now_ms().saturating_add(OUTBOX_RETRY_MS),
            )
            .await?;
        }
        Ok(())
    }

    async fn finalize_event(&self, event_id: Uuid) -> Result<EventRecord, AppError> {
        let event = get_event(&self.db, event_id).await?;
        if matches!(event.status.as_str(), "processed" | "ignored" | "failed") {
            return Ok(event);
        }
        let deliveries = list_deliveries(&self.db, event_id).await?;
        let status = if deliveries.is_empty() {
            "ignored"
        } else if deliveries
            .iter()
            .any(|delivery| matches!(delivery.status.as_str(), "matched" | "dispatched"))
        {
            "processing"
        } else if deliveries
            .iter()
            .any(|delivery| delivery.status == "failed")
        {
            "failed"
        } else {
            "processed"
        };
        let processed_at = if status == "processing" {
            None
        } else {
            Some(self.now_ms())
        };
        set_event_status(&self.db, event_id, status, processed_at, None).await
    }

    async fn event_view(&self, event: EventRecord) -> Result<EventIngestView, AppError> {
        let deliveries = list_deliveries(&self.db, event.id).await?;
        let mut runs = Vec::new();
        for delivery in &deliveries {
            if let Some(thread) = find_thread_by_delivery(&self.db, delivery.id).await? {
                if let Some(run) = list_runs(&self.db, Some(thread.id), 1, 0)
                    .await?
                    .into_iter()
                    .next()
                {
                    runs.push(run);
                }
            }
        }
        Ok(EventIngestView {
            event,
            deliveries,
            runs,
            replayed: false,
        })
    }
}

/// Verify `sha256=<hex>` HMAC signature. The lowercase `sha256=` prefix is mandatory;
/// surrounding whitespace, raw hex and other schemes are rejected. The hex digest
/// remains case-insensitive and is compared in constant time.
fn verify_signature(
    secret_ref: &str,
    body: &[u8],
    signature: Option<&str>,
) -> Result<(), AppError> {
    let mismatch = || AppError::Permission {
        message: format!("签名与环境变量 {secret_ref} 不一致"),
    };
    let secret = personal_agent_database::repo::read_secret_value(secret_ref).map_err(|_| {
        AppError::Permission {
            message: format!("环境变量 {secret_ref} 未设置"),
        }
    })?;
    let hex_value = signature
        .and_then(|provided| provided.strip_prefix("sha256="))
        .ok_or_else(mismatch)?
        .to_ascii_lowercase();
    let actual = hmac_sha256_hex(secret.as_bytes(), body);
    if hex_value.len() != actual.len() || !hex_signatures_match(&actual, &hex_value) {
        return Err(mismatch());
    }
    Ok(())
}

fn validate_rule(rule_json: &str) -> Result<(), AppError> {
    let rule: Value = serde_json::from_str(rule_json).map_err(|_| AppError::Validation {
        message: "触发规则必须是 JSON".into(),
    })?;
    let Some(object) = rule.as_object() else {
        return Err(AppError::Validation {
            message: "触发规则必须是对象".into(),
        });
    };
    if object.is_empty() {
        return Err(AppError::Validation {
            message: "触发规则至少要有一个条件".into(),
        });
    }
    for key in object.keys() {
        let known = matches!(key.as_str(), "source_type" | "source_name" | "event_type")
            || key.starts_with("payload.");
        if !known || key == "payload." {
            return Err(AppError::Validation {
                message: format!("触发规则不认识字段 {key}"),
            });
        }
    }
    Ok(())
}

fn rule_matches(rule_json: &str, event: &EventRecord) -> bool {
    let Ok(rule) = serde_json::from_str::<Value>(rule_json) else {
        return false;
    };
    let Some(object) = rule.as_object() else {
        return false;
    };
    if object.is_empty() {
        return false;
    }
    let payload: Value = serde_json::from_str(&event.payload_json).unwrap_or(Value::Null);
    for (key, expected) in object {
        let actual = if let Some(field) = key.strip_prefix("payload.") {
            if field.is_empty() {
                return false;
            }
            payload.get(field).cloned().unwrap_or(Value::Null)
        } else {
            match key.as_str() {
                "source_type" => Value::String(event.source_type.clone()),
                "source_name" => Value::String(event.source_name.clone()),
                "event_type" => Value::String(event.event_type.clone()),
                _ => return false,
            }
        };
        if &actual != expected {
            return false;
        }
    }
    true
}

fn render_template(template_json: &str, event: &EventRecord) -> String {
    let template: Value = serde_json::from_str(template_json).unwrap_or_else(|_| json!({}));
    let content = template
        .get("content")
        .and_then(Value::as_str)
        .unwrap_or("事件 {{event_type}} 来自 {{source_name}}：{{payload}}");
    let rendered = content
        .replace("{{event_type}}", &event.event_type)
        .replace("{{source_name}}", &event.source_name)
        .replace("{{source_type}}", &event.source_type)
        .replace("{{event_id}}", &event.id.to_string())
        .replace("{{payload}}", &event.payload_json);
    rendered.chars().take(MAX_TEMPLATE_CHARS).collect()
}
