//! Webhook 负责尽快投递。Reconciliation 补上漏掉的 Outbox、未处理事件和到期调度。
//! 已经标成 unknown 的执行、工具和 Worker 任务保持原状，不自动再做一次。

use personal_agent_common::AppError;
use personal_agent_database::repo::{
    append_audit, count_unknown_side_effects, enqueue_outbox, list_deliveries_missing_outbox,
    NewAudit,
};
use serde::Serialize;
use serde_json::json;

use crate::AgentRuntime;

#[derive(Debug, Clone, Serialize)]
pub struct ReconciliationReport {
    pub events_recovered: usize,
    pub outbox_claimed: usize,
    pub schedules_fired: usize,
    pub deliveries_repaired: usize,
    pub unknown_left_alone: usize,
}

impl AgentRuntime {
    pub async fn reconcile(&self) -> Result<ReconciliationReport, AppError> {
        let unknown_left_alone = count_unknown_side_effects(&self.db).await? as usize;
        let missing = list_deliveries_missing_outbox(&self.db).await?;
        let mut deliveries_repaired = 0;
        for delivery in missing {
            enqueue_outbox(
                &self.db,
                "trigger.dispatched",
                "trigger_delivery",
                delivery.id,
                &json!({
                    "event_id": delivery.event_id,
                    "trigger_id": delivery.trigger_id,
                    "delivery_id": delivery.id,
                })
                .to_string(),
                self.now_ms(),
            )
            .await?;
            deliveries_repaired += 1;
        }
        let outbox_claimed = self.drain_outbox().await?;
        let events_recovered = self.recover_events().await?;
        let schedules_fired = self.tick_schedules().await?;
        let report = ReconciliationReport {
            events_recovered,
            outbox_claimed,
            schedules_fired,
            deliveries_repaired,
            unknown_left_alone,
        };
        if events_recovered > 0
            || outbox_claimed > 0
            || schedules_fired > 0
            || deliveries_repaired > 0
        {
            append_audit(
                &self.db,
                NewAudit {
                    actor_type: "system".into(),
                    actor_id: "reconciliation".into(),
                    action: "reconciliation.run".into(),
                    resource_type: "reconciliation".into(),
                    resource_id: "sweep".into(),
                    details_json: json!({
                        "events_recovered": events_recovered,
                        "outbox_claimed": outbox_claimed,
                        "schedules_fired": schedules_fired,
                        "deliveries_repaired": deliveries_repaired,
                        "unknown_left_alone": unknown_left_alone,
                    })
                    .to_string(),
                    created_at: self.now_ms(),
                },
            )
            .await?;
        }
        Ok(report)
    }
}
