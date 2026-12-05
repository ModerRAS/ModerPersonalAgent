//! 持久化调度。到点后写入一条调度事件，再走事件入口。漏执行按 skip、fire_once 或 fire_all 处理。

use personal_agent_common::AppError;
use personal_agent_database::repo::{
    get_trigger, insert_occurrence, insert_scheduled_job, insert_trigger, list_due_jobs,
    update_scheduled_job, NewScheduledJob, NewTrigger, ScheduledJobRecord,
};
use serde::Serialize;
use serde_json::json;

use crate::events::EventSpec;
use crate::AgentRuntime;

pub const MAX_CATCHUP: usize = 8;

#[derive(Debug, Clone)]
pub struct ScheduleSpec {
    pub name: String,
    pub target_agent_id: personal_agent_common::Uuid,
    pub schedule_type: String,
    pub schedule_expression: String,
    pub timezone: String,
    pub misfire_policy: String,
    pub content: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct ScheduleView {
    pub job: ScheduledJobRecord,
    pub trigger_id: personal_agent_common::Uuid,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct FirePlan {
    fire: Vec<i64>,
    skip: Vec<i64>,
    next_run_at: Option<i64>,
    status: String,
}

impl AgentRuntime {
    pub async fn create_schedule(&self, spec: ScheduleSpec) -> Result<ScheduleView, AppError> {
        let name = spec.name.trim().to_string();
        if name.is_empty() || spec.content.trim().is_empty() {
            return Err(AppError::Validation {
                message: "调度名称和内容不能为空".into(),
            });
        }
        let offset = parse_offset_minutes(&spec.timezone)?;
        let now = self.now_ms();
        let next_run_at =
            initial_next_run(&spec.schedule_type, &spec.schedule_expression, offset, now)?;
        let trigger = insert_trigger(
            &self.db,
            NewTrigger {
                name: format!("schedule:{name}"),
                trigger_type: "schedule".into(),
                target_agent_id: Some(spec.target_agent_id),
                rule_json: json!({
                    "source_type": "scheduler",
                    "source_name": name,
                    "event_type": "tick",
                })
                .to_string(),
                task_template_json: json!({ "content": spec.content }).to_string(),
                approval_policy: "none".into(),
                now_ms: now,
            },
        )
        .await?;
        let job = insert_scheduled_job(
            &self.db,
            NewScheduledJob {
                trigger_id: trigger.id,
                schedule_type: spec.schedule_type,
                schedule_expression: spec.schedule_expression,
                timezone: spec.timezone,
                misfire_policy: spec.misfire_policy,
                next_run_at: Some(next_run_at),
                now_ms: now,
            },
        )
        .await?;
        Ok(ScheduleView {
            trigger_id: trigger.id,
            job,
        })
    }

    pub async fn tick_schedules(&self) -> Result<usize, AppError> {
        let now = self.now_ms();
        let jobs = list_due_jobs(&self.db, now).await?;
        let mut fired = 0;
        for job in jobs {
            fired += self.fire_job(job, now).await?;
        }
        Ok(fired)
    }

    async fn fire_job(&self, job: ScheduledJobRecord, now: i64) -> Result<usize, AppError> {
        let trigger = match job.trigger_id {
            Some(id) => get_trigger(&self.db, id).await?,
            None => return Ok(0),
        };
        let rule: serde_json::Value =
            serde_json::from_str(&trigger.rule_json).unwrap_or_else(|_| json!({}));
        let source_name = rule
            .get("source_name")
            .and_then(|value| value.as_str())
            .unwrap_or(trigger.name.as_str())
            .to_string();
        let offset = parse_offset_minutes(&job.timezone)?;
        let plan = plan_due(
            &job.schedule_type,
            &job.schedule_expression,
            &job.misfire_policy,
            offset,
            job.next_run_at.unwrap_or(now),
            now,
        )?;
        for slot in &plan.skip {
            insert_occurrence(&self.db, job.id, *slot, "skipped", now).await?;
        }
        for slot in &plan.fire {
            let view = self
                .ingest_event(EventSpec {
                    source_type: "scheduler".into(),
                    source_name: source_name.clone(),
                    event_type: "tick".into(),
                    external_event_id: Some(format!("{}:{slot}", job.id)),
                    payload_json: json!({
                        "job_id": job.id,
                        "scheduled_for": slot,
                    })
                    .to_string(),
                })
                .await?;
            let occurrence_status = if view.event.status == "failed" {
                "failed"
            } else {
                "fired"
            };
            insert_occurrence(&self.db, job.id, *slot, occurrence_status, now).await?;
        }
        update_scheduled_job(
            &self.db,
            job.id,
            &plan.status,
            plan.next_run_at,
            plan.fire.last().copied().or(plan.skip.last().copied()),
            now,
        )
        .await?;
        Ok(plan.fire.len())
    }
}

fn initial_next_run(
    schedule_type: &str,
    expression: &str,
    offset_minutes: i32,
    now: i64,
) -> Result<i64, AppError> {
    match schedule_type {
        "once" => parse_millis(expression),
        "interval" => {
            let step = parse_millis(expression)?;
            if step < 1_000 {
                return Err(AppError::Validation {
                    message: "间隔至少为 1000 毫秒".into(),
                });
            }
            Ok(now.saturating_add(step))
        }
        "cron" => {
            let (minute, hour) = parse_daily_cron(expression)?;
            Ok(next_daily_ms(now, hour, minute, offset_minutes))
        }
        _ => Err(AppError::Validation {
            message: "schedule_type 只能是 once、interval 或 cron".into(),
        }),
    }
}

fn plan_due(
    schedule_type: &str,
    expression: &str,
    policy: &str,
    offset_minutes: i32,
    next_run_at: i64,
    now: i64,
) -> Result<FirePlan, AppError> {
    if !matches!(policy, "skip" | "fire_once" | "fire_all") {
        return Err(AppError::Validation {
            message: "misfire_policy 只能是 skip、fire_once 或 fire_all".into(),
        });
    }
    match schedule_type {
        "once" => {
            let late = now > next_run_at;
            if policy == "skip" && late {
                Ok(FirePlan {
                    fire: Vec::new(),
                    skip: vec![next_run_at],
                    next_run_at: None,
                    status: "completed".into(),
                })
            } else {
                Ok(FirePlan {
                    fire: vec![next_run_at],
                    skip: Vec::new(),
                    next_run_at: None,
                    status: "completed".into(),
                })
            }
        }
        "interval" => {
            let step = parse_millis(expression)?;
            if step < 1_000 {
                return Err(AppError::Validation {
                    message: "间隔至少为 1000 毫秒".into(),
                });
            }
            let mut slots = Vec::new();
            let mut cursor = next_run_at;
            while cursor <= now && slots.len() < 64 {
                slots.push(cursor);
                cursor = cursor.saturating_add(step);
            }
            let (fire, skip, next) = match policy {
                "skip" => (Vec::new(), slots, Some(cursor)),
                "fire_once" => {
                    let last = slots.last().copied();
                    let skip = if slots.len() > 1 {
                        slots[..slots.len() - 1].to_vec()
                    } else {
                        Vec::new()
                    };
                    (last.into_iter().collect(), skip, Some(cursor))
                }
                _ => {
                    if slots.len() <= MAX_CATCHUP {
                        (slots, Vec::new(), Some(cursor))
                    } else {
                        let fire = slots[..MAX_CATCHUP].to_vec();
                        let next = slots.get(MAX_CATCHUP).copied();
                        (fire, Vec::new(), next)
                    }
                }
            };
            Ok(FirePlan {
                fire,
                skip,
                next_run_at: next,
                status: "active".into(),
            })
        }
        "cron" => {
            let (minute, hour) = parse_daily_cron(expression)?;
            let mut slots = Vec::new();
            let mut cursor = next_run_at;
            while cursor <= now && slots.len() < 64 {
                slots.push(cursor);
                cursor = next_daily_ms(cursor, hour, minute, offset_minutes);
            }
            let (fire, skip, next) = match policy {
                "skip" => (Vec::new(), slots, Some(cursor)),
                "fire_once" => {
                    let last = slots.last().copied();
                    let skip = if slots.len() > 1 {
                        slots[..slots.len() - 1].to_vec()
                    } else {
                        Vec::new()
                    };
                    (last.into_iter().collect(), skip, Some(cursor))
                }
                _ => {
                    if slots.len() <= MAX_CATCHUP {
                        (slots, Vec::new(), Some(cursor))
                    } else {
                        let next = slots.get(MAX_CATCHUP).copied();
                        (slots[..MAX_CATCHUP].to_vec(), Vec::new(), next)
                    }
                }
            };
            Ok(FirePlan {
                fire,
                skip,
                next_run_at: next,
                status: "active".into(),
            })
        }
        _ => Err(AppError::Validation {
            message: "schedule_type 只能是 once、interval 或 cron".into(),
        }),
    }
}

fn parse_millis(expression: &str) -> Result<i64, AppError> {
    expression
        .trim()
        .parse::<i64>()
        .map_err(|_| AppError::Validation {
            message: "调度表达式必须是整数毫秒".into(),
        })
}

fn parse_daily_cron(expression: &str) -> Result<(u32, u32), AppError> {
    let parts = expression.split_whitespace().collect::<Vec<_>>();
    if parts.len() != 5 || parts[2] != "*" || parts[3] != "*" || parts[4] != "*" {
        return Err(AppError::Validation {
            message: "cron 目前只支持每天一次，格式是“分 时 * * *”".into(),
        });
    }
    let minute = parts[0].parse::<u32>().unwrap_or(99);
    let hour = parts[1].parse::<u32>().unwrap_or(99);
    if minute > 59 || hour > 23 {
        return Err(AppError::Validation {
            message: "cron 的分钟必须是 0 到 59，小时必须是 0 到 23".into(),
        });
    }
    Ok((minute, hour))
}

pub fn parse_offset_minutes(timezone: &str) -> Result<i32, AppError> {
    let timezone = timezone.trim();
    if matches!(timezone, "UTC" | "GMT" | "Z") {
        return Ok(0);
    }
    let rest = timezone
        .strip_prefix("UTC")
        .or_else(|| timezone.strip_prefix("GMT"))
        .ok_or_else(|| AppError::Validation {
            message: "时区目前支持 UTC、GMT 和 UTC±小时[:分钟]".into(),
        })?;
    let (sign, body) = if let Some(body) = rest.strip_prefix('+') {
        (1, body)
    } else if let Some(body) = rest.strip_prefix('-') {
        (-1, body)
    } else {
        return Err(AppError::Validation {
            message: "时区偏移需要正负号".into(),
        });
    };
    let (hour, minute) = if let Some((hour, minute)) = body.split_once(':') {
        (hour, minute)
    } else {
        (body, "0")
    };
    let hour = hour.parse::<i32>().map_err(|_| AppError::Validation {
        message: "时区小时无效".into(),
    })?;
    let minute = minute.parse::<i32>().map_err(|_| AppError::Validation {
        message: "时区分钟无效".into(),
    })?;
    if !(0..=14).contains(&hour) || !(0..=59).contains(&minute) {
        return Err(AppError::Validation {
            message: "时区偏移超出范围".into(),
        });
    }
    Ok(sign * (hour * 60 + minute))
}

pub fn next_daily_ms(after_ms: i64, hour: u32, minute: u32, offset_minutes: i32) -> i64 {
    let offset_ms = i64::from(offset_minutes) * 60_000;
    let local = after_ms.saturating_add(offset_ms);
    let day = local.div_euclid(86_400_000);
    let target_minute = i64::from(hour) * 60 + i64::from(minute);
    let mut target_local = day * 86_400_000 + target_minute * 60_000;
    if target_local <= local {
        target_local += 86_400_000;
    }
    target_local - offset_ms
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn daily_cron_uses_the_timezone_offset() {
        let monday = 1_704_067_200_000; // 2024-01-01 00:00:00 UTC
        assert_eq!(next_daily_ms(monday - 1, 0, 30, 0), monday + 30 * 60_000);
        assert_eq!(
            next_daily_ms(monday + 30 * 60_000, 0, 30, 0),
            monday + 86_400_000 + 30 * 60_000
        );
        let plus_eight = next_daily_ms(monday - 1, 8, 0, 8 * 60);
        assert_eq!(plus_eight, monday);
    }

    #[test]
    fn interval_misfire_policies_keep_only_the_requested_slots() {
        let expression = "1000";
        let skip = plan_due("interval", expression, "skip", 0, 1_000, 3_500).unwrap();
        assert!(skip.fire.is_empty());
        assert_eq!(skip.skip, vec![1_000, 2_000, 3_000]);
        assert_eq!(skip.next_run_at, Some(4_000));
        let once = plan_due("interval", expression, "fire_once", 0, 1_000, 3_500).unwrap();
        assert_eq!(once.fire, vec![3_000]);
        assert_eq!(once.skip, vec![1_000, 2_000]);
        let all = plan_due("interval", expression, "fire_all", 0, 1_000, 3_500).unwrap();
        assert_eq!(all.fire, vec![1_000, 2_000, 3_000]);
        assert!(all.skip.is_empty());
        let late = plan_due("once", "1000", "skip", 0, 1_000, 5_000).unwrap();
        assert!(late.fire.is_empty());
        assert_eq!(late.skip, vec![1_000]);
        assert_eq!(late.status, "completed");
        let catch_up = plan_due("once", "1000", "fire_once", 0, 1_000, 5_000).unwrap();
        assert_eq!(catch_up.fire, vec![1_000]);
    }
}
