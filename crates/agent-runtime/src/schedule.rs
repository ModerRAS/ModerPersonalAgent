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
        run_due_jobs(jobs, |job| self.fire_job(job, now)).await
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

/// 逐条执行到期任务：单条失败不阻断后续任务，全部处理完后返回第一个错误。
async fn run_due_jobs<I, F, Fut>(jobs: I, mut fire: F) -> Result<usize, AppError>
where
    I: IntoIterator,
    F: FnMut(I::Item) -> Fut,
    Fut: std::future::Future<Output = Result<usize, AppError>>,
{
    let mut fired = 0usize;
    let mut first_error: Option<AppError> = None;
    for job in jobs {
        match fire(job).await {
            Ok(count) => fired = fired.saturating_add(count),
            Err(err) => {
                if first_error.is_none() {
                    first_error = Some(err);
                }
            }
        }
    }
    match first_error {
        Some(err) => Err(err),
        None => Ok(fired),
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
            let cron = parse_cron(expression)?;
            next_cron_ms(now, &cron, offset_minutes)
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
            let cron = parse_cron(expression)?;
            let mut slots = Vec::new();
            let mut cursor = next_run_at;
            while cursor <= now && slots.len() < 64 {
                slots.push(cursor);
                cursor = next_cron_ms(cursor, &cron, offset_minutes)?;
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

#[derive(Clone)]
struct CronField {
    mask: u64,
    starred: bool,
}

struct CronExpr {
    minute: CronField,
    hour: CronField,
    day_of_month: CronField,
    month: CronField,
    day_of_week: CronField,
}

fn parse_cron(expression: &str) -> Result<CronExpr, AppError> {
    let parts: Vec<&str> = expression.split_whitespace().collect();
    if parts.len() != 5 {
        return Err(AppError::Validation {
            message: "cron 需要五段：分 时 日 月 周".into(),
        });
    }
    Ok(CronExpr {
        minute: parse_cron_field(parts[0], 0, 59)?,
        hour: parse_cron_field(parts[1], 0, 23)?,
        day_of_month: parse_cron_field(parts[2], 1, 31)?,
        month: parse_cron_field(parts[3], 1, 12)?,
        day_of_week: parse_dow_field(parts[4])?,
    })
}

fn parse_dow_field(text: &str) -> Result<CronField, AppError> {
    let mut field = parse_cron_field(text, 0, 7)?;
    if field.mask & (1 << 7) != 0 {
        field.mask |= 1;
    }
    Ok(field)
}

fn parse_cron_field(text: &str, min: u32, max: u32) -> Result<CronField, AppError> {
    if text == "*" {
        return Ok(CronField {
            mask: fill_mask(min, max),
            starred: true,
        });
    }
    let mut mask = 0u64;
    for part in text.split(',') {
        if part.is_empty() {
            return Err(cron_field_error());
        }
        let (range, step_text) = match part.split_once('/') {
            Some((range, step)) => (range, Some(step)),
            None => (part, None),
        };
        let step = match step_text {
            Some(text) => text.parse::<u32>().map_err(|_| cron_field_error())?,
            None => 1,
        };
        if step == 0 {
            return Err(cron_field_error());
        }
        let (start, end) = if range == "*" {
            (min, max)
        } else if let Some((start, end)) = range.split_once('-') {
            (
                start.parse::<u32>().map_err(|_| cron_field_error())?,
                end.parse::<u32>().map_err(|_| cron_field_error())?,
            )
        } else {
            let value = range.parse::<u32>().map_err(|_| cron_field_error())?;
            // 单值带步长（如 1/5）按标准语义从该值走到域上界；纯单值仍只命中自身。
            if step_text.is_some() {
                (value, max)
            } else {
                (value, value)
            }
        };
        if start < min || end > max || start > end {
            return Err(cron_field_error());
        }
        let mut value = start;
        while value <= end {
            mask |= 1u64 << value;
            value = value.saturating_add(step);
        }
    }
    if mask == 0 {
        return Err(cron_field_error());
    }
    Ok(CronField {
        mask,
        starred: false,
    })
}

fn fill_mask(min: u32, max: u32) -> u64 {
    let mut mask = 0u64;
    for value in min..=max {
        mask |= 1u64 << value;
    }
    mask
}

fn cron_field_error() -> AppError {
    AppError::Validation {
        message: "cron 字段无效。支持数字、列表、范围和步进，例如 */15、1-5 和 0,30".into(),
    }
}

fn field_contains(field: &CronField, value: u32) -> bool {
    value < 64 && field.mask & (1u64 << value) != 0
}

fn cron_matches(
    expr: &CronExpr,
    month: u32,
    day: u32,
    weekday: u32,
    hour: u32,
    minute: u32,
) -> bool {
    if !field_contains(&expr.minute, minute)
        || !field_contains(&expr.hour, hour)
        || !field_contains(&expr.month, month)
    {
        return false;
    }
    let dom = field_contains(&expr.day_of_month, day);
    let dow = field_contains(&expr.day_of_week, weekday);
    match (expr.day_of_month.starred, expr.day_of_week.starred) {
        (true, true) => true,
        (false, true) => dom,
        (true, false) => dow,
        (false, false) => dom || dow,
    }
}

fn next_cron_ms(after_ms: i64, expr: &CronExpr, offset_minutes: i32) -> Result<i64, AppError> {
    let offset_ms = i64::from(offset_minutes) * 60_000;
    let local = after_ms.saturating_add(offset_ms);
    let mut cursor = local
        .div_euclid(60_000)
        .saturating_add(1)
        .saturating_mul(60_000);
    for _ in 0..(366 * 24 * 60) {
        let days = cursor.div_euclid(86_400_000);
        let minute_of_day = (cursor.rem_euclid(86_400_000) / 60_000) as u32;
        let (year, month, day) = civil_from_unix_days(days);
        let _ = year;
        if cron_matches(
            expr,
            month,
            day,
            weekday_from_unix_days(days),
            minute_of_day / 60,
            minute_of_day % 60,
        ) {
            return Ok(cursor - offset_ms);
        }
        cursor = cursor.saturating_add(60_000);
    }
    Err(AppError::Validation {
        message: "一年内没有匹配的 cron 时间".into(),
    })
}

fn weekday_from_unix_days(days: i64) -> u32 {
    (days + 4).rem_euclid(7) as u32
}

fn civil_from_unix_days(days: i64) -> (i32, u32, u32) {
    let days = days + 719_468;
    let era = if days >= 0 { days } else { days - 146_096 } / 146_097;
    let day_of_era = (days - era * 146_097) as u64;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let year = year_of_era as i64 + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_part = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_part + 2) / 5 + 1;
    let month = if month_part < 10 {
        month_part + 3
    } else {
        month_part - 9
    };
    let year = if month <= 2 { year + 1 } else { year };
    (year as i32, month as u32, day as u32)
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

#[cfg(test)]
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

    #[test]
    fn cron_supports_steps_weekdays_and_month_days() {
        let monday = 1_704_067_200_000; // 2024-01-01 00:00:00 UTC，星期一
        let daily = parse_cron("30 8 * * *").unwrap();
        assert_eq!(
            next_cron_ms(monday - 1, &daily, 0).unwrap(),
            monday + (8 * 60 + 30) * 60_000
        );
        let quarter = parse_cron("*/15 * * * *").unwrap();
        assert_eq!(
            next_cron_ms(monday, &quarter, 0).unwrap(),
            monday + 15 * 60_000
        );
        let mondays = parse_cron("0 9 * * 1").unwrap();
        assert_eq!(
            next_cron_ms(monday - 1, &mondays, 0).unwrap(),
            monday + 9 * 3_600_000
        );
        assert_eq!(
            next_cron_ms(monday + 9 * 3_600_000, &mondays, 0).unwrap(),
            monday + 7 * 86_400_000 + 9 * 3_600_000
        );
        let first = parse_cron("0 0 1 * *").unwrap();
        assert_eq!(
            next_cron_ms(monday, &first, 0).unwrap(),
            1_706_745_600_000 // 2024-02-01 00:00:00 UTC
        );
        assert!(parse_cron("0 9 * * 1-").is_err());
        assert!(parse_cron("* * * *").is_err());
    }

    fn mask_values(field: &CronField) -> Vec<u32> {
        (0..64)
            .filter(|value| field_contains(field, *value))
            .collect()
    }

    #[test]
    fn cron_single_value_with_step_runs_to_domain_max() {
        let minute = parse_cron("1/5 * * * *").unwrap();
        assert_eq!(
            mask_values(&minute.minute),
            vec![1, 6, 11, 16, 21, 26, 31, 36, 41, 46, 51, 56]
        );
        let hour = parse_cron("0 1/5 * * *").unwrap();
        assert_eq!(mask_values(&hour.hour), vec![1, 6, 11, 16, 21]);
        let day = parse_cron("0 0 1/5 * *").unwrap();
        assert_eq!(
            mask_values(&day.day_of_month),
            vec![1, 6, 11, 16, 21, 26, 31]
        );
        let month = parse_cron("0 0 1 1/5 *").unwrap();
        assert_eq!(mask_values(&month.month), vec![1, 6, 11]);
        // 周字段按 0..=7 展开：1/2 => 1,3,5,7；7 同时折算为周日 0（位 7 保留，与原有解析一致）。
        let weekday = parse_cron("0 0 * * 1/2").unwrap();
        assert_eq!(mask_values(&weekday.day_of_week), vec![0, 1, 3, 5, 7]);
        assert!(parse_cron("60/5 * * * *").is_err());
        assert!(parse_cron("0 0 32/2 * *").is_err());
        assert!(parse_cron("0 24/2 * * *").is_err());
    }

    #[test]
    fn cron_keeps_plain_values_ranges_lists_and_wildcards() {
        let plain = parse_cron("5 0 * * *").unwrap();
        assert_eq!(mask_values(&plain.minute), vec![5]);
        let plain_one = parse_cron("1 0 * * *").unwrap();
        assert_eq!(mask_values(&plain_one.minute), vec![1]);
        let wildcard = parse_cron("* * * * *").unwrap();
        assert_eq!(mask_values(&wildcard.minute), (0..=59).collect::<Vec<_>>());
        assert_eq!(mask_values(&wildcard.hour), (0..=23).collect::<Vec<_>>());
        let stepped_wildcard = parse_cron("*/15 0 * * *").unwrap();
        assert_eq!(mask_values(&stepped_wildcard.minute), vec![0, 15, 30, 45]);
        let range = parse_cron("1-10/3 0 * * *").unwrap();
        assert_eq!(mask_values(&range.minute), vec![1, 4, 7, 10]);
        let list = parse_cron("1/5,30-34/2,59 * * * *").unwrap();
        assert_eq!(
            mask_values(&list.minute),
            vec![1, 6, 11, 16, 21, 26, 30, 31, 32, 34, 36, 41, 46, 51, 56, 59]
        );
    }

    #[test]
    fn cron_matches_and_next_time_honor_single_value_steps() {
        let monday = 1_704_067_200_000; // 2024-01-01 00:00:00 UTC，星期一
        let expr = parse_cron("1/5 * * * *").unwrap();
        assert!(cron_matches(&expr, 1, 1, 1, 0, 1));
        assert!(cron_matches(&expr, 1, 1, 1, 0, 6));
        assert!(cron_matches(&expr, 1, 1, 1, 0, 56));
        assert!(!cron_matches(&expr, 1, 1, 1, 0, 2));
        assert!(!cron_matches(&expr, 1, 1, 1, 0, 5));
        assert!(!cron_matches(&expr, 1, 1, 1, 0, 57));
        assert_eq!(next_cron_ms(monday, &expr, 0).unwrap(), monday + 60_000);
        assert_eq!(
            next_cron_ms(monday + 60_000, &expr, 0).unwrap(),
            monday + 6 * 60_000
        );
        assert_eq!(
            next_cron_ms(monday + 56 * 60_000, &expr, 0).unwrap(),
            monday + 61 * 60_000
        );
        for invalid in [
            "1/0 * * * *",
            "*/0 * * * *",
            "1-5/0 * * * *",
            "1/ * * * *",
            "1//5 * * * *",
            "1/5/2 * * * *",
        ] {
            assert!(parse_cron(invalid).is_err(), "{invalid} 应被拒绝");
        }
    }

    #[tokio::test]
    async fn due_jobs_continue_after_a_failure_and_return_the_first_error() {
        use std::sync::{Arc, Mutex};

        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_by_fire = Arc::clone(&seen);
        let jobs = vec![
            (1usize, Ok(1usize)),
            (
                2,
                Err(AppError::Validation {
                    message: "第一条失败".into(),
                }),
            ),
            (3, Ok(2)),
            (
                4,
                Err(AppError::Validation {
                    message: "第二条失败".into(),
                }),
            ),
            (5, Ok(1)),
        ];
        let result = run_due_jobs(jobs, move |(id, outcome)| {
            let seen = Arc::clone(&seen_by_fire);
            async move {
                seen.lock().unwrap().push(id);
                outcome
            }
        })
        .await;
        match result {
            Err(AppError::Validation { message }) => assert_eq!(message, "第一条失败"),
            other => panic!("应返回第一条错误，实际：{other:?}"),
        }
        assert_eq!(*seen.lock().unwrap(), vec![1, 2, 3, 4, 5]);
    }

    #[tokio::test]
    async fn due_jobs_sum_counts_when_every_job_succeeds() {
        let total = run_due_jobs(vec![1usize, 2, 3], |count| async move { Ok(count) })
            .await
            .unwrap();
        assert_eq!(total, 6);
        let empty = run_due_jobs(Vec::<usize>::new(), |_| async { Ok(1usize) })
            .await
            .unwrap();
        assert_eq!(empty, 0);
    }
}
