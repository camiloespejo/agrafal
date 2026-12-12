use crate::jobs::{JobError, JobManager};
use agrafal_engine::RunId;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tracing::{info, warn};

/// Parsed standard 5-field UTC cron expression (`minute hour dom month dow`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CronSchedule {
    raw: String,
    minutes: BTreeSet<u8>, // 0..=59
    hours: BTreeSet<u8>,   // 0..=23
    doms: BTreeSet<u8>,    // 1..=31
    months: BTreeSet<u8>,  // 1..=12
    dows: BTreeSet<u8>,    // 0..=6 (0 = Sunday)
}

impl CronSchedule {
    /// Parses a 5-field cron expression or macro (`@every_minute`, `@hourly`, `@daily`).
    pub fn parse(expr: &str) -> Result<Self, String> {
        let trimmed = expr.trim();
        let expanded = match trimmed {
            "@every_minute" => "* * * * *",
            "@hourly" => "0 * * * *",
            "@daily" => "0 0 * * *",
            other => other,
        };

        let parts: Vec<&str> = expanded.split_whitespace().collect();
        if parts.len() != 5 {
            return Err(format!(
                "Cron expression '{expr}' must have 5 fields (min hour dom month dow)"
            ));
        }

        let minutes = parse_field(parts[0], 0, 59, false)?;
        let hours = parse_field(parts[1], 0, 23, false)?;
        let doms = parse_field(parts[2], 1, 31, false)?;
        let months = parse_field(parts[3], 1, 12, false)?;
        let dows = parse_field(parts[4], 0, 6, true)?;

        Ok(Self {
            raw: trimmed.to_string(),
            minutes,
            hours,
            doms,
            months,
            dows,
        })
    }

    pub fn raw(&self) -> &str {
        &self.raw
    }

    /// Returns `true` if the UTC timestamp (`epoch_secs`) matches this schedule.
    pub fn matches_epoch_secs(&self, epoch_secs: u64) -> bool {
        let dt = UtcDateTime::from_epoch_secs(epoch_secs);
        self.minutes.contains(&dt.minute)
            && self.hours.contains(&dt.hour)
            && self.doms.contains(&dt.day)
            && self.months.contains(&dt.month)
            && self.dows.contains(&dt.dow)
    }
}

fn parse_field(field: &str, min: u8, max: u8, allow_sunday_7: bool) -> Result<BTreeSet<u8>, String> {
    let mut set = BTreeSet::new();

    for segment in field.split(',') {
        let seg = segment.trim();
        if seg.is_empty() {
            return Err(format!("Empty cron segment in '{field}'"));
        }

        let (range_part, step) = match seg.split_once('/') {
            Some((r, s)) => {
                let step_val: u8 = s
                    .parse()
                    .map_err(|_| format!("Invalid cron step '{s}' in '{field}'"))?;
                if step_val == 0 {
                    return Err(format!("Cron step cannot be 0 in '{field}'"));
                }
                (r, step_val)
            }
            None => (seg, 1),
        };

        let (start, end) = if range_part == "*" {
            (min, max)
        } else if let Some((a, b)) = range_part.split_once('-') {
            let s = parse_bound(a, min, max, allow_sunday_7)?;
            let e = parse_bound(b, min, max, allow_sunday_7)?;
            if s > e {
                return Err(format!("Invalid cron range '{range_part}' in '{field}'"));
            }
            (s, e)
        } else {
            let v = parse_bound(range_part, min, max, allow_sunday_7)?;
            if step == 1 {
                (v, v)
            } else {
                (v, max)
            }
        };

        let mut curr = start;
        while curr <= end {
            set.insert(curr);
            match curr.checked_add(step) {
                Some(next) => curr = next,
                None => break,
            }
        }
    }

    if set.is_empty() {
        return Err(format!("Cron field '{field}' matched no values"));
    }
    Ok(set)
}

fn parse_bound(raw: &str, min: u8, max: u8, allow_sunday_7: bool) -> Result<u8, String> {
    let mut v: u8 = raw
        .parse()
        .map_err(|_| format!("Invalid cron number '{raw}'"))?;
    if allow_sunday_7 && v == 7 {
        v = 0;
    }
    if v < min || v > max {
        return Err(format!("Cron value {v} out of bounds ({min}..={max})"));
    }
    Ok(v)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct UtcDateTime {
    month: u8,
    day: u8,
    hour: u8,
    minute: u8,
    dow: u8, // 0 = Sunday .. 6 = Saturday
}

impl UtcDateTime {
    /// Howard Hinnant's civil-from-days UTC conversion (zero external dependencies).
    fn from_epoch_secs(epoch_secs: u64) -> Self {
        let days = (epoch_secs / 86_400) as i64;
        let rem = epoch_secs % 86_400;
        let hour = (rem / 3_600) as u8;
        let minute = ((rem % 3_600) / 60) as u8;
        // 1970-01-01 was Thursday (4)
        let dow = ((days + 4).rem_euclid(7)) as u8;

        let z = days + 719_468;
        let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
        let doe = (z - era * 146_097) as u64;
        let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let day = (doy - (153 * mp + 2) / 5 + 1) as u8;
        let month = if mp < 10 { mp + 3 } else { mp - 9 } as u8;

        Self {
            month,
            day,
            hour,
            minute,
            dow,
        }
    }
}

/// Public view of a registered recurring workflow schedule.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScheduleRecord {
    pub id: String,
    pub workflow_name: String,
    pub cron: String,
    pub input: HashMap<String, serde_json::Value>,
    pub paused: bool,
    pub last_triggered_at_ms: Option<u64>,
    pub last_run_id: Option<RunId>,
    pub trigger_count: u64,
}

struct StoredSchedule {
    parsed: CronSchedule,
    record: ScheduleRecord,
    last_triggered_minute: Option<u64>,
}

/// In-process recurring cron scheduler triggering runs via [`JobManager`].
#[derive(Clone)]
pub struct ScheduleManager {
    jobs: JobManager,
    schedules: Arc<DashMap<String, StoredSchedule>>,
    next_id: Arc<AtomicU64>,
}

impl ScheduleManager {
    pub fn new(jobs: JobManager) -> Self {
        Self {
            jobs,
            schedules: Arc::new(DashMap::new()),
            next_id: Arc::new(AtomicU64::new(1)),
        }
    }

    pub fn create_schedule(
        &self,
        workflow_name: String,
        cron_expr: &str,
        input: HashMap<String, serde_json::Value>,
        paused: bool,
    ) -> Result<ScheduleRecord, String> {
        if self.jobs.registry().get_workflow(&workflow_name).is_none() {
            return Err(format!("Workflow '{workflow_name}' was not found"));
        }
        let parsed = CronSchedule::parse(cron_expr)?;
        let id = format!("sched-{}", self.next_id.fetch_add(1, Ordering::Relaxed));

        let record = ScheduleRecord {
            id: id.clone(),
            workflow_name,
            cron: parsed.raw().to_string(),
            input,
            paused,
            last_triggered_at_ms: None,
            last_run_id: None,
            trigger_count: 0,
        };

        self.schedules.insert(
            id,
            StoredSchedule {
                parsed,
                record: record.clone(),
                last_triggered_minute: None,
            },
        );
        Ok(record)
    }

    pub fn list_schedules(&self) -> Vec<ScheduleRecord> {
        let mut list: Vec<ScheduleRecord> = self
            .schedules
            .iter()
            .map(|entry| entry.value().record.clone())
            .collect();
        list.sort_by(|a, b| a.id.cmp(&b.id));
        list
    }

    pub fn set_paused(&self, id: &str, paused: bool) -> Option<ScheduleRecord> {
        let mut entry = self.schedules.get_mut(id)?;
        entry.record.paused = paused;
        Some(entry.record.clone())
    }

    pub fn delete_schedule(&self, id: &str) -> bool {
        self.schedules.remove(id).is_some()
    }

    /// Evaluates all unpaused schedules at `epoch_secs` and submits matching workflows
    /// using per-minute idempotency keys (`sched:<id>:<epoch_min>`).
    pub async fn tick_at(&self, epoch_secs: u64) -> usize {
        let epoch_minute = epoch_secs / 60;
        let mut due: Vec<(String, String, HashMap<String, serde_json::Value>)> = Vec::new();

        for mut entry in self.schedules.iter_mut() {
            let sched = entry.value_mut();
            if sched.record.paused || sched.last_triggered_minute == Some(epoch_minute) {
                continue;
            }
            if sched.parsed.matches_epoch_secs(epoch_secs) {
                sched.last_triggered_minute = Some(epoch_minute);
                due.push((
                    sched.record.id.clone(),
                    sched.record.workflow_name.clone(),
                    sched.record.input.clone(),
                ));
            }
        }

        let mut triggered = 0usize;
        for (sched_id, wf_name, input) in due {
            let idem_key = format!("sched:{sched_id}:{epoch_minute}");
            match self.jobs.submit_run(&wf_name, input, Some(idem_key)).await {
                Ok(outcome) => {
                    let now_ms = now_epoch_ms();
                    if let Some(mut entry) = self.schedules.get_mut(&sched_id) {
                        entry.record.last_triggered_at_ms = Some(now_ms);
                        entry.record.last_run_id = Some(outcome.record.run_id.clone());
                        entry.record.trigger_count += 1;
                    }
                    info!(
                        schedule_id = %sched_id,
                        workflow = %wf_name,
                        run_id = %outcome.record.run_id,
                        "Cron schedule triggered workflow run"
                    );
                    triggered += 1;
                }
                Err(JobError::ShuttingDown) => break,
                Err(err) => {
                    warn!(
                        schedule_id = %sched_id,
                        workflow = %wf_name,
                        error = ?err,
                        "Cron schedule failed to trigger workflow run"
                    );
                }
            }
        }

        triggered
    }

    /// Spawns the lightweight background scheduler loop tied to `JobManager`'s shutdown token.
    pub fn spawn_background(&self) {
        let manager = self.clone();
        let shutdown = self.jobs.shutdown_token();

        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(5));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            loop {
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => {
                        info!("Cron scheduler stopped cleanly");
                        break;
                    }
                    _ = ticker.tick() => {
                        let epoch_secs = SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .unwrap_or(Duration::ZERO)
                            .as_secs();
                        let _ = manager.tick_at(epoch_secs).await;
                    }
                }
            }
        });
    }
}

fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ServerConfig;
    use agrafal_store::InMemoryStateStore;
    use agrafal_workflows::WorkflowRegistry;

    #[test]
    fn test_cron_schedule_parsing_and_matching() {
        // 2026-01-01 00:00:00 UTC = Thursday (dow=4) -> epoch 1767225600
        let jan1_midnight = 1_767_225_600u64;
        assert!(CronSchedule::parse("@daily").unwrap().matches_epoch_secs(jan1_midnight));
        assert!(CronSchedule::parse("@hourly").unwrap().matches_epoch_secs(jan1_midnight));
        assert!(CronSchedule::parse("0 0 1 1 4").unwrap().matches_epoch_secs(jan1_midnight));
        assert!(!CronSchedule::parse("5 0 1 1 4").unwrap().matches_epoch_secs(jan1_midnight));

        let every_5 = CronSchedule::parse("*/5 * * * *").unwrap();
        assert!(every_5.matches_epoch_secs(jan1_midnight));
        assert!(every_5.matches_epoch_secs(jan1_midnight + 300));
        assert!(!every_5.matches_epoch_secs(jan1_midnight + 60));

        assert!(CronSchedule::parse("invalid").is_err());
        assert!(CronSchedule::parse("60 * * * *").is_err());
        assert!(CronSchedule::parse("*/0 * * * *").is_err());
    }

    #[tokio::test]
    async fn test_schedule_manager_triggers_once_per_minute_and_respects_pause() {
        let store = Arc::new(InMemoryStateStore::new());
        let jobs = JobManager::new(Arc::new(WorkflowRegistry::new()), store, ServerConfig::default());
        let scheduler = ScheduleManager::new(jobs);

        let rec = scheduler
            .create_schedule(
                "customer_onboarding".to_string(),
                "@every_minute",
                HashMap::new(),
                false,
            )
            .unwrap();

        let ts = 1_767_225_600u64;
        assert_eq!(scheduler.tick_at(ts).await, 1);
        // Same minute must NOT double-trigger
        assert_eq!(scheduler.tick_at(ts + 15).await, 0);

        // Pause prevents next minute from firing
        scheduler.set_paused(&rec.id, true).unwrap();
        assert_eq!(scheduler.tick_at(ts + 60).await, 0);

        // Resume allows next minute to fire
        scheduler.set_paused(&rec.id, false).unwrap();
        assert_eq!(scheduler.tick_at(ts + 120).await, 1);
    }
}
