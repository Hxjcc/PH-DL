//! Built-in daily auto-update scheduler (no external cron required).
//!
//! Semantic port of `backend/app/engine/scheduler.py`.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Local, TimeZone};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::config::parse_hhmm;
use crate::db::repo::Repository;
use crate::events::EventBus;
use crate::state::compute_next_run_iso;

pub type AutoUpdateTriggerFuture =
    Pin<Box<dyn Future<Output = anyhow::Result<Option<i64>>> + Send>>;
pub type AutoUpdateTrigger = Arc<dyn Fn(String) -> AutoUpdateTriggerFuture + Send + Sync>;

pub struct UpdateScheduler {
    repo: Repository,
    events: EventBus,
    trigger: AutoUpdateTrigger,
    last_run_date: Arc<Mutex<Option<String>>>,
    stop_flag: Arc<AtomicBool>,
    stop_notify: Arc<Notify>,
    task: Mutex<Option<JoinHandle<()>>>,
    poll_interval: Duration,
}

impl UpdateScheduler {
    pub fn new(repo: Repository, events: EventBus, trigger: AutoUpdateTrigger) -> Self {
        Self {
            repo,
            events,
            trigger,
            last_run_date: Arc::new(Mutex::new(None)),
            stop_flag: Arc::new(AtomicBool::new(false)),
            stop_notify: Arc::new(Notify::new()),
            task: Mutex::new(None),
            poll_interval: Duration::from_secs(20),
        }
    }

    pub fn with_poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval;
        self
    }

    pub fn start(&self) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let mut slot = self
            .task
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if slot.as_ref().is_some_and(|handle| !handle.is_finished()) {
            return;
        }
        self.stop_flag.store(false, Ordering::SeqCst);
        let repo = self.repo.clone();
        let events = self.events.clone();
        let trigger = self.trigger.clone();
        let last_run_date = self.last_run_date.clone();
        let stop_flag = self.stop_flag.clone();
        let stop_notify = self.stop_notify.clone();
        let poll_interval = self.poll_interval;
        let join = handle.spawn(async move {
            run_loop(
                repo,
                events,
                trigger,
                last_run_date,
                stop_flag,
                stop_notify,
                poll_interval,
            )
            .await;
        });
        *slot = Some(join);
    }

    pub async fn stop(&self) {
        self.stop_flag.store(true, Ordering::SeqCst);
        self.stop_notify.notify_waiters();
        let handle = {
            let mut slot = self
                .task
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            slot.take()
        };
        if let Some(handle) = handle {
            handle.abort();
            let _ = handle.await;
        }
    }

    async fn ensure_last_run_loaded(&self) -> Option<String> {
        ensure_last_run_loaded(&self.repo, &self.last_run_date).await
    }

    pub async fn next_run_iso(&self) -> Option<String> {
        let settings = self.repo.get_settings().await.ok()?;
        if !settings.schedule_enabled {
            return None;
        }
        let (hour, minute) = parse_hhmm(&settings.schedule_time)?;
        let last_run = self.ensure_last_run_loaded().await;
        compute_next_run_iso(Local::now(), hour, minute, last_run.as_deref())
    }
}

async fn ensure_last_run_loaded(
    repo: &Repository,
    slot: &Arc<Mutex<Option<String>>>,
) -> Option<String> {
    {
        let guard = slot.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(value) = guard.as_ref() {
            return Some(value.clone());
        }
    }
    let loaded = repo.get_scheduler_last_run_date().await.ok().flatten();
    if let Some(value) = loaded.as_ref() {
        let mut guard = slot.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = Some(value.clone());
    }
    loaded
}

fn next_schedule(
    now: DateTime<Local>,
    hour: u8,
    minute: u8,
    last_run: Option<&str>,
) -> Option<(DateTime<Local>, bool)> {
    let today = now.date_naive();
    let today_text = today.format("%Y-%m-%d").to_string();
    let already_ran = last_run == Some(today_text.as_str());
    let day = if already_ran {
        today + ChronoDuration::days(1)
    } else {
        today
    };
    let naive = day.and_hms_opt(u32::from(hour), u32::from(minute), 0)?;
    let scheduled = match Local.from_local_datetime(&naive) {
        chrono::LocalResult::Single(value) => value,
        chrono::LocalResult::Ambiguous(first, _) => first,
        chrono::LocalResult::None => return None,
    };
    let due = !already_ran && scheduled <= now;
    Some((scheduled, due))
}

async fn run_loop(
    repo: Repository,
    events: EventBus,
    trigger: AutoUpdateTrigger,
    last_run_date: Arc<Mutex<Option<String>>>,
    stop_flag: Arc<AtomicBool>,
    stop_notify: Arc<Notify>,
    poll_interval: Duration,
) {
    while !stop_flag.load(Ordering::SeqCst) {
        if let Err(error) = check_once(&repo, &events, &trigger, &last_run_date).await {
            events.emit_log("ERROR", &format!("定时调度器检查异常: {error}"), None);
        }
        if stop_flag.load(Ordering::SeqCst) {
            break;
        }
        let notified = stop_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if stop_flag.load(Ordering::SeqCst) {
            break;
        }
        tokio::select! {
            _ = &mut notified => {},
            _ = tokio::time::sleep(poll_interval) => {},
        }
    }
}

async fn check_once(
    repo: &Repository,
    events: &EventBus,
    trigger: &AutoUpdateTrigger,
    last_run_date: &Arc<Mutex<Option<String>>>,
) -> anyhow::Result<()> {
    let settings = repo.get_settings().await?;
    if !settings.schedule_enabled {
        return Ok(());
    }
    let Some((hour, minute)) = parse_hhmm(&settings.schedule_time) else {
        return Ok(());
    };
    let last_run = ensure_last_run_loaded(repo, last_run_date).await;
    let now = Local::now();
    let Some((_scheduled, due)) = next_schedule(now, hour, minute, last_run.as_deref()) else {
        return Ok(());
    };
    if !due {
        return Ok(());
    }
    let today_str = now.date_naive().format("%Y-%m-%d").to_string();
    let job_id = (trigger)(today_str.clone()).await?;
    {
        let mut guard = last_run_date
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = Some(today_str);
    }
    if let Some(job_id) = job_id {
        events.emit_log(
            "INFO",
            &format!(
                "定时追更触发（{}），已创建任务 #{job_id}",
                settings.schedule_time
            ),
            Some(job_id),
        );
    }
    Ok(())
}
