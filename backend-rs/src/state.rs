//! Shared application state and lightweight runtime status.
//!
//! Phase 1B wires the HTTP/WebSocket surface around the Phase 1A database and
//! auth layers. Phase 2/3 components plug in through the runtime hooks defined
//! here (`scheduler_next_run`, `temp_files_count`, `enqueue_job`).

use std::future::Future;
use std::ops::Deref;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use chrono::{Duration, Local, SecondsFormat, TimeZone};
use serde_json::{Map, Value, json};

use crate::auth::AuthManager;
use crate::config::{EnvSettings, parse_hhmm};
use crate::db::{Database, Repository};
use crate::engine::scheduler::UpdateScheduler;
use crate::engine::task_manager::TaskManager;
use crate::error::AppResult;
use crate::events::EventBus;
use crate::loop_monitor::EventLoopMonitor;
use crate::parsers::client::{CancelFlag, TaskTransportFn};
use crate::services::avatar_cache::AvatarCacheService;
use crate::services::captcha::CaptchaPoster;
use crate::services::cookie_ops::CookieOpsDeps;
use crate::services::file_ops::disk_usage;
use crate::services::login_ops::LoginOperationManager;
use crate::services::playback::PlaybackService;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CookieStatus {
    pub valid: Option<bool>,
    pub message: String,
}

impl Default for CookieStatus {
    fn default() -> Self {
        Self {
            valid: None,
            message: "未检测".to_owned(),
        }
    }
}

impl CookieStatus {
    pub fn to_json(&self) -> Value {
        json!({
            "valid": self.valid,
            "message": self.message,
        })
    }
}

#[derive(Default)]
struct RuntimeStatusInner {
    cookie_status: CookieStatus,
    xh_cookie_status: CookieStatus,
    current_job_id: Option<i64>,
    cancelling_job_id: Option<i64>,
    queued_count: i64,
    worker_healthy: bool,
    scheduler_next_run: Option<String>,
    scheduler_next_run_overridden: bool,
    temp_files_count_override: Option<i64>,
}

/// Lightweight in-memory status shared across handlers and future engine workers.
#[derive(Clone)]
pub struct RuntimeStatus {
    inner: Arc<Mutex<RuntimeStatusInner>>,
}

impl Default for RuntimeStatus {
    fn default() -> Self {
        Self {
            inner: Arc::new(Mutex::new(RuntimeStatusInner {
                worker_healthy: true,
                ..RuntimeStatusInner::default()
            })),
        }
    }
}

impl RuntimeStatus {
    fn lock(&self) -> std::sync::MutexGuard<'_, RuntimeStatusInner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn cookie_status(&self) -> CookieStatus {
        self.lock().cookie_status.clone()
    }

    pub fn set_cookie_status(&self, valid: Option<bool>, message: impl Into<String>) {
        let mut inner = self.lock();
        inner.cookie_status = CookieStatus {
            valid,
            message: message.into(),
        };
    }

    pub fn reset_cookie_status(&self) {
        self.lock().cookie_status = CookieStatus::default();
    }

    pub fn xh_cookie_status(&self) -> CookieStatus {
        self.lock().xh_cookie_status.clone()
    }

    pub fn set_xh_cookie_status(&self, valid: Option<bool>, message: impl Into<String>) {
        let mut inner = self.lock();
        inner.xh_cookie_status = CookieStatus {
            valid,
            message: message.into(),
        };
    }

    pub fn reset_xh_cookie_status(&self) {
        self.lock().xh_cookie_status = CookieStatus::default();
    }

    pub fn current_job_id(&self) -> Option<i64> {
        self.lock().current_job_id
    }

    pub fn set_current_job_id(&self, job_id: Option<i64>) {
        self.lock().current_job_id = job_id;
    }

    pub fn cancelling_job_id(&self) -> Option<i64> {
        self.lock().cancelling_job_id
    }

    pub fn set_cancelling_job_id(&self, job_id: Option<i64>) {
        self.lock().cancelling_job_id = job_id;
    }

    pub fn queued_count(&self) -> i64 {
        self.lock().queued_count
    }

    pub fn set_queued_count(&self, count: i64) {
        self.lock().queued_count = count.max(0);
    }

    pub fn increment_queued_count(&self) {
        let mut inner = self.lock();
        inner.queued_count += 1;
    }

    pub fn worker_healthy(&self) -> bool {
        self.lock().worker_healthy
    }

    pub fn set_worker_healthy(&self, healthy: bool) {
        self.lock().worker_healthy = healthy;
    }

    pub fn set_scheduler_next_run(&self, value: Option<String>) {
        let mut inner = self.lock();
        inner.scheduler_next_run = value;
        inner.scheduler_next_run_overridden = true;
    }

    fn scheduler_next_run_override(&self) -> Option<Option<String>> {
        let inner = self.lock();
        if inner.scheduler_next_run_overridden {
            Some(inner.scheduler_next_run.clone())
        } else {
            None
        }
    }

    pub fn set_temp_files_count(&self, count: Option<i64>) {
        self.lock().temp_files_count_override = count;
    }

    fn temp_files_count_override(&self) -> Option<i64> {
        self.lock().temp_files_count_override
    }
}

pub type ClearRemoteCooldownsHook = Arc<dyn Fn(Option<&[String]>) + Send + Sync>;

pub type EnqueueJobFuture = Pin<Box<dyn Future<Output = AppResult<Option<Value>>> + Send>>;
pub type EnqueueJobHook =
    Arc<dyn Fn(String, String, Map<String, Value>, String) -> EnqueueJobFuture + Send + Sync>;

#[derive(Debug, Clone, Default)]
pub struct TargetProbeResult {
    pub detected_type: Option<String>,
    pub username: Option<String>,
    pub display_name: String,
    pub avatar_url: String,
}

pub type TargetProbeFuture = Pin<Box<dyn Future<Output = TargetProbeResult> + Send>>;
pub type TargetProbeHook =
    Arc<dyn Fn(String, String, Option<String>, String) -> TargetProbeFuture + Send + Sync>;

#[derive(Clone)]
pub enum TargetProbeMode {
    /// Use real probing when a parser transport is injected, otherwise the
    /// deterministic fallback (keeps unit/integration tests offline).
    Auto,
    Fallback,
    Real,
    Hook(TargetProbeHook),
}

pub struct AppStateInner {
    pub env: EnvSettings,
    pub db: Database,
    pub repo: Repository,
    pub auth: AuthManager,
    pub events: EventBus,
    pub loop_monitor: Arc<EventLoopMonitor>,
    pub avatars: AvatarCacheService,
    pub runtime: RuntimeStatus,
    pub tasks: TaskManager,
    pub shutdown: CancelFlag,
    pub scheduler: Arc<UpdateScheduler>,
    pub playback: PlaybackService,
    pub logins: LoginOperationManager,
    parser_transport: Mutex<Option<TaskTransportFn>>,
    captcha_poster: Mutex<Option<CaptchaPoster>>,
    yescaptcha_api_base: Mutex<Option<String>>,
    target_probe_mode: Mutex<TargetProbeMode>,
    enqueue_job_hook: Mutex<EnqueueJobHook>,
    clear_remote_cooldowns_hook: Mutex<ClearRemoteCooldownsHook>,
}

/// Shared application state. Cloning is cheap (the inner state is `Arc`-backed).
#[derive(Clone)]
pub struct AppState {
    inner: Arc<AppStateInner>,
}

impl Deref for AppState {
    type Target = AppStateInner;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl AppState {
    pub fn new(
        env: EnvSettings,
        db: Database,
        repo: Repository,
        auth: AuthManager,
        events: EventBus,
        loop_monitor: Arc<EventLoopMonitor>,
        avatars: AvatarCacheService,
    ) -> Self {
        let runtime = RuntimeStatus::default();
        let tasks = TaskManager::new(env.clone(), repo.clone(), events.clone(), runtime.clone());
        let tasks_sched = tasks.clone();
        let scheduler = Arc::new(UpdateScheduler::new(
            repo.clone(),
            events.clone(),
            Arc::new(move |date: String| {
                let tasks = tasks_sched.clone();
                Box::pin(
                    async move { tasks.enqueue_scheduled_job(&date).await.map_err(Into::into) },
                )
            }),
        ));
        let tasks_enqueue = tasks.clone();
        let hook: EnqueueJobHook = Arc::new(move |kind, label, params, trigger| {
            let tasks = tasks_enqueue.clone();
            Box::pin(async move {
                let job = tasks.enqueue_job(&kind, &label, params, &trigger).await?;
                Ok(Some(Value::Object(job)))
            })
        });
        let tasks_cooldown = tasks.clone();
        let cooldown_hook: ClearRemoteCooldownsHook = Arc::new(move |remotes| {
            tasks_cooldown.clear_remote_cooldowns(remotes);
        });
        Self {
            inner: Arc::new(AppStateInner {
                env,
                db,
                repo,
                auth,
                events,
                loop_monitor,
                avatars,
                runtime,
                tasks,
                shutdown: CancelFlag::new(),
                scheduler,
                playback: PlaybackService::new(),
                logins: LoginOperationManager::new(),
                parser_transport: Mutex::new(None),
                captcha_poster: Mutex::new(None),
                yescaptcha_api_base: Mutex::new(None),
                target_probe_mode: Mutex::new(TargetProbeMode::Auto),
                enqueue_job_hook: Mutex::new(hook),
                clear_remote_cooldowns_hook: Mutex::new(cooldown_hook),
            }),
        }
    }

    /// Build a lightweight state for Phase 0 `build_app` compatibility tests.
    pub fn lightweight(env: EnvSettings) -> Self {
        let db = Database::new(":memory:");
        let repo = Repository::with_rclone_bin(db.clone(), &env.rclone_bin);
        let secret = if env.secret_key.trim().is_empty() {
            "phdl-lightweight-secret".to_owned()
        } else {
            env.secret_key.clone()
        };
        let auth = AuthManager::from_env(&env, &secret);
        let events = EventBus::new(500, {
            let repo = repo.clone();
            move |text| repo.redact_diagnostic(text)
        });
        let loop_monitor = Arc::new(EventLoopMonitor::new(events.clone()));
        Self::new(
            env,
            db,
            repo,
            auth,
            events,
            loop_monitor,
            AvatarCacheService::default(),
        )
    }

    pub fn runtime(&self) -> &RuntimeStatus {
        &self.inner.runtime
    }

    pub fn set_parser_transport(&self, transport: Option<TaskTransportFn>) {
        *self
            .inner
            .parser_transport
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = transport.clone();
        self.playback.set_parser_transport(transport.clone());
        self.tasks.set_parser_transport(transport);
        self.tasks.set_cookie_ops_deps(Some(self.cookie_ops_deps()));
    }

    pub fn parser_transport(&self) -> Option<TaskTransportFn> {
        self.inner
            .parser_transport
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub fn set_captcha_poster(&self, poster: Option<CaptchaPoster>) {
        *self
            .inner
            .captcha_poster
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = poster;
        self.tasks.set_cookie_ops_deps(Some(self.cookie_ops_deps()));
    }

    pub fn captcha_poster(&self) -> Option<CaptchaPoster> {
        self.inner
            .captcha_poster
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub fn set_yescaptcha_api_base(&self, api_base: Option<String>) {
        *self
            .inner
            .yescaptcha_api_base
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = api_base;
        self.tasks.set_cookie_ops_deps(Some(self.cookie_ops_deps()));
    }

    pub fn yescaptcha_api_base(&self) -> Option<String> {
        self.inner
            .yescaptcha_api_base
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub fn cookie_ops_deps(&self) -> CookieOpsDeps {
        CookieOpsDeps {
            transport: self.parser_transport(),
            captcha_poster: self.captcha_poster(),
            yescaptcha_api_base: self.yescaptcha_api_base(),
            captcha_poll_interval: None,
        }
    }

    pub fn set_target_probe_hook(&self, hook: TargetProbeHook) {
        *self
            .inner
            .target_probe_mode
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = TargetProbeMode::Hook(hook);
    }

    pub fn set_target_probe_real(&self) {
        *self
            .inner
            .target_probe_mode
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = TargetProbeMode::Real;
    }

    pub fn set_target_probe_fallback(&self) {
        *self
            .inner
            .target_probe_mode
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = TargetProbeMode::Fallback;
    }

    pub(crate) fn target_probe_mode(&self) -> TargetProbeMode {
        self.inner
            .target_probe_mode
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub fn set_enqueue_job_hook(&self, hook: EnqueueJobHook) {
        let mut guard = self
            .inner
            .enqueue_job_hook
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = hook;
    }

    pub async fn enqueue_job(
        &self,
        kind: &str,
        label: &str,
        params: Map<String, Value>,
        trigger: &str,
    ) -> AppResult<Option<Value>> {
        let hook = {
            let guard = self
                .inner
                .enqueue_job_hook
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.clone()
        };
        hook(
            kind.to_owned(),
            label.to_owned(),
            params,
            trigger.to_owned(),
        )
        .await
    }

    pub fn set_clear_remote_cooldowns_hook(&self, hook: ClearRemoteCooldownsHook) {
        let mut guard = self
            .inner
            .clear_remote_cooldowns_hook
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = hook;
    }

    pub fn clear_remote_cooldowns(&self, remotes: Option<&[String]>) {
        let hook = {
            let guard = self
                .inner
                .clear_remote_cooldowns_hook
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.clone()
        };
        hook(remotes);
    }

    pub async fn scheduler_next_run_iso(&self) -> Option<String> {
        if let Some(overridden) = self.runtime.scheduler_next_run_override() {
            return overridden;
        }
        if let Some(next) = self.scheduler.next_run_iso().await {
            return Some(next);
        }
        let settings = self.repo.get_settings().await.ok()?;
        if !settings.schedule_enabled {
            return None;
        }
        let (hour, minute) = parse_hhmm(&settings.schedule_time)?;
        let last_run = self.repo.get_scheduler_last_run_date().await.ok().flatten();
        compute_next_run_iso(Local::now(), hour, minute, last_run.as_deref())
    }

    pub async fn temp_files_count(&self) -> i64 {
        if let Some(overridden) = self.runtime.temp_files_count_override() {
            return overridden;
        }
        let tasks = self.tasks.clone();
        tokio::task::spawn_blocking(move || tasks.count_temp_files() as i64)
            .await
            .unwrap_or(0)
    }

    pub async fn disk_usage_for_data_dir(&self) -> (u64, u64) {
        let dir = self.env.resolved_data_dir();
        tokio::task::spawn_blocking(move || disk_usage(&dir))
            .await
            .unwrap_or((0, 0))
    }
}

/// Compute the next local scheduler run timestamp matching `UpdateScheduler.next_run_iso`.
pub fn compute_next_run_iso(
    now: chrono::DateTime<Local>,
    hour: u8,
    minute: u8,
    last_run: Option<&str>,
) -> Option<String> {
    let today = now.date_naive();
    let today_text = today.format("%Y-%m-%d").to_string();
    let already_ran = last_run == Some(today_text.as_str());
    let day = if already_ran {
        today + Duration::days(1)
    } else {
        today
    };
    let naive = day.and_hms_opt(u32::from(hour), u32::from(minute), 0)?;
    let scheduled = match Local.from_local_datetime(&naive) {
        chrono::LocalResult::Single(dt) => dt,
        chrono::LocalResult::Ambiguous(first, _) => first,
        chrono::LocalResult::None => return None,
    };
    let due = !already_ran && scheduled <= now;
    let result = if due { now } else { scheduled };
    Some(result.to_rfc3339_opts(SecondsFormat::Secs, false))
}
