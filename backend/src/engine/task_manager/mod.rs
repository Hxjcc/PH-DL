//! In-process async task queue, download-to-upload streaming pipeline, and
//! auto-update runner.
//!
//! Semantic port of `backend/app/engine/task_manager.py`.

pub mod executors;
pub mod helpers;
pub mod pipeline;

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use chrono::Local;
use serde_json::{Map, Value, json};
use thiserror::Error;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::config::{EnvSettings, RuntimeSettings};
use crate::db::repo::{
    Repository, TargetUpsert, job_scan_incomplete, job_uses_item_counts, normalize_site,
};
use crate::engine::disk_scheduler::{DiskUsageFn, monotonic_seconds};
use crate::error::{AppError, AppResult};
use crate::events::EventBus;
use crate::parsers::client::{
    CancelFlag, FetchOptions, TaskHttpClientConfig, TaskHttpContext, TaskTransportFn,
};
use crate::parsers::pornhub::target::{
    PH_ORIGIN, SubscribeAction, SubscribeResult, extract_subscribe_action, subscribe_from_action,
};
use crate::parsers::xhamster::subscriptions::extract_xhamster_subscribe_action_from_html;
use crate::parsers::xhamster::url::{build_xhamster_profile_url, is_xhamster_url};
use crate::parsers::xhamster::video::xh_headers;
use crate::services::cookie_ops::{
    CookieOpsDeps, LoginOptions, LoginResult, check_cookie_valid_with_deps_cancel,
    check_xhamster_cookie_valid_with_deps_cancel, format_cookie_valid_message,
    login_and_get_cookies, login_xhamster_and_get_cookies, prefer_cased_username,
};
use crate::services::downloader::{DownloadOutcome, Mp4DownloadOptions};
use crate::services::notifier::send_serverchan;
use crate::services::uploader::classify_rclone_limit_kind;
use crate::state::RuntimeStatus;

use self::helpers::{
    TempFileEntry, build_resume_item_resets, clear_temp_files_in, count_temp_files_in,
    effective_auto_upload, item_site, json_bool, json_i64, json_str, list_temp_files_in,
    parse_i64_list, parse_string_list,
};

pub const REMOTE_UPLOAD_LIMIT_COOLDOWN_SECONDS: f64 = 6.0 * 3600.0;
pub const REMOTE_STORAGE_FULL_COOLDOWN_SECONDS: f64 = 24.0 * 3600.0;
/// Upper bound used when rendering cooldown hints so absurd or non-finite
/// clock values can never overflow the readable local-time calculation.
const MAX_COOLDOWN_HINT_SECONDS: f64 = 30.0 * 24.0 * 3600.0;

#[derive(Debug, Error)]
#[error("任务终态写入失败: {0}")]
struct FinishError(#[source] anyhow::Error);

#[derive(Debug, Error, Clone)]
#[error("{0}")]
pub struct TempFilesInUse(pub String);

/// Per-site credential preparation outcome for update-check jobs.
///
/// A failure is scoped to the sites/target types that actually require the
/// credentials instead of failing the whole job before scanning starts.
#[derive(Debug, Clone, Default)]
pub(crate) struct SiteAuthState {
    pub(crate) ph_error: Option<String>,
    pub(crate) xh_error: Option<String>,
}

pub type DownloadOverrideFn = Arc<
    dyn Fn(Mp4DownloadOptions) -> Pin<Box<dyn Future<Output = DownloadOutcome> + Send>>
        + Send
        + Sync,
>;
pub type ProbeSizeOverrideFn = Arc<
    dyn Fn(String) -> Pin<Box<dyn Future<Output = (Option<u64>, Option<u16>)> + Send>>
        + Send
        + Sync,
>;
/// Injectable clock (seconds) used by remote-cooldown bookkeeping.
pub type NowSecondsFn = Arc<dyn Fn() -> f64 + Send + Sync>;

/// Optional injectable overrides for deterministic offline tests.
#[derive(Clone, Default)]
pub struct TaskManagerDeps {
    pub transport: Option<TaskTransportFn>,
    pub cookie_ops_deps: Option<CookieOpsDeps>,
    pub ffmpeg_bin: Option<String>,
    pub disk_usage_fn: Option<DiskUsageFn>,
    pub download_override: Option<DownloadOverrideFn>,
    pub probe_size_override: Option<ProbeSizeOverrideFn>,
    pub now_seconds_fn: Option<NowSecondsFn>,
}

#[derive(Default)]
struct QueueState {
    queue: VecDeque<(i64, u64)>,
    pending_tokens: HashMap<i64, u64>,
    enqueue_seq: u64,
    current_job_id: Option<i64>,
    current_cancel: Option<CancelFlag>,
    cancelling_job_id: Option<i64>,
    finalizing_job_id: Option<i64>,
    current_halt_reason: String,
    current_xh_ctx: Option<Arc<TaskHttpContext>>,
    remote_cooldowns: HashMap<String, (f64, String)>,
    rr_remote_cursor: usize,
    pending_upload_cursor: Option<(String, String)>,
    temp_count_cache: Option<(Instant, Option<SystemTime>, usize)>,
}

struct TaskManagerInner {
    env: EnvSettings,
    repo: Repository,
    events: EventBus,
    runtime: RuntimeStatus,
    deps: Mutex<TaskManagerDeps>,
    state: Mutex<QueueState>,
    queue_lock: Arc<tokio::sync::Mutex<()>>,
    resync_queue: AtomicBool,
    queue_recovered: AtomicBool,
    queue_notify: Notify,
    worker_task: Mutex<Option<JoinHandle<()>>>,
    stopping: AtomicBool,
    worker_degraded: AtomicBool,
}

/// Cloneable handle to the in-process async task orchestrator.
#[derive(Clone)]
pub struct TaskManager {
    inner: Arc<TaskManagerInner>,
}

/// Result of preparing the configured rclone chain for a job.
///
/// Preparing the chain never mutates active cooldowns; the structure exposes
/// the full chain, the remotes skipped because they are still cooling down,
/// whether the whole chain is cooling down, and the earliest recovery time.
#[derive(Debug, Clone, Default)]
pub(crate) struct RcloneChainPreparation {
    /// Configured remote chain in priority order.
    pub(crate) chain: Vec<String>,
    /// Remotes that are still inside an active cooldown window.
    pub(crate) skipped: Vec<String>,
    /// True when every remote in the chain is cooling down.
    pub(crate) all_cooled_down: bool,
    /// Earliest recovery time across the cooled remotes, expressed as seconds
    /// remaining from the moment the chain was prepared.
    pub(crate) earliest_recovery_in: Option<f64>,
}

impl RcloneChainPreparation {
    /// Chain label used in logs and job errors.
    pub(crate) fn chain_label(&self) -> String {
        self.chain.join(", ")
    }

    /// Earliest recovery hint: relative remaining time plus the readable
    /// local wall-clock time.
    pub(crate) fn recovery_hint(&self) -> String {
        format_cooldown_recovery_hint(self.earliest_recovery_in.unwrap_or(0.0))
    }

    /// Clear message used when the whole chain is cooling down.
    pub(crate) fn all_cooled_down_message(&self) -> String {
        format!(
            "网盘链（{}）全部处于限额冷却中，最早解封时间：{}；已保留本地文件为待补传状态，本次未发起上传",
            self.chain_label(),
            self.recovery_hint()
        )
    }
}

/// Format a cooldown remainder as relative time plus readable local time.
pub(crate) fn format_cooldown_recovery_hint(remaining_seconds: f64) -> String {
    let remaining = if remaining_seconds.is_finite() {
        remaining_seconds.clamp(0.0, MAX_COOLDOWN_HINT_SECONDS)
    } else {
        0.0
    };
    let total_seconds = remaining.ceil() as i64;
    let hours = total_seconds / 3600;
    let minutes = (total_seconds % 3600) / 60;
    let seconds = total_seconds % 60;
    let relative = if hours > 0 && minutes > 0 {
        format!("{hours} 小时 {minutes} 分")
    } else if hours > 0 {
        format!("{hours} 小时")
    } else if minutes > 0 {
        format!("{minutes} 分 {seconds} 秒")
    } else {
        format!("{seconds} 秒")
    };
    let local_time = Local::now() + chrono::Duration::seconds(total_seconds);
    format!(
        "约 {relative}后（本地时间 {}）",
        local_time.format("%Y-%m-%d %H:%M:%S")
    )
}

impl TaskManager {
    pub fn new(
        env: EnvSettings,
        repo: Repository,
        events: EventBus,
        runtime: RuntimeStatus,
    ) -> Self {
        Self {
            inner: Arc::new(TaskManagerInner {
                env,
                repo,
                events,
                runtime,
                deps: Mutex::new(TaskManagerDeps::default()),
                state: Mutex::new(QueueState::default()),
                queue_lock: Arc::new(tokio::sync::Mutex::new(())),
                resync_queue: AtomicBool::new(false),
                // No restore has been attempted yet; a failed restore flips
                // this to false until the worker successfully reads the queue.
                queue_recovered: AtomicBool::new(true),
                queue_notify: Notify::new(),
                worker_task: Mutex::new(None),
                stopping: AtomicBool::new(false),
                worker_degraded: AtomicBool::new(false),
            }),
        }
    }

    pub fn env(&self) -> &EnvSettings {
        &self.inner.env
    }

    pub fn repo(&self) -> &Repository {
        &self.inner.repo
    }

    pub fn events(&self) -> &EventBus {
        &self.inner.events
    }

    pub fn runtime(&self) -> &RuntimeStatus {
        &self.inner.runtime
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, QueueState> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn lock_deps(&self) -> std::sync::MutexGuard<'_, TaskManagerDeps> {
        self.inner
            .deps
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn set_parser_transport(&self, transport: Option<TaskTransportFn>) {
        self.lock_deps().transport = transport;
    }

    pub fn set_cookie_ops_deps(&self, deps: Option<CookieOpsDeps>) {
        self.lock_deps().cookie_ops_deps = deps;
    }

    pub fn set_ffmpeg_bin(&self, ffmpeg_bin: Option<String>) {
        self.lock_deps().ffmpeg_bin = ffmpeg_bin;
    }

    pub fn set_disk_usage_fn(&self, usage_fn: Option<DiskUsageFn>) {
        self.lock_deps().disk_usage_fn = usage_fn;
    }

    pub fn set_download_override(&self, hook: Option<DownloadOverrideFn>) {
        self.lock_deps().download_override = hook;
    }

    pub fn set_probe_size_override(&self, hook: Option<ProbeSizeOverrideFn>) {
        self.lock_deps().probe_size_override = hook;
    }

    /// Override the clock used by remote-cooldown bookkeeping. Production uses
    /// the process monotonic clock; tests may inject a controllable fake clock.
    pub fn set_now_seconds_fn(&self, now_fn: Option<NowSecondsFn>) {
        self.lock_deps().now_seconds_fn = now_fn;
    }

    fn now_seconds(&self) -> f64 {
        let now_fn = self.lock_deps().now_seconds_fn.clone();
        match now_fn {
            Some(now_fn) => now_fn(),
            None => monotonic_seconds(),
        }
    }

    pub(crate) fn deps_snapshot(&self) -> TaskManagerDeps {
        self.lock_deps().clone()
    }

    fn sync_runtime_counts(&self, state: &QueueState) {
        self.inner.runtime.set_current_job_id(state.current_job_id);
        self.inner
            .runtime
            .set_cancelling_job_id(state.cancelling_job_id);
        self.inner
            .runtime
            .set_queued_count(state.pending_tokens.len() as i64);
    }

    pub fn current_job_id(&self) -> Option<i64> {
        self.lock_state().current_job_id
    }

    pub fn cancelling_job_id(&self) -> Option<i64> {
        self.lock_state().cancelling_job_id
    }

    pub fn queued_count(&self) -> usize {
        self.lock_state().pending_tokens.len()
    }

    pub fn worker_healthy(&self) -> bool {
        if self.inner.stopping.load(Ordering::SeqCst)
            || self.inner.worker_degraded.load(Ordering::SeqCst)
        {
            return false;
        }
        let slot = self
            .inner
            .worker_task
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match slot.as_ref() {
            None => true,
            Some(handle) => !handle.is_finished(),
        }
    }

    pub fn queue_recovered(&self) -> bool {
        self.inner.queue_recovered.load(Ordering::SeqCst)
    }

    // ------------------------------------------------------------------
    // Remote cooldown & multi-remote selection
    // ------------------------------------------------------------------
    pub fn clear_remote_cooldowns(&self, remotes: Option<&[String]>) {
        let mut state = self.lock_state();
        match remotes {
            None => {
                state.remote_cooldowns.clear();
                state.rr_remote_cursor = 0;
            }
            Some(list) => {
                for remote in list {
                    let key = remote.trim().trim_end_matches(':').to_lowercase();
                    if !key.is_empty() {
                        state.remote_cooldowns.remove(&key);
                    }
                }
            }
        }
    }

    pub fn get_remote_cooldowns_snapshot(&self) -> Map<String, Value> {
        let now = self.now_seconds();
        let mut state = self.lock_state();
        state.remote_cooldowns.retain(|_, (until, _)| *until > now);
        let mut out = Map::new();
        for (key, (until, reason)) in &state.remote_cooldowns {
            let remaining = (*until - now).max(0.0) as i64;
            out.insert(
                key.clone(),
                json!({
                    "remaining_seconds": remaining,
                    "reason": reason,
                }),
            );
        }
        out
    }

    pub(crate) fn effective_rclone_chain(&self, settings: &RuntimeSettings) -> Vec<String> {
        let chain = settings.rclone_remote_chain();
        if !chain.is_empty() {
            return chain;
        }
        let fallback = settings.rclone_remote.trim().trim_end_matches(':');
        if fallback.is_empty() {
            vec!["pikpak".to_owned()]
        } else {
            vec![fallback.to_owned()]
        }
    }

    fn is_remote_on_cooldown_in(state: &mut QueueState, remote: &str, now: f64) -> bool {
        let key = remote.trim().trim_end_matches(':').to_lowercase();
        if key.is_empty() {
            return false;
        }
        if let Some((until, _)) = state.remote_cooldowns.get(&key) {
            if *until <= now {
                state.remote_cooldowns.remove(&key);
                return false;
            }
            return true;
        }
        false
    }

    pub(crate) fn mark_remote_exhausted(&self, remote: &str, reason: &str) -> bool {
        let key = remote.trim().trim_end_matches(':').to_lowercase();
        if key.is_empty() {
            return false;
        }
        let now = self.now_seconds();
        let mut state = self.lock_state();
        let was_active = state
            .remote_cooldowns
            .get(&key)
            .is_some_and(|(until, _)| *until > now);
        let kind = classify_rclone_limit_kind(reason);
        let duration = if kind == "storage_full" {
            REMOTE_STORAGE_FULL_COOLDOWN_SECONDS
        } else {
            REMOTE_UPLOAD_LIMIT_COOLDOWN_SECONDS
        };
        state
            .remote_cooldowns
            .insert(key, (now + duration, reason.to_owned()));
        !was_active
    }

    /// Prepare the configured remote chain for a job.
    ///
    /// Preparing the chain never clears active cooldowns: they only end when
    /// they expire, when the user changes remote settings, or when an explicit
    /// manual reset/retest clears them. When every remote in the chain is
    /// still cooling down the returned status reports the whole-chain
    /// cooldown together with the earliest recovery time while leaving the
    /// cooldown table untouched.
    pub(crate) fn prepare_rclone_chain_for_job(
        &self,
        settings: &RuntimeSettings,
    ) -> RcloneChainPreparation {
        let chain = self.effective_rclone_chain(settings);
        let now = self.now_seconds();
        let mut state = self.lock_state();
        let mut skipped = Vec::new();
        let mut earliest_recovery_at: Option<f64> = None;
        for remote in &chain {
            let key = remote.trim().trim_end_matches(':').to_lowercase();
            if key.is_empty() {
                continue;
            }
            let until = match state.remote_cooldowns.get(&key) {
                Some((until, _)) => *until,
                None => continue,
            };
            if until <= now {
                state.remote_cooldowns.remove(&key);
                continue;
            }
            skipped.push(remote.clone());
            earliest_recovery_at = Some(match earliest_recovery_at {
                Some(current) if current <= until => current,
                _ => until,
            });
        }
        let all_cooled_down = !chain.is_empty() && skipped.len() >= chain.len();
        let earliest_recovery_in = earliest_recovery_at.map(|until| (until - now).max(0.0));
        drop(state);
        RcloneChainPreparation {
            chain,
            skipped,
            all_cooled_down,
            earliest_recovery_in,
        }
    }

    pub(crate) fn pick_upload_remote(
        &self,
        settings: &RuntimeSettings,
        exclude: Option<&HashSet<String>>,
        advance_cursor: bool,
    ) -> Option<String> {
        let chain = self.effective_rclone_chain(settings);
        let excluded: HashSet<String> = exclude
            .map(|set| set.iter().map(|r| r.to_lowercase()).collect())
            .unwrap_or_default();
        let now = self.now_seconds();
        let mut state = self.lock_state();
        let available: Vec<String> = chain
            .into_iter()
            .filter(|r| {
                !excluded.contains(&r.to_lowercase())
                    && !Self::is_remote_on_cooldown_in(&mut state, r, now)
            })
            .collect();
        if available.is_empty() {
            return None;
        }
        if settings.rclone_remote_strategy == "round_robin" && available.len() > 1 {
            let idx = state.rr_remote_cursor % available.len();
            if advance_cursor {
                state.rr_remote_cursor = state.rr_remote_cursor.wrapping_add(1);
            }
            return Some(available[idx].clone());
        }
        Some(available[0].clone())
    }

    pub(crate) fn current_halt_reason(&self) -> String {
        self.lock_state().current_halt_reason.clone()
    }

    pub(crate) fn set_current_halt_reason(&self, reason: String) {
        self.lock_state().current_halt_reason = reason;
    }

    pub(crate) fn current_xh_ctx(&self) -> Option<Arc<TaskHttpContext>> {
        self.lock_state().current_xh_ctx.clone()
    }

    pub(crate) fn take_pending_upload_cursor(&self) -> Option<(String, String)> {
        self.lock_state().pending_upload_cursor.clone()
    }

    pub(crate) fn set_pending_upload_cursor(&self, cursor: Option<(String, String)>) {
        self.lock_state().pending_upload_cursor = cursor;
    }

    // ------------------------------------------------------------------
    // Worker lifecycle & queue management
    // ------------------------------------------------------------------
    pub fn start(&self) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let mut slot = self
            .inner
            .worker_task
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if slot.as_ref().is_some_and(|h| !h.is_finished()) {
            return;
        }
        self.inner.stopping.store(false, Ordering::SeqCst);
        self.inner.worker_degraded.store(false, Ordering::SeqCst);
        self.inner.runtime.set_worker_healthy(true);
        let mgr = self.clone();
        *slot = Some(handle.spawn(async move {
            mgr.supervise_worker().await;
        }));
    }

    pub fn begin_shutdown(&self) {
        self.inner.stopping.store(true, Ordering::SeqCst);
        {
            let state = self.lock_state();
            if let Some(flag) = state.current_cancel.as_ref() {
                flag.cancel();
            }
        }
        self.inner.queue_notify.notify_waiters();
    }

    pub async fn stop(&self) {
        self.begin_shutdown();
        let handle = {
            let mut slot = self
                .inner
                .worker_task
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            slot.take()
        };
        if let Some(mut handle) = handle
            && tokio::time::timeout(Duration::from_secs(5), &mut handle)
                .await
                .is_err()
        {
            handle.abort();
            let _ = handle.await;
        }
        self.inner.runtime.set_worker_healthy(false);
    }

    fn enqueue_in(&self, state: &mut QueueState, job_id: i64) {
        state.enqueue_seq = state.enqueue_seq.wrapping_add(1);
        let token = state.enqueue_seq;
        state.pending_tokens.insert(job_id, token);
        state.queue.push_back((job_id, token));
        self.sync_runtime_counts(state);
        self.inner.queue_notify.notify_one();
    }

    fn discard_stale_tokens_in(state: &mut QueueState) {
        if state.queue.len() <= state.pending_tokens.len() + 64 {
            return;
        }
        let tokens = &state.pending_tokens;
        state
            .queue
            .retain(|(job_id, token)| tokens.get(job_id) == Some(token));
    }

    pub async fn restore_queued_jobs(&self) -> AppResult<usize> {
        let _guard = self.inner.queue_lock.lock().await;
        let ids = match self.inner.repo.list_queued_job_ids().await {
            Ok(ids) => ids,
            Err(err) => {
                self.inner.queue_recovered.store(false, Ordering::SeqCst);
                self.inner.resync_queue.store(true, Ordering::SeqCst);
                self.inner.queue_notify.notify_one();
                return Err(err.into());
            }
        };
        let mut state = self.lock_state();
        let mut restored = 0usize;
        for job_id in ids {
            if !state.pending_tokens.contains_key(&job_id) && state.current_job_id != Some(job_id) {
                self.enqueue_in(&mut state, job_id);
                restored += 1;
            }
        }
        self.inner.queue_recovered.store(true, Ordering::SeqCst);
        self.inner.resync_queue.store(false, Ordering::SeqCst);
        Ok(restored)
    }

    // A dropped HTTP request must not interrupt registration after SQLite commits.
    async fn queue_change<T: Send + 'static>(
        &self,
        operation: impl Future<Output = AppResult<T>> + Send + 'static,
    ) -> AppResult<T> {
        let mgr = self.clone();
        tokio::spawn(async move {
            let result = operation.await;
            if matches!(&result, Err(AppError::Internal(_))) {
                mgr.inner.resync_queue.store(true, Ordering::SeqCst);
                mgr.inner.queue_notify.notify_one();
            }
            result
        })
        .await
        .map_err(anyhow::Error::from)?
    }

    pub async fn enqueue_job(
        &self,
        kind: &str,
        label: &str,
        params: Map<String, Value>,
        trigger: &str,
    ) -> AppResult<Map<String, Value>> {
        let mgr = self.clone();
        let (kind, label, trigger) = (kind.to_owned(), label.to_owned(), trigger.to_owned());
        self.queue_change(
            async move { mgr.enqueue_job_inner(&kind, &label, params, &trigger).await },
        )
        .await
    }

    async fn enqueue_job_inner(
        &self,
        kind: &str,
        label: &str,
        params: Map<String, Value>,
        trigger: &str,
    ) -> AppResult<Map<String, Value>> {
        let job = {
            let _guard = self.inner.queue_lock.lock().await;
            let job = self
                .inner
                .repo
                .create_job_with_trigger(kind, label, &params, trigger)
                .await?;
            let job_id = json_i64(&job, "id");
            {
                let mut state = self.lock_state();
                self.enqueue_in(&mut state, job_id);
            }
            job
        };
        let job_id = json_i64(&job, "id");
        let summary = self.inner.events.job_summary(&job);
        self.inner
            .events
            .broadcast("job_updated", Value::Object(job.clone()));
        self.inner.events.broadcast("overview_changed", json!({}));
        self.inner
            .events
            .emit_log("INFO", &format!("任务已入队: {label}"), Some(job_id));
        Ok(summary)
    }

    /// Atomically create/update a target and its initial baseline job, then
    /// register the job in the in-memory queue and notify subscribers.
    pub async fn enqueue_target_with_baseline(
        &self,
        spec: &TargetUpsert,
        pages: &str,
    ) -> AppResult<(Map<String, Value>, Option<Map<String, Value>>)> {
        let mgr = self.clone();
        let spec = spec.clone();
        let pages = pages.to_owned();
        self.queue_change(
            async move { mgr.enqueue_target_with_baseline_inner(&spec, &pages).await },
        )
        .await
    }

    async fn enqueue_target_with_baseline_inner(
        &self,
        spec: &TargetUpsert,
        pages: &str,
    ) -> AppResult<(Map<String, Value>, Option<Map<String, Value>>)> {
        let (target, job) = {
            let _guard = self.inner.queue_lock.lock().await;
            let (target, job) = self
                .inner
                .repo
                .upsert_target_with_baseline_job(spec, "", pages, "manual")
                .await?;
            if let Some(job) = job.as_ref() {
                let job_id = json_i64(job, "id");
                let mut state = self.lock_state();
                self.enqueue_in(&mut state, job_id);
            }
            (target, job)
        };
        let summary = if let Some(job) = job.as_ref() {
            let job_id = json_i64(job, "id");
            let summary = self.inner.events.job_summary(job);
            self.inner
                .events
                .broadcast("job_updated", Value::Object(job.clone()));
            self.inner.events.broadcast("overview_changed", json!({}));
            self.inner.events.emit_log(
                "INFO",
                &format!("任务已入队: {}", json_str(job, "label")),
                Some(job_id),
            );
            Some(summary)
        } else {
            None
        };
        Ok((target, summary))
    }

    pub async fn enqueue_existing_target_baseline(
        &self,
        target_id: i64,
        pages: String,
    ) -> AppResult<(Map<String, Value>, bool)> {
        let mgr = self.clone();
        self.queue_change(async move {
            let _guard = mgr.inner.queue_lock.lock().await;
            let (job, reused) = mgr
                .repo()
                .queue_existing_target_baseline(target_id, pages)
                .await?
                .ok_or_else(|| AppError::NotFound("目标不存在".to_owned()))?;
            if !reused {
                let id = json_i64(&job, "id");
                mgr.enqueue_in(&mut mgr.lock_state(), id);
                mgr.events().emit_log(
                    "INFO",
                    &format!("任务已入队: {}", json_str(&job, "label")),
                    Some(id),
                );
            }
            let summary = mgr.events().job_summary(&job);
            mgr.events().broadcast("job_updated", Value::Object(job));
            mgr.events()
                .broadcast("targets_changed", json!({"affects_history": false}));
            mgr.events().broadcast("overview_changed", json!({}));
            Ok((summary, reused))
        })
        .await
    }

    pub async fn enqueue_scheduled_job(&self, date: &str) -> AppResult<Option<i64>> {
        let mgr = self.clone();
        let date = date.to_owned();
        self.queue_change(async move { mgr.enqueue_scheduled_job_inner(&date).await })
            .await
    }

    async fn enqueue_scheduled_job_inner(&self, date: &str) -> AppResult<Option<i64>> {
        let job = {
            let _guard = self.inner.queue_lock.lock().await;
            let Some(job) = self.inner.repo.create_scheduled_job(date).await? else {
                return Ok(None);
            };
            let job_id = json_i64(&job, "id");
            {
                let mut state = self.lock_state();
                self.enqueue_in(&mut state, job_id);
            }
            job
        };
        let job_id = json_i64(&job, "id");
        self.inner
            .events
            .broadcast("job_updated", Value::Object(job));
        self.inner.events.broadcast("overview_changed", json!({}));
        Ok(Some(job_id))
    }

    pub async fn cancel_job(&self, job_id: i64) -> AppResult<bool> {
        let updated = {
            let _guard = self.inner.queue_lock.lock().await;
            let active_action = {
                let mut state = self.lock_state();
                if state.current_job_id == Some(job_id)
                    && let Some(cancel) = state.current_cancel.clone()
                {
                    if state.finalizing_job_id == Some(job_id) {
                        Some(Err(()))
                    } else {
                        let first_time = state.cancelling_job_id != Some(job_id);
                        cancel.cancel();
                        state.cancelling_job_id = Some(job_id);
                        self.sync_runtime_counts(&state);
                        Some(Ok(first_time))
                    }
                } else {
                    None
                }
            };
            if let Some(outcome) = active_action {
                match outcome {
                    Err(()) => return Ok(false),
                    Ok(first_time) => {
                        self.inner.events.set_job_cancelling(job_id);
                        self.inner.events.clear_job_progress(job_id);
                        if first_time {
                            self.inner.events.emit_log(
                                "INFO",
                                "收到停止指令，正在安全中止当前任务...",
                                Some(job_id),
                            );
                            self.inner.events.broadcast("overview_changed", json!({}));
                        }
                        return Ok(true);
                    }
                }
            }
            let updated = self.inner.repo.cancel_queued_job(job_id).await?;
            if updated.is_some() {
                let mut state = self.lock_state();
                state.pending_tokens.remove(&job_id);
                Self::discard_stale_tokens_in(&mut state);
                self.sync_runtime_counts(&state);
            }
            updated
        };
        if let Some(updated) = updated {
            self.inner
                .events
                .broadcast("job_updated", Value::Object(updated));
            self.inner
                .events
                .broadcast("job_items_changed", json!({"job_id": job_id}));
            self.inner.events.broadcast("overview_changed", json!({}));
            self.inner
                .events
                .emit_log("WARNING", "已取消排队中的任务", Some(job_id));
            return Ok(true);
        }
        Ok(false)
    }

    pub async fn resume_job_in_place(&self, job_id: i64) -> AppResult<Map<String, Value>> {
        let mgr = self.clone();
        self.queue_change(async move { mgr.resume_job_in_place_inner(job_id).await })
            .await
    }

    async fn resume_job_in_place_inner(&self, job_id: i64) -> AppResult<Map<String, Value>> {
        let active_error = "运行或排队中的任务无法重试，请先停止";
        let requeued = {
            let _guard = self.inner.queue_lock.lock().await;
            let Some(job) = self.inner.repo.get_job(job_id).await? else {
                return Err(AppError::NotFound("源任务不存在".to_owned()));
            };
            let status = json_str(&job, "status").to_owned();
            let is_active = matches!(status.as_str(), "queued" | "scanning" | "running")
                || self.current_job_id() == Some(job_id);
            if is_active {
                return Err(AppError::Conflict(active_error.to_owned()));
            }
            let kind = json_str(&job, "kind").to_owned();
            let params = job
                .get("params")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default();
            let export_only = json_bool(&params, "export_only");
            let replayable = matches!(status.as_str(), "cancelled" | "failed" | "partial_failed");
            let mut item_resets: Option<HashMap<i64, Map<String, Value>>> = None;

            let mode = if kind == "enrich_metadata" {
                let count = self
                    .inner
                    .repo
                    .count_baseline_metadata_candidates("", None)
                    .await?;
                if count == 0 && !replayable {
                    return Err(AppError::BadRequest(
                        "没有仍需补全元数据的基线视频".to_owned(),
                    ));
                }
                "enrich".to_owned()
            } else {
                let settings = self.inner.repo.get_settings().await?;
                let auto_upload = effective_auto_upload(&params, &settings);
                let retryable = self
                    .inner
                    .repo
                    .list_retryable_job_items(job_id, auto_upload)
                    .await?;
                let error_message = json_str(&job, "error_message");
                let has_scan_gap =
                    error_message.contains("扫描未完成") || error_message.contains("目标检查失败");
                let mode = if replayable
                    && (export_only
                        || matches!(kind.as_str(), "baseline_sync" | "check_updates")
                        || (has_scan_gap && kind != "retry_items")
                        || retryable.is_empty())
                {
                    "rescan".to_owned()
                } else if !retryable.is_empty() {
                    "items".to_owned()
                } else {
                    return Err(AppError::BadRequest(
                        "该任务没有失败或未完成的条目".to_owned(),
                    ));
                };
                if mode == "items"
                    || (mode == "rescan"
                        && matches!(
                            kind.as_str(),
                            "manual_target" | "manual_urls" | "auto_update" | "resume_temp"
                        ))
                {
                    let temp_root = self.inner.env.temp_dir();
                    let resets = tokio::task::spawn_blocking(move || {
                        build_resume_item_resets(&retryable, &temp_root)
                    })
                    .await
                    .unwrap_or_default();
                    item_resets = Some(resets);
                }
                mode
            };

            let mut patch = Map::new();
            patch.insert("resume_mode".to_owned(), Value::String(mode));
            // #30: a check_updates replay is a fresh scan; the previous round's
            // export links and derived counts must not survive the requeue.
            let clear_export_text = export_only || kind == "check_updates";
            let requeued = self
                .inner
                .repo
                .requeue_job_in_place(job_id, &patch, clear_export_text, item_resets.as_ref())
                .await?;
            let Some(requeued) = requeued else {
                if self.inner.repo.get_job(job_id).await?.is_none() {
                    return Err(AppError::NotFound("源任务不存在".to_owned()));
                }
                return Err(AppError::Conflict(active_error.to_owned()));
            };
            {
                let mut state = self.lock_state();
                self.enqueue_in(&mut state, job_id);
            }
            requeued
        };
        let label = json_str(&requeued, "label").to_owned();
        let summary = self.inner.events.job_summary(&requeued);
        self.inner
            .events
            .broadcast("job_updated", Value::Object(requeued));
        self.inner
            .events
            .broadcast("job_items_changed", json!({"job_id": job_id}));
        self.inner.events.broadcast("overview_changed", json!({}));
        self.inner
            .events
            .emit_log("INFO", &format!("原任务已重新入队: {label}"), Some(job_id));
        Ok(summary)
    }

    async fn supervise_worker(&self) {
        while !self.inner.stopping.load(Ordering::SeqCst) {
            if let Err(err) = self.worker_loop().await {
                self.inner.worker_degraded.store(true, Ordering::SeqCst);
                self.inner.runtime.set_worker_healthy(false);
                self.inner.events.emit_log(
                    "ERROR",
                    &format!("任务队列异常，等待存储恢复: {err}"),
                    None,
                );
            } else {
                return;
            }
            let mut delay = 0.5_f64;
            while !self.inner.stopping.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_secs_f64(delay)).await;
                if self.inner.stopping.load(Ordering::SeqCst) {
                    return;
                }
                if self.inner.repo.recover_interrupted_jobs().await.is_ok() {
                    if let Some(job_id) = self.current_job_id() {
                        self.publish_job_finished(job_id, None);
                    }
                    if self.restore_queued_jobs().await.is_ok() {
                        self.inner.worker_degraded.store(false, Ordering::SeqCst);
                        self.inner.runtime.set_worker_healthy(true);
                        self.inner.events.broadcast("resync_required", json!({}));
                        break;
                    }
                }
                self.inner
                    .events
                    .emit_log("WARNING", "任务队列恢复失败，稍后重试", None);
                delay = (delay * 2.0).min(30.0);
            }
        }
    }

    async fn next_queued_item(&self) -> anyhow::Result<Option<(i64, u64)>> {
        loop {
            if self.inner.stopping.load(Ordering::SeqCst) {
                return Ok(None);
            }
            if self.inner.resync_queue.swap(false, Ordering::SeqCst) {
                self.restore_queued_jobs().await?;
            }
            let notified = self.inner.queue_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self.lock_state();
                if let Some(pair) = state.queue.pop_front() {
                    return Ok(Some(pair));
                }
            }
            if self.inner.stopping.load(Ordering::SeqCst) {
                return Ok(None);
            }
            notified.await;
        }
    }

    async fn worker_loop(&self) -> anyhow::Result<()> {
        while !self.inner.stopping.load(Ordering::SeqCst) {
            let Some((job_id, token)) = self.next_queued_item().await? else {
                return Ok(());
            };
            let cancel_flag = CancelFlag::new();
            let should_run = {
                let _guard = self.inner.queue_lock.lock().await;
                let mut state = self.lock_state();
                if state.pending_tokens.get(&job_id) != Some(&token) {
                    false
                } else if self.inner.stopping.load(Ordering::SeqCst) {
                    state.queue.push_front((job_id, token));
                    return Ok(());
                } else {
                    state.pending_tokens.remove(&job_id);
                    state.current_job_id = Some(job_id);
                    state.current_cancel = Some(cancel_flag.clone());
                    state.current_halt_reason.clear();
                    state.current_xh_ctx = None;
                    self.sync_runtime_counts(&state);
                    true
                }
            };
            if !should_run {
                continue;
            }
            self.run_job(job_id, cancel_flag).await?;
            let _ = self.inner.repo.prune_old_jobs(200).await;
        }
        Ok(())
    }

    async fn commit_job(
        &self,
        job_id: i64,
        status: &str,
        message: &str,
        cancel_items: bool,
        cancel_flag: Option<CancelFlag>,
    ) -> anyhow::Result<Option<Map<String, Value>>> {
        let mut attempt = 0;
        loop {
            let mgr = self.clone();
            let on_finalizing = Box::new(move || {
                mgr.lock_state().finalizing_job_id = Some(job_id);
            });
            let cancel_requested = cancel_flag
                .clone()
                .filter(|_| self.current_halt_reason().is_empty())
                .map(|flag| {
                    Box::new(move || flag.is_cancelled()) as Box<dyn FnOnce() -> bool + Send>
                });
            let result = self
                .inner
                .repo
                .finish_job_with_callbacks(
                    job_id,
                    status,
                    message,
                    cancel_items,
                    cancel_requested,
                    Some(on_finalizing),
                )
                .await;
            match result {
                Ok(finished) => return Ok(finished),
                Err(err) if attempt >= 3 => return Err(FinishError(err).into()),
                Err(_) => {
                    self.lock_state().finalizing_job_id = None;
                    tokio::time::sleep(Duration::from_millis(100 << attempt)).await;
                    attempt += 1;
                }
            }
        }
    }

    async fn cancel_active_job(
        &self,
        job_id: i64,
        message: &str,
    ) -> anyhow::Result<Option<Map<String, Value>>> {
        let Some(job) = self.inner.repo.get_job(job_id).await? else {
            return Ok(None);
        };
        let job_error = json_str(&job, "error_message");
        let final_msg = if job_scan_incomplete(&job)
            || job_error.contains("扫描未完成")
            || job_error.contains("目标检查失败")
        {
            format!("扫描未完成，{message}")
        } else {
            message.to_owned()
        };
        self.commit_job(job_id, "cancelled", &final_msg, true, None)
            .await
    }

    async fn fail_job(
        &self,
        job_id: i64,
        err_msg: &str,
    ) -> anyhow::Result<Option<Map<String, Value>>> {
        self.inner.events.emit_log(
            "ERROR",
            &format!("任务执行发生未捕获异常: {err_msg}"),
            Some(job_id),
        );
        for attempt in 0..5 {
            match self.inner.repo.get_job(job_id).await {
                Ok(Some(job)) => {
                    let status = json_str(&job, "status");
                    if status == "queued" {
                        let _guard = self.inner.queue_lock.lock().await;
                        let is_cancelling = self.lock_state().cancelling_job_id == Some(job_id);
                        if is_cancelling {
                            return self.inner.repo.cancel_queued_job(job_id).await;
                        }
                        if !self.inner.stopping.load(Ordering::SeqCst) {
                            let mut state = self.lock_state();
                            if !state.pending_tokens.contains_key(&job_id) {
                                self.enqueue_in(&mut state, job_id);
                            }
                        }
                        return Ok(None);
                    }
                    if status != "scanning" && status != "running" {
                        return Ok(Some(job));
                    }
                    let job_error = json_str(&job, "error_message");
                    let final_msg = if job_scan_incomplete(&job)
                        || job_error.contains("扫描未完成")
                        || job_error.contains("目标检查失败")
                    {
                        format!("扫描未完成：{err_msg}")
                    } else {
                        err_msg.to_owned()
                    };
                    let flag = self.lock_state().current_cancel.clone();
                    return self
                        .commit_job(job_id, "failed", &final_msg, false, flag)
                        .await;
                }
                Ok(None) => return Ok(None),
                Err(_) if attempt < 4 => {
                    tokio::time::sleep(Duration::from_secs_f64(0.2 * 2f64.powi(attempt))).await;
                }
                Err(err) => return Err(err),
            }
        }
        anyhow::bail!("读取任务终态失败")
    }

    fn publish_job_finished(&self, job_id: i64, finished: Option<Map<String, Value>>) {
        {
            let mut state = self.lock_state();
            if state.finalizing_job_id == Some(job_id) {
                state.finalizing_job_id = None;
            }
            if state.current_job_id == Some(job_id) {
                state.current_job_id = None;
                state.current_cancel = None;
                state.cancelling_job_id = None;
                state.current_halt_reason.clear();
                state.current_xh_ctx = None;
            }
            self.sync_runtime_counts(&state);
        }
        self.inner.events.clear_job_progress(job_id);
        self.inner.events.clear_job_cancelling(job_id);
        if let Some(finished) = finished {
            if json_str(&finished, "status") != "completed" {
                self.inner
                    .events
                    .broadcast("job_items_changed", json!({"job_id": job_id}));
            }
            self.inner
                .events
                .broadcast("job_updated", Value::Object(finished));
        }
        self.inner.events.broadcast("overview_changed", json!({}));
    }

    async fn run_job(&self, job_id: i64, cancel_flag: CancelFlag) -> anyhow::Result<()> {
        let Some(started) = self.inner.repo.claim_queued_job(job_id).await? else {
            self.publish_job_finished(job_id, None);
            return Ok(());
        };

        let finished = if cancel_flag.is_cancelled() {
            self.cancel_active_job(job_id, "已取消").await?
        } else {
            self.inner
                .events
                .broadcast("job_updated", Value::Object(started.clone()));
            self.inner.events.broadcast("overview_changed", json!({}));
            match self
                .execute_job(job_id, &started, cancel_flag.clone())
                .await
            {
                Ok(result) => result,
                Err(err) if err.is::<FinishError>() => return Err(err),
                Err(err) => self.fail_job(job_id, &err.to_string()).await?,
            }
        };

        let log_summary = finished.as_ref().map(|fin| {
            format!(
                "任务结束 [{}]: 总计 {}，完成 {}，已上传 {}，跳过 {}，失败 {}",
                json_str(fin, "status"),
                json_i64(fin, "total_items"),
                json_i64(fin, "done_items"),
                json_i64(fin, "uploaded_items"),
                json_i64(fin, "skipped_items"),
                json_i64(fin, "failed_items"),
            )
        });
        self.publish_job_finished(job_id, finished);
        if let Some(msg) = log_summary {
            self.inner.events.emit_log("INFO", &msg, Some(job_id));
        }
        let _ = self.inner.repo.db.shrink_memory().await;
        Ok(())
    }

    pub(crate) fn build_http_ctx(
        &self,
        settings: &RuntimeSettings,
        cancel_flag: CancelFlag,
        job_id: i64,
        site: &str,
    ) -> anyhow::Result<Arc<TaskHttpContext>> {
        let norm_site = normalize_site(site);
        let cookie = if norm_site == "xhamster" {
            settings.xh_cookie.clone()
        } else {
            settings.ph_cookie.clone()
        };
        let events = self.inner.events.clone();
        let mut config = TaskHttpClientConfig::default()
            .site(&norm_site)
            .cookie_str(cookie)
            .concurrency(settings.max_concurrent_video_details.max(1) as usize)
            .timeout_secs(settings.request_timeout)
            .max_retries(usize::try_from(settings.max_retries_page_fetch).unwrap_or(0))
            .retry_delay_base(settings.retry_delay_base)
            .retry_delay_max(settings.retry_delay_max)
            .cancel(cancel_flag)
            .on_log(move |level: &str, msg: &str| {
                events.emit_log(level, msg, Some(job_id));
            });
        if let Some(proxy) = settings.normalized_proxy() {
            config = config.proxy_url(proxy);
        }
        if let Some(transport) = self.deps_snapshot().transport {
            config = config.transport(transport);
        }
        Ok(Arc::new(TaskHttpContext::new(config)?))
    }

    // ------------------------------------------------------------------
    // Cookie verification & auto-login refresh
    // ------------------------------------------------------------------
    fn cookie_ops_deps(&self) -> CookieOpsDeps {
        let deps = self.deps_snapshot();
        if let Some(cookie_deps) = deps.cookie_ops_deps {
            cookie_deps
        } else {
            CookieOpsDeps {
                transport: deps.transport,
                ..CookieOpsDeps::default()
            }
        }
    }

    async fn require_cookie_snapshot(
        &self,
        prefix: &str,
        settings: &RuntimeSettings,
        username: &str,
    ) -> anyhow::Result<RuntimeSettings> {
        self.inner
            .repo
            .save_cookie_check(prefix, settings, username)
            .await?
            .ok_or_else(|| anyhow::anyhow!("Cookie 检测期间凭据或代理设置已更新，请重新运行任务。"))
    }

    async fn ensure_valid_cookie(
        &self,
        mut settings: RuntimeSettings,
        job_id: i64,
        notify_on_failure: bool,
        cancel_flag: &CancelFlag,
    ) -> anyhow::Result<Option<RuntimeSettings>> {
        self.inner
            .events
            .emit_log("INFO", "[PornHub Cookie] 正在验证有效性...", Some(job_id));
        let deps = self.cookie_ops_deps();
        if !settings.ph_cookie.trim().is_empty() {
            let check = check_cookie_valid_with_deps_cancel(
                &settings.ph_cookie,
                settings.normalized_proxy().as_deref(),
                settings.request_timeout,
                &deps,
                cancel_flag,
            )
            .await;
            if cancel_flag.is_cancelled() {
                return Ok(None);
            }
            let resolved_user = if check.valid {
                prefer_cased_username(&check.logged_in_username, &settings.ph_logged_in_username)
            } else {
                String::new()
            };
            settings = self
                .require_cookie_snapshot("ph", &settings, &resolved_user)
                .await?;
            if check.valid {
                let msg = self
                    .inner
                    .repo
                    .redact_diagnostic(&format_cookie_valid_message(&resolved_user));
                self.inner.runtime.set_cookie_status(Some(true), &msg);
                self.inner.events.broadcast("overview_changed", json!({}));
                self.inner.events.emit_log(
                    "INFO",
                    &format!("[PornHub Cookie] {msg}。"),
                    Some(job_id),
                );
                return Ok(Some(settings));
            }
            self.inner.events.emit_log(
                "WARNING",
                &format!(
                    "[PornHub Cookie] 校验未通过 ({})，尝试自动登录刷新...",
                    check.message
                ),
                Some(job_id),
            );
        } else {
            self.inner.events.emit_log(
                "WARNING",
                "[PornHub Cookie] 未配置 Cookie，尝试自动登录刷新...",
                Some(job_id),
            );
        }

        let err_msg = if !settings.ph_username.trim().is_empty()
            && !settings.ph_password.trim().is_empty()
        {
            let persisted: Arc<Mutex<Vec<RuntimeSettings>>> = Arc::new(Mutex::new(Vec::new()));
            let persisted_cb = persisted.clone();
            let repo_cb = self.inner.repo.clone();
            let runtime_cb = self.inner.runtime.clone();
            let events_cb = self.inner.events.clone();
            let orig_settings = settings.clone();
            let on_success = Arc::new(move |res: LoginResult| {
                let persisted_cb = persisted_cb.clone();
                let repo_cb = repo_cb.clone();
                let runtime_cb = runtime_cb.clone();
                let events_cb = events_cb.clone();
                let orig_settings = orig_settings.clone();
                Box::pin(async move {
                    if !(res.success && !res.cookie_str.is_empty()) {
                        return;
                    }
                    if let Ok(Some(updated)) = repo_cb
                        .save_refreshed_cookie(
                            "ph",
                            &orig_settings,
                            &res.cookie_str,
                            &res.logged_in_username,
                        )
                        .await
                    {
                        let user = if !res.logged_in_username.trim().is_empty() {
                            res.logged_in_username.trim().to_owned()
                        } else {
                            updated.ph_logged_in_username.trim().to_owned()
                        };
                        runtime_cb.set_cookie_status(
                            Some(true),
                            repo_cb.redact_diagnostic(&format_cookie_valid_message(&user)),
                        );
                        events_cb.broadcast("overview_changed", json!({}));
                        persisted_cb
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .push(updated);
                    }
                })
                    as std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
            });
            let events_log = self.inner.events.clone();
            let options = LoginOptions {
                proxy_url: settings.normalized_proxy(),
                timeout: settings.request_timeout,
                yescaptcha_enabled: settings.yescaptcha_enabled,
                yescaptcha_client_key: settings.yescaptcha_client_key.clone(),
                yescaptcha_task_type: settings.yescaptcha_ph_task_type.clone(),
                yescaptcha_timeout_seconds: settings.yescaptcha_timeout_seconds,
                on_log: Some(Arc::new(move |lvl: &str, msg: &str| {
                    events_log.emit_log(lvl, msg, Some(job_id));
                })),
                cancel: Some(cancel_flag.clone()),
                on_success: Some(on_success.clone()),
                deps,
                ..LoginOptions::default()
            };
            let login_res =
                login_and_get_cookies(&settings.ph_username, &settings.ph_password, options).await;
            if cancel_flag.is_cancelled() {
                return Ok(None);
            }
            if login_res.success && !login_res.cookie_str.is_empty() {
                let empty = persisted
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .is_empty();
                if empty {
                    on_success(login_res).await;
                }
                if let Some(updated) = persisted
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .last()
                    .cloned()
                {
                    return Ok(Some(updated));
                }
                "登录期间连接配置已变更，请重试".to_owned()
            } else {
                login_res.message
            }
        } else {
            "未配置有效 Cookie，且未填写 PornHub 账号密码".to_owned()
        };

        let _ = self.require_cookie_snapshot("ph", &settings, "").await?;
        let redacted_err = self.inner.repo.redact_diagnostic(&err_msg);
        self.inner
            .runtime
            .set_cookie_status(Some(false), &redacted_err);
        self.inner.events.broadcast("overview_changed", json!({}));
        self.inner.events.emit_log(
            "ERROR",
            &format!("[PornHub Cookie] 准备失败: {redacted_err}"),
            Some(job_id),
        );
        if notify_on_failure {
            let status_msg = self.inner.runtime.cookie_status().message;
            let _ = send_serverchan(
                "PH-DL 告警：Cookie 失效",
                &format!(
                    "定时追更因 Cookie 失效中止：{status_msg}\n请打开 Web 面板在【系统设置】中手动粘贴浏览器 Cookie。"
                ),
                &settings,
                false,
            )
            .await;
        }
        Ok(None)
    }

    async fn ensure_valid_xh_cookie(
        &self,
        mut settings: RuntimeSettings,
        job_id: i64,
        cancel_flag: &CancelFlag,
    ) -> anyhow::Result<Option<RuntimeSettings>> {
        self.inner
            .events
            .emit_log("INFO", "[xHamster Cookie] 正在验证有效性...", Some(job_id));
        let deps = self.cookie_ops_deps();
        if !settings.xh_cookie.trim().is_empty() {
            let (valid, msg, username) = check_xhamster_cookie_valid_with_deps_cancel(
                &settings.xh_cookie,
                settings.normalized_proxy().as_deref(),
                settings.request_timeout,
                &deps,
                Some(cancel_flag),
            )
            .await;
            if cancel_flag.is_cancelled() {
                return Ok(None);
            }
            let resolved_user = if valid {
                prefer_cased_username(&username, &settings.xh_logged_in_username)
            } else {
                String::new()
            };
            settings = self
                .require_cookie_snapshot("xh", &settings, &resolved_user)
                .await?;
            if valid {
                let status_msg = self
                    .inner
                    .repo
                    .redact_diagnostic(&format_cookie_valid_message(&resolved_user));
                self.inner
                    .runtime
                    .set_xh_cookie_status(Some(true), &status_msg);
                self.inner.events.broadcast("overview_changed", json!({}));
                self.inner.events.emit_log(
                    "INFO",
                    &format!("[xHamster Cookie] {status_msg}。"),
                    Some(job_id),
                );
                return Ok(Some(settings));
            }
            self.inner.events.emit_log(
                "WARNING",
                &format!("[xHamster Cookie] 校验未通过 ({msg})，尝试自动登录刷新..."),
                Some(job_id),
            );
        } else {
            self.inner.events.emit_log(
                "WARNING",
                "[xHamster Cookie] 未配置 Cookie，尝试自动登录刷新...",
                Some(job_id),
            );
        }

        let err_msg = if !settings.xh_username.trim().is_empty()
            && !settings.xh_password.trim().is_empty()
        {
            let persisted: Arc<Mutex<Vec<RuntimeSettings>>> = Arc::new(Mutex::new(Vec::new()));
            let persisted_cb = persisted.clone();
            let repo_cb = self.inner.repo.clone();
            let runtime_cb = self.inner.runtime.clone();
            let events_cb = self.inner.events.clone();
            let orig_settings = settings.clone();
            let on_success = Arc::new(move |res: LoginResult| {
                let persisted_cb = persisted_cb.clone();
                let repo_cb = repo_cb.clone();
                let runtime_cb = runtime_cb.clone();
                let events_cb = events_cb.clone();
                let orig_settings = orig_settings.clone();
                Box::pin(async move {
                    if !(res.success && !res.cookie_str.is_empty()) {
                        return;
                    }
                    if let Ok(Some(updated)) = repo_cb
                        .save_refreshed_cookie(
                            "xh",
                            &orig_settings,
                            &res.cookie_str,
                            &res.logged_in_username,
                        )
                        .await
                    {
                        let user = if !res.logged_in_username.trim().is_empty() {
                            res.logged_in_username.trim().to_owned()
                        } else {
                            updated.xh_logged_in_username.trim().to_owned()
                        };
                        runtime_cb.set_xh_cookie_status(
                            Some(true),
                            repo_cb.redact_diagnostic(&format_cookie_valid_message(&user)),
                        );
                        events_cb.broadcast("overview_changed", json!({}));
                        persisted_cb
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .push(updated);
                    }
                })
                    as std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
            });
            let events_log = self.inner.events.clone();
            let options = LoginOptions {
                proxy_url: settings.normalized_proxy(),
                timeout: settings.request_timeout,
                yescaptcha_enabled: settings.yescaptcha_enabled,
                yescaptcha_client_key: settings.yescaptcha_client_key.clone(),
                yescaptcha_task_type: settings.yescaptcha_xh_task_type.clone(),
                yescaptcha_timeout_seconds: settings.yescaptcha_timeout_seconds,
                on_log: Some(Arc::new(move |lvl: &str, msg: &str| {
                    events_log.emit_log(lvl, msg, Some(job_id));
                })),
                cancel: Some(cancel_flag.clone()),
                on_success: Some(on_success.clone()),
                deps,
                ..LoginOptions::default()
            };
            let login_res = login_xhamster_and_get_cookies(
                &settings.xh_username,
                &settings.xh_password,
                options,
            )
            .await;
            if cancel_flag.is_cancelled() {
                return Ok(None);
            }
            if login_res.success && !login_res.cookie_str.is_empty() {
                let empty = persisted
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .is_empty();
                if empty {
                    on_success(login_res).await;
                }
                if let Some(updated) = persisted
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .last()
                    .cloned()
                {
                    return Ok(Some(updated));
                }
                "登录期间连接配置已变更，请重试".to_owned()
            } else if login_res.message.is_empty() {
                "xHamster 自动登录失败".to_owned()
            } else {
                login_res.message
            }
        } else if !settings.xh_cookie.trim().is_empty() {
            "xHamster Cookie 已失效，且未配置 xHamster 账号密码".to_owned()
        } else {
            "xHamster 收藏夹需要登录 xHamster 账号或粘贴有效 Cookie，请在【系统设置 → Cookie 与账号】中配置"
                .to_owned()
        };

        let _ = self.require_cookie_snapshot("xh", &settings, "").await?;
        let redacted_err = self.inner.repo.redact_diagnostic(&err_msg);
        self.inner
            .runtime
            .set_xh_cookie_status(Some(false), &redacted_err);
        self.inner.events.broadcast("overview_changed", json!({}));
        self.inner.events.emit_log(
            "ERROR",
            &format!("[xHamster Cookie] 准备失败: {redacted_err}"),
            Some(job_id),
        );
        Ok(None)
    }

    pub(crate) async fn update_check_targets(
        &self,
        params: &Map<String, Value>,
    ) -> anyhow::Result<Vec<Map<String, Value>>> {
        let target_ids = parse_i64_list(params.get("target_ids"));
        if target_ids.is_empty() {
            return self
                .inner
                .repo
                .list_targets_filtered(true, None, true)
                .await;
        }
        let mut targets = Vec::new();
        for tid in target_ids {
            if let Some(target) = self.inner.repo.get_target(tid).await? {
                targets.push(target);
            }
        }
        Ok(targets)
    }

    async fn job_site_requirements(
        &self,
        kind: &str,
        params: &Map<String, Value>,
        job_id: i64,
        update_targets: Option<&[Map<String, Value>]>,
    ) -> anyhow::Result<(bool, bool, bool)> {
        let resume_mode = params.get("resume_mode").and_then(Value::as_str);
        let mut pending_sites: HashSet<String> = HashSet::new();
        if resume_mode == Some("items")
            || (resume_mode == Some("rescan") && matches!(kind, "auto_update" | "resume_temp"))
        {
            let pending_items = self
                .inner
                .repo
                .list_job_items(job_id, Some("pending"))
                .await?;
            for item in &pending_items {
                let local_non_empty = !json_str(item, "local_path").is_empty();
                if !matches!(kind, "auto_update" | "check_updates") || !local_non_empty {
                    pending_sites.insert(item_site(item));
                }
            }
            if resume_mode == Some("items") {
                return Ok((
                    pending_sites.contains("pornhub"),
                    false,
                    pending_items.iter().any(|it| item_site(it) == "xhamster"),
                ));
            }
        }

        match kind {
            "manual_target" => {
                let site = normalize_site(json_str(params, "site"));
                if site == "xhamster" {
                    let utype = json_str(params, "target_type").trim().to_lowercase();
                    return Ok((false, utype == "favorites", true));
                }
                Ok((true, false, false))
            }
            "manual_urls" => {
                let urls = parse_string_list(params.get("urls"));
                if urls.is_empty() {
                    return Ok((true, false, false));
                }
                let has_xh = urls.iter().any(|u| is_xhamster_url(Some(u)));
                let has_ph = urls.iter().any(|u| !is_xhamster_url(Some(u)));
                Ok((has_ph, false, has_xh))
            }
            "baseline_sync" => {
                let target_id = json_i64(params, "target_id");
                if target_id > 0
                    && let Some(target) = self.inner.repo.get_target(target_id).await?
                    && normalize_site(json_str(&target, "site")) == "xhamster"
                {
                    let utype = json_str(&target, "target_type").trim().to_lowercase();
                    return Ok((false, utype == "favorites", true));
                }
                Ok((true, false, false))
            }
            "auto_update" | "check_updates" => {
                let owned_targets;
                let targets = match update_targets {
                    Some(slice) => slice,
                    None => {
                        owned_targets = self.update_check_targets(params).await?;
                        &owned_targets
                    }
                };
                let mut sites = pending_sites;
                let mut has_xh_fav = false;
                for target in targets {
                    let site = normalize_site(json_str(target, "site"));
                    if site == "xhamster"
                        && json_str(target, "target_type").trim().to_lowercase() == "favorites"
                    {
                        has_xh_fav = true;
                    }
                    sites.insert(site);
                }
                let needs_ph = sites.contains("pornhub");
                let needs_xh_ctx = sites.contains("xhamster");
                Ok((needs_ph, has_xh_fav, needs_xh_ctx))
            }
            "enrich_metadata" => {
                let site_filter = json_str(params, "site").trim();
                if !site_filter.is_empty() {
                    let norm = normalize_site(site_filter);
                    return Ok((norm == "pornhub", false, norm == "xhamster"));
                }
                let rows = self
                    .inner
                    .repo
                    .list_baseline_metadata_candidates(&crate::db::repo::BaselineCandidateQuery {
                        site_only: true,
                        ..crate::db::repo::BaselineCandidateQuery::default()
                    })
                    .await?;
                let mut sites = HashSet::new();
                for row in rows {
                    sites.insert(normalize_site(json_str(&row, "site")));
                }
                if sites.is_empty() {
                    return Ok((false, false, false));
                }
                Ok((sites.contains("pornhub"), false, sites.contains("xhamster")))
            }
            "retry_items" => {
                let source_id = json_i64(params, "source_job_id");
                let items = if source_id > 0 {
                    self.inner.repo.list_job_items(source_id, None).await?
                } else {
                    Vec::new()
                };
                if items.is_empty() {
                    return Ok((true, false, false));
                }
                let has_ph = items.iter().any(|it| item_site(it) == "pornhub");
                let has_xh = items.iter().any(|it| item_site(it) == "xhamster");
                Ok((has_ph, false, has_xh))
            }
            "resume_temp" => {
                let temp_root = self.inner.env.temp_dir();
                let entries = tokio::task::spawn_blocking(move || list_temp_files_in(&temp_root))
                    .await
                    .unwrap_or_default();
                let mut sites = pending_sites;
                for entry in entries {
                    sites.insert(normalize_site(&entry.site));
                }
                if sites.is_empty() {
                    return Ok((false, false, false));
                }
                Ok((sites.contains("pornhub"), false, sites.contains("xhamster")))
            }
            _ => Ok((true, false, false)),
        }
    }

    async fn execute_job(
        &self,
        job_id: i64,
        job: &Map<String, Value>,
        cancel_flag: CancelFlag,
    ) -> anyhow::Result<Option<Map<String, Value>>> {
        let mut settings = self.inner.repo.get_settings().await?;
        let kind = json_str(job, "kind").to_owned();
        let params = job
            .get("params")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        let resume_mode = params
            .get("resume_mode")
            .and_then(Value::as_str)
            .map(str::to_owned);

        let update_targets = if matches!(kind.as_str(), "auto_update" | "check_updates")
            && resume_mode.as_deref() != Some("items")
        {
            Some(self.update_check_targets(&params).await?)
        } else {
            None
        };

        let (needs_ph_cookie, needs_xh_cookie, needs_xh_ctx) = self
            .job_site_requirements(&kind, &params, job_id, update_targets.as_deref())
            .await?;
        let scan_error_prefix = if resume_mode.as_deref() == Some("rescan") {
            "扫描未完成："
        } else {
            ""
        };
        // Update-check jobs keep scanning the targets that do not depend on
        // the failed credentials; every other job kind keeps failing fast.
        let soft_auth_failures = matches!(kind.as_str(), "auto_update" | "check_updates")
            && resume_mode.as_deref() != Some("items");
        let mut site_auth = SiteAuthState::default();

        if needs_ph_cookie {
            if cancel_flag.is_cancelled() {
                return self.cancel_active_job(job_id, "已取消").await;
            }
            let notify = kind == "auto_update" && json_str(job, "trigger") == "schedule";
            let checked = self
                .ensure_valid_cookie(settings.clone(), job_id, notify, &cancel_flag)
                .await?;
            if cancel_flag.is_cancelled() {
                return self.cancel_active_job(job_id, "已取消").await;
            }
            match checked {
                Some(updated) => settings = updated,
                None => {
                    let status_msg = self.inner.runtime.cookie_status().message;
                    if soft_auth_failures {
                        let detail = if status_msg.trim().is_empty() {
                            "PornHub Cookie 或账号准备失败".to_owned()
                        } else {
                            status_msg
                        };
                        self.inner.events.emit_log(
                            "WARNING",
                            &format!(
                                "[PornHub 认证] 凭据准备失败，将跳过依赖 PornHub 登录的目标并继续其余目标：{detail}"
                            ),
                            Some(job_id),
                        );
                        site_auth.ph_error = Some(detail);
                    } else {
                        let msg = format!("{scan_error_prefix}{status_msg}");
                        return self
                            .commit_job(job_id, "failed", &msg, false, Some(cancel_flag))
                            .await;
                    }
                }
            }
        }

        if needs_xh_cookie {
            if cancel_flag.is_cancelled() {
                return self.cancel_active_job(job_id, "已取消").await;
            }
            let checked = self
                .ensure_valid_xh_cookie(settings.clone(), job_id, &cancel_flag)
                .await?;
            if cancel_flag.is_cancelled() {
                return self.cancel_active_job(job_id, "已取消").await;
            }
            match checked {
                Some(updated) => settings = updated,
                None => {
                    let status_msg = self.inner.runtime.xh_cookie_status().message;
                    if soft_auth_failures {
                        let detail = if status_msg.trim().is_empty() {
                            "xHamster 收藏夹需要有效的登录凭据".to_owned()
                        } else {
                            status_msg
                        };
                        self.inner.events.emit_log(
                            "WARNING",
                            &format!(
                                "[xHamster 认证] 收藏夹凭据准备失败，将跳过 xHamster 收藏夹目标并继续其余目标：{detail}"
                            ),
                            Some(job_id),
                        );
                        site_auth.xh_error = Some(detail);
                    } else {
                        let msg = format!("{scan_error_prefix}{status_msg}");
                        return self
                            .commit_job(job_id, "failed", &msg, false, Some(cancel_flag))
                            .await;
                    }
                }
            }
        } else if needs_xh_ctx
            && json_bool(&params, "subscribe_creator")
            && settings.xh_cookie.trim().is_empty()
            && !settings.xh_username.trim().is_empty()
            && !settings.xh_password.trim().is_empty()
        {
            if let Ok(Some(updated)) = self
                .ensure_valid_xh_cookie(settings.clone(), job_id, &cancel_flag)
                .await
            {
                settings = updated;
            } else {
                self.inner.events.emit_log(
                    "WARNING",
                    "[xHamster Cookie] 自动登录未成功，将继续公开下载但跳过自动订阅。",
                    Some(job_id),
                );
            }
        }

        let ctx = self.build_http_ctx(&settings, cancel_flag.clone(), job_id, "pornhub")?;
        if needs_xh_ctx {
            let xh_ctx = self.build_http_ctx(&settings, cancel_flag.clone(), job_id, "xhamster")?;
            self.lock_state().current_xh_ctx = Some(xh_ctx);
        }

        let exec_res = match resume_mode.as_deref() {
            Some("items") => {
                self.exec_resume_job_items(job_id, &params, &settings, &ctx)
                    .await
            }
            _ => match kind.as_str() {
                "manual_target" => {
                    self.exec_manual_target(job_id, &params, &settings, &ctx)
                        .await
                }
                "manual_urls" => {
                    self.exec_manual_urls(job_id, &params, &settings, &ctx)
                        .await
                }
                "auto_update" | "check_updates" => {
                    self.exec_update_check(
                        job_id,
                        &params,
                        &settings,
                        &ctx,
                        kind == "auto_update",
                        update_targets,
                        &site_auth,
                    )
                    .await
                }
                "baseline_sync" => {
                    self.exec_baseline_sync(job_id, &params, &settings, &ctx)
                        .await
                }
                "enrich_metadata" => {
                    self.exec_enrich_metadata(job_id, &params, &settings, &ctx)
                        .await
                }
                "retry_items" => {
                    let existing = self.inner.repo.list_job_items(job_id, None).await?;
                    if resume_mode.as_deref() != Some("rescan") || existing.is_empty() {
                        self.exec_retry_items(job_id, &params, &settings, &ctx)
                            .await
                    } else {
                        Ok(())
                    }
                }
                "resume_temp" => {
                    self.exec_resume_temp(job_id, &params, &settings, &ctx)
                        .await
                }
                other => {
                    self.lock_state().current_xh_ctx = None;
                    return self
                        .commit_job(
                            job_id,
                            "failed",
                            &format!("未知任务类型: {other}"),
                            false,
                            Some(cancel_flag),
                        )
                        .await;
                }
            },
        };

        self.lock_state().current_xh_ctx = None;
        exec_res?;

        let final_job = if !cancel_flag.is_cancelled() && job_uses_item_counts(job) {
            self.inner
                .repo
                .recalculate_job_counts(job_id, false, 0)
                .await?
        } else {
            self.inner.repo.get_job(job_id).await?
        };
        let Some(final_job) = final_job else {
            return Ok(None);
        };
        let status = json_str(&final_job, "status");
        if status == "scanning" || status == "running" {
            let mut message = json_str(&final_job, "error_message").to_owned();
            let halt_reason = self.current_halt_reason();
            let final_status = if !halt_reason.is_empty() {
                if message.is_empty() {
                    message = halt_reason;
                }
                "partial_failed"
            } else if cancel_flag.is_cancelled() {
                if job_scan_incomplete(&final_job) && !message.contains("扫描未完成") {
                    let suffix = if message.is_empty() {
                        "已取消"
                    } else {
                        message.as_str()
                    };
                    message = format!("扫描未完成，{suffix}");
                }
                "cancelled"
            } else if json_i64(&final_job, "failed_items") > 0 || !message.trim().is_empty() {
                "partial_failed"
            } else {
                "completed"
            };
            return self
                .commit_job(
                    job_id,
                    final_status,
                    &message,
                    cancel_flag.is_cancelled(),
                    Some(cancel_flag),
                )
                .await;
        }
        Ok(Some(final_job))
    }

    // ------------------------------------------------------------------
    // Creator profile / auto-track / auto-subscribe helpers
    // ------------------------------------------------------------------
    pub(crate) async fn auto_track_creator(
        &self,
        job_id: i64,
        site: &str,
        username: &str,
        target_type: &str,
        display_name: &str,
        avatar_url: &str,
    ) {
        let clean_user = username.trim();
        let norm_site = normalize_site(site);
        let utype = target_type.trim().to_lowercase();
        if clean_user.is_empty()
            || clean_user == "_currentUser_"
            || matches!(utype.as_str(), "liked" | "favorites")
        {
            return;
        }
        if norm_site == "pornhub" && !matches!(utype.as_str(), "model" | "pornstar") {
            return;
        }
        let spec = TargetUpsert {
            username: clean_user.to_owned(),
            target_type: if utype.is_empty() {
                if norm_site == "xhamster" {
                    "creator".to_owned()
                } else {
                    "model".to_owned()
                }
            } else {
                utype
            },
            enabled: true,
            preferred_quality: String::new(),
            avatar_url: avatar_url.to_owned(),
            display_name: display_name.to_owned(),
            site: norm_site,
            init_baseline: false,
        };
        if let Ok((target, created)) = self.inner.repo.ensure_target(&spec).await
            && created
        {
            let label = json_str(&target, "display_name");
            let label = if label.is_empty() { clean_user } else { label };
            self.inner.events.emit_log(
                "INFO",
                &format!("[自动追更] 已添加监控目标: {label}"),
                Some(job_id),
            );
            self.inner.events.broadcast("targets_changed", json!({}));
            self.inner.events.broadcast("overview_changed", json!({}));
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn auto_subscribe_creator(
        &self,
        job_id: i64,
        ctx: &TaskHttpContext,
        site: &str,
        username: &str,
        target_type: &str,
        action: Option<&SubscribeAction>,
        referer_url: &str,
        timeout: f64,
    ) -> Option<SubscribeResult> {
        let norm_site = normalize_site(site);
        let clean_user = username.trim();
        let utype = target_type.trim().to_lowercase();
        if clean_user.is_empty()
            || clean_user == "_currentUser_"
            || matches!(utype.as_str(), "liked" | "favorites")
        {
            return None;
        }
        let mut effective_action = action.cloned();
        let mut effective_referer = referer_url.to_owned();
        if effective_action.is_none() {
            let homepage = if norm_site == "xhamster" {
                build_xhamster_profile_url(Some(clean_user), &utype)
            } else {
                let kind_seg = if utype == "pornstar" {
                    "pornstar"
                } else {
                    "model"
                };
                format!(
                    "{PH_ORIGIN}/{kind_seg}/{}",
                    crate::parsers::util::quote(clean_user, "")
                )
            };
            let mut opts = FetchOptions::get()
                .timeout_secs(timeout.max(5.0))
                .max_retries(1)
                .log_label(format!("获取订阅按钮 {clean_user}"));
            if norm_site == "xhamster" {
                opts = opts.headers(xh_headers(""));
            }
            if let Ok(resp) = ctx.fetch_with_pow(&homepage, opts).await
                && resp.status_code < 400
            {
                effective_referer = if resp.final_url.is_empty() {
                    homepage
                } else {
                    resp.final_url
                };
                effective_action = if norm_site == "xhamster" {
                    extract_xhamster_subscribe_action_from_html(&resp.text)
                } else {
                    extract_subscribe_action(&resp.text)
                };
            }
        }
        let res = subscribe_from_action(
            ctx,
            effective_action.as_ref(),
            &effective_referer,
            clean_user,
            timeout,
        )
        .await;
        match res.status.as_str() {
            "subscribed" => {
                self.inner.events.emit_log(
                    "INFO",
                    &format!("[自动订阅] 已订阅博主 {clean_user}"),
                    Some(job_id),
                );
            }
            "already_subscribed" => {
                self.inner.events.emit_log(
                    "INFO",
                    &format!("[自动订阅] 博主 {clean_user} 已在订阅列表中"),
                    Some(job_id),
                );
            }
            _ => {
                self.inner.events.emit_log(
                    "WARNING",
                    &format!("[自动订阅] 订阅博主 {clean_user} 失败: {}", res.message),
                    Some(job_id),
                );
            }
        }
        Some(res)
    }

    // ------------------------------------------------------------------
    // Temp file inspection & cleanup
    // ------------------------------------------------------------------
    pub fn list_temp_files(&self) -> Vec<TempFileEntry> {
        let dir = self.inner.env.temp_dir();
        let mtime = std::fs::metadata(&dir).and_then(|m| m.modified()).ok();
        let results = list_temp_files_in(&dir);
        self.lock_state().temp_count_cache = Some((Instant::now(), mtime, results.len()));
        results
    }

    pub fn count_temp_files(&self) -> usize {
        let dir = self.inner.env.temp_dir();
        let mtime = std::fs::metadata(&dir).and_then(|m| m.modified()).ok();
        if let Some((ts, cached_mtime, cached)) = self.lock_state().temp_count_cache
            && ts.elapsed() < Duration::from_millis(1500)
            && cached_mtime == mtime
        {
            return cached;
        }
        let count = count_temp_files_in(&dir);
        self.lock_state().temp_count_cache = Some((Instant::now(), mtime, count));
        count
    }

    pub fn clear_temp_files(&self) -> usize {
        let removed = clear_temp_files_in(&self.inner.env.temp_dir());
        self.lock_state().temp_count_cache = None;
        removed
    }

    pub async fn clear_idle_temp_files(&self) -> Result<usize, TempFilesInUse> {
        let guard = self.inner.queue_lock.clone().lock_owned().await;
        if let Some(current_id) = self.current_job_id() {
            return Err(TempFilesInUse(format!(
                "任务 #{current_id} 正在运行，请先停止后再清理临时文件"
            )));
        }
        let owner = self
            .inner
            .repo
            .queued_checkpoint_owner()
            .await
            .map_err(|_| TempFilesInUse("无法确认断点归属，请稍后重试".to_owned()))?;
        if let Some(owner) = owner {
            return Err(TempFilesInUse(format!(
                "续传或重试任务 #{owner} 已排队，请先取消排队再清理临时文件"
            )));
        }
        let temp_root = self.inner.env.temp_dir();
        let mgr = self.clone();
        tokio::task::spawn_blocking(move || {
            let _guard = guard;
            let removed = clear_temp_files_in(&temp_root);
            mgr.lock_state().temp_count_cache = None;
            removed
        })
        .await
        .map_err(|_| TempFilesInUse("清理临时文件失败".to_owned()))
    }
}
