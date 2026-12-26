//! Byte-level adaptive disk scheduler and priority upload queue.
//!
//! Semantic port of `backend/app/engine/disk_scheduler.py`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Map, Value};
use tokio::sync::Notify;

use crate::parsers::client::CancelFlag;
use crate::services::downloader::DownloadDiskBudget;

pub const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
pub const MIB: f64 = 1024.0 * 1024.0;
const GIB_U64: u64 = 1024 * 1024 * 1024;
const MIB_U64: u64 = 1024 * 1024;

static MONOTONIC_START: LazyLock<Instant> = LazyLock::new(Instant::now);

pub fn monotonic_seconds() -> f64 {
    MONOTONIC_START.elapsed().as_secs_f64()
}

pub type DiskUsageFn = Arc<dyn Fn(&Path) -> (u64, u64) + Send + Sync>;
pub type StatusCallback = Arc<dyn Fn(Value) + Send + Sync>;
pub type SchedulerWaitCallback = Arc<dyn Fn(&str) + Send + Sync>;
pub type SchedulerFlushCallback = Arc<dyn Fn() + Send + Sync>;

#[derive(Debug, Clone)]
pub struct UploadQueuedItem {
    pub item_id: i64,
    pub viewkey: String,
    pub uploader_folder: String,
    pub download_dir: PathBuf,
    pub local_path: PathBuf,
    pub page_url: String,
    pub file_size: u64,
    pub enqueued_seq: u64,
    pub published_at: String,
    pub site: String,
    pub enqueued_at: f64,
}

impl Default for UploadQueuedItem {
    fn default() -> Self {
        Self {
            item_id: 0,
            viewkey: String::new(),
            uploader_folder: String::new(),
            download_dir: PathBuf::new(),
            local_path: PathBuf::new(),
            page_url: String::new(),
            file_size: 0,
            enqueued_seq: 0,
            published_at: String::new(),
            site: "pornhub".to_owned(),
            enqueued_at: monotonic_seconds(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct AdaptiveDiskSchedulerOptions {
    pub max_downloads: i64,
    pub max_uploads: i64,
    pub min_free_disk_gb: f64,
    pub max_pending_upload_files: i64,
    pub telemetry_ttl: f64,
}

impl Default for AdaptiveDiskSchedulerOptions {
    fn default() -> Self {
        Self {
            max_downloads: 4,
            max_uploads: 1,
            min_free_disk_gb: 2.0,
            max_pending_upload_files: 20,
            telemetry_ttl: 0.0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WaterlineLevel {
    Green,
    Yellow,
    Orange,
    Red,
}

impl WaterlineLevel {
    fn as_str(self) -> &'static str {
        match self {
            Self::Green => "green",
            Self::Yellow => "yellow",
            Self::Orange => "orange",
            Self::Red => "red",
        }
    }
}

struct DiskSchedulerState {
    active_downloads: u32,
    active_uploads: u32,
    pending_upload_count: u32,
    pending_upload_bytes: u64,
    avg_video_bytes: u64,
    waiting_large: Vec<u64>,
    // Size-unknown downloads can also be paused by the red waterline. Count
    // them for telemetry only, never as large-file priority reservations.
    waiting_unknown: usize,
    waterline_level: WaterlineLevel,
    sampled_at: Option<Instant>,
    sampled_free: u64,
    last_emit_at: Option<Instant>,
    last_signature: Option<(u32, u32, u32, usize)>,
}

struct AdaptiveDiskSchedulerInner {
    data_dir: PathBuf,
    disk_budget: DownloadDiskBudget,
    max_downloads: u32,
    max_uploads: u32,
    min_free_disk_gb: f64,
    keep_free_bytes: u64,
    max_pending_upload_files: u32,
    disk_usage_fn: DiskUsageFn,
    on_status: Option<StatusCallback>,
    telemetry_ttl: f64,
    state: Mutex<DiskSchedulerState>,
    notify: Notify,
}

#[derive(Clone)]
pub struct AdaptiveDiskScheduler {
    inner: Arc<AdaptiveDiskSchedulerInner>,
}

struct SpaceWaitGuard {
    scheduler: AdaptiveDiskScheduler,
    req: u64,
    active: bool,
}

impl SpaceWaitGuard {
    fn new(scheduler: AdaptiveDiskScheduler, req: u64) -> Self {
        Self {
            scheduler,
            req,
            active: false,
        }
    }

    fn register(&mut self, state: &mut DiskSchedulerState) {
        if self.active {
            return;
        }
        if self.req == 0 {
            state.waiting_unknown += 1;
        } else {
            state.waiting_large.push(self.req);
        }
        self.active = true;
    }

    fn clear(&mut self, state: &mut DiskSchedulerState) {
        if !self.active {
            return;
        }
        if self.req == 0 {
            state.waiting_unknown -= 1;
        } else if let Some(index) = state.waiting_large.iter().position(|req| *req == self.req) {
            state.waiting_large.remove(index);
        }
        self.active = false;
    }
}

impl Drop for SpaceWaitGuard {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let scheduler = self.scheduler.clone();
        self.clear(&mut scheduler.lock_state());
        scheduler.inner.notify.notify_waiters();
        scheduler.emit_status(false);
    }
}

impl AdaptiveDiskScheduler {
    pub const MIN_EST_VIDEO_BYTES: u64 = 256 * MIB_U64;
    pub const MAX_EST_VIDEO_BYTES: u64 = 3 * GIB_U64;
    pub const DEFAULT_EST_VIDEO_BYTES: u64 = GIB_U64;
    pub const GREEN_MIN_BYTES: u64 = 8 * GIB_U64;
    pub const YELLOW_MIN_BYTES: u64 = 3 * GIB_U64;
    pub const HYSTERESIS_BYTES: u64 = 512 * MIB_U64;

    pub fn new(
        data_dir: impl Into<PathBuf>,
        disk_budget: DownloadDiskBudget,
        options: AdaptiveDiskSchedulerOptions,
    ) -> Self {
        let max_downloads = options.max_downloads.max(1) as u32;
        let max_uploads = options.max_uploads.max(1) as u32;
        let min_free_disk_gb = options.min_free_disk_gb.max(0.0);
        let keep_free_bytes = (min_free_disk_gb * GIB) as u64;
        let max_pending_upload_files = options.max_pending_upload_files.max(1) as u32;
        let disk_usage_fn = disk_budget.disk_usage_fn();
        Self {
            inner: Arc::new(AdaptiveDiskSchedulerInner {
                data_dir: data_dir.into(),
                disk_budget,
                max_downloads,
                max_uploads,
                min_free_disk_gb,
                keep_free_bytes,
                max_pending_upload_files,
                disk_usage_fn,
                on_status: None,
                telemetry_ttl: options.telemetry_ttl.max(0.0),
                state: Mutex::new(DiskSchedulerState {
                    active_downloads: 0,
                    active_uploads: 0,
                    pending_upload_count: 0,
                    pending_upload_bytes: 0,
                    avg_video_bytes: Self::DEFAULT_EST_VIDEO_BYTES,
                    waiting_large: Vec::new(),
                    waiting_unknown: 0,
                    waterline_level: WaterlineLevel::Green,
                    sampled_at: None,
                    sampled_free: 0,
                    last_emit_at: None,
                    last_signature: None,
                }),
                notify: Notify::new(),
            }),
        }
    }

    pub fn with_disk_usage_fn(mut self, usage_fn: DiskUsageFn) -> Self {
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            inner.disk_usage_fn = usage_fn;
        }
        self
    }

    pub fn with_status_callback(mut self, callback: StatusCallback) -> Self {
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            inner.on_status = Some(callback);
        }
        self
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, DiskSchedulerState> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn disk_budget(&self) -> &DownloadDiskBudget {
        &self.inner.disk_budget
    }

    pub fn keep_free_bytes(&self) -> u64 {
        self.inner.keep_free_bytes
    }

    pub fn max_downloads(&self) -> u32 {
        self.inner.max_downloads
    }

    pub fn max_uploads(&self) -> u32 {
        self.inner.max_uploads
    }

    pub fn max_pending_upload_files(&self) -> u32 {
        self.inner.max_pending_upload_files
    }

    pub fn floor_gb(&self) -> f64 {
        self.inner.min_free_disk_gb
    }

    pub fn free_bytes(&self) -> u64 {
        let (free, _) = (self.inner.disk_usage_fn)(&self.inner.data_dir);
        free
    }

    pub fn effective_headroom_bytes(&self) -> i128 {
        let free = self.free_bytes();
        if self.inner.keep_free_bytes == 0 {
            return free as i128;
        }
        free as i128
            - self.inner.keep_free_bytes as i128
            - self.inner.disk_budget.reserved_bytes() as i128
    }

    pub fn compute_waterline(&self, sampled_free: Option<u64>) -> (String, u32, u64, i128) {
        let live = sampled_free.is_none();
        let free = if live {
            let free = self.free_bytes();
            let mut state = self.lock_state();
            state.sampled_free = free;
            state.sampled_at = Some(Instant::now());
            free
        } else {
            sampled_free.unwrap_or(0)
        };
        if self.inner.keep_free_bytes == 0 {
            if live {
                self.lock_state().waterline_level = WaterlineLevel::Green;
            }
            return (
                "green".to_owned(),
                self.inner.max_downloads,
                free,
                free as i128,
            );
        }
        let headroom = free as i128
            - self.inner.keep_free_bytes as i128
            - self.inner.disk_budget.reserved_bytes() as i128;
        let mut state = self.lock_state();
        let avg = state.avg_video_bytes;
        let green_threshold = Self::GREEN_MIN_BYTES.max((3.5 * avg as f64) as u64);
        let yellow_threshold = Self::YELLOW_MIN_BYTES.max((1.8 * avg as f64) as u64);
        let prev = state.waterline_level;
        let hyst = Self::HYSTERESIS_BYTES as i128;
        let (level, allowed) = if headroom <= 0 || (prev == WaterlineLevel::Red && headroom < hyst)
        {
            (WaterlineLevel::Red, 0)
        } else if headroom < yellow_threshold as i128
            || (matches!(prev, WaterlineLevel::Red | WaterlineLevel::Orange)
                && headroom < yellow_threshold as i128 + hyst)
        {
            (WaterlineLevel::Orange, 1)
        } else if headroom < green_threshold as i128
            || (matches!(
                prev,
                WaterlineLevel::Red | WaterlineLevel::Orange | WaterlineLevel::Yellow
            ) && headroom < green_threshold as i128 + hyst)
        {
            (
                WaterlineLevel::Yellow,
                self.inner
                    .max_downloads
                    .min(2.max(self.inner.max_downloads / 2)),
            )
        } else {
            (WaterlineLevel::Green, self.inner.max_downloads)
        };
        if live {
            state.waterline_level = level;
        }
        drop(state);
        (level.as_str().to_owned(), allowed, free, headroom)
    }

    pub fn prefer_largest_upload(&self) -> bool {
        if !self.lock_state().waiting_large.is_empty() {
            return true;
        }
        let (level, _, _, _) = self.compute_waterline(None);
        matches!(level.as_str(), "yellow" | "orange" | "red")
    }

    pub fn record_video_size(&self, size_bytes: u64) {
        if size_bytes == 0 {
            return;
        }
        let mut state = self.lock_state();
        Self::record_video_size_in(&mut state, size_bytes);
    }

    fn record_video_size_in(state: &mut DiskSchedulerState, size_bytes: u64) {
        if size_bytes == 0 {
            return;
        }
        let clamped = size_bytes.clamp(Self::MIN_EST_VIDEO_BYTES, Self::MAX_EST_VIDEO_BYTES);
        state.avg_video_bytes = (state.avg_video_bytes as f64 * 0.7 + clamped as f64 * 0.3) as u64;
    }

    pub fn snapshot(&self) -> Value {
        self.snapshot_with_sampled_free(None)
    }

    pub fn snapshot_with_sampled_free(&self, sampled_free: Option<u64>) -> Value {
        let (level, allowed, free, headroom) = self.compute_waterline(sampled_free);
        let (
            active_downloads,
            active_uploads,
            pending_count,
            pending_bytes,
            has_large_waiter,
            waiting_for_space,
        ) = {
            let state = self.lock_state();
            let large = state
                .waiting_large
                .iter()
                .filter(|req| headroom < **req as i128)
                .count();
            let unknown = if level == "red" {
                state.waiting_unknown
            } else {
                0
            };
            (
                state.active_downloads,
                state.active_uploads,
                state.pending_upload_count,
                state.pending_upload_bytes,
                !state.waiting_large.is_empty(),
                large + unknown,
            )
        };
        let mut map = Map::new();
        map.insert("level".to_owned(), Value::String(level.clone()));
        map.insert("active_downloads".to_owned(), Value::from(active_downloads));
        map.insert("allowed_downloads".to_owned(), Value::from(allowed));
        map.insert(
            "max_downloads".to_owned(),
            Value::from(self.inner.max_downloads),
        );
        map.insert("active_uploads".to_owned(), Value::from(active_uploads));
        map.insert(
            "max_uploads".to_owned(),
            Value::from(self.inner.max_uploads),
        );
        map.insert("pending_uploads".to_owned(), Value::from(pending_count));
        map.insert(
            "pending_upload_bytes".to_owned(),
            Value::from(pending_bytes),
        );
        map.insert("free_bytes".to_owned(), Value::from(free));
        map.insert(
            "headroom_bytes".to_owned(),
            Value::from(headroom.max(0) as u64),
        );
        map.insert(
            "reserved_bytes".to_owned(),
            Value::from(self.inner.disk_budget.reserved_bytes()),
        );
        map.insert(
            "waiting_for_space".to_owned(),
            Value::from(waiting_for_space),
        );
        map.insert(
            "prefer_largest_upload".to_owned(),
            Value::Bool(has_large_waiter || level != "green"),
        );
        Value::Object(map)
    }

    pub fn emit_status(&self, force: bool) {
        let Some(callback) = self.inner.on_status.as_ref() else {
            return;
        };
        let now = Instant::now();
        let sampled_free = {
            let mut state = self.lock_state();
            let signature = (
                state.active_downloads,
                state.active_uploads,
                state.pending_upload_count,
                state.waiting_large.len() + state.waiting_unknown,
            );
            if !force
                && state.last_signature == Some(signature)
                && state
                    .last_emit_at
                    .is_some_and(|last| now.duration_since(last).as_secs_f64() < 0.8)
            {
                return;
            }
            state.last_emit_at = Some(now);
            state.last_signature = Some(signature);
            let needs_refresh = state.sampled_at.is_none_or(|sampled| {
                now.duration_since(sampled).as_secs_f64() >= self.inner.telemetry_ttl
            });
            if needs_refresh {
                let free = self.free_bytes();
                state.sampled_free = free;
                state.sampled_at = Some(now);
            }
            state.sampled_free
        };
        callback(self.snapshot_with_sampled_free(Some(sampled_free)));
    }

    pub async fn notify_changed(&self, force_emit: bool) {
        self.inner.notify.notify_waiters();
        self.emit_status(force_emit);
    }

    pub async fn acquire_download_slot(
        &self,
        will_upload: bool,
        required_bytes: u64,
        is_hls: bool,
        cancel_event: &CancelFlag,
        on_wait: Option<SchedulerWaitCallback>,
        on_request_flush: Option<SchedulerFlushCallback>,
    ) -> (bool, String) {
        let req = required_bytes;
        if !will_upload {
            if self.inner.keep_free_bytes > 0 {
                let free = self.free_bytes();
                let headroom = free as i128
                    - self.inner.keep_free_bytes as i128
                    - self.inner.disk_budget.reserved_bytes() as i128;
                if free < self.inner.keep_free_bytes || (req > 0 && headroom < req as i128) {
                    return (
                        false,
                        format!(
                            "VPS 磁盘可用空间不足（{:.2} GB < {:.2} GB），已停止继续下载。",
                            free as f64 / GIB,
                            self.inner.min_free_disk_gb
                        ),
                    );
                }
            }
            loop {
                if cancel_event.is_cancelled() {
                    return (false, "已取消".to_owned());
                }
                let notified = self.inner.notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                let active_hls_check = {
                    let state = self.lock_state();
                    is_hls
                        && req == 0
                        && self.inner.keep_free_bytes > 0
                        && state.active_downloads > 0
                };
                let waterline_blocked =
                    active_hls_check && self.compute_waterline(None).0 != "green";
                let should_wait = {
                    let state = self.lock_state();
                    state.active_downloads >= self.inner.max_downloads || waterline_blocked
                };
                if !should_wait {
                    let mut state = self.lock_state();
                    if cancel_event.is_cancelled() {
                        return (false, "已取消".to_owned());
                    }
                    if state.active_downloads < self.inner.max_downloads {
                        state.active_downloads += 1;
                        drop(state);
                        self.emit_status(false);
                        return (true, String::new());
                    }
                    continue;
                }
                if let Some(flush) = on_request_flush.as_ref() {
                    flush();
                }
                tokio::select! {
                    _ = &mut notified => {},
                    _ = cancel_event.cancelled() => return (false, "已取消".to_owned()),
                    _ = tokio::time::sleep(Duration::from_secs_f64(1.0)) => {},
                }
            }
        }
        let mut logged_wait = false;
        let mut space_wait = SpaceWaitGuard::new(self.clone(), req);
        loop {
            if cancel_event.is_cancelled() {
                return (false, "已取消".to_owned());
            }
            let notified = self.inner.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let (level, mut allowed, free, headroom) = self.compute_waterline(None);
            if is_hls && req == 0 && self.inner.keep_free_bytes > 0 && level != "green" {
                allowed = allowed.min(1);
            }
            let was_waiting_for_space = space_wait.active;
            let outcome: AcquireOutcome = {
                let mut state = self.lock_state();
                let too_many_pending =
                    state.pending_upload_count >= self.inner.max_pending_upload_files;
                let space_blocked =
                    req > 0 && self.inner.keep_free_bytes > 0 && headroom < req as i128;
                let no_releasable_work =
                    state.pending_upload_count == 0 && state.active_downloads == 0;
                let mut effective_allowed = allowed;
                if level == "red" && headroom > 0 && no_releasable_work {
                    effective_allowed = 1;
                }
                if space_blocked || (req == 0 && effective_allowed == 0 && !no_releasable_work) {
                    space_wait.register(&mut state);
                } else if req == 0 {
                    space_wait.clear(&mut state);
                }
                let blocked_by_large_waiter = !state.waiting_large.is_empty() && req == 0;
                let fits = if req > 0 {
                    !space_blocked
                        && state.active_downloads < effective_allowed.max(1)
                        && !too_many_pending
                } else {
                    !blocked_by_large_waiter
                        && (self.inner.keep_free_bytes == 0 || headroom > 0)
                        && state.active_downloads < effective_allowed
                        && !too_many_pending
                };
                if fits {
                    space_wait.clear(&mut state);
                    state.active_downloads += 1;
                    AcquireOutcome::Fits
                } else if no_releasable_work && self.inner.keep_free_bytes > 0 {
                    if space_blocked {
                        AcquireOutcome::Error(format!(
                            "单文件体积 ({:.2} GB) 超过 VPS 可用空间（当前剩余 {:.2} GB，保留红线 {:.1} GB）",
                            req as f64 / GIB,
                            free as f64 / GIB,
                            self.inner.min_free_disk_gb
                        ))
                    } else if headroom <= 0 {
                        AcquireOutcome::Error(format!(
                            "VPS 磁盘可用空间不足（剩余 {:.2} GB < 保留红线 {:.1} GB）",
                            free as f64 / GIB,
                            self.inner.min_free_disk_gb
                        ))
                    } else {
                        AcquireOutcome::Wait {
                            too_many_pending,
                            space_blocked,
                            blocked_by_large_waiter,
                            effective_allowed,
                        }
                    }
                } else {
                    AcquireOutcome::Wait {
                        too_many_pending,
                        space_blocked,
                        blocked_by_large_waiter,
                        effective_allowed,
                    }
                }
            };
            match outcome {
                AcquireOutcome::Fits => {
                    self.emit_status(false);
                    return (true, String::new());
                }
                AcquireOutcome::Error(message) => return (false, message),
                AcquireOutcome::Wait {
                    too_many_pending,
                    space_blocked,
                    blocked_by_large_waiter,
                    effective_allowed,
                } => {
                    if let Some(flush) = on_request_flush.as_ref() {
                        flush();
                    }
                    if !logged_wait {
                        logged_wait = true;
                        let message = if space_blocked {
                            format!(
                                "VPS 剩余空间紧凑（余量 {:.2} GB < 需求 {:.2} GB），暂停该下载并优先上传大文件释放空间...",
                                headroom.max(0) as f64 / GIB,
                                req as f64 / GIB
                            )
                        } else if too_many_pending {
                            "待上传本地文件达到背压上限，正在等待上传释放队列...".to_owned()
                        } else if blocked_by_large_waiter {
                            "正在为等待中的大视频腾出磁盘空间，暂缓开启新下载...".to_owned()
                        } else if effective_allowed < self.inner.max_downloads {
                            format!(
                                "VPS 磁盘水位进入 {level} 区（余量 {:.2} GB），动态调整下载并发为 {effective_allowed}/{}，等待上传释放空间...",
                                headroom.max(0) as f64 / GIB,
                                self.inner.max_downloads
                            )
                        } else {
                            String::new()
                        };
                        if !message.is_empty()
                            && let Some(callback) = on_wait.as_ref()
                        {
                            callback(&message);
                        }
                        if space_blocked || level != "green" || too_many_pending {
                            self.emit_status(true);
                        }
                    } else if was_waiting_for_space != space_wait.active {
                        // A queue wait can turn into a disk wait, or vice versa,
                        // without any slot changing hands.
                        self.emit_status(true);
                    }
                    tokio::select! {
                        _ = &mut notified => {},
                        _ = cancel_event.cancelled() => return (false, "已取消".to_owned()),
                        _ = tokio::time::sleep(Duration::from_secs_f64(1.0)) => {},
                    }
                }
            }
        }
    }

    pub async fn release_download_slot(&self) {
        {
            let mut state = self.lock_state();
            state.active_downloads = state.active_downloads.saturating_sub(1);
        }
        self.inner.notify.notify_waiters();
        self.emit_status(false);
    }

    pub async fn acquire_pending_capacity(
        &self,
        cancel_event: &CancelFlag,
        on_request_flush: Option<SchedulerFlushCallback>,
        size_bytes: u64,
    ) -> bool {
        loop {
            if cancel_event.is_cancelled() {
                return false;
            }
            let notified = self.inner.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let acquired = {
                let mut state = self.lock_state();
                if cancel_event.is_cancelled() {
                    return false;
                }
                if state.pending_upload_count >= self.inner.max_pending_upload_files {
                    false
                } else {
                    Self::record_video_size_in(&mut state, size_bytes);
                    state.pending_upload_count += 1;
                    state.pending_upload_bytes =
                        state.pending_upload_bytes.saturating_add(size_bytes);
                    true
                }
            };
            if acquired {
                self.inner.notify.notify_waiters();
                self.emit_status(false);
                return true;
            }
            if let Some(flush) = on_request_flush.as_ref() {
                flush();
            }
            tokio::select! {
                _ = &mut notified => {},
                _ = cancel_event.cancelled() => return false,
                _ = tokio::time::sleep(Duration::from_secs_f64(1.0)) => {},
            }
        }
    }

    pub async fn on_upload_queued(&self, size_bytes: u64) {
        {
            let mut state = self.lock_state();
            Self::record_video_size_in(&mut state, size_bytes);
            state.pending_upload_count += 1;
            state.pending_upload_bytes = state.pending_upload_bytes.saturating_add(size_bytes);
        }
        self.inner.notify.notify_waiters();
        self.emit_status(false);
    }

    pub async fn on_upload_started(&self) {
        {
            let mut state = self.lock_state();
            state.active_uploads += 1;
        }
        self.emit_status(false);
    }

    pub async fn on_upload_item_released(&self, size_bytes: u64) {
        {
            let mut state = self.lock_state();
            state.pending_upload_count = state.pending_upload_count.saturating_sub(1);
            state.pending_upload_bytes = state.pending_upload_bytes.saturating_sub(size_bytes);
        }
        self.inner.notify.notify_waiters();
        self.emit_status(true);
    }

    pub async fn on_upload_finished(&self, count: u32, total_bytes: u64) {
        {
            let mut state = self.lock_state();
            state.active_uploads = state.active_uploads.saturating_sub(1);
            state.pending_upload_count = state.pending_upload_count.saturating_sub(count);
            state.pending_upload_bytes = state.pending_upload_bytes.saturating_sub(total_bytes);
        }
        self.inner.notify.notify_waiters();
        self.emit_status(true);
    }

    pub async fn on_upload_discarded(&self, count: u32, total_bytes: u64) {
        {
            let mut state = self.lock_state();
            state.pending_upload_count = state.pending_upload_count.saturating_sub(count);
            state.pending_upload_bytes = state.pending_upload_bytes.saturating_sub(total_bytes);
        }
        self.inner.notify.notify_waiters();
        self.emit_status(false);
    }
}

enum AcquireOutcome {
    Fits,
    Error(String),
    Wait {
        too_many_pending: bool,
        space_blocked: bool,
        blocked_by_large_waiter: bool,
        effective_allowed: u32,
    },
}

struct SmartPoolState {
    items: Vec<UploadQueuedItem>,
    seq: u64,
    downloads_done: bool,
    flush_requested: bool,
}

struct SmartUploadPoolInner {
    scheduler: AdaptiveDiskScheduler,
    batch_trigger_size: usize,
    chunk_size: usize,
    allow_small_micro_batch: bool,
    state: Mutex<SmartPoolState>,
    notify: Notify,
}

#[derive(Clone)]
pub struct SmartUploadPool {
    inner: Arc<SmartUploadPoolInner>,
}

impl SmartUploadPool {
    pub const SMALL_FILE_THRESHOLD_BYTES: u64 = 150 * MIB_U64;
    pub const MAX_SMALL_BATCH: usize = 3;
    pub const MAX_BATCH_WAIT_SECONDS: f64 = 3.0;

    pub fn new(
        scheduler: AdaptiveDiskScheduler,
        batch_trigger_size: usize,
        chunk_size: usize,
        allow_small_micro_batch: bool,
    ) -> Self {
        Self {
            inner: Arc::new(SmartUploadPoolInner {
                scheduler,
                batch_trigger_size: batch_trigger_size.max(1),
                chunk_size: chunk_size.max(1),
                allow_small_micro_batch,
                state: Mutex::new(SmartPoolState {
                    items: Vec::new(),
                    seq: 0,
                    downloads_done: false,
                    flush_requested: false,
                }),
                notify: Notify::new(),
            }),
        }
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, SmartPoolState> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub async fn put(&self, mut item: UploadQueuedItem, cancel_event: Option<&CancelFlag>) -> bool {
        if cancel_event.is_some_and(CancelFlag::is_cancelled) {
            return false;
        }
        let mut state = self.lock_state();
        if cancel_event.is_some_and(CancelFlag::is_cancelled) {
            return false;
        }
        state.seq += 1;
        item.enqueued_seq = state.seq;
        state.items.push(item);
        drop(state);
        self.inner.notify.notify_waiters();
        true
    }

    pub async fn request_flush(&self) {
        let mut state = self.lock_state();
        if !state.flush_requested {
            state.flush_requested = true;
            drop(state);
            self.inner.notify.notify_waiters();
        }
    }

    pub fn request_flush_nowait(&self) {
        let mut state = self.lock_state();
        if !state.flush_requested {
            state.flush_requested = true;
            drop(state);
            self.inner.notify.notify_waiters();
        }
    }

    pub async fn mark_downloads_done(&self) {
        {
            let mut state = self.lock_state();
            state.downloads_done = true;
        }
        self.inner.notify.notify_waiters();
    }

    pub async fn notify_cancel(&self) {
        self.inner.notify.notify_waiters();
    }

    pub async fn drain_all(&self) -> Vec<UploadQueuedItem> {
        let drained = {
            let mut state = self.lock_state();
            let drained = std::mem::take(&mut state.items);
            state.flush_requested = false;
            drained
        };
        self.inner.notify.notify_waiters();
        drained
    }

    fn ready_keys(&self, state: &SmartPoolState) -> Vec<(String, String, PathBuf)> {
        if state.downloads_done || state.flush_requested || self.inner.batch_trigger_size <= 1 {
            let mut keys: Vec<(String, String, PathBuf)> = Vec::new();
            for item in &state.items {
                let key = (
                    item.site.clone(),
                    item.uploader_folder.clone(),
                    item.download_dir.clone(),
                );
                if !keys.contains(&key) {
                    keys.push(key);
                }
            }
            return keys;
        }
        let cutoff = monotonic_seconds() - Self::MAX_BATCH_WAIT_SECONDS;
        let mut counts: HashMap<(String, String, PathBuf), usize> = HashMap::new();
        let mut ready: Vec<(String, String, PathBuf)> = Vec::new();
        for item in &state.items {
            let key = (
                item.site.clone(),
                item.uploader_folder.clone(),
                item.download_dir.clone(),
            );
            let count = counts.entry(key.clone()).or_insert(0);
            *count += 1;
            if (*count >= self.inner.batch_trigger_size || item.enqueued_at <= cutoff)
                && !ready.contains(&key)
            {
                ready.push(key);
            }
        }
        ready
    }

    pub async fn take_next_chunk(
        &self,
        cancel_event: &CancelFlag,
    ) -> Option<Vec<UploadQueuedItem>> {
        loop {
            if cancel_event.is_cancelled() {
                return None;
            }
            let notified = self.inner.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let selected = {
                let mut state = self.lock_state();
                let ready_keys = self.ready_keys(&state);
                let candidates: Vec<UploadQueuedItem> = state
                    .items
                    .iter()
                    .filter(|item| {
                        ready_keys.contains(&(
                            item.site.clone(),
                            item.uploader_folder.clone(),
                            item.download_dir.clone(),
                        ))
                    })
                    .cloned()
                    .collect();
                if candidates.is_empty() {
                    if state.downloads_done {
                        return None;
                    }
                    None
                } else {
                    let prefer_largest = self.inner.scheduler.prefer_largest_upload();
                    let anchor = if prefer_largest {
                        candidates
                            .iter()
                            .max_by_key(|item| {
                                (item.file_size, std::cmp::Reverse(item.enqueued_seq))
                            })
                            .cloned()
                    } else {
                        candidates
                            .iter()
                            .min_by_key(|item| item.enqueued_seq)
                            .cloned()
                    };
                    let anchor = match anchor {
                        Some(anchor) => anchor,
                        None => continue,
                    };
                    let group_key = (
                        anchor.site.clone(),
                        anchor.uploader_folder.clone(),
                        anchor.download_dir.clone(),
                    );
                    let mut same_group: Vec<UploadQueuedItem> = candidates
                        .iter()
                        .filter(|item| {
                            (
                                item.site.clone(),
                                item.uploader_folder.clone(),
                                item.download_dir.clone(),
                            ) == group_key
                        })
                        .cloned()
                        .collect();
                    if prefer_largest {
                        same_group.sort_by_key(|item| {
                            (std::cmp::Reverse(item.file_size), item.enqueued_seq)
                        });
                    } else {
                        same_group.sort_by_key(|item| item.enqueued_seq);
                    }
                    let selected: Vec<UploadQueuedItem> =
                        if anchor.file_size >= Self::SMALL_FILE_THRESHOLD_BYTES {
                            vec![anchor.clone()]
                        } else if self.inner.chunk_size > 1 {
                            same_group
                                .iter()
                                .filter(|item| item.file_size < Self::SMALL_FILE_THRESHOLD_BYTES)
                                .take(self.inner.chunk_size)
                                .cloned()
                                .collect()
                        } else if self.inner.allow_small_micro_batch
                            && !prefer_largest
                            && self.inner.scheduler.keep_free_bytes() > 0
                            && anchor.file_size > 0
                            && anchor.file_size < Self::SMALL_FILE_THRESHOLD_BYTES
                        {
                            same_group
                                .iter()
                                .filter(|item| {
                                    item.file_size > 0
                                        && item.file_size < Self::SMALL_FILE_THRESHOLD_BYTES
                                })
                                .take(Self::MAX_SMALL_BATCH)
                                .cloned()
                                .collect()
                        } else {
                            vec![anchor.clone()]
                        };
                    let selected_ids: std::collections::HashSet<i64> =
                        selected.iter().map(|item| item.item_id).collect();
                    state
                        .items
                        .retain(|item| !selected_ids.contains(&item.item_id));
                    if state.items.is_empty() {
                        state.flush_requested = false;
                    }
                    Some(selected)
                }
            };
            if let Some(selected) = selected {
                return Some(selected);
            }
            tokio::select! {
                _ = &mut notified => {},
                _ = cancel_event.cancelled() => return None,
                _ = tokio::time::sleep(Duration::from_secs_f64(1.0)) => {},
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    #[test]
    fn waterline_transitions_use_hysteresis() {
        let dir = std::env::temp_dir();
        let free = Arc::new(AtomicU64::new((11.0 * GIB) as u64));
        let free_clone = free.clone();
        let budget = DownloadDiskBudget::with_disk_usage_fn(
            &dir,
            2 * GIB_U64,
            Arc::new(move |_path| (free_clone.load(Ordering::SeqCst), 0)),
        );
        let scheduler = AdaptiveDiskScheduler::new(
            &dir,
            budget,
            AdaptiveDiskSchedulerOptions {
                max_downloads: 8,
                max_uploads: 2,
                min_free_disk_gb: 2.0,
                ..AdaptiveDiskSchedulerOptions::default()
            },
        );
        let (level, allowed, _, _) = scheduler.compute_waterline(None);
        assert_eq!((level.as_str(), allowed), ("green", 8));
        free.store((9.9 * GIB) as u64, Ordering::SeqCst);
        let (level, allowed, _, _) = scheduler.compute_waterline(None);
        assert_eq!((level.as_str(), allowed), ("yellow", 4));
        free.store((10.2 * GIB) as u64, Ordering::SeqCst);
        let (level, allowed, _, _) = scheduler.compute_waterline(None);
        assert_eq!((level.as_str(), allowed), ("yellow", 4));
        free.store((10.0 * GIB + 600.0 * MIB) as u64, Ordering::SeqCst);
        let (level, allowed, _, _) = scheduler.compute_waterline(None);
        assert_eq!((level.as_str(), allowed), ("green", 8));
    }
}
