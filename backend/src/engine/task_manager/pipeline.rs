//! Streaming pre-parse -> byte-adaptive download -> multi-worker upload pipeline.
//!
//! Semantic port of `TaskManager._run_download_upload_pipeline` in
//! `backend/app/engine/task_manager.py`.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Map, Value, json};
use tokio::sync::{Semaphore, mpsc};

use crate::config::RuntimeSettings;
use crate::db::repo::{VideoUpsert, normalize_site, utc_now_iso};
use crate::engine::disk_scheduler::{
    AdaptiveDiskScheduler, AdaptiveDiskSchedulerOptions, SmartUploadPool, UploadQueuedItem,
    monotonic_seconds,
};
use crate::parsers::client::{CancelFlag, TaskHttpContext};
use crate::parsers::pornhub::video::{
    DetailFetchOptions, VideoDetail, extract_viewkey_from_url, fetch_single_video_detail,
    matches_keywords,
};
use crate::services::downloader::{
    DownloadDiskBudget, Mp4DownloadOptions, download_mp4_with_resume, remove_download_checkpoint,
};
use crate::services::file_ops::{delete_verified_source, file_snapshot};
use crate::services::filename::{
    format_remote_video_filename, is_within_directory, normalize_remote_path_key,
    normalized_quality,
};
use crate::services::hls::{
    HLS_JOB_BUFFER_BYTES, HlsDownloadOptions, HlsMemoryBudget, download_hls_to_mp4, is_hls_url,
};
use crate::services::uploader::{
    FileSnapshot, UploadBatchOptions, UploadBudget, UploadProgressCallback, UploadSessionCache,
    UploadVerifiedCallback, build_remote_dir, detect_available_memory_bytes,
    parse_upload_buffer_budget_override, resolve_upload_buffer_budget, resolve_upload_remote_rel,
    upload_file_batch,
};

use super::helpers::{
    LocalFileError, PendingParseSpec, existing_local_file, expected_file_size, item_site, json_i64,
    json_str, ledger_quality_satisfies_request, prune_empty_parents,
    resolve_download_and_temp_dirs, target_folder_name, uploaded_ledger_satisfies_request,
};
use super::{RcloneChainPreparation, TaskManager};

pub type OnDetailParsedCallback =
    Arc<dyn Fn(VideoDetail) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

type UploadTimingState = Arc<Mutex<(Option<f64>, HashMap<String, f64>)>>;

#[derive(Clone, Default)]
pub struct PipelineOptions {
    pub auto_upload: bool,
    pub redownload: bool,
    pub preferred_qualities: Option<BTreeSet<String>>,
    pub item_preferred_qualities: Option<HashMap<i64, Option<BTreeSet<String>>>>,
    pub allow_reparse_retry: bool,
    pub parse_specs: Option<HashMap<i64, PendingParseSpec>>,
    pub include_keywords: Option<BTreeSet<String>>,
    pub exclude_keywords: Option<BTreeSet<String>>,
    pub on_detail_parsed: Option<OnDetailParsedCallback>,
    pub require_detail_for_skipped: bool,
    pub uploader_display_names: HashMap<String, String>,
}

#[derive(Debug, Clone, Default)]
pub struct PipelineResult {
    pub uploaded_by_uploader: HashMap<String, i64>,
    pub failed_urls_by_uploader: HashMap<String, Vec<String>>,
}

#[derive(Default)]
struct RemotePathRegistry {
    /// Committed ledger paths indexed by `normalize_remote_path_key(remote_path)`.
    /// Loaded lazily once per upload pipeline and updated incrementally on commit
    /// so batches and failover attempts do not re-scan the full `videos` table.
    committed: Option<HashMap<String, Vec<(String, String)>>>,
    /// In-flight path reservations held across concurrent upload workers:
    /// `norm_key -> (owner_viewkey, planned_full_path)`.
    reserved: HashMap<String, (String, String)>,
}

struct RemotePathReservationGuard {
    shared: Arc<PipelineShared>,
    entries: Vec<(String, String)>,
}

impl Drop for RemotePathReservationGuard {
    fn drop(&mut self) {
        if self.entries.is_empty() {
            return;
        }
        let mut reg = self
            .shared
            .remote_paths
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        for (norm_key, viewkey) in &self.entries {
            if reg
                .reserved
                .get(norm_key)
                .is_some_and(|(owner, _)| owner == viewkey)
            {
                reg.reserved.remove(norm_key);
            }
        }
    }
}

struct PipelineShared {
    mgr: TaskManager,
    job_id: i64,
    settings: RuntimeSettings,
    ph_ctx: Arc<TaskHttpContext>,
    xh_ctx: Option<Arc<TaskHttpContext>>,
    cancel: CancelFlag,
    options: PipelineOptions,
    disk_budget: DownloadDiskBudget,
    scheduler: AdaptiveDiskScheduler,
    upload_pool: SmartUploadPool,
    upload_session_cache: UploadSessionCache,
    hls_segment_sem: Arc<Semaphore>,
    hls_remux_sem: Arc<Semaphore>,
    mp4_range_sem: Arc<Semaphore>,
    hls_memory_budget: HlsMemoryBudget,
    per_video_hls_workers: usize,
    configured_remote_chain: Vec<String>,
    known_display_names: HashMap<String, String>,
    item_display_names: Mutex<HashMap<i64, String>>,
    /// Item IDs whose detail page was parsed (and keyword-filtered) in this run.
    detail_parsed_items: Mutex<HashSet<i64>>,
    uploaded_by_uploader: Mutex<HashMap<String, i64>>,
    failed_urls_by_uploader: Mutex<HashMap<String, Vec<String>>>,
    refresh_lock: tokio::sync::Mutex<Option<Instant>>,
    remote_paths_init: tokio::sync::Mutex<()>,
    remote_paths: Mutex<RemotePathRegistry>,
}

/// Placeholder titles carry no usable title for keyword filtering: the viewkey
/// fallback used for queued manual links, full URLs, and parser "unknown
/// title" fallbacks must all be treated as missing.
fn is_placeholder_video_title(title: &str, viewkey: &str, page_url: &str) -> bool {
    let title = title.trim();
    if title.is_empty() {
        return true;
    }
    let lower = title.to_lowercase();
    if lower.contains("://") || lower.contains("view_video.php") {
        return true;
    }
    if title.starts_with("未知标题") {
        return true;
    }
    if !viewkey.is_empty() && title.eq_ignore_ascii_case(viewkey) {
        return true;
    }
    !page_url.is_empty() && title == page_url.trim()
}

/// Resolve the most trustworthy title available before any local-file reuse:
/// the job item title wins when it is not a placeholder, then the ledger title.
fn reliable_item_title(
    item: &Map<String, Value>,
    ledger: Option<&Map<String, Value>>,
    viewkey: &str,
    page_url: &str,
) -> Option<String> {
    let item_title = json_str(item, "title");
    if !is_placeholder_video_title(item_title, viewkey, page_url) {
        return Some(item_title.trim().to_owned());
    }
    if let Some(row) = ledger {
        let ledger_title = json_str(row, "title");
        if !is_placeholder_video_title(ledger_title, viewkey, page_url) {
            return Some(ledger_title.trim().to_owned());
        }
    }
    None
}

impl PipelineShared {
    fn ctx_for_site(&self, site: &str) -> Arc<TaskHttpContext> {
        if normalize_site(site) == "xhamster"
            && let Some(xh) = self.xh_ctx.as_ref()
        {
            return xh.clone();
        }
        self.ph_ctx.clone()
    }

    fn resolve_item_display_name(&self, item_id: i64, uploader: &str) -> String {
        if let Some(name) = self
            .item_display_names
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&item_id)
            .cloned()
            && !name.is_empty()
        {
            return name;
        }
        let key = uploader.trim().to_lowercase();
        self.known_display_names
            .get(&key)
            .cloned()
            .unwrap_or_default()
    }

    fn record_failed_url(&self, folder: &str, page_url: &str) {
        if page_url.is_empty() {
            return;
        }
        let mut map = self
            .failed_urls_by_uploader
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let list = map.entry(folder.to_owned()).or_default();
        if !list.iter().any(|u| u == page_url) {
            list.push(page_url.to_owned());
        }
    }

    fn record_uploaded(&self, folder: &str) {
        let mut map = self
            .uploaded_by_uploader
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        *map.entry(folder.to_owned()).or_insert(0) += 1;
    }

    fn resolve_item_qualities(&self, item_id: i64) -> Option<BTreeSet<String>> {
        if let Some(map) = self.options.item_preferred_qualities.as_ref()
            && let Some(val) = map.get(&item_id)
        {
            return val.clone();
        }
        self.options.preferred_qualities.clone()
    }

    fn keywords_active(&self) -> bool {
        self.options
            .include_keywords
            .as_ref()
            .is_some_and(|set| !set.is_empty())
            || self
                .options
                .exclude_keywords
                .as_ref()
                .is_some_and(|set| !set.is_empty())
    }

    fn keyword_filter_reason(&self, title: &str) -> Option<String> {
        matches_keywords(
            title,
            self.options.include_keywords.as_ref(),
            self.options.exclude_keywords.as_ref(),
        )
    }

    /// Mark an item skipped because its reliable title matched the keyword
    /// filter. The local file and ledger row are deliberately left untouched
    /// and nothing is queued for upload.
    async fn skip_item_for_keyword_filter(&self, item_id: i64, title: &str, reason: &str) {
        self.mgr.events().emit_log(
            "INFO",
            &format!(
                "{title}: 命中关键词筛选，跳过本地复用与上传（{reason}），已保留本地文件与账本"
            ),
            Some(self.job_id),
        );
        let patch = Map::from_iter([
            ("status".to_owned(), json!("skipped")),
            ("error_message".to_owned(), json!(reason)),
        ]);
        let updated = self
            .mgr
            .repo()
            .update_job_item(item_id, &patch)
            .await
            .ok()
            .flatten();
        self.emit_item_updated(updated);
        self.refresh_job_progress(false).await;
    }

    fn emit_item_updated(&self, item: Option<Map<String, Value>>) {
        if let Some(item) = item
            && !self.cancel.is_cancelled()
        {
            self.mgr
                .events()
                .broadcast("item_updated", Value::Object(item));
        }
    }

    async fn refresh_job_progress(&self, force: bool) {
        let mut guard = self.refresh_lock.lock().await;
        if !force
            && (self.cancel.is_cancelled()
                || guard.is_some_and(|last| last.elapsed() < Duration::from_millis(250)))
        {
            return;
        }
        *guard = Some(Instant::now());
        drop(guard);
        if let Ok(Some(refreshed)) = self
            .mgr
            .repo()
            .recalculate_job_counts(self.job_id, true, 0)
            .await
            && !self.cancel.is_cancelled()
        {
            self.mgr
                .events()
                .broadcast("job_updated", Value::Object(refreshed));
        }
    }

    async fn mark_entries_cancelled(&self, entries: &[UploadQueuedItem]) {
        if entries.is_empty() {
            return;
        }
        let halted = !self.mgr.current_halt_reason().is_empty();
        let reason = if halted {
            "因触发网盘限额已暂停，保留本地文件"
        } else {
            "上传已取消，保留本地文件"
        };
        let (level, label) = if halted {
            ("WARNING", "上传暂停")
        } else {
            ("INFO", "上传已取消")
        };
        self.mark_entries_with_reason(entries, reason, level, label)
            .await;
    }

    /// Mark upload entries as cancelled/failed with a custom reason while
    /// leaving their local files and pending-upload ledger rows intact.
    async fn mark_entries_with_reason(
        &self,
        entries: &[UploadQueuedItem],
        reason: &str,
        level: &str,
        label: &str,
    ) {
        if entries.is_empty() {
            return;
        }
        let ids: Vec<i64> = entries.iter().map(|e| e.item_id).collect();
        let _ = self
            .mgr
            .repo()
            .cancel_job_uploads(self.job_id, &ids, reason)
            .await;
        for entry in entries {
            self.mgr.events().clear_item_progress(entry.item_id);
            let name = entry
                .local_path
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            self.mgr.events().emit_log(
                level,
                &format!("[{label}] {name}: {reason}"),
                Some(self.job_id),
            );
        }
    }

    /// Whole-chain cooldown handling for a chunk that has not attempted any
    /// remote yet. No `rclone copy` is issued: every entry is preserved as a
    /// pending upload and the job is parked with a clear halt reason without
    /// cancelling the still-running downloads.
    async fn skip_chunk_for_remote_cooldown(
        &self,
        chunk: &[UploadQueuedItem],
        prep: &RcloneChainPreparation,
    ) {
        if chunk.is_empty() {
            return;
        }
        if self.cancel.is_cancelled() {
            self.mark_entries_cancelled(chunk).await;
        } else {
            let message = prep.all_cooled_down_message();
            if self.mgr.current_halt_reason().is_empty() {
                self.mgr.set_current_halt_reason(message.clone());
            }
            self.mgr.events().emit_log(
                "WARNING",
                &format!(
                    "[上传暂停] 网盘链（{}）全部处于限额冷却中，最早解封时间：{}；已跳过 {} 个视频，本地文件保留为待补传状态",
                    prep.chain_label(),
                    prep.recovery_hint(),
                    chunk.len()
                ),
                Some(self.job_id),
            );
            self.mark_entries_with_reason(chunk, &message, "WARNING", "上传暂停")
                .await;
        }
        let chunk_bytes: u64 = chunk.iter().map(|e| e.file_size).sum();
        self.scheduler
            .on_upload_discarded(chunk.len() as u32, chunk_bytes)
            .await;
        self.refresh_job_progress(false).await;
    }

    fn halt_for_all_remotes_exhausted(&self, remote_chain: &[String], fatal_limit: &str) {
        if self.cancel.is_cancelled() {
            return;
        }
        if self.mgr.current_halt_reason().is_empty() {
            let halt_msg = if remote_chain.len() > 1 {
                format!(
                    "所有配置的网盘（{}）均已达到上传/空间限额（{fatal_limit}）",
                    remote_chain.join(", ")
                )
            } else {
                fatal_limit.to_owned()
            };
            self.mgr.set_current_halt_reason(halt_msg.clone());
            self.mgr.events().emit_log(
                "ERROR",
                &format!(
                    "检测到网盘上传硬性限制（{halt_msg}），已自动暂停当前任务剩余下载与上传，本地已下载文件均已保留。"
                ),
                Some(self.job_id),
            );
        }
        self.cancel.cancel();
        self.mgr.events().set_job_cancelling(self.job_id);
        self.mgr.events().clear_job_progress(self.job_id);
        self.mgr.events().broadcast("overview_changed", json!({}));
    }

    #[allow(clippy::too_many_arguments)]
    async fn enqueue_for_upload(
        &self,
        item_id: i64,
        viewkey: &str,
        uploader_folder: &str,
        download_dir: PathBuf,
        local_path: PathBuf,
        page_url: &str,
        file_size: u64,
        published_at: &str,
        site: &str,
    ) {
        let mut size = file_size;
        if size == 0 {
            size = std::fs::metadata(&local_path).map(|m| m.len()).unwrap_or(0);
        }
        let entry = UploadQueuedItem {
            item_id,
            viewkey: viewkey.to_owned(),
            uploader_folder: uploader_folder.to_owned(),
            download_dir,
            local_path,
            page_url: page_url.to_owned(),
            file_size: size,
            enqueued_seq: 0,
            published_at: published_at.trim().to_owned(),
            site: normalize_site(site),
            enqueued_at: monotonic_seconds(),
        };
        let pool_flush = self.upload_pool.clone();
        let flush_cb = Arc::new(move || pool_flush.request_flush_nowait());
        if self
            .scheduler
            .acquire_pending_capacity(&self.cancel, Some(flush_cb), size)
            .await
        {
            if self
                .upload_pool
                .put(entry.clone(), Some(&self.cancel))
                .await
            {
                return;
            }
            self.scheduler.on_upload_discarded(1, size).await;
        }
        self.mark_entries_cancelled(&[entry]).await;
    }

    async fn upload_chunk(self: &Arc<Self>, chunk: Vec<UploadQueuedItem>) {
        if chunk.is_empty() {
            return;
        }
        let uploader_folder = chunk[0].uploader_folder.clone();
        let download_dir = chunk[0].download_dir.clone();
        let chunk_site = normalize_site(&chunk[0].site);
        let vk_to_entry: Arc<HashMap<String, UploadQueuedItem>> = Arc::new(
            chunk
                .iter()
                .map(|e| (e.viewkey.clone(), e.clone()))
                .collect(),
        );
        let chunk_bytes: u64 = chunk.iter().map(|e| e.file_size).sum();
        let primary_remote = self
            .settings
            .rclone_remote
            .trim()
            .trim_end_matches(':')
            .to_owned();
        let remote_chain = if !self.configured_remote_chain.is_empty() {
            self.configured_remote_chain.clone()
        } else {
            self.mgr.effective_rclone_chain(&self.settings)
        };
        // Distinguish "the whole chain was already cooling down when this
        // chunk started" from "all remotes were exhausted by quota failures
        // during this attempt". Only the latter halts/cancels the job; the
        // former keeps local files as pending uploads and lets downloads run.
        let chain_prep = self.mgr.prepare_rclone_chain_for_job(&self.settings);
        if chain_prep.all_cooled_down {
            self.skip_chunk_for_remote_cooldown(&chunk, &chain_prep)
                .await;
            return;
        }

        let upload_active = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let commit_lock = Arc::new(tokio::sync::Mutex::new(()));
        let committed_vks: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));
        let released_stats: Arc<Mutex<(u32, u64)>> = Arc::new(Mutex::new((0, 0)));
        let timing_state: UploadTimingState = Arc::new(Mutex::new((None, HashMap::new())));

        self.scheduler.on_upload_started().await;

        let mut early_return = false;
        for entry in &chunk {
            if self.cancel.is_cancelled() {
                self.mark_entries_cancelled(&chunk).await;
                early_return = true;
                break;
            }
            let mut fields = Map::new();
            fields.insert("status".to_owned(), Value::String("uploading".to_owned()));
            let it = self
                .mgr
                .repo()
                .update_job_item(entry.item_id, &fields)
                .await
                .ok()
                .flatten();
            if self.cancel.is_cancelled() {
                continue;
            }
            self.emit_item_updated(it);
            self.mgr.events().emit_item_progress(
                self.job_id,
                entry.item_id,
                0,
                entry.file_size as i64,
                0.0,
                "uploading",
            );
        }

        if !early_return {
            let mut remote_names_map: HashMap<String, String> = HashMap::new();
            for entry in &chunk {
                let local_name = entry
                    .local_path
                    .file_name()
                    .map(|n| n.to_string_lossy().into_owned())
                    .unwrap_or_default();
                let dated =
                    format_remote_video_filename(&local_name, Some(&entry.published_at), 200);
                if !dated.is_empty() && dated != local_name {
                    remote_names_map.insert(entry.viewkey.clone(), dated);
                }
            }

            let mut remaining_entries: Vec<UploadQueuedItem> = chunk.clone();
            let mut tried_remotes: HashSet<String> = HashSet::new();

            while !remaining_entries.is_empty() && !self.cancel.is_cancelled() {
                let active_remote =
                    self.mgr
                        .pick_upload_remote(&self.settings, Some(&tried_remotes), true);
                let Some(active_remote) = active_remote else {
                    // A whole-chain cooldown that already existed when the
                    // chunk started was handled before this loop. Reaching
                    // this branch means every remote was exhausted by quota
                    // failures during this attempt: keep the existing
                    // hard-limit halt/cancel semantics.
                    let snapshot = self.mgr.get_remote_cooldowns_snapshot();
                    let fallback_reason = remote_chain
                        .iter()
                        .find_map(|r| {
                            snapshot
                                .get(&r.to_lowercase())
                                .and_then(|v| v.get("reason"))
                                .and_then(Value::as_str)
                                .filter(|s| !s.is_empty())
                                .map(str::to_owned)
                        })
                        .unwrap_or_else(|| "已达到网盘上传或空间限额".to_owned());
                    self.halt_for_all_remotes_exhausted(&remote_chain, &fallback_reason);
                    break;
                };

                tried_remotes.insert(active_remote.to_lowercase());
                let mut effective_settings = self.settings.clone();
                if !active_remote.eq_ignore_ascii_case(&primary_remote) {
                    effective_settings.rclone_remote = active_remote.clone();
                }
                let remote_target =
                    build_remote_dir(&effective_settings, &uploader_folder, &chunk_site)
                        .unwrap_or_else(|_| format!("{active_remote}:{uploader_folder}"));
                let _remote_path_guard = self
                    .reserve_non_conflicting_uploads(
                        &mut remaining_entries,
                        &remote_target,
                        &download_dir,
                        &remote_names_map,
                    )
                    .await;
                if remaining_entries.is_empty() {
                    break;
                }
                let files_vec: Vec<(String, PathBuf)> = remaining_entries
                    .iter()
                    .map(|e| (e.viewkey.clone(), e.local_path.clone()))
                    .collect();
                let batch_remote_names: HashMap<String, String> = remaining_entries
                    .iter()
                    .filter_map(|e| {
                        remote_names_map
                            .get(&e.viewkey)
                            .map(|n| (e.viewkey.clone(), n.clone()))
                    })
                    .collect();

                if remaining_entries.len() == 1 {
                    let one = &remaining_entries[0];
                    let size_tag = if one.file_size > 0 {
                        format!(" ({:.1} MB)", one.file_size as f64 / (1024.0 * 1024.0))
                    } else {
                        String::new()
                    };
                    let remote_label = batch_remote_names
                        .get(&one.viewkey)
                        .cloned()
                        .unwrap_or_else(|| {
                            one.local_path
                                .file_name()
                                .map(|n| n.to_string_lossy().into_owned())
                                .unwrap_or_default()
                        });
                    self.mgr.events().emit_log(
                        "INFO",
                        &format!("[上传] 开始上传至 {remote_target}: {remote_label}{size_tag}"),
                        Some(self.job_id),
                    );
                } else {
                    self.mgr.events().emit_log(
                        "INFO",
                        &format!(
                            "[上传] 开始向 {remote_target} 并行上传 {} 个视频...",
                            remaining_entries.len()
                        ),
                        Some(self.job_id),
                    );
                }

                let upload_started = monotonic_seconds();
                {
                    let mut guard = timing_state.lock().unwrap_or_else(|p| p.into_inner());
                    guard.0 = None;
                    guard.1.clear();
                }

                let on_progress: UploadProgressCallback = {
                    let shared = self.clone();
                    let upload_active = upload_active.clone();
                    let committed_vks = committed_vks.clone();
                    let timing_state = timing_state.clone();
                    let vk_to_entry = vk_to_entry.clone();
                    Arc::new(
                        move |vk: &str, sent: u64, total: u64, speed: f64, phase: &str| {
                            if !upload_active.load(std::sync::atomic::Ordering::SeqCst)
                                || shared.cancel.is_cancelled()
                            {
                                return;
                            }
                            if committed_vks
                                .lock()
                                .unwrap_or_else(|p| p.into_inner())
                                .contains(vk)
                            {
                                return;
                            }
                            if phase != "queued" {
                                let now_ts = monotonic_seconds();
                                let mut t = timing_state.lock().unwrap_or_else(|p| p.into_inner());
                                if t.0.is_none() {
                                    t.0 = Some(now_ts);
                                }
                                t.1.entry(vk.to_owned()).or_insert(now_ts);
                            }
                            if let Some(entry) = vk_to_entry.get(vk) {
                                shared.mgr.events().emit_item_progress(
                                    shared.job_id,
                                    entry.item_id,
                                    sent as i64,
                                    if total > 0 { total } else { entry.file_size } as i64,
                                    speed,
                                    phase,
                                );
                            }
                        },
                    )
                };

                let single_in_batch = remaining_entries.len() == 1;
                let batch_remote_names_arc = Arc::new(batch_remote_names.clone());

                let on_file_verified: UploadVerifiedCallback = {
                    let shared = self.clone();
                    let vk_to_entry = vk_to_entry.clone();
                    let commit_lock = commit_lock.clone();
                    let committed_vks = committed_vks.clone();
                    let released_stats = released_stats.clone();
                    let timing_state = timing_state.clone();
                    let batch_remote_names = batch_remote_names_arc.clone();
                    let uploader_folder = uploader_folder.clone();
                    Arc::new(
                        move |vk_done: &str,
                              snapshot_done: FileSnapshot,
                              remote_path_done: &str,
                              remote_dir_done: &str| {
                            let shared = shared.clone();
                            let entry_done = vk_to_entry.get(vk_done).cloned();
                            let commit_lock = commit_lock.clone();
                            let committed_vks = committed_vks.clone();
                            let released_stats = released_stats.clone();
                            let timing_state = timing_state.clone();
                            let batch_remote_names = batch_remote_names.clone();
                            let uploader_folder = uploader_folder.clone();
                            let remote_path_done = remote_path_done.to_owned();
                            let remote_dir_done = remote_dir_done.to_owned();
                            Box::pin(async move {
                                let Some(entry_done) = entry_done else {
                                    return;
                                };
                                commit_verified_entry(
                                    &shared,
                                    &entry_done,
                                    Some(snapshot_done),
                                    &remote_path_done,
                                    &remote_dir_done,
                                    &uploader_folder,
                                    &batch_remote_names,
                                    &commit_lock,
                                    &committed_vks,
                                    &released_stats,
                                    &timing_state,
                                    upload_started,
                                    true,
                                    single_in_batch,
                                )
                                .await;
                            })
                        },
                    )
                };

                let batch_opts = UploadBatchOptions {
                    expected_sizes: remaining_entries
                        .iter()
                        .map(|entry| (entry.viewkey.clone(), entry.file_size))
                        .collect(),
                    session_cache: Some(self.upload_session_cache.clone()),
                    on_progress: Some(on_progress),
                    on_file_verified: Some(on_file_verified),
                    remote_names_by_viewkey: if batch_remote_names.is_empty() {
                        None
                    } else {
                        Some(batch_remote_names.clone())
                    },
                    site: chunk_site.clone(),
                };

                let up_res = upload_file_batch(
                    &download_dir,
                    &uploader_folder,
                    &files_vec,
                    &effective_settings,
                    Some(self.cancel.clone()),
                    &batch_opts,
                )
                .await;

                if self.cancel.is_cancelled() {
                    let committed = committed_vks
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .clone();
                    remaining_entries.retain(|e| !committed.contains(&e.viewkey));
                    break;
                }

                for entry in &remaining_entries {
                    self.mgr.events().stop_item_upload_speed(entry.item_id);
                }

                let uploaded_set: HashSet<&str> = up_res
                    .uploaded_viewkeys
                    .iter()
                    .map(String::as_str)
                    .collect();
                let mut next_remaining: Vec<UploadQueuedItem> = Vec::new();
                for entry in &remaining_entries {
                    if committed_vks
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .contains(&entry.viewkey)
                    {
                        continue;
                    }
                    let snapshot = up_res.verified_sources.get(&entry.viewkey).copied();
                    let local_rel = entry
                        .local_path
                        .strip_prefix(&download_dir)
                        .map(|p| p.to_string_lossy().replace('\\', "/"))
                        .unwrap_or_else(|_| {
                            entry
                                .local_path
                                .file_name()
                                .map(|n| n.to_string_lossy().into_owned())
                                .unwrap_or_default()
                        });
                    let fallback_remote_rel =
                        if let Some(custom) = batch_remote_names.get(&entry.viewkey) {
                            let parent_rel = Path::new(&local_rel)
                                .parent()
                                .map(|p| p.to_string_lossy().replace('\\', "/"))
                                .unwrap_or_default();
                            if parent_rel.is_empty() || parent_rel == "." {
                                custom.clone()
                            } else {
                                format!("{parent_rel}/{custom}")
                            }
                        } else {
                            local_rel
                        };
                    let verified_remote_path = up_res
                        .remote_paths
                        .get(&entry.viewkey)
                        .cloned()
                        .unwrap_or_else(|| format!("{}/{fallback_remote_rel}", up_res.remote_dir));

                    if uploaded_set.contains(entry.viewkey.as_str())
                        && commit_verified_entry(
                            self,
                            entry,
                            snapshot,
                            &verified_remote_path,
                            &up_res.remote_dir,
                            &uploader_folder,
                            &batch_remote_names_arc,
                            &commit_lock,
                            &committed_vks,
                            &released_stats,
                            &timing_state,
                            upload_started,
                            false,
                            single_in_batch,
                        )
                        .await
                    {
                        continue;
                    }
                    next_remaining.push(entry.clone());
                }

                if next_remaining.is_empty() {
                    remaining_entries.clear();
                    break;
                }
                if self.cancel.is_cancelled() {
                    remaining_entries = next_remaining;
                    break;
                }

                let fatal_limit = up_res.fatal_limit_error.trim().to_owned();
                if !fatal_limit.is_empty() && !self.cancel.is_cancelled() {
                    let newly_exhausted =
                        self.mgr.mark_remote_exhausted(&active_remote, &fatal_limit);
                    let next_remote =
                        self.mgr
                            .pick_upload_remote(&self.settings, Some(&tried_remotes), false);
                    if let Some(next_remote) = next_remote {
                        if newly_exhausted {
                            self.mgr.events().emit_log(
                                "WARNING",
                                &format!(
                                    "[上传切换] 网盘 {active_remote} 触发限额（{fatal_limit}），已自动切换至备用网盘 {next_remote} 继续上传"
                                ),
                                Some(self.job_id),
                            );
                        } else {
                            let label = if next_remaining.len() == 1 {
                                next_remaining[0]
                                    .local_path
                                    .file_name()
                                    .map(|n| n.to_string_lossy().into_owned())
                                    .unwrap_or_default()
                            } else {
                                format!("{} 个视频", next_remaining.len())
                            };
                            self.mgr.events().emit_log(
                                "INFO",
                                &format!(
                                    "[上传切换] {label} 将改用备用网盘 {next_remote} 重试上传"
                                ),
                                Some(self.job_id),
                            );
                        }
                        for entry in &next_remaining {
                            self.mgr.events().emit_item_progress(
                                self.job_id,
                                entry.item_id,
                                0,
                                entry.file_size as i64,
                                0.0,
                                "uploading",
                            );
                        }
                        remaining_entries = next_remaining;
                        continue;
                    }
                }

                let err_txt = if up_res.error.is_empty() {
                    "未能确认上传结果".to_owned()
                } else {
                    up_res.error.clone()
                };
                remaining_entries.clear();
                for (idx, entry) in next_remaining.iter().enumerate() {
                    if self.cancel.is_cancelled() {
                        remaining_entries = next_remaining[idx..].to_vec();
                        break;
                    }
                    let mut fields = Map::new();
                    fields.insert("status".to_owned(), Value::String("failed".to_owned()));
                    fields.insert(
                        "error_message".to_owned(),
                        Value::String(format!("上传失败: {err_txt}")),
                    );
                    let it = self
                        .mgr
                        .repo()
                        .update_job_item(entry.item_id, &fields)
                        .await
                        .ok()
                        .flatten();
                    self.mgr.events().clear_item_progress(entry.item_id);
                    self.emit_item_updated(it);
                    self.record_failed_url(&uploader_folder, &entry.page_url);
                    let tag = if !fatal_limit.is_empty() {
                        "上传暂停"
                    } else {
                        "上传失败"
                    };
                    let fname = entry
                        .local_path
                        .file_name()
                        .map(|n| n.to_string_lossy().into_owned())
                        .unwrap_or_default();
                    self.mgr.events().emit_log(
                        "WARNING",
                        &format!("[{tag}] {fname}: {err_txt}"),
                        Some(self.job_id),
                    );
                }
                if !fatal_limit.is_empty() && !self.cancel.is_cancelled() {
                    self.halt_for_all_remotes_exhausted(&remote_chain, &fatal_limit);
                }
                break;
            }

            self.mark_entries_cancelled(&remaining_entries).await;
        }

        upload_active.store(false, std::sync::atomic::Ordering::SeqCst);
        for entry in &chunk {
            self.mgr.events().clear_item_progress(entry.item_id);
        }
        let (released_count, released_bytes) =
            *released_stats.lock().unwrap_or_else(|p| p.into_inner());
        self.scheduler
            .on_upload_finished(
                (chunk.len() as u32).saturating_sub(released_count),
                chunk_bytes.saturating_sub(released_bytes),
            )
            .await;
        self.refresh_job_progress(false).await;
    }

    async fn fail_local_item(&self, item_id: i64, message: &str) {
        self.mgr
            .events()
            .emit_log("ERROR", message, Some(self.job_id));
        let patch = Map::from_iter([
            ("status".to_owned(), json!("failed")),
            ("error_message".to_owned(), json!(message)),
        ]);
        match self.mgr.repo().update_job_item(item_id, &patch).await {
            Ok(Some(row)) => self.emit_item_updated(Some(row)),
            _ => {
                self.mgr.set_current_halt_reason(message.to_owned());
                self.cancel.cancel();
            }
        }
        self.refresh_job_progress(false).await;
    }

    async fn persist_download(
        &self,
        item_id: i64,
        spec: &VideoUpsert,
        patch: &Map<String, Value>,
        reused: bool,
    ) -> bool {
        match self
            .mgr
            .repo()
            .record_download(item_id, spec, patch, reused)
            .await
        {
            Ok(item) => {
                self.emit_item_updated(Some(item));
                self.mgr.events().broadcast("history_changed", json!({}));
                true
            }
            Err(err) => {
                self.fail_local_item(item_id, &format!("保存视频账本失败，已保留文件: {err}"))
                    .await;
                false
            }
        }
    }

    fn commit_remote_path(&self, viewkey: &str, remote_path: &str) {
        let key = normalize_remote_path_key(remote_path);
        if key.is_empty() {
            return;
        }
        let mut reg = self.remote_paths.lock().unwrap_or_else(|p| p.into_inner());
        if reg
            .reserved
            .get(&key)
            .is_some_and(|(owner, _)| owner == viewkey)
        {
            reg.reserved.remove(&key);
        }
        if let Some(committed) = reg.committed.as_mut() {
            let owners = committed.entry(key).or_default();
            if !owners
                .iter()
                .any(|(owner, existing)| owner == viewkey && existing == remote_path)
            {
                owners.push((viewkey.to_owned(), remote_path.to_owned()));
            }
        }
    }

    async fn ensure_remote_paths_loaded(&self) -> Result<(), anyhow::Error> {
        {
            let reg = self.remote_paths.lock().unwrap_or_else(|p| p.into_inner());
            if reg.committed.is_some() {
                return Ok(());
            }
        }
        let _init_guard = self.remote_paths_init.lock().await;
        {
            let reg = self.remote_paths.lock().unwrap_or_else(|p| p.into_inner());
            if reg.committed.is_some() {
                return Ok(());
            }
        }
        let existing = self.mgr.repo().list_video_remote_paths().await?;
        let mut existing_by_key: HashMap<String, Vec<(String, String)>> =
            HashMap::with_capacity(existing.len());
        for (viewkey, remote_path) in existing {
            existing_by_key
                .entry(normalize_remote_path_key(&remote_path))
                .or_default()
                .push((viewkey, remote_path));
        }
        let mut reg = self.remote_paths.lock().unwrap_or_else(|p| p.into_inner());
        reg.committed = Some(existing_by_key);
        Ok(())
    }

    /// Reject upload entries whose planned remote path would collide with
    /// another video in the same batch, with an in-flight concurrent upload
    /// worker, or with a different viewkey already recorded in the ledger.
    /// Non-conflicting entries atomically reserve their normalized remote path
    /// until committed (promoted into `committed`) or dropped on failure/cancel.
    async fn reserve_non_conflicting_uploads(
        self: &Arc<Self>,
        entries: &mut Vec<UploadQueuedItem>,
        remote_target: &str,
        download_dir: &Path,
        remote_names: &HashMap<String, String>,
    ) -> RemotePathReservationGuard {
        let mut guard = RemotePathReservationGuard {
            shared: self.clone(),
            entries: Vec::new(),
        };
        if entries.is_empty() {
            return guard;
        }
        let mut planned: Vec<(String, String, String)> = Vec::new();
        for entry in entries.iter() {
            let local_rel = entry
                .local_path
                .strip_prefix(download_dir)
                .map(|path| path.to_string_lossy().replace('\\', "/"))
                .unwrap_or_else(|_| {
                    entry
                        .local_path
                        .file_name()
                        .map(|name| name.to_string_lossy().into_owned())
                        .unwrap_or_default()
                });
            let custom = remote_names.get(&entry.viewkey).map(String::as_str);
            let remote_rel = resolve_upload_remote_rel(&local_rel, custom);
            let full_path = format!("{remote_target}/{remote_rel}");
            planned.push((
                entry.viewkey.clone(),
                full_path.clone(),
                normalize_remote_path_key(&full_path),
            ));
        }
        let mut conflicts: HashMap<String, String> = HashMap::new();
        let mut by_key: HashMap<String, Vec<String>> = HashMap::new();
        for (viewkey, _path, key) in &planned {
            by_key.entry(key.clone()).or_default().push(viewkey.clone());
        }
        for (key, viewkeys) in &by_key {
            let distinct: HashSet<&str> = viewkeys.iter().map(String::as_str).collect();
            if distinct.len() > 1 {
                let reason = format!(
                    "远端路径冲突: 同一批次的不同视频映射到同一路径（{key}），已拒绝覆盖并保留本地文件"
                );
                for viewkey in viewkeys {
                    conflicts
                        .entry(viewkey.clone())
                        .or_insert_with(|| reason.clone());
                }
            }
        }
        if let Err(error) = self.ensure_remote_paths_loaded().await {
            let reason = format!("无法读取已有远端路径记录，已拒绝上传以避免覆盖（{error}）");
            for (viewkey, _path, _key) in &planned {
                conflicts
                    .entry(viewkey.clone())
                    .or_insert_with(|| reason.clone());
            }
        } else {
            let mut reg = self.remote_paths.lock().unwrap_or_else(|p| p.into_inner());
            for (viewkey, full_path, key) in &planned {
                if conflicts.contains_key(viewkey) {
                    continue;
                }
                if let Some(committed) = reg.committed.as_ref()
                    && let Some(owners) = committed.get(key)
                    && let Some((owner, remote_path)) =
                        owners.iter().find(|(owner, _)| owner != viewkey).cloned()
                {
                    conflicts.entry(viewkey.clone()).or_insert_with(|| {
                        format!(
                            "远端路径冲突: 与已上传视频 {owner} 的远端文件 {remote_path} 冲突，已拒绝覆盖并保留本地文件"
                        )
                    });
                    continue;
                }
                if let Some((owner, reserved_path)) = reg.reserved.get(key)
                    && owner != viewkey
                {
                    let owner = owner.clone();
                    let reserved_path = reserved_path.clone();
                    conflicts.entry(viewkey.clone()).or_insert_with(|| {
                        format!(
                            "远端路径冲突: 与并发上传中的视频 {owner} 的远端路径 {reserved_path} 冲突，已拒绝覆盖并保留本地文件"
                        )
                    });
                    continue;
                }
                reg.reserved
                    .insert(key.clone(), (viewkey.clone(), full_path.clone()));
                guard.entries.push((key.clone(), viewkey.clone()));
            }
        }
        if conflicts.is_empty() {
            return guard;
        }
        for entry in entries.iter() {
            let Some(reason) = conflicts.get(&entry.viewkey) else {
                continue;
            };
            let mut fields = Map::new();
            fields.insert("status".to_owned(), Value::String("failed".to_owned()));
            fields.insert(
                "error_message".to_owned(),
                Value::String(format!("上传失败: {reason}")),
            );
            let it = self
                .mgr
                .repo()
                .update_job_item(entry.item_id, &fields)
                .await
                .ok()
                .flatten();
            self.mgr.events().clear_item_progress(entry.item_id);
            self.emit_item_updated(it);
            self.record_failed_url(&entry.uploader_folder, &entry.page_url);
            let fname = entry
                .local_path
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_default();
            self.mgr.events().emit_log(
                "WARNING",
                &format!("[上传冲突] {fname}: {reason}"),
                Some(self.job_id),
            );
        }
        entries.retain(|entry| !conflicts.contains_key(&entry.viewkey));
        self.refresh_job_progress(false).await;
        guard
    }

    async fn download_one(
        self: &Arc<Self>,
        item_id: i64,
        pass_num: i64,
        pass_failed: &Arc<Mutex<Vec<i64>>>,
    ) {
        if self.cancel.is_cancelled() {
            return;
        }
        let Ok(Some(mut item)) = self.mgr.repo().get_job_item(item_id).await else {
            return;
        };
        if self.cancel.is_cancelled() {
            return;
        }

        let vkey = json_str(&item, "viewkey").to_owned();
        let site = item_site(&item);
        let site_ctx = self.ctx_for_site(&site);
        let site_cookie = if site == "xhamster" {
            self.settings.xh_cookie.clone()
        } else {
            self.settings.ph_cookie.clone()
        };
        let uploader = json_str(&item, "uploader").to_owned();
        let target_type = json_str(&item, "target_type").to_owned();
        let page_url = json_str(&item, "page_url").to_owned();
        let uploader_folder =
            target_folder_name(Some(&uploader), &target_type, &site, Some(&page_url));
        let (dl_dir, mut tmp_dir) = resolve_download_and_temp_dirs(
            &self.mgr.env().downloads_dir(),
            &self.mgr.env().temp_dir(),
            &uploader_folder,
            &site,
        );
        let _ = std::fs::create_dir_all(&dl_dir);
        let _ = std::fs::create_dir_all(&tmp_dir);

        let raw_temp_path = json_str(&item, "temp_path").trim().to_owned();
        let mut partial_path = if raw_temp_path.is_empty() {
            None
        } else {
            Some(PathBuf::from(&raw_temp_path))
        };
        let video_format = json_str(&item, "video_format").to_owned();
        if let Some(ref pp) = partial_path
            && !video_format.is_empty()
            && pp
                .file_name()
                .map(|n| n.to_string_lossy().ends_with(".hls"))
                .unwrap_or(false)
                != (video_format == "hls")
        {
            partial_path = None;
            let mut patch = Map::new();
            patch.insert("temp_path".to_owned(), Value::String(String::new()));
            patch.insert("bytes_downloaded".to_owned(), Value::from(0));
            patch.insert("bytes_total".to_owned(), Value::from(0));
            let _ = self.mgr.repo().update_job_item(item_id, &patch).await;
        }
        if let Some(ref pp) = partial_path {
            let is_sym = std::fs::symlink_metadata(pp)
                .map(|m| m.file_type().is_symlink())
                .unwrap_or(false);
            if !is_sym && is_within_directory(pp, self.mgr.env().temp_dir()) {
                if let Some(parent) = pp.parent() {
                    tmp_dir = parent.to_path_buf();
                }
            } else {
                partial_path = None;
            }
        }
        if !is_within_directory(&dl_dir, self.mgr.env().downloads_dir())
            || !is_within_directory(&tmp_dir, self.mgr.env().temp_dir())
        {
            let mut patch = Map::new();
            patch.insert("status".to_owned(), Value::String("failed".to_owned()));
            patch.insert(
                "error_message".to_owned(),
                Value::String("文件目录超出允许范围".to_owned()),
            );
            let it = self
                .mgr
                .repo()
                .update_job_item(item_id, &patch)
                .await
                .ok()
                .flatten();
            self.emit_item_updated(it);
            self.refresh_job_progress(false).await;
            return;
        }

        let upload_req_raw = item.get("upload_requested").and_then(Value::as_i64);
        let will_upload = self.options.auto_upload && upload_req_raw != Some(0);
        let requested = self.resolve_item_qualities(item_id);
        let mut ledger = if !vkey.is_empty() {
            match self.mgr.repo().get_video(&vkey).await {
                Ok(ledger) => ledger,
                Err(err) => {
                    self.fail_local_item(item_id, &format!("读取视频账本失败: {err}"))
                        .await;
                    return;
                }
            }
        } else {
            None
        };
        if let Some(ref row) = ledger
            && normalize_site(json_str(row, "site")) != site
        {
            let reason = "视频标识与另一站点的记录冲突，已保留原记录";
            self.mgr
                .events()
                .emit_log("WARNING", &format!("{vkey}: {reason}"), Some(self.job_id));
            let mut patch = Map::new();
            patch.insert("status".to_owned(), Value::String("failed".to_owned()));
            patch.insert("error_message".to_owned(), Value::String(reason.to_owned()));
            let it = self
                .mgr
                .repo()
                .update_job_item(item_id, &patch)
                .await
                .ok()
                .flatten();
            self.emit_item_updated(it);
            return;
        }
        // #06: keyword filtering must happen before any local reuse, upload or
        // cleanup. Keep the pre-redownload ledger title as a fallback source so
        // a redownload run still sees the last known reliable title.
        let keyword_active = self.keywords_active();
        let reliable_for_keywords = if keyword_active {
            reliable_item_title(&item, ledger.as_ref(), &vkey, &page_url)
        } else {
            None
        };
        if self.options.redownload {
            ledger = None;
        }
        if self.cancel.is_cancelled() {
            return;
        }

        let item_quality_str = json_str(&item, "quality").to_owned();
        let quality = normalized_quality(&item_quality_str);
        let saved_quality = ledger
            .as_ref()
            .map(|r| normalized_quality(json_str(r, "quality")))
            .unwrap_or_default();
        let quality_matches = if !quality.is_empty() {
            saved_quality == quality
        } else {
            requested
                .as_ref()
                .is_none_or(|req| req.is_empty() || req.contains(&saved_quality))
        };

        if let Some(ref row) = ledger
            && json_str(row, "status") == "uploaded"
            && (requested.is_none() || quality_matches)
        {
            let cleaned_stale = if let Some(ref pp) = partial_path {
                let p = pp.clone();
                tokio::task::spawn_blocking(move || cleanup_stale_temp_path(&p))
                    .await
                    .unwrap_or(false)
            } else {
                false
            };
            let mut patch = Map::new();
            patch.insert("status".to_owned(), Value::String("skipped".to_owned()));
            patch.insert(
                "temp_path".to_owned(),
                Value::String(if cleaned_stale {
                    String::new()
                } else {
                    raw_temp_path.clone()
                }),
            );
            patch.insert(
                "error_message".to_owned(),
                Value::String(
                    if cleaned_stale {
                        "已在云端上传记录中，跳过（已清理残留临时文件）"
                    } else {
                        "已在云端上传记录中，跳过"
                    }
                    .to_owned(),
                ),
            );
            let it = self
                .mgr
                .repo()
                .update_job_item(item_id, &patch)
                .await
                .ok()
                .flatten();
            self.emit_item_updated(it);
            if cleaned_stale
                && let Some(ref pp) = partial_path
                && let Some(name) = pp.file_name()
            {
                self.mgr.events().emit_log(
                    "INFO",
                    &format!(
                        "已在云端上传记录中，已自动清理残留临时文件: {}",
                        name.to_string_lossy()
                    ),
                    Some(self.job_id),
                );
                self.mgr.events().broadcast("overview_changed", json!({}));
            }
            self.refresh_job_progress(false).await;
            return;
        }

        if keyword_active
            && let Some(title) = reliable_for_keywords.as_deref()
            && let Some(reason) = self.keyword_filter_reason(title)
        {
            self.skip_item_for_keyword_filter(item_id, title, &reason)
                .await;
            return;
        }

        // Check existing valid local file on disk
        let downloads_root = self.mgr.env().downloads_dir();
        let min_size = self.settings.min_file_size_bytes.max(0) as u64;
        let item_local_path = json_str(&item, "local_path").to_owned();
        let mut local_file = None;
        let mut own_local_file = false;
        let mut local_quality = item_quality_str.clone();
        let expected = expected_file_size(Some(&item), ledger.as_ref());
        let ledger_path = ledger
            .as_ref()
            .filter(|row| json_str(row, "status") == "downloaded" && quality_matches)
            .map(|row| json_str(row, "local_path"))
            .unwrap_or_default();
        if !vkey.is_empty() && !self.options.redownload {
            for (path, own) in [(item_local_path.as_str(), true), (ledger_path, false)] {
                if path.is_empty() || (!own && path == item_local_path) {
                    continue;
                }
                let path = path.to_owned();
                let root = downloads_root.clone();
                let result = tokio::task::spawn_blocking(move || {
                    existing_local_file(&path, &root, min_size, expected)
                })
                .await;
                match result {
                    Ok(Ok(file)) => {
                        local_file = Some(file);
                        own_local_file = own;
                        if !own && let Some(row) = ledger.as_ref() {
                            local_quality = json_str(row, "quality").to_owned();
                        }
                        break;
                    }
                    Ok(Err(LocalFileError::Missing)) => continue,
                    _ => {
                        self.fail_local_item(item_id, "本地文件校验失败，已保留原文件和账本")
                            .await;
                        return;
                    }
                }
            }
        }
        if keyword_active && reliable_for_keywords.is_none() {
            // No reliable title to verify the include/exclude rules. The fast
            // reuse path is only allowed when this run already parsed the
            // detail page (which applied the very same keyword filter) and the
            // parser still ended up with a placeholder title.
            let detail_parsed_this_run = self
                .detail_parsed_items
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains(&item_id);
            if !detail_parsed_this_run {
                local_file = None;
            }
        }
        if self.cancel.is_cancelled() {
            return;
        }

        if let Some((existing_local, existing_size)) = local_file {
            let completed_here = will_upload || own_local_file;
            let pub_date = {
                let p = json_str(&item, "published_at").trim();
                if !p.is_empty() {
                    p.to_owned()
                } else {
                    ledger
                        .as_ref()
                        .map(|r| json_str(r, "published_at").trim().to_owned())
                        .unwrap_or_default()
                }
            };
            let dur_sec = {
                let d = json_i64(&item, "duration_seconds");
                if d > 0 {
                    d
                } else {
                    ledger
                        .as_ref()
                        .map(|r| json_i64(r, "duration_seconds"))
                        .unwrap_or(0)
                }
            };
            let mut spec = VideoUpsert {
                viewkey: vkey.clone(),
                site: site.clone(),
                status: "downloaded".to_owned(),
                local_path: existing_local.to_string_lossy().into_owned(),
                file_size: existing_size as i64,
                force_status: own_local_file,
                upload_requested: if completed_here {
                    Some(will_upload)
                } else {
                    None
                },
                published_at: pub_date.clone(),
                duration_seconds: dur_sec,
                ..VideoUpsert::default()
            };
            if own_local_file {
                spec.title = json_str(&item, "title").to_owned();
                spec.uploader = uploader.clone();
                spec.uploader_display_name = self.resolve_item_display_name(item_id, &uploader);
                spec.target_type = target_type.clone();
                spec.quality = local_quality.clone();
                spec.video_page_url = page_url.clone();
            }
            let mut patch = Map::new();
            patch.insert(
                "status".to_owned(),
                Value::String(
                    if completed_here {
                        "downloaded"
                    } else {
                        "skipped"
                    }
                    .to_owned(),
                ),
            );
            patch.insert(
                "local_path".to_owned(),
                Value::String(existing_local.to_string_lossy().into_owned()),
            );
            patch.insert("quality".to_owned(), Value::String(local_quality));
            patch.insert("bytes_downloaded".to_owned(), Value::from(existing_size));
            patch.insert("bytes_total".to_owned(), Value::from(existing_size));
            patch.insert(
                "upload_requested".to_owned(),
                Value::from(i64::from(will_upload)),
            );
            patch.insert(
                "error_message".to_owned(),
                Value::String(if completed_here {
                    String::new()
                } else {
                    "本地已有符合画质的完整文件，跳过".to_owned()
                }),
            );
            if !self.persist_download(item_id, &spec, &patch, true).await {
                return;
            }
            if will_upload {
                let dl_parent = existing_local
                    .parent()
                    .map(Path::to_path_buf)
                    .unwrap_or_else(|| dl_dir.clone());
                self.enqueue_for_upload(
                    item_id,
                    &vkey,
                    &uploader_folder,
                    dl_parent,
                    existing_local,
                    &page_url,
                    existing_size,
                    &pub_date,
                    &site,
                )
                .await;
            }
            self.refresh_job_progress(false).await;
            return;
        }

        let mut required_bytes: u64 = 0;
        let mut disk_wait_rounds = 0usize;
        let max_disk_wait_rounds = 60usize;
        let mut handoff_slot_to_upload = false;

        let outcome = loop {
            let dl_url = json_str(&item, "download_url").to_owned();
            let use_hls = if !video_format.is_empty() {
                video_format == "hls"
            } else {
                is_hls_url(&dl_url)
                    || partial_path
                        .as_ref()
                        .and_then(|p| p.file_name())
                        .is_some_and(|n| n.to_string_lossy().ends_with(".hls"))
            };
            let events_wait = self.mgr.events().clone();
            let job_id_wait = self.job_id;
            let on_wait = Arc::new(move |msg: &str| {
                events_wait.emit_log("INFO", msg, Some(job_id_wait));
            });
            let flush_cb = if self.options.auto_upload {
                let pool = self.upload_pool.clone();
                Some(Arc::new(move || pool.request_flush_nowait())
                    as crate::engine::disk_scheduler::SchedulerFlushCallback)
            } else {
                None
            };
            let (ok_slot, slot_err) = self
                .scheduler
                .acquire_download_slot(
                    will_upload,
                    required_bytes,
                    use_hls,
                    &self.cancel,
                    Some(on_wait),
                    flush_cb,
                )
                .await;
            if !ok_slot {
                if self.cancel.is_cancelled() {
                    return;
                }
                let mut patch = Map::new();
                patch.insert("status".to_owned(), Value::String("failed".to_owned()));
                patch.insert(
                    "error_message".to_owned(),
                    Value::String(if slot_err.is_empty() {
                        "磁盘空间不足".to_owned()
                    } else {
                        slot_err.clone()
                    }),
                );
                let it = self
                    .mgr
                    .repo()
                    .update_job_item(item_id, &patch)
                    .await
                    .ok()
                    .flatten();
                self.emit_item_updated(it);
                if !slot_err.is_empty() {
                    self.mgr
                        .events()
                        .emit_log("ERROR", &slot_err, Some(self.job_id));
                }
                self.record_failed_url(&uploader_folder, &page_url);
                self.refresh_job_progress(false).await;
                return;
            }

            if self.cancel.is_cancelled() {
                self.scheduler.release_download_slot().await;
                return;
            }
            let mut start_patch = Map::new();
            start_patch.insert("status".to_owned(), Value::String("downloading".to_owned()));
            start_patch.insert("retry_count".to_owned(), Value::from(pass_num - 1));
            start_patch.insert(
                "upload_requested".to_owned(),
                Value::from(i64::from(will_upload)),
            );
            start_patch.insert("error_message".to_owned(), Value::String(String::new()));
            let it = self
                .mgr
                .repo()
                .update_job_item(item_id, &start_patch)
                .await
                .ok()
                .flatten();
            if self.cancel.is_cancelled() {
                self.scheduler.release_download_slot().await;
                return;
            }
            self.emit_item_updated(it);

            let download_active = Arc::new(std::sync::atomic::AtomicBool::new(true));
            let title = json_str(&item, "title").to_owned();
            let referer_url = json_str(&item, "referer_url").to_owned();
            let cur_quality = json_str(&item, "quality").to_owned();

            let events_log = self.mgr.events().clone();
            let jid_log = self.job_id;
            let on_log = Arc::new(move |lvl: &str, msg: &str| {
                events_log.emit_log(lvl, msg, Some(jid_log));
            });

            let outcome = if use_hls {
                let active_flag = download_active.clone();
                let shared_p = self.clone();
                let last_status = Arc::new(Mutex::new("downloading".to_owned()));
                let on_progress = Arc::new(
                    move |dl_bytes: u64, tot_bytes: u64, speed_bps: f64, phase: &str| {
                        if !active_flag.load(std::sync::atomic::Ordering::SeqCst)
                            || shared_p.cancel.is_cancelled()
                        {
                            return;
                        }
                        let norm_phase = if phase.trim().is_empty() {
                            "downloading".to_owned()
                        } else {
                            phase.trim().to_lowercase()
                        };
                        shared_p.mgr.events().emit_item_progress_with_estimated(
                            shared_p.job_id,
                            item_id,
                            dl_bytes as i64,
                            tot_bytes as i64,
                            speed_bps,
                            &norm_phase,
                            norm_phase == "downloading",
                        );
                        let target_status = if norm_phase == "remuxing" {
                            "remuxing"
                        } else {
                            "downloading"
                        };
                        let changed = {
                            let mut st = last_status.lock().unwrap_or_else(|p| p.into_inner());
                            if *st != target_status {
                                *st = target_status.to_owned();
                                true
                            } else {
                                false
                            }
                        };
                        if changed && let Ok(handle) = tokio::runtime::Handle::try_current() {
                            let sp = shared_p.clone();
                            let af = active_flag.clone();
                            let st_str = target_status.to_owned();
                            handle.spawn(async move {
                                if !af.load(std::sync::atomic::Ordering::SeqCst)
                                    || sp.cancel.is_cancelled()
                                {
                                    return;
                                }
                                let mut f = Map::new();
                                f.insert("status".to_owned(), Value::String(st_str));
                                if dl_bytes > 0 {
                                    f.insert("bytes_downloaded".to_owned(), Value::from(dl_bytes));
                                }
                                if tot_bytes > 0 {
                                    f.insert("bytes_total".to_owned(), Value::from(tot_bytes));
                                }
                                let upd = sp
                                    .mgr
                                    .repo()
                                    .update_job_item(item_id, &f)
                                    .await
                                    .ok()
                                    .flatten();
                                if af.load(std::sync::atomic::Ordering::SeqCst)
                                    && !sp.cancel.is_cancelled()
                                {
                                    sp.emit_item_updated(upd);
                                }
                            });
                        }
                        shared_p.scheduler.emit_status(false);
                    },
                );
                let hls_opts = HlsDownloadOptions {
                    parse_ctx: Some(site_ctx.clone()),
                    selectors: self.settings.selectors.clone(),
                    viewkey: vkey.clone(),
                    title: title.clone(),
                    playlist_url: dl_url.clone(),
                    page_url: page_url.clone(),
                    referer_url: referer_url.clone(),
                    quality: cur_quality.clone(),
                    download_dir: dl_dir.clone(),
                    temp_dir: tmp_dir.clone(),
                    partial_path: partial_path.clone(),
                    replace_existing: self.options.redownload,
                    disk_budget: Some(self.disk_budget.clone()),
                    cookie_str: site_cookie.clone(),
                    proxy_url: self.settings.normalized_proxy(),
                    preferred_qualities: requested.clone(),
                    xh_preferred_codec: self.settings.xh_preferred_codec.clone(),
                    max_attempts: self.settings.download_attempts,
                    segment_concurrency: self.per_video_hls_workers,
                    max_buffer_bytes: HLS_JOB_BUFFER_BYTES as u64,
                    segment_semaphore: Some(self.hls_segment_sem.clone()),
                    remux_semaphore: Some(self.hls_remux_sem.clone()),
                    memory_budget: Some(self.hls_memory_budget.clone()),
                    spill_to_disk: true,
                    retry_delay_base: self.settings.retry_delay_base,
                    retry_delay_max: self.settings.retry_delay_max,
                    request_timeout: Some(self.settings.request_timeout),
                    min_file_size_bytes: min_size,
                    cancel_event: Some(self.cancel.clone()),
                    on_progress: Some(on_progress),
                    on_log: Some(on_log),
                    ffmpeg_bin: self.mgr.deps_snapshot().ffmpeg_bin,
                };
                download_hls_to_mp4(hls_opts).await
            } else {
                let active_flag = download_active.clone();
                let shared_p = self.clone();
                let on_progress = Arc::new(move |dl_bytes: u64, tot_bytes: u64, speed_bps: f64| {
                    if !active_flag.load(std::sync::atomic::Ordering::SeqCst)
                        || shared_p.cancel.is_cancelled()
                    {
                        return;
                    }
                    shared_p.mgr.events().emit_item_progress(
                        shared_p.job_id,
                        item_id,
                        dl_bytes as i64,
                        tot_bytes as i64,
                        speed_bps,
                        "downloading",
                    );
                    shared_p.scheduler.emit_status(false);
                });
                let mp4_opts = Mp4DownloadOptions {
                    parse_ctx: Some(site_ctx.clone()),
                    selectors: self.settings.selectors.clone(),
                    viewkey: vkey.clone(),
                    title: title.clone(),
                    download_url: dl_url.clone(),
                    page_url: page_url.clone(),
                    referer_url: referer_url.clone(),
                    quality: cur_quality.clone(),
                    download_dir: dl_dir.clone(),
                    temp_dir: tmp_dir.clone(),
                    partial_path: partial_path.clone(),
                    replace_existing: self.options.redownload,
                    disk_budget: Some(self.disk_budget.clone()),
                    cookie_str: site_cookie.clone(),
                    proxy_url: self.settings.normalized_proxy(),
                    preferred_qualities: requested.clone(),
                    xh_preferred_codec: self.settings.xh_preferred_codec.clone(),
                    max_attempts: self.settings.download_attempts,
                    range_connections: 4,
                    range_semaphore: Some(self.mp4_range_sem.clone()),
                    retry_delay_base: self.settings.retry_delay_base,
                    retry_delay_max: self.settings.retry_delay_max,
                    request_timeout: Some(self.settings.request_timeout),
                    min_file_size_bytes: min_size,
                    cancel_event: Some(self.cancel.clone()),
                    on_progress: Some(on_progress),
                    on_log: Some(on_log),
                    ..Mp4DownloadOptions::default()
                };
                if let Some(override_fn) = self.mgr.deps_snapshot().download_override {
                    override_fn(mp4_opts).await
                } else {
                    download_mp4_with_resume(mp4_opts).await
                }
            };

            download_active.store(false, std::sync::atomic::Ordering::SeqCst);
            self.mgr.events().clear_item_progress(item_id);
            if outcome.success && outcome.local_path.is_some() && will_upload {
                handoff_slot_to_upload = true;
            } else {
                self.scheduler.release_download_slot().await;
            }

            if !outcome.success
                && !outcome.cancelled
                && (outcome.disk_wait || outcome.disk_wait_bytes > 0)
                && will_upload
                && !self.cancel.is_cancelled()
                && disk_wait_rounds < max_disk_wait_rounds
            {
                disk_wait_rounds += 1;
                required_bytes = outcome.disk_wait_bytes;
                self.scheduler.record_video_size(required_bytes);
                let mut wait_patch = Map::new();
                wait_patch.insert("status".to_owned(), Value::String("pending".to_owned()));
                wait_patch.insert(
                    "temp_path".to_owned(),
                    Value::String(
                        outcome
                            .temp_path
                            .as_ref()
                            .map(|p| p.to_string_lossy().into_owned())
                            .unwrap_or_default(),
                    ),
                );
                wait_patch.insert(
                    "bytes_downloaded".to_owned(),
                    Value::from(outcome.file_size),
                );
                wait_patch.insert(
                    "quality".to_owned(),
                    Value::String(if outcome.quality.is_empty() {
                        cur_quality.clone()
                    } else {
                        outcome.quality.clone()
                    }),
                );
                wait_patch.insert(
                    "download_url".to_owned(),
                    Value::String(if outcome.download_url.is_empty() {
                        dl_url.clone()
                    } else {
                        outcome.download_url.clone()
                    }),
                );
                wait_patch.insert("error_message".to_owned(), Value::String(String::new()));
                let it = self
                    .mgr
                    .repo()
                    .update_job_item(item_id, &wait_patch)
                    .await
                    .ok()
                    .flatten();
                self.emit_item_updated(it);
                if self.options.auto_upload {
                    self.upload_pool.request_flush().await;
                }
                if let Ok(Some(refreshed)) = self.mgr.repo().get_job_item(item_id).await {
                    item = refreshed;
                    let tp = json_str(&item, "temp_path").trim();
                    partial_path = if tp.is_empty() {
                        None
                    } else {
                        Some(PathBuf::from(tp))
                    };
                }
                continue;
            }
            break outcome;
        };

        let cur_quality = json_str(&item, "quality").to_owned();
        let cur_dl_url = json_str(&item, "download_url").to_owned();
        let cur_title = json_str(&item, "title").to_owned();

        if outcome.cancelled || (self.cancel.is_cancelled() && !outcome.success) {
            let mut reason = if !self.mgr.current_halt_reason().is_empty() {
                "因触发网盘限额已暂停".to_owned()
            } else {
                "已取消".to_owned()
            };
            if outcome.temp_path.is_some() {
                reason.push_str("（断点已保留）");
            }
            let mut patch = Map::new();
            patch.insert("status".to_owned(), Value::String("cancelled".to_owned()));
            patch.insert(
                "temp_path".to_owned(),
                Value::String(
                    outcome
                        .temp_path
                        .as_ref()
                        .map(|p| p.to_string_lossy().into_owned())
                        .unwrap_or_default(),
                ),
            );
            patch.insert(
                "bytes_downloaded".to_owned(),
                Value::from(outcome.file_size),
            );
            patch.insert(
                "quality".to_owned(),
                Value::String(if outcome.quality.is_empty() {
                    cur_quality
                } else {
                    outcome.quality
                }),
            );
            patch.insert(
                "download_url".to_owned(),
                Value::String(if outcome.download_url.is_empty() {
                    cur_dl_url
                } else {
                    outcome.download_url
                }),
            );
            patch.insert("error_message".to_owned(), Value::String(reason));
            let it = self
                .mgr
                .repo()
                .update_job_item(item_id, &patch)
                .await
                .ok()
                .flatten();
            self.emit_item_updated(it);
            return;
        }

        let Some(local_path) = outcome.local_path.clone().filter(|_| outcome.success) else {
            let err_msg = if outcome.error.is_empty() {
                "下载失败".to_owned()
            } else {
                outcome.error.clone()
            };
            let mut patch = Map::new();
            patch.insert("status".to_owned(), Value::String("failed".to_owned()));
            patch.insert(
                "temp_path".to_owned(),
                Value::String(
                    outcome
                        .temp_path
                        .as_ref()
                        .map(|p| p.to_string_lossy().into_owned())
                        .unwrap_or_default(),
                ),
            );
            patch.insert(
                "bytes_downloaded".to_owned(),
                Value::from(outcome.file_size),
            );
            patch.insert(
                "quality".to_owned(),
                Value::String(if outcome.quality.is_empty() {
                    cur_quality
                } else {
                    outcome.quality
                }),
            );
            patch.insert(
                "download_url".to_owned(),
                Value::String(if outcome.download_url.is_empty() {
                    cur_dl_url
                } else {
                    outcome.download_url
                }),
            );
            patch.insert("error_message".to_owned(), Value::String(err_msg.clone()));
            let it = self
                .mgr
                .repo()
                .update_job_item(item_id, &patch)
                .await
                .ok()
                .flatten();
            self.emit_item_updated(it);
            let is_disk_err = err_msg.starts_with("磁盘")
                || err_msg.starts_with("写入")
                || err_msg.starts_with("单文件");
            if pass_num == 1
                && self.options.allow_reparse_retry
                && !page_url.is_empty()
                && outcome.retryable
                && !is_disk_err
            {
                pass_failed
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .push(item_id);
            } else {
                self.record_failed_url(&uploader_folder, &page_url);
            }
            self.mgr.events().emit_log(
                "WARNING",
                &format!("下载失败: {cur_title} ({err_msg})"),
                Some(self.job_id),
            );
            self.refresh_job_progress(false).await;
            return;
        };

        self.scheduler.record_video_size(outcome.file_size);
        let mut pub_date = json_str(&item, "published_at").trim().to_owned();
        let mut dur_sec = json_i64(&item, "duration_seconds");
        if pub_date.is_empty() || dur_sec <= 0 {
            let existing_video = match ledger {
                Some(row) => Some(row),
                None if !vkey.is_empty() => self.mgr.repo().get_video(&vkey).await.ok().flatten(),
                None => None,
            };
            if let Some(ev) = existing_video {
                if pub_date.is_empty() {
                    pub_date = json_str(&ev, "published_at").trim().to_owned();
                }
                if dur_sec <= 0 {
                    dur_sec = json_i64(&ev, "duration_seconds");
                }
            }
        }
        let final_quality = if outcome.quality.is_empty() {
            cur_quality.clone()
        } else {
            outcome.quality.clone()
        };
        let final_dl_url = if outcome.download_url.is_empty() {
            cur_dl_url.clone()
        } else {
            outcome.download_url.clone()
        };
        let spec = VideoUpsert {
            viewkey: vkey.clone(),
            site: site.clone(),
            title: cur_title.clone(),
            uploader: uploader.clone(),
            uploader_display_name: self.resolve_item_display_name(item_id, &uploader),
            target_type: target_type.clone(),
            quality: final_quality.clone(),
            video_page_url: page_url.clone(),
            status: "downloaded".to_owned(),
            local_path: local_path.to_string_lossy().into_owned(),
            file_size: outcome.file_size as i64,
            downloaded_at: Some(utc_now_iso()),
            force_status: true,
            upload_requested: Some(will_upload),
            published_at: pub_date.clone(),
            duration_seconds: dur_sec,
            ..VideoUpsert::default()
        };
        let mut done_patch = Map::new();
        done_patch.insert("status".to_owned(), Value::String("downloaded".to_owned()));
        done_patch.insert("quality".to_owned(), Value::String(final_quality.clone()));
        done_patch.insert("download_url".to_owned(), Value::String(final_dl_url));
        done_patch.insert(
            "local_path".to_owned(),
            Value::String(local_path.to_string_lossy().into_owned()),
        );
        done_patch.insert("temp_path".to_owned(), Value::String(String::new()));
        done_patch.insert(
            "bytes_downloaded".to_owned(),
            Value::from(outcome.file_size),
        );
        done_patch.insert("bytes_total".to_owned(), Value::from(outcome.file_size));
        done_patch.insert("error_message".to_owned(), Value::String(String::new()));
        if !self
            .persist_download(item_id, &spec, &done_patch, false)
            .await
        {
            if handoff_slot_to_upload {
                self.scheduler.release_download_slot().await;
            }
            return;
        }

        self.mgr.events().emit_log(
            "INFO",
            &format!(
                "下载成功: {cur_title} ({final_quality}, {:.1} MB)",
                outcome.file_size as f64 / (1024.0 * 1024.0)
            ),
            Some(self.job_id),
        );

        if will_upload {
            self.enqueue_for_upload(
                item_id,
                &vkey,
                &uploader_folder,
                dl_dir,
                local_path,
                &page_url,
                outcome.file_size,
                &pub_date,
                &site,
            )
            .await;
        }
        if handoff_slot_to_upload {
            self.scheduler.release_download_slot().await;
        }
        self.refresh_job_progress(false).await;
    }

    async fn run_pass(
        self: &Arc<Self>,
        target_ids: Vec<i64>,
        pass_num: i64,
        pass_parse_specs: Option<HashMap<i64, PendingParseSpec>>,
    ) -> Vec<i64> {
        let pass_failed = Arc::new(Mutex::new(Vec::new()));
        if self.cancel.is_cancelled() || target_ids.is_empty() {
            return Vec::new();
        }
        let mut active_parse_specs = pass_parse_specs.unwrap_or_default();
        let active_target_ids =
            if !self.options.redownload && !self.options.require_detail_for_skipped {
                self.filter_already_uploaded_items(&target_ids, &mut active_parse_specs)
                    .await
            } else {
                target_ids
            };
        if active_target_ids.is_empty() || self.cancel.is_cancelled() {
            self.refresh_job_progress(true).await;
            return Vec::new();
        }

        let worker_count = active_target_ids
            .len()
            .min(self.settings.max_concurrent_downloads.max(1) as usize);
        let prefetch_window = (worker_count * 3).clamp(4, 24);
        let (tx, rx) = mpsc::channel::<i64>(prefetch_window);
        let rx = Arc::new(tokio::sync::Mutex::new(rx));

        let mut dl_handles = Vec::with_capacity(worker_count);
        for _ in 0..worker_count {
            let shared = self.clone();
            let rx = rx.clone();
            let pf = pass_failed.clone();
            dl_handles.push(tokio::spawn(async move {
                loop {
                    let next_id = {
                        let mut guard = rx.lock().await;
                        tokio::select! {
                            biased;
                            _ = shared.cancel.cancelled() => {
                                guard.close();
                                None
                            }
                            id = guard.recv() => id,
                        }
                    };
                    let Some(iid) = next_id else {
                        break;
                    };
                    if shared.cancel.is_cancelled() {
                        break;
                    }
                    shared.download_one(iid, pass_num, &pf).await;
                }
            }));
        }

        // Only workers own the receiver. The last exit wakes every blocked producer.
        drop(rx);

        // Streaming producer: pre-parse items that need detail lookup with bounded concurrency,
        // forwarding ready item IDs straight into the download channel.
        let parse_concurrency = self.settings.max_concurrent_video_details.max(1) as usize;
        let parse_sem = Arc::new(Semaphore::new(parse_concurrency));
        let mut parse_handles = Vec::new();

        for iid in active_target_ids {
            if self.cancel.is_cancelled() {
                break;
            }
            if let Some(spec) = active_parse_specs.remove(&iid) {
                let permit = tokio::select! {
                    biased;
                    _ = self.cancel.cancelled() => break,
                    result = parse_sem.clone().acquire_owned() => result,
                };
                let Ok(permit) = permit else {
                    break;
                };
                if self.cancel.is_cancelled() {
                    drop(permit);
                    break;
                }
                let shared = self.clone();
                let tx_clone = tx.clone();
                parse_handles.push(tokio::spawn(async move {
                    let _permit = permit;
                    if shared.cancel.is_cancelled() {
                        return;
                    }
                    if shared.parse_and_prepare_item(&spec).await && !shared.cancel.is_cancelled() {
                        tokio::select! {
                            _ = shared.cancel.cancelled() => {}
                            _ = tx_clone.send(spec.item_id) => {}
                        }
                    }
                }));
            } else {
                tokio::select! {
                    _ = self.cancel.cancelled() => break,
                    sent = tx.send(iid) => if sent.is_err() { break; },
                }
            }
        }

        for h in parse_handles {
            let _ = h.await;
        }
        drop(tx);
        for h in dl_handles {
            let _ = h.await;
        }

        pass_failed
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    async fn filter_already_uploaded_items(
        &self,
        ids: &[i64],
        active_parse_specs: &mut HashMap<i64, PendingParseSpec>,
    ) -> Vec<i64> {
        let Ok(items_by_id) = self.mgr.repo().get_job_items_by_ids(ids).await else {
            return ids.to_vec();
        };
        let mut candidate_vkeys = Vec::new();
        let mut item_vkey_map = HashMap::new();
        for &iid in ids {
            let Some(row) = items_by_id.get(&iid) else {
                continue;
            };
            let mut vk = json_str(row, "viewkey").trim().to_owned();
            if vk.is_empty() {
                let url = active_parse_specs
                    .get(&iid)
                    .map(|s| s.page_url.as_str())
                    .unwrap_or_else(|| json_str(row, "page_url"));
                vk = extract_viewkey_from_url(Some(url)).unwrap_or_default();
            }
            if !vk.is_empty() {
                item_vkey_map.insert(iid, vk.clone());
                candidate_vkeys.push(vk);
            }
        }
        let mut ledgers_by_vkey: HashMap<String, Map<String, Value>> = HashMap::new();
        if !candidate_vkeys.is_empty()
            && let Ok(rows) = self
                .mgr
                .repo()
                .get_videos_by_viewkeys(&candidate_vkeys)
                .await
        {
            for row in rows {
                let vk = json_str(&row, "viewkey").trim().to_owned();
                if !vk.is_empty() {
                    ledgers_by_vkey.insert(vk, row);
                }
            }
        }

        let mut skip_updates: Vec<(i64, String, String)> = Vec::new();
        let mut cleaned_temp_names: Vec<String> = Vec::new();
        let mut remaining_ids = Vec::new();
        let temp_root = self.mgr.env().temp_dir();
        let downloads_root = self.mgr.env().downloads_dir();
        let min_size = self.settings.min_file_size_bytes.max(0) as u64;
        let keyword_active = self.keywords_active();

        for &iid in ids {
            if self.cancel.is_cancelled() {
                return Vec::new();
            }
            let row = items_by_id.get(&iid);
            let vk = item_vkey_map.get(&iid).map(String::as_str).unwrap_or("");
            let mut ledger = if vk.is_empty() {
                None
            } else {
                ledgers_by_vkey.get(vk)
            };
            if let (Some(r), Some(l)) = (row, ledger)
                && normalize_site(json_str(l, "site")) != item_site(r)
            {
                ledger = None;
            }
            let requested = self.resolve_item_qualities(iid);
            let item_quality = row
                .map(|r| normalized_quality(json_str(r, "quality")))
                .unwrap_or_default();
            let item_page_url = row
                .map(|r| json_str(r, "page_url").trim().to_owned())
                .unwrap_or_default();
            let filter_page_url = if item_page_url.is_empty() {
                active_parse_specs
                    .get(&iid)
                    .map(|s| s.page_url.clone())
                    .unwrap_or_default()
            } else {
                item_page_url
            };

            if let Some(r) = row
                && uploaded_ledger_satisfies_request(ledger, requested.as_ref(), &item_quality)
            {
                let temp_path_val = json_str(r, "temp_path").to_owned();
                let mut cleaned_stale = false;
                if !temp_path_val.is_empty() {
                    let pp = PathBuf::from(&temp_path_val);
                    let is_sym = std::fs::symlink_metadata(&pp)
                        .map(|m| m.file_type().is_symlink())
                        .unwrap_or(false);
                    if !is_sym && is_within_directory(&pp, &temp_root) {
                        let name = pp
                            .file_name()
                            .map(|n| n.to_string_lossy().into_owned())
                            .unwrap_or_default();
                        cleaned_stale =
                            tokio::task::spawn_blocking(move || cleanup_stale_temp_path(&pp))
                                .await
                                .unwrap_or(false);
                        if cleaned_stale {
                            cleaned_temp_names.push(name);
                        }
                    }
                }
                skip_updates.push((
                    iid,
                    if cleaned_stale {
                        String::new()
                    } else {
                        temp_path_val
                    },
                    if cleaned_stale {
                        "已在云端上传记录中，跳过（已清理残留临时文件）".to_owned()
                    } else {
                        "已在云端上传记录中，跳过".to_owned()
                    },
                ));
                active_parse_specs.remove(&iid);
                continue;
            }

            if row.is_some()
                && active_parse_specs.contains_key(&iid)
                && let Some(l) = ledger
                && json_str(l, "status") == "downloaded"
            {
                let lp = json_str(l, "local_path").to_owned();
                if !lp.is_empty()
                    && ledger_quality_satisfies_request(Some(l), requested.as_ref(), &item_quality)
                {
                    let root = downloads_root.clone();
                    let expected = expected_file_size(row, Some(l));
                    let found = tokio::task::spawn_blocking(move || {
                        existing_local_file(&lp, &root, min_size, expected)
                    })
                    .await;
                    if matches!(found, Ok(Ok(_))) {
                        // #06: only skip the detail fetch when the keyword
                        // filter can be applied to a reliable title; otherwise
                        // keep the parse spec so the detail page provides the
                        // title and applies the same include/exclude rules.
                        let reliable_title =
                            row.and_then(|r| reliable_item_title(r, Some(l), vk, &filter_page_url));
                        if !keyword_active || reliable_title.is_some() {
                            active_parse_specs.remove(&iid);
                        }
                    }
                }
            }
            // A local/ledger file without any pending parse spec must still go
            // through detail parsing when keywords are configured and no
            // reliable title is available yet.
            if keyword_active
                && let Some(r) = row
                && !active_parse_specs.contains_key(&iid)
                && !filter_page_url.is_empty()
                && reliable_item_title(r, ledger, vk, &filter_page_url).is_none()
            {
                let uploader = json_str(r, "uploader").to_owned();
                let target_type = json_str(r, "target_type").to_owned();
                active_parse_specs.insert(
                    iid,
                    PendingParseSpec {
                        item_id: iid,
                        page_url: filter_page_url.clone(),
                        page_num: 0,
                        item_num: 0,
                        default_uploader: uploader.clone(),
                        default_type: target_type.clone(),
                        group_by_uploader: false,
                        uploader_hint: if uploader.is_empty() {
                            None
                        } else {
                            Some((uploader, target_type))
                        },
                        site: item_site(r),
                    },
                );
            }
            remaining_ids.push(iid);
        }

        if !skip_updates.is_empty() && !self.cancel.is_cancelled() {
            let _ = self
                .mgr
                .repo()
                .bulk_skip_job_items(self.job_id, &skip_updates)
                .await;
            for cname in &cleaned_temp_names {
                self.mgr.events().emit_log(
                    "INFO",
                    &format!("已在云端上传记录中，已自动清理残留临时文件: {cname}"),
                    Some(self.job_id),
                );
            }
            self.mgr.events().emit_log(
                "INFO",
                &format!(
                    "已快速跳过 {} 个云端已上传视频（免重复详情页解析）",
                    skip_updates.len()
                ),
                Some(self.job_id),
            );
            self.mgr
                .events()
                .broadcast("job_items_changed", json!({"job_id": self.job_id}));
            if !cleaned_temp_names.is_empty() {
                self.mgr.events().broadcast("overview_changed", json!({}));
            }
            self.refresh_job_progress(false).await;
        }
        remaining_ids
    }

    async fn parse_and_prepare_item(&self, spec: &PendingParseSpec) -> bool {
        let site_ctx = self.ctx_for_site(&spec.site);
        let requested = self.resolve_item_qualities(spec.item_id);
        let fetch_opts = DetailFetchOptions {
            preferred_qualities: requested,
            include_keywords: self.options.include_keywords.clone(),
            exclude_keywords: self.options.exclude_keywords.clone(),
            uploader_hint: spec.uploader_hint.clone(),
            skip_dom: false,
            include_mp4_sources: false,
            download_context: true,
            xh_preferred_codec: self.settings.xh_preferred_codec.clone(),
            page_num: spec.page_num,
            item_num: spec.item_num,
            timeout: Some(self.settings.request_timeout),
            ..DetailFetchOptions::default()
        };
        let detail = fetch_single_video_detail(
            &site_ctx,
            &spec.page_url,
            &self.settings.selectors,
            &fetch_opts,
        )
        .await;
        if self.cancel.is_cancelled() {
            return false;
        }
        if let Some(cb) = self.options.on_detail_parsed.as_ref() {
            cb(detail.clone()).await;
        }
        if !detail.uploader_display_name.trim().is_empty() {
            self.item_display_names
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(spec.item_id, detail.uploader_display_name.trim().to_owned());
        }

        let resolved_uploader =
            if spec.group_by_uploader && !detail.uploader_username.trim().is_empty() {
                detail.uploader_username.trim().to_owned()
            } else {
                spec.default_uploader.clone()
            };
        let resolved_type = if spec.group_by_uploader && !detail.uploader_type.trim().is_empty() {
            detail.uploader_type.trim().to_lowercase()
        } else {
            spec.default_type.clone()
        };

        let has_url = detail
            .download_url
            .as_deref()
            .is_some_and(|u| !u.trim().is_empty());
        let mut patch = Map::new();
        if !detail.viewkey.is_empty() {
            patch.insert("viewkey".to_owned(), Value::String(detail.viewkey.clone()));
        }
        if !detail.title.is_empty() {
            patch.insert("title".to_owned(), Value::String(detail.title.clone()));
        }
        if !resolved_uploader.is_empty() {
            patch.insert(
                "uploader".to_owned(),
                Value::String(resolved_uploader.clone()),
            );
        }
        if !resolved_type.is_empty() {
            patch.insert(
                "target_type".to_owned(),
                Value::String(resolved_type.clone()),
            );
        }
        if !detail.referer_url.is_empty() {
            patch.insert(
                "referer_url".to_owned(),
                Value::String(detail.referer_url.clone()),
            );
        }
        if !detail.published_at.is_empty() {
            patch.insert(
                "published_at".to_owned(),
                Value::String(detail.published_at.clone()),
            );
        }
        if detail.duration_seconds > 0 {
            patch.insert(
                "duration_seconds".to_owned(),
                Value::from(detail.duration_seconds),
            );
        }
        if !detail.video_format.is_empty() {
            patch.insert(
                "video_format".to_owned(),
                Value::String(detail.video_format.clone()),
            );
        }

        if detail.filtered_out {
            patch.insert("status".to_owned(), Value::String("skipped".to_owned()));
            patch.insert(
                "error_message".to_owned(),
                Value::String(
                    detail
                        .error
                        .clone()
                        .unwrap_or_else(|| "不满足筛选条件，跳过".to_owned()),
                ),
            );
            let it = self
                .mgr
                .repo()
                .update_job_item(spec.item_id, &patch)
                .await
                .ok()
                .flatten();
            self.emit_item_updated(it);
            self.refresh_job_progress(false).await;
            return false;
        }
        if !has_url {
            let err_msg = detail
                .error
                .clone()
                .unwrap_or_else(|| "未能解析到视频直链".to_owned());
            patch.insert("status".to_owned(), Value::String("failed".to_owned()));
            patch.insert("error_message".to_owned(), Value::String(err_msg.clone()));
            let it = self
                .mgr
                .repo()
                .update_job_item(spec.item_id, &patch)
                .await
                .ok()
                .flatten();
            self.emit_item_updated(it);
            let folder = target_folder_name(
                Some(&resolved_uploader),
                &resolved_type,
                &spec.site,
                Some(&spec.page_url),
            );
            self.record_failed_url(&folder, &spec.page_url);
            self.mgr.events().emit_log(
                "WARNING",
                &format!("解析失败: {} ({err_msg})", spec.page_url),
                Some(self.job_id),
            );
            self.refresh_job_progress(false).await;
            return false;
        }

        let dl_url = detail.download_url.clone().unwrap_or_default();
        patch.insert("download_url".to_owned(), Value::String(dl_url));
        patch.insert("quality".to_owned(), Value::String(detail.quality.clone()));
        patch.insert("error_message".to_owned(), Value::String(String::new()));
        let it = self
            .mgr
            .repo()
            .update_job_item(spec.item_id, &patch)
            .await
            .ok()
            .flatten();
        self.emit_item_updated(it);
        self.detail_parsed_items
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(spec.item_id);
        true
    }
}

#[allow(clippy::too_many_arguments)]
async fn commit_verified_entry(
    shared: &Arc<PipelineShared>,
    entry: &UploadQueuedItem,
    snapshot: Option<FileSnapshot>,
    verified_remote_path: &str,
    up_remote_dir: &str,
    uploader_folder: &str,
    batch_remote_names: &HashMap<String, String>,
    commit_lock: &Arc<tokio::sync::Mutex<()>>,
    committed_vks: &Arc<Mutex<HashSet<String>>>,
    released_stats: &Arc<Mutex<(u32, u64)>>,
    timing_state: &UploadTimingState,
    upload_started: f64,
    streamed: bool,
    single_in_batch: bool,
) -> bool {
    {
        let _guard = commit_lock.lock().await;
        if committed_vks
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(&entry.viewkey)
        {
            return true;
        }
        let Some(snap) = snapshot else {
            return false;
        };
        if shared.cancel.is_cancelled() {
            return false;
        }
        let lp_check = entry.local_path.clone();
        let current_snap = tokio::task::spawn_blocking(move || file_snapshot(&lp_check))
            .await
            .ok()
            .flatten();
        if snap.st_size != entry.file_size || current_snap != Some(snap) {
            return false;
        }
        let local_str = entry.local_path.to_string_lossy().into_owned();
        let recorded = shared
            .mgr
            .repo()
            .record_verified_upload_checked(
                &entry.viewkey,
                &local_str,
                verified_remote_path,
                Some(entry.item_id),
                Some(entry.file_size as i64),
            )
            .await
            .unwrap_or(false);
        if !recorded {
            return false;
        }
        shared.commit_remote_path(&entry.viewkey, verified_remote_path);
        committed_vks
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(entry.viewkey.clone());
    }

    shared.mgr.events().stop_item_upload_speed(entry.item_id);
    let local_str = entry.local_path.to_string_lossy().into_owned();
    let mut removed_local = false;
    if !shared.cancel.is_cancelled() {
        let lp = entry.local_path.clone();
        let dl_root = shared.mgr.env().downloads_dir();
        let snap = snapshot;
        let deleted = tokio::task::spawn_blocking(move || {
            let ok = delete_verified_source(&lp, snap);
            if ok {
                prune_empty_parents(&lp, &dl_root);
            }
            ok
        })
        .await
        .unwrap_or(false);
        if deleted {
            let _ = shared
                .mgr
                .repo()
                .clear_uploaded_local_path(&entry.viewkey, &local_str)
                .await;
            removed_local = true;
        } else {
            let fname = entry
                .local_path
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            shared.mgr.events().emit_log(
                "WARNING",
                &format!("[上传] 本地副本未移除: {fname}"),
                Some(shared.job_id),
            );
        }
    }

    let it = if removed_local {
        let mut f = Map::new();
        f.insert("local_path".to_owned(), Value::String(String::new()));
        shared
            .mgr
            .repo()
            .update_job_item(entry.item_id, &f)
            .await
            .ok()
            .flatten()
    } else {
        shared
            .mgr
            .repo()
            .get_job_item(entry.item_id)
            .await
            .ok()
            .flatten()
    };
    shared.mgr.events().clear_item_progress(entry.item_id);
    shared.emit_item_updated(it);
    shared.mgr.events().broadcast("history_changed", json!({}));

    shared.record_uploaded(uploader_folder);
    if streamed {
        {
            let mut stats = released_stats.lock().unwrap_or_else(|p| p.into_inner());
            stats.0 += 1;
            stats.1 = stats.1.saturating_add(entry.file_size);
        }
        shared
            .scheduler
            .on_upload_item_released(entry.file_size)
            .await;
        shared.refresh_job_progress(false).await;
    }

    let cleanup_note = if removed_local {
        "，已删除本地文件"
    } else {
        "，保留本地副本"
    };
    let started_at = {
        let t = timing_state.lock().unwrap_or_else(|p| p.into_inner());
        t.1.get(&entry.viewkey)
            .copied()
            .or(t.0)
            .unwrap_or(upload_started)
    };
    let item_elapsed = (monotonic_seconds() - started_at).max(0.0);
    let speed_note = if item_elapsed > 0.1 && entry.file_size > 0 && (single_in_batch || streamed) {
        format!(
            ", {:.1} MB/s",
            (entry.file_size as f64 / (1024.0 * 1024.0)) / item_elapsed
        )
    } else {
        String::new()
    };
    let remote_display_name = batch_remote_names
        .get(&entry.viewkey)
        .cloned()
        .unwrap_or_else(|| {
            entry
                .local_path
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default()
        });
    shared.mgr.events().emit_log(
        "INFO",
        &format!(
            "[上传成功] {remote_display_name} -> {up_remote_dir} (耗时 {item_elapsed:.1}s{speed_note}{cleanup_note})"
        ),
        Some(shared.job_id),
    );
    true
}

fn cleanup_stale_temp_path(partial_path: &Path) -> bool {
    let name = partial_path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    if name.ends_with(".mp4.tmp") && partial_path.is_file() {
        let removed = std::fs::remove_file(partial_path).is_ok();
        remove_download_checkpoint(partial_path);
        return removed;
    }
    if name.ends_with(".hls") && partial_path.is_dir() {
        return std::fs::remove_dir_all(partial_path).is_ok();
    }
    false
}

impl TaskManager {
    pub(crate) async fn run_download_upload_pipeline(
        &self,
        job_id: i64,
        item_ids: Vec<i64>,
        settings: &RuntimeSettings,
        ctx: &Arc<TaskHttpContext>,
        options: PipelineOptions,
    ) -> PipelineResult {
        let cancel = ctx.cancel_flag();
        if item_ids.is_empty() || cancel.is_cancelled() {
            return PipelineResult::default();
        }

        let mut running_fields = Map::new();
        running_fields.insert("status".to_owned(), Value::String("running".to_owned()));
        if let Ok(Some(running_job)) = self.repo().update_job(job_id, &running_fields).await
            && !cancel.is_cancelled()
        {
            self.events()
                .broadcast("job_updated", Value::Object(running_job));
        }

        let keep_free = (settings.min_free_disk_gb.max(0.0) * (1024.0 * 1024.0 * 1024.0)) as u64;
        let deps = self.deps_snapshot();
        let disk_budget = match deps.disk_usage_fn {
            Some(usage_fn) => {
                DownloadDiskBudget::with_disk_usage_fn(self.env().temp_dir(), keep_free, usage_fn)
            }
            None => DownloadDiskBudget::new(self.env().temp_dir(), keep_free),
        };
        let dl_slots = settings.max_concurrent_downloads.max(1) as usize;
        let total_hls_slots = (dl_slots * 6).clamp(16, 32);
        let total_mp4_range_slots = (dl_slots * 4).clamp(4, 20);
        let hls_segment_sem = Arc::new(Semaphore::new(total_hls_slots));
        let hls_remux_sem = Arc::new(Semaphore::new(1));
        let mp4_range_sem = Arc::new(Semaphore::new(total_mp4_range_slots));
        let hls_memory_budget =
            HlsMemoryBudget::new(HLS_JOB_BUFFER_BYTES, total_hls_slots, dl_slots);
        let per_video_hls_workers = total_hls_slots.min(12);
        let upload_worker_count = if options.auto_upload {
            settings.upload_workers.max(1) as usize
        } else {
            0
        };

        let events_sched = self.events().clone();
        let cancel_sched = cancel.clone();
        let scheduler = AdaptiveDiskScheduler::new(
            self.env().resolved_data_dir(),
            disk_budget.clone(),
            AdaptiveDiskSchedulerOptions {
                max_downloads: dl_slots as i64,
                max_uploads: upload_worker_count.max(1) as i64,
                min_free_disk_gb: settings.min_free_disk_gb,
                max_pending_upload_files: settings.max_pending_upload_files,
                telemetry_ttl: 0.5,
            },
        )
        .with_status_callback(Arc::new(move |snap: Value| {
            if !cancel_sched.is_cancelled()
                && let Some(map) = snap.as_object()
            {
                events_sched.emit_scheduler_status(job_id, map);
            }
        }));

        let upload_pool = SmartUploadPool::new(
            scheduler.clone(),
            settings.upload_batch_size.max(1) as usize,
            settings.rclone_transfers.max(1) as usize,
            true,
        );

        let raw_budget_override = {
            let env_val = self.env().upload_buffer_budget_mb.trim();
            if !env_val.is_empty() {
                env_val.to_owned()
            } else {
                std::env::var("PHDL_UPLOAD_BUFFER_BUDGET_MB").unwrap_or_default()
            }
        };
        let detected_mem = detect_available_memory_bytes();
        let upload_budget_bytes = resolve_upload_buffer_budget(
            if raw_budget_override.is_empty() {
                None
            } else {
                Some(raw_budget_override.as_str())
            },
            detected_mem,
        );
        let upload_session_cache = UploadSessionCache::with_cancel_event(Some(cancel.clone()));
        upload_session_cache.set_budget(UploadBudget::new(
            upload_worker_count.max(settings.rclone_transfers.max(1) as usize),
            upload_budget_bytes,
        ));

        let mut configured_remote_chain = Vec::new();
        if options.auto_upload {
            let budget_mib = upload_budget_bytes / (1024 * 1024);
            let budget_source =
                if parse_upload_buffer_budget_override(Some(&raw_budget_override)).is_some() {
                    "环境变量覆盖".to_owned()
                } else if let Some(mem) = detected_mem {
                    format!(
                        "按 {:.1} GiB 内存自动适配",
                        mem as f64 / (1024.0 * 1024.0 * 1024.0)
                    )
                } else {
                    "默认保守值".to_owned()
                };
            self.events().emit_log(
                "INFO",
                &format!(
                    "[上传策略] 缓冲预算 {budget_mib} MiB（{budget_source}），上传并发 {upload_worker_count}"
                ),
                Some(job_id),
            );
            let prep = self.prepare_rclone_chain_for_job(settings);
            if prep.all_cooled_down {
                self.events().emit_log(
                    "WARNING",
                    &format!(
                        "[上传策略] 网盘链（{}）全部处于限额冷却中，最早解封时间：{}；本次任务不会发起无效上传，已下载文件将保留为待补传状态",
                        prep.chain_label(),
                        prep.recovery_hint()
                    ),
                    Some(job_id),
                );
            } else if !prep.skipped.is_empty() {
                let remaining: Vec<String> = prep
                    .chain
                    .iter()
                    .filter(|r| !prep.skipped.contains(r))
                    .cloned()
                    .collect();
                self.events().emit_log(
                    "INFO",
                    &format!(
                        "[上传策略] 已跳过冷却中的限额网盘 ({})，本次优先使用: {}",
                        prep.skipped.join(", "),
                        remaining.join(", ")
                    ),
                    Some(job_id),
                );
            }
            configured_remote_chain = prep.chain;
        }
        scheduler.emit_status(true);

        let mut known_display_names = HashMap::new();
        for (k, v) in &options.uploader_display_names {
            let ck = k.trim().to_lowercase();
            let cv = v.trim();
            if !ck.is_empty() && !cv.is_empty() {
                known_display_names.insert(ck, cv.to_owned());
            }
        }

        let shared = Arc::new(PipelineShared {
            mgr: self.clone(),
            job_id,
            settings: settings.clone(),
            ph_ctx: ctx.clone(),
            xh_ctx: self.current_xh_ctx(),
            cancel: cancel.clone(),
            options: options.clone(),
            disk_budget,
            scheduler: scheduler.clone(),
            upload_pool: upload_pool.clone(),
            upload_session_cache,
            hls_segment_sem,
            hls_remux_sem,
            mp4_range_sem,
            hls_memory_budget,
            per_video_hls_workers,
            configured_remote_chain,
            known_display_names,
            item_display_names: Mutex::new(HashMap::new()),
            detail_parsed_items: Mutex::new(HashSet::new()),
            uploaded_by_uploader: Mutex::new(HashMap::new()),
            failed_urls_by_uploader: Mutex::new(HashMap::new()),
            refresh_lock: tokio::sync::Mutex::new(None),
            remote_paths_init: tokio::sync::Mutex::new(()),
            remote_paths: Mutex::new(RemotePathRegistry::default()),
        });

        let mut upload_handles = Vec::with_capacity(upload_worker_count);
        for _ in 0..upload_worker_count {
            let shared_u = shared.clone();
            upload_handles.push(tokio::spawn(async move {
                while !shared_u.cancel.is_cancelled() {
                    let Some(chunk) = shared_u.upload_pool.take_next_chunk(&shared_u.cancel).await
                    else {
                        break;
                    };
                    shared_u.upload_chunk(chunk).await;
                }
            }));
        }

        let pass1_failed = shared
            .run_pass(item_ids, 1, options.parse_specs.clone())
            .await;

        if !pass1_failed.is_empty() && options.allow_reparse_retry && !cancel.is_cancelled() {
            self.events().emit_log(
                "INFO",
                &format!(
                    "[第 2 轮重试] 重新解析并重试 {} 个失败视频...",
                    pass1_failed.len()
                ),
                Some(job_id),
            );
            let mut retry_specs = HashMap::new();
            let mut retry_ids = Vec::new();
            if let Ok(rows) = self.repo().get_job_items_by_ids(&pass1_failed).await {
                for iid in pass1_failed {
                    if let Some(row) = rows.get(&iid) {
                        let page_url = json_str(row, "page_url").to_owned();
                        if page_url.is_empty() {
                            continue;
                        }
                        let site = item_site(row);
                        let uploader = json_str(row, "uploader").to_owned();
                        let ttype = json_str(row, "target_type").to_owned();
                        retry_specs.insert(
                            iid,
                            PendingParseSpec {
                                item_id: iid,
                                page_url,
                                page_num: 0,
                                item_num: 0,
                                default_uploader: uploader.clone(),
                                default_type: ttype.clone(),
                                group_by_uploader: false,
                                uploader_hint: if uploader.is_empty() {
                                    None
                                } else {
                                    Some((uploader, ttype))
                                },
                                site,
                            },
                        );
                        retry_ids.push(iid);
                    }
                }
            }
            if !retry_ids.is_empty() && !cancel.is_cancelled() {
                // Reset retryable pass-1 failures back to `pending` before pass 2
                // starts so `jobs.failed_items` does not stay inflated alongside
                // active pass-2 downloads (which caused total progress to show
                // 100% and then drop back when counts later refreshed).
                for &iid in &retry_ids {
                    let mut reset_patch = Map::new();
                    reset_patch.insert("status".to_owned(), Value::String("pending".to_owned()));
                    reset_patch.insert("error_message".to_owned(), Value::String(String::new()));
                    if let Ok(Some(updated)) = self.repo().update_job_item(iid, &reset_patch).await
                    {
                        shared.emit_item_updated(Some(updated));
                    }
                }
                self.events()
                    .broadcast("job_items_changed", json!({"job_id": job_id}));
                shared.refresh_job_progress(true).await;
                let _ = shared.run_pass(retry_ids, 2, Some(retry_specs)).await;
            }
        }

        upload_pool.mark_downloads_done().await;
        if cancel.is_cancelled() {
            upload_pool.notify_cancel().await;
            scheduler.notify_changed(false).await;
        }
        for h in upload_handles {
            let _ = h.await;
        }

        let leftover = upload_pool.drain_all().await;
        if !leftover.is_empty() {
            let leftover_bytes: u64 = leftover.iter().map(|e| e.file_size).sum();
            shared.mark_entries_cancelled(&leftover).await;
            scheduler
                .on_upload_discarded(leftover.len() as u32, leftover_bytes)
                .await;
        }

        self.events().clear_scheduler_status(job_id);
        shared.refresh_job_progress(true).await;

        let uploaded_by_uploader = shared
            .uploaded_by_uploader
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let failed_urls_by_uploader = shared
            .failed_urls_by_uploader
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        PipelineResult {
            uploaded_by_uploader,
            failed_urls_by_uploader,
        }
    }
}
